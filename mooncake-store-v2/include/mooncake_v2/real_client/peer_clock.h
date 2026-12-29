// Copyright 2026 Myria AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Pushed reads' deadlines on the owner's clock (mooncake-2.0/push-deadline.md):
// a reader pushing to an owner with lm::kOffloadCapabilityPushOwnerDeadline
// says by when, on the owner's wall clock, its writes must have started
// (batch_get_into_offload_object_v4), from its estimate of each owner's
// clock against its own (PeerClocks, peer_clock's samples). The owner
// takes the earlier of that and its own deadline (OwnerClock), and refuses
// such pushes a while after its own clock stepped.
#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace mooncake::v2::real_client {

// This mechanism's wall clock, µs since the epoch: the system clock, plus a
// skew from some time after the clock's start on (tests:
// --peer_clock_skew_for_testing). Nothing else reads it. Any thread.
class PushClock {
   public:
    struct Skew {
        int64_t ms = 0;       // added
        int64_t after_s = 0;  // from this long after the start
    };
    // "<ms>[@<s>]", ms signed, s not; empty: no skew. nullopt: malformed.
    static std::optional<Skew> ParseSkew(std::string_view text);

    PushClock() = default;
    explicit PushClock(Skew skew);
    int64_t WallUs() const;
    // Tests: `skew` from now on (after its after_s).
    void SetSkew(Skew skew);

   private:
    std::atomic<int64_t> skew_us_{0};
    std::atomic<int64_t> from_ns_{0};  // steady_clock's, since its epoch
};

// A step of a host's wall clock (an NTP step, the date set by hand): wall
// − steady moved by more than lm::kPushClockTolerance since the last
// check. A slew moves the steady clock (CLOCK_MONOTONIC) as well, so is not
// seen here: the reader allows for it (lm::kPushClockMaxSlewPpm). Any
// thread.
class ClockStepDetector {
   public:
    // True if it stepped since the last call; the first never.
    bool Check(int64_t wall_us, std::chrono::steady_clock::time_point now);

   private:
    std::mutex mutex_;
    std::optional<int64_t> last_;  // wall − steady, µs
};

// The owner's side: both clocks read when a push or a sample comes, its own
// steps checked each time. Any thread.
class OwnerClock {
   public:
    using Clock = std::chrono::steady_clock;
    explicit OwnerClock(const PushClock* clock) : clock_(clock) {}
    struct Now {
        Clock::time_point steady;
        int64_t wall_us = 0;
        // Its clock stepped less than lm::kPushClockStepRefusal ago.
        bool refusing = false;
    };
    Now Read();
    // When a push taken `now` saying `deadline_owner_us` must have started
    // writing by: the earlier of now + lm::kPushWriteDeadline and the
    // reader's deadline on the steady clock. *readers: the reader's is the
    // earlier (strictly), so a group that misses it missed the reader's.
    static Clock::time_point Deadline(const Now& now, int64_t deadline_owner_us,
                                      bool* readers = nullptr);
    uint64_t steps() const { return steps_.load(); }

   private:
    const PushClock* clock_;
    ClockStepDetector detector_;
    std::atomic<int64_t> refuse_until_ns_{0};  // steady_clock's
    std::atomic<uint64_t> steps_{0};
};

// The reader's estimates of its owners' clocks against its own
// (push-deadline.md 2.1, 2.2): per owner (its RPC address) the last
// lm::kPushClockSamples samples that agree, and its state. A sample agrees
// with the one of them with the shortest round trip. Unknown: not sampled
// enough yet (a new owner, lm::kPushClockFirstSamples at once); stable:
// pushed to; one that disagrees, an owner refusing for its own step, a step
// of this host's clock, or no sample taken for lm::kPushClockStaleAfter
// (discarded ones not counting) makes it unstable, pulled from, until
// lm::kPushClockRecoverSamples agree within lm::kPushClockRecoverWithin.
// Owners not read for lm::kPushClockActiveFor are forgotten. Times are
// given, for tests. Any thread; nothing logged under its mutex.
class PeerClocks {
   public:
    using Clock = std::chrono::steady_clock;
    enum class State : uint8_t { kUnknown = 0, kStable, kUnstable };
    static constexpr size_t kStates = 3;
    static const char* ToString(State state);

    struct Sample {
        int64_t offset_us = 0;  // owner − reader
        int64_t error_us = 0;   // half the round trip
    };
    // Asked at `t1` and answered at `t4` (this host's wall clock) with the
    // owner's `owner_us`.
    static Sample FromTimes(int64_t t1, int64_t owner_us, int64_t t4);

    // A read of `owner` at `now`: its state. One not known is added
    // (unknown, due a sample now): *added. *start: no sampler runs, the
    // caller starts one (SamplerEnded when it ends).
    State Use(const std::string& owner, Clock::time_point now, bool* added,
              bool* start);
    // The deadline of a push to `owner` sent now (`wall_us`, `now`), on its
    // clock: wall_us + offset + lm::kPushWriteDeadline − bound −
    // lm::kPushClockTolerance, the sample's offset and bound those of the
    // window's sample with the least error + age × lm::kPushClockMaxSlewPpm.
    // Nullopt, and *why, when not stable or this host's clock stepped
    // (CheckLocal): kUnstable; when the estimate is stale (no sample taken
    // for lm::kPushClockStaleAfter: unstable now) or leaves less than
    // lm::kPushMinWriteBudget: kStale.
    enum class NoDeadline : uint8_t { kUnstable, kStale };
    std::optional<int64_t> Deadline(const std::string& owner, int64_t wall_us,
                                    Clock::time_point now,
                                    NoDeadline* why = nullptr);
    // A sample of `owner` at `now`; `refusing`: the owner says it refuses
    // v4 pushes (its clock stepped).
    void Add(const std::string& owner, Sample sample, bool refusing,
             Clock::time_point now);
    // A sample asked of `owner` not answered.
    void Failed(const std::string& owner, Clock::time_point now);
    // `owner` refused a push for its clock stepped.
    void MarkUnstable(const std::string& owner, Clock::time_point now);
    // This host's clocks now: if its wall clock stepped since the last
    // check, every owner is unstable (unknown ones start again). True then.
    bool CheckLocal(int64_t wall_us, Clock::time_point now);

    // The sampler: the owners due a sample at `now`, and how many each;
    // owners not read for lm::kPushClockActiveFor forgotten first. None
    // left: *over, and the sampler ends (a read starts another).
    struct Due {
        std::string owner;
        size_t samples = 1;
    };
    std::vector<Due> TakeDue(Clock::time_point now, bool* over);
    // Until the next is due, from `now`; at most `most`.
    Clock::duration UntilDue(Clock::time_point now, Clock::duration most) const;
    // The sampler ended without TakeDue saying so (stopping), or could not
    // start.
    void SamplerEnded();

    struct Counts {
        std::array<uint64_t, kStates> owners{};  // by State
        uint64_t samples = 0, failed_samples = 0, discarded_samples = 0;
        uint64_t local_steps = 0;
    };
    Counts GetCounts() const;
    // kUnknown for one not known.
    State StateOf(const std::string& owner) const;

   private:
    class Notes;  // logged once the mutex is let go
    struct Taken {
        Sample sample;
        Clock::time_point at;
    };
    struct Owner {
        State state = State::kUnknown;
        std::deque<Taken> window;  // samples that agree, oldest first
        Clock::time_point used, next;
    };
    static const Taken* Best(const std::deque<Taken>& window);
    // An owner stable whose last sample taken is older than
    // lm::kPushClockStaleAfter: unstable now. True then.
    bool Stale(const std::string& owner, Owner& o, Clock::time_point now,
               Notes& notes);
    void Unstable(const std::string& owner, Owner& o, Clock::time_point now,
                  const char* why, Notes& notes);
    bool CheckLocalLocked(int64_t wall_us, Clock::time_point now, Notes& notes);

    mutable std::mutex mutex_;
    std::map<std::string, Owner> owners_;
    bool sampling_ = false;
    std::optional<int64_t> local_;  // this host's wall − steady, µs
    uint64_t samples_ = 0, failed_ = 0, discarded_ = 0, local_steps_ = 0;
};

}  // namespace mooncake::v2::real_client
