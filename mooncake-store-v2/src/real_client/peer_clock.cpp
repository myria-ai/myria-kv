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

#include "mooncake_v2/real_client/peer_clock.h"

#include <algorithm>
#include <limits>
#include <sstream>
#include <utility>

#include <glog/logging.h>

#include "mooncake_v2/legacy_master/wire_types.h"

namespace mooncake::v2::real_client {

namespace lm = legacy_master;

namespace {

int64_t Us(std::chrono::milliseconds d) {
    return std::chrono::duration_cast<std::chrono::microseconds>(d).count();
}
int64_t SteadyUs(std::chrono::steady_clock::time_point t) {
    return std::chrono::duration_cast<std::chrono::microseconds>(
               t.time_since_epoch())
        .count();
}
// wall − steady moved by more than the tolerance: a step.
bool Stepped(int64_t moved_us) {
    return moved_us > Us(lm::kPushClockTolerance) ||
           moved_us < -Us(lm::kPushClockTolerance);
}
// How far two clocks may have drifted apart, slewed, over `age`.
int64_t DriftUs(std::chrono::steady_clock::duration age) {
    const int64_t us = std::max<int64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(age).count(), 0);
    return us / 1'000'000 * lm::kPushClockMaxSlewPpm +
           us % 1'000'000 * lm::kPushClockMaxSlewPpm / 1'000'000;
}
int64_t SteadyNs() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

// A decimal number of at most `digits` digits, maybe signed.
std::optional<int64_t> Number(std::string_view text, bool sign, size_t digits) {
    bool negative = false;
    if (sign && !text.empty() && (text[0] == '-' || text[0] == '+')) {
        negative = text[0] == '-';
        text.remove_prefix(1);
    }
    if (text.empty() || text.size() > digits) return std::nullopt;
    int64_t value = 0;
    for (char c : text) {
        if (c < '0' || c > '9') return std::nullopt;
        value = value * 10 + (c - '0');
    }
    return negative ? -value : value;
}

}  // namespace

// ------------------------------------------------------------ PushClock

std::optional<PushClock::Skew> PushClock::ParseSkew(std::string_view text) {
    if (text.empty()) return Skew{};
    const size_t at = text.find('@');
    // Up to about 115 days, and as many seconds after the start.
    auto ms = Number(text.substr(0, at), /*sign=*/true, 10);
    if (!ms) return std::nullopt;
    Skew skew{.ms = *ms};
    if (at != std::string_view::npos) {
        auto s = Number(text.substr(at + 1), /*sign=*/false, 7);
        if (!s) return std::nullopt;
        skew.after_s = *s;
    }
    return skew;
}

PushClock::PushClock(Skew skew) { SetSkew(skew); }

void PushClock::SetSkew(Skew skew) {
    from_ns_.store(SteadyNs() + skew.after_s * 1'000'000'000);
    skew_us_.store(skew.ms * 1000);
}

int64_t PushClock::WallUs() const {
    int64_t wall = std::chrono::duration_cast<std::chrono::microseconds>(
                       std::chrono::system_clock::now().time_since_epoch())
                       .count();
    const int64_t skew = skew_us_.load(std::memory_order_relaxed);
    if (skew != 0 && SteadyNs() >= from_ns_.load(std::memory_order_relaxed)) {
        wall += skew;
    }
    return wall;
}

// ---------------------------------------------------- ClockStepDetector

bool ClockStepDetector::Check(int64_t wall_us,
                              std::chrono::steady_clock::time_point now) {
    const int64_t anchor = wall_us - SteadyUs(now);
    std::lock_guard lock(mutex_);
    const auto last = std::exchange(last_, anchor);
    return last && Stepped(anchor - *last);
}

// ----------------------------------------------------------- OwnerClock

OwnerClock::Now OwnerClock::Read() {
    Now now{.steady = Clock::now(), .wall_us = clock_->WallUs()};
    const int64_t steady_ns =
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            now.steady.time_since_epoch())
            .count();
    if (detector_.Check(now.wall_us, now.steady)) {
        ++steps_;
        refuse_until_ns_.store(
            steady_ns + std::chrono::duration_cast<std::chrono::nanoseconds>(
                            lm::kPushClockStepRefusal)
                            .count());
        LOG(WARNING) << "real client: this host's wall clock stepped; pushes "
                        "with a deadline on it refused for "
                     << lm::kPushClockStepRefusal.count() << " ms";
    }
    now.refusing = steady_ns < refuse_until_ns_.load();
    return now;
}

OwnerClock::Clock::time_point OwnerClock::Deadline(const Now& now,
                                                   int64_t deadline_owner_us,
                                                   bool* readers) {
    const int64_t own = Us(lm::kPushWriteDeadline);
    // What is left of the reader's, within [0, own]: no overflow for any
    // value said.
    int64_t left = own;
    if (deadline_owner_us <= now.wall_us) {
        left = 0;
    } else if (deadline_owner_us - now.wall_us < own) {
        left = deadline_owner_us - now.wall_us;
    }
    if (readers) *readers = left < own;
    return now.steady + std::chrono::microseconds(left);
}

// ----------------------------------------------------------- PeerClocks

// What PeerClocks logs, logged when it goes: declared before the lock, so
// after the mutex is let go.
class PeerClocks::Notes {
   public:
    Notes() = default;
    Notes(const Notes&) = delete;
    Notes& operator=(const Notes&) = delete;
    ~Notes() {
        for (const auto& [warning, text] : lines_) {
            if (warning) {
                LOG(WARNING) << text;
            } else {
                LOG(INFO) << text;
            }
        }
    }
    // A line, to be logged: `out` writes it.
    template <typename Write>
    void Add(bool warning, Write out) {
        std::ostringstream s;
        out(s);
        lines_.emplace_back(warning, s.str());
    }

   private:
    std::vector<std::pair<bool, std::string>> lines_;
};

const char* PeerClocks::ToString(State state) {
    switch (state) {
        case State::kUnknown:
            return "unknown";
        case State::kStable:
            return "stable";
        case State::kUnstable:
            return "unstable";
    }
    return "?";
}

PeerClocks::Sample PeerClocks::FromTimes(int64_t t1, int64_t owner_us,
                                         int64_t t4) {
    if (t4 < t1) {
        // This host's clock went back meanwhile: no bound; not taken.
        return {.offset_us = 0,
                .error_us = std::numeric_limits<int64_t>::max() / 4};
    }
    const int64_t half = (t4 - t1 + 1) / 2;
    return {.offset_us = owner_us - t1 - (t4 - t1) / 2, .error_us = half};
}

const PeerClocks::Taken* PeerClocks::Best(const std::deque<Taken>& window) {
    const Taken* best = nullptr;
    for (const auto& t : window) {
        if (!best || t.sample.error_us < best->sample.error_us) best = &t;
    }
    return best;
}

void PeerClocks::Unstable(const std::string& owner, Owner& o,
                          Clock::time_point now, const char* why,
                          Notes& notes) {
    if (o.state == State::kStable) {
        notes.Add(true, [&](std::ostream& s) {
            s << "real client: the clock of " << owner
              << " is not known well enough now (" << why
              << "); pulling from it until it is";
        });
    }
    o.state = State::kUnstable;
    o.window.clear();
    o.next = now;
}

bool PeerClocks::Stale(const std::string& owner, Owner& o,
                       Clock::time_point now, Notes& notes) {
    if (o.state != State::kStable || o.window.empty() ||
        now - o.window.back().at <= lm::kPushClockStaleAfter) {
        return false;
    }
    Unstable(owner, o, now, "no sample taken for long", notes);
    return true;
}

PeerClocks::State PeerClocks::Use(const std::string& owner,
                                  Clock::time_point now, bool* added,
                                  bool* start) {
    std::lock_guard lock(mutex_);
    auto [it, inserted] = owners_.try_emplace(owner);
    if (inserted) it->second.next = now;
    it->second.used = now;
    *added = inserted;
    *start = !sampling_;
    sampling_ = true;
    return it->second.state;
}

std::optional<int64_t> PeerClocks::Deadline(const std::string& owner,
                                            int64_t wall_us,
                                            Clock::time_point now,
                                            NoDeadline* why) {
    Notes notes;
    std::lock_guard lock(mutex_);
    auto none = [&](NoDeadline reason) -> std::optional<int64_t> {
        if (why) *why = reason;
        return std::nullopt;
    };
    if (CheckLocalLocked(wall_us, now, notes)) {
        return none(NoDeadline::kUnstable);
    }
    auto it = owners_.find(owner);
    if (it == owners_.end()) return none(NoDeadline::kUnstable);
    Owner& o = it->second;
    if (Stale(owner, o, now, notes)) return none(NoDeadline::kStale);
    if (o.state != State::kStable || o.window.empty()) {
        return none(NoDeadline::kUnstable);
    }
    // Each sample bounds the offset now within its error and what the
    // clocks may have drifted since: the tightest bound taken.
    const Taken* best = nullptr;
    int64_t bound = 0;
    for (const auto& t : o.window) {
        const int64_t b = t.sample.error_us + DriftUs(now - t.at);
        if (!best || b < bound) {
            best = &t;
            bound = b;
        }
    }
    const int64_t budget =
        Us(lm::kPushWriteDeadline) - bound - Us(lm::kPushClockTolerance);
    if (budget < Us(lm::kPushMinWriteBudget)) return none(NoDeadline::kStale);
    return wall_us + best->sample.offset_us + budget;
}

void PeerClocks::Add(const std::string& owner, Sample s, bool refusing,
                     Clock::time_point now) {
    Notes notes;
    std::lock_guard lock(mutex_);
    auto it = owners_.find(owner);
    if (it == owners_.end()) return;  // forgotten meanwhile
    Owner& o = it->second;
    ++samples_;
    auto next = [&] {
        o.next = now + (o.state == State::kStable
                            ? lm::kPushClockSampleEvery
                            : lm::kPushClockUnstableSampleEvery);
    };
    if (refusing) {
        Unstable(owner, o, now, "it says its clock stepped", notes);
        next();
        return;
    }
    if (s.error_us > Us(lm::kPushClockTolerance)) {
        ++discarded_;                 // too slow a round trip to say anything
        Stale(owner, o, now, notes);  // nor does it renew the estimate
        next();
        return;
    }
    if (o.state == State::kUnstable) {
        while (!o.window.empty() &&
               now - o.window.front().at > lm::kPushClockRecoverWithin) {
            o.window.pop_front();
        }
    }
    const Taken* best = Best(o.window);
    const int64_t apart = best ? s.offset_us - best->sample.offset_us : 0;
    const bool agrees =
        !best || (apart <= Us(lm::kPushClockTolerance) + s.error_us +
                               best->sample.error_us &&
                  -apart <= Us(lm::kPushClockTolerance) + s.error_us +
                                best->sample.error_us);
    if (o.state == State::kStable && !agrees) {
        // Not taken either: kPushClockRecoverSamples after it agree first.
        notes.Add(true, [&](std::ostream& out) {
            out << "real client: the clock of " << owner << " moved by "
                << apart / 1000 << " ms against this host's";
        });
        Unstable(owner, o, now, "its clock moved", notes);
        next();
        return;
    }
    if (!agrees) o.window.clear();  // a run of samples that agree anew
    o.window.push_back({.sample = s, .at = now});
    while (o.window.size() > lm::kPushClockSamples) o.window.pop_front();
    if (o.state != State::kStable) {
        const size_t need = o.state == State::kUnknown
                                ? lm::kPushClockFirstSamples
                                : lm::kPushClockRecoverSamples;
        if (o.window.size() >= need) {
            const Taken* b = Best(o.window);
            const bool again = o.state == State::kUnstable;
            notes.Add(false, [&](std::ostream& out) {
                out << "real client: the clock of " << owner << " is "
                    << b->sample.offset_us / 1000
                    << " ms ahead of this host's, within " << b->sample.error_us
                    << " us; pushing to it" << (again ? " again" : "");
            });
            o.state = State::kStable;
        }
    }
    next();
}

void PeerClocks::Failed(const std::string& owner, Clock::time_point now) {
    Notes notes;
    std::lock_guard lock(mutex_);
    auto it = owners_.find(owner);
    if (it == owners_.end()) return;
    Owner& o = it->second;
    ++failed_;
    Stale(owner, o, now, notes);  // an estimate not renewed is not trusted
    o.next =
        now + (o.state == State::kStable ? lm::kPushClockSampleEvery
                                         : lm::kPushClockUnstableSampleEvery);
}

void PeerClocks::MarkUnstable(const std::string& owner, Clock::time_point now) {
    Notes notes;
    std::lock_guard lock(mutex_);
    auto it = owners_.find(owner);
    if (it == owners_.end()) return;
    Unstable(owner, it->second, now, "it refused a push, its clock stepped",
             notes);
}

bool PeerClocks::CheckLocal(int64_t wall_us, Clock::time_point now) {
    Notes notes;
    std::lock_guard lock(mutex_);
    return CheckLocalLocked(wall_us, now, notes);
}

bool PeerClocks::CheckLocalLocked(int64_t wall_us, Clock::time_point now,
                                  Notes& notes) {
    const int64_t anchor = wall_us - SteadyUs(now);
    const auto last = std::exchange(local_, anchor);
    if (!last || !Stepped(anchor - *last)) return false;
    ++local_steps_;
    notes.Add(true, [&](std::ostream& s) {
        s << "real client: this host's wall clock stepped by "
          << (anchor - *last) / 1000
          << " ms; pulling from every owner until their clocks are known "
             "again";
    });
    for (auto& [owner, o] : owners_) {
        if (o.state == State::kUnknown) {
            o.window.clear();
            o.next = now;
        } else {
            Unstable(owner, o, now, "this host's clock stepped", notes);
        }
    }
    return true;
}

std::vector<PeerClocks::Due> PeerClocks::TakeDue(Clock::time_point now,
                                                 bool* over) {
    std::lock_guard lock(mutex_);
    std::vector<Due> due;
    for (auto it = owners_.begin(); it != owners_.end();) {
        Owner& o = it->second;
        if (now - o.used > lm::kPushClockActiveFor) {
            it = owners_.erase(it);
            continue;
        }
        if (o.next <= now) {
            size_t n = 1;
            if (o.state == State::kUnknown &&
                o.window.size() < lm::kPushClockFirstSamples) {
                n = lm::kPushClockFirstSamples - o.window.size();
            }
            due.push_back({.owner = it->first, .samples = n});
            // Not due again before its samples are in (Add, Failed).
            o.next = now + lm::kPushClockUnstableSampleEvery;
        }
        ++it;
    }
    *over = owners_.empty();
    if (*over) sampling_ = false;
    return due;
}

PeerClocks::Clock::duration PeerClocks::UntilDue(Clock::time_point now,
                                                 Clock::duration most) const {
    std::lock_guard lock(mutex_);
    Clock::duration until = most;
    for (const auto& [owner, o] : owners_) {
        until = std::min(until, o.next - now);
    }
    return std::max(until, Clock::duration::zero());
}

void PeerClocks::SamplerEnded() {
    std::lock_guard lock(mutex_);
    sampling_ = false;
}

PeerClocks::Counts PeerClocks::GetCounts() const {
    std::lock_guard lock(mutex_);
    Counts c{.samples = samples_,
             .failed_samples = failed_,
             .discarded_samples = discarded_,
             .local_steps = local_steps_};
    for (const auto& [owner, o] : owners_) {
        ++c.owners[static_cast<size_t>(o.state)];
    }
    return c;
}

PeerClocks::State PeerClocks::StateOf(const std::string& owner) const {
    std::lock_guard lock(mutex_);
    auto it = owners_.find(owner);
    return it == owners_.end() ? State::kUnknown : it->second.state;
}

}  // namespace mooncake::v2::real_client
