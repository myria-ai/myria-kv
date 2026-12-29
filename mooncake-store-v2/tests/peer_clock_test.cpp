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

// Pushes' deadlines on their owners' clocks (mooncake-2.0/push-deadline.md):
// the reader's estimates of its owners' clocks, the owner's conversion of a
// deadline and its own steps, and the test skew, with times given.
#include <gtest/gtest.h>

#include <thread>

#include "mooncake_v2/legacy_master/wire_types.h"
#include "mooncake_v2/real_client/peer_clock.h"

namespace mooncake::v2::real_client {
namespace {

using namespace std::chrono_literals;
namespace lm = legacy_master;
using State = PeerClocks::State;
using Clock = std::chrono::steady_clock;

constexpr int64_t kMs = 1000;  // µs
constexpr int64_t kS = 1000 * kMs;
const std::string kOwner = "10.0.0.2:50052";

// A reader and an owner whose wall clocks are `offset` apart, the owner's
// ahead; samples with a round trip of `rtt` (µs), at steady time `now`.
class PeerClocksTest : public ::testing::Test {
   protected:
    // This host's wall clock: steady + kWall.
    static constexpr int64_t kWall = 1'800'000'000 * kS;
    int64_t Wall() const {
        return kWall + std::chrono::duration_cast<std::chrono::microseconds>(
                           now_.time_since_epoch())
                           .count();
    }
    void Sample(int64_t offset, int64_t rtt = 200, bool refusing = false) {
        const int64_t t1 = Wall();
        const int64_t t4 = t1 + rtt;
        clocks_.Add(kOwner,
                    PeerClocks::FromTimes(t1, t1 + rtt / 2 + offset, t4),
                    refusing, now_);
    }
    State Use() {
        bool added = false, start = false;
        return clocks_.Use(kOwner, now_, &added, &start);
    }
    // Moves on by `d`, as the sampler does, the reads going on.
    void Pass(Clock::duration d) {
        now_ += d;
        Use();
    }

    PeerClocks clocks_;
    Clock::time_point now_ = Clock::time_point{} + 1000s;
};

TEST_F(PeerClocksTest, ASampleIsTheMidpointAndHalfTheRoundTrip) {
    const auto s = PeerClocks::FromTimes(1000, 5'000'600, 1400);
    EXPECT_EQ(s.offset_us, 5'000'600 - 1200);
    EXPECT_EQ(s.error_us, 200);
    // This host's clock went back meanwhile: no bound.
    EXPECT_GT(PeerClocks::FromTimes(1000, 0, 900).error_us, 100 * kMs);
}

TEST_F(PeerClocksTest, ANewOwnerIsSampledThriceAtOnceThenStable) {
    bool added = false, start = false;
    EXPECT_EQ(clocks_.Use(kOwner, now_, &added, &start), State::kUnknown);
    EXPECT_TRUE(added);
    EXPECT_TRUE(start);
    EXPECT_EQ(clocks_.Use(kOwner, now_, &added, &start), State::kUnknown);
    EXPECT_FALSE(added);
    EXPECT_FALSE(start);  // one sampler
    bool over = true;
    auto due = clocks_.TakeDue(now_, &over);
    EXPECT_FALSE(over);
    ASSERT_EQ(due.size(), 1u);
    EXPECT_EQ(due[0].owner, kOwner);
    EXPECT_EQ(due[0].samples, lm::kPushClockFirstSamples);
    EXPECT_FALSE(clocks_.Deadline(kOwner, Wall(), now_));  // not yet
    Sample(5 * kS);
    Sample(5 * kS + 30);
    EXPECT_EQ(clocks_.StateOf(kOwner), State::kUnknown);
    Sample(5 * kS - 20);
    EXPECT_EQ(Use(), State::kStable);
    // A fixed offset, 5 s here, is no matter: taken off.
    const auto d = clocks_.Deadline(kOwner, Wall(), now_);
    ASSERT_TRUE(d);
    // The best sample's (the shortest round trip: all alike, the first).
    EXPECT_EQ(*d, Wall() + 5 * kS + 3 * kS - 100 - 100 * kMs);
    EXPECT_LE(*d, Wall() + 5 * kS + lm::kPushWriteDeadline.count() * kMs -
                      lm::kPushClockTolerance.count() * kMs);
    // Sampled every 10 s while stable.
    due = clocks_.TakeDue(now_, &over);
    EXPECT_TRUE(due.empty());
    EXPECT_EQ(clocks_.UntilDue(now_, 1h), lm::kPushClockSampleEvery);
}

TEST_F(PeerClocksTest, TheShortestRoundTripIsTheEstimate) {
    Use();
    Sample(-2 * kS, 2000);
    Sample(-2 * kS + 900, 2000);
    Sample(-2 * kS + 40, 100);  // the best
    ASSERT_EQ(clocks_.StateOf(kOwner), State::kStable);
    const auto d = clocks_.Deadline(kOwner, Wall(), now_);
    ASSERT_TRUE(d);
    EXPECT_EQ(*d, Wall() - 2 * kS + 40 + 3 * kS - 50 - 100 * kMs);
}

TEST_F(PeerClocksTest, JitterWithinTheToleranceStaysStable) {
    Use();
    for (int i = 0; i < 3; ++i) Sample(0);
    for (int i = 0; i < 40; ++i) {
        Pass(10s);
        Sample((i % 2 ? 1 : -1) * 45 * kMs, 300);
        ASSERT_EQ(clocks_.StateOf(kOwner), State::kStable) << i;
    }
    EXPECT_TRUE(clocks_.Deadline(kOwner, Wall(), now_));
}

TEST_F(PeerClocksTest, AStepMakesItUnstableUntilFourAgreeWithin30s) {
    Use();
    for (int i = 0; i < 3; ++i) Sample(0);
    Pass(10s);
    Sample(2 * kS);  // the owner's clock stepped 2 s
    EXPECT_EQ(Use(), State::kUnstable);
    EXPECT_FALSE(clocks_.Deadline(kOwner, Wall(), now_));
    // Sampled every 2 s now.
    EXPECT_EQ(clocks_.UntilDue(now_, 1h), lm::kPushClockUnstableSampleEvery);
    // The sample that found it moved is not one of them.
    for (int i = 0; i < 3; ++i) {
        Pass(2s);
        Sample(2 * kS + 10);
        EXPECT_EQ(clocks_.StateOf(kOwner), State::kUnstable) << i;
    }
    Pass(2s);
    Sample(2 * kS - 10);  // the fourth that agrees
    EXPECT_EQ(Use(), State::kStable);
    const auto d = clocks_.Deadline(kOwner, Wall(), now_);
    ASSERT_TRUE(d);
    // The freshest of them (round trips alike: the least drift since).
    EXPECT_EQ(*d, Wall() + 2 * kS - 10 + 3 * kS - 100 - 100 * kMs);
}

TEST_F(PeerClocksTest, SamplesThatDisagreeStartTheCountAgain) {
    Use();
    for (int i = 0; i < 3; ++i) Sample(0);
    Pass(10s);
    Sample(1 * kS);
    ASSERT_EQ(clocks_.StateOf(kOwner), State::kUnstable);
    Pass(2s);
    Sample(1 * kS);
    Pass(2s);
    Sample(3 * kS);  // still moving
    Pass(2s);
    Sample(3 * kS);
    Pass(2s);
    Sample(3 * kS);
    EXPECT_EQ(clocks_.StateOf(kOwner), State::kUnstable);  // 3 only
    Pass(2s);
    Sample(3 * kS);
    EXPECT_EQ(clocks_.StateOf(kOwner), State::kStable);
}

TEST_F(PeerClocksTest, FourSamplesOver30sDoNotRecover) {
    Use();
    for (int i = 0; i < 3; ++i) Sample(0);
    Pass(10s);
    Sample(1 * kS);
    for (int i = 0; i < 6; ++i) {
        Pass(11s);  // samples failing in between
        Sample(1 * kS);
        ASSERT_EQ(clocks_.StateOf(kOwner), State::kUnstable) << i;
    }
}

TEST_F(PeerClocksTest, AnOwnerRefusingIsUnstable) {
    Use();
    for (int i = 0; i < 3; ++i) Sample(0);
    Pass(10s);
    Sample(0, 200, /*refusing=*/true);
    EXPECT_EQ(clocks_.StateOf(kOwner), State::kUnstable);
    // Refusing still: its samples do not count.
    for (int i = 0; i < 6; ++i) {
        Pass(2s);
        Sample(0, 200, true);
    }
    EXPECT_EQ(clocks_.StateOf(kOwner), State::kUnstable);
    for (int i = 0; i < 4; ++i) {
        Pass(2s);
        Sample(0);
    }
    EXPECT_EQ(clocks_.StateOf(kOwner), State::kStable);
    // A push it refused.
    clocks_.MarkUnstable(kOwner, now_);
    EXPECT_EQ(clocks_.StateOf(kOwner), State::kUnstable);
    EXPECT_FALSE(clocks_.Deadline(kOwner, Wall(), now_));
}

TEST_F(PeerClocksTest, ASlowSampleIsNotTaken) {
    Use();
    Sample(0, 2 * (100 * kMs + 1));  // error over the tolerance
    Sample(0, 2 * (100 * kMs + 1));
    Sample(0, 2 * (100 * kMs + 1));
    EXPECT_EQ(clocks_.StateOf(kOwner), State::kUnknown);
    EXPECT_EQ(clocks_.GetCounts().discarded_samples, 3u);
    for (int i = 0; i < 3; ++i) Sample(0);
    EXPECT_EQ(clocks_.StateOf(kOwner), State::kStable);
}

TEST_F(PeerClocksTest, AStepOfThisHostsClockMakesEveryOwnerUnstable) {
    Use();
    for (int i = 0; i < 3; ++i) Sample(0);
    EXPECT_FALSE(clocks_.CheckLocal(Wall(), now_));
    now_ += 1s;
    EXPECT_FALSE(clocks_.CheckLocal(Wall() + 50 * kMs, now_));  // within
    // A push at the moment it steps: not pushed.
    now_ += 1s;
    EXPECT_FALSE(clocks_.Deadline(kOwner, Wall() + 2 * kS, now_));
    EXPECT_EQ(clocks_.StateOf(kOwner), State::kUnstable);
    EXPECT_EQ(clocks_.GetCounts().local_steps, 1u);
    // Sampled on the new clock (2 s ahead): the owner 2 s behind it.
    for (int i = 0; i < 4; ++i) {
        Pass(2s);
        const int64_t t1 = Wall() + 2 * kS;
        clocks_.Add(kOwner,
                    PeerClocks::FromTimes(t1, t1 + 100 - 2 * kS, t1 + 200),
                    false, now_);
        EXPECT_FALSE(clocks_.CheckLocal(Wall() + 2 * kS, now_));
    }
    EXPECT_EQ(clocks_.StateOf(kOwner), State::kStable);
    const auto d = clocks_.Deadline(kOwner, Wall() + 2 * kS, now_);
    ASSERT_TRUE(d);
    // On the owner's clock, unchanged.
    EXPECT_EQ(*d, Wall() + 3 * kS - 100 - 100 * kMs);
}

TEST_F(PeerClocksTest, OwnersNotReadAreForgottenAndTheSamplerEnds) {
    Use();
    for (int i = 0; i < 3; ++i) Sample(0);
    bool over = false;
    now_ += lm::kPushClockSampleEvery;
    EXPECT_EQ(clocks_.TakeDue(now_, &over).size(), 1u);  // read 10 s ago
    Sample(0);
    now_ += lm::kPushClockActiveFor;
    EXPECT_TRUE(clocks_.TakeDue(now_, &over).empty());
    EXPECT_TRUE(over);
    EXPECT_EQ(clocks_.GetCounts().owners[0] + clocks_.GetCounts().owners[1] +
                  clocks_.GetCounts().owners[2],
              0u);
    // Read again: unknown, a sampler started anew.
    bool added = false, start = false;
    EXPECT_EQ(clocks_.Use(kOwner, now_, &added, &start), State::kUnknown);
    EXPECT_TRUE(added);
    EXPECT_TRUE(start);
}

TEST_F(PeerClocksTest, AnEstimateNotRenewedForLongIsNotTrusted) {
    Use();
    for (int i = 0; i < 3; ++i) Sample(0);
    for (int i = 0; i < 3; ++i) {
        Pass(10s);
        clocks_.Failed(kOwner, now_);
        ASSERT_EQ(clocks_.StateOf(kOwner), State::kStable) << i;
    }
    Pass(10s);  // 40 s since the last sample taken
    clocks_.Failed(kOwner, now_);
    EXPECT_EQ(clocks_.StateOf(kOwner), State::kUnstable);
}

// Samples answered too slowly to be taken do not renew the estimate either:
// a slow owner is not kept stable on an old one.
TEST_F(PeerClocksTest, DiscardedSamplesDoNotRenewTheEstimate) {
    Use();
    for (int i = 0; i < 3; ++i) Sample(0);
    for (int i = 0; i < 3; ++i) {
        Pass(10s);
        Sample(0, 2 * (100 * kMs + 1));  // discarded
        ASSERT_EQ(clocks_.StateOf(kOwner), State::kStable) << i;
    }
    Pass(10s);
    Sample(0, 2 * (100 * kMs + 1));
    EXPECT_EQ(clocks_.StateOf(kOwner), State::kUnstable);
    EXPECT_EQ(clocks_.GetCounts().discarded_samples, 4u);
}

// Clocks slewed (chrony, up to lm::kPushClockMaxSlewPpm, the steady clock
// slewed alike: no step seen) drift apart: the deadline sent is earlier by
// what they may have drifted since the sample it rests on, so that the
// owner's writes still start at most kPushWriteDeadline after the push on
// the reader's clock. Too little left: pulled; past
// lm::kPushClockStaleAfter: unstable.
TEST_F(PeerClocksTest, TheDeadlineAllowsForDriftSinceTheSample) {
    Use();
    for (int i = 0; i < 3; ++i) Sample(1 * kS);
    const int64_t full = Wall() + 1 * kS + 3 * kS - 100 - 100 * kMs;
    auto d = clocks_.Deadline(kOwner, Wall(), now_);
    ASSERT_TRUE(d);
    EXPECT_EQ(*d, full);
    // 9 s on: 9 × 83.333 ms.
    Pass(9s);
    PeerClocks::NoDeadline why{};
    d = clocks_.Deadline(kOwner, Wall(), now_, &why);
    ASSERT_TRUE(d);
    EXPECT_EQ(*d, Wall() + 1 * kS + 3 * kS - 100 - 9 * 83333 - 100 * kMs);
    // Whatever the true offset drifted to meanwhile, within the bound, the
    // writes start at most 3 s after the push on the reader's clock.
    for (int64_t drift : {-9 * 83333, 0, 9 * 83333}) {
        const int64_t owner_now = Wall() + 1 * kS + drift;
        EXPECT_LE(*d - owner_now, 3 * kS) << drift;
    }
    // A fresher sample, slower: its bound is the tighter one (1 ms + 0).
    Sample(1 * kS + 500, 2000);
    d = clocks_.Deadline(kOwner, Wall(), now_);
    ASSERT_TRUE(d);
    EXPECT_EQ(*d, Wall() + 1 * kS + 500 + 3 * kS - 1000 - 100 * kMs);
    // No sample taken for 21 s: 1.15 s left, still sent.
    Pass(21s);
    d = clocks_.Deadline(kOwner, Wall(), now_, &why);
    ASSERT_TRUE(d);
    EXPECT_GE(*d - (Wall() + 1 * kS + 500),
              lm::kPushMinWriteBudget.count() * kMs);
    // 23 s: under kPushMinWriteBudget left, not sent (stable still).
    Pass(2s);
    EXPECT_FALSE(clocks_.Deadline(kOwner, Wall(), now_, &why));
    EXPECT_EQ(why, PeerClocks::NoDeadline::kStale);
    EXPECT_EQ(clocks_.StateOf(kOwner), State::kStable);
    // Past 30 s: unstable.
    Pass(8s);
    why = PeerClocks::NoDeadline::kUnstable;
    EXPECT_FALSE(clocks_.Deadline(kOwner, Wall(), now_, &why));
    EXPECT_EQ(why, PeerClocks::NoDeadline::kStale);
    EXPECT_EQ(clocks_.StateOf(kOwner), State::kUnstable);
    // Not stable: kUnstable.
    EXPECT_FALSE(clocks_.Deadline(kOwner, Wall(), now_, &why));
    EXPECT_EQ(why, PeerClocks::NoDeadline::kUnstable);
}

// ---------------------------------------------------------- the owner

TEST(OwnerClockTest, TheEarlierOfItsOwnAndTheReadersDeadline) {
    OwnerClock::Now now{.steady = Clock::time_point{} + 100s,
                        .wall_us = 1'800'000'000 * kS};
    bool readers = true;
    // Far off: its own, 3 s from taking it.
    EXPECT_EQ(OwnerClock::Deadline(now, now.wall_us + 60 * kS, &readers),
              now.steady + lm::kPushWriteDeadline);
    EXPECT_FALSE(readers);
    // The reader's, earlier: a push taken 2 s late has 1 s left.
    EXPECT_EQ(OwnerClock::Deadline(now, now.wall_us + 1 * kS, &readers),
              now.steady + 1s);
    EXPECT_TRUE(readers);
    // Past already: now, nothing written.
    EXPECT_EQ(OwnerClock::Deadline(now, now.wall_us - 5 * kS, &readers),
              now.steady);
    EXPECT_TRUE(readers);
    // Any value said: no overflow.
    EXPECT_EQ(OwnerClock::Deadline(now, INT64_MIN, &readers), now.steady);
    EXPECT_EQ(OwnerClock::Deadline(now, INT64_MAX, &readers),
              now.steady + lm::kPushWriteDeadline);
}

TEST(OwnerClockTest, AStepIsRefusedFor30s) {
    PushClock wall;
    OwnerClock owner(&wall);
    EXPECT_FALSE(owner.Read().refusing);
    EXPECT_FALSE(owner.Read().refusing);
    wall.SetSkew({.ms = 2000});
    EXPECT_TRUE(owner.Read().refusing);
    EXPECT_TRUE(owner.Read().refusing);  // the 30 s from the step
    EXPECT_EQ(owner.steps(), 1u);
    wall.SetSkew({.ms = 2050});  // within the tolerance: not a step
    EXPECT_TRUE(owner.Read().refusing);
    EXPECT_EQ(owner.steps(), 1u);
}

TEST(ClockStepDetectorTest, MovesBeyondTheToleranceOnly) {
    ClockStepDetector d;
    const auto t = Clock::time_point{} + 50s;
    EXPECT_FALSE(d.Check(1000 * kS, t));
    EXPECT_FALSE(d.Check(1001 * kS + 99 * kMs, t + 1s));  // +99 ms
    EXPECT_TRUE(d.Check(1002 * kS + 300 * kMs, t + 2s));  // +201 ms
    EXPECT_FALSE(d.Check(1003 * kS + 300 * kMs, t + 3s));
    EXPECT_TRUE(d.Check(1003 * kS, t + 4s));  // back 1.3 s
    // The tolerance does not widen over a quiet time (a slew moves both
    // clocks alike).
    EXPECT_TRUE(d.Check(1403 * kS + 150 * kMs, t + 404s));
}

// ------------------------------------------------------- the test skew

TEST(PushClockTest, ParsesTheSkew) {
    auto s = PushClock::ParseSkew("");
    ASSERT_TRUE(s);
    EXPECT_EQ(s->ms, 0);
    EXPECT_EQ(s->after_s, 0);
    s = PushClock::ParseSkew("5000");
    ASSERT_TRUE(s);
    EXPECT_EQ(s->ms, 5000);
    EXPECT_EQ(s->after_s, 0);
    s = PushClock::ParseSkew("2000@600");
    ASSERT_TRUE(s);
    EXPECT_EQ(s->ms, 2000);
    EXPECT_EQ(s->after_s, 600);
    s = PushClock::ParseSkew("-300@5");
    ASSERT_TRUE(s);
    EXPECT_EQ(s->ms, -300);
    EXPECT_EQ(s->after_s, 5);
    s = PushClock::ParseSkew("+7");
    ASSERT_TRUE(s);
    EXPECT_EQ(s->ms, 7);
    for (const char* bad : {"x", "1.5", "1@", "@5", "1@-2", "1@x", "-", "1@2@3",
                            "12345678901", "1@12345678", " 1"}) {
        EXPECT_FALSE(PushClock::ParseSkew(bad)) << bad;
    }
}

TEST(PushClockTest, TheSkewFromItsTimeOn) {
    const auto system = [] {
        return std::chrono::duration_cast<std::chrono::microseconds>(
                   std::chrono::system_clock::now().time_since_epoch())
            .count();
    };
    PushClock none;
    EXPECT_LT(std::abs(none.WallUs() - system()), 50 * kMs);
    PushClock ahead({.ms = 5000});
    EXPECT_LT(std::abs(ahead.WallUs() - system() - 5 * kS), 50 * kMs);
    PushClock later({.ms = -2000, .after_s = 1});
    EXPECT_LT(std::abs(later.WallUs() - system()), 50 * kMs);
    std::this_thread::sleep_for(1100ms);
    EXPECT_LT(std::abs(later.WallUs() - system() + 2 * kS), 50 * kMs);
}

}  // namespace
}  // namespace mooncake::v2::real_client
