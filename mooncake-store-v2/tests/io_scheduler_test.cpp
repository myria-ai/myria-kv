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

// The bucket engine's disk queue (local_engine/io_scheduler.h): the order it
// starts I/O in, and its budget. The engine's use of it is covered by the
// conformance and bucket tests.
#include "local_engine/io_scheduler.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <map>
#include <optional>
#include <vector>

namespace mooncake::v2::local_engine::detail {
namespace {

constexpr uint64_t kKiB = 1ull << 10;
constexpr uint64_t kMiB = 1ull << 20;
// One I/O in flight at a time: anything starts when nothing is in flight,
// and nothing fits beside it.
constexpr IoScheduler::Budget kOneAtATime{.cost = 1, .io_cost = 0};

struct Started {
    Priority priority;
    IoKind kind;
    uint64_t bytes;
};

class IoSchedulerTest : public ::testing::Test {
   protected:
    void Make(std::array<uint32_t, kPriorities> weights,
              IoScheduler::Budget budget) {
        scheduler_.emplace(weights, budget);
        started_.clear();
        finished_ = 0;
    }
    void Queue(Priority p, IoKind kind, uint64_t bytes, int n = 1) {
        for (int i = 0; i < n; ++i) {
            scheduler_->Queue(p, kind, bytes, [this, p, kind, bytes] {
                started_.push_back({p, kind, bytes});
            });
        }
    }
    // Finishes the oldest I/O started and not finished.
    void FinishOne() {
        ASSERT_LT(finished_, started_.size());
        const auto& s = started_[finished_++];
        scheduler_->Finish(s.kind, s.bytes);
    }
    // Runs the disk one I/O at a time until `n` have finished.
    void Run(size_t n) {
        scheduler_->Dispatch();
        while (finished_ < n && finished_ < started_.size()) {
            FinishOne();
            scheduler_->Dispatch();
        }
    }
    std::map<Priority, uint64_t> BytesByPriority(size_t from, size_t to) {
        std::map<Priority, uint64_t> bytes;
        for (size_t i = from; i < to; ++i) {
            bytes[started_[i].priority] += started_[i].bytes;
        }
        return bytes;
    }
    // V is at most every queued tag.
    void ExpectVirtualTimeBelowQueuedTags() {
        for (auto p : {Priority::kP0, Priority::kP1, Priority::kP2}) {
            const double head = scheduler_->HeadTag(p);
            if (head >= 0) EXPECT_LE(scheduler_->VirtualTime(), head);
        }
    }

    std::optional<IoScheduler> scheduler_;
    std::vector<Started> started_;
    size_t finished_ = 0;
};

TEST_F(IoSchedulerTest, SharesTheDiskByWeightWhileAllWait) {
    // One I/O in flight at a time: the order is all that matters.
    Make({16, 4, 1}, kOneAtATime);
    Queue(Priority::kP0, IoKind::kRead, kMiB, 2000);
    Queue(Priority::kP1, IoKind::kRead, kMiB, 2000);
    Queue(Priority::kP2, IoKind::kRead, kMiB, 2000);
    Run(2100);
    auto bytes = BytesByPriority(0, 2100);
    // 16 : 4 : 1 of 2100.
    EXPECT_NEAR(bytes[Priority::kP0] / kMiB, 1600, 2);
    EXPECT_NEAR(bytes[Priority::kP1] / kMiB, 400, 2);
    EXPECT_NEAR(bytes[Priority::kP2] / kMiB, 100, 2);
}

// Reads and writes in one budget: the weights share the disk between
// foreground reads, offload writes and promotion reads.
TEST_F(IoSchedulerTest, ReadsAndWritesShareByWeightToo) {
    Make({16, 4, 1}, kOneAtATime);
    Queue(Priority::kP0, IoKind::kRead, kMiB / 2, 8000);
    Queue(Priority::kP1, IoKind::kWrite, 4 * kMiB, 1000);  // bigger I/O
    Queue(Priority::kP2, IoKind::kRead, kMiB, 1000);
    Run(3000);
    auto bytes = BytesByPriority(0, 3000);
    const double total = static_cast<double>(
        bytes[Priority::kP0] + bytes[Priority::kP1] + bytes[Priority::kP2]);
    EXPECT_NEAR(bytes[Priority::kP0] / total, 16.0 / 21, 0.01);
    EXPECT_NEAR(bytes[Priority::kP1] / total, 4.0 / 21, 0.01);
    EXPECT_NEAR(bytes[Priority::kP2] / total, 1.0 / 21, 0.01);
}

TEST_F(IoSchedulerTest, OneAloneGetsAllOfIt) {
    Make({16, 4, 1}, {.cost = 4 * kMiB});
    Queue(Priority::kP2, IoKind::kRead, kMiB, 100);
    scheduler_->Dispatch();
    EXPECT_EQ(started_.size(), 4u);  // up to the budget, low priority or not
    Run(100);
    EXPECT_EQ(finished_, 100u);
    EXPECT_TRUE(scheduler_->Empty());
}

TEST_F(IoSchedulerTest, SharesByBytesNotByCount) {
    Make({1, 1, 1}, kOneAtATime);
    Queue(Priority::kP0, IoKind::kRead, 4 * kMiB, 100);
    Queue(Priority::kP1, IoKind::kWrite, kMiB, 400);
    Run(250);
    auto bytes = BytesByPriority(0, 250);
    EXPECT_NEAR(static_cast<double>(bytes[Priority::kP0]) /
                    static_cast<double>(bytes[Priority::kP1]),
                1.0, 0.05);
}

// The old clock (V = the largest tag started) let big writes push V up, and
// a foreground read arriving then waited behind the whole background
// backlog. With V the smallest queued tag it goes next.
TEST_F(IoSchedulerTest, ANewForegroundReadGoesAheadOfABackgroundBacklog) {
    Make({16, 4, 1}, kOneAtATime);
    Queue(Priority::kP1, IoKind::kWrite, 116 * kMiB, 20);  // offload
    Queue(Priority::kP2, IoKind::kRead, kMiB, 500);        // promotion
    for (int i = 0; i < 60; ++i) {
        Run(finished_ + 1);
        ExpectVirtualTimeBelowQueuedTags();
    }
    ASSERT_GT(scheduler_->VirtualTime(), 0);
    ASSERT_GT(scheduler_->HeadTag(Priority::kP2), 0);  // a backlog left
    const size_t before = started_.size();
    Queue(Priority::kP0, IoKind::kRead, kMiB);
    ExpectVirtualTimeBelowQueuedTags();
    // Next, or right after the one I/O whose tag is V.
    while (started_.size() < before + 2) Run(finished_ + 1);
    EXPECT_TRUE(started_[before].priority == Priority::kP0 ||
                started_[before + 1].priority == Priority::kP0);
}

TEST_F(IoSchedulerTest, VirtualTimeNeverGoesDownNorAboveAQueuedTag) {
    Make({16, 4, 1}, {.cost = 8 * kMiB, .io_cost = 170 * kKiB});
    uint64_t seed = 1;
    auto next = [&] { return seed = seed * 6364136223846793005ull + 1; };
    double last = 0;
    for (int step = 0; step < 20000; ++step) {
        const uint64_t r = next() >> 33;
        if (r % 3 != 0 || started_.size() == finished_) {
            const auto p = static_cast<Priority>(r % 3);
            const auto kind = r % 2 ? IoKind::kRead : IoKind::kWrite;
            Queue(p, kind, (1 + (r >> 4) % 64) * 64 * 1024);
        } else {
            FinishOne();
        }
        scheduler_->Dispatch();
        EXPECT_GE(scheduler_->VirtualTime(), last);
        last = scheduler_->VirtualTime();
        ExpectVirtualTimeBelowQueuedTags();
    }
}

TEST_F(IoSchedulerTest, AnIdlePriorityComesBackWithoutTakingOver) {
    Make({1, 1, 1}, kOneAtATime);
    // P1 alone for a long time, then P0 arrives.
    Queue(Priority::kP1, IoKind::kWrite, kMiB, 2000);
    Run(1000);
    const size_t from = started_.size();
    Queue(Priority::kP0, IoKind::kRead, kMiB, 1000);
    Run(1000 + 200);
    // Equal weights: from here on they alternate, P0 does not run 1000
    // in a row to catch up.
    auto bytes = BytesByPriority(from, from + 100);
    EXPECT_NEAR(bytes[Priority::kP0] / kMiB, 50, 2);
    EXPECT_NEAR(bytes[Priority::kP1] / kMiB, 50, 2);
}

// One budget, in cost: an I/O costs its bytes plus a fixed part, reads and
// writes together.
TEST_F(IoSchedulerTest, OneBudgetOfCost) {
    const IoScheduler::Budget budget{.cost = 1000 * kKiB,
                                     .io_cost = 100 * kKiB};
    Make({16, 4, 1}, budget);
    Queue(Priority::kP0, IoKind::kRead, 400 * kKiB, 2);
    Queue(Priority::kP1, IoKind::kWrite, 400 * kKiB, 2);
    scheduler_->Dispatch();
    EXPECT_EQ(started_.size(), 2u);  // 500 KiB each: a third would pass 1000
    Make({16, 4, 1}, budget);
    Queue(Priority::kP0, IoKind::kRead, 4 * kKiB, 10);
    Queue(Priority::kP1, IoKind::kWrite, 4 * kKiB, 10);
    scheduler_->Dispatch();
    EXPECT_EQ(started_.size(), 9u);  // 104 KiB each: 9 under 1000, not 250
    Stats stats;
    scheduler_->Fill(stats);
    EXPECT_EQ(stats.disk_reads_in_flight + stats.disk_writes_in_flight, 9u);
    EXPECT_EQ(stats.priorities[0].queued_ops + stats.priorities[1].queued_ops,
              11u);
    EXPECT_EQ(stats.priorities[0].started_ops + stats.priorities[1].started_ops,
              9u);
    EXPECT_EQ(stats.priorities[0].queue_wait.count(),
              stats.priorities[0].started_ops);
    // One done makes room for one more.
    FinishOne();
    scheduler_->Dispatch();
    EXPECT_EQ(started_.size(), 10u);
}

// The engine's budget (32 MiB, 170 KiB an I/O; local-engine.md 3.4): small
// I/O is held by its number, large by its bytes, without a cap on either
// that misjudges the sizes between.
TEST_F(IoSchedulerTest, TheEnginesBudgetHoldsSmallByNumberAndLargeByBytes) {
    const IoScheduler::Budget budget{.cost = 32 * kMiB, .io_cost = 170 * kKiB};
    struct Case {
        uint64_t bytes;
        size_t in_flight;
    };
    for (const Case& c : {Case{4 * kKiB, 188},   // a 4 KiB read
                          Case{84 * kKiB, 129},  // prod's 82.5 KiB value
                          Case{412 * kKiB, 56},  // prod's 410 KiB value
                          Case{kMiB, 27}}) {     // an offload chunk
        Make({16, 4, 1}, budget);
        Queue(Priority::kP0, IoKind::kRead, c.bytes, 1000);
        scheduler_->Dispatch();
        EXPECT_EQ(started_.size(), c.in_flight) << c.bytes / kKiB << " KiB";
    }
}

TEST_F(IoSchedulerTest, NothingOvertakesAHeadThatDoesNotFit) {
    Make({1, 1, 1}, {.cost = 4 * kMiB});
    // Tags (MiB at weight 1): 1; then V = 1, so 1 + 2 = 3 and 1 + 3 = 4.
    Queue(Priority::kP2, IoKind::kRead, kMiB);
    Queue(Priority::kP1, IoKind::kWrite, 2 * kMiB);
    Queue(Priority::kP0, IoKind::kRead, 3 * kMiB);
    scheduler_->Dispatch();
    // 1 MiB, 2 MiB; the 3 MiB one does not fit, and holds everything.
    ASSERT_EQ(started_.size(), 2u);
    EXPECT_DOUBLE_EQ(scheduler_->VirtualTime(), 4.0 * kMiB);
    // Tag max(3, 4) + 0.25 = 4.25: it would fit, but the head goes first,
    // whatever the kind.
    Queue(Priority::kP1, IoKind::kWrite, kMiB / 4);
    scheduler_->Dispatch();
    EXPECT_EQ(started_.size(), 2u);
    FinishOne();
    FinishOne();
    scheduler_->Dispatch();
    ASSERT_EQ(started_.size(), 4u);
    EXPECT_EQ(started_[2].bytes, 3 * kMiB);
    EXPECT_EQ(started_[3].bytes, kMiB / 4);
}

TEST_F(IoSchedulerTest, AnIoOverTheBudgetStartsAloneWhenNothingIsInFlight) {
    Make({16, 4, 1}, {.cost = 32 * kMiB, .io_cost = 170 * kKiB});
    Queue(Priority::kP0, IoKind::kRead, kMiB);
    Queue(Priority::kP1, IoKind::kWrite, 256 * kMiB);  // a full bucket body
    scheduler_->Dispatch();
    // The read goes; the body is over the budget and waits for it.
    ASSERT_EQ(started_.size(), 1u);
    EXPECT_EQ(started_[0].kind, IoKind::kRead);
    FinishOne();
    scheduler_->Dispatch();
    ASSERT_EQ(started_.size(), 2u);
    EXPECT_EQ(started_[1].bytes, 256 * kMiB);
    Queue(Priority::kP0, IoKind::kRead, kMiB);
    scheduler_->Dispatch();
    EXPECT_EQ(started_.size(), 2u);  // over the budget: alone
    FinishOne();
    scheduler_->Dispatch();
    EXPECT_EQ(started_.size(), 3u);
}

// Small I/O comes all the time and keeps I/O in flight: an I/O over the
// budget still starts, and so does one that fits only when little is in
// flight.
TEST_F(IoSchedulerTest, ALargeIoIsNotStarvedBySmallerOnes) {
    for (const uint64_t large : {256 * kMiB, 8 * kMiB, 3 * kMiB}) {
        for (auto kind : {IoKind::kRead, IoKind::kWrite}) {
            Make({16, 4, 1}, {.cost = 4 * kMiB});
            Queue(Priority::kP0, IoKind::kRead, kMiB, 4);
            scheduler_->Dispatch();
            Queue(Priority::kP2, kind, large);
            bool large_started = false;
            for (int step = 0; step < 100000 && !large_started; ++step) {
                FinishOne();
                Queue(Priority::kP0, IoKind::kRead, kMiB);
                scheduler_->Dispatch();
                large_started = std::any_of(
                    started_.begin(), started_.end(), [](const Started& s) {
                        return s.priority == Priority::kP2;
                    });
            }
            EXPECT_TRUE(large_started) << large / kMiB << " MiB";
        }
    }
}

// Once started, an I/O is just in flight: a write backlog fills the
// budget, and a foreground read arriving waits for room, but only for room:
// as I/O ends it goes ahead of the backlog, behind at most the one head
// whose tag is V.
TEST_F(IoSchedulerTest, InFlightIsAllAlikeAndAReadWaitsOnlyForRoom) {
    Make({16, 4, 1}, {.cost = 4 * kMiB});
    Queue(Priority::kP1, IoKind::kWrite, kMiB, 50);
    scheduler_->Dispatch();
    ASSERT_EQ(started_.size(), 4u);  // the whole budget, background or not
    // V is the P1 head's tag, 1.25 MiB at weight 1; the reads' are
    // 1.25 + 1/16 and 1.25 + 2/16, before the next head's 1.5.
    Queue(Priority::kP0, IoKind::kRead, kMiB, 2);
    scheduler_->Dispatch();
    EXPECT_EQ(started_.size(), 4u);  // no room kept for them
    for (size_t n = 5; n <= 7; ++n) {
        FinishOne();
        scheduler_->Dispatch();
        ASSERT_EQ(started_.size(), n);
    }
    EXPECT_EQ(started_[4].priority, Priority::kP1);  // the head at V
    EXPECT_EQ(started_[5].priority, Priority::kP0);
    EXPECT_EQ(started_[6].priority, Priority::kP0);
    Run(52);
    EXPECT_EQ(finished_, 52u);
    EXPECT_TRUE(scheduler_->Empty());
}

TEST_F(IoSchedulerTest, UnlimitedStartsEverything) {
    Make({16, 4, 1}, kOneAtATime);
    Queue(Priority::kP2, IoKind::kRead, kMiB, 5);
    scheduler_->Dispatch();
    EXPECT_EQ(started_.size(), 1u);
    scheduler_->Unlimit();
    scheduler_->Dispatch();
    EXPECT_EQ(started_.size(), 5u);
    Queue(Priority::kP2, IoKind::kWrite, kMiB, 2);
    EXPECT_EQ(started_.size(), 7u);  // at once, without Dispatch
    EXPECT_TRUE(scheduler_->Empty());
}

// Waits are counted up to 5 s: a P1 write often waits more than 50 ms, the
// top bound before, which made every write's p99 read 50 ms.
TEST(DurationHistogramTest, CountsUpToFiveSeconds) {
    DurationHistogram h;
    constexpr uint64_t kMs = 1'000'000;  // ns
    for (uint64_t ns : std::initializer_list<uint64_t>{
             30'000, 49 * kMs, 70 * kMs, 300 * kMs, 1'500 * kMs, 4'999 * kMs,
             6'000 * kMs}) {
        h.Add(ns);
    }
    const auto& b = DurationHistogram::kBoundsUs;
    auto at = [&](uint64_t bound_us) {
        return h.counts[std::find(b.begin(), b.end(), bound_us) - b.begin()];
    };
    EXPECT_EQ(b.back(), 5'000'000u);
    EXPECT_EQ(at(50), 1u);           // 30 us
    EXPECT_EQ(at(50'000), 1u);       // 49 ms
    EXPECT_EQ(at(100'000), 1u);      // 70 ms
    EXPECT_EQ(at(500'000), 1u);      // 300 ms
    EXPECT_EQ(at(2'000'000), 1u);    // 1.5 s
    EXPECT_EQ(at(5'000'000), 1u);    // 4.999 s
    EXPECT_EQ(h.counts.back(), 1u);  // 6 s: above every bound
    EXPECT_EQ(h.count(), 7u);
    EXPECT_EQ(h.max_ns, 6'000 * kMs);
}

}  // namespace
}  // namespace mooncake::v2::local_engine::detail
