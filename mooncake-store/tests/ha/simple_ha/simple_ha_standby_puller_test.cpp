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

#include "ha/simple_ha/simple_ha_standby_puller.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "ha/simple_ha/simple_ha_metrics.h"

namespace mooncake::ha::simple_ha {
namespace {

ObjectRecord MakeObject(const std::string& key) {
    ObjectRecord record;
    record.tenant_id = TenantId("tenant");
    record.key = key;
    record.size = 1;
    return record;
}

WalEntry MakeSet(WalSeq seq, const std::string& key) {
    return WalEntry{seq, WalOp::kSetObject, MakeObject(key)};
}

SimpleHAConfig MakeConfig() {
    SimpleHAConfig config;
    config.pull_interval_ms = 1;
    return config;
}

bool WaitFor(const std::function<bool()>& predicate,
             std::chrono::milliseconds timeout =
                 std::chrono::milliseconds(2000)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    return predicate();
}

TEST(SimpleHAStandbyPullerTest, AppliesPullBatchesAndAdvancesApplied) {
    LocalCheckpoint checkpoint;
    std::atomic<int> calls{0};
    SimpleHAStandbyPuller puller(
        MakeConfig(), checkpoint,
        [&](const IncarnationId& session, WalSeq from_seq, size_t) {
            EXPECT_EQ(session, "inc-1");
            ++calls;
            if (from_seq == 1) {
                SimpleHAPullBatch batch;
                batch.status = SimpleHAPullStatus::kOk;
                batch.entries = {MakeSet(1, "key-1"), MakeSet(2, "key-2")};
                batch.next_seq = 3;
                batch.last_seq = 2;
                batch.incarnation = "inc-1";
                return tl::expected<SimpleHAPullBatch, std::string>(batch);
            }
            SimpleHAPullBatch caught_up;
            caught_up.status = SimpleHAPullStatus::kCaughtUp;
            caught_up.next_seq = from_seq;
            caught_up.last_seq = 2;
            caught_up.incarnation = "inc-1";
            return tl::expected<SimpleHAPullBatch, std::string>(caught_up);
        },
        nullptr);
    puller.SetSession("inc-1");
    ASSERT_TRUE(puller.Start());

    EXPECT_TRUE(WaitFor([&] { return checkpoint.applied_seq() == 2; }));
    EXPECT_EQ(checkpoint.ObjectCount(), 2u);
    EXPECT_TRUE(checkpoint.FindObject(TenantId("tenant"), "key-1"));
    EXPECT_TRUE(checkpoint.FindObject(TenantId("tenant"), "key-2"));
    puller.Stop();
    EXPECT_GT(calls.load(), 0);
}

// The leader keeps writing: a batch that stops short of the leader's last
// sequence leaves the checkpoint behind until a later pull catches up.
TEST(SimpleHAStandbyPullerTest, RecordsWhetherPullsCaughtUpWithLeader) {
    LocalCheckpoint checkpoint;
    checkpoint.BeginMerge("inc-1", 0);
    ASSERT_TRUE(checkpoint.MarkMergeInstalled());
    ASSERT_TRUE(checkpoint.CompleteMerge());
    ASSERT_FALSE(checkpoint.wal_caught_up());

    std::atomic<WalSeq> leader_last{3};
    std::atomic<bool> behind_seen{false};
    SimpleHAStandbyPuller puller(
        MakeConfig(), checkpoint,
        [&](const IncarnationId&, WalSeq from_seq, size_t) {
            SimpleHAPullBatch batch;
            batch.incarnation = "inc-1";
            batch.last_seq = leader_last.load();
            if (from_seq > batch.last_seq) {
                batch.status = SimpleHAPullStatus::kCaughtUp;
                batch.next_seq = from_seq;
            } else {
                // One entry per pull.
                batch.status = SimpleHAPullStatus::kOk;
                batch.entries = {
                    MakeSet(from_seq, "key-" + std::to_string(from_seq))};
                batch.next_seq = from_seq + 1;
                if (from_seq < batch.last_seq) {
                    behind_seen.store(!checkpoint.wal_caught_up());
                }
            }
            return tl::expected<SimpleHAPullBatch, std::string>(batch);
        },
        nullptr);
    puller.SetSession("inc-1");
    ASSERT_TRUE(puller.Start());

    EXPECT_TRUE(WaitFor([&] {
        return checkpoint.applied_seq() == 3 && checkpoint.wal_caught_up();
    }));
    EXPECT_TRUE(behind_seen.load());
    puller.Stop();
}

TEST(SimpleHAStandbyPullerTest, RetriesSameFromSeqAfterTransportFailure) {
    LocalCheckpoint checkpoint;
    std::atomic<int> calls{0};
    std::mutex mutex;
    std::vector<WalSeq> requested;
    SimpleHAStandbyPuller puller(
        MakeConfig(), checkpoint,
        [&](const IncarnationId&, WalSeq from_seq, size_t) {
            {
                std::lock_guard<std::mutex> lock(mutex);
                requested.push_back(from_seq);
            }
            if (++calls <= 2) {
                return tl::expected<SimpleHAPullBatch, std::string>(
                    tl::make_unexpected(std::string("transport error")));
            }
            SimpleHAPullBatch batch;
            batch.status = SimpleHAPullStatus::kOk;
            batch.entries = {MakeSet(1, "key-1")};
            batch.next_seq = 2;
            batch.last_seq = 1;
            batch.incarnation = "inc-1";
            return tl::expected<SimpleHAPullBatch, std::string>(batch);
        },
        nullptr);
    puller.SetSession("inc-1");
    ASSERT_TRUE(puller.Start());

    EXPECT_TRUE(WaitFor([&] { return checkpoint.applied_seq() == 1; }));
    puller.Stop();
    // The two failed pulls and the retry that succeeded all ask for seq 1;
    // after it the standby goes on with seq 2 at once.
    ASSERT_GE(requested.size(), 3u);
    for (size_t i = 0; i < 3; ++i) {
        EXPECT_EQ(requested[i], 1u) << "request " << i;
    }
}

TEST(SimpleHAStandbyPullerTest, GapRequestsResyncAndClearsSession) {
    LocalCheckpoint checkpoint;
    std::atomic<int> resync_count{0};
    std::atomic<int> resync_status{0};
    SimpleHAStandbyPuller puller(
        MakeConfig(), checkpoint,
        [&](const IncarnationId&, WalSeq, size_t) {
            SimpleHAPullBatch batch;
            batch.status = SimpleHAPullStatus::kGap;
            batch.last_seq = 99;
            batch.incarnation = "inc-2";
            return tl::expected<SimpleHAPullBatch, std::string>(batch);
        },
        [&](const IncarnationId& incarnation, SimpleHAPullStatus status) {
            EXPECT_EQ(incarnation, "inc-2");
            resync_status.store(static_cast<int>(status));
            ++resync_count;
        });
    puller.SetSession("inc-1");
    ASSERT_TRUE(puller.Start());

    EXPECT_TRUE(WaitFor([&] { return resync_count.load() > 0; }));
    EXPECT_EQ(resync_status.load(),
              static_cast<int>(SimpleHAPullStatus::kGap));
    EXPECT_EQ(checkpoint.applied_seq(), 0u);
    puller.Stop();
}

// Metrics are process wide, so the checks below compare deltas.
TEST(SimpleHAStandbyPullerTest, CountsTransportFailuresAndPublishesLag) {
    auto& metrics = SimpleHAMetrics::instance();
    const int64_t errors_before = metrics.pull_errors_total.value();
    LocalCheckpoint checkpoint;
    checkpoint.BeginMerge("inc-1", 0);
    ASSERT_TRUE(checkpoint.MarkMergeInstalled());
    ASSERT_TRUE(checkpoint.CompleteMerge());
    std::atomic<int> calls{0};
    std::atomic<int64_t> lag_after_first{-1};
    SimpleHAStandbyPuller puller(
        MakeConfig(), checkpoint,
        [&](const IncarnationId&, WalSeq from_seq, size_t) {
            if (from_seq == 2 && lag_after_first.load() < 0) {
                // The apply thread applies entry 1 while entry 2 is pulled;
                // entry 2 cannot be applied before this pull returns, so the
                // lag it published after entry 1 holds still.
                WaitFor([&] {
                    return checkpoint.applied_seq() >= 1 &&
                           metrics.replication_lag_entries.value() == 4;
                });
                lag_after_first.store(metrics.replication_lag_entries.value());
            }
            if (++calls <= 3) {
                return tl::expected<SimpleHAPullBatch, std::string>(
                    tl::make_unexpected(std::string("transport error")));
            }
            // One entry per pull while the leader is at 5.
            SimpleHAPullBatch batch;
            batch.incarnation = "inc-1";
            batch.last_seq = 5;
            if (from_seq > 5) {
                batch.status = SimpleHAPullStatus::kCaughtUp;
                batch.next_seq = from_seq;
            } else {
                batch.status = SimpleHAPullStatus::kOk;
                batch.entries = {
                    MakeSet(from_seq, "key-" + std::to_string(from_seq))};
                batch.next_seq = from_seq + 1;
            }
            return tl::expected<SimpleHAPullBatch, std::string>(batch);
        },
        nullptr);
    puller.SetSession("inc-1");
    ASSERT_TRUE(puller.Start());

    EXPECT_TRUE(WaitFor([&] { return checkpoint.applied_seq() == 5; }));
    EXPECT_TRUE(
        WaitFor([&] { return metrics.replication_lag_entries.value() == 0; }));
    puller.Stop();
    EXPECT_EQ(metrics.pull_errors_total.value() - errors_before, 3);
    // After the first entry the leader was 4 entries ahead.
    EXPECT_EQ(lag_after_first.load(), 4);
}

TEST(SimpleHAStandbyPullerTest, CountsResyncsByCause) {
    auto& metrics = SimpleHAMetrics::instance();
    const int64_t resyncs_before = metrics.resyncs_total.value();
    const int64_t overruns_before = metrics.ring_overruns_total.value();
    const int64_t invalidations_before =
        metrics.session_invalidations_total.value();
    for (const auto status :
         {SimpleHAPullStatus::kGap, SimpleHAPullStatus::kSessionMismatch}) {
        LocalCheckpoint checkpoint;
        std::atomic<int> resyncs{0};
        SimpleHAStandbyPuller puller(
            MakeConfig(), checkpoint,
            [&](const IncarnationId&, WalSeq, size_t) {
                SimpleHAPullBatch batch;
                batch.status = status;
                batch.incarnation = "inc-2";
                return tl::expected<SimpleHAPullBatch, std::string>(batch);
            },
            [&](const IncarnationId&, SimpleHAPullStatus) { ++resyncs; });
        puller.SetSession("inc-1");
        ASSERT_TRUE(puller.Start());
        // The session is cleared on a resync, so one resync per run.
        ASSERT_TRUE(WaitFor([&] { return resyncs.load() == 1; }));
        puller.Stop();
    }
    EXPECT_EQ(metrics.resyncs_total.value() - resyncs_before, 2);
    EXPECT_EQ(metrics.ring_overruns_total.value() - overruns_before, 1);
    EXPECT_EQ(
        metrics.session_invalidations_total.value() - invalidations_before, 1);
}

// With long polling the standby pulls again at once after entries and after
// a caught-up answer the leader held for the pull interval; it waits one
// interval only after an early caught-up answer or a failed pull.
TEST(SimpleHAStandbyPullerTest, PullsAgainAtOnceAfterEntriesOrAHeldAnswer) {
    SimpleHAConfig config;
    config.pull_interval_ms = 400;
    LocalCheckpoint checkpoint;
    checkpoint.BeginMerge("inc-1", 0);
    ASSERT_TRUE(checkpoint.MarkMergeInstalled());
    ASSERT_TRUE(checkpoint.CompleteMerge());

    std::mutex mutex;
    std::vector<std::chrono::steady_clock::time_point> pulls;
    SimpleHAStandbyPuller puller(
        config, checkpoint,
        [&](const IncarnationId&, WalSeq from_seq, size_t) {
            {
                std::lock_guard<std::mutex> lock(mutex);
                pulls.push_back(std::chrono::steady_clock::now());
            }
            SimpleHAPullBatch batch;
            batch.incarnation = "inc-1";
            if (from_seq <= 3) {
                // Three pulls with one entry each.
                batch.status = SimpleHAPullStatus::kOk;
                batch.entries = {
                    MakeSet(from_seq, "k" + std::to_string(from_seq))};
                batch.next_seq = from_seq + 1;
                batch.last_seq = 3;
            } else {
                // A leader holding the pull: caught up after the interval.
                // Not under the mutex: the test thread polls it, and the
                // puller re-takes it at once for the next pull.
                std::this_thread::sleep_for(std::chrono::milliseconds(400));
                batch.status = SimpleHAPullStatus::kCaughtUp;
                batch.next_seq = from_seq;
                batch.last_seq = 3;
            }
            return tl::expected<SimpleHAPullBatch, std::string>(batch);
        },
        nullptr);
    puller.SetSession("inc-1");
    ASSERT_TRUE(puller.Start());
    ASSERT_TRUE(WaitFor(
        [&] {
            std::lock_guard<std::mutex> lock(mutex);
            return pulls.size() >= 6;
        },
        std::chrono::milliseconds(5000)));
    puller.Stop();
    std::lock_guard<std::mutex> lock(mutex);
    // Entries: no interval between pulls 1-4.
    EXPECT_LT(pulls[3] - pulls[0], std::chrono::milliseconds(200));
    // Held caught-up answers (400ms each): the next pull follows at once.
    EXPECT_LT(pulls[5] - pulls[4], std::chrono::milliseconds(550));
    EXPECT_EQ(checkpoint.applied_seq(), 3u);
}

TEST(SimpleHAStandbyPullerTest, WaitsAnIntervalAfterAnEarlyCaughtUpAnswer) {
    SimpleHAConfig config;
    config.pull_interval_ms = 300;
    LocalCheckpoint checkpoint;
    checkpoint.BeginMerge("inc-1", 0);
    ASSERT_TRUE(checkpoint.MarkMergeInstalled());
    ASSERT_TRUE(checkpoint.CompleteMerge());

    std::mutex mutex;
    std::vector<std::chrono::steady_clock::time_point> pulls;
    SimpleHAStandbyPuller puller(
        config, checkpoint,
        [&](const IncarnationId&, WalSeq from_seq, size_t) {
            std::lock_guard<std::mutex> lock(mutex);
            pulls.push_back(std::chrono::steady_clock::now());
            // A leader that does not hold pulls.
            SimpleHAPullBatch batch;
            batch.incarnation = "inc-1";
            batch.status = SimpleHAPullStatus::kCaughtUp;
            batch.next_seq = from_seq;
            batch.last_seq = 0;
            return tl::expected<SimpleHAPullBatch, std::string>(batch);
        },
        nullptr);
    puller.SetSession("inc-1");
    ASSERT_TRUE(puller.Start());
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    puller.Stop();
    std::lock_guard<std::mutex> lock(mutex);
    // About one pull per interval, not a busy loop.
    EXPECT_GE(pulls.size(), 2u);
    EXPECT_LE(pulls.size(), 5u);
}

TEST(SimpleHAStandbyPullerTest, StopsCleanlyWithoutSession) {
    LocalCheckpoint checkpoint;
    std::atomic<int> calls{0};
    SimpleHAStandbyPuller puller(
        MakeConfig(), checkpoint,
        [&](const IncarnationId&, WalSeq, size_t) {
            ++calls;
            return tl::expected<SimpleHAPullBatch, std::string>(
                tl::make_unexpected(std::string("unexpected")));
        },
        nullptr);
    ASSERT_TRUE(puller.Start());
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    puller.Stop();
    EXPECT_FALSE(puller.running());
    EXPECT_EQ(calls.load(), 0);
}

// A leader at `last` that answers two entries per pull, keyed
// "<prefix>-<seq>".
SimpleHAPullBatch TwoEntries(WalSeq from_seq, WalSeq last,
                             const std::string& prefix,
                             const IncarnationId& incarnation) {
    SimpleHAPullBatch batch;
    batch.incarnation = incarnation;
    batch.last_seq = last;
    if (from_seq > last) {
        batch.status = SimpleHAPullStatus::kCaughtUp;
        batch.next_seq = from_seq;
        return batch;
    }
    batch.status = SimpleHAPullStatus::kOk;
    for (WalSeq seq = from_seq; seq <= std::min(from_seq + 1, last); ++seq) {
        batch.entries.push_back(
            MakeSet(seq, prefix + "-" + std::to_string(seq)));
    }
    batch.next_seq = batch.entries.back().seq + 1;
    return batch;
}

// Holds the sync gate from the test thread once the first pull is in
// flight: the pull thread reads its starting cursor under the gate before it.
struct GateHeldAfterFirstPull {
    std::atomic<bool> pulling{false};
    std::atomic<bool> held{false};

    // In the pull callback: the first call waits for the test to hold the
    // gate.
    void OnPull() {
        if (!pulling.exchange(true)) {
            while (!held.load()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }
    }

    // On the test thread.
    std::unique_lock<std::shared_mutex> Hold(SimpleHASyncGate& gate) {
        EXPECT_TRUE(WaitFor([&] { return pulling.load(); }));
        auto lock = gate.Enter();
        held.store(true);
        return lock;
    }
};

// The next batch is pulled while one is applied, but no further: one batch
// is applied, one waits in the slot. Here the gate is held, so the first
// batch waits to be applied and the second in the slot.
TEST(SimpleHAStandbyPullerTest, PullsTheNextBatchWhileApplying) {
    LocalCheckpoint checkpoint;
    SimpleHASyncGate gate;
    GateHeldAfterFirstPull hold;
    std::mutex mutex;
    std::vector<WalSeq> requested;
    SimpleHAStandbyPuller puller(
        MakeConfig(), checkpoint,
        [&](const IncarnationId&, WalSeq from_seq, size_t) {
            {
                std::lock_guard<std::mutex> lock(mutex);
                requested.push_back(from_seq);
            }
            hold.OnPull();
            return tl::expected<SimpleHAPullBatch, std::string>(
                TwoEntries(from_seq, 6, "key", "inc-1"));
        },
        nullptr, &gate);
    puller.SetSession("inc-1");
    ASSERT_TRUE(puller.Start());
    auto held = hold.Hold(gate);
    ASSERT_TRUE(WaitFor([&] {
        std::lock_guard<std::mutex> lock(mutex);
        return requested.size() >= 2;
    }));
    // Give a third pull the time to show up, if the slot let it.
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    {
        std::lock_guard<std::mutex> lock(mutex);
        EXPECT_EQ(requested, (std::vector<WalSeq>{1, 3}));
    }
    EXPECT_EQ(checkpoint.applied_seq(), 0u);

    held.unlock();
    EXPECT_TRUE(WaitFor([&] { return checkpoint.applied_seq() == 6; }));
    puller.Stop();
    std::lock_guard<std::mutex> lock(mutex);
    ASSERT_GE(requested.size(), 3u);
    EXPECT_EQ(requested[2], 5u);
    EXPECT_EQ(checkpoint.ObjectCount(), 6u);
}

// A session change drops the batches pulled for the old one, the one waiting
// in the slot and the one waiting to be applied, and pulls again from
// applied + 1 for the new one.
TEST(SimpleHAStandbyPullerTest, SessionChangeDropsTheBatchesPulledBefore) {
    LocalCheckpoint checkpoint;
    SimpleHASyncGate gate;
    GateHeldAfterFirstPull hold;
    std::mutex mutex;
    std::vector<std::pair<IncarnationId, WalSeq>> requested;
    SimpleHAStandbyPuller puller(
        MakeConfig(), checkpoint,
        [&](const IncarnationId& session, WalSeq from_seq, size_t) {
            {
                std::lock_guard<std::mutex> lock(mutex);
                requested.emplace_back(session, from_seq);
            }
            hold.OnPull();
            return tl::expected<SimpleHAPullBatch, std::string>(
                session == "inc-1" ? TwoEntries(from_seq, 6, "old", session)
                                   : TwoEntries(from_seq, 4, "new", session));
        },
        nullptr, &gate);
    puller.SetSession("inc-1");
    ASSERT_TRUE(puller.Start());
    auto held = hold.Hold(gate);
    ASSERT_TRUE(WaitFor([&] {
        std::lock_guard<std::mutex> lock(mutex);
        return requested.size() >= 2;
    }));
    // Batch 1-2 waits for the gate, batch 3-4 in the slot.
    puller.SetSession("inc-2");
    held.unlock();

    EXPECT_TRUE(WaitFor([&] {
        return checkpoint.applied_seq() == 4 &&
               checkpoint.FindObject(TenantId("tenant"), "new-4").has_value();
    }));
    puller.Stop();
    for (WalSeq seq = 1; seq <= 4; ++seq) {
        EXPECT_FALSE(checkpoint.FindObject(TenantId("tenant"),
                                           "old-" + std::to_string(seq)))
            << seq;
        EXPECT_TRUE(checkpoint.FindObject(TenantId("tenant"),
                                          "new-" + std::to_string(seq)))
            << seq;
    }
    std::lock_guard<std::mutex> lock(mutex);
    const auto first_new =
        std::find_if(requested.begin(), requested.end(),
                     [](const auto& pull) { return pull.first == "inc-2"; });
    ASSERT_NE(first_new, requested.end());
    EXPECT_EQ(first_new->second, 1u);
}

// A batch that does not continue applied (here it starts at 5) fails to
// apply: one resync, and the batch pulled after it is dropped, not applied
// or counted as a second resync.
TEST(SimpleHAStandbyPullerTest, AFailedApplyResyncsOnceAndDropsThePrefetch) {
    LocalCheckpoint checkpoint;
    std::atomic<int> resyncs{0};
    std::atomic<int> resync_status{0};
    std::atomic<int> pulls{0};
    SimpleHAStandbyPuller puller(
        MakeConfig(), checkpoint,
        [&](const IncarnationId&, WalSeq from_seq, size_t) {
            ++pulls;
            SimpleHAPullBatch batch;
            batch.status = SimpleHAPullStatus::kOk;
            batch.incarnation = "inc-1";
            batch.last_seq = 10;
            const WalSeq seq = from_seq == 1 ? 5 : from_seq;
            batch.entries = {MakeSet(seq, "key-" + std::to_string(seq))};
            batch.next_seq = seq + 1;
            return tl::expected<SimpleHAPullBatch, std::string>(batch);
        },
        [&](const IncarnationId&, SimpleHAPullStatus status) {
            resync_status.store(static_cast<int>(status));
            ++resyncs;
        });
    puller.SetSession("inc-1");
    ASSERT_TRUE(puller.Start());
    ASSERT_TRUE(WaitFor([&] { return resyncs.load() == 1; }));
    // The session is cleared: no more pulls, no second resync.
    const int pulls_after = pulls.load();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    puller.Stop();
    EXPECT_EQ(resyncs.load(), 1);
    EXPECT_EQ(resync_status.load(),
              static_cast<int>(SimpleHAPullStatus::kCorruptSlot));
    EXPECT_EQ(pulls.load(), pulls_after);
    EXPECT_EQ(checkpoint.applied_seq(), 0u);
    EXPECT_EQ(checkpoint.ObjectCount(), 0u);
}

// After the gate is halted nothing reaches the checkpoint, and both threads
// exit without a Stop().
TEST(SimpleHAStandbyPullerTest, HaltStopsBothThreads) {
    LocalCheckpoint checkpoint;
    SimpleHASyncGate gate;
    std::atomic<WalSeq> leader_last{2};
    SimpleHAStandbyPuller puller(
        MakeConfig(), checkpoint,
        [&](const IncarnationId&, WalSeq from_seq, size_t) {
            return tl::expected<SimpleHAPullBatch, std::string>(
                TwoEntries(from_seq, leader_last.load(), "key", "inc-1"));
        },
        nullptr, &gate);
    puller.SetSession("inc-1");
    ASSERT_TRUE(puller.Start());
    ASSERT_TRUE(WaitFor([&] { return checkpoint.applied_seq() == 2; }));

    gate.Halt([] {});
    leader_last.store(10);
    EXPECT_TRUE(WaitFor([&] { return !puller.running(); }));
    puller.Stop();
    EXPECT_EQ(checkpoint.applied_seq(), 2u);
    EXPECT_EQ(checkpoint.ObjectCount(), 2u);
}

// The standby asks for its configured batch, the default 131072 unless set.
TEST(SimpleHAStandbyPullerTest, AsksForTheConfiguredBatch) {
    for (const uint32_t configured : {0u, 500u}) {
        SimpleHAConfig config = MakeConfig();
        if (configured != 0) {
            config.pull_max_entries = configured;
        }
        const size_t expected =
            configured != 0 ? configured : kMaxPullWalBatchEntries;
        LocalCheckpoint checkpoint;
        std::atomic<size_t> asked{0};
        SimpleHAStandbyPuller puller(
            config, checkpoint,
            [&](const IncarnationId&, WalSeq from_seq, size_t max_entries) {
                asked.store(max_entries);
                return tl::expected<SimpleHAPullBatch, std::string>(
                    TwoEntries(from_seq, 2, "key", "inc-1"));
            },
            nullptr);
        puller.SetSession("inc-1");
        ASSERT_TRUE(puller.Start());
        EXPECT_TRUE(WaitFor([&] { return checkpoint.applied_seq() == 2; }));
        puller.Stop();
        EXPECT_EQ(asked.load(), expected) << configured;
    }
}

}  // namespace
}  // namespace mooncake::ha::simple_ha
