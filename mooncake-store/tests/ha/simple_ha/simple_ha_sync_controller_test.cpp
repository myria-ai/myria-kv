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

#include "ha/simple_ha/simple_ha_sync_controller.h"

#include <gtest/gtest.h>

#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "ha/simple_ha/simple_ha_checkpoint_session.h"
#include "ha/simple_ha/simple_ha_metrics.h"
#include "ha/simple_ha/simple_ha_wal_codec.h"

namespace mooncake::ha::simple_ha {
namespace {

ObjectRecord MakeObject(const std::string& key, uint64_t size = 1) {
    ObjectRecord record;
    record.tenant_id = TenantId::Default();
    record.key = key;
    record.size = size;
    return record;
}

SimpleHAConfig MakeConfig() {
    SimpleHAConfig config;
    config.pull_interval_ms = 1;
    config.checkpoint_session_timeout_ms = 10000;
    return config;
}

bool WaitFor(const std::function<bool()>& predicate,
             std::chrono::milliseconds timeout =
                 std::chrono::milliseconds(3000)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    return predicate();
}

class SyncControllerTest : public ::testing::Test {
   protected:
    struct Leader {
        explicit Leader(size_t capacity = 64)
            : wal("inc-1", capacity), tenants{"default"} {
            session = std::make_unique<SimpleHACheckpointSession>(
                MakeConfig(),
                [this] {
                    auto base = wal.SnapshotForCheckpoint();
                    return tl::expected<std::pair<IncarnationId, WalSeq>,
                                        std::string>(std::make_pair(
                        base.incarnation, base.last_seq));
                },
                [this] { return tenants; },
                [this] {
                    return tl::expected<std::vector<SegmentRecord>,
                                        std::string>(segments);
                },
                [this](const std::string&, uint32_t shard_index) {
                    std::vector<ObjectRecord> shard_objects;
                    for (const auto& object : objects) {
                        if (ObjectRecordShardIndex(
                                object, kCheckpointShardCount) ==
                            shard_index) {
                            shard_objects.push_back(object);
                        }
                    }
                    return tl::expected<std::vector<uint8_t>, std::string>(
                        EncodeObjectRecords(shard_objects));
                });
        }

        SimpleHAWal wal;
        std::vector<std::string> tenants;
        std::vector<SegmentRecord> segments;
        std::vector<ObjectRecord> objects;
        int chunk_calls{0};
        std::unique_ptr<SimpleHACheckpointSession> session;
    };

    // `wrap_pull` can wrap the pull RPC, e.g. to hold it like a frozen
    // leader would.
    std::unique_ptr<SimpleHASyncController> MakeController(
        Leader& leader, LocalCheckpoint& standby,
        std::function<
            SimpleHASyncController::PullFn(SimpleHASyncController::PullFn)>
            wrap_pull = nullptr) {
        auto begin_fn = [&leader]()
            -> tl::expected<CheckpointFetchBegin, std::string> {
            auto begin = leader.session->Begin();
            CheckpointFetchBegin result;
            result.status = begin.status;
            result.checkpoint_id = begin.checkpoint_id;
            result.incarnation = begin.incarnation;
            result.base_seq = begin.base_seq;
            result.tenants = begin.tenants;
            result.shard_count = begin.shard_count;
            result.segments = begin.segments;
            return result;
        };
        auto chunk_fn = [&leader](const IncarnationId& session_id,
                                  const std::string& checkpoint_id,
                                  uint32_t tenant_index, uint32_t shard_index,
                                  uint64_t offset, uint32_t max_bytes)
            -> tl::expected<CheckpointFetchChunk, std::string> {
            ++leader.chunk_calls;
            auto chunk = leader.session->Chunk(
                session_id, checkpoint_id, tenant_index, shard_index, offset,
                max_bytes);
            CheckpointFetchChunk result;
            result.status = chunk.status;
            result.checkpoint_id = chunk.checkpoint_id;
            result.incarnation = chunk.incarnation;
            result.data = chunk.data;
            result.next_offset = chunk.next_offset;
            result.total_size = chunk.total_size;
            result.done = chunk.done;
            return result;
        };
        auto pull_fn = [&leader](const IncarnationId& session_id,
                                 WalSeq from_seq, size_t max_entries)
            -> tl::expected<SimpleHAPullBatch, std::string> {
            auto pull = leader.wal.PullWal(session_id, from_seq, max_entries);
            SimpleHAPullBatch batch;
            batch.status = pull.status;
            batch.next_seq = pull.next_seq;
            batch.last_seq = pull.last_seq;
            batch.incarnation = pull.incarnation;
            batch.entries.reserve(pull.entries.size());
            for (const auto& entry : pull.entries) {
                batch.entries.push_back(*entry);
            }
            return batch;
        };
        SimpleHASyncController::PullFn pull = pull_fn;
        if (wrap_pull) {
            pull = wrap_pull(std::move(pull));
        }
        return std::make_unique<SimpleHASyncController>(
            MakeConfig(), standby, begin_fn, chunk_fn, std::move(pull),
            [](WalSeq) { return true; });
    }
};

TEST_F(SyncControllerTest, FreshStandbySyncsThenReplaysWal) {
    Leader leader;
    leader.objects = {MakeObject("a")};
    ASSERT_EQ(leader.wal.AppendSet(MakeObject("a")), 1u);

    LocalCheckpoint standby;
    auto controller = MakeController(leader, standby);
    ASSERT_TRUE(controller->Start());

    ASSERT_TRUE(WaitFor([&] {
        return standby.applied_seq() == 1 && standby.merge_complete() &&
               standby.FindObject(TenantId::Default(), "a").has_value();
    }));
    // Counted once the sync returned, after the merge is complete.
    EXPECT_TRUE(
        WaitFor([&] { return controller->checkpoint_sync_count() >= 1; }));

    ASSERT_EQ(leader.wal.AppendSet(MakeObject("b")), 2u);
    EXPECT_TRUE(WaitFor([&] {
        return standby.applied_seq() == 2 &&
               standby.FindObject(TenantId::Default(), "b").has_value();
    }));
    controller->Stop();
    EXPECT_FALSE(controller->running());
}

TEST_F(SyncControllerTest, FastPathFollowsWalWithoutCheckpoint) {
    Leader leader;
    ASSERT_EQ(leader.wal.AppendSet(MakeObject("a")), 1u);
    ASSERT_EQ(leader.wal.AppendSet(MakeObject("b")), 2u);
    ASSERT_EQ(leader.wal.AppendSet(MakeObject("c")), 3u);

    LocalCheckpoint standby;
    standby.SetIncarnation("inc-1");
    ASSERT_TRUE(standby.SetApplied(1));
    standby.UpsertObject(MakeObject("a"));

    auto controller = MakeController(leader, standby);
    ASSERT_TRUE(controller->Start());
    EXPECT_TRUE(WaitFor([&] { return standby.applied_seq() == 3; }));
    EXPECT_EQ(standby.ObjectCount(), 3u);
    EXPECT_EQ(controller->checkpoint_sync_count(), 0u);
    EXPECT_EQ(leader.chunk_calls, 0);
    controller->Stop();
}

TEST_F(SyncControllerTest, GapTriggersCheckpointAndResetsCursor) {
    Leader leader(/*capacity=*/2);
    leader.objects = {MakeObject("a")};
    ASSERT_EQ(leader.wal.AppendSet(MakeObject("a")), 1u);
    ASSERT_EQ(leader.wal.AppendSet(MakeObject("b")), 2u);
    ASSERT_EQ(leader.wal.AppendSet(MakeObject("c")), 3u);
    ASSERT_EQ(leader.wal.first_seq(), 2u);

    LocalCheckpoint standby;
    standby.SetIncarnation("inc-1");
    ASSERT_TRUE(standby.SetApplied(0));

    auto controller = MakeController(leader, standby);
    ASSERT_TRUE(controller->Start());
    EXPECT_TRUE(WaitFor([&] {
        return controller->checkpoint_sync_count() >= 1 &&
               standby.applied_seq() == 3 && standby.merge_complete();
    })) << "last_error=" << controller->last_error();
    EXPECT_TRUE(standby.FindObject(TenantId::Default(), "a"));
    controller->Stop();
}

// A session left on the leader by the standby's previous process (or by its
// previous, completed sync) does not hold the next sync until the session's
// idle timeout: the new BeginCheckpoint replaces it.
TEST_F(SyncControllerTest, LeftoverSessionDoesNotBlockTheNextSync) {
    Leader leader;
    leader.objects = {MakeObject("a")};
    ASSERT_EQ(leader.session->Begin().status, CheckpointStatus::kOk);

    LocalCheckpoint standby;
    auto controller = MakeController(leader, standby);
    ASSERT_TRUE(controller->Start());
    // Well within the 10s session timeout of MakeConfig().
    EXPECT_TRUE(WaitFor(
        [&] {
            return controller->checkpoint_sync_count() >= 1 &&
                   standby.merge_complete() &&
                   standby.FindObject(TenantId::Default(), "a").has_value();
        },
        std::chrono::milliseconds(1000)))
        << "last_error=" << controller->last_error();
    controller->Stop();
}

TEST_F(SyncControllerTest, StopsCleanly) {
    Leader leader;
    LocalCheckpoint standby;
    auto controller = MakeController(leader, standby);
    ASSERT_TRUE(controller->Start());
    controller->Stop();
    EXPECT_FALSE(controller->running());
    // Starting again after Stop is supported.
    ASSERT_TRUE(controller->Start());
    controller->Stop();
}

// Halt() must not wait for a pull held by a frozen or partitioned leader
// (up to its 5s RPC timeout): the role controller campaigns meanwhile. The
// batch that arrives after the halt is not applied, and a controller started
// again afterwards syncs normally.
TEST_F(SyncControllerTest, HaltDoesNotWaitForAPullInFlight) {
    Leader leader;
    ASSERT_EQ(leader.wal.AppendSet(MakeObject("a")), 1u);
    LocalCheckpoint standby;
    standby.SetIncarnation("inc-1");
    ASSERT_TRUE(standby.SetApplied(1));
    standby.UpsertObject(MakeObject("a"));

    std::mutex mutex;
    std::condition_variable cv;
    bool hold = true;
    bool held = false;
    auto controller = MakeController(
        leader, standby, [&](SimpleHASyncController::PullFn pull) {
            return [&, pull](const IncarnationId& session, WalSeq from_seq,
                             size_t max_entries) {
                {
                    std::unique_lock<std::mutex> lock(mutex);
                    if (hold) {
                        held = true;
                        cv.notify_all();
                        cv.wait(lock, [&] { return !hold; });
                    }
                }
                return pull(session, from_seq, max_entries);
            };
        });
    ASSERT_TRUE(controller->Start());
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(
            cv.wait_for(lock, std::chrono::seconds(5), [&] { return held; }));
    }
    // The leader writes while the pull is held, so the held pull would
    // return the new entry.
    ASSERT_EQ(leader.wal.AppendSet(MakeObject("late")), 2u);

    const auto start = std::chrono::steady_clock::now();
    controller->Halt();
    EXPECT_LT(std::chrono::steady_clock::now() - start,
              std::chrono::milliseconds(200));
    {
        std::lock_guard<std::mutex> lock(mutex);
        hold = false;
    }
    cv.notify_all();
    controller->Stop();
    EXPECT_EQ(standby.applied_seq(), 1u);
    EXPECT_FALSE(standby.FindObject(TenantId::Default(), "late"));

    ASSERT_TRUE(controller->Start());
    EXPECT_TRUE(WaitFor([&] {
        return standby.applied_seq() == 2 &&
               standby.FindObject(TenantId::Default(), "late").has_value();
    }));
    controller->Stop();
}

// Halting a sync controller mid-checkpoint must immediately clear
// checkpoint_inflight_shards and checkpoint_debt_ms under the exclusive gate
// so they do not stay non-zero after failover/stop, and late returns or a
// retired controller's Stop() must not clobber a newer sync's gauges.
TEST_F(SyncControllerTest, HaltDuringCheckpointResetsInflightAndDebtGauges) {
    auto& metrics = SimpleHAMetrics::instance();
    Leader leader;
    // Seed ~1.5 MiB of objects deterministically in shard 0 so returning shard
    // 0 at 1 MiB/s creates a real multi-second PullCredit debt (> 0ms) while
    // workers 1..3 remain blocked in flight on shards 1..3. Find one short
    // group_id that hashes to shard 0 instead of hashing large keys repeatedly.
    std::string shard0_group;
    for (int i = 0; shard0_group.empty(); ++i) {
        auto candidate = "g" + std::to_string(i);
        ObjectRecord probe = MakeObject("k");
        probe.group_id = candidate;
        if (ObjectRecordShardIndex(probe, kCheckpointShardCount) == 0) {
            shard0_group = std::move(candidate);
        }
    }
    const std::string payload(20000, 'a');
    for (int i = 0; i < 80; ++i) {
        auto obj = MakeObject(payload + std::to_string(i));
        obj.group_id = shard0_group;
        leader.objects.push_back(std::move(obj));
    }
    ASSERT_EQ(leader.wal.AppendSet(MakeObject("a")), 1u);

    LocalCheckpoint standby;
    std::mutex mutex;
    std::condition_variable cv;
    bool hold = true;
    int held_chunks = 0;
    struct ReleaseOnExit {
        std::mutex& mutex;
        std::condition_variable& cv;
        bool& hold;
        ~ReleaseOnExit() {
            {
                std::lock_guard<std::mutex> lock(mutex);
                hold = false;
            }
            cv.notify_all();
        }
    };

    auto begin_fn = [&leader]()
        -> tl::expected<CheckpointFetchBegin, std::string> {
        auto begin = leader.session->Begin();
        CheckpointFetchBegin result;
        result.status = begin.status;
        result.checkpoint_id = begin.checkpoint_id;
        result.incarnation = begin.incarnation;
        result.base_seq = begin.base_seq;
        result.tenants = begin.tenants;
        result.shard_count = begin.shard_count;
        result.segments = begin.segments;
        return result;
    };
    auto chunk_fn = [&](const IncarnationId& session_id,
                        const std::string& checkpoint_id, uint32_t tenant_index,
                        uint32_t shard_index, uint64_t offset,
                        uint32_t max_bytes)
        -> tl::expected<CheckpointFetchChunk, std::string> {
        auto chunk = leader.session->Chunk(session_id, checkpoint_id,
                                           tenant_index, shard_index, offset,
                                           max_bytes);
        CheckpointFetchChunk result;
        result.status = chunk.status;
        result.checkpoint_id = chunk.checkpoint_id;
        result.incarnation = chunk.incarnation;
        result.data = chunk.data;
        result.next_offset = chunk.next_offset;
        result.total_size = chunk.total_size;
        result.done = chunk.done;

        // Let shard 0 return immediately to incur real pull bandwidth debt;
        // block all other shards so inflight stays >= 2 until Halt().
        if (shard_index == 0) {
            return result;
        }
        std::unique_lock<std::mutex> lock(mutex);
        if (hold) {
            ++held_chunks;
            cv.notify_all();
            cv.wait(lock, [&] { return !hold; });
        }
        return result;
    };
    auto pull_fn = [&leader](const IncarnationId& session_id, WalSeq from_seq,
                             size_t max_entries)
        -> tl::expected<SimpleHAPullBatch, std::string> {
        auto pull = leader.wal.PullWal(session_id, from_seq, max_entries);
        SimpleHAPullBatch batch;
        batch.status = pull.status;
        batch.next_seq = pull.next_seq;
        batch.last_seq = pull.last_seq;
        batch.incarnation = pull.incarnation;
        batch.entries.reserve(pull.entries.size());
        for (const auto& entry : pull.entries) {
            batch.entries.push_back(*entry);
        }
        return batch;
    };

    SimpleHAConfig config = MakeConfig();
    config.checkpoint_shard_worker_num = 4;
    config.checkpoint_pull_rate_mb = 1;  // 1 MiB/s -> real debt > 0ms
    auto controller = std::make_unique<SimpleHASyncController>(
        config, standby, begin_fn, chunk_fn, pull_fn,
        [](WalSeq) { return true; });
    // Declared after `controller` so on early ASSERT failure it unblocks
    // `chunk_fn` before `controller` is destroyed (which calls Stop()).
    ReleaseOnExit release_guard{mutex, cv, hold};
    ASSERT_TRUE(controller->Start());

    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(5),
                                [&] { return held_chunks >= 2; }));
    }
    ASSERT_TRUE(WaitFor([&] {
        return metrics.checkpoint_inflight_shards.value() >= 2 &&
               metrics.checkpoint_debt_ms.value() > 0;
    }));

    // Halt returns immediately while chunk RPCs are still blocked, and clears
    // both live progress gauges under the exclusive gate.
    controller->Halt();
    EXPECT_EQ(metrics.checkpoint_inflight_shards.value(), 0);
    EXPECT_EQ(metrics.checkpoint_debt_ms.value(), 0);

    // Simulate a new sync controller publishing live gauges before the retired
    // controller finishes its blocked RPCs and runs Stop().
    metrics.checkpoint_inflight_shards.update(7);
    metrics.checkpoint_debt_ms.update(90);
    {
        std::lock_guard<std::mutex> lock(mutex);
        hold = false;
    }
    cv.notify_all();
    controller->Stop();

    // Neither the late worker returns nor the retired controller's Stop() may
    // touch the new sync's gauges.
    EXPECT_EQ(metrics.checkpoint_inflight_shards.value(), 7);
    EXPECT_EQ(metrics.checkpoint_debt_ms.value(), 90);
    metrics.checkpoint_inflight_shards.update(0);
    metrics.checkpoint_debt_ms.update(0);
}

}  // namespace
}  // namespace mooncake::ha::simple_ha
