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

#include "ha/simple_ha/simple_ha_checkpoint_fetcher.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "forwarding_record_store.h"
#include "ha/simple_ha/simple_ha_checkpoint_serve_pool.h"
#include "ha/simple_ha/simple_ha_checkpoint_session.h"
#include "ha/simple_ha/simple_ha_metrics.h"
#include "ha/simple_ha/simple_ha_wal_codec.h"

namespace mooncake::ha::simple_ha {
namespace {

ObjectRecord MakeObject(const std::string& tenant, const std::string& key,
                        uint64_t size) {
    ObjectRecord record;
    record.tenant_id = TenantId(tenant);
    record.key = key;
    record.size = size;
    return record;
}

SegmentRecord MakeSegment(UUID id) {
    SegmentRecord record;
    record.kind = SegmentKind::kMemory;
    record.id = id;
    record.client_id = UUID{1, 1};
    record.name = "segment";
    record.base = 0x1000;
    record.size = 0x1000;
    record.te_endpoint = "10.0.0.1:1234";
    return record;
}

SimpleHAConfig MakeConfig() {
    SimpleHAConfig config;
    config.checkpoint_session_timeout_ms = 10000;
    return config;
}

class CheckpointFetcherTest : public ::testing::Test {
   protected:
    struct Leader {
        IncarnationId incarnation{"inc-1"};
        WalSeq base_seq{42};
        std::vector<std::string> tenants;
        std::vector<SegmentRecord> segments;
        std::vector<ObjectRecord> objects;

        std::vector<ObjectRecord> ObjectsForShard(uint32_t shard) const {
            std::vector<ObjectRecord> result;
            for (const auto& object : objects) {
                if (ObjectRecordShardIndex(object, kCheckpointShardCount) ==
                    shard) {
                    result.push_back(object);
                }
            }
            return result;
        }
    };

    std::unique_ptr<SimpleHACheckpointSession> MakeSession(Leader& leader) {
        return std::make_unique<SimpleHACheckpointSession>(
            MakeConfig(),
            [&leader] {
                return tl::expected<std::pair<IncarnationId, WalSeq>,
                                    std::string>(
                    std::make_pair(leader.incarnation, leader.base_seq));
            },
            [&leader] { return leader.tenants; },
            [&leader] {
                return tl::expected<std::vector<SegmentRecord>, std::string>(
                    leader.segments);
            },
            [&leader](const std::string& tenant, uint32_t shard_index) {
                std::vector<ObjectRecord> records;
                for (const auto& object : leader.ObjectsForShard(shard_index)) {
                    if (object.tenant_id.value() == tenant) {
                        records.push_back(object);
                    }
                }
                return tl::expected<std::vector<uint8_t>, std::string>(
                    EncodeObjectRecords(records));
            });
    }

    SimpleHACheckpointFetcher::BeginFn BeginFn(
        SimpleHACheckpointSession& session) {
        return [&session]() {
            auto begin = session.Begin();
            CheckpointFetchBegin result;
            result.status = begin.status;
            result.checkpoint_id = begin.checkpoint_id;
            result.incarnation = begin.incarnation;
            result.base_seq = begin.base_seq;
            result.tenants = begin.tenants;
            result.shard_count = begin.shard_count;
            result.segments = begin.segments;
            return tl::expected<CheckpointFetchBegin, std::string>(result);
        };
    }

    SimpleHACheckpointFetcher::ChunkFn ChunkFn(
        SimpleHACheckpointSession& session) {
        return [&session](const IncarnationId& session_id,
                          const std::string& checkpoint_id,
                          uint32_t tenant_index, uint32_t shard_index,
                          uint64_t offset, uint32_t max_bytes) {
            auto chunk = session.Chunk(session_id, checkpoint_id, tenant_index,
                                       shard_index, offset, max_bytes);
            CheckpointFetchChunk result;
            result.status = chunk.status;
            result.checkpoint_id = chunk.checkpoint_id;
            result.incarnation = chunk.incarnation;
            result.data = chunk.data;
            result.next_offset = chunk.next_offset;
            result.total_size = chunk.total_size;
            result.done = chunk.done;
            return tl::expected<CheckpointFetchChunk, std::string>(result);
        };
    }
};

TEST_F(CheckpointFetcherTest, MergesPeerWinsAndCleansResiduals) {
    Leader leader;
    leader.tenants = {"tenant"};
    leader.segments = {MakeSegment(UUID{7, 7})};
    leader.objects = {MakeObject("tenant", "peer-key", 99)};

    LocalCheckpoint standby;
    standby.SetIncarnation("old-inc");
    ASSERT_TRUE(standby.SetApplied(5));
    standby.UpsertObject(MakeObject("tenant", "peer-key", 1));
    standby.UpsertObject(MakeObject("tenant", "local-only", 2));
    standby.UpsertObject(MakeObject("other-tenant", "other-only", 3));
    standby.UpsertSegment(MakeSegment(UUID{8, 8}));

    auto session = MakeSession(leader);
    SimpleHACheckpointFetcher fetcher(standby, BeginFn(*session),
                                      ChunkFn(*session),
                                      [](WalSeq) { return true; });

    auto result = fetcher.Sync();
    ASSERT_EQ(result.status, CheckpointSyncStatus::kOk) << result.error;
    EXPECT_EQ(result.base_seq, 42u);
    EXPECT_EQ(result.incarnation, "inc-1");
    EXPECT_EQ(result.objects, 1u);
    EXPECT_EQ(result.segments, 1u);
    EXPECT_TRUE(standby.merge_complete());
    EXPECT_EQ(standby.applied_seq(), 42u);
    EXPECT_EQ(standby.incarnation(), "inc-1");
    ASSERT_EQ(standby.ObjectCount(), 1u);
    const auto object = standby.FindObject(TenantId("tenant"), "peer-key");
    ASSERT_TRUE(object.has_value());
    EXPECT_EQ(object->size, 99u);
    EXPECT_FALSE(standby.FindObject(TenantId("tenant"), "local-only"));
    EXPECT_FALSE(standby.FindObject(TenantId("other-tenant"), "other-only"));
    ASSERT_EQ(standby.SegmentCount(), 1u);
    EXPECT_TRUE(standby.FindSegment(UUID{7, 7}));
    EXPECT_FALSE(standby.FindSegment(UUID{8, 8}));
}

// A halt that arrives while a chunk RPC is in flight (a frozen leader holds
// it until the RPC timeout) aborts the merge at once and keeps the local
// records; the chunk that arrives afterwards is not merged.
TEST_F(CheckpointFetcherTest, HaltDuringChunkAbortsMergeAndSkipsLateData) {
    Leader leader;
    leader.tenants = {"tenant"};
    leader.objects = {MakeObject("tenant", "peer-key", 99)};

    LocalCheckpoint standby;
    standby.SetIncarnation("old-inc");
    ASSERT_TRUE(standby.SetApplied(5));
    standby.UpsertObject(MakeObject("tenant", "local-only", 2));

    auto session = MakeSession(leader);
    std::mutex mutex;
    std::condition_variable cv;
    bool in_chunk = false;
    bool release = false;
    auto chunk_fn = ChunkFn(*session);
    auto blocking_chunk_fn = [&](const IncarnationId& session_id,
                                 const std::string& checkpoint_id,
                                 uint32_t tenant_index, uint32_t shard_index,
                                 uint64_t offset, uint32_t max_bytes) {
        {
            std::unique_lock<std::mutex> lock(mutex);
            in_chunk = true;
            cv.notify_all();
            cv.wait(lock, [&] { return release; });
        }
        return chunk_fn(session_id, checkpoint_id, tenant_index, shard_index,
                        offset, max_bytes);
    };
    SimpleHASyncGate gate;
    SimpleHACheckpointFetcher fetcher(
        standby, BeginFn(*session), blocking_chunk_fn,
        [](WalSeq) { return true; }, kCheckpointChunkBytes, &gate);

    CheckpointSyncResult result;
    std::thread sync([&] { result = fetcher.Sync(); });
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(5),
                                [&] { return in_chunk; }));
    }
    ASSERT_TRUE(standby.merge_in_progress());
    gate.Halt([&] { standby.AbortMerge(); });
    EXPECT_FALSE(standby.merge_in_progress());
    EXPECT_FALSE(standby.merge_complete());
    {
        std::lock_guard<std::mutex> lock(mutex);
        release = true;
    }
    cv.notify_all();
    sync.join();

    EXPECT_EQ(result.status, CheckpointSyncStatus::kRetry);
    EXPECT_FALSE(standby.merge_complete());
    EXPECT_EQ(standby.applied_seq(), 5u);
    EXPECT_EQ(standby.incarnation(), "old-inc");
    EXPECT_FALSE(standby.FindObject(TenantId("tenant"), "peer-key"));
    EXPECT_TRUE(standby.FindObject(TenantId("tenant"), "local-only"));
}

TEST_F(CheckpointFetcherTest, EmptyCheckpointCleansAllLocalRecords) {
    Leader leader;
    LocalCheckpoint standby;
    standby.UpsertObject(MakeObject("tenant", "local-only", 1));
    standby.UpsertSegment(MakeSegment(UUID{9, 9}));

    auto session = MakeSession(leader);
    SimpleHACheckpointFetcher fetcher(standby, BeginFn(*session),
                                      ChunkFn(*session),
                                      [](WalSeq) { return true; });

    auto result = fetcher.Sync();
    ASSERT_EQ(result.status, CheckpointSyncStatus::kOk) << result.error;
    EXPECT_EQ(standby.ObjectCount(), 0u);
    EXPECT_EQ(standby.SegmentCount(), 0u);
    EXPECT_TRUE(standby.merge_complete());
    EXPECT_EQ(standby.applied_seq(), 42u);
}

TEST_F(CheckpointFetcherTest, BaseOverwrittenAbortsWithoutCleanup) {
    Leader leader;
    leader.tenants = {"tenant"};
    leader.objects = {MakeObject("tenant", "peer-key", 99)};

    LocalCheckpoint standby;
    standby.UpsertObject(MakeObject("tenant", "local-only", 1));

    auto session = MakeSession(leader);
    SimpleHACheckpointFetcher fetcher(standby, BeginFn(*session),
                                      ChunkFn(*session),
                                      [](WalSeq) { return false; });

    auto result = fetcher.Sync();
    EXPECT_EQ(result.status, CheckpointSyncStatus::kResync);
    EXPECT_FALSE(standby.merge_complete());
    // Peer records were merged, local-only records were retained.
    EXPECT_EQ(standby.ObjectCount(), 2u);
    EXPECT_TRUE(standby.FindObject(TenantId("tenant"), "peer-key"));
    EXPECT_TRUE(standby.FindObject(TenantId("tenant"), "local-only"));
}

// The records a sync merged before it was cut short (base+1 overwritten) are
// not kept by the next sync unless its checkpoint has them: the merge number
// of the interrupted sync does not count.
TEST_F(CheckpointFetcherTest, NextSyncCleansRecordsOfAnInterruptedOne) {
    Leader leader;
    leader.tenants = {"tenant"};
    leader.segments = {MakeSegment(UUID{7, 7})};
    leader.objects = {MakeObject("tenant", "removed-meanwhile", 1),
                      MakeObject("tenant", "kept", 2)};

    LocalCheckpoint standby;
    standby.UpsertObject(MakeObject("tenant", "local-only", 3));

    auto session = MakeSession(leader);
    bool base_available = false;
    SimpleHACheckpointFetcher fetcher(standby, BeginFn(*session),
                                      ChunkFn(*session),
                                      [&](WalSeq) { return base_available; });
    ASSERT_EQ(fetcher.Sync().status, CheckpointSyncStatus::kResync);
    ASSERT_TRUE(standby.FindObject(TenantId("tenant"), "removed-meanwhile"));

    // The leader removed an object and a segment and wrote a new object.
    leader.objects = {MakeObject("tenant", "kept", 2),
                      MakeObject("tenant", "new", 4)};
    leader.segments.clear();
    leader.base_seq = 50;
    base_available = true;
    auto result = fetcher.Sync();
    ASSERT_EQ(result.status, CheckpointSyncStatus::kOk) << result.error;
    EXPECT_EQ(standby.applied_seq(), 50u);
    EXPECT_EQ(standby.ObjectCount(), 2u);
    EXPECT_TRUE(standby.FindObject(TenantId("tenant"), "kept"));
    EXPECT_TRUE(standby.FindObject(TenantId("tenant"), "new"));
    EXPECT_FALSE(standby.FindObject(TenantId("tenant"), "removed-meanwhile"));
    EXPECT_FALSE(standby.FindObject(TenantId("tenant"), "local-only"));
    EXPECT_EQ(standby.SegmentCount(), 0u);
}

// A busy BeginCheckpoint answer is reported as busy without touching the
// local checkpoint. (A leader replaces an active session instead of answering
// busy; the fetcher still handles the status.)
TEST_F(CheckpointFetcherTest, BusySessionReturnsBusy) {
    Leader leader;
    leader.tenants = {"tenant"};
    auto session = MakeSession(leader);

    LocalCheckpoint standby;
    SimpleHACheckpointFetcher fetcher(
        standby,
        [] {
            CheckpointFetchBegin busy;
            busy.status = CheckpointStatus::kBusy;
            busy.incarnation = "inc-1";
            return tl::expected<CheckpointFetchBegin, std::string>(busy);
        },
        ChunkFn(*session), [](WalSeq) { return true; });

    auto result = fetcher.Sync();
    EXPECT_EQ(result.status, CheckpointSyncStatus::kBusy);
    EXPECT_EQ(result.incarnation, "inc-1");
    EXPECT_EQ(standby.applied_seq(), 0u);
    EXPECT_EQ(standby.ObjectCount(), 0u);
}

std::vector<ObjectRecord> ManyObjects(const std::string& tenant, int count) {
    std::vector<ObjectRecord> objects;
    for (int i = 0; i < count; ++i) {
        objects.push_back(MakeObject(tenant, "key-" + std::to_string(i),
                                     static_cast<uint64_t>(i + 1)));
    }
    return objects;
}

CheckpointFetchOptions Concurrent(uint32_t workers) {
    CheckpointFetchOptions options;
    options.workers = workers;
    options.max_chunk_bytes = kCheckpointShardPageBytes;
    options.base_check_interval = std::chrono::milliseconds(0);
    return options;
}

// Concurrent workers merge the same records as one worker, peer winning and
// residuals cleaned, across several tenants.
TEST_F(CheckpointFetcherTest, ConcurrentFetchMatchesSerialFetch) {
    Leader leader;
    leader.tenants = {"tenant-a", "tenant-b"};
    leader.segments = {MakeSegment(UUID{7, 7})};
    leader.objects = ManyObjects("tenant-a", 500);
    for (auto& object : ManyObjects("tenant-b", 300)) {
        leader.objects.push_back(std::move(object));
    }

    const auto run = [&](uint32_t workers) {
        auto standby = std::make_unique<LocalCheckpoint>();
        standby->UpsertObject(MakeObject("tenant-a", "key-1", 1000));
        standby->UpsertObject(MakeObject("tenant-a", "local-only", 1));
        auto session = MakeSession(leader);
        SimpleHACheckpointFetcher fetcher(
            *standby, BeginFn(*session), ChunkFn(*session),
            [](WalSeq) { return true; }, Concurrent(workers));
        auto result = fetcher.Sync();
        EXPECT_EQ(result.status, CheckpointSyncStatus::kOk) << result.error;
        EXPECT_EQ(result.objects, 800u);
        EXPECT_GT(result.bytes, 0u);
        return standby;
    };
    auto serial = run(1);
    auto concurrent = run(8);
    EXPECT_EQ(concurrent->ObjectCount(), 800u);
    EXPECT_EQ(concurrent->ObjectCount(), serial->ObjectCount());
    EXPECT_FALSE(concurrent->FindObject(TenantId("tenant-a"), "local-only"));
    const auto peer = concurrent->FindObject(TenantId("tenant-a"), "key-1");
    ASSERT_TRUE(peer.has_value());
    EXPECT_EQ(peer->size, 2u);
    for (const auto& object : leader.objects) {
        const auto merged =
            concurrent->FindObject(object.tenant_id, object.key);
        ASSERT_TRUE(merged.has_value()) << object.key;
        EXPECT_EQ(merged->size, object.size);
    }
    EXPECT_TRUE(concurrent->merge_complete());
    EXPECT_EQ(concurrent->applied_seq(), 42u);
}

// The dispatcher hands a shard to one worker at a time and never more shards
// at once than there are workers.
TEST_F(CheckpointFetcherTest, OneShardPerWorkerAndBoundedInflight) {
    Leader leader;
    leader.tenants = {"tenant"};
    leader.objects = ManyObjects("tenant", 200);
    auto session = MakeSession(leader);
    auto chunk_fn = ChunkFn(*session);

    std::mutex mutex;
    std::set<std::pair<uint32_t, uint32_t>> inflight;
    std::map<std::pair<uint32_t, uint32_t>, int> pulls;
    size_t peak = 0;
    bool overlap = false;
    auto tracking_chunk_fn = [&](const IncarnationId& session_id,
                                 const std::string& checkpoint_id,
                                 uint32_t tenant_index, uint32_t shard_index,
                                 uint64_t offset, uint32_t max_bytes) {
        const auto key = std::make_pair(tenant_index, shard_index);
        {
            std::lock_guard<std::mutex> lock(mutex);
            overlap = overlap || !inflight.insert(key).second;
            ++pulls[key];
            peak = std::max(peak, inflight.size());
        }
        std::this_thread::sleep_for(std::chrono::microseconds(50));
        auto chunk = chunk_fn(session_id, checkpoint_id, tenant_index,
                              shard_index, offset, max_bytes);
        {
            std::lock_guard<std::mutex> lock(mutex);
            inflight.erase(key);
        }
        return chunk;
    };
    LocalCheckpoint standby;
    SimpleHACheckpointFetcher fetcher(
        standby, BeginFn(*session), tracking_chunk_fn,
        [](WalSeq) { return true; }, Concurrent(4));
    auto result = fetcher.Sync();
    ASSERT_EQ(result.status, CheckpointSyncStatus::kOk) << result.error;
    EXPECT_FALSE(overlap);
    EXPECT_LE(peak, 4u);
    EXPECT_GT(peak, 1u);
    EXPECT_EQ(pulls.size(), kCheckpointShardCount);
    for (const auto& [key, count] : pulls) {
        EXPECT_EQ(count, 1) << key.second;
    }
}

// Consume first, repay afterwards: at a rate of the checkpoint's own size
// per second, the sync takes about a second (the first round goes out before
// any debt, and the debt of the last shards is never waited for).
TEST_F(CheckpointFetcherTest, DebtPacesTheHandOut) {
    Leader leader;
    leader.tenants = {"tenant"};
    leader.objects = ManyObjects("tenant", 2000);
    auto session = MakeSession(leader);

    LocalCheckpoint unlimited_standby;
    SimpleHACheckpointFetcher unlimited(
        unlimited_standby, BeginFn(*session), ChunkFn(*session),
        [](WalSeq) { return true; }, Concurrent(4));
    auto measured = unlimited.Sync();
    ASSERT_EQ(measured.status, CheckpointSyncStatus::kOk) << measured.error;
    const uint64_t total_bytes = measured.bytes;
    ASSERT_GT(total_bytes, 0u);

    // A rate that makes the whole checkpoint take ~1 s.
    CheckpointFetchOptions options = Concurrent(4);
    options.rate_bytes_per_sec = total_bytes;
    LocalCheckpoint standby;
    auto paced_session = MakeSession(leader);
    SimpleHACheckpointFetcher paced(
        standby, BeginFn(*paced_session), ChunkFn(*paced_session),
        [](WalSeq) { return true; }, options);
    const auto started = std::chrono::steady_clock::now();
    auto result = paced.Sync();
    const auto elapsed = std::chrono::steady_clock::now() - started;
    ASSERT_EQ(result.status, CheckpointSyncStatus::kOk) << result.error;
    EXPECT_EQ(result.bytes, total_bytes);
    // The first round (4 shards) goes out before any debt, and the last
    // shard's debt is never waited for.
    EXPECT_GE(elapsed, std::chrono::milliseconds(800));
    EXPECT_LT(elapsed, std::chrono::seconds(5));
}

// The debt credit paces shards of very different sizes to the rate: the
// leader's shards here range from empty to ~30x the median (every 64th shard
// is large). Over the whole sync the achieved rate stays within a few percent
// of the limit, measured from the first hand-out to the last debt.
TEST_F(CheckpointFetcherTest, DebtCreditHoldsTheRateAcrossShardSizes) {
    Leader leader;
    leader.tenants = {"tenant"};
    for (auto& object : ManyObjects("tenant", 4000)) {
        leader.objects.push_back(std::move(object));
    }
    // Skew: every 64th shard carries large records (a long replica endpoint;
    // the shard is chosen by the key, which stays as it is).
    for (auto& object : leader.objects) {
        if (ObjectRecordShardIndex(object, kCheckpointShardCount) % 64 == 0) {
            Replica::Descriptor replica;
            MemoryDescriptor memory;
            memory.buffer_descriptor.transport_endpoint_ =
                std::string(1500, 'e');
            replica.descriptor_variant = std::move(memory);
            object.replicas.push_back(std::move(replica));
        }
    }
    auto session = MakeSession(leader);
    std::mutex mutex;
    std::vector<uint64_t> sizes;
    std::vector<std::chrono::steady_clock::time_point> handed;
    auto chunk_fn = ChunkFn(*session);
    auto timing_chunk_fn = [&](const IncarnationId& session_id,
                               const std::string& checkpoint_id,
                               uint32_t tenant_index, uint32_t shard_index,
                               uint64_t offset, uint32_t max_bytes) {
        const auto at = std::chrono::steady_clock::now();
        auto chunk = chunk_fn(session_id, checkpoint_id, tenant_index,
                              shard_index, offset, max_bytes);
        std::lock_guard<std::mutex> lock(mutex);
        handed.push_back(at);
        sizes.push_back(chunk->data.size());
        return chunk;
    };
    LocalCheckpoint probe_standby;
    SimpleHACheckpointFetcher probe(
        probe_standby, BeginFn(*session), ChunkFn(*session),
        [](WalSeq) { return true; }, Concurrent(4));
    auto probe_result = probe.Sync();
    ASSERT_EQ(probe_result.status, CheckpointSyncStatus::kOk);
    // A rate that makes the sync take ~2 s.
    const uint64_t rate = std::max<uint64_t>(probe_result.bytes / 2, 1);

    CheckpointFetchOptions options = Concurrent(4);
    options.rate_bytes_per_sec = rate;
    LocalCheckpoint standby;
    SimpleHACheckpointFetcher fetcher(
        standby, BeginFn(*session), timing_chunk_fn,
        [](WalSeq) { return true; }, options);
    const auto started = std::chrono::steady_clock::now();
    auto result = fetcher.Sync();
    ASSERT_EQ(result.status, CheckpointSyncStatus::kOk) << result.error;
    ASSERT_EQ(sizes.size(), kCheckpointShardCount);
    const auto [smallest, largest] =
        std::minmax_element(sizes.begin(), sizes.end());
    std::vector<uint64_t> sorted = sizes;
    std::nth_element(sorted.begin(), sorted.begin() + sorted.size() / 2,
                     sorted.end());
    const uint64_t median = sorted[sorted.size() / 2];
    EXPECT_GT(*largest, 20 * std::max<uint64_t>(median, 1));
    // The bytes of every shard but the first round's (handed out before any
    // debt) are paced: the last hand-out comes no earlier than they allow.
    uint64_t first_round = 0;
    std::vector<size_t> order(sizes.size());
    for (size_t i = 0; i < order.size(); ++i) {
        order[i] = i;
    }
    std::sort(order.begin(), order.end(),
              [&](size_t a, size_t b) { return handed[a] < handed[b]; });
    for (size_t i = 0; i < 4 && i < order.size(); ++i) {
        first_round += sizes[order[i]];
    }
    uint64_t last_paced = sizes[order.back()];
    const double paced_bytes =
        static_cast<double>(result.bytes - first_round - last_paced);
    const double last_handout_s =
        std::chrono::duration<double>(handed[order.back()] - started).count();
    const double expected_s = paced_bytes / static_cast<double>(rate);
    const double total_s = std::chrono::duration<double>(
                               std::chrono::steady_clock::now() - started)
                               .count();
    RecordProperty("smallest_shard_bytes", std::to_string(*smallest));
    RecordProperty("median_shard_bytes", std::to_string(median));
    RecordProperty("largest_shard_bytes", std::to_string(*largest));
    RecordProperty("target_rate_bytes_per_s", std::to_string(rate));
    RecordProperty("paced_rate_bytes_per_s",
                   std::to_string(paced_bytes / last_handout_s));
    RecordProperty("whole_sync_rate_bytes_per_s",
                   std::to_string(static_cast<double>(result.bytes) / total_s));
    EXPECT_GE(last_handout_s, expected_s * 0.95)
        << "paced=" << paced_bytes << " rate=" << rate;
    EXPECT_LE(last_handout_s, expected_s * 1.10 + 0.2)
        << "paced=" << paced_bytes << " rate=" << rate;
}

// A shard larger than one second's bandwidth does not stall: it is handed
// out while there is no debt, and only delays the next one.
TEST_F(CheckpointFetcherTest, ShardLargerThanTheRateIsNotStuck) {
    Leader leader;
    leader.tenants = {"tenant"};
    leader.objects = ManyObjects("tenant", 50);
    CheckpointFetchOptions options = Concurrent(2);
    options.rate_bytes_per_sec = 1;  // every shard is "too large"
    auto session = MakeSession(leader);
    // Only the first two shards: the others would each wait their debt.
    auto chunk_fn = ChunkFn(*session);
    LocalCheckpoint standby;
    std::atomic<int> handed{0};
    auto counting_chunk_fn = [&](const IncarnationId& session_id,
                                 const std::string& checkpoint_id,
                                 uint32_t tenant_index, uint32_t shard_index,
                                 uint64_t offset, uint32_t max_bytes) {
        ++handed;
        return chunk_fn(session_id, checkpoint_id, tenant_index, shard_index,
                        offset, max_bytes);
    };
    SimpleHASyncGate gate;
    SimpleHACheckpointFetcher fetcher(
        standby, BeginFn(*session), counting_chunk_fn,
        [](WalSeq) { return true; }, options, &gate);
    CheckpointSyncResult result;
    std::thread sync([&] { result = fetcher.Sync(); });
    // The first round goes out at once; then the debt holds the rest back.
    for (int i = 0; i < 200 && handed.load() < 2; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_EQ(handed.load(), 2);
    gate.Halt([&] { standby.AbortMerge(); });
    sync.join();
    EXPECT_EQ(result.status, CheckpointSyncStatus::kRetry);
    EXPECT_FALSE(standby.merge_complete());
}

// base + 1 overwritten while shards are still being pulled stops the sync
// early, before every shard is pulled, and skips the residual cleanup.
TEST_F(CheckpointFetcherTest, BaseOverwrittenDuringPullAbortsEarly) {
    Leader leader;
    leader.tenants = {"tenant"};
    leader.objects = ManyObjects("tenant", 200);
    auto session = MakeSession(leader);
    auto chunk_fn = ChunkFn(*session);
    std::atomic<int> pulled{0};
    auto slow_chunk_fn = [&](const IncarnationId& session_id,
                             const std::string& checkpoint_id,
                             uint32_t tenant_index, uint32_t shard_index,
                             uint64_t offset, uint32_t max_bytes) {
        ++pulled;
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
        return chunk_fn(session_id, checkpoint_id, tenant_index, shard_index,
                        offset, max_bytes);
    };
    LocalCheckpoint standby;
    standby.UpsertObject(MakeObject("tenant", "local-only", 1));
    std::atomic<int> base_checks{0};
    CheckpointFetchOptions options = Concurrent(2);
    options.base_check_interval = std::chrono::milliseconds(20);
    SimpleHACheckpointFetcher fetcher(
        standby, BeginFn(*session), slow_chunk_fn,
        [&](WalSeq) { return ++base_checks < 2; }, options);
    auto& early_aborts =
        SimpleHAMetrics::instance().checkpoint_early_aborts_total;
    const int64_t before = early_aborts.value();
    auto result = fetcher.Sync();
    EXPECT_EQ(result.status, CheckpointSyncStatus::kResync);
    EXPECT_EQ(result.error, "base+1 was overwritten during checkpoint");
    EXPECT_LT(pulled.load(), static_cast<int>(kCheckpointShardCount));
    EXPECT_EQ(early_aborts.value() - before, 1);
    EXPECT_FALSE(standby.merge_complete());
    EXPECT_TRUE(standby.FindObject(TenantId("tenant"), "local-only"));
}

// One failing shard stops every worker; the merge is aborted, not cleaned.
TEST_F(CheckpointFetcherTest, ShardFailureStopsAllWorkers) {
    Leader leader;
    leader.tenants = {"tenant"};
    leader.objects = ManyObjects("tenant", 200);
    auto session = MakeSession(leader);
    auto chunk_fn = ChunkFn(*session);
    std::atomic<int> pulled{0};
    auto failing_chunk_fn = [&](const IncarnationId& session_id,
                                const std::string& checkpoint_id,
                                uint32_t tenant_index, uint32_t shard_index,
                                uint64_t offset, uint32_t max_bytes)
        -> tl::expected<CheckpointFetchChunk, std::string> {
        ++pulled;
        if (shard_index == 10) {
            return tl::make_unexpected(std::string("rpc failed"));
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        return chunk_fn(session_id, checkpoint_id, tenant_index, shard_index,
                        offset, max_bytes);
    };
    LocalCheckpoint standby;
    standby.UpsertObject(MakeObject("tenant", "local-only", 1));
    SimpleHACheckpointFetcher fetcher(
        standby, BeginFn(*session), failing_chunk_fn,
        [](WalSeq) { return true; }, Concurrent(4));
    auto result = fetcher.Sync();
    EXPECT_EQ(result.status, CheckpointSyncStatus::kRetry);
    EXPECT_EQ(result.error, "rpc failed");
    EXPECT_LT(pulled.load(), static_cast<int>(kCheckpointShardCount));
    EXPECT_FALSE(standby.merge_complete());
    EXPECT_TRUE(standby.FindObject(TenantId("tenant"), "local-only"));
}

// The residual cleanup runs on the sync workers: a store that hands its
// per-shard cleanup to the runner sees it run on threads other than the
// one that called Sync(), and the sync still completes with the residuals
// gone.
class RecordingStore : public test::ForwardingRecordStore {
   public:
    using ForwardingRecordStore::ForwardingRecordStore;
    ResidualCounts EraseResiduals(const ParallelRunner& run) override {
        std::vector<std::function<void()>> tasks;
        for (int i = 0; i < 64; ++i) {
            tasks.emplace_back([this] {
                {
                    std::lock_guard<std::mutex> lock(mutex_);
                    cleanup_threads_.insert(std::this_thread::get_id());
                }
                if (task_hook_) {
                    task_hook_();
                }
            });
        }
        if (run) {
            run(std::move(tasks));
        }
        return ForwardingRecordStore::EraseResiduals({});
    }
    std::set<std::thread::id> cleanup_threads() {
        std::lock_guard<std::mutex> lock(mutex_);
        return cleanup_threads_;
    }
    // Runs inside every cleanup task, after it is recorded.
    void set_task_hook(std::function<void()> hook) {
        task_hook_ = std::move(hook);
    }

   private:
    std::mutex mutex_;
    std::set<std::thread::id> cleanup_threads_;
    std::function<void()> task_hook_;
};

TEST_F(CheckpointFetcherTest, ResidualCleanupRunsOnTheSyncWorkers) {
    Leader leader;
    leader.tenants = {"tenant"};
    leader.objects = ManyObjects("tenant", 100);
    auto store = std::make_unique<RecordingStore>(MakeDataRecordStore());
    RecordingStore* recording = store.get();
    LocalCheckpoint standby(std::move(store));
    standby.UpsertObject(MakeObject("tenant", "local-only", 1));
    auto session = MakeSession(leader);
    SimpleHACheckpointFetcher fetcher(
        standby, BeginFn(*session), ChunkFn(*session),
        [](WalSeq) { return true; }, Concurrent(4));
    const auto caller = std::this_thread::get_id();
    auto result = fetcher.Sync();
    ASSERT_EQ(result.status, CheckpointSyncStatus::kOk) << result.error;
    EXPECT_FALSE(standby.FindObject(TenantId("tenant"), "local-only"));
    EXPECT_EQ(standby.ObjectCount(), 100u);
    const auto threads = recording->cleanup_threads();
    ASSERT_FALSE(threads.empty());
    EXPECT_FALSE(threads.contains(caller));
    EXPECT_LE(threads.size(), 4u);
}

// With the standby's resident pool the shards and the residual cleanup run
// on its threads, and two syncs in a row reuse them: the fetch starts none.
TEST_F(CheckpointFetcherTest, SyncRunsOnTheResidentPool) {
    Leader leader;
    leader.tenants = {"tenant", "tenant-b"};
    leader.objects = ManyObjects("tenant", 300);
    SimpleHACheckpointServePool pool(3, nullptr, "standby worker");
    std::vector<std::thread::id> owners(pool.threads());
    std::vector<SimpleHACheckpointServePool::Task> identify(owners.size());
    for (size_t i = 0; i < owners.size(); ++i) {
        identify[i] = [&, i] { owners[i] = std::this_thread::get_id(); };
    }
    pool.RunOnOwners(std::move(identify));
    std::mutex mutex;
    std::set<std::thread::id> pull_threads;
    bool wrong_owner = false;
    for (int round = 0; round < 2; ++round) {
        auto session = MakeSession(leader);
        auto chunk_fn = ChunkFn(*session);
        auto store = std::make_unique<RecordingStore>(MakeDataRecordStore());
        RecordingStore* recording = store.get();
        LocalCheckpoint standby(std::move(store));
        standby.UpsertObject(MakeObject("tenant", "local-only", 1));
        CheckpointFetchOptions options = Concurrent(3);
        options.max_chunk_bytes = 32;
        options.pool = &pool;
        SimpleHACheckpointFetcher fetcher(
            standby, BeginFn(*session),
            [&](const IncarnationId& session_id,
                const std::string& checkpoint_id, uint32_t tenant_index,
                uint32_t shard_index, uint64_t offset, uint32_t max_bytes) {
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    pull_threads.insert(std::this_thread::get_id());
                    wrong_owner |= std::this_thread::get_id() !=
                                   owners[shard_index % owners.size()];
                }
                return chunk_fn(session_id, checkpoint_id, tenant_index,
                                shard_index, offset, max_bytes);
            },
            [](WalSeq) { return true; }, options);
        auto result = fetcher.Sync();
        ASSERT_EQ(result.status, CheckpointSyncStatus::kOk) << result.error;
        EXPECT_EQ(standby.ObjectCount(), 300u);
        EXPECT_FALSE(standby.FindObject(TenantId("tenant"), "local-only"));
        for (const auto& thread : recording->cleanup_threads()) {
            std::lock_guard<std::mutex> lock(mutex);
            pull_threads.insert(thread);
        }
    }
    EXPECT_FALSE(wrong_owner);
    // All pages, tenants, and both syncs used the same physical lanes.
    EXPECT_EQ(pull_threads.size(), owners.size());
    EXPECT_FALSE(pull_threads.contains(std::this_thread::get_id()));
}

// A shard task that throws fails the sync instead of leaving the dispatcher
// waiting for it.
TEST_F(CheckpointFetcherTest, ThrowingShardFailsTheSync) {
    Leader leader;
    leader.tenants = {"tenant"};
    leader.objects = ManyObjects("tenant", 50);
    auto session = MakeSession(leader);
    auto chunk_fn = ChunkFn(*session);
    LocalCheckpoint standby;
    SimpleHACheckpointFetcher fetcher(
        standby, BeginFn(*session),
        [&](const IncarnationId& session_id, const std::string& checkpoint_id,
            uint32_t tenant_index, uint32_t shard_index, uint64_t offset,
            uint32_t max_bytes)
            -> tl::expected<CheckpointFetchChunk, std::string> {
            if (shard_index == 7) {
                throw std::runtime_error("decode exploded");
            }
            return chunk_fn(session_id, checkpoint_id, tenant_index,
                            shard_index, offset, max_bytes);
        },
        [](WalSeq) { return true; }, Concurrent(4));
    auto result = fetcher.Sync();
    EXPECT_EQ(result.status, CheckpointSyncStatus::kRetry);
    EXPECT_NE(result.error.find("decode exploded"), std::string::npos)
        << result.error;
    EXPECT_FALSE(standby.merge_complete());
}

// A leader that pages (an older leader, or a shard above the page limit):
// the concurrent fetch reassembles the pages of each shard.
TEST_F(CheckpointFetcherTest, ConcurrentFetchReassemblesPagedShards) {
    Leader leader;
    leader.tenants = {"tenant"};
    leader.objects = ManyObjects("tenant", 3000);
    auto session = MakeSession(leader);
    LocalCheckpoint standby;
    CheckpointFetchOptions options = Concurrent(4);
    options.max_chunk_bytes = 64;  // several pages per shard
    SimpleHACheckpointFetcher fetcher(
        standby, BeginFn(*session), ChunkFn(*session),
        [](WalSeq) { return true; }, options);
    auto result = fetcher.Sync();
    ASSERT_EQ(result.status, CheckpointSyncStatus::kOk) << result.error;
    EXPECT_EQ(standby.ObjectCount(), 3000u);
    EXPECT_EQ(result.objects, 3000u);
}

// A checkpoint without tenants (an empty leader) has no shard to pull, so
// the fetch starts a single worker; its residual cleanup may still have the
// whole local state to destroy, and gets every configured worker.
TEST_F(CheckpointFetcherTest, EmptyCheckpointCleanupUsesEveryWorker) {
    Leader leader;  // no tenants, no objects
    auto store = std::make_unique<RecordingStore>(MakeDataRecordStore());
    RecordingStore* recording = store.get();
    LocalCheckpoint standby(std::move(store));
    standby.UpsertObject(MakeObject("tenant", "local-only", 1));
    auto session = MakeSession(leader);
    // Each cleanup task waits until several have started, so the tasks
    // cannot all run on one thread one after another.
    std::mutex mutex;
    std::condition_variable cv;
    int started = 0;
    recording->set_task_hook([&] {
        std::unique_lock<std::mutex> lock(mutex);
        ++started;
        cv.notify_all();
        cv.wait_for(lock, std::chrono::seconds(5),
                    [&] { return started >= 4; });
    });
    SimpleHACheckpointFetcher fetcher(
        standby, BeginFn(*session), ChunkFn(*session),
        [](WalSeq) { return true; }, Concurrent(4));
    auto result = fetcher.Sync();
    ASSERT_EQ(result.status, CheckpointSyncStatus::kOk) << result.error;
    EXPECT_EQ(standby.ObjectCount(), 0u);
    EXPECT_EQ(recording->cleanup_threads().size(), 4u);
}

// An old request can still occupy a lane when a new leader returns a
// checkpoint with zero tenants. Halt must not wait for that request just to
// recover the local-only records.
TEST_F(CheckpointFetcherTest, HaltCancelsEmptyCheckpointWaitingForRetiredLane) {
    SimpleHACheckpointServePool pool(1, nullptr);
    std::promise<void> entered, release;
    auto release_rpc = release.get_future().share();
    ASSERT_TRUE(pool.TrySubmitTo(0, [&, release_rpc] {
        entered.set_value();
        release_rpc.wait();
    }));
    entered.get_future().wait();
    Leader leader;
    auto session = MakeSession(leader);
    LocalCheckpoint standby;
    standby.UpsertObject(MakeObject("tenant", "residual", 1));
    SimpleHASyncGate gate;
    auto options = Concurrent(1);
    options.pool = &pool;
    SimpleHACheckpointFetcher fetcher(
        standby, BeginFn(*session), ChunkFn(*session),
        [](WalSeq) { return true; }, options, &gate);
    auto syncing =
        std::async(std::launch::async, [&] { return fetcher.Sync(); });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!standby.merge_in_progress() &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_TRUE(standby.merge_in_progress());
    auto halted = std::async(std::launch::async,
                             [&] { gate.Halt([&] { standby.AbortMerge(); }); });
    EXPECT_EQ(halted.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    EXPECT_EQ(syncing.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    release.set_value();
    halted.get();
    EXPECT_EQ(syncing.get().status, CheckpointSyncStatus::kRetry);
    EXPECT_TRUE(standby.FindObject(TenantId("tenant"), "residual"));
    EXPECT_FALSE(standby.merge_complete());
}

// A final base probe can remain in flight after a role change. Its abandoned
// attempt cannot keep the pool reserved or install over the next controller.
TEST_F(CheckpointFetcherTest, HaltDuringFinalProbeReleasesOwnersForNewSync) {
    SimpleHACheckpointServePool pool(2, nullptr);
    auto options = Concurrent(2);
    options.pool = &pool;
    LocalCheckpoint standby;
    Leader leader;
    auto old_session = MakeSession(leader);
    SimpleHASyncGate old_gate;
    std::promise<void> probing, release;
    auto release_probe = release.get_future();
    SimpleHACheckpointFetcher old_sync(
        standby, BeginFn(*old_session), ChunkFn(*old_session),
        [&](WalSeq) {
            probing.set_value();
            release_probe.wait();
            return true;
        },
        options, &old_gate);
    auto old_result =
        std::async(std::launch::async, [&] { return old_sync.Sync(); });
    if (probing.get_future().wait_for(std::chrono::seconds(5)) !=
        std::future_status::ready) {
        release.set_value();
        FAIL() << "old checkpoint never reached its final probe";
    }
    auto halted = std::async(std::launch::async, [&] {
        old_gate.Halt([&] { standby.AbortMerge(); });
    });
    if (halted.wait_for(std::chrono::seconds(2)) != std::future_status::ready) {
        release.set_value();
        FAIL() << "Halt waited for the old probe";
    }
    halted.get();
    leader.base_seq = 99;
    auto new_session = MakeSession(leader);
    SimpleHACheckpointFetcher new_sync(
        standby, BeginFn(*new_session), ChunkFn(*new_session),
        [](WalSeq) { return true; }, options);
    auto new_result =
        std::async(std::launch::async, [&] { return new_sync.Sync(); });
    EXPECT_EQ(new_result.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    release.set_value();
    EXPECT_EQ(old_result.get().status, CheckpointSyncStatus::kRetry);
    EXPECT_EQ(new_result.get().status, CheckpointSyncStatus::kOk);
    EXPECT_EQ(standby.applied_seq(), 99u);
    EXPECT_TRUE(standby.merge_complete());
}

// Exercise the fetcher's write gate across an entire segment round trip.
class SegmentReplyStore final : public RecordingStore {
   public:
    SegmentReplyStore() : RecordingStore(MakeDataRecordStore()) {}

    void MergeCheckpointShard(uint32_t, std::vector<ObjectRecord> records,
                              SimpleHACheckpointServePool& segments) override {
        segments.RunOnOwners(replies);
        for (auto& record : records) MergeObject(std::move(record));
    }

    std::vector<SimpleHACheckpointServePool::Task> replies;
};

TEST_F(CheckpointFetcherTest, HaltWaitsForAllSegmentRepliesOfAnAdmittedBatch) {
    SimpleHACheckpointServePool segments(2, nullptr);
    auto options = Concurrent(1);
    options.segment_pool = &segments;
    for (const bool fail_second : {false, true}) {
        Leader leader;
        leader.tenants = {"tenant"};
        leader.objects = {MakeObject("tenant", "key", 99)};
        auto session = MakeSession(leader);
        auto store = std::make_unique<SegmentReplyStore>();
        std::promise<void> first_done, second_started, release;
        auto release_second = release.get_future();
        store->replies = {[&] { first_done.set_value(); },
                          [&] {
                              second_started.set_value();
                              release_second.wait();
                              if (fail_second)
                                  throw std::runtime_error("segment failed");
                          }};
        LocalCheckpoint standby(std::move(store));
        standby.UpsertObject(MakeObject("tenant", "key", 1));
        SimpleHASyncGate gate;
        SimpleHACheckpointFetcher fetcher(
            standby, BeginFn(*session), ChunkFn(*session),
            [](WalSeq) { return true; }, options, &gate);
        auto sync =
            std::async(std::launch::async, [&] { return fetcher.Sync(); });
        if (first_done.get_future().wait_for(std::chrono::seconds(5)) !=
                std::future_status::ready ||
            second_started.get_future().wait_for(std::chrono::seconds(5)) !=
                std::future_status::ready) {
            release.set_value();
            FAIL() << "the admitted batch did not reach both segment owners";
        }
        auto halt = std::async(std::launch::async, [&] {
            gate.Halt([&] { standby.AbortMerge(); });
        });
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (!gate.halted() && std::chrono::steady_clock::now() < deadline)
            std::this_thread::yield();
        EXPECT_TRUE(gate.halted());
        EXPECT_EQ(halt.wait_for(std::chrono::seconds(0)),
                  std::future_status::timeout);
        release.set_value();
        halt.get();
        EXPECT_EQ(sync.get().status, CheckpointSyncStatus::kRetry);
        const auto object = standby.FindObject(TenantId("tenant"), "key");
        ASSERT_TRUE(object.has_value());
        EXPECT_EQ(object->size, fail_second ? 1u : 99u);
        EXPECT_FALSE(standby.merge_complete());
        EXPECT_EQ(standby.applied_seq(), 0u);
    }
}

class InterruptedInstallStore final : public RecordingStore {
   public:
    InterruptedInstallStore() : RecordingStore(MakeDataRecordStore()) {}

    ResidualCounts EraseResiduals(const ParallelRunner& run) override {
        if (calls++ == 0) {
            run({[this] {
                EXPECT_TRUE(EraseObject(TenantId("tenant"), "first"));
                throw std::runtime_error("injected after first residual");
            }});
            return {};
        }
        EXPECT_FALSE(run);  // Recovery in Halt cannot wait for shard workers.
        return RecordingStore::EraseResiduals(run);
    }
    size_t calls{0};
};

TEST_F(CheckpointFetcherTest,
       HaltCompletesPartiallyCleanedInstallBeforePublishingBase) {
    Leader leader;
    auto session = MakeSession(leader);
    auto store = std::make_unique<InterruptedInstallStore>();
    auto* recording = store.get();
    LocalCheckpoint standby(std::move(store));
    standby.SetIncarnation("old");
    ASSERT_TRUE(standby.SetApplied(5));
    standby.UpsertObject(MakeObject("tenant", "first", 1));
    standby.UpsertObject(MakeObject("tenant", "remaining", 2));
    SimpleHASyncGate gate;
    SimpleHACheckpointFetcher fetcher(
        standby, BeginFn(*session), ChunkFn(*session),
        [](WalSeq) { return true; }, Concurrent(2), &gate);
    const auto result = fetcher.Sync();
    ASSERT_EQ(result.status, CheckpointSyncStatus::kRetry);
    EXPECT_EQ(recording->calls, 1u);
    EXPECT_EQ(standby.ObjectCount(), 1u);
    EXPECT_EQ(standby.applied_seq(), 5u);
    EXPECT_EQ(standby.incarnation(), "old");
    EXPECT_FALSE(standby.merge_complete());
    gate.Halt([&] { standby.AbortMerge(); });
    EXPECT_EQ(recording->calls, 2u);
    EXPECT_TRUE(standby.merge_complete());
    EXPECT_EQ(standby.ObjectCount(), 0u);
    EXPECT_EQ(standby.applied_seq(), leader.base_seq);
    EXPECT_EQ(standby.incarnation(), leader.incarnation);
}

class DeferredStore final : public RecordingStore {
   public:
    DeferredStore() : RecordingStore(MakeDataRecordStore()) {}

    void MergeSegment(SegmentRecord record) override {
        header_threads.push_back(std::this_thread::get_id());
        RecordingStore::MergeSegment(std::move(record));
    }
    std::vector<std::thread::id> header_threads;

    void MergeCheckpointShard(uint32_t, std::vector<ObjectRecord> records,
                              SimpleHACheckpointServePool&) override {
        batches.push_back(records.size());
        for (auto& record : records) MergeObject(std::move(record));
        pending_ = true;
    }
    bool HasDeferredCheckpointRecords() const override { return pending_; }
    void DrainCheckpointDeferred(const ParallelRunner&) override {
        ++drains;
        pending_ = false;
    }
    std::vector<size_t> batches;
    size_t drains{0};

   private:
    bool pending_{false};
};

TEST_F(CheckpointFetcherTest, ResumesDecodedShardAfterDrainingDeferredRecords) {
    SimpleHACheckpointServePool segments(2, nullptr);
    auto options = Concurrent(3);
    options.segment_pool = &segments;
    auto store = std::make_unique<DeferredStore>();
    auto* recording = store.get();
    LocalCheckpoint standby(std::move(store));
    CheckpointFetchBegin begin;
    begin.incarnation = "inc-1";
    begin.base_seq = 42;
    begin.shard_count = 1;
    auto memory = MakeSegment({1, 4});
    auto disk = MakeSegment({2, 5});
    disk.kind = SegmentKind::kLocalDisk;
    while (boost::hash<UUID>{}(disk.client_id) % 2 ==
           boost::hash<UUID>{}(disk.id) % 2) {
        ++disk.client_id.second;
    }
    begin.segments = {memory, disk};
    std::vector<std::thread::id> segment_ids(2);
    segments.RunOnOwners(
        {[&] { segment_ids[0] = std::this_thread::get_id(); },
         [&] { segment_ids[1] = std::this_thread::get_id(); }});
    begin.tenants = {"tenant"};
    auto records = ManyObjects("tenant", 600);
    const auto data = EncodeObjectRecords(records);
    int chunks = 0;
    SimpleHACheckpointFetcher fetcher(
        standby, {},
        [&](const auto&, const auto&, uint32_t, uint32_t, uint64_t, uint32_t) {
            ++chunks;
            CheckpointFetchChunk chunk;
            chunk.done = true;
            chunk.next_offset = data.size();
            chunk.data = data;
            return tl::expected<CheckpointFetchChunk, std::string>(
                std::move(chunk));
        },
        [](WalSeq) { return true; }, options);
    const auto result = fetcher.SyncFromBegin(begin);
    ASSERT_EQ(result.status, CheckpointSyncStatus::kOk) << result.error;
    EXPECT_EQ(chunks, 1);
    EXPECT_EQ(result.bytes, data.size());
    EXPECT_EQ(result.objects, records.size());
    EXPECT_EQ(standby.ObjectCount(), records.size());
    EXPECT_EQ(recording->batches, (std::vector<size_t>{256, 256, 88}));
    EXPECT_EQ(recording->drains, 3u);
    EXPECT_EQ(recording->header_threads,
              (std::vector<std::thread::id>{
                  segment_ids[boost::hash<UUID>{}(memory.id) % 2],
                  segment_ids[boost::hash<UUID>{}(disk.client_id) % 2]}));
}

// A base+1 probe that fails in transport says nothing about the ring: the
// periodic check skips it, and the sync completes.
TEST_F(CheckpointFetcherTest,
       BaseCheckTransportFailureDuringPullIsNotAnOverrun) {
    Leader leader;
    leader.tenants = {"tenant"};
    leader.objects = ManyObjects("tenant", 200);
    auto session = MakeSession(leader);
    auto chunk_fn = ChunkFn(*session);
    std::atomic<uint32_t> pulled{0};
    auto slow_chunk_fn = [&](const IncarnationId& session_id,
                             const std::string& checkpoint_id,
                             uint32_t tenant_index, uint32_t shard_index,
                             uint64_t offset, uint32_t max_bytes) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        ++pulled;
        return chunk_fn(session_id, checkpoint_id, tenant_index, shard_index,
                        offset, max_bytes);
    };
    // Every check fails in transport while shards are still being pulled;
    // the final check, after the last shard, answers.
    std::atomic<int> transport_failures{0};
    CheckpointFetchOptions options = Concurrent(2);
    options.base_check_interval = std::chrono::milliseconds(20);
    LocalCheckpoint standby;
    SimpleHACheckpointFetcher fetcher(
        standby, BeginFn(*session), slow_chunk_fn,
        [&](WalSeq) -> tl::expected<bool, std::string> {
            if (pulled.load() < kCheckpointShardCount) {
                ++transport_failures;
                return tl::make_unexpected(std::string("rpc timeout"));
            }
            return true;
        },
        options);
    auto& metrics = SimpleHAMetrics::instance();
    const int64_t overruns = metrics.ring_overruns_total.value();
    const int64_t early_aborts = metrics.checkpoint_early_aborts_total.value();
    auto result = fetcher.Sync();
    ASSERT_EQ(result.status, CheckpointSyncStatus::kOk) << result.error;
    // The pull takes ~0.5s (1024 shards, 1ms each, 2 workers): several
    // checks ran into the failure and were skipped.
    EXPECT_GE(transport_failures.load(), 1);
    EXPECT_EQ(metrics.ring_overruns_total.value(), overruns);
    EXPECT_EQ(metrics.checkpoint_early_aborts_total.value(), early_aborts);
    EXPECT_TRUE(standby.merge_complete());
    EXPECT_EQ(standby.ObjectCount(), 200u);
}

// The final base+1 check failing in transport does not install the merge,
// and is not counted as a ring overrun either.
TEST_F(CheckpointFetcherTest, FinalBaseCheckTransportFailureIsNotAnOverrun) {
    Leader leader;
    leader.tenants = {"tenant"};
    leader.objects = {MakeObject("tenant", "peer-key", 99)};
    LocalCheckpoint standby;
    standby.UpsertObject(MakeObject("tenant", "local-only", 1));
    auto session = MakeSession(leader);
    SimpleHACheckpointFetcher fetcher(
        standby, BeginFn(*session), ChunkFn(*session),
        [](WalSeq) -> tl::expected<bool, std::string> {
            return tl::make_unexpected(std::string("rpc timeout"));
        });
    auto& metrics = SimpleHAMetrics::instance();
    const int64_t overruns = metrics.ring_overruns_total.value();
    auto result = fetcher.Sync();
    EXPECT_EQ(result.status, CheckpointSyncStatus::kResync);
    EXPECT_NE(result.error.find("could not be checked"), std::string::npos)
        << result.error;
    EXPECT_EQ(metrics.ring_overruns_total.value(), overruns);
    EXPECT_FALSE(standby.merge_complete());
    EXPECT_TRUE(standby.FindObject(TenantId("tenant"), "local-only"));
}

}  // namespace
}  // namespace mooncake::ha::simple_ha
