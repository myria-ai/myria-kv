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

#include "master_service.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "types.h"

namespace mooncake::test {

class SkipOffloadKeySuffixesTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("SkipOffloadKeySuffixesTest");
        FLAGS_logtostderr = true;
    }

    void TearDown() override { google::ShutdownGoogleLogging(); }

    static constexpr size_t kDefaultSegmentBase = 0x300000000;

    Segment MakeSegment(std::string name, size_t base, size_t size) const {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = std::move(name);
        segment.base = base;
        segment.size = size;
        segment.te_endpoint = segment.name;
        return segment;
    }

    struct MountedSegmentContext {
        UUID segment_id;
        UUID client_id;
    };

    MountedSegmentContext PrepareSegment(MasterService& service,
                                         std::string name, size_t base,
                                         size_t size,
                                         std::string host = "") const {
        Segment segment = MakeSegment(std::move(name), base, size);
        segment.host_id = std::move(host);
        UUID client_id = generate_uuid();
        auto mount_result = service.MountSegment(segment, client_id);
        EXPECT_TRUE(mount_result.has_value());
        return {.segment_id = segment.id, .client_id = client_id};
    }

    // Put an object and complete it.
    void PutObject(MasterService& service, const UUID& client_id,
                   const std::string& key, size_t size = 1024) {
        ReplicateConfig config;
        config.replica_num = 1;
        auto put_start =
            service.PutStart(client_id, key, TenantId::Default(), size, config);
        ASSERT_TRUE(put_start.has_value()) << "PutStart failed for key=" << key;
        auto put_end = service.PutEnd(client_id, key, TenantId::Default(),
                                      ReplicaType::MEMORY);
        ASSERT_TRUE(put_end.has_value()) << "PutEnd failed for key=" << key;
    }

    // Drain the offload queue via OffloadObjectHeartbeat.
    std::unordered_map<std::string, int64_t> DrainOffloadQueue(
        MasterService& service, const UUID& client_id) {
        auto res = service.OffloadObjectHeartbeat(client_id, true);
        if (!res) {
            return {};
        }
        std::unordered_map<std::string, int64_t> queued;
        for (const auto& task : res.value()) {
            queued[task.key] = task.size;
        }
        return queued;
    }

    // Whether `key` is fully gone: its metadata was erased after the
    // deferred drop of an eviction.
    bool ObjectGone(MasterService& service, const std::string& key) {
        auto result = service.GetReplicaList(key, TenantId::Default());
        return !result.has_value() &&
               result.error() == ErrorCode::OBJECT_NOT_FOUND;
    }

    // The memory replicas of `key`, read without renewing its lease.
    static std::vector<ReplicaID> MemoryIds(MasterService& service,
                                            const std::string& key) {
        std::vector<ReplicaID> ids;
        auto list = service.GetReplicaListForAdmin(key, TenantId::Default());
        if (!list.has_value()) {
            return ids;
        }
        for (const auto& replica : list->replicas) {
            if (replica.is_memory_replica()) {
                ids.push_back(replica.id);
            }
        }
        std::sort(ids.begin(), ids.end());
        return ids;
    }

    static size_t DiskCount(MasterService& service, const std::string& key) {
        auto list = service.GetReplicaListForAdmin(key, TenantId::Default());
        if (!list.has_value()) {
            return 0;
        }
        size_t disks = 0;
        for (const auto& replica : list->replicas) {
            disks += replica.is_local_disk_replica() ? 1 : 0;
        }
        return disks;
    }

    template <typename Predicate>
    void WaitUntil(
        Predicate&& predicate,
        std::chrono::milliseconds timeout = std::chrono::milliseconds(4000),
        std::chrono::milliseconds interval =
            std::chrono::milliseconds(50)) const {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline) {
            if (predicate()) {
                return;
            }
            std::this_thread::sleep_for(interval);
        }
        EXPECT_TRUE(predicate());
    }
};

// =============================================================================
// Eager mode (offload at PutEnd, the default): a key ending in a suffix
// stays out of the offload queue; every other key queues as before.
// =============================================================================

TEST_F(SkipOffloadKeySuffixesTest, EagerSkipKeyStaysOutOfOffloadQueue) {
    MasterServiceConfig config;
    config.enable_offload = true;
    config.skip_offload_key_suffixes = "_swa";
    config.default_kv_lease_ttl = 2000;
    auto service = std::make_unique<MasterService>(config);
    auto& metrics = MasterMetricManager::instance();
    const auto skipped_before = metrics.get_offload_skipped_keys();

    constexpr size_t seg_size = 1024 * 1024 * 16;
    auto ctx =
        PrepareSegment(*service, "test_segment", kDefaultSegmentBase, seg_size);
    ASSERT_TRUE(
        service->MountLocalDiskSegment(ctx.client_id, true).has_value());

    PutObject(*service, ctx.client_id, "key_0_swa");
    PutObject(*service, ctx.client_id, "key_1_k");

    auto queued = DrainOffloadQueue(*service, ctx.client_id);
    EXPECT_EQ(queued.size(), 1u)
        << "only the non-suffix key should be in the offload queue";
    EXPECT_TRUE(queued.count("key_1_k"));
    EXPECT_FALSE(queued.count("key_0_swa"));
    EXPECT_EQ(metrics.get_offload_skipped_keys(), skipped_before + 1);

    service->RemoveAll();
}

// The default "_swa" covers sglang's swa/draft_swa/auxiliary_swa pool
// spellings ("_{pp_rank}_{pool}" key tails) and does not over-match.
TEST_F(SkipOffloadKeySuffixesTest, SuffixMatchingCoversPoolSpellings) {
    MasterServiceConfig config;
    config.enable_offload = true;
    config.skip_offload_key_suffixes = "_swa,_swa_k,_swa_v";
    config.default_kv_lease_ttl = 2000;
    auto service = std::make_unique<MasterService>(config);
    auto& metrics = MasterMetricManager::instance();
    const auto skipped_before = metrics.get_offload_skipped_keys();

    constexpr size_t seg_size = 1024 * 1024 * 16;
    auto ctx =
        PrepareSegment(*service, "test_segment", kDefaultSegmentBase, seg_size);
    ASSERT_TRUE(
        service->MountLocalDiskSegment(ctx.client_id, true).has_value());

    // MLA names SWA objects "..._swa" (draft: "..._draft_swa"); an MHA
    // backend names them "..._swa_k"/"..._swa_v" (draft: "..._draft_swa_k"
    // "/_v"). Every spelling is skipped; near misses are not.
    const std::vector<std::string> skipped = {
        "x_swa",     "x_0_swa",         "x_draft_swa",    "x_0_swa_k",
        "x_0_swa_v", "x_1_draft_swa_k", "x_1_draft_swa_v"};
    const std::vector<std::string> offloaded = {
        "x_swafoo", "x_0_k", "x_0_kv_k", "x_indexer", "x_sw", "x_0_swa_x"};
    for (const auto& key : skipped) {
        PutObject(*service, ctx.client_id, key);
    }
    for (const auto& key : offloaded) {
        PutObject(*service, ctx.client_id, key);
    }

    auto queued = DrainOffloadQueue(*service, ctx.client_id);
    EXPECT_EQ(queued.size(), offloaded.size());
    for (const auto& key : skipped) {
        EXPECT_FALSE(queued.count(key)) << "key " << key << " must be skipped";
    }
    for (const auto& key : offloaded) {
        EXPECT_TRUE(queued.count(key)) << "key " << key << " must be offloaded";
    }
    EXPECT_EQ(metrics.get_offload_skipped_keys(),
              skipped_before + static_cast<int64_t>(skipped.size()));

    service->RemoveAll();
}

// A comma-separated list skips every suffix (entries trimmed); an empty
// configuration turns the skip off.
TEST_F(SkipOffloadKeySuffixesTest, MultipleSuffixesAndEmptyConfig) {
    constexpr size_t seg_size = 1024 * 1024 * 16;

    {
        MasterServiceConfig config;
        config.enable_offload = true;
        config.skip_offload_key_suffixes = "_swa, _state";
        config.default_kv_lease_ttl = 2000;
        auto service = std::make_unique<MasterService>(config);
        auto ctx = PrepareSegment(*service, "test_segment", kDefaultSegmentBase,
                                  seg_size);
        ASSERT_TRUE(
            service->MountLocalDiskSegment(ctx.client_id, true).has_value());

        PutObject(*service, ctx.client_id, "x_1_swa");
        PutObject(*service, ctx.client_id, "x_1_state");
        PutObject(*service, ctx.client_id, "x_1_k");

        auto queued = DrainOffloadQueue(*service, ctx.client_id);
        EXPECT_EQ(queued.size(), 1u);
        EXPECT_TRUE(queued.count("x_1_k"));

        service->RemoveAll();
    }

    {
        // Empty suffixes: every key offloads as before.
        MasterServiceConfig config;
        config.enable_offload = true;
        config.skip_offload_key_suffixes = "";
        config.default_kv_lease_ttl = 2000;
        auto service = std::make_unique<MasterService>(config);
        auto ctx = PrepareSegment(*service, "test_segment", kDefaultSegmentBase,
                                  seg_size);
        ASSERT_TRUE(
            service->MountLocalDiskSegment(ctx.client_id, true).has_value());

        PutObject(*service, ctx.client_id, "x_2_swa");
        PutObject(*service, ctx.client_id, "x_2_k");

        auto queued = DrainOffloadQueue(*service, ctx.client_id);
        EXPECT_EQ(queued.size(), 2u);
        EXPECT_TRUE(queued.count("x_2_swa"));
        EXPECT_TRUE(queued.count("x_2_k"));

        service->RemoveAll();
    }
}

// Eager-mode steady state: under memory eviction a skip key loses its last
// replica and its metadata goes, while a non-skip key survives, its memory
// replica pinned by the offload task queued at PutEnd.
TEST_F(SkipOffloadKeySuffixesTest, EagerSkipKeyEvictedCleanlyNonSkipPinned) {
    const uint64_t kv_lease_ttl = 500;
    MasterServiceConfig config;
    config.enable_offload = true;
    config.skip_offload_key_suffixes = "_swa";
    config.default_kv_lease_ttl = kv_lease_ttl;
    auto service = std::make_unique<MasterService>(config);

    constexpr size_t seg_size = 1024 * 1024 * 16;
    auto ctx =
        PrepareSegment(*service, "test_segment", kDefaultSegmentBase, seg_size);
    ASSERT_TRUE(
        service->MountLocalDiskSegment(ctx.client_id, true).has_value());

    for (int i = 0; i < 4; ++i) {
        PutObject(*service, ctx.client_id,
                  "steady_" + std::to_string(i) + "_swa");
        PutObject(*service, ctx.client_id,
                  "steady_" + std::to_string(i) + "_k");
    }

    // Let the leases expire, then evict everything evictable.
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl * 2));
    service->RunBatchEvictForTesting(1.0, 1.0);

    for (int i = 0; i < 4; ++i) {
        const std::string skip_key = "steady_" + std::to_string(i) + "_swa";
        WaitUntil([&] { return ObjectGone(*service, skip_key); });
    }
    for (int i = 0; i < 4; ++i) {
        const std::string key = "steady_" + std::to_string(i) + "_k";
        auto result = service->GetReplicaList(key, TenantId::Default());
        EXPECT_TRUE(result.has_value())
            << "non-skip key " << key
            << " must stay pinned by its offload task";
    }

    service->RemoveAll();
}

// =============================================================================
// Offload-on-evict mode: eviction offloads a non-skip key as before, and
// evicts a skip key without queueing an offload.
// =============================================================================

TEST_F(SkipOffloadKeySuffixesTest, OnEvictSkipKeyEvictedWithoutOffload) {
    const uint64_t kv_lease_ttl = 500;
    MasterServiceConfig config;
    config.enable_offload = true;
    config.offload_on_evict = true;
    config.skip_offload_key_suffixes = "_swa";
    config.default_kv_lease_ttl = kv_lease_ttl;
    auto service = std::make_unique<MasterService>(config);

    constexpr size_t seg_size = 1024 * 1024 * 16;
    auto ctx =
        PrepareSegment(*service, "test_segment", kDefaultSegmentBase, seg_size);
    ASSERT_TRUE(
        service->MountLocalDiskSegment(ctx.client_id, true).has_value());

    for (int i = 0; i < 4; ++i) {
        PutObject(*service, ctx.client_id,
                  "onevict_" + std::to_string(i) + "_swa");
        PutObject(*service, ctx.client_id,
                  "onevict_" + std::to_string(i) + "_k");
    }

    // Offload-on-evict queues nothing at PutEnd, skip or not.
    auto queued = DrainOffloadQueue(*service, ctx.client_id);
    EXPECT_TRUE(queued.empty());

    // Let the leases expire, then evict everything evictable.
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl * 2));
    service->RunBatchEvictForTesting(1.0, 1.0);

    // Only the non-skip keys were queued for offload; the skip keys were
    // evicted without one.
    queued = DrainOffloadQueue(*service, ctx.client_id);
    EXPECT_EQ(queued.size(), 4u);
    for (int i = 0; i < 4; ++i) {
        EXPECT_TRUE(queued.count("onevict_" + std::to_string(i) + "_k"));
        EXPECT_FALSE(queued.count("onevict_" + std::to_string(i) + "_swa"));
    }

    // The skip keys are fully gone; the queued keys stay pinned and alive.
    for (int i = 0; i < 4; ++i) {
        const std::string skip_key = "onevict_" + std::to_string(i) + "_swa";
        WaitUntil([&] { return ObjectGone(*service, skip_key); });
    }
    for (int i = 0; i < 4; ++i) {
        const std::string key = "onevict_" + std::to_string(i) + "_k";
        auto result = service->GetReplicaList(key, TenantId::Default());
        EXPECT_TRUE(result.has_value());
    }

    service->RemoveAll();
}

// Suffixes without enable_offload change nothing: no key ever offloads.
TEST_F(SkipOffloadKeySuffixesTest, SuffixesWithoutEnableOffloadChangeNothing) {
    MasterServiceConfig config;
    config.enable_offload = false;
    config.skip_offload_key_suffixes = "_swa";
    config.default_kv_lease_ttl = 2000;
    auto service = std::make_unique<MasterService>(config);

    constexpr size_t seg_size = 1024 * 1024 * 16;
    auto ctx =
        PrepareSegment(*service, "test_segment", kDefaultSegmentBase, seg_size);
    // No local disk segment can be mounted without enable_offload, so no
    // object can be offloaded whatever the suffixes are.

    PutObject(*service, ctx.client_id, "nooffload_0_swa");
    PutObject(*service, ctx.client_id, "nooffload_1_k");

    for (const auto& key : {"nooffload_0_swa", "nooffload_1_k"}) {
        auto result = service->GetReplicaList(key, TenantId::Default());
        EXPECT_TRUE(result.has_value()) << "key " << key << " must stay";
    }

    service->RemoveAll();
}

// mem1_ssd2 (cross-host-replica.md 11): a put is given a cross-host second
// memory replica, which goes once its owner has offloaded it. A skip key
// never offloads, so it is given none: it keeps the first memory replica
// alone, as one under enable_offload=false does, instead of writing a copy
// across hosts only to drop it at PutEnd.
TEST_F(SkipOffloadKeySuffixesTest, Mem1Ssd2KeepsOneMemoryReplicaOfSkipKey) {
    MasterServiceConfig config;
    config.enable_offload = true;
    config.cross_host_replica_mode = CrossHostReplicaMode::MEM1_SSD2;
    config.skip_offload_key_suffixes = "_swa";
    config.default_kv_lease_ttl = 0;
    config.client_live_ttl_sec = 600;
    auto service = std::make_unique<MasterService>(config);
    auto& metrics = MasterMetricManager::instance();
    const auto skipped_before = metrics.get_offload_skipped_keys();

    constexpr size_t seg_size = 16 * 1024 * 1024;
    auto a = PrepareSegment(*service, "seg_a", kDefaultSegmentBase, seg_size,
                            "10.60.0.1");
    auto b = PrepareSegment(*service, "seg_b",
                            kDefaultSegmentBase + seg_size + 4096, seg_size,
                            "10.60.0.2");
    ASSERT_TRUE(service->MountLocalDiskSegment(a.client_id, true).has_value());
    ASSERT_TRUE(service->MountLocalDiskSegment(b.client_id, true).has_value());

    ReplicateConfig replicate;
    replicate.replica_num = 1;
    replicate.preferred_segments = {"seg_a"};
    auto put = [&](const std::string& key, size_t replicas) {
        auto start = service->PutStart(a.client_id, key, TenantId::Default(),
                                       1024, replicate);
        EXPECT_TRUE(start.has_value()) << key;
        if (!start.has_value()) {
            return ReplicaID{0};
        }
        EXPECT_EQ(start->size(), replicas) << key;
        EXPECT_TRUE(service
                        ->PutEnd(a.client_id, key, TenantId::Default(),
                                 ReplicaType::MEMORY)
                        .has_value());
        return start->empty() ? ReplicaID{0} : start->front().id;
    };

    const ReplicaID skip_first = put("mem1_0_swa", 1);
    const ReplicaID kept_first = put("mem1_0_k", 2);
    ASSERT_NE(skip_first, 0u);
    ASSERT_NE(kept_first, 0u);

    // The skip key has its one replica, no disk copy, and nothing queued
    // for it: there is no second copy whose owner could offload it.
    EXPECT_EQ(MemoryIds(*service, "mem1_0_swa"),
              (std::vector<ReplicaID>{skip_first}));
    EXPECT_EQ(DiskCount(*service, "mem1_0_swa"), 0u);
    auto queued_a = DrainOffloadQueue(*service, a.client_id);
    EXPECT_FALSE(queued_a.count("mem1_0_swa"));
    EXPECT_TRUE(queued_a.count("mem1_0_k"));

    // The non-skip key keeps both: its second replica waits for the
    // offload it was queued with.
    EXPECT_EQ(MemoryIds(*service, "mem1_0_k").size(), 2u);
    service->RunSecondMemoryDropsForTesting(std::chrono::milliseconds(600));
    EXPECT_EQ(MemoryIds(*service, "mem1_0_k").size(), 2u);
    EXPECT_EQ(metrics.get_offload_skipped_keys(), skipped_before + 1);

    service->RemoveAll();
}

// mem2_ssd2 is out of scope for the mem1_ssd2 exclusion: a skip key still
// gets its cross-host second replica, which never offloads and so stays
// until evicted. Locked in so that the exclusion cannot quietly widen.
TEST_F(SkipOffloadKeySuffixesTest, Mem2Ssd2KeepsSecondReplicaOfSkipKey) {
    MasterServiceConfig config;
    config.enable_offload = true;
    config.cross_host_replica_mode = CrossHostReplicaMode::MEM2_SSD2;
    config.skip_offload_key_suffixes = "_swa";
    config.default_kv_lease_ttl = 0;
    config.client_live_ttl_sec = 600;
    auto service = std::make_unique<MasterService>(config);

    constexpr size_t seg_size = 16 * 1024 * 1024;
    auto a = PrepareSegment(*service, "seg_a", kDefaultSegmentBase, seg_size,
                            "10.60.0.1");
    auto b = PrepareSegment(*service, "seg_b",
                            kDefaultSegmentBase + seg_size + 4096, seg_size,
                            "10.60.0.2");
    ASSERT_TRUE(service->MountLocalDiskSegment(a.client_id, true).has_value());
    ASSERT_TRUE(service->MountLocalDiskSegment(b.client_id, true).has_value());

    ReplicateConfig replicate;
    replicate.replica_num = 1;
    replicate.preferred_segments = {"seg_a"};
    auto start = service->PutStart(a.client_id, "mem2_0_swa",
                                   TenantId::Default(), 1024, replicate);
    ASSERT_TRUE(start.has_value());
    EXPECT_EQ(start->size(), 2u) << "mem2_ssd2 still allocates the second one";
    ASSERT_TRUE(service->PutEnd(a.client_id, "mem2_0_swa", TenantId::Default(),
                                ReplicaType::MEMORY)
                    .has_value());

    EXPECT_EQ(MemoryIds(*service, "mem2_0_swa").size(), 2u);
    EXPECT_EQ(DiskCount(*service, "mem2_0_swa"), 0u);
    auto queued_a = DrainOffloadQueue(*service, a.client_id);
    EXPECT_FALSE(queued_a.count("mem2_0_swa"));
    EXPECT_FALSE(DrainOffloadQueue(*service, b.client_id).count("mem2_0_swa"));
    // No delayed drop is queued for the second replica here, so both stay
    // after the pass that would run one.
    service->RunSecondMemoryDropsForTesting(std::chrono::milliseconds(600));
    EXPECT_EQ(MemoryIds(*service, "mem2_0_swa").size(), 2u);

    service->RemoveAll();
}

}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
