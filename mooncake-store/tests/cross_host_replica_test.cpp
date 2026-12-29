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

// Tests of the cross-host replica design
// (docs/source/design/store/cross-host-replica.md): the wire fields, the
// replica order by owner heartbeat, and the per-replica PutEnd.

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <map>
#include <set>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <tuple>
#include <unordered_set>
#include <vector>

#include "master_metric_manager.h"
#include "master_service.h"
#include "random.h"
#include "replica_selection.h"
#include "rpc_types.h"
#include "types.h"

namespace mooncake {
namespace legacy {

// The wire types as they were before the cross-host fields, for the
// old/new interoperability tests.
struct GetReplicaListResponse {
    std::vector<Replica::Descriptor> replicas;
    uint64_t lease_ttl_ms{0};
    std::optional<uint64_t> object_checksum;
};
YLT_REFL(GetReplicaListResponse, replicas, lease_ttl_ms, object_checksum);

struct CachedQueryResultResponse {
    bool success{false};
    GetReplicaListResponse value;
    ErrorCode error{ErrorCode::OK};
};
YLT_REFL(CachedQueryResultResponse, success, value, error);

struct ObjectMeta {
    std::string key;
    std::optional<uint64_t> object_checksum;
};
YLT_REFL(ObjectMeta, key, object_checksum);

}  // namespace legacy

namespace test {

namespace {

Replica::Descriptor MemoryReplica(ReplicaID id, const std::string& endpoint) {
    Replica::Descriptor descriptor;
    descriptor.id = id;
    descriptor.status = ReplicaStatus::COMPLETE;
    MemoryDescriptor memory;
    memory.buffer_descriptor.size_ = 1024;
    memory.buffer_descriptor.buffer_address_ = 0x1000 * id;
    memory.buffer_descriptor.protocol_ = "rdma";
    memory.buffer_descriptor.transport_endpoint_ = endpoint;
    descriptor.descriptor_variant = memory;
    return descriptor;
}

Replica::Descriptor LocalDiskReplica(ReplicaID id, uint64_t owner,
                                     const std::string& endpoint) {
    Replica::Descriptor descriptor;
    descriptor.id = id;
    descriptor.status = ReplicaStatus::COMPLETE;
    LocalDiskDescriptor disk;
    disk.client_id = UUID{owner, owner};
    disk.object_size = 1024;
    disk.transport_endpoint = endpoint;
    descriptor.descriptor_variant = disk;
    return descriptor;
}

ReplicaHeartbeat Lost(uint64_t ms, std::string host = "") {
    return ReplicaHeartbeat{ms, std::move(host)};
}

std::vector<ReplicaID> Ids(const std::vector<Replica::Descriptor>& replicas) {
    std::vector<ReplicaID> ids;
    for (const auto& replica : replicas) {
        ids.push_back(replica.id);
    }
    return ids;
}

GetReplicaListResponse NewResponse() {
    GetReplicaListResponse response(
        {MemoryReplica(1, "10.0.0.1:1"), LocalDiskReplica(2, 7, "10.0.0.2:2")},
        5000, 42);
    response.replica_heartbeats = std::vector<ReplicaHeartbeat>{
        Lost(0, "10.0.0.1"), Lost(4000, "10.0.0.2")};
    return response;
}

legacy::GetReplicaListResponse LegacyResponse() {
    return legacy::GetReplicaListResponse{
        {MemoryReplica(1, "10.0.0.1:1"), LocalDiskReplica(2, 7, "10.0.0.2:2")},
        5000,
        42};
}

template <typename T>
T RoundTrip(const auto& value) {
    const auto buffer = struct_pack::serialize(value);
    auto result = struct_pack::deserialize<T>(buffer);
    EXPECT_TRUE(result.has_value());
    return result.has_value() ? std::move(result.value()) : T{};
}

}  // namespace

// ---------------------------------------------------------------------------
// The heartbeat field of GetReplicaListResponse and the outcome field of
// ObjectMeta are struct_pack::compatible fields: an old peer ignores them, a
// new peer reads them as absent from an old one. Checked directly and nested
// as the RPCs carry them (CachedQueryResultResponse, where it is not the last
// field; the vector<expected<...>> of the batch queries; the PutEnd and
// BatchPutEnd arguments).
// ---------------------------------------------------------------------------

TEST(CrossHostWireTest, ReplicaListNewToOld) {
    const auto old_side =
        RoundTrip<legacy::GetReplicaListResponse>(NewResponse());
    EXPECT_EQ(Ids(old_side.replicas), (std::vector<ReplicaID>{1, 2}));
    EXPECT_EQ(old_side.lease_ttl_ms, 5000u);
    EXPECT_EQ(old_side.object_checksum, std::optional<uint64_t>(42));
}

TEST(CrossHostWireTest, ReplicaListOldToNew) {
    const auto new_side = RoundTrip<GetReplicaListResponse>(LegacyResponse());
    EXPECT_EQ(Ids(new_side.replicas), (std::vector<ReplicaID>{1, 2}));
    EXPECT_EQ(new_side.lease_ttl_ms, 5000u);
    EXPECT_FALSE(new_side.replica_heartbeats.has_value());
}

TEST(CrossHostWireTest, ReplicaListNewToNewAndOldToOld) {
    const auto new_side = RoundTrip<GetReplicaListResponse>(NewResponse());
    ASSERT_TRUE(new_side.replica_heartbeats.has_value());
    ASSERT_EQ(new_side.replica_heartbeats->size(), 2u);
    EXPECT_EQ((*new_side.replica_heartbeats)[1].heartbeat_lost_ms, 4000u);
    EXPECT_EQ((*new_side.replica_heartbeats)[1].host_id, "10.0.0.2");

    const auto old_side =
        RoundTrip<legacy::GetReplicaListResponse>(LegacyResponse());
    EXPECT_EQ(Ids(old_side.replicas), (std::vector<ReplicaID>{1, 2}));
}

TEST(CrossHostWireTest, CachedQueryResultBothWays) {
    CachedQueryResultResponse cached(NewResponse());
    const auto old_side = RoundTrip<legacy::CachedQueryResultResponse>(cached);
    EXPECT_TRUE(old_side.success);
    EXPECT_EQ(old_side.error, ErrorCode::OK);
    EXPECT_EQ(Ids(old_side.value.replicas), (std::vector<ReplicaID>{1, 2}));
    const auto new_side = RoundTrip<CachedQueryResultResponse>(cached);
    ASSERT_TRUE(new_side.value.replica_heartbeats.has_value());
    EXPECT_EQ(new_side.value.replica_heartbeats->size(), 2u);

    legacy::CachedQueryResultResponse legacy_cached{true, LegacyResponse(),
                                                    ErrorCode::OK};
    const auto upgraded = RoundTrip<CachedQueryResultResponse>(legacy_cached);
    EXPECT_TRUE(upgraded.success);
    EXPECT_EQ(Ids(upgraded.value.replicas), (std::vector<ReplicaID>{1, 2}));
    EXPECT_FALSE(upgraded.value.replica_heartbeats.has_value());
    const auto old_roundtrip =
        RoundTrip<legacy::CachedQueryResultResponse>(legacy_cached);
    EXPECT_TRUE(old_roundtrip.success);
    EXPECT_EQ(Ids(old_roundtrip.value.replicas),
              (std::vector<ReplicaID>{1, 2}));
}

TEST(CrossHostWireTest, BatchReplicaListBothWays) {
    using NewBatch =
        std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>;
    using OldBatch =
        std::vector<tl::expected<legacy::GetReplicaListResponse, ErrorCode>>;
    NewBatch batch;
    batch.emplace_back(NewResponse());
    batch.emplace_back(tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
    batch.emplace_back(NewResponse());

    const auto old_side = RoundTrip<OldBatch>(batch);
    ASSERT_EQ(old_side.size(), 3u);
    ASSERT_TRUE(old_side[0].has_value());
    EXPECT_EQ(old_side[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    ASSERT_TRUE(old_side[2].has_value());
    EXPECT_EQ(Ids(old_side[2]->replicas), (std::vector<ReplicaID>{1, 2}));

    const auto new_side = RoundTrip<NewBatch>(batch);
    ASSERT_EQ(new_side.size(), 3u);
    ASSERT_TRUE(new_side[2].has_value());
    ASSERT_TRUE(new_side[2]->replica_heartbeats.has_value());

    OldBatch legacy_batch;
    legacy_batch.emplace_back(LegacyResponse());
    legacy_batch.emplace_back(tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
    const auto upgraded = RoundTrip<NewBatch>(legacy_batch);
    ASSERT_EQ(upgraded.size(), 2u);
    ASSERT_TRUE(upgraded[0].has_value());
    EXPECT_FALSE(upgraded[0]->replica_heartbeats.has_value());
    EXPECT_EQ(upgraded[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    const auto old_roundtrip = RoundTrip<OldBatch>(legacy_batch);
    ASSERT_EQ(old_roundtrip.size(), 2u);
    ASSERT_TRUE(old_roundtrip[0].has_value());
    EXPECT_EQ(Ids(old_roundtrip[0]->replicas), (std::vector<ReplicaID>{1, 2}));
    EXPECT_EQ(old_roundtrip[1].error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST(CrossHostWireTest, PutEndArgumentsBothWays) {
    ObjectMeta meta{"key", 9};
    meta.replica_outcome = ReplicaWriteOutcome{{11}, {12}};
    const UUID client{1, 2};

    const auto args = struct_pack::serialize(client, meta, ReplicaType::MEMORY,
                                             std::string("tenant"));
    auto old_side = struct_pack::deserialize<UUID, legacy::ObjectMeta,
                                             ReplicaType, std::string>(args);
    ASSERT_TRUE(old_side.has_value());
    EXPECT_EQ(std::get<1>(*old_side).key, "key");
    EXPECT_EQ(std::get<3>(*old_side), "tenant");
    auto new_side =
        struct_pack::deserialize<UUID, ObjectMeta, ReplicaType, std::string>(
            args);
    ASSERT_TRUE(new_side.has_value());
    ASSERT_TRUE(std::get<1>(*new_side).replica_outcome.has_value());
    EXPECT_EQ(std::get<1>(*new_side).replica_outcome->failed,
              (std::vector<uint64_t>{12}));

    const auto legacy_args =
        struct_pack::serialize(client, legacy::ObjectMeta{"key", 9},
                               ReplicaType::MEMORY, std::string("tenant"));
    auto upgraded =
        struct_pack::deserialize<UUID, ObjectMeta, ReplicaType, std::string>(
            legacy_args);
    ASSERT_TRUE(upgraded.has_value());
    EXPECT_FALSE(std::get<1>(*upgraded).replica_outcome.has_value());
    EXPECT_EQ(std::get<3>(*upgraded), "tenant");
    auto old_roundtrip =
        struct_pack::deserialize<UUID, legacy::ObjectMeta, ReplicaType,
                                 std::string>(legacy_args);
    ASSERT_TRUE(old_roundtrip.has_value());
    EXPECT_EQ(std::get<1>(*old_roundtrip).key, "key");

    std::vector<ObjectMeta> metas{meta, ObjectMeta{"other", std::nullopt}};
    const auto batch_args = struct_pack::serialize(
        client, metas, ReplicaType::MEMORY, std::string("tenant"));
    auto old_batch =
        struct_pack::deserialize<UUID, std::vector<legacy::ObjectMeta>,
                                 ReplicaType, std::string>(batch_args);
    ASSERT_TRUE(old_batch.has_value());
    EXPECT_EQ(std::get<1>(*old_batch).size(), 2u);
    auto new_batch =
        struct_pack::deserialize<UUID, std::vector<ObjectMeta>, ReplicaType,
                                 std::string>(batch_args);
    ASSERT_TRUE(new_batch.has_value());
    EXPECT_TRUE(std::get<1>(*new_batch)[0].replica_outcome.has_value());
    EXPECT_FALSE(std::get<1>(*new_batch)[1].replica_outcome.has_value());
    const auto legacy_batch_args = struct_pack::serialize(
        client, std::vector<legacy::ObjectMeta>{{"key", 9}},
        ReplicaType::MEMORY, std::string("tenant"));
    auto upgraded_batch =
        struct_pack::deserialize<UUID, std::vector<ObjectMeta>, ReplicaType,
                                 std::string>(legacy_batch_args);
    ASSERT_TRUE(upgraded_batch.has_value());
    ASSERT_EQ(std::get<1>(*upgraded_batch).size(), 1u);
    EXPECT_FALSE(std::get<1>(*upgraded_batch)[0].replica_outcome.has_value());
    auto old_batch_roundtrip =
        struct_pack::deserialize<UUID, std::vector<legacy::ObjectMeta>,
                                 ReplicaType, std::string>(legacy_batch_args);
    ASSERT_TRUE(old_batch_roundtrip.has_value());
    ASSERT_EQ(std::get<1>(*old_batch_roundtrip).size(), 1u);
    EXPECT_EQ(std::get<1>(*old_batch_roundtrip)[0].key, "key");
}

// ---------------------------------------------------------------------------
// Replica order by owner heartbeat, and the master side of the per-replica
// PutEnd.
// ---------------------------------------------------------------------------

class CrossHostReplicaTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("CrossHostReplicaTest");
        FLAGS_logtostderr = true;
    }
    void TearDown() override { google::ShutdownGoogleLogging(); }

    static std::atomic<bool>& EvictionFlag(MasterService& service) {
        return service.need_mem_eviction_;
    }

    static bool Order(std::vector<Replica::Descriptor>& replicas,
                      std::vector<ReplicaHeartbeat>& heartbeats) {
        return MasterService::OrderReplicasByHeartbeat(replicas, heartbeats);
    }

    static ReplicaHeartbeat DiskHeartbeat(
        std::chrono::milliseconds loss, std::chrono::milliseconds snapshot_age,
        bool trusted, const std::string& host = "") {
        const auto now = std::chrono::steady_clock::now();
        const UUID owner{41, 42};
        Replica replica(owner, 1024, "10.20.0.1:17813",
                        ReplicaStatus::COMPLETE);
        MasterService::HeartbeatSnapshot snapshot;
        snapshot.taken_at = now - snapshot_age;
        snapshot.trusted = trusted;
        snapshot.last_ping.emplace(owner, now - loss);
        if (!host.empty()) snapshot.host_by_client.emplace(owner, host);
        return MasterService::HeartbeatOfReplica(
            replica, replica.get_descriptor(), &snapshot, now,
            std::chrono::milliseconds(3000));
    }

    static void RefreshProtectionStats(MasterService& service) {
        // This deterministic scan owns the state normally driven by eviction.
        service.eviction_running_ = false;
        service.eviction_wake_cv_.notify_all();
        if (service.eviction_thread_.joinable())
            service.eviction_thread_.join();
        service.protection_stats_cursor_ = 0;
        service.protection_objects_ = {};
        service.protection_bytes_ = {};
        auto now = std::chrono::steady_clock::now() + std::chrono::seconds(1);
        for (size_t i = 0; i < MasterService::kNumShards; ++i) {
            service.RunProtectionStatsStep(now);
            now += std::chrono::milliseconds(100);
        }
    }

    static std::unique_ptr<MasterService> CreateService(
        bool enable_offload = false) {
        MasterServiceConfig config;
        config.default_kv_lease_ttl = 0;
        config.client_live_ttl_sec = 60;
        config.enable_offload = enable_offload;
        return std::make_unique<MasterService>(config);
    }

    static UUID Mount(MasterService& service, const std::string& name,
                      size_t base, const std::string& host_id) {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = name;
        segment.base = base;
        segment.size = 16 * 1024 * 1024;
        segment.te_endpoint = name;
        segment.host_id = host_id;
        const UUID client = generate_uuid();
        EXPECT_TRUE(service.MountSegment(segment, client).has_value());
        return client;
    }

    // Starts a put of `key` with one memory replica on each of `segments`.
    static std::vector<Replica::Descriptor> StartOnEach(
        MasterService& service, const UUID& client, const std::string& key,
        const std::vector<std::string>& segments) {
        ReplicateConfig config;
        config.replica_num = segments.size();
        config.preferred_segments = segments;
        auto start =
            service.PutStart(client, key, TenantId::Default(), 1024, config);
        EXPECT_TRUE(start.has_value());
        return start.value_or(std::vector<Replica::Descriptor>{});
    }

    static tl::expected<void, ErrorCode> EndWith(
        MasterService& service, const UUID& client, const std::string& key,
        std::vector<uint64_t> succeeded, std::vector<uint64_t> failed) {
        ObjectMeta meta{key, std::nullopt};
        meta.replica_outcome =
            ReplicaWriteOutcome{std::move(succeeded), std::move(failed)};
        return service.PutEnd(client, meta, TenantId::Default(),
                              ReplicaType::MEMORY);
    }

    static std::vector<ReplicaID> MemoryReplicaIds(MasterService& service,
                                                   const std::string& key) {
        std::vector<ReplicaID> ids;
        auto list = service.GetReplicaList(key, TenantId::Default());
        if (list.has_value()) {
            for (const auto& replica : list->replicas) {
                if (replica.is_memory_replica()) {
                    ids.push_back(replica.id);
                }
            }
        }
        return ids;
    }
};

TEST_F(CrossHostReplicaTest, HeartbeatThresholdAndStaleSnapshotAreExact) {
    using std::chrono::milliseconds;
    EXPECT_EQ(DiskHeartbeat(milliseconds(3000), milliseconds(0), true)
                  .heartbeat_lost_ms,
              0u);
    EXPECT_EQ(DiskHeartbeat(milliseconds(3001), milliseconds(0), true)
                  .heartbeat_lost_ms,
              3000u);
    EXPECT_EQ(DiskHeartbeat(milliseconds(4999), milliseconds(2000), true)
                  .heartbeat_lost_ms,
              4000u);
    EXPECT_EQ(DiskHeartbeat(milliseconds(4999), milliseconds(2001), true)
                  .heartbeat_lost_ms,
              0u);
    EXPECT_EQ(DiskHeartbeat(milliseconds(4999), milliseconds(0), false)
                  .heartbeat_lost_ms,
              0u);
    EXPECT_EQ(DiskHeartbeat(milliseconds(0), milliseconds(0), true).host_id,
              "10.20.0.1");
    EXPECT_EQ(DiskHeartbeat(milliseconds(0), milliseconds(0), true, "10.20.0.2")
                  .host_id,
              "10.20.0.2");
}

// Within a type, MEMORY by increasing heartbeat loss, LOCAL_DISK by
// decreasing loss; the positions of the types do not move.
TEST_F(CrossHostReplicaTest, OrdersWithinEachTypeOnly) {
    std::vector<Replica::Descriptor> replicas{
        MemoryReplica(1, "10.0.0.1:1"), LocalDiskReplica(2, 1, "10.0.0.1:2"),
        MemoryReplica(3, "10.0.0.2:1"), LocalDiskReplica(4, 2, "10.0.0.2:2")};
    std::vector<ReplicaHeartbeat> heartbeats{Lost(5000), Lost(5000), Lost(0),
                                             Lost(0)};
    EXPECT_TRUE(Order(replicas, heartbeats));
    // MEMORY positions 0 and 2: the online one first. LOCAL_DISK positions 1
    // and 3: the online one last.
    EXPECT_EQ(Ids(replicas), (std::vector<ReplicaID>{3, 2, 1, 4}));
    EXPECT_EQ(heartbeats[0].heartbeat_lost_ms, 0u);
    EXPECT_EQ(heartbeats[1].heartbeat_lost_ms, 5000u);
    EXPECT_EQ(heartbeats[2].heartbeat_lost_ms, 5000u);
    EXPECT_EQ(heartbeats[3].heartbeat_lost_ms, 0u);
}

// All online (the steady state): the order is left exactly as it was.
TEST_F(CrossHostReplicaTest, KeepsOrderWhenAllOnline) {
    std::vector<Replica::Descriptor> replicas{
        MemoryReplica(1, "a:1"), MemoryReplica(2, "b:1"),
        LocalDiskReplica(3, 1, "a:2"), LocalDiskReplica(4, 2, "b:2")};
    std::vector<ReplicaHeartbeat> heartbeats(4, Lost(0));
    EXPECT_FALSE(Order(replicas, heartbeats));
    EXPECT_EQ(Ids(replicas), (std::vector<ReplicaID>{1, 2, 3, 4}));
}

// Both lost: the shorter loss is preferred, ties keep their order.
TEST_F(CrossHostReplicaTest, ShorterLossFirstAndStableTies) {
    std::vector<Replica::Descriptor> replicas{
        MemoryReplica(1, "a:1"), MemoryReplica(2, "b:1"),
        MemoryReplica(3, "c:1"), LocalDiskReplica(4, 1, "a:2"),
        LocalDiskReplica(5, 2, "b:2")};
    std::vector<ReplicaHeartbeat> heartbeats{Lost(9000), Lost(4000), Lost(4000),
                                             Lost(4000), Lost(9000)};
    EXPECT_TRUE(Order(replicas, heartbeats));
    EXPECT_EQ(Ids(replicas), (std::vector<ReplicaID>{2, 3, 1, 5, 4}));
}

// The existing selection, as an old client runs it, picks the replica whose
// owner still pings from the reordered list: the first remote MEMORY, the
// last LOCAL_DISK; a local replica still wins.
TEST_F(CrossHostReplicaTest, OldClientSelectionPicksTheOnlineReplica) {
    {
        std::vector<Replica::Descriptor> replicas{MemoryReplica(1, "a:1"),
                                                  MemoryReplica(2, "b:1")};
        std::vector<ReplicaHeartbeat> heartbeats{Lost(4000), Lost(0)};
        Order(replicas, heartbeats);
        const auto* chosen = SelectBestReplica(replicas, {});
        ASSERT_NE(chosen, nullptr);
        EXPECT_EQ(chosen->id, 2u);
        // A local replica is chosen whatever the order.
        const auto* local = SelectBestReplica(replicas, {"b:1", "a:1"});
        ASSERT_NE(local, nullptr);
        EXPECT_TRUE(local->id == 1u || local->id == 2u);
    }
    {
        std::vector<Replica::Descriptor> replicas{
            LocalDiskReplica(1, 1, "a:2"), LocalDiskReplica(2, 2, "b:2")};
        std::vector<ReplicaHeartbeat> heartbeats{Lost(0), Lost(4000)};
        Order(replicas, heartbeats);
        const auto* chosen = SelectBestReplica(replicas, {});
        ASSERT_NE(chosen, nullptr);
        EXPECT_EQ(chosen->id, 1u);
    }
}

// End to end: a client stops pinging; once its heartbeat has been lost for
// more than 3 s the master lists the other owner's replica first and says
// so in the heartbeat field. The replica is still listed.
TEST_F(CrossHostReplicaTest, ListsTheLostOwnersReplicaLast) {
    auto service = CreateService();
    const UUID a = Mount(*service, "order_a", 0x4100000000, "10.1.0.1");
    const UUID b = Mount(*service, "order_b", 0x4200000000, "10.1.0.2");
    ASSERT_TRUE(service->Ping(a).has_value());
    ASSERT_TRUE(service->Ping(b).has_value());
    const auto started =
        StartOnEach(*service, a, "ordered", {"order_b", "order_a"});
    ASSERT_EQ(started.size(), 2u);
    ASSERT_TRUE(
        service->PutEnd(a, "ordered", TenantId::Default(), ReplicaType::MEMORY)
            .has_value());

    // Both online: every loss is 0 and both hosts are reported.
    std::this_thread::sleep_for(std::chrono::milliseconds(1500));
    {
        auto list = service->GetReplicaList("ordered", TenantId::Default());
        ASSERT_TRUE(list.has_value());
        ASSERT_TRUE(list->replica_heartbeats.has_value());
        ASSERT_EQ(list->replica_heartbeats->size(), 2u);
        std::unordered_set<std::string> hosts;
        for (const auto& heartbeat : *list->replica_heartbeats) {
            EXPECT_EQ(heartbeat.heartbeat_lost_ms, 0u);
            hosts.insert(heartbeat.host_id);
        }
        EXPECT_EQ(hosts,
                  (std::unordered_set<std::string>{"10.1.0.1", "10.1.0.2"}));
    }

    // Only `a` pings from now on.
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(6500);
    while (std::chrono::steady_clock::now() < deadline) {
        ASSERT_TRUE(service->Ping(a).has_value());
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    auto list = service->GetReplicaList("ordered", TenantId::Default());
    ASSERT_TRUE(list.has_value());
    ASSERT_EQ(list->replicas.size(), 2u);
    ASSERT_TRUE(list->replica_heartbeats.has_value());
    EXPECT_EQ(list->replicas[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "order_a");
    EXPECT_EQ((*list->replica_heartbeats)[0].heartbeat_lost_ms, 0u);
    EXPECT_GE((*list->replica_heartbeats)[1].heartbeat_lost_ms, 3000u);
    EXPECT_EQ((*list->replica_heartbeats)[1].heartbeat_lost_ms % 1000, 0u);
    EXPECT_EQ((*list->replica_heartbeats)[1].host_id, "10.1.0.2");

    auto batch = service->BatchGetReplicaList({"ordered"}, TenantId::Default());
    ASSERT_EQ(batch.size(), 1u);
    ASSERT_TRUE(batch[0].has_value());
    EXPECT_EQ(batch[0]
                  ->replicas[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "order_a");

    // `b` pings again: it is online in the next round.
    ASSERT_TRUE(service->Ping(b).has_value());
    std::this_thread::sleep_for(std::chrono::milliseconds(1500));
    list = service->GetReplicaList("ordered", TenantId::Default());
    ASSERT_TRUE(list.has_value());
    for (const auto& heartbeat : *list->replica_heartbeats) {
        EXPECT_EQ(heartbeat.heartbeat_lost_ms, 0u);
    }
}

// A valid outcome commits the written replica and frees the failed one.
TEST_F(CrossHostReplicaTest, PutEndCommitsWrittenReplicasOnly) {
    auto service = CreateService();
    const UUID a = Mount(*service, "end_a", 0x4300000000, "10.2.0.1");
    Mount(*service, "end_b", 0x4400000000, "10.2.0.2");
    const auto started =
        StartOnEach(*service, a, "partial", {"end_a", "end_b"});
    ASSERT_EQ(started.size(), 2u);

    ASSERT_TRUE(
        EndWith(*service, a, "partial", {started[0].id}, {started[1].id})
            .has_value());
    EXPECT_EQ(MemoryReplicaIds(*service, "partial"),
              (std::vector<ReplicaID>{started[0].id}));
    // A retry of the same End is accepted and changes nothing.
    EXPECT_TRUE(
        EndWith(*service, a, "partial", {started[0].id}, {started[1].id})
            .has_value());
    // A different outcome after the commit is refused.
    auto other =
        EndWith(*service, a, "partial", {started[1].id}, {started[0].id});
    ASSERT_FALSE(other.has_value());
    EXPECT_EQ(other.error(), ErrorCode::INVALID_WRITE);
    EXPECT_EQ(MemoryReplicaIds(*service, "partial"),
              (std::vector<ReplicaID>{started[0].id}));
}

// Outcomes that do not name exactly the PROCESSING memory replicas are
// refused, and nothing changes.
TEST_F(CrossHostReplicaTest, PutEndRefusesAMismatchedOutcome) {
    auto service = CreateService();
    const UUID a = Mount(*service, "bad_a", 0x4500000000, "10.3.0.1");
    Mount(*service, "bad_b", 0x4600000000, "10.3.0.2");
    const auto started = StartOnEach(*service, a, "bad", {"bad_a", "bad_b"});
    ASSERT_EQ(started.size(), 2u);
    const ReplicaID r1 = started[0].id;
    const ReplicaID r2 = started[1].id;
    const ReplicaID stale = r1 + r2 + 1000000;

    const std::vector<std::pair<std::vector<uint64_t>, std::vector<uint64_t>>>
        bad_outcomes{
            {{}, {r1, r2}},       // nothing written
            {{r1, r2}, {r2}},     // overlapping sets
            {{r1}, {}},           // a replica missing
            {{r1}, {r2, stale}},  // an extra replica
            {{stale}, {r1, r2}},  // a replica of a preempted put
            {{r1, r1}, {r2}},     // a duplicate
        };
    for (const auto& [succeeded, failed] : bad_outcomes) {
        auto result = EndWith(*service, a, "bad", succeeded, failed);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
    // Still in progress, both replicas there: the valid End goes through.
    ASSERT_TRUE(EndWith(*service, a, "bad", {r1, r2}, {}).has_value());
    auto ids = MemoryReplicaIds(*service, "bad");
    std::sort(ids.begin(), ids.end());
    std::vector<ReplicaID> expected{r1, r2};
    std::sort(expected.begin(), expected.end());
    EXPECT_EQ(ids, expected);
}

// BatchPutEnd checks each key's outcome on its own.
TEST_F(CrossHostReplicaTest, BatchPutEndChecksEachKey) {
    auto service = CreateService();
    const UUID a = Mount(*service, "batch_a", 0x4700000000, "10.4.0.1");
    Mount(*service, "batch_b", 0x4800000000, "10.4.0.2");
    const auto good = StartOnEach(*service, a, "good", {"batch_a", "batch_b"});
    const auto bad = StartOnEach(*service, a, "bad", {"batch_a", "batch_b"});
    ASSERT_EQ(good.size(), 2u);
    ASSERT_EQ(bad.size(), 2u);

    ObjectMeta good_meta{"good", std::nullopt};
    good_meta.replica_outcome = ReplicaWriteOutcome{{good[1].id}, {good[0].id}};
    ObjectMeta bad_meta{"bad", std::nullopt};
    bad_meta.replica_outcome = ReplicaWriteOutcome{{bad[0].id}, {}};
    auto results = service->BatchPutEnd(
        a, {good_meta, bad_meta}, TenantId::Default(), ReplicaType::MEMORY);
    ASSERT_EQ(results.size(), 2u);
    EXPECT_TRUE(results[0].has_value());
    ASSERT_FALSE(results[1].has_value());
    EXPECT_EQ(results[1].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(MemoryReplicaIds(*service, "good"),
              (std::vector<ReplicaID>{good[1].id}));
}

// Only the written replica is offloaded and pinned.
TEST_F(CrossHostReplicaTest, PutEndOffloadsOnlyWrittenReplicas) {
    auto service = CreateService(/*enable_offload=*/true);
    const UUID a = Mount(*service, "off_a", 0x4900000000, "10.5.0.1");
    const UUID b = Mount(*service, "off_b", 0x4a00000000, "10.5.0.2");
    ASSERT_TRUE(service->MountLocalDiskSegment(a, true).has_value());
    ASSERT_TRUE(service->MountLocalDiskSegment(b, true).has_value());
    const auto started =
        StartOnEach(*service, a, "offload", {"off_a", "off_b"});
    ASSERT_EQ(started.size(), 2u);
    // Whichever replica landed on b is reported as failed.
    ReplicaID on_a = 0;
    ReplicaID on_b = 0;
    for (const auto& replica : started) {
        const auto& endpoint = replica.get_memory_descriptor()
                                   .buffer_descriptor.transport_endpoint_;
        (endpoint == "off_a" ? on_a : on_b) = replica.id;
    }
    ASSERT_NE(on_a, 0u);
    ASSERT_NE(on_b, 0u);
    ASSERT_TRUE(EndWith(*service, a, "offload", {on_a}, {on_b}).has_value());

    auto queued_a = service->OffloadObjectHeartbeat(a, true);
    auto queued_b = service->OffloadObjectHeartbeat(b, true);
    ASSERT_TRUE(queued_a.has_value());
    ASSERT_TRUE(queued_b.has_value());
    EXPECT_EQ(queued_a->size(), 1u);
    EXPECT_TRUE(queued_b->empty());
}

// ---------------------------------------------------------------------------
// M3: the cross-host second replica.
// ---------------------------------------------------------------------------

class CrossHostAllocationTest : public CrossHostReplicaTest {
   protected:
    static std::unique_ptr<MasterService> CreateModeService(
        CrossHostReplicaMode mode, AllocationStrategyType strategy) {
        MasterServiceConfig config;
        config.default_kv_lease_ttl = 0;
        config.client_live_ttl_sec = 600;
        config.enable_offload = true;
        config.cross_host_replica_mode = mode;
        config.allocation_strategy_type = strategy;
        return std::make_unique<MasterService>(config);
    }

    // Mounts a memory segment on `host` and, unless `disk` is false, a
    // LOCAL_DISK with offload on. Returns the client.
    static UUID MountClient(MasterService& service, const std::string& name,
                            size_t base, const std::string& host,
                            bool disk = true, size_t size = 16 * 1024 * 1024) {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = name;
        segment.base = base;
        segment.size = size;
        segment.te_endpoint = host + ":" + name;
        segment.host_id = host;
        const UUID client = generate_uuid();
        EXPECT_TRUE(service.MountSegment(segment, client).has_value());
        if (disk) {
            EXPECT_TRUE(
                service.MountLocalDiskSegment(client, true).has_value());
        }
        return client;
    }

    static std::vector<Replica::Descriptor> Put1(MasterService& service,
                                                 const UUID& client,
                                                 const std::string& key,
                                                 uint64_t size = 4096) {
        ReplicateConfig config;
        config.replica_num = 1;
        auto start =
            service.PutStart(client, key, TenantId::Default(), size, config);
        EXPECT_TRUE(start.has_value()) << key;
        return start.value_or(std::vector<Replica::Descriptor>{});
    }

    // Put1 with the first replica in `segment`: under random the strategy
    // would place it anywhere.
    static std::vector<Replica::Descriptor> Put1On(MasterService& service,
                                                   const UUID& client,
                                                   const std::string& key,
                                                   const std::string& segment,
                                                   uint64_t size = 4096) {
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {segment};
        auto start =
            service.PutStart(client, key, TenantId::Default(), size, config);
        EXPECT_TRUE(start.has_value()) << key;
        return start.value_or(std::vector<Replica::Descriptor>{});
    }

    // The host of a memory replica: the endpoint is "<host>:<segment>".
    static std::string HostOf(const Replica::Descriptor& replica) {
        const auto& endpoint = replica.get_memory_descriptor()
                                   .buffer_descriptor.transport_endpoint_;
        return endpoint.substr(0, endpoint.find(':'));
    }

    static bool NeedsEviction(MasterService& service) {
        return EvictionFlag(service).load();
    }

    // Whether an eviction was asked for: the flag is set, or the eviction
    // thread already ran a task for it and cleared it.
    static bool EvictionAskedSince(MasterService& service,
                                   int64_t tasks_before) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (std::chrono::steady_clock::now() < deadline) {
            if (NeedsEviction(service) ||
                MasterMetricManager::instance().get_mem_evict_tasks() >
                    tasks_before) {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        return false;
    }
};

// The second replica is on another host than the first, also when the first
// host runs two clients; with the flag off a put keeps one replica.
TEST_F(CrossHostAllocationTest, SecondReplicaIsOnAnotherHost) {
    for (auto strategy :
         {AllocationStrategyType::RANDOM, AllocationStrategyType::LOCAL_FIRST,
          AllocationStrategyType::FREE_RATIO_FIRST}) {
        auto service =
            CreateModeService(CrossHostReplicaMode::MEM2_SSD2, strategy);
        const UUID a1 = MountClient(*service, "a1", 0x5000000000, "10.6.0.1");
        MountClient(*service, "a2", 0x5100000000, "10.6.0.1");
        MountClient(*service, "b1", 0x5200000000, "10.6.0.2");
        MountClient(*service, "c1", 0x5300000000, "10.6.0.3");
        for (int i = 0; i < 60; ++i) {
            const auto replicas = Put1(*service, a1, "k" + std::to_string(i));
            ASSERT_EQ(replicas.size(), 2u);
            EXPECT_NE(HostOf(replicas[0]), HostOf(replicas[1]));
        }
    }
    auto off = CreateModeService(CrossHostReplicaMode::OFF,
                                 AllocationStrategyType::RANDOM);
    const UUID a = MountClient(*off, "a1", 0x5000000000, "10.6.0.1");
    MountClient(*off, "b1", 0x5200000000, "10.6.0.2");
    EXPECT_EQ(Put1(*off, a, "single").size(), 1u);
}

// Explicit replica_num > 1 keeps its meaning: no extra replica.
TEST_F(CrossHostAllocationTest, ExplicitReplicaNumIsUnchanged) {
    auto service = CreateModeService(CrossHostReplicaMode::MEM2_SSD2,
                                     AllocationStrategyType::RANDOM);
    const UUID a = MountClient(*service, "a1", 0x5000000000, "10.7.0.1");
    MountClient(*service, "b1", 0x5200000000, "10.7.0.2");
    MountClient(*service, "c1", 0x5300000000, "10.7.0.3");
    ReplicateConfig config;
    config.replica_num = 2;
    auto start = service->PutStart(a, "two", TenantId::Default(), 4096, config);
    ASSERT_TRUE(start.has_value());
    EXPECT_EQ(start->size(), 2u);
}

// Hosts whose clients have no disk, or turned offload off, are not
// eligible; with no eligible host the put keeps one replica and no eviction
// is asked for.
TEST_F(CrossHostAllocationTest, OnlyHostsThatOffloadAreEligible) {
    for (auto strategy : {AllocationStrategyType::RANDOM,
                          AllocationStrategyType::LOCAL_FIRST}) {
        auto service =
            CreateModeService(CrossHostReplicaMode::MEM2_SSD2, strategy);
        const UUID a = MountClient(*service, "a1", 0x5000000000, "10.8.0.1");
        MountClient(*service, "b1", 0x5200000000, "10.8.0.2", /*disk=*/false);
        const UUID c = MountClient(*service, "c1", 0x5300000000, "10.8.0.3");
        ASSERT_TRUE(service->OffloadObjectHeartbeat(c, false).has_value());
        const auto before =
            MasterMetricManager::instance().get_second_replica_alloc_fail(
                "no_eligible_host");
        EvictionFlag(*service) = false;
        // Pin the first replica on a's host so that b and c are the only
        // candidates for the second.
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {"a1"};
        auto start =
            service->PutStart(a, "lonely", TenantId::Default(), 4096, config);
        ASSERT_TRUE(start.has_value());
        EXPECT_EQ(start->size(), 1u);
        EXPECT_EQ(MasterMetricManager::instance().get_second_replica_alloc_fail(
                      "no_eligible_host"),
                  before + 1);
        EXPECT_FALSE(NeedsEviction(*service));

        // c turns offload on again: it is a candidate once more.
        ASSERT_TRUE(service->OffloadObjectHeartbeat(c, true).has_value());
        auto again =
            service->PutStart(a, "paired", TenantId::Default(), 4096, config);
        ASSERT_TRUE(again.has_value());
        ASSERT_EQ(again->size(), 2u);
        EXPECT_EQ(HostOf((*again)[1]), "10.8.0.3");
    }
}

// A full host is skipped for another eligible host; when every eligible host
// is full the put keeps one replica and asks for an eviction.
TEST_F(CrossHostAllocationTest, FullHostsFallBackThenAskForEviction) {
    auto service = CreateModeService(CrossHostReplicaMode::MEM2_SSD2,
                                     AllocationStrategyType::RANDOM);
    constexpr size_t kSmall = 16 * 1024 * 1024;
    const UUID a =
        MountClient(*service, "a1", 0x5000000000, "10.9.0.1", true, 4 * kSmall);
    MountClient(*service, "b1", 0x5200000000, "10.9.0.2", true, kSmall);
    MountClient(*service, "c1", 0x5300000000, "10.9.0.3", true, kSmall);
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {"a1"};
    // Each put takes 30% of b or c: three fit on each, a fourth on neither.
    constexpr uint64_t kSlice = kSmall * 3 / 10;
    std::map<std::string, int> seconds;
    for (int i = 0; i < 6; ++i) {
        auto start = service->PutStart(a, "fill" + std::to_string(i),
                                       TenantId::Default(), kSlice, config);
        ASSERT_TRUE(start.has_value());
        ASSERT_EQ(start->size(), 2u) << i;
        ++seconds[HostOf((*start)[1])];
    }
    EXPECT_EQ(seconds["10.9.0.2"], 3);
    EXPECT_EQ(seconds["10.9.0.3"], 3);

    EvictionFlag(*service) = false;
    const auto tasks_before =
        MasterMetricManager::instance().get_mem_evict_tasks();
    const auto before =
        MasterMetricManager::instance().get_second_replica_alloc_fail(
            "no_space");
    auto start =
        service->PutStart(a, "overflow", TenantId::Default(), kSlice, config);
    ASSERT_TRUE(start.has_value());
    EXPECT_EQ(start->size(), 1u);
    EXPECT_EQ(MasterMetricManager::instance().get_second_replica_alloc_fail(
                  "no_space"),
              before + 1);
    EXPECT_TRUE(EvictionAskedSince(*service, tasks_before));
}

// The second replicas are spread evenly over the hosts, not over segments:
// a host with two clients gets no more than a host with one, and no host
// is favored for being next in mount or host_id order.
TEST_F(CrossHostAllocationTest, SecondReplicasAreUniformOverHosts) {
    for (auto strategy : {AllocationStrategyType::RANDOM,
                          AllocationStrategyType::LOCAL_FIRST}) {
        auto service =
            CreateModeService(CrossHostReplicaMode::MEM2_SSD2, strategy);
        constexpr size_t kBig = 256 * 1024 * 1024;
        const UUID writer =
            MountClient(*service, "w", 0x6000000000, "10.10.0.1", true, kBig);
        MountClient(*service, "b1", 0x6100000000, "10.10.0.2", true, kBig);
        MountClient(*service, "b2", 0x6200000000, "10.10.0.2", true, kBig);
        MountClient(*service, "c1", 0x6300000000, "10.10.0.3", true, kBig);
        MountClient(*service, "d1", 0x6400000000, "10.10.0.4", true, kBig);
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {"w"};
        constexpr int kPuts = 3000;
        std::map<std::string, int> seconds;
        for (int i = 0; i < kPuts; ++i) {
            auto start = service->PutStart(writer, "u" + std::to_string(i),
                                           TenantId::Default(), 4096, config);
            ASSERT_TRUE(start.has_value());
            ASSERT_EQ(start->size(), 2u);
            ++seconds[HostOf((*start)[1])];
        }
        ASSERT_EQ(seconds.size(), 3u);
        // 1000 expected per host; 5 sigma is about 130.
        for (const auto& [host, count] : seconds) {
            EXPECT_NEAR(count, kPuts / 3, 150) << host;
        }
    }
}

// With the flag on, the first replica is placed by the strategy as without
// it: local_first spreads a host's keys over its clients by key hash,
// random over every host. The second goes to another host.
TEST_F(CrossHostAllocationTest, FirstReplicaKeepsTheStrategy) {
    auto local_first = CreateModeService(CrossHostReplicaMode::MEM2_SSD2,
                                         AllocationStrategyType::LOCAL_FIRST);
    const UUID w1 = MountClient(*local_first, "w1", 0x7000000000, "10.11.0.1");
    MountClient(*local_first, "w2", 0x7100000000, "10.11.0.1");
    MountClient(*local_first, "x1", 0x7200000000, "10.11.0.2");
    MountClient(*local_first, "y1", 0x7300000000, "10.11.0.3");
    ReplicateConfig config;
    config.replica_num = 1;
    config.host_id = "10.11.0.1";
    std::set<std::string> local_first_segments;
    for (int i = 0; i < 40; ++i) {
        auto start = local_first->PutStart(w1, "lf" + std::to_string(i),
                                           TenantId::Default(), 4096, config);
        ASSERT_TRUE(start.has_value());
        ASSERT_EQ(start->size(), 2u);
        EXPECT_EQ(HostOf((*start)[0]), "10.11.0.1");
        EXPECT_NE(HostOf((*start)[1]), "10.11.0.1");
        local_first_segments.insert((*start)[0]
                                        .get_memory_descriptor()
                                        .buffer_descriptor.transport_endpoint_);
    }
    EXPECT_EQ(local_first_segments.size(), 2u);

    auto random = CreateModeService(CrossHostReplicaMode::MEM2_SSD2,
                                    AllocationStrategyType::RANDOM);
    const UUID r = MountClient(*random, "w1", 0x7000000000, "10.11.0.1");
    MountClient(*random, "x1", 0x7200000000, "10.11.0.2");
    MountClient(*random, "y1", 0x7300000000, "10.11.0.3");
    std::set<std::string> random_hosts;
    for (int i = 0; i < 60; ++i) {
        const auto replicas = Put1(*random, r, "r" + std::to_string(i));
        ASSERT_EQ(replicas.size(), 2u);
        EXPECT_NE(HostOf(replicas[0]), HostOf(replicas[1]));
        random_hosts.insert(HostOf(replicas[0]));
    }
    EXPECT_EQ(random_hosts.size(), 3u);
}

// Without the flag the placement is the old one: local_first spreads a
// host's keys over its clients by key hash, random over every host.
TEST_F(CrossHostAllocationTest, FlagOffKeepsTheOldFirstReplica) {
    auto local_first = CreateModeService(CrossHostReplicaMode::OFF,
                                         AllocationStrategyType::LOCAL_FIRST);
    const UUID w1 = MountClient(*local_first, "w1", 0x7000000000, "10.11.0.1");
    MountClient(*local_first, "w2", 0x7100000000, "10.11.0.1");
    MountClient(*local_first, "x1", 0x7200000000, "10.11.0.2");
    ReplicateConfig config;
    config.replica_num = 1;
    config.host_id = "10.11.0.1";
    std::set<std::string> local_first_segments;
    for (int i = 0; i < 40; ++i) {
        auto start = local_first->PutStart(w1, "lf" + std::to_string(i),
                                           TenantId::Default(), 4096, config);
        ASSERT_TRUE(start.has_value());
        ASSERT_EQ(start->size(), 1u);
        EXPECT_EQ(HostOf((*start)[0]), "10.11.0.1");
        local_first_segments.insert((*start)[0]
                                        .get_memory_descriptor()
                                        .buffer_descriptor.transport_endpoint_);
    }
    EXPECT_EQ(local_first_segments.size(), 2u);

    auto random = CreateModeService(CrossHostReplicaMode::OFF,
                                    AllocationStrategyType::RANDOM);
    const UUID r = MountClient(*random, "w1", 0x7000000000, "10.11.0.1");
    MountClient(*random, "x1", 0x7200000000, "10.11.0.2");
    MountClient(*random, "y1", 0x7300000000, "10.11.0.3");
    std::set<std::string> random_hosts;
    for (int i = 0; i < 60; ++i) {
        const auto replicas = Put1(*random, r, "r" + std::to_string(i));
        ASSERT_EQ(replicas.size(), 1u);
        random_hosts.insert(HostOf(replicas[0]));
    }
    EXPECT_EQ(random_hosts.size(), 3u);
}

// Segments the request names still come first.
TEST_F(CrossHostAllocationTest, ExplicitPreferredSegmentStillWins) {
    auto service = CreateModeService(CrossHostReplicaMode::MEM2_SSD2,
                                     AllocationStrategyType::RANDOM);
    const UUID w = MountClient(*service, "w1", 0x7000000000, "10.15.0.1");
    MountClient(*service, "x1", 0x7200000000, "10.15.0.2");
    MountClient(*service, "y1", 0x7300000000, "10.15.0.3");
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {"x1"};
    auto start =
        service->PutStart(w, "named", TenantId::Default(), 4096, config);
    ASSERT_TRUE(start.has_value());
    ASSERT_EQ(start->size(), 2u);
    EXPECT_EQ((*start)[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "10.15.0.2:x1");
    EXPECT_NE(HostOf((*start)[1]), "10.15.0.2");
}

// The second replica goes to a host at random, weighted by its memory free
// ratio: a half-full host gets half the share of an empty one, not none.
TEST_F(CrossHostAllocationTest, SecondReplicaIsWeightedByFreeRatio) {
    auto service = CreateModeService(CrossHostReplicaMode::MEM2_SSD2,
                                     AllocationStrategyType::RANDOM);
    // 1 GiB segments, so the 4 KiB puts below barely move the ratios.
    constexpr size_t kGiB = 1024 * 1024 * 1024;
    // The writer has no disk: it is not a candidate for second replicas.
    const UUID w = MountClient(*service, "w", 0x7000000000, "10.17.0.1",
                               /*disk=*/false, kGiB);
    const UUID b = MountClient(*service, "b1", 0x7100000000, "10.17.0.2",
                               /*disk=*/false, kGiB);
    const UUID c = MountClient(*service, "c1", 0x7200000000, "10.17.0.3",
                               /*disk=*/false, kGiB);
    const UUID d = MountClient(*service, "d1", 0x7300000000, "10.17.0.4",
                               /*disk=*/false, kGiB);
    // No disks yet: b's own put is a single replica, leaving b half full.
    ASSERT_EQ(Put1On(*service, b, "b_fill", "b1", kGiB / 2).size(), 1u);
    for (const auto& owner : {b, c, d}) {
        ASSERT_TRUE(service->MountLocalDiskSegment(owner, true).has_value());
    }
    // Weights 0.5 : 1 : 1, so b expects 20% and c, d 40% each.
    constexpr int kPuts = 1000;
    std::map<std::string, int> seconds;
    for (int i = 0; i < kPuts; ++i) {
        const auto replicas =
            Put1On(*service, w, "free" + std::to_string(i), "w");
        ASSERT_EQ(replicas.size(), 2u);
        EXPECT_EQ(HostOf(replicas[0]), "10.17.0.1");
        ++seconds[HostOf(replicas[1])];
    }
    // About 6 sigma.
    EXPECT_NEAR(seconds["10.17.0.2"], 200, 80);
    EXPECT_NEAR(seconds["10.17.0.3"], 400, 95);
    EXPECT_NEAR(seconds["10.17.0.4"], 400, 95);
}

// local_first: the writer's host fills up, the first replica goes to
// another host, and the second avoids that host, not the writer's.
TEST_F(CrossHostAllocationTest, SpilledFirstReplicaExcludesItsOwnHost) {
    auto service = CreateModeService(CrossHostReplicaMode::MEM2_SSD2,
                                     AllocationStrategyType::LOCAL_FIRST);
    constexpr size_t kSegment = 16 * 1024 * 1024;
    const UUID w =
        MountClient(*service, "w", 0x7400000000, "10.12.0.1", true, kSegment);
    MountClient(*service, "x", 0x7500000000, "10.12.0.2", true, 8 * kSegment);
    MountClient(*service, "y", 0x7600000000, "10.12.0.3", true, 8 * kSegment);
    ReplicateConfig config;
    config.replica_num = 1;
    config.host_id = "10.12.0.1";
    int spilled = 0;
    for (int i = 0; i < 8; ++i) {
        auto start =
            service->PutStart(w, "spill" + std::to_string(i),
                              TenantId::Default(), kSegment * 3 / 10, config);
        ASSERT_TRUE(start.has_value());
        ASSERT_EQ(start->size(), 2u);
        EXPECT_NE(HostOf((*start)[1]), HostOf((*start)[0]));
        if (HostOf((*start)[0]) != "10.12.0.1") {
            ++spilled;
            // The writer's host is a valid place for the second replica.
        }
    }
    EXPECT_GE(spilled, 5);
}

// The mode is off without offload.
TEST_F(CrossHostAllocationTest, ModeNeedsOffload) {
    MasterServiceConfig config;
    config.default_kv_lease_ttl = 0;
    config.enable_offload = false;
    config.cross_host_replica_mode = CrossHostReplicaMode::MEM2_SSD2;
    MasterService service(config);
    const UUID a = Mount(service, "a1", 0x5000000000, "10.13.0.1");
    Mount(service, "b1", 0x5200000000, "10.13.0.2");
    EXPECT_EQ(Put1(service, a, "k").size(), 1u);
}

// PutEnd of a put that got a second replica: written as one, the other
// reported failed; both written, both offloaded.
TEST_F(CrossHostAllocationTest, PutEndCommitsTheSecondReplica) {
    auto service = CreateModeService(CrossHostReplicaMode::MEM2_SSD2,
                                     AllocationStrategyType::RANDOM);
    const UUID a = MountClient(*service, "a1", 0x5000000000, "10.14.0.1");
    const UUID b = MountClient(*service, "b1", 0x5200000000, "10.14.0.2");
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {"a1"};
    auto start =
        service->PutStart(a, "both", TenantId::Default(), 4096, config);
    ASSERT_TRUE(start.has_value());
    ASSERT_EQ(start->size(), 2u);
    ASSERT_TRUE(
        EndWith(*service, a, "both", {(*start)[0].id, (*start)[1].id}, {})
            .has_value());
    auto queued_a = service->OffloadObjectHeartbeat(a, true);
    auto queued_b = service->OffloadObjectHeartbeat(b, true);
    ASSERT_TRUE(queued_a.has_value() && queued_b.has_value());
    EXPECT_EQ(queued_a->size(), 1u);
    EXPECT_EQ(queued_b->size(), 1u);
}

TEST_F(CrossHostAllocationTest, HostFreeRatioIsCapacityWeighted) {
    for (auto strategy : {AllocationStrategyType::RANDOM,
                          AllocationStrategyType::LOCAL_FIRST}) {
        auto service =
            CreateModeService(CrossHostReplicaMode::MEM2_SSD2, strategy);
        // GiB segments, so the 4 KiB puts below barely move the ratios.
        constexpr size_t kMiB = 1024 * 1024;
        constexpr size_t kGiB = 1024 * kMiB;
        const UUID writer =
            MountClient(*service, "w", 0x8000000000, "10.22.0.1", false, kGiB);
        const UUID small = MountClient(*service, "small", 0x9000000000,
                                       "10.22.0.2", false, kGiB);
        const UUID large = MountClient(*service, "large", 0xa000000000,
                                       "10.22.0.2", false, 9 * kGiB);
        const UUID other = MountClient(*service, "other", 0xb000000000,
                                       "10.22.0.3", false, 10 * kGiB);
        // No disks yet: prefill exactly one replica on each.
        ASSERT_EQ(
            Put1On(*service, small, "fill_small", "small", 900 * kMiB).size(),
            1u);
        ASSERT_EQ(
            Put1On(*service, other, "fill_other", "other", 3 * kGiB).size(),
            1u);
        for (const auto& owner : {small, large, other}) {
            ASSERT_TRUE(
                service->MountLocalDiskSegment(owner, true).has_value());
        }
        // Host .2 is 91% free by bytes, versus .3 at 70%: .2 expects 57% of
        // the second replicas. Averaging its two segment ratios would rank
        // .2 at 56% and give it 44%. Within .2, the empty large segment
        // outweighs the 12%-free small one about eight to one.
        constexpr int kPuts = 2000;
        int on_small = 0;
        int on_large = 0;
        for (int i = 0; i < kPuts; ++i) {
            const auto replicas =
                Put1On(*service, writer, "weighted" + std::to_string(i), "w");
            ASSERT_EQ(replicas.size(), 2u);
            const auto& endpoint = replicas[1]
                                       .get_memory_descriptor()
                                       .buffer_descriptor.transport_endpoint_;
            on_small += endpoint == "10.22.0.2:small";
            on_large += endpoint == "10.22.0.2:large";
        }
        // About 5 sigma either way.
        EXPECT_NEAR(on_small + on_large, 1131, 110);
        EXPECT_LT(on_small, (on_small + on_large) / 4);
    }
}

TEST_F(CrossHostAllocationTest, FailedSegmentTriesItsHostBeforeAnotherHost) {
    for (auto strategy : {AllocationStrategyType::RANDOM,
                          AllocationStrategyType::LOCAL_FIRST}) {
        auto service =
            CreateModeService(CrossHostReplicaMode::MEM2_SSD2, strategy);
        constexpr size_t kMiB = 1024 * 1024;
        const UUID writer = MountClient(*service, "w", 0x8600000000,
                                        "10.23.0.1", false, 16 * kMiB);
        const UUID tiny = MountClient(*service, "tiny", 0x8700000000,
                                      "10.23.0.2", false, kMiB);
        const UUID large = MountClient(*service, "large", 0x8800000000,
                                       "10.23.0.2", false, 16 * kMiB);
        const UUID other = MountClient(*service, "other", 0x8900000000,
                                       "10.23.0.3", false, 16 * kMiB);
        ASSERT_EQ(
            Put1On(*service, large, "fill_large", "large", 4 * kMiB).size(),
            1u);
        ASSERT_EQ(
            Put1On(*service, other, "fill_other", "other", 15 * kMiB).size(),
            1u);
        for (const auto& owner : {tiny, large, other}) {
            ASSERT_TRUE(
                service->MountLocalDiskSegment(owner, true).has_value());
        }
        // Only large can hold a 2 MiB object. The empty 1 MiB segment
        // outweighs it within its host but cannot hold one; large must be
        // tried next rather than the host dropped.
        for (int i = 0; i < 5; ++i) {
            const auto replicas = Put1On(
                *service, writer, "retry" + std::to_string(i), "w", 2 * kMiB);
            ASSERT_EQ(replicas.size(), 2u);
            EXPECT_EQ(replicas[1]
                          .get_memory_descriptor()
                          .buffer_descriptor.transport_endpoint_,
                      "10.23.0.2:large")
                << i;
        }
    }
}

TEST_F(CrossHostAllocationTest, OffloadOnEvictDisablesTheMode) {
    MasterServiceConfig config;
    config.enable_offload = true;
    config.offload_on_evict = true;
    config.cross_host_replica_mode = CrossHostReplicaMode::MEM2_SSD2;
    MasterService service(config);
    const UUID a = MountClient(service, "a", 0x8a00000000, "10.24.0.1");
    MountClient(service, "b", 0x8b00000000, "10.24.0.2");
    EXPECT_EQ(Put1(service, a, "offload_on_evict").size(), 1u);
}

// Two disk-only replicas on two hosts, owners without a memory segment: the
// object is established, its hosts taken from the endpoints. In ca3d4f40
// RunProtectionStatsStep read the endpoint through a reference into a
// destroyed temporary Descriptor (heap-use-after-free under ASan) and counted
// the object as degraded.
TEST_F(CrossHostAllocationTest, DiskOnlyProtectionUsesEndpointHosts) {
    auto service = CreateModeService(CrossHostReplicaMode::MEM2_SSD2,
                                     AllocationStrategyType::RANDOM);
    const UUID a = generate_uuid();
    const UUID b = generate_uuid();
    for (const auto& owner : {a, b}) {
        ASSERT_TRUE(service->MountLocalDiskSegment(owner, true).has_value());
    }
    const OffloadTaskItem task{.tenant_id = TenantId::Default().value(),
                               .key = "disk_only",
                               .size = 1024};
    for (const auto& [owner, endpoint] :
         {std::pair{a, std::string("10.125.0.1:17813")},
          std::pair{b, std::string("10.125.0.2:17813")}}) {
        StorageObjectMetadata metadata;
        metadata.data_size = 1024;
        metadata.transport_endpoint = endpoint;
        ASSERT_TRUE(service->NotifyOffloadSuccess(owner, {task}, {metadata})
                        .has_value());
    }
    auto replicas = service->GetReplicaList("disk_only", TenantId::Default());
    ASSERT_TRUE(replicas.has_value());
    ASSERT_EQ(replicas->replicas.size(), 2u);
    RefreshProtectionStats(*service);
    EXPECT_EQ(MasterMetricManager::instance().get_object_protection_objects(
                  "established", "lt_1m"),
              1);
    EXPECT_EQ(MasterMetricManager::instance().get_object_protection_objects(
                  "degraded", "lt_1m"),
              0);
}

// ---------------------------------------------------------------------------
// Memory eviction under mem2_ssd2: an object on disk on two hosts drops one
// memory replica, keeping the one in the writer's process.
// ---------------------------------------------------------------------------

class CrossHostEvictionTest : public CrossHostAllocationTest {
   protected:
    static std::unique_ptr<MasterService> CreateEvictionService() {
        return CreateModeService(CrossHostReplicaMode::MEM2_SSD2,
                                 AllocationStrategyType::RANDOM);
    }

    struct Placed {
        UUID writer;
        std::vector<UUID> owners;  // owner of each started replica
        std::vector<ReplicaID> ids;
    };

    // `owner` reports the offload of `key` done; its file is on `host`.
    static void Offloaded(MasterService& service, const UUID& owner,
                          const std::string& key, const std::string& host) {
        StorageObjectMetadata metadata;
        metadata.data_size = 4096;
        metadata.transport_endpoint = host + ":17813";
        OffloadTaskItem task{
            .tenant_id = TenantId::Default().value(), .key = key, .size = 4096};
        ASSERT_TRUE(service.NotifyOffloadSuccess(owner, {task}, {metadata})
                        .has_value());
    }

    static size_t DiskReplicas(MasterService& service, const std::string& key) {
        auto list = service.GetReplicaList(key, TenantId::Default());
        if (!list.has_value()) return 0;
        size_t disks = 0;
        for (const auto& replica : list->replicas) {
            disks += replica.is_local_disk_replica() ? 1 : 0;
        }
        return disks;
    }

    // `ratio` of the used memory is to be freed; 1.0 frees everything, taking
    // a kept copy in a later pass once nothing else is left.
    static void Evict(MasterService& service, double ratio = 1.0) {
        service.RunBatchEvictForTesting(ratio, ratio);
    }
};

// The eviction metrics count a key trimmed to one memory replica (its other
// copy still pinned by an offload) apart from a key taken out of memory, so
// that the key is not counted as evicted twice, once per memory replica.
TEST_F(CrossHostEvictionTest, TrimmedAndEvictedKeysAreCountedApart) {
    auto service = CreateEvictionService();
    const UUID a = MountClient(*service, "a1", 0x9b00000000, "10.35.0.1");
    const UUID b = MountClient(*service, "b1", 0x9c00000000, "10.35.0.2");
    auto start = Put1On(*service, a, "counted", "a1");
    ASSERT_EQ(start.size(), 2u);
    ASSERT_TRUE(EndWith(*service, a, "counted", {start[0].id, start[1].id}, {})
                    .has_value());
    Offloaded(*service, a, "counted", "10.35.0.1");

    auto& metrics = MasterMetricManager::instance();
    const auto evicted_before = metrics.get_mem_evicted_key_idle_count() +
                                metrics.get_mem_evicted_keys_no_access_record();
    const auto trimmed_before = metrics.get_mem_trimmed_keys();

    // b's copy is pinned by its offload: only a's goes.
    Evict(*service);
    ASSERT_EQ(MemoryReplicaIds(*service, "counted"),
              (std::vector<ReplicaID>{start[1].id}));
    EXPECT_EQ(metrics.get_mem_trimmed_keys(), trimmed_before + 1);
    EXPECT_EQ(metrics.get_mem_evicted_key_idle_count() +
                  metrics.get_mem_evicted_keys_no_access_record(),
              evicted_before);

    Offloaded(*service, b, "counted", "10.35.0.2");
    Evict(*service);
    ASSERT_TRUE(MemoryReplicaIds(*service, "counted").empty());
    EXPECT_EQ(metrics.get_mem_trimmed_keys(), trimmed_before + 1);
    EXPECT_EQ(metrics.get_mem_evicted_key_idle_count() +
                  metrics.get_mem_evicted_keys_no_access_record(),
              evicted_before + 1);
}

// On disk on one host only: both memory replicas go together, as before.
TEST_F(CrossHostEvictionTest, OneDiskHostDropsBothCopies) {
    auto service = CreateEvictionService();
    const UUID a = MountClient(*service, "a1", 0x9500000000, "10.32.0.1");
    const UUID b = MountClient(*service, "b1", 0x9600000000, "10.32.0.2");
    auto start = Put1On(*service, a, "half", "a1");
    ASSERT_EQ(start.size(), 2u);
    ASSERT_TRUE(EndWith(*service, a, "half", {start[0].id, start[1].id}, {})
                    .has_value());
    Offloaded(*service, a, "half", "10.32.0.1");
    // b's offload fails: its pin goes, its copy never reaches disk.
    StorageObjectMetadata nack;
    nack.data_size = -1;
    OffloadTaskItem task{
        .tenant_id = TenantId::Default().value(), .key = "half", .size = 4096};
    ASSERT_TRUE(service->NotifyOffloadSuccess(b, {task}, {nack}).has_value());

    Evict(*service);
    EXPECT_TRUE(MemoryReplicaIds(*service, "half").empty());
    EXPECT_EQ(DiskReplicas(*service, "half"), 1u);
}

// The other copy still pinned by its offload: only the unpinned one goes.
TEST_F(CrossHostEvictionTest, PinnedCopyIsLeftAsBefore) {
    auto service = CreateEvictionService();
    const UUID a = MountClient(*service, "a1", 0x9700000000, "10.33.0.1");
    MountClient(*service, "b1", 0x9800000000, "10.33.0.2");
    auto start = Put1On(*service, a, "pinned", "a1");
    ASSERT_EQ(start.size(), 2u);
    ASSERT_TRUE(EndWith(*service, a, "pinned", {start[0].id, start[1].id}, {})
                    .has_value());
    Offloaded(*service, a, "pinned", "10.33.0.1");

    Evict(*service);
    EXPECT_EQ(MemoryReplicaIds(*service, "pinned"),
              (std::vector<ReplicaID>{start[1].id}));
}

// An established object (on disk on two hosts) loses both memory copies, as
// any other object.
TEST_F(CrossHostEvictionTest, EstablishedObjectDropsBothCopies) {
    auto service = CreateEvictionService();
    const UUID a = MountClient(*service, "a1", 0x9d00000000, "10.36.0.1");
    const UUID b = MountClient(*service, "b1", 0x9e00000000, "10.36.0.2");
    auto start = Put1On(*service, a, "both", "a1");
    ASSERT_EQ(start.size(), 2u);
    ASSERT_TRUE(EndWith(*service, a, "both", {start[0].id, start[1].id}, {})
                    .has_value());
    Offloaded(*service, a, "both", "10.36.0.1");
    Offloaded(*service, b, "both", "10.36.0.2");

    auto& metrics = MasterMetricManager::instance();
    const auto trimmed_before = metrics.get_mem_trimmed_keys();
    Evict(*service);
    EXPECT_TRUE(MemoryReplicaIds(*service, "both").empty());
    EXPECT_EQ(DiskReplicas(*service, "both"), 2u);
    EXPECT_EQ(metrics.get_mem_trimmed_keys(), trimmed_before);
}

// Without the mode, an object with memory replicas on two hosts and disk
// replicas on both (an explicit replica_num=2) loses both memory copies.
TEST_F(CrossHostEvictionTest, FlagOffDropsBothCopies) {
    auto service = CreateModeService(CrossHostReplicaMode::OFF,
                                     AllocationStrategyType::RANDOM);
    const UUID a = MountClient(*service, "a1", 0x9900000000, "10.34.0.1");
    const UUID b = MountClient(*service, "b1", 0x9a00000000, "10.34.0.2");
    ReplicateConfig config;
    config.replica_num = 2;
    config.preferred_segments = {"a1", "b1"};
    auto start = service->PutStart(a, "two", TenantId::Default(), 4096, config);
    ASSERT_TRUE(start.has_value());
    ASSERT_EQ(start->size(), 2u);
    ASSERT_TRUE(
        service->PutEnd(a, "two", TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    Offloaded(*service, a, "two", "10.34.0.1");
    Offloaded(*service, b, "two", "10.34.0.2");

    Evict(*service);
    EXPECT_TRUE(MemoryReplicaIds(*service, "two").empty());
    EXPECT_EQ(DiskReplicas(*service, "two"), 2u);
}

// ---------------------------------------------------------------------------
// mem1_ssd2: the second memory replica goes once its owner has offloaded it;
// memory keeps the first one (cross-host-replica.md 11).
// ---------------------------------------------------------------------------

class Mem1Ssd2Test : public CrossHostEvictionTest {
   protected:
    static std::unique_ptr<MasterService> CreateMem1Service(
        uint64_t lease_ttl_ms = 0,
        CrossHostReplicaMode mode = CrossHostReplicaMode::MEM1_SSD2,
        size_t drop_queue_limit = 1000000) {
        MasterServiceConfig config;
        config.default_kv_lease_ttl = lease_ttl_ms;
        config.mem1_ssd2_drop_queue_limit = drop_queue_limit;
        config.client_live_ttl_sec = 600;
        config.enable_offload = true;
        config.cross_host_replica_mode = mode;
        config.allocation_strategy_type = AllocationStrategyType::RANDOM;
        return std::make_unique<MasterService>(config);
    }

    // The memory replicas of `key`, read without renewing its lease.
    static std::vector<ReplicaID> MemoryIds(MasterService& service,
                                            const std::string& key) {
        std::vector<ReplicaID> ids;
        auto list = service.GetReplicaListForAdmin(key, TenantId::Default());
        if (list.has_value()) {
            for (const auto& replica : list->replicas) {
                if (replica.is_memory_replica()) ids.push_back(replica.id);
            }
        }
        std::sort(ids.begin(), ids.end());
        return ids;
    }

    static size_t DiskCount(MasterService& service, const std::string& key) {
        auto list = service.GetReplicaListForAdmin(key, TenantId::Default());
        if (!list.has_value()) return 0;
        size_t disks = 0;
        for (const auto& replica : list->replicas) {
            disks += replica.is_local_disk_replica() ? 1 : 0;
        }
        return disks;
    }

    // `owner` reports that its offload of `key` failed.
    static void Nacked(MasterService& service, const UUID& owner,
                       const std::string& key) {
        StorageObjectMetadata nack;
        nack.data_size = -1;
        OffloadTaskItem task{
            .tenant_id = TenantId::Default().value(), .key = key, .size = 4096};
        ASSERT_TRUE(
            service.NotifyOffloadSuccess(owner, {task}, {nack}).has_value());
    }

    // The eviction thread drops those due every 10 ms; a test does not wait
    // for its next round, but one may be in flight.
    template <typename Condition>
    static bool Eventually(MasterService& service, Condition&& condition) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(3);
        while (std::chrono::steady_clock::now() < deadline) {
            service.RunSecondMemoryDropsForTesting();
            if (condition()) return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        return false;
    }

    // Lets a drop that is queued, or in flight, happen.
    static void Settle(MasterService& service) {
        for (int i = 0; i < 10; ++i) {
            service.RunSecondMemoryDropsForTesting();
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    }

    // A put of one replica by `a`, first replica on a1, both written.
    static std::vector<Replica::Descriptor> PutBoth(MasterService& service,
                                                    const UUID& a,
                                                    const std::string& key) {
        auto start = Put1On(service, a, key, "a1");
        EXPECT_EQ(start.size(), 2u);
        if (start.size() != 2) return {};
        // The second replica is allocated after the first.
        EXPECT_GT(start[1].id, start[0].id);
        EXPECT_NE(HostOf(start[0]), HostOf(start[1]));
        EXPECT_TRUE(EndWith(service, a, key, {start[0].id, start[1].id}, {})
                        .has_value());
        return start;
    }
};

TEST_F(Mem1Ssd2Test, ModeNameIsParsed) {
    ASSERT_TRUE(ParseCrossHostReplicaMode("mem1_ssd2").has_value());
    EXPECT_EQ(*ParseCrossHostReplicaMode("mem1_ssd2"),
              CrossHostReplicaMode::MEM1_SSD2);
    EXPECT_STREQ(ToString(CrossHostReplicaMode::MEM1_SSD2), "mem1_ssd2");
    EXPECT_FALSE(ParseCrossHostReplicaMode("mem1_ssd1").has_value());
}

// The second replica's memory goes when its owner reports the offload; the
// first stays, before and after its own offload, and both disks are kept.
TEST_F(Mem1Ssd2Test, SecondMemoryReplicaGoesOnceOffloaded) {
    auto service = CreateMem1Service();
    const UUID a = MountClient(*service, "a1", 0xa100000000, "10.40.0.1");
    const UUID b = MountClient(*service, "b1", 0xa200000000, "10.40.0.2");
    auto& metrics = MasterMetricManager::instance();
    const auto dropped_before = metrics.get_mem1_ssd2_dropped_replicas();
    const auto start = PutBoth(*service, a, "k");
    ASSERT_EQ(start.size(), 2u);
    // Both in memory until an owner reports.
    Settle(*service);
    EXPECT_EQ(MemoryIds(*service, "k").size(), 2u);

    Offloaded(*service, b, "k", "10.40.0.2");
    ASSERT_TRUE(Eventually(*service, [&] {
        return MemoryIds(*service, "k") == std::vector<ReplicaID>{start[0].id};
    }));
    EXPECT_EQ(DiskCount(*service, "k"), 1u);
    EXPECT_EQ(metrics.get_mem1_ssd2_dropped_replicas(), dropped_before + 1);
    EXPECT_EQ(metrics.get_mem1_ssd2_drop_pending_bytes(), 0);

    Offloaded(*service, a, "k", "10.40.0.1");
    Settle(*service);
    EXPECT_EQ(MemoryIds(*service, "k"), (std::vector<ReplicaID>{start[0].id}));
    EXPECT_EQ(DiskCount(*service, "k"), 2u);
    EXPECT_EQ(metrics.get_mem1_ssd2_dropped_replicas(), dropped_before + 1);
    EXPECT_EQ(service->SecondMemoryDropsQueuedForTesting(), 0u);
}

// The first owner reporting first changes nothing: its replica is not the
// one that goes.
TEST_F(Mem1Ssd2Test, FirstOwnerReportingFirstKeepsBoth) {
    auto service = CreateMem1Service();
    const UUID a = MountClient(*service, "a1", 0xa300000000, "10.41.0.1");
    const UUID b = MountClient(*service, "b1", 0xa400000000, "10.41.0.2");
    const auto start = PutBoth(*service, a, "k");
    ASSERT_EQ(start.size(), 2u);

    Offloaded(*service, a, "k", "10.41.0.1");
    Settle(*service);
    EXPECT_EQ(MemoryIds(*service, "k").size(), 2u);
    EXPECT_EQ(service->SecondMemoryDropsQueuedForTesting(), 0u);

    Offloaded(*service, b, "k", "10.41.0.2");
    ASSERT_TRUE(Eventually(*service, [&] {
        return MemoryIds(*service, "k") == std::vector<ReplicaID>{start[0].id};
    }));
    EXPECT_EQ(DiskCount(*service, "k"), 2u);
}

// The replica waits one read lease after its owner's report, by when the
// lease its owner's lookup took has ended; read meanwhile, it waits another.
TEST_F(Mem1Ssd2Test, WaitsOneLeaseAndAnotherWhenReadMeanwhile) {
    auto service = CreateMem1Service(/*lease_ttl_ms=*/1000);
    const UUID a = MountClient(*service, "a1", 0xa500000000, "10.42.0.1");
    const UUID b = MountClient(*service, "b1", 0xa600000000, "10.42.0.2");
    auto& metrics = MasterMetricManager::instance();
    const auto requeued_before = metrics.get_mem1_ssd2_requeued();
    const auto start = PutBoth(*service, a, "k");
    ASSERT_EQ(start.size(), 2u);

    // As the owner's lookup before its offload: a lease of 1 s.
    const auto first_lookup = std::chrono::steady_clock::now();
    ASSERT_TRUE(service->GetReplicaList("k", TenantId::Default()).has_value());
    Offloaded(*service, b, "k", "10.42.0.2");
    Settle(*service);
    EXPECT_EQ(MemoryIds(*service, "k").size(), 2u);
    EXPECT_EQ(service->SecondMemoryDropsQueuedForTesting(), 1u);
    EXPECT_EQ(metrics.get_mem1_ssd2_drop_pending_bytes(), 4096);
    EXPECT_EQ(metrics.get_mem1_ssd2_drop_pending_replicas(), 1);

    // Read again at 0.5 s: the lease now ends at 1.5 s, after the replica
    // is due (1 s after the report).
    std::this_thread::sleep_until(first_lookup +
                                  std::chrono::milliseconds(500));
    ASSERT_TRUE(service->GetReplicaList("k", TenantId::Default()).has_value());
    std::this_thread::sleep_until(first_lookup +
                                  std::chrono::milliseconds(1200));
    service->RunSecondMemoryDropsForTesting();
    EXPECT_EQ(MemoryIds(*service, "k").size(), 2u);
    EXPECT_EQ(metrics.get_mem1_ssd2_requeued(), requeued_before + 1);
    EXPECT_EQ(metrics.get_mem1_ssd2_drop_pending_bytes(), 4096);

    // Another lease later, not read since: dropped.
    ASSERT_TRUE(Eventually(*service, [&] {
        return MemoryIds(*service, "k") == std::vector<ReplicaID>{start[0].id};
    }));
    EXPECT_GE(std::chrono::steady_clock::now() - first_lookup,
              std::chrono::milliseconds(1900));
    EXPECT_EQ(metrics.get_mem1_ssd2_requeued(), requeued_before + 1);
    EXPECT_EQ(metrics.get_mem1_ssd2_drop_pending_bytes(), 0);
    EXPECT_EQ(metrics.get_mem1_ssd2_drop_pending_replicas(), 0);
}

// Not read at all, the replica still waits the lease out after the report.
TEST_F(Mem1Ssd2Test, WaitsOneLeaseWithoutAnyLookup) {
    auto service = CreateMem1Service(/*lease_ttl_ms=*/600);
    const UUID a = MountClient(*service, "a1", 0xb900000000, "10.52.0.1");
    const UUID b = MountClient(*service, "b1", 0xba00000000, "10.52.0.2");
    const auto start = PutBoth(*service, a, "k");
    ASSERT_EQ(start.size(), 2u);
    const auto reported = std::chrono::steady_clock::now();
    Offloaded(*service, b, "k", "10.52.0.2");
    std::this_thread::sleep_until(reported + std::chrono::milliseconds(400));
    service->RunSecondMemoryDropsForTesting();
    EXPECT_EQ(MemoryIds(*service, "k").size(), 2u);
    ASSERT_TRUE(Eventually(*service, [&] {
        return MemoryIds(*service, "k") == std::vector<ReplicaID>{start[0].id};
    }));
    EXPECT_GE(std::chrono::steady_clock::now() - reported,
              std::chrono::milliseconds(600));
}

// A key read again and again is put back each time it is due: those queued
// behind it are dropped on time.
TEST_F(Mem1Ssd2Test, KeyReadAllTheTimeDoesNotHoldUpThoseBehind) {
    auto service = CreateMem1Service(/*lease_ttl_ms=*/1000);
    const UUID a = MountClient(*service, "a1", 0xbb00000000, "10.53.0.1");
    const UUID b = MountClient(*service, "b1", 0xbc00000000, "10.53.0.2");
    auto& metrics = MasterMetricManager::instance();
    const auto requeued_before = metrics.get_mem1_ssd2_requeued();
    const auto hot = PutBoth(*service, a, "hot");
    const auto cold = PutBoth(*service, a, "cold");
    ASSERT_EQ(hot.size(), 2u);
    ASSERT_EQ(cold.size(), 2u);
    const auto begin = std::chrono::steady_clock::now();
    Offloaded(*service, b, "hot", "10.53.0.2");  // the front of the queue
    Offloaded(*service, b, "cold", "10.53.0.2");

    // "hot" is read every 200 ms for 1.6 s.
    for (int i = 1; i <= 8; ++i) {
        ASSERT_TRUE(
            service->GetReplicaList("hot", TenantId::Default()).has_value());
        std::this_thread::sleep_until(begin +
                                      std::chrono::milliseconds(200 * i));
        service->RunSecondMemoryDropsForTesting();
    }
    // "cold" went when due (1 s); "hot" was due before it and put back.
    EXPECT_EQ(MemoryIds(*service, "cold"),
              (std::vector<ReplicaID>{cold[0].id}));
    EXPECT_EQ(MemoryIds(*service, "hot").size(), 2u);
    EXPECT_GE(metrics.get_mem1_ssd2_requeued(), requeued_before + 1);
    EXPECT_EQ(service->SecondMemoryDropsQueuedForTesting(), 1u);

    // Left alone, "hot" goes too.
    const auto deadline = begin + std::chrono::seconds(6);
    while (std::chrono::steady_clock::now() < deadline &&
           MemoryIds(*service, "hot").size() != 1) {
        service->RunSecondMemoryDropsForTesting();
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    EXPECT_EQ(MemoryIds(*service, "hot"), (std::vector<ReplicaID>{hot[0].id}));
    EXPECT_EQ(service->SecondMemoryDropsQueuedForTesting(), 0u);
}

// What a drop costs the eviction thread: 50000 replicas queued, all due at
// once, dropped in rounds of kSecondMemoryDropBatch. Logged, not asserted
// (a Debug build is several times slower).
TEST_F(Mem1Ssd2Test, CostOfADrop) {
    constexpr int kKeys = 50000;
    constexpr size_t kSegment = size_t{1} << 30;
    // A lease so long that none is due while they are queued.
    auto service = CreateMem1Service(/*lease_ttl_ms=*/600000);
    const UUID a =
        MountClient(*service, "a1", 0xc000000000, "10.54.0.1", true, kSegment);
    const UUID b =
        MountClient(*service, "b1", 0xc100000000, "10.54.0.2", true, kSegment);
    auto& metrics = MasterMetricManager::instance();
    const auto dropped_before = metrics.get_mem1_ssd2_dropped_replicas();
    for (int i = 0; i < kKeys; ++i) {
        ASSERT_EQ(PutBoth(*service, a, "k" + std::to_string(i)).size(), 2u);
    }
    for (const auto& [owner, host] :
         {std::pair{a, "10.54.0.1"}, std::pair{b, "10.54.0.2"}}) {
        for (int at = 0; at < kKeys; at += 1000) {
            std::vector<OffloadTaskItem> tasks;
            std::vector<StorageObjectMetadata> metadatas;
            for (int i = at; i < at + 1000; ++i) {
                tasks.push_back({.tenant_id = TenantId::Default().value(),
                                 .key = "k" + std::to_string(i),
                                 .size = 4096});
                StorageObjectMetadata metadata;
                metadata.data_size = 4096;
                metadata.transport_endpoint = std::string(host) + ":17813";
                metadatas.push_back(std::move(metadata));
            }
            ASSERT_TRUE(service->NotifyOffloadSuccess(owner, tasks, metadatas)
                            .has_value());
        }
    }
    ASSERT_EQ(service->SecondMemoryDropsQueuedForTesting(),
              static_cast<size_t>(kKeys));

    // As if the lease had passed.
    const auto ahead = std::chrono::seconds(601);
    const auto begin = std::chrono::steady_clock::now();
    size_t rounds = 0;
    while (service->RunSecondMemoryDropsForTesting(ahead) > 0) {
        ++rounds;
    }
    const auto took = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - begin);
    EXPECT_EQ(metrics.get_mem1_ssd2_dropped_replicas(), dropped_before + kKeys);
    EXPECT_EQ(service->SecondMemoryDropsQueuedForTesting(), 0u);
    EXPECT_EQ(MemoryIds(*service, "k0").size(), 1u);
    LOG(INFO) << "mem1_ssd2: " << kKeys << " drops in " << rounds << " rounds, "
              << took.count() / 1000 << " ms, "
              << static_cast<double>(took.count()) / kKeys << " us per drop";
}

// With one replica written it is kept, whichever it is.
TEST_F(Mem1Ssd2Test, OneWrittenReplicaIsKept) {
    auto service = CreateMem1Service();
    const UUID a = MountClient(*service, "a1", 0xa700000000, "10.43.0.1");
    const UUID b = MountClient(*service, "b1", 0xa800000000, "10.43.0.2");

    // The first failed: the second is the object's memory replica.
    auto second_only = Put1On(*service, a, "second_only", "a1");
    ASSERT_EQ(second_only.size(), 2u);
    ASSERT_TRUE(EndWith(*service, a, "second_only", {second_only[1].id},
                        {second_only[0].id})
                    .has_value());
    Offloaded(*service, b, "second_only", "10.43.0.2");
    Settle(*service);
    EXPECT_EQ(MemoryIds(*service, "second_only"),
              (std::vector<ReplicaID>{second_only[1].id}));
    EXPECT_EQ(service->SecondMemoryDropsQueuedForTesting(), 0u);

    // The second failed: as a put of one replica.
    auto first_only = Put1On(*service, a, "first_only", "a1");
    ASSERT_EQ(first_only.size(), 2u);
    ASSERT_TRUE(EndWith(*service, a, "first_only", {first_only[0].id},
                        {first_only[1].id})
                    .has_value());
    Offloaded(*service, a, "first_only", "10.43.0.1");
    Settle(*service);
    EXPECT_EQ(MemoryIds(*service, "first_only"),
              (std::vector<ReplicaID>{first_only[0].id}));
}

// The second owner's offload failing, or its offloading turned off, still
// frees its memory: the first replica is there.
TEST_F(Mem1Ssd2Test, SecondOwnerNotOffloadingStillFreesItsMemory) {
    auto service = CreateMem1Service();
    const UUID a = MountClient(*service, "a1", 0xa900000000, "10.44.0.1");
    const UUID b = MountClient(*service, "b1", 0xaa00000000, "10.44.0.2");

    const auto nacked = PutBoth(*service, a, "nacked");
    ASSERT_EQ(nacked.size(), 2u);
    Nacked(*service, b, "nacked");
    ASSERT_TRUE(Eventually(*service, [&] {
        return MemoryIds(*service, "nacked") ==
               std::vector<ReplicaID>{nacked[0].id};
    }));
    EXPECT_EQ(DiskCount(*service, "nacked"), 0u);

    const auto disabled = PutBoth(*service, a, "disabled");
    ASSERT_EQ(disabled.size(), 2u);
    // b stops offloading: its queued tasks are released.
    ASSERT_TRUE(service->OffloadObjectHeartbeat(b, false).has_value());
    ASSERT_TRUE(Eventually(*service, [&] {
        return MemoryIds(*service, "disabled") ==
               std::vector<ReplicaID>{disabled[0].id};
    }));

    // Not offloading at PutEnd: nothing is queued for b, its memory goes at
    // once.
    auto start = Put1On(*service, a, "not_queued", "a1");
    // b does not offload: no second replica.
    EXPECT_EQ(start.size(), 1u);
    ASSERT_TRUE(service->OffloadObjectHeartbeat(b, true).has_value());
    auto raced = Put1On(*service, a, "raced", "a1");
    ASSERT_EQ(raced.size(), 2u);
    ASSERT_TRUE(service->OffloadObjectHeartbeat(b, false).has_value());
    ASSERT_TRUE(EndWith(*service, a, "raced", {raced[0].id, raced[1].id}, {})
                    .has_value());
    ASSERT_TRUE(Eventually(*service, [&] {
        return MemoryIds(*service, "raced") ==
               std::vector<ReplicaID>{raced[0].id};
    }));
}

// The first replica evicted before the second owner reports: on disk, the
// second still goes, the object left on two disks.
TEST_F(Mem1Ssd2Test, FirstEvictedAndOnDiskSecondStillGoes) {
    auto service = CreateMem1Service();
    const UUID a = MountClient(*service, "a1", 0xab00000000, "10.45.0.1");
    const UUID b = MountClient(*service, "b1", 0xac00000000, "10.45.0.2");
    const auto start = PutBoth(*service, a, "k");
    ASSERT_EQ(start.size(), 2u);
    Offloaded(*service, a, "k", "10.45.0.1");
    Evict(*service);
    // The second is pinned by its offload.
    ASSERT_EQ(MemoryIds(*service, "k"), (std::vector<ReplicaID>{start[1].id}));

    Offloaded(*service, b, "k", "10.45.0.2");
    ASSERT_TRUE(
        Eventually(*service, [&] { return MemoryIds(*service, "k").empty(); }));
    EXPECT_EQ(DiskCount(*service, "k"), 2u);
}

// The second replica is kept when it is the object's only readable replica:
// the first evicted without reaching its disk, and the second's offload
// failed.
TEST_F(Mem1Ssd2Test, OnlyReadableReplicaIsKept) {
    auto service = CreateMem1Service();
    const UUID a = MountClient(*service, "a1", 0xad00000000, "10.46.0.1");
    const UUID b = MountClient(*service, "b1", 0xae00000000, "10.46.0.2");
    auto& metrics = MasterMetricManager::instance();
    const auto kept_before = metrics.get_mem1_ssd2_kept_replicas();
    const auto dropped_before = metrics.get_mem1_ssd2_dropped_replicas();
    const auto start = PutBoth(*service, a, "k");
    ASSERT_EQ(start.size(), 2u);
    Nacked(*service, a, "k");
    Evict(*service);
    ASSERT_EQ(MemoryIds(*service, "k"), (std::vector<ReplicaID>{start[1].id}));

    Nacked(*service, b, "k");
    ASSERT_TRUE(Eventually(*service, [&] {
        return metrics.get_mem1_ssd2_kept_replicas() == kept_before + 1;
    }));
    EXPECT_EQ(MemoryIds(*service, "k"), (std::vector<ReplicaID>{start[1].id}));
    EXPECT_EQ(metrics.get_mem1_ssd2_dropped_replicas(), dropped_before);
    EXPECT_EQ(service->SecondMemoryDropsQueuedForTesting(), 0u);
    EXPECT_EQ(metrics.get_mem1_ssd2_drop_pending_bytes(), 0);
    // Readable still.
    EXPECT_TRUE(service->GetReplicaList("k", TenantId::Default()).has_value());
}

// A replica evicted while its drop waited for the lease: nothing left to do.
TEST_F(Mem1Ssd2Test, ReplicaGoneMeanwhileIsSkipped) {
    auto service = CreateMem1Service(/*lease_ttl_ms=*/300);
    const UUID a = MountClient(*service, "a1", 0xaf00000000, "10.47.0.1");
    const UUID b = MountClient(*service, "b1", 0xb000000000, "10.47.0.2");
    auto& metrics = MasterMetricManager::instance();
    const auto dropped_before = metrics.get_mem1_ssd2_dropped_replicas();
    const auto start = PutBoth(*service, a, "k");
    ASSERT_EQ(start.size(), 2u);
    ASSERT_TRUE(service->GetReplicaList("k", TenantId::Default()).has_value());
    Offloaded(*service, a, "k", "10.47.0.1");
    Offloaded(*service, b, "k", "10.47.0.2");
    ASSERT_EQ(service->SecondMemoryDropsQueuedForTesting(), 1u);
    ASSERT_TRUE(
        service->Remove("k", TenantId::Default(), /*force=*/true).has_value());

    ASSERT_TRUE(Eventually(*service, [&] {
        return service->SecondMemoryDropsQueuedForTesting() == 0;
    }));
    Settle(*service);
    EXPECT_EQ(metrics.get_mem1_ssd2_dropped_replicas(), dropped_before);
    EXPECT_EQ(metrics.get_mem1_ssd2_drop_pending_bytes(), 0);
}

// An explicit replica_num of 2 keeps both memory replicas, and so does
// mem2_ssd2.
TEST_F(Mem1Ssd2Test, OtherPutsKeepBothMemoryReplicas) {
    auto service = CreateMem1Service();
    const UUID a = MountClient(*service, "a1", 0xb100000000, "10.48.0.1");
    const UUID b = MountClient(*service, "b1", 0xb200000000, "10.48.0.2");
    ReplicateConfig config;
    config.replica_num = 2;
    config.preferred_segments = {"a1", "b1"};
    auto start = service->PutStart(a, "two", TenantId::Default(), 4096, config);
    ASSERT_TRUE(start.has_value());
    ASSERT_EQ(start->size(), 2u);
    ASSERT_TRUE(
        service->PutEnd(a, "two", TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    Offloaded(*service, a, "two", "10.48.0.1");
    Offloaded(*service, b, "two", "10.48.0.2");
    Settle(*service);
    EXPECT_EQ(MemoryIds(*service, "two").size(), 2u);
    EXPECT_EQ(service->SecondMemoryDropsQueuedForTesting(), 0u);

    auto mem2 = CreateMem1Service(0, CrossHostReplicaMode::MEM2_SSD2);
    const UUID a2 = MountClient(*mem2, "a1", 0xb300000000, "10.49.0.1");
    const UUID b2 = MountClient(*mem2, "b1", 0xb400000000, "10.49.0.2");
    const auto both = PutBoth(*mem2, a2, "k");
    ASSERT_EQ(both.size(), 2u);
    Offloaded(*mem2, a2, "k", "10.49.0.1");
    Offloaded(*mem2, b2, "k", "10.49.0.2");
    Settle(*mem2);
    EXPECT_EQ(MemoryIds(*mem2, "k").size(), 2u);
    EXPECT_EQ(mem2->SecondMemoryDropsQueuedForTesting(), 0u);
}

// The queue of drops takes so many: a replica more is not queued and stays
// in memory, its object keeping both memory replicas, as under mem2_ssd2.
TEST_F(Mem1Ssd2Test, FullQueueLeavesTheReplicaInMemory) {
    auto service = CreateMem1Service(/*lease_ttl_ms=*/1000,
                                     CrossHostReplicaMode::MEM1_SSD2,
                                     /*drop_queue_limit=*/2);
    const UUID a = MountClient(*service, "a1", 0xb700000000, "10.51.0.1");
    const UUID b = MountClient(*service, "b1", 0xb800000000, "10.51.0.2");
    auto& metrics = MasterMetricManager::instance();
    const auto skipped_before = metrics.get_mem1_ssd2_skipped_replicas();
    const auto dropped_before = metrics.get_mem1_ssd2_dropped_replicas();

    std::vector<std::vector<Replica::Descriptor>> started;
    for (const char* key : {"k0", "k1", "k2"}) {
        started.push_back(PutBoth(*service, a, key));
        ASSERT_EQ(started.back().size(), 2u);
        // As the owner's lookup before its offload: a lease, so that the
        // drop waits in the queue.
        ASSERT_TRUE(
            service->GetReplicaList(key, TenantId::Default()).has_value());
        Offloaded(*service, b, key, "10.51.0.2");
    }
    EXPECT_EQ(service->SecondMemoryDropsQueuedForTesting(), 2u);
    EXPECT_EQ(metrics.get_mem1_ssd2_skipped_replicas(), skipped_before + 1);
    EXPECT_EQ(metrics.get_mem1_ssd2_drop_pending_replicas(), 2);
    EXPECT_EQ(metrics.get_mem1_ssd2_drop_pending_bytes(), 2 * 4096);

    // The two queued go once their lease ended; the third stays.
    ASSERT_TRUE(Eventually(*service, [&] {
        return metrics.get_mem1_ssd2_dropped_replicas() == dropped_before + 2;
    }));
    EXPECT_EQ(MemoryIds(*service, "k0"),
              (std::vector<ReplicaID>{started[0][0].id}));
    EXPECT_EQ(MemoryIds(*service, "k1"),
              (std::vector<ReplicaID>{started[1][0].id}));
    Settle(*service);
    EXPECT_EQ(MemoryIds(*service, "k2").size(), 2u);
    EXPECT_EQ(DiskCount(*service, "k2"), 1u);
    EXPECT_EQ(service->SecondMemoryDropsQueuedForTesting(), 0u);
    EXPECT_EQ(metrics.get_mem1_ssd2_drop_pending_replicas(), 0);

    // With room again, the next one is queued and goes.
    const auto next = PutBoth(*service, a, "k3");
    ASSERT_EQ(next.size(), 2u);
    Offloaded(*service, b, "k3", "10.51.0.2");
    ASSERT_TRUE(Eventually(*service, [&] {
        return MemoryIds(*service, "k3") == std::vector<ReplicaID>{next[0].id};
    }));
    EXPECT_EQ(metrics.get_mem1_ssd2_skipped_replicas(), skipped_before + 1);
}

// Many keys: memory ends with one replica each, all on the writer's host,
// and the second host's memory is free again.
TEST_F(Mem1Ssd2Test, SecondHostMemoryIsFreedAcrossManyKeys) {
    auto service = CreateMem1Service();
    const UUID a = MountClient(*service, "a1", 0xb500000000, "10.50.0.1");
    const UUID b = MountClient(*service, "b1", 0xb600000000, "10.50.0.2");
    constexpr int kKeys = 500;
    for (int i = 0; i < kKeys; ++i) {
        const std::string key = "k" + std::to_string(i);
        ASSERT_EQ(PutBoth(*service, a, key).size(), 2u);
        Offloaded(*service, a, key, "10.50.0.1");
        Offloaded(*service, b, key, "10.50.0.2");
    }
    ASSERT_TRUE(Eventually(*service, [&] {
        for (int i = 0; i < kKeys; ++i) {
            if (MemoryIds(*service, "k" + std::to_string(i)).size() != 1) {
                return false;
            }
        }
        return true;
    }));
    for (int i = 0; i < kKeys; ++i) {
        const std::string key = "k" + std::to_string(i);
        auto list = service->GetReplicaListForAdmin(key, TenantId::Default());
        ASSERT_TRUE(list.has_value());
        size_t disks = 0;
        for (const auto& replica : list->replicas) {
            if (replica.is_memory_replica()) {
                EXPECT_EQ(HostOf(replica), "10.50.0.1");
            } else {
                ++disks;
            }
        }
        EXPECT_EQ(disks, 2u);
    }
    // b's segment is empty again: a put larger than half of it fits.
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {"b1"};
    auto big = service->PutStart(b, "big", TenantId::Default(),
                                 12 * 1024 * 1024, config);
    ASSERT_TRUE(big.has_value());
    EXPECT_EQ(HostOf(big->front()), "10.50.0.2");
}

TEST(RandomWeightedIndexTest, FollowsTheWeights) {
    RandomEngine engine(42);
    const std::vector<double> weights = {0.5, 0.0, 1.0, -1.0, 0.5};
    std::vector<int> counts(weights.size(), 0);
    constexpr int kDraws = 20000;
    for (int i = 0; i < kDraws; ++i) {
        ++counts[randomWeightedIndex(weights, engine)];
    }
    EXPECT_EQ(counts[1], 0);
    EXPECT_EQ(counts[3], 0);
    EXPECT_NEAR(counts[0], kDraws / 4, 400);
    EXPECT_NEAR(counts[2], kDraws / 2, 450);
    EXPECT_NEAR(counts[4], kDraws / 4, 400);
}

TEST(RandomWeightedIndexTest, AllZeroIsUniform) {
    RandomEngine engine(7);
    const std::vector<double> weights = {0.0, 0.0, 0.0};
    std::vector<int> counts(weights.size(), 0);
    for (int i = 0; i < 3000; ++i) {
        ++counts[randomWeightedIndex(weights, engine)];
    }
    for (const int count : counts) {
        EXPECT_NEAR(count, 1000, 150);
    }
    EXPECT_THROW(randomWeightedIndex({}, engine), std::invalid_argument);
}

}  // namespace test
}  // namespace mooncake

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
