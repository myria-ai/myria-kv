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

// Tests of the master side of mem1_ssd_ecN
// (docs/source/design/store/mooncake-2.0/erasure-coding.md, PR 2): the mode
// and its flags, the values' locations (taken from offloads under EC only,
// kept per LOCAL_DISK replica, never on the client wire) and
// BatchGetReplicaListEc, which shares BatchGetReplicaList's lookup with all
// of its effects (5.3, R5).

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <async_simple/coro/SyncAwait.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include <chrono>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <variant>
#include <vector>

#include "master_metric_manager.h"
#include "master_service.h"
#include "metadata_store.h"
#include "rpc_service.h"
#include "rpc_types.h"
#include "types.h"
#include "utils.h"

namespace mooncake {
namespace ec_legacy {

// The wire types without the location member, as the clients and the oplog
// know them, for the byte-for-byte comparisons (erasure-coding.md 15.6 Q2).
struct LocalDiskDescriptor {
    UUID client_id;
    uint64_t object_size = 0;
    std::string transport_endpoint;
    YLT_REFL(LocalDiskDescriptor, client_id, object_size, transport_endpoint);
};

struct ReplicaDescriptor {
    ReplicaID id{0};
    std::variant<MemoryDescriptor, NoFDescriptor, DiskDescriptor,
                 LocalDiskDescriptor, DistributedFSDescriptor>
        descriptor_variant;
    ReplicaStatus status{ReplicaStatus::UNDEFINED};
    YLT_REFL(ReplicaDescriptor, id, descriptor_variant, status);
};

struct GetReplicaListResponse {
    std::vector<ReplicaDescriptor> replicas;
    uint64_t lease_ttl_ms{0};
    std::optional<uint64_t> object_checksum;
    struct_pack::compatible<std::vector<ReplicaHeartbeat>, 1>
        replica_heartbeats;
};
YLT_REFL(GetReplicaListResponse, replicas, lease_ttl_ms, object_checksum,
         replica_heartbeats);

struct CachedQueryResultResponse {
    bool success{false};
    GetReplicaListResponse value;
    ErrorCode error{ErrorCode::OK};
};
YLT_REFL(CachedQueryResultResponse, success, value, error);

struct MetadataPayload {
    UUID client_id{0, 0};
    uint64_t size{0};
    std::vector<ReplicaDescriptor> replicas;
    struct_pack::compatible<std::string, 1> group_id;
    struct_pack::compatible<ObjectDataType, 1> data_type;
    struct_pack::compatible<bool, 1> hard_pinned;
    YLT_REFL(MetadataPayload, client_id, size, replicas, group_id, data_type,
             hard_pinned);
};

}  // namespace ec_legacy

namespace test {
namespace {

constexpr uint64_t kLocation = PackDiskLocation(0xfffffffe, 0x7654321);

MemoryDescriptor Memory(uint64_t address) {
    MemoryDescriptor memory;
    memory.buffer_descriptor.size_ = 4096;
    memory.buffer_descriptor.buffer_address_ = address;
    memory.buffer_descriptor.protocol_ = "rdma";
    memory.buffer_descriptor.transport_endpoint_ = "10.0.0.1:12345";
    return memory;
}

// A memory and a LOCAL_DISK replica, the latter with `disk_loc`; and the
// same as the legacy types have them.
std::vector<Replica::Descriptor> Replicas(uint64_t disk_loc) {
    Replica::Descriptor memory;
    memory.id = 11;
    memory.status = ReplicaStatus::COMPLETE;
    memory.descriptor_variant = Memory(0x7000);
    Replica::Descriptor disk;
    disk.id = 12;
    disk.status = ReplicaStatus::COMPLETE;
    LocalDiskDescriptor local;
    local.client_id = UUID{21, 22};
    local.object_size = 4096;
    local.transport_endpoint = "10.0.0.2:17813";
    local.disk_loc = disk_loc;
    disk.descriptor_variant = local;
    return {memory, disk};
}

std::vector<ec_legacy::ReplicaDescriptor> LegacyReplicas() {
    ec_legacy::ReplicaDescriptor memory;
    memory.id = 11;
    memory.status = ReplicaStatus::COMPLETE;
    memory.descriptor_variant = Memory(0x7000);
    ec_legacy::ReplicaDescriptor disk;
    disk.id = 12;
    disk.status = ReplicaStatus::COMPLETE;
    disk.descriptor_variant =
        ec_legacy::LocalDiskDescriptor{UUID{21, 22}, 4096, "10.0.0.2:17813"};
    return {memory, disk};
}

std::vector<ReplicaHeartbeat> Heartbeats() {
    return {ReplicaHeartbeat{0, "10.0.0.1"},
            ReplicaHeartbeat{4000, "10.0.0.2"}};
}

GetReplicaListResponse Response(uint64_t disk_loc) {
    GetReplicaListResponse response(Replicas(disk_loc), 5000, 42);
    response.replica_heartbeats = Heartbeats();
    return response;
}

ec_legacy::GetReplicaListResponse LegacyResponse() {
    ec_legacy::GetReplicaListResponse response;
    response.replicas = LegacyReplicas();
    response.lease_ttl_ms = 5000;
    response.object_checksum = 42;
    response.replica_heartbeats = Heartbeats();
    return response;
}

template <typename T>
std::string Bytes(const T& value) {
    return struct_pack::serialize<std::string>(value);
}

}  // namespace

// ---------------------------------------------------------------------------
// Q2: struct_pack writes the members YLT_REFL lists, so the location kept in
// LocalDiskDescriptor is on no wire: the replies of the replica queries and
// the oplog payload are byte for byte as without it, and a descriptor read
// back has no location.
// ---------------------------------------------------------------------------

TEST(EcWireTest, LocalDiskDescriptorIsWrittenWithoutTheLocation) {
    const auto with = std::get<LocalDiskDescriptor>(
        Replicas(kLocation)[1].descriptor_variant);
    const ec_legacy::LocalDiskDescriptor legacy{UUID{21, 22}, 4096,
                                                "10.0.0.2:17813"};
    EXPECT_EQ(Bytes(with), Bytes(legacy));
    EXPECT_EQ(Bytes(with),
              Bytes(std::get<LocalDiskDescriptor>(
                  Replicas(kNoDiskLocation)[1].descriptor_variant)));
    auto read = struct_pack::deserialize<LocalDiskDescriptor>(Bytes(with));
    ASSERT_TRUE(read.has_value());
    EXPECT_EQ(read->client_id, (UUID{21, 22}));
    EXPECT_EQ(read->object_size, 4096u);
    EXPECT_EQ(read->transport_endpoint, "10.0.0.2:17813");
    EXPECT_EQ(read->disk_loc, kNoDiskLocation);
}

TEST(EcWireTest, ReplicaDescriptorsAreWrittenWithoutTheLocation) {
    const auto replicas = Replicas(kLocation);
    const auto legacy = LegacyReplicas();
    for (size_t i = 0; i < replicas.size(); ++i) {
        EXPECT_EQ(Bytes(replicas[i]), Bytes(legacy[i])) << i;
    }
    EXPECT_EQ(Bytes(replicas), Bytes(legacy));
    auto read = struct_pack::deserialize<std::vector<Replica::Descriptor>>(
        Bytes(replicas));
    ASSERT_TRUE(read.has_value());
    ASSERT_EQ(read->size(), 2u);
    EXPECT_EQ((*read)[1].get_local_disk_descriptor().disk_loc, kNoDiskLocation);
    EXPECT_EQ((*read)[1].get_local_disk_descriptor().transport_endpoint,
              "10.0.0.2:17813");
}

TEST(EcWireTest, ReplicaListRepliesAreWrittenWithoutTheLocation) {
    EXPECT_EQ(Bytes(Response(kLocation)), Bytes(LegacyResponse()));

    // CachedQueryResultResponse, where the list is not the last field.
    const CachedQueryResultResponse cached(Response(kLocation));
    const ec_legacy::CachedQueryResultResponse legacy_cached{
        true, LegacyResponse(), ErrorCode::OK};
    EXPECT_EQ(Bytes(cached), Bytes(legacy_cached));

    // BatchGetReplicaList's reply.
    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>> batch;
    batch.emplace_back(Response(kLocation));
    batch.emplace_back(tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
    std::vector<tl::expected<ec_legacy::GetReplicaListResponse, ErrorCode>>
        legacy_batch;
    legacy_batch.emplace_back(LegacyResponse());
    legacy_batch.emplace_back(tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
    EXPECT_EQ(Bytes(batch), Bytes(legacy_batch));

    auto read = struct_pack::deserialize<GetReplicaListResponse>(
        Bytes(Response(kLocation)));
    ASSERT_TRUE(read.has_value());
    EXPECT_EQ(read->replicas[1].get_local_disk_descriptor().disk_loc,
              kNoDiskLocation);
    ASSERT_TRUE(read->replica_heartbeats.has_value());
    EXPECT_EQ(read->replica_heartbeats->size(), 2u);
}

// The oplog carries Replica::Descriptor as the clients do: no location, and
// an unchanged payload (mem1_ssd_ecN is off with enable_oplog).
TEST(EcWireTest, OplogPayloadIsWrittenWithoutTheLocation) {
    MetadataPayload payload;
    payload.client_id = UUID{1, 2};
    payload.size = 4096;
    payload.replicas = Replicas(kLocation);
    payload.group_id = std::string("group");
    payload.data_type = ObjectDataType::KVCACHE;
    payload.hard_pinned = false;
    ec_legacy::MetadataPayload legacy;
    legacy.client_id = UUID{1, 2};
    legacy.size = 4096;
    legacy.replicas = LegacyReplicas();
    legacy.group_id = std::string("group");
    legacy.data_type = ObjectDataType::KVCACHE;
    legacy.hard_pinned = false;
    EXPECT_EQ(Bytes(payload), Bytes(legacy));
}

TEST(EcWireTest, BatchGetReplicaListEcResponseRoundTrips) {
    BatchGetReplicaListEcResponse response;
    response.replicas.emplace_back(Response(kLocation));
    response.replicas.emplace_back(
        tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
    response.locations = {
        {ReplicaLocation{}, ReplicaLocation{0xfffffffe, 0x7654321, 0}}, {}};
    response.stripes = {
        EcStripeView{{EcStripeMember{0, 5, 0, 1 << 20, 0xabcdef},
                      EcStripeMember{1, 9, 4096, 1 << 20, 0x1234}}}};
    response.peers = {"10.0.0.2:50052", "10.0.0.3:50052"};
    auto read = struct_pack::deserialize<BatchGetReplicaListEcResponse>(
        Bytes(response));
    ASSERT_TRUE(read.has_value());
    ASSERT_EQ(read->replicas.size(), 2u);
    ASSERT_TRUE(read->replicas[0].has_value());
    ASSERT_TRUE(read->replicas[0]->replica_heartbeats.has_value());
    EXPECT_EQ(read->replicas[0]->replica_heartbeats->size(), 2u);
    EXPECT_EQ(read->replicas[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    ASSERT_EQ(read->locations.size(), 2u);
    ASSERT_EQ(read->locations[0].size(), 2u);
    EXPECT_EQ(read->locations[0][0].bucket_id, 0u);
    EXPECT_EQ(read->locations[0][0].stripe_idx, kNoEcStripe);
    EXPECT_EQ(read->locations[0][1].bucket_id, 0xfffffffeu);
    EXPECT_EQ(read->locations[0][1].offset, 0x7654321u);
    EXPECT_EQ(read->locations[0][1].stripe_idx, 0u);
    EXPECT_TRUE(read->locations[1].empty());
    ASSERT_EQ(read->stripes.size(), 1u);
    ASSERT_EQ(read->stripes[0].members.size(), 2u);
    EXPECT_EQ(read->stripes[0].members[1].peer_idx, 1u);
    EXPECT_EQ(read->stripes[0].members[1].offset, 4096u);
    EXPECT_EQ(read->stripes[0].members[1].seal_tag, 0x1234u);
    EXPECT_EQ(read->peers, response.peers);
}

// The RPC is found by the MD5 of its qualified name, which 2.0 clients
// declare as well (erasure-coding.md 15.2 M6).
TEST(EcWireTest, RpcIdIsTheQualifiedName) {
    constexpr std::string_view kName =
        "mooncake::WrappedMasterService::BatchGetReplicaListEc";
    EXPECT_EQ(
        coro_rpc::get_func_name<&WrappedMasterService::BatchGetReplicaListEc>(),
        kName);
    EXPECT_EQ(coro_rpc::func_id<&WrappedMasterService::BatchGetReplicaListEc>(),
              struct_pack::MD5::MD5Hash32Constexpr(kName.data(), kName.size()));
}

// ---------------------------------------------------------------------------
// The packed location and the replica's size.
// ---------------------------------------------------------------------------

TEST(EcDiskLocationTest, PacksA32BitBucketAndOffset) {
    constexpr uint64_t kMax32 = std::numeric_limits<uint32_t>::max();
    for (const auto& [bucket, offset] :
         std::vector<std::pair<uint64_t, uint64_t>>{
             {1, 0}, {1, kMax32}, {kMax32, 0}, {kMax32, kMax32}, {7, 4096}}) {
        const uint64_t disk_loc = PackDiskLocation(bucket, offset);
        EXPECT_NE(disk_loc, kNoDiskLocation) << bucket << "/" << offset;
        EXPECT_EQ(DiskLocationBucketId(disk_loc), bucket);
        EXPECT_EQ(DiskLocationOffset(disk_loc), offset);
    }
    // Bucket ids start at 1: bucket 0 is no location, whatever the offset.
    EXPECT_EQ(PackDiskLocation(0, 0), kNoDiskLocation);
    EXPECT_EQ(PackDiskLocation(0, 4096), kNoDiskLocation);
    // A bucket beyond 32 bits, or a value at 4 GiB or past it, has none.
    EXPECT_EQ(PackDiskLocation(kMax32 + 1, 0), kNoDiskLocation);
    EXPECT_EQ(PackDiskLocation(1, kMax32 + 1), kNoDiskLocation);
    EXPECT_EQ(PackDiskLocation(std::numeric_limits<uint64_t>::max(), 1),
              kNoDiskLocation);
}

TEST(EcDiskLocationTest, ReplicaKeepsItsSize) {
    // 64 bytes with libstdc++: the size of DfsReplicaData, the largest
    // alternative, so the variant (and every Replica) is as large as before.
    EXPECT_LE(sizeof(LocalDiskReplicaData), sizeof(DfsReplicaData));
    LOG(INFO) << "sizeof(LocalDiskReplicaData)=" << sizeof(LocalDiskReplicaData)
              << ", sizeof(DfsReplicaData)=" << sizeof(DfsReplicaData)
              << ", sizeof(Replica)=" << sizeof(Replica);

    Replica disk(UUID{1, 2}, 4096, "10.0.0.2:17813", ReplicaStatus::COMPLETE,
                 PackDiskLocation(7, 4096));
    EXPECT_EQ(disk.get_local_disk_location(), PackDiskLocation(7, 4096));
    EXPECT_EQ(disk.get_descriptor().get_local_disk_descriptor().disk_loc,
              PackDiskLocation(7, 4096));
    disk.set_local_disk_location(PackDiskLocation(8, 0));
    EXPECT_EQ(disk.get_local_disk_location(), PackDiskLocation(8, 0));
    Replica no_location(UUID{1, 2}, 4096, "10.0.0.2:17813",
                        ReplicaStatus::COMPLETE);
    EXPECT_EQ(no_location.get_local_disk_location(), kNoDiskLocation);
    Replica file("/tmp/file", 4096, ReplicaStatus::COMPLETE);
    file.set_local_disk_location(PackDiskLocation(7, 4096));
    EXPECT_EQ(file.get_local_disk_location(), kNoDiskLocation);
}

// ---------------------------------------------------------------------------
// The mode name mem1_ssd_ecN and the EC flags (erasure-coding.md 10).
// ---------------------------------------------------------------------------

TEST(EcModeNameTest, ParsesAndPrintsN) {
    for (uint32_t n = kMinEcMaxStripeWidth; n <= kMaxEcMaxStripeWidth; ++n) {
        const std::string name = "mem1_ssd_ec" + std::to_string(n);
        EXPECT_EQ(ParseCrossHostReplicaMode(name),
                  std::optional(CrossHostReplicaMode::MEM1_SSD_EC))
            << name;
        EXPECT_EQ(ParseEcMaxStripeWidth(name), std::optional(n)) << name;
        EXPECT_EQ(ToString(CrossHostReplicaMode::MEM1_SSD_EC, n), name);
    }
    EXPECT_STREQ(ToString(CrossHostReplicaMode::MEM1_SSD_EC), "mem1_ssd_ec");
}

TEST(EcModeNameTest, IllFormedNIsNoMode) {
    for (const char* name :
         {"mem1_ssd_ec", "mem1_ssd_ec0", "mem1_ssd_ec1", "mem1_ssd_ec17",
          "mem1_ssd_ec06", "mem1_ssd_ec6x", "mem1_ssd_ec-6", "mem1_ssd_ec+6",
          "mem1_ssd_ec 6", "mem1_ssd_ec4294967302", "mem1_ssd_ecx"}) {
        EXPECT_TRUE(NamesEcCrossHostReplicaMode(name)) << name;
        EXPECT_FALSE(ParseEcMaxStripeWidth(name).has_value()) << name;
        EXPECT_FALSE(ParseCrossHostReplicaMode(name).has_value()) << name;
    }
    for (const char* name : {"mem1_ssd2", "mem1_ssd_e", "off", "", "ec6"}) {
        EXPECT_FALSE(NamesEcCrossHostReplicaMode(name)) << name;
    }
}

TEST(EcModeNameTest, OtherModesAreUnchanged) {
    EXPECT_EQ(ParseCrossHostReplicaMode("off"),
              std::optional(CrossHostReplicaMode::OFF));
    EXPECT_EQ(ParseCrossHostReplicaMode("mem2_ssd2"),
              std::optional(CrossHostReplicaMode::MEM2_SSD2));
    EXPECT_EQ(ParseCrossHostReplicaMode("mem1_ssd2"),
              std::optional(CrossHostReplicaMode::MEM1_SSD2));
    EXPECT_FALSE(ParseCrossHostReplicaMode("mem1_ssd1").has_value());
    for (auto mode :
         {CrossHostReplicaMode::OFF, CrossHostReplicaMode::MEM2_SSD2,
          CrossHostReplicaMode::MEM1_SSD2}) {
        EXPECT_EQ(ToString(mode, 6), std::string(ToString(mode)));
    }
}

TEST(EcModeNameTest, FaultDomain) {
    EXPECT_EQ(ParseEcFaultDomain("host"), std::optional(EcFaultDomain::HOST));
    EXPECT_EQ(ParseEcFaultDomain("process"),
              std::optional(EcFaultDomain::PROCESS));
    EXPECT_FALSE(ParseEcFaultDomain("rack").has_value());
    EXPECT_FALSE(ParseEcFaultDomain("Host").has_value());
    EXPECT_STREQ(ToString(EcFaultDomain::HOST), "host");
    EXPECT_STREQ(ToString(EcFaultDomain::PROCESS), "process");
}

TEST(EcModeNameTest, StartupCheck) {
    MasterConfig config;
    EXPECT_FALSE(CheckEcConfig(config).has_value());
    config.cross_host_replica_mode = "mem1_ssd_ec6";
    EXPECT_FALSE(CheckEcConfig(config).has_value());

    // N out of 2..16, or no number: an error, not an unknown mode.
    for (const char* name : {"mem1_ssd_ec1", "mem1_ssd_ec17", "mem1_ssd_ec"}) {
        config.cross_host_replica_mode = name;
        EXPECT_TRUE(CheckEcConfig(config).has_value()) << name;
    }
    // An unknown mode stays a warning that falls back to off.
    config.cross_host_replica_mode = "mem3_ssd3";
    EXPECT_FALSE(CheckEcConfig(config).has_value());

    // ec_min_stripe_width in 1..N; 1..16 in the other modes.
    config.cross_host_replica_mode = "mem1_ssd_ec4";
    for (uint32_t width : {1u, 4u}) {
        config.ec_min_stripe_width = width;
        EXPECT_FALSE(CheckEcConfig(config).has_value()) << width;
    }
    for (uint32_t width : {0u, 5u}) {
        config.ec_min_stripe_width = width;
        EXPECT_TRUE(CheckEcConfig(config).has_value()) << width;
    }
    config.cross_host_replica_mode = "off";
    config.ec_min_stripe_width = 16;
    EXPECT_FALSE(CheckEcConfig(config).has_value());
    config.ec_min_stripe_width = 17;
    EXPECT_TRUE(CheckEcConfig(config).has_value());
    config.ec_min_stripe_width = kDefaultEcMinStripeWidth;

    config.ec_rebuild_read_bytes_per_host = 0;
    EXPECT_TRUE(CheckEcConfig(config).has_value());
    config.ec_rebuild_read_bytes_per_host = kDefaultEcRebuildReadBytesPerHost;

    config.ec_fault_domain = "rack";
    EXPECT_TRUE(CheckEcConfig(config).has_value());
    config.ec_fault_domain = "process";
    EXPECT_FALSE(CheckEcConfig(config).has_value());

    // client_delist_s (every mode, client-state.md 3.3) is not an EC
    // setting: any value.
    config.client_delist_s = 0;
    EXPECT_FALSE(CheckEcConfig(config).has_value());
}

// ---------------------------------------------------------------------------
// MasterService under mem1_ssd_ecN.
// ---------------------------------------------------------------------------

class MasterServiceEcTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("MasterServiceEcTest");
        FLAGS_logtostderr = true;
    }
    void TearDown() override { google::ShutdownGoogleLogging(); }

    static constexpr uint64_t kLeaseTtlMs = 1000;

    static MasterServiceConfig Config(CrossHostReplicaMode mode,
                                      uint32_t width = 6) {
        MasterServiceConfig config;
        config.default_kv_lease_ttl = kLeaseTtlMs;
        config.client_live_ttl_sec = 600;
        config.enable_offload = true;
        config.cross_host_replica_mode = mode;
        config.ec_max_stripe_width = width;
        config.allocation_strategy_type = AllocationStrategyType::RANDOM;
        return config;
    }

    static std::unique_ptr<MasterService> Create(
        CrossHostReplicaMode mode = CrossHostReplicaMode::MEM1_SSD_EC) {
        return std::make_unique<MasterService>(Config(mode));
    }

    struct Client {
        UUID id;
        std::string segment;
        std::string endpoint;
    };

    // A client on `host` with a memory segment and a LOCAL_DISK that
    // offloads.
    static Client MountClient(MasterService& service, const std::string& name,
                              size_t base, const std::string& host) {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = name;
        segment.base = base;
        segment.size = 16 * 1024 * 1024;
        segment.te_endpoint = host + ":" + name;
        segment.host_id = host;
        Client client{generate_uuid(), name, host + ":17813"};
        EXPECT_TRUE(service.MountSegment(segment, client.id).has_value());
        EXPECT_TRUE(service.MountLocalDiskSegment(client.id, true).has_value());
        return client;
    }

    // Puts `key` with one memory replica, in `client`'s segment; returns how
    // many replicas the put got.
    static size_t Put(MasterService& service, const Client& client,
                      const std::string& key, uint64_t size = 4096) {
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {client.segment};
        auto start =
            service.PutStart(client.id, key, TenantId::Default(), size, config);
        EXPECT_TRUE(start.has_value()) << key;
        if (!start.has_value()) return 0;
        EXPECT_TRUE(service
                        .PutEnd(client.id, key, TenantId::Default(),
                                ReplicaType::MEMORY)
                        .has_value())
            << key;
        return start->size();
    }

    // `client` reports `key` offloaded (or found by a rescan) at `bucket`
    // and `offset`.
    static tl::expected<void, ErrorCode> Offload(MasterService& service,
                                                 const Client& client,
                                                 const std::string& key,
                                                 int64_t bucket, int64_t offset,
                                                 int64_t size = 4096) {
        StorageObjectMetadata metadata;
        metadata.bucket_id = bucket;
        metadata.offset = offset;
        metadata.key_size = static_cast<int64_t>(key.size());
        metadata.data_size = size;
        metadata.transport_endpoint = client.endpoint;
        OffloadTaskItem task{
            .tenant_id = TenantId::Default().value(), .key = key, .size = size};
        return service.NotifyOffloadSuccess(client.id, {task}, {metadata});
    }

    // The location kept for `owner`'s LOCAL_DISK replica of `key`; nullopt
    // without one.
    static std::optional<uint64_t> LocationOf(MasterService& service,
                                              const std::string& key,
                                              const UUID& owner) {
        MasterService::MetadataAccessorRO accessor(
            &service,
            MasterService::MakeObjectIdentity(key, TenantId::Default()));
        if (!accessor.Exists()) return std::nullopt;
        for (const auto& replica : accessor.Get().GetAllReplicas()) {
            if (replica.get_local_disk_client_id() == owner) {
                return replica.get_local_disk_location();
            }
        }
        return std::nullopt;
    }

    static std::chrono::system_clock::time_point LeaseOf(
        MasterService& service, const std::string& key) {
        MasterService::MetadataAccessorRO accessor(
            &service,
            MasterService::MakeObjectIdentity(key, TenantId::Default()));
        return accessor.Exists() ? accessor.Get().ReadLeaseTimeout()
                                 : std::chrono::system_clock::time_point{};
    }

    // Stops the client monitor (it publishes the heartbeat snapshots) and
    // publishes one where each of `lost` last pinged 10 s ago, each of
    // `online` now.
    static void PublishHeartbeats(MasterService& service,
                                  const std::vector<UUID>& online,
                                  const std::vector<UUID>& lost) {
        service.client_monitor_running_ = false;
        if (service.client_monitor_thread_.joinable()) {
            service.client_monitor_thread_.join();
        }
        const auto now = std::chrono::steady_clock::now();
        const auto ttl = std::chrono::seconds(service.client_live_ttl_sec_);
        std::unordered_map<UUID, std::chrono::steady_clock::time_point,
                           boost::hash<UUID>>
            client_ttl;
        for (const auto& id : online) client_ttl[id] = now + ttl;
        for (const auto& id : lost) {
            client_ttl[id] = now - std::chrono::seconds(10) + ttl;
        }
        service.PublishHeartbeatSnapshot(client_ttl, now, /*trusted=*/true);
    }

    struct EcSettings {
        CrossHostReplicaMode mode;
        uint32_t max_stripe_width;
        uint32_t min_stripe_width;
        uint64_t rebuild_read_bytes_per_host;
        uint64_t delist_s;
        EcFaultDomain fault_domain;
    };
    static EcSettings SettingsOf(const MasterService& service) {
        return {service.cross_host_replica_mode_,
                service.ec_max_stripe_width_,
                service.ec_min_stripe_width_,
                service.ec_rebuild_read_bytes_per_host_,
                service.client_delist_s_,
                service.ec_fault_domain_};
    }

    // The value of the unlabeled counter `name` in the master's metrics.
    static double Counter(const std::string& metrics, const std::string& name) {
        std::istringstream lines(metrics);
        std::string line;
        while (std::getline(lines, line)) {
            if (line.rfind(name + " ", 0) == 0) {
                return std::stod(line.substr(name.size() + 1));
            }
        }
        return 0;
    }

    // The counters a replica query moves.
    static std::map<std::string, double> QueryCounters() {
        const std::string metrics =
            MasterMetricManager::instance().serialize_metrics();
        std::map<std::string, double> counters;
        for (const char* name :
             {"total_get_nums_", "valid_get_nums_", "mem_cache_hit_nums_",
              "file_cache_hit_nums_", "mem_cache_hit_bytes_total",
              "file_cache_hit_bytes_total",
              "master_replica_reordered_by_heartbeat_total",
              "master_promotion_admitted_total",
              "master_promotion_rejected_frequency_total",
              "master_promotion_rejected_watermark_total",
              "master_promotion_rejected_cap_total"}) {
            counters[name] = Counter(metrics, name);
        }
        return counters;
    }

    static std::map<std::string, double> Delta(
        const std::map<std::string, double>& before,
        const std::map<std::string, double>& after) {
        std::map<std::string, double> delta;
        for (const auto& [name, value] : after) {
            delta[name] = value - before.at(name);
        }
        return delta;
    }

    // A replica query's answer without the replica ids and addresses: per
    // key its error, or its replicas' types and owners' heartbeats.
    static std::vector<std::string> Shape(
        const std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>&
            results) {
        std::vector<std::string> shape;
        for (const auto& result : results) {
            if (!result.has_value()) {
                shape.push_back("error " +
                                std::string(toString(result.error())));
                continue;
            }
            std::ostringstream out;
            out << "ttl " << result->lease_ttl_ms << " checksum "
                << result->object_checksum.has_value();
            for (const auto& replica : result->replicas) {
                out << (replica.is_memory_replica() ? " memory" : " disk");
            }
            if (result->replica_heartbeats.has_value()) {
                for (const auto& heartbeat : *result->replica_heartbeats) {
                    out << " lost " << heartbeat.heartbeat_lost_ms << "@"
                        << heartbeat.host_id;
                }
            }
            shape.push_back(out.str());
        }
        return shape;
    }

    static std::vector<ReplicaID> Ids(const GetReplicaListResponse& response) {
        std::vector<ReplicaID> ids;
        for (const auto& replica : response.replicas) ids.push_back(replica.id);
        return ids;
    }
};

// A mem1_ssd_ecN configuration error is refused in the constructor, as by
// the startup check; in the other modes only the flags' own ranges count.
TEST_F(MasterServiceEcTest, ConstructionRefusesInvalidSettings) {
    for (uint32_t width : {0u, 1u, 17u}) {
        EXPECT_THROW(
            MasterService(Config(CrossHostReplicaMode::MEM1_SSD_EC, width)),
            std::invalid_argument)
            << width;
    }
    for (uint32_t min_width : {0u, 7u}) {
        auto config = Config(CrossHostReplicaMode::MEM1_SSD_EC, 6);
        config.ec_min_stripe_width = min_width;
        EXPECT_THROW(MasterService{config}, std::invalid_argument) << min_width;
    }
    {
        auto config = Config(CrossHostReplicaMode::MEM1_SSD_EC, 6);
        config.ec_rebuild_read_bytes_per_host = 0;
        EXPECT_THROW(MasterService{config}, std::invalid_argument);
    }
    {
        // N is not looked at in another mode.
        auto config = Config(CrossHostReplicaMode::MEM1_SSD2, 0);
        config.ec_min_stripe_width = 16;
        MasterService service(config);
        EXPECT_FALSE(service.IsEcMode());
        EXPECT_TRUE(service.IsDualReplicaMode());
    }
    {
        auto config = Config(CrossHostReplicaMode::OFF);
        config.ec_min_stripe_width = 17;
        EXPECT_THROW(MasterService{config}, std::invalid_argument);
    }
}

TEST_F(MasterServiceEcTest, KeepsTheSettings) {
    auto config = Config(CrossHostReplicaMode::MEM1_SSD_EC, 4);
    config.ec_min_stripe_width = 1;
    config.ec_rebuild_read_bytes_per_host = 64ULL << 20;
    config.client_delist_s = 600;
    config.ec_fault_domain = EcFaultDomain::PROCESS;
    MasterService service(config);
    EXPECT_TRUE(service.IsEcMode());
    EXPECT_FALSE(service.IsDualReplicaMode());
    const auto settings = SettingsOf(service);
    EXPECT_EQ(settings.mode, CrossHostReplicaMode::MEM1_SSD_EC);
    EXPECT_EQ(settings.max_stripe_width, 4u);
    EXPECT_EQ(settings.min_stripe_width, 1u);
    EXPECT_EQ(settings.rebuild_read_bytes_per_host, 64ULL << 20);
    EXPECT_EQ(settings.delist_s, 600u);
    EXPECT_EQ(settings.fault_domain, EcFaultDomain::PROCESS);

    MasterService defaults(Config(CrossHostReplicaMode::MEM1_SSD_EC));
    const auto default_settings = SettingsOf(defaults);
    EXPECT_EQ(default_settings.min_stripe_width, 2u);
    EXPECT_EQ(default_settings.rebuild_read_bytes_per_host, 200ULL << 20);
    EXPECT_EQ(default_settings.delist_s, 86400u);
    EXPECT_EQ(default_settings.fault_domain, EcFaultDomain::HOST);
}

// The conditions the other modes need turn mem1_ssd_ecN off too, as does
// enable_oplog (the oplog does not carry the locations).
TEST_F(MasterServiceEcTest, UnmetConditionsTurnEcOff) {
    {
        auto config = Config(CrossHostReplicaMode::MEM1_SSD_EC);
        config.enable_offload = false;
        EXPECT_FALSE(MasterService(config).IsEcMode());
    }
    {
        auto config = Config(CrossHostReplicaMode::MEM1_SSD_EC);
        config.offload_on_evict = true;
        EXPECT_FALSE(MasterService(config).IsEcMode());
    }
    {
        auto config = Config(CrossHostReplicaMode::MEM1_SSD_EC);
        config.allocation_strategy_type = AllocationStrategyType::CXL;
        EXPECT_FALSE(MasterService(config).IsEcMode());
    }
    {
        auto config = Config(CrossHostReplicaMode::MEM1_SSD_EC);
        config.enable_ha = true;
        config.enable_oplog = true;
        config.cluster_id = "ec_oplog_test";
        MasterService service(config);
        EXPECT_FALSE(service.IsEcMode());
        EXPECT_EQ(SettingsOf(service).mode, CrossHostReplicaMode::OFF);
    }
    {
        // As before: mem1_ssd2 runs as mem2_ssd2 with the oplog.
        auto config = Config(CrossHostReplicaMode::MEM1_SSD2);
        config.enable_ha = true;
        config.enable_oplog = true;
        config.cluster_id = "ec_oplog_test";
        MasterService service(config);
        EXPECT_EQ(SettingsOf(service).mode, CrossHostReplicaMode::MEM2_SSD2);
        EXPECT_TRUE(service.IsDualReplicaMode());
    }
    EXPECT_TRUE(
        MasterService(Config(CrossHostReplicaMode::MEM1_SSD_EC)).IsEcMode());
}

// mem1_ssd_ecN allocates as off: one memory replica, where the dual modes
// add one on another host.
TEST_F(MasterServiceEcTest, AllocatesAsOff) {
    for (auto [mode, replicas] :
         std::vector<std::pair<CrossHostReplicaMode, size_t>>{
             {CrossHostReplicaMode::MEM1_SSD_EC, 1},
             {CrossHostReplicaMode::OFF, 1},
             {CrossHostReplicaMode::MEM2_SSD2, 2},
             {CrossHostReplicaMode::MEM1_SSD2, 2}}) {
        auto service = Create(mode);
        const auto a = MountClient(*service, "a1", 0x6100000000, "10.61.0.1");
        MountClient(*service, "b1", 0x6200000000, "10.61.0.2");
        EXPECT_EQ(Put(*service, a, "k"), replicas) << ToString(mode);
    }
}

// Under EC an offload's location is kept on its LOCAL_DISK replica and
// returned by BatchGetReplicaListEc, one per replica in their order.
TEST_F(MasterServiceEcTest, KeepsAndReturnsTheLocations) {
    auto service = Create();
    const auto a = MountClient(*service, "a1", 0x6300000000, "10.63.0.1");
    ASSERT_EQ(Put(*service, a, "both"), 1u);
    ASSERT_TRUE(Offload(*service, a, "both", 7, 4096).has_value());
    // Found by a rescan: on disk only.
    ASSERT_TRUE(
        Offload(*service, a, "disk-only", 0xffffffff, 0xffffffff).has_value());
    ASSERT_EQ(Put(*service, a, "memory-only"), 1u);
    // An offload that reports no location (bucket 0).
    ASSERT_TRUE(Offload(*service, a, "unreported", 0, 4096).has_value());

    EXPECT_EQ(LocationOf(*service, "both", a.id), PackDiskLocation(7, 4096));
    EXPECT_EQ(LocationOf(*service, "disk-only", a.id),
              PackDiskLocation(0xffffffff, 0xffffffff));
    EXPECT_EQ(LocationOf(*service, "unreported", a.id), kNoDiskLocation);

    const std::vector<std::string> keys{"both", "disk-only", "memory-only",
                                        "unreported", "missing"};
    const auto response =
        service->BatchGetReplicaListEc(keys, TenantId::Default());
    ASSERT_EQ(response.replicas.size(), keys.size());
    ASSERT_EQ(response.locations.size(), keys.size());
    EXPECT_TRUE(response.stripes.empty());
    EXPECT_TRUE(response.peers.empty());

    ASSERT_TRUE(response.replicas[0].has_value());
    ASSERT_EQ(response.replicas[0]->replicas.size(), 2u);
    ASSERT_EQ(response.locations[0].size(), 2u);
    for (size_t i = 0; i < 2; ++i) {
        const auto& location = response.locations[0][i];
        if (response.replicas[0]->replicas[i].is_memory_replica()) {
            EXPECT_EQ(location.bucket_id, 0u);
            EXPECT_EQ(location.offset, 0u);
        } else {
            EXPECT_EQ(location.bucket_id, 7u);
            EXPECT_EQ(location.offset, 4096u);
        }
        EXPECT_EQ(location.stripe_idx, kNoEcStripe);
    }

    ASSERT_TRUE(response.replicas[1].has_value());
    ASSERT_EQ(response.locations[1].size(), 1u);
    EXPECT_EQ(response.locations[1][0].bucket_id, 0xffffffffu);
    EXPECT_EQ(response.locations[1][0].offset, 0xffffffffu);
    EXPECT_EQ(response.locations[1][0].stripe_idx, kNoEcStripe);

    // No replica with a location, or no replicas: none.
    EXPECT_TRUE(response.locations[2].empty());
    EXPECT_TRUE(response.locations[3].empty());
    EXPECT_FALSE(response.replicas[4].has_value());
    EXPECT_TRUE(response.locations[4].empty());
}

// Without EC the reported locations are not taken, and
// BatchGetReplicaListEc answers as BatchGetReplicaList with no locations.
TEST_F(MasterServiceEcTest, OtherModesTakeNoLocation) {
    for (auto mode :
         {CrossHostReplicaMode::OFF, CrossHostReplicaMode::MEM2_SSD2,
          CrossHostReplicaMode::MEM1_SSD2}) {
        auto service = Create(mode);
        const auto a = MountClient(*service, "a1", 0x6400000000, "10.64.0.1");
        MountClient(*service, "b1", 0x6500000000, "10.64.0.2");
        Put(*service, a, "k");
        ASSERT_TRUE(Offload(*service, a, "k", 7, 4096).has_value());
        ASSERT_TRUE(Offload(*service, a, "disk-only", 8, 0).has_value());
        // Registered again with another location: still none.
        ASSERT_TRUE(Offload(*service, a, "disk-only", 9, 4096).has_value());
        EXPECT_EQ(LocationOf(*service, "k", a.id), kNoDiskLocation)
            << ToString(mode);
        EXPECT_EQ(LocationOf(*service, "disk-only", a.id), kNoDiskLocation)
            << ToString(mode);

        const std::vector<std::string> keys{"k", "disk-only", "missing"};
        const auto plain =
            service->BatchGetReplicaList(keys, TenantId::Default());
        const auto ec =
            service->BatchGetReplicaListEc(keys, TenantId::Default());
        ASSERT_EQ(ec.locations.size(), keys.size());
        for (const auto& locations : ec.locations) {
            EXPECT_TRUE(locations.empty()) << ToString(mode);
        }
        EXPECT_EQ(Shape(ec.replicas), Shape(plain));
        for (size_t i = 0; i < 2; ++i) {
            ASSERT_TRUE(plain[i].has_value());
            ASSERT_TRUE(ec.replicas[i].has_value());
            EXPECT_EQ(Ids(*ec.replicas[i]), Ids(*plain[i]));
        }
    }
}

// A location that does not fit 32 bits, or a negative one, is not kept.
TEST_F(MasterServiceEcTest, LocationsBeyond32BitsAreNotKept) {
    auto service = Create();
    const auto a = MountClient(*service, "a1", 0x6600000000, "10.66.0.1");
    const int64_t k4G = int64_t{1} << 32;
    const std::vector<std::pair<int64_t, int64_t>> refused{
        {k4G, 0}, {1, k4G}, {-1, 0}, {1, -1}, {0, 0}};
    for (size_t i = 0; i < refused.size(); ++i) {
        const std::string key = "refused-" + std::to_string(i);
        ASSERT_TRUE(
            Offload(*service, a, key, refused[i].first, refused[i].second)
                .has_value());
        EXPECT_EQ(LocationOf(*service, key, a.id), kNoDiskLocation) << key;
    }
    ASSERT_TRUE(Offload(*service, a, "kept", k4G - 1, k4G - 1).has_value());
    EXPECT_EQ(LocationOf(*service, "kept", a.id),
              PackDiskLocation(k4G - 1, k4G - 1));
}

// A key registered again by its owner (an offload or a rescan once more)
// keeps the location reported last, by the offload path (with an offload
// task) as by the rescan path (without one).
TEST_F(MasterServiceEcTest, RegisteredAgainTakesTheLastLocation) {
    auto service = Create();
    const auto a = MountClient(*service, "a1", 0x6700000000, "10.67.0.1");
    ASSERT_EQ(Put(*service, a, "offloaded"), 1u);
    ASSERT_TRUE(Offload(*service, a, "offloaded", 3, 0).has_value());
    ASSERT_TRUE(Offload(*service, a, "rescanned", 4, 8192).has_value());
    EXPECT_EQ(LocationOf(*service, "offloaded", a.id), PackDiskLocation(3, 0));
    EXPECT_EQ(LocationOf(*service, "rescanned", a.id),
              PackDiskLocation(4, 8192));

    ASSERT_TRUE(Offload(*service, a, "offloaded", 30, 4096).has_value());
    ASSERT_TRUE(Offload(*service, a, "rescanned", 40, 0).has_value());
    EXPECT_EQ(LocationOf(*service, "offloaded", a.id),
              PackDiskLocation(30, 4096));
    EXPECT_EQ(LocationOf(*service, "rescanned", a.id), PackDiskLocation(40, 0));

    // Reported again without one: the old one is not kept.
    ASSERT_TRUE(Offload(*service, a, "rescanned", 0, 0).has_value());
    EXPECT_EQ(LocationOf(*service, "rescanned", a.id), kNoDiskLocation);

    // Still one LOCAL_DISK replica each.
    for (const char* key : {"offloaded", "rescanned"}) {
        auto list = service->GetReplicaListForAdmin(key, TenantId::Default());
        ASSERT_TRUE(list.has_value()) << key;
        size_t disks = 0;
        for (const auto& replica : list->replicas) {
            disks += replica.is_local_disk_replica() ? 1 : 0;
        }
        EXPECT_EQ(disks, 1u) << key;
    }
}

// Every client's location is taken (M5): each of a key's LOCAL_DISK
// replicas has its owner's.
TEST_F(MasterServiceEcTest, TakesEveryClientsLocation) {
    auto service = Create();
    const auto a = MountClient(*service, "a1", 0x6800000000, "10.68.0.1");
    const auto b = MountClient(*service, "b1", 0x6900000000, "10.68.0.2");
    ASSERT_TRUE(Offload(*service, a, "k", 11, 0).has_value());
    ASSERT_TRUE(Offload(*service, b, "k", 22, 4096).has_value());
    EXPECT_EQ(LocationOf(*service, "k", a.id), PackDiskLocation(11, 0));
    EXPECT_EQ(LocationOf(*service, "k", b.id), PackDiskLocation(22, 4096));
}

// The locations are in the order of the replicas, which BatchGetReplicaList
// sorts by the owners' heartbeats (OrderReplicasByHeartbeat: LOCAL_DISK by
// decreasing loss, an old client taking the last). Both queries answer the
// same replicas in the same order, and the locations follow them.
TEST_F(MasterServiceEcTest, LocationsFollowTheHeartbeatOrder) {
    auto service = Create();
    const auto a = MountClient(*service, "a1", 0x6a00000000, "10.106.0.1");
    const auto b = MountClient(*service, "b1", 0x6b00000000, "10.107.0.2");
    ASSERT_EQ(Put(*service, a, "k"), 1u);
    ASSERT_TRUE(Offload(*service, a, "k", 11, 0).has_value());
    ASSERT_TRUE(Offload(*service, b, "k", 22, 4096).has_value());

    const auto disk_buckets = [](const BatchGetReplicaListEcResponse& r) {
        std::vector<uint64_t> buckets;
        for (size_t i = 0; i < r.replicas[0]->replicas.size(); ++i) {
            if (r.replicas[0]->replicas[i].is_local_disk_replica()) {
                buckets.push_back(r.locations[0][i].bucket_id);
            } else {
                EXPECT_EQ(r.locations[0][i].bucket_id, 0u);
            }
        }
        return buckets;
    };
    const auto disk_owners = [](const GetReplicaListResponse& response) {
        std::vector<UUID> owners;
        for (const auto& replica : response.replicas) {
            if (replica.is_local_disk_replica()) {
                owners.push_back(replica.get_local_disk_descriptor().client_id);
            }
        }
        return owners;
    };

    struct Case {
        std::vector<UUID> online;
        std::vector<UUID> lost;
        std::vector<UUID> owners;  // of the LOCAL_DISK replicas, in order
        std::vector<uint64_t> buckets;
        int64_t reordered;  // by the two queries
    };
    for (const Case& c :
         std::vector<Case>{{{a.id, b.id}, {}, {a.id, b.id}, {11, 22}, 0},
                           {{a.id}, {b.id}, {b.id, a.id}, {22, 11}, 2},
                           {{b.id}, {a.id}, {a.id, b.id}, {11, 22}, 0},
                           {{a.id, b.id}, {}, {a.id, b.id}, {11, 22}, 0}}) {
        PublishHeartbeats(*service, c.online, c.lost);
        const auto reordered_before = MasterMetricManager::instance()
                                          .get_replica_reordered_by_heartbeat();
        const auto plain =
            service->BatchGetReplicaList({"k"}, TenantId::Default());
        const auto ec =
            service->BatchGetReplicaListEc({"k"}, TenantId::Default());
        ASSERT_TRUE(plain[0].has_value());
        ASSERT_TRUE(ec.replicas[0].has_value());
        ASSERT_EQ(ec.replicas[0]->replicas.size(), 3u);
        ASSERT_EQ(ec.locations[0].size(), 3u);
        EXPECT_EQ(Ids(*ec.replicas[0]), Ids(*plain[0]));
        EXPECT_EQ(Shape(ec.replicas), Shape(plain));
        EXPECT_EQ(disk_owners(*plain[0]), c.owners);
        EXPECT_EQ(disk_owners(*ec.replicas[0]), c.owners);
        EXPECT_EQ(disk_buckets(ec), c.buckets);
        EXPECT_EQ(MasterMetricManager::instance()
                          .get_replica_reordered_by_heartbeat() -
                      reordered_before,
                  c.reordered);
    }
}

// R5 (erasure-coding.md 5.3): BatchGetReplicaListEc has every effect of
// BatchGetReplicaList. The same queries on keys in the same states move the
// same counters, renew the same read leases (what evict-if-idle reads, #67)
// and count the keys only on disk for promotion alike, the second read
// admitting each.
TEST_F(MasterServiceEcTest, BothQueriesHaveTheSameEffects) {
    auto config = Config(CrossHostReplicaMode::MEM1_SSD_EC);
    config.promotion_on_hit = true;
    config.promotion_admission_threshold = 2;
    auto service = std::make_unique<MasterService>(config);
    const auto a = MountClient(*service, "a1", 0x6c00000000, "10.108.0.1");

    struct Keys {
        std::string memory;  // in memory and on disk
        std::string disk;    // on disk only
        std::string idle;    // on disk only, never read
        std::string missing;
    };
    const Keys plain_keys{"plain-memory", "plain-disk", "plain-idle",
                          "plain-missing"};
    const Keys ec_keys{"ec-memory", "ec-disk", "ec-idle", "ec-missing"};
    for (const Keys* keys : {&plain_keys, &ec_keys}) {
        ASSERT_EQ(Put(*service, a, keys->memory), 1u);
        ASSERT_TRUE(Offload(*service, a, keys->memory, 5, 0).has_value());
        ASSERT_TRUE(Offload(*service, a, keys->disk, 5, 4096).has_value());
        ASSERT_TRUE(Offload(*service, a, keys->idle, 5, 8192).has_value());
    }

    struct Effects {
        std::map<std::string, double> counters;
        std::vector<std::string> first;
        std::vector<std::string> second;
        bool memory_lease_renewed;
        bool disk_lease_renewed;
        std::vector<int64_t> kept_idle_ms;
        bool operator==(const Effects&) const = default;
    };
    const auto run = [&](const Keys& keys, bool ec) {
        const std::vector<std::string> list{keys.memory, keys.disk,
                                            keys.missing};
        const auto query = [&] {
            return ec ? service
                            ->BatchGetReplicaListEc(list, TenantId::Default())
                            .replicas
                      : service->BatchGetReplicaList(list, TenantId::Default());
        };
        Effects effects;
        const auto counters_before = QueryCounters();
        const auto read_at = std::chrono::system_clock::now();
        effects.first = Shape(query());
        effects.second = Shape(query());
        effects.counters = Delta(counters_before, QueryCounters());
        const auto renewed_by =
            read_at + std::chrono::milliseconds(kLeaseTtlMs);
        effects.memory_lease_renewed =
            LeaseOf(*service, keys.memory) >= renewed_by;
        effects.disk_lease_renewed = LeaseOf(*service, keys.disk) >= renewed_by;
        // The reads keep their keys' buckets from evict-if-idle; the key
        // never read does not.
        const auto evicted = service->BatchEvictDiskReplicaIfIdle(
            a.id, {keys.disk, keys.idle}, {1, 1}, 60 * 1000,
            TenantId::Default(), ReplicaType::LOCAL_DISK);
        for (int64_t idle_ms : evicted.kept_idle_ms) {
            // Kept (>= 0, about 0) or evicted (-1).
            effects.kept_idle_ms.push_back(idle_ms < 0 ? -1 : 0);
        }
        return effects;
    };

    const Effects plain = run(plain_keys, false);
    const Effects ec = run(ec_keys, true);
    EXPECT_EQ(plain.first, ec.first);
    EXPECT_EQ(plain.second, ec.second);
    EXPECT_EQ(plain.counters, ec.counters);
    EXPECT_TRUE(plain.memory_lease_renewed);
    EXPECT_TRUE(plain.disk_lease_renewed);
    EXPECT_EQ(plain.kept_idle_ms, (std::vector<int64_t>{0, -1}));
    EXPECT_TRUE(plain == ec);
    // The queries did what is compared: three keys, two found, one of them
    // in memory; the disk-only key counted once, then admitted.
    EXPECT_EQ(plain.counters.at("total_get_nums_"), 6);
    EXPECT_EQ(plain.counters.at("valid_get_nums_"), 4);
    EXPECT_EQ(plain.counters.at("mem_cache_hit_nums_"), 2);
    EXPECT_EQ(plain.counters.at("file_cache_hit_nums_"), 2);
    EXPECT_EQ(plain.counters.at("master_promotion_rejected_frequency_total"),
              1);
    EXPECT_EQ(plain.counters.at("master_promotion_admitted_total"), 1);
}

// BatchGetReplicaListEc over the RPC server: registered beside
// BatchGetReplicaList, the same replicas, the locations on the wire.
TEST_F(MasterServiceEcTest, ServedOverRpc) {
    WrappedMasterServiceConfig wrapped_config;
    wrapped_config.default_kv_lease_ttl = kLeaseTtlMs;
    wrapped_config.enable_metric_reporting = false;
    wrapped_config.enable_offload = true;
    wrapped_config.client_live_ttl_sec = 600;
    wrapped_config.cross_host_replica_mode = CrossHostReplicaMode::MEM1_SSD_EC;
    wrapped_config.ec_max_stripe_width = 4;
    auto wrapped = std::make_shared<WrappedMasterService>(wrapped_config);
    auto& service = wrapped->GetMasterService();
    ASSERT_TRUE(service.IsEcMode());
    const auto a = MountClient(service, "a1", 0x6d00000000, "10.109.0.1");
    ASSERT_EQ(Put(service, a, "k"), 1u);
    ASSERT_TRUE(Offload(service, a, "k", 7, 4096).has_value());

    const int port = getFreeTcpPort();
    coro_rpc::coro_rpc_server server(/*thread_num=*/1, port, "127.0.0.1",
                                     std::chrono::seconds(0),
                                     /*tcp_no_delay=*/true);
    RegisterRpcService(server, *wrapped);
    ASSERT_FALSE(server.async_start().hasResult());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    coro_rpc::coro_rpc_client client;
    ASSERT_FALSE(async_simple::coro::syncAwait(
        client.connect("127.0.0.1", std::to_string(port))));
    const std::vector<std::string> keys{"k", "missing"};
    // The RPC layer counts both calls alike too (batch_get_replica_list_*).
    auto& metrics = MasterMetricManager::instance();
    const auto rpc_counters = [&] {
        auto counters = QueryCounters();
        counters["requests"] =
            static_cast<double>(metrics.get_batch_get_replica_list_requests());
        counters["items"] =
            static_cast<double>(metrics.get_batch_get_replica_list_items());
        counters["failures"] =
            static_cast<double>(metrics.get_batch_get_replica_list_failures());
        counters["partial"] = static_cast<double>(
            metrics.get_batch_get_replica_list_partial_successes());
        counters["failed_items"] = static_cast<double>(
            metrics.get_batch_get_replica_list_failed_items());
        return counters;
    };
    auto counters_before = rpc_counters();
    auto ec = async_simple::coro::syncAwait(
        client.call<&WrappedMasterService::BatchGetReplicaListEc>(
            keys, std::string("default")));
    ASSERT_TRUE(ec.has_value()) << ec.error().msg;
    const auto ec_counters = Delta(counters_before, rpc_counters());
    counters_before = rpc_counters();
    auto plain = async_simple::coro::syncAwait(
        client.call<&WrappedMasterService::BatchGetReplicaList>(
            keys, std::string("default")));
    ASSERT_TRUE(plain.has_value()) << plain.error().msg;
    const auto plain_counters = Delta(counters_before, rpc_counters());
    EXPECT_EQ(ec_counters, plain_counters);
    EXPECT_EQ(plain_counters.at("requests"), 1);
    EXPECT_EQ(plain_counters.at("items"), 2);
    EXPECT_EQ(plain_counters.at("partial"), 1);
    EXPECT_EQ(plain_counters.at("failed_items"), 1);

    ASSERT_EQ(ec->replicas.size(), 2u);
    ASSERT_EQ(ec->locations.size(), 2u);
    ASSERT_TRUE(ec->replicas[0].has_value());
    ASSERT_TRUE((*plain)[0].has_value());
    EXPECT_EQ(Ids(*ec->replicas[0]), Ids(*(*plain)[0]));
    EXPECT_EQ(Shape(ec->replicas), Shape(*plain));
    ASSERT_TRUE(ec->replicas[0]->replica_heartbeats.has_value());
    ASSERT_EQ(ec->locations[0].size(), 2u);
    const size_t disk_index =
        ec->replicas[0]->replicas[0].is_local_disk_replica() ? 0 : 1;
    EXPECT_EQ(ec->locations[0][disk_index].bucket_id, 7u);
    EXPECT_EQ(ec->locations[0][disk_index].offset, 4096u);
    EXPECT_EQ(ec->locations[0][disk_index].stripe_idx, kNoEcStripe);
    EXPECT_EQ(ec->locations[0][1 - disk_index].bucket_id, 0u);
    // The location is not in the descriptor on the wire.
    EXPECT_EQ(ec->replicas[0]
                  ->replicas[disk_index]
                  .get_local_disk_descriptor()
                  .disk_loc,
              kNoDiskLocation);
    EXPECT_FALSE(ec->replicas[1].has_value());
    EXPECT_TRUE(ec->locations[1].empty());
    server.stop();
}

}  // namespace test
}  // namespace mooncake
