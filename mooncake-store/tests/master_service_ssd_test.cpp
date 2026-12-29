#include "master_service.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <thread>
#include <vector>

#include "master_metric_manager.h"
#include "types.h"

namespace mooncake::test {

std::unique_ptr<MasterService> CreateMasterServiceWithSSDFeat(
    const std::string& root_fs_dir) {
    return std::make_unique<MasterService>(
        MasterServiceConfig::builder().set_root_fs_dir(root_fs_dir).build());
}

class MasterServiceSSDTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("MasterServiceTest");
        FLAGS_logtostderr = true;
    }

    void TearDown() override { google::ShutdownGoogleLogging(); }
};

std::unique_ptr<MasterService> CreateSsdAwareOffloadService() {
    MasterServiceConfig config;
    config.enable_offload = true;
    config.default_kv_lease_ttl = 0;
    config.allocation_strategy_type =
        AllocationStrategyType::SSD_FREE_RATIO_FIRST;
    return std::make_unique<MasterService>(config);
}

void MountMemoryAndLocalDisk(MasterService& service, const UUID& client_id,
                             const std::string& segment_name,
                             size_t base_addr) {
    Segment segment;
    segment.id = generate_uuid();
    segment.name = segment_name;
    segment.base = base_addr;
    segment.size = 64 * 1024 * 1024;
    segment.te_endpoint = segment.name;

    ASSERT_TRUE(service.MountSegment(segment, client_id).has_value());
    ASSERT_TRUE(service.MountLocalDiskSegment(client_id, true).has_value());
    ASSERT_TRUE(service.ReportSsdCapacity(client_id, 1000).has_value());
}

void PutAndOffload(MasterService& service, const UUID& client_id,
                   const std::string& key, int64_t object_size,
                   const std::string& local_disk_endpoint) {
    ReplicateConfig config;
    config.replica_num = 1;

    ASSERT_TRUE(
        service
            .PutStart(client_id, key, TenantId::Default(), object_size, config)
            .has_value());
    ASSERT_TRUE(
        service.PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());

    StorageObjectMetadata metadata;
    metadata.data_size = object_size;
    metadata.transport_endpoint = local_disk_endpoint;
    OffloadTaskItem task{.tenant_id = TenantId::Default().value(),
                         .key = key,
                         .size = object_size};
    ASSERT_TRUE(service.NotifyOffloadSuccess(client_id, {task}, {metadata})
                    .has_value());
}

// Mounts `client_id`'s local disk, retrying while its previous registration
// is still being swept, as a client does.
bool MountLocalDiskOnceSwept(MasterService& service, const UUID& client_id) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (true) {
        auto result = service.MountLocalDiskSegment(client_id, true);
        if (result.has_value()) {
            return true;
        }
        if (result.error() != ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS ||
            std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
}

void ExpectNextAllocationOnSegment(MasterService& service,
                                   const UUID& client_id,
                                   const std::string& key,
                                   const std::string& expected_segment) {
    ReplicateConfig config;
    config.replica_num = 1;
    auto result =
        service.PutStart(client_id, key, TenantId::Default(), 64, config);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result->size(), 1u);
    ASSERT_TRUE((*result)[0].is_memory_replica());
    EXPECT_EQ((*result)[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              expected_segment);
}

TEST_F(MasterServiceSSDTest, PutEndBothReplica) {
    auto service_ = CreateMasterServiceWithSSDFeat("/mnt/ssd");

    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 64;
    std::string segment_name = "test_segment";
    Segment segment;
    segment.id = generate_uuid();
    segment.name = segment_name;
    segment.base = buffer;
    segment.size = size;
    segment.te_endpoint = segment.name;
    UUID client_id = generate_uuid();

    auto mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    std::string key = "disk_key";
    uint64_t slice_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;

    auto put_start_result = service_->PutStart(
        client_id, key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    auto replicas = put_start_result.value();
    ASSERT_EQ(2, replicas.size());

    bool has_mem = false, has_disk = false;
    for (const auto& r : replicas) {
        if (r.is_memory_replica()) has_mem = true;
        if (r.is_disk_replica()) has_disk = true;
    }
    EXPECT_TRUE(has_mem);
    EXPECT_TRUE(has_disk);

    auto get_result = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_FALSE(get_result.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_IS_NOT_READY, get_result.error());

    // PutEnd for both memory and disk
    EXPECT_TRUE(
        service_
            ->PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    EXPECT_TRUE(
        service_->PutEnd(client_id, key, TenantId::Default(), ReplicaType::DISK)
            .has_value());

    get_result = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(get_result.has_value());
    EXPECT_EQ(2, get_result.value().replicas.size());

    for (const auto& r : get_result.value().replicas) {
        EXPECT_EQ(ReplicaStatus::COMPLETE, r.status);
    }
}

TEST_F(MasterServiceSSDTest, PutRevokeDiskReplica) {
    auto service_ = CreateMasterServiceWithSSDFeat("/mnt/ssd");

    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 64;
    std::string segment_name = "test_segment";
    Segment segment;
    segment.id = generate_uuid();
    segment.name = segment_name;
    segment.base = buffer;
    segment.size = size;
    segment.te_endpoint = segment.name;
    UUID client_id = generate_uuid();

    auto mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    std::string key = "revoke_key";
    uint64_t slice_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;

    ASSERT_TRUE(service_
                    ->PutStart(client_id, key, TenantId::Default(),
                               slice_length, config)
                    .has_value());
    EXPECT_TRUE(
        service_
            ->PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());

    auto get_result = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(get_result.has_value());
    EXPECT_EQ(1, get_result.value().replicas.size());
    ASSERT_TRUE(get_result.value().replicas[0].is_memory_replica());

    EXPECT_TRUE(
        service_
            ->PutRevoke(client_id, key, TenantId::Default(), ReplicaType::DISK)
            .has_value());

    get_result = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(get_result.has_value());
    EXPECT_EQ(1, get_result.value().replicas.size());
    ASSERT_TRUE(get_result.value().replicas[0].is_memory_replica());
}

TEST_F(MasterServiceSSDTest, PutRevokeProcessingDiskKeepsSsdTotal) {
    auto service_ = CreateMasterServiceWithSSDFeat("/mnt/ssd");
    auto& metrics = MasterMetricManager::instance();
    using CacheHitStat = MasterMetricManager::CacheHitStat;
    const auto base_stats = metrics.calculate_cache_stats();
    const double base_memory_total = base_stats.at(CacheHitStat::MEMORY_TOTAL);
    const double base_ssd_total = base_stats.at(CacheHitStat::SSD_TOTAL);

    constexpr size_t buffer = 0x310000000;
    constexpr size_t size = 1024 * 1024 * 64;
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "test_segment_revoke_processing_disk";
    segment.base = buffer;
    segment.size = size;
    segment.te_endpoint = segment.name;
    UUID client_id = generate_uuid();

    ASSERT_TRUE(service_->MountSegment(segment, client_id).has_value());

    std::string key = "revoke_processing_disk_metric_key";
    ASSERT_TRUE(service_
                    ->PutStart(client_id, key, TenantId::Default(), 1024,
                               {.replica_num = 1})
                    .has_value());
    EXPECT_TRUE(
        service_
            ->PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());

    auto stats = metrics.calculate_cache_stats();
    EXPECT_EQ(stats[CacheHitStat::MEMORY_TOTAL], base_memory_total + 1);
    EXPECT_EQ(stats[CacheHitStat::SSD_TOTAL], base_ssd_total);

    EXPECT_TRUE(
        service_
            ->PutRevoke(client_id, key, TenantId::Default(), ReplicaType::DISK)
            .has_value());

    stats = metrics.calculate_cache_stats();
    EXPECT_EQ(stats[CacheHitStat::MEMORY_TOTAL], base_memory_total + 1);
    EXPECT_EQ(stats[CacheHitStat::SSD_TOTAL], base_ssd_total);

    ASSERT_TRUE(
        service_->Remove(key, TenantId::Default(), /*force=*/true).has_value());
    stats = metrics.calculate_cache_stats();
    EXPECT_EQ(stats[CacheHitStat::MEMORY_TOTAL], base_memory_total);
    EXPECT_EQ(stats[CacheHitStat::SSD_TOTAL], base_ssd_total);
}

TEST_F(MasterServiceSSDTest, PutRevokeMemoryReplica) {
    auto service_ = CreateMasterServiceWithSSDFeat("/mnt/ssd");

    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 64;
    std::string segment_name = "test_segment";
    Segment segment;
    segment.id = generate_uuid();
    segment.name = segment_name;
    segment.base = buffer;
    segment.size = size;
    segment.te_endpoint = segment.name;
    UUID client_id = generate_uuid();

    auto mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    std::string key = "revoke_key";
    uint64_t slice_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;

    ASSERT_TRUE(service_
                    ->PutStart(client_id, key, TenantId::Default(),
                               slice_length, config)
                    .has_value());
    EXPECT_TRUE(service_
                    ->PutRevoke(client_id, key, TenantId::Default(),
                                ReplicaType::MEMORY)
                    .has_value());

    auto get_result = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_FALSE(get_result.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_IS_NOT_READY, get_result.error());

    EXPECT_TRUE(
        service_->PutEnd(client_id, key, TenantId::Default(), ReplicaType::DISK)
            .has_value());
    get_result = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(get_result.has_value());
    EXPECT_EQ(1, get_result.value().replicas.size());
    ASSERT_TRUE(get_result.value().replicas[0].is_disk_replica());
}

TEST_F(MasterServiceSSDTest, PutRevokeBothReplica) {
    auto service_ = CreateMasterServiceWithSSDFeat("/mnt/ssd");

    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 64;
    std::string segment_name = "test_segment";
    Segment segment;
    segment.id = generate_uuid();
    segment.name = segment_name;
    segment.base = buffer;
    segment.size = size;
    segment.te_endpoint = segment.name;
    UUID client_id = generate_uuid();

    auto mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    std::string key = "revoke_key";
    uint64_t slice_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;

    ASSERT_TRUE(service_
                    ->PutStart(client_id, key, TenantId::Default(),
                               slice_length, config)
                    .has_value());
    EXPECT_TRUE(
        service_
            ->PutRevoke(client_id, key, TenantId::Default(), ReplicaType::DISK)
            .has_value());

    auto get_result = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_FALSE(get_result.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_IS_NOT_READY, get_result.error());

    EXPECT_TRUE(service_
                    ->PutRevoke(client_id, key, TenantId::Default(),
                                ReplicaType::MEMORY)
                    .has_value());
    get_result = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_FALSE(get_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, get_result.error());
}

TEST_F(MasterServiceSSDTest, RemoveKey) {
    auto service_ = CreateMasterServiceWithSSDFeat("/mnt/ssd");

    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 64;
    std::string segment_name = "test_segment";
    Segment segment;
    segment.id = generate_uuid();
    segment.name = segment_name;
    segment.base = buffer;
    segment.size = size;
    segment.te_endpoint = segment.name;
    UUID client_id = generate_uuid();

    auto mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    std::string key = "remove_key";
    uint64_t slice_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;

    ASSERT_TRUE(service_
                    ->PutStart(client_id, key, TenantId::Default(),
                               slice_length, config)
                    .has_value());
    EXPECT_TRUE(
        service_
            ->PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    EXPECT_TRUE(
        service_->PutEnd(client_id, key, TenantId::Default(), ReplicaType::DISK)
            .has_value());

    EXPECT_TRUE(service_->Remove(key, TenantId::Default()).has_value());

    auto get_result = service_->GetReplicaList(key, TenantId::Default());
    EXPECT_FALSE(get_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, get_result.error());
}

TEST_F(MasterServiceSSDTest, EvictObject) {
    auto service_ = CreateMasterServiceWithSSDFeat("/mnt/ssd");
    // Mount a segment that can hold about 1024 * 16 objects.
    // As the eviction is processed separately for each shard,
    // we need to fill each shard with enough objects to thoroughly
    // test the eviction process.
    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 16 * 15;
    constexpr size_t object_size = 1024 * 15;
    std::string segment_name = "test_segment";
    Segment segment;
    segment.id = generate_uuid();
    segment.name = segment_name;
    segment.base = buffer;
    segment.size = size;
    segment.te_endpoint = segment.name;
    UUID client_id = generate_uuid();
    auto mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    // Verify if we can put objects more than the segment can hold
    int success_puts = 0;
    for (int i = 0; i < 1024 * 16 + 50; ++i) {
        std::string key = "test_key" + std::to_string(i);
        uint64_t slice_length = object_size;
        ReplicateConfig config;
        config.replica_num = 1;
        auto put_start_result = service_->PutStart(
            client_id, key, TenantId::Default(), slice_length, config);
        if (put_start_result.has_value()) {
            auto put_end_mem_result = service_->PutEnd(
                client_id, key, TenantId::Default(), ReplicaType::MEMORY);
            auto put_end_disk_result = service_->PutEnd(
                client_id, key, TenantId::Default(), ReplicaType::DISK);
            ASSERT_TRUE(put_end_mem_result.has_value());
            ASSERT_TRUE(put_end_disk_result.has_value());
            success_puts++;
        } else {
            // wait for eviction to work
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
    ASSERT_GT(success_puts, 1024 * 16);

    // Verify if we can get objects more than the segment can hold
    int success_gets = 0;
    for (int i = 0; i < 1024 * 16 + 50; ++i) {
        std::string key = "test_key" + std::to_string(i);
        auto get_result = service_->GetReplicaList(key, TenantId::Default());
        if (get_result.has_value()) {
            success_gets++;
        }
    }
    ASSERT_GT(success_gets, 1024 * 16);

    std::this_thread::sleep_for(
        std::chrono::milliseconds(DEFAULT_DEFAULT_KV_LEASE_TTL));
    service_->RemoveAll();
}

TEST_F(MasterServiceSSDTest, PutStartExpires) {
    // Reset storage space metrics.
    MasterMetricManager::instance().reset_allocated_mem_size();
    MasterMetricManager::instance().reset_total_mem_capacity();

    MasterServiceConfig master_config;
    master_config.root_fs_dir = "/mnt/ssd";
    master_config.put_start_discard_timeout_sec = 3;
    master_config.put_start_release_timeout_sec = 5;
    std::unique_ptr<MasterService> service_(new MasterService(master_config));

    constexpr size_t kReplicaCnt = 2;  // 1 memory replica + 1 disk replica
    constexpr size_t kBaseAddr = 0x300000000;
    constexpr size_t kSegmentSize = 1024 * 1024 * 16;  // 16MB

    // Mount a segment.
    std::string segment_name = "test_segment";
    Segment segment;
    segment.id = generate_uuid();
    segment.name = segment_name;
    segment.base = kBaseAddr;
    segment.size = kSegmentSize;
    segment.te_endpoint = segment.name;
    auto client_id = generate_uuid();
    auto mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    std::string key = "test_key";
    uint64_t value_length = 16 * 1024 * 1024;  // 16MB
    uint64_t slice_length = value_length;
    ReplicateConfig config;

    auto test_discard_replica = [&](ReplicaType discard_type) {
        const auto reserve_type = discard_type == ReplicaType::MEMORY
                                      ? ReplicaType::DISK
                                      : ReplicaType::MEMORY;

        // Put key, should success.
        auto put_start_result = service_->PutStart(
            client_id, key, TenantId::Default(), slice_length, config);
        ASSERT_TRUE(put_start_result.has_value());
        auto replica_list = put_start_result.value();
        EXPECT_EQ(replica_list.size(), kReplicaCnt);
        for (size_t i = 0; i < kReplicaCnt; i++) {
            EXPECT_EQ(ReplicaStatus::PROCESSING, replica_list[i].status);
        }

        // Complete the reserved replica.
        auto put_end_result =
            service_->PutEnd(client_id, key, TenantId::Default(), reserve_type);
        EXPECT_TRUE(put_end_result.has_value());

        // Wait for a while until the put-start expired.
        for (size_t i = 0; i <= master_config.put_start_discard_timeout_sec;
             i++) {
            // Keep mounted segments alive.
            auto result = service_->Ping(client_id);
            EXPECT_TRUE(result.has_value());
            // Protect the key from eviction.
            auto get_result =
                service_->GetReplicaList(key, TenantId::Default());
            EXPECT_TRUE(get_result.has_value());
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }

        // Put key again, should fail because the object has had an completed
        // replica.
        put_start_result = service_->PutStart(
            client_id, key, TenantId::Default(), slice_length, config);
        EXPECT_FALSE(put_start_result.has_value());
        EXPECT_EQ(put_start_result.error(), ErrorCode::OBJECT_ALREADY_EXISTS);

        // Wait for a while until the discarded replicas are released.
        // Periodic DiscardExpiredProcessingReplicas runs every
        // put_start_release_timeout_sec (+ eviction tick), so allow margin
        // past 2 * put_start_release_timeout_sec from PutStart.
        for (size_t i = 0; i <= master_config.put_start_release_timeout_sec + 3;
             i++) {
            // Keep mounted segments alive.
            auto result = service_->Ping(client_id);
            EXPECT_TRUE(result.has_value());
            // Protect the key from eviction.
            auto get_result =
                service_->GetReplicaList(key, TenantId::Default());
            EXPECT_TRUE(get_result.has_value());
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }

        // PutEnd must reject a replica discarded after the write expired.
        put_end_result =
            service_->PutEnd(client_id, key, TenantId::Default(), discard_type);
        ASSERT_FALSE(put_end_result.has_value());
        EXPECT_EQ(put_end_result.error(), ErrorCode::INVALID_WRITE);

        // Check that the key has only one replica.
        auto get_result = service_->GetReplicaList(key, TenantId::Default());
        EXPECT_TRUE(get_result.has_value());
        EXPECT_EQ(get_result.value().replicas.size(), 1);
        if (reserve_type == ReplicaType::MEMORY) {
            EXPECT_TRUE(get_result.value().replicas[0].is_memory_replica());
        } else {
            EXPECT_TRUE(get_result.value().replicas[0].is_disk_replica());
        }

        // Wait for the key to expire.
        for (size_t i = 0; i <= DEFAULT_DEFAULT_KV_LEASE_TTL / 1000; i++) {
            auto result = service_->Ping(client_id);
            EXPECT_TRUE(result.has_value());
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }
        service_->RemoveAll();
    };

    test_discard_replica(ReplicaType::DISK);
    test_discard_replica(ReplicaType::MEMORY);
}

TEST_F(MasterServiceSSDTest, EvictDiskReplica_RemovesDiskReplica) {
    auto service_ = CreateMasterServiceWithSSDFeat("/mnt/ssd");

    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 64;
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "test_segment";
    segment.base = buffer;
    segment.size = size;
    segment.te_endpoint = segment.name;
    UUID client_id = generate_uuid();

    auto mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    std::string key = "evict_disk_key";
    auto put_result = service_->PutStart(client_id, key, TenantId::Default(),
                                         1024, {.replica_num = 1});
    ASSERT_TRUE(put_result.has_value());

    // Complete both replicas
    EXPECT_TRUE(
        service_
            ->PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    EXPECT_TRUE(
        service_->PutEnd(client_id, key, TenantId::Default(), ReplicaType::DISK)
            .has_value());

    // Verify we have 2 replicas (MEM + DISK)
    auto get_result = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(get_result.has_value());
    EXPECT_EQ(2, get_result.value().replicas.size());

    // Evict disk replica
    auto evict_result = service_->EvictDiskReplica(
        client_id, key, TenantId::Default(), ReplicaType::DISK);
    ASSERT_TRUE(evict_result.has_value());

    // Verify only memory replica remains
    get_result = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(get_result.has_value());
    EXPECT_EQ(1, get_result.value().replicas.size());
    EXPECT_TRUE(get_result.value().replicas[0].is_memory_replica());
}

TEST_F(MasterServiceSSDTest, RemoveDecrementsCacheTotalMetrics) {
    auto service_ = CreateMasterServiceWithSSDFeat("/mnt/ssd");
    auto& metrics = MasterMetricManager::instance();
    using CacheHitStat = MasterMetricManager::CacheHitStat;
    const auto base_stats = metrics.calculate_cache_stats();
    const double base_memory_total = base_stats.at(CacheHitStat::MEMORY_TOTAL);
    const double base_ssd_total = base_stats.at(CacheHitStat::SSD_TOTAL);

    constexpr size_t buffer = 0x320000000;
    constexpr size_t size = 1024 * 1024 * 64;
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "test_segment_remove_metrics";
    segment.base = buffer;
    segment.size = size;
    segment.te_endpoint = segment.name;
    UUID client_id = generate_uuid();

    ASSERT_TRUE(service_->MountSegment(segment, client_id).has_value());

    std::string key = "remove_cache_total_metric_key";
    ASSERT_TRUE(service_
                    ->PutStart(client_id, key, TenantId::Default(), 1024,
                               {.replica_num = 1})
                    .has_value());
    EXPECT_TRUE(
        service_
            ->PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    EXPECT_TRUE(
        service_->PutEnd(client_id, key, TenantId::Default(), ReplicaType::DISK)
            .has_value());

    auto stats = metrics.calculate_cache_stats();
    EXPECT_EQ(stats[CacheHitStat::MEMORY_TOTAL], base_memory_total + 1);
    EXPECT_EQ(stats[CacheHitStat::SSD_TOTAL], base_ssd_total + 1);

    ASSERT_TRUE(
        service_->Remove(key, TenantId::Default(), /*force=*/true).has_value());

    stats = metrics.calculate_cache_stats();
    EXPECT_EQ(stats[CacheHitStat::MEMORY_TOTAL], base_memory_total);
    EXPECT_EQ(stats[CacheHitStat::SSD_TOTAL], base_ssd_total);
}

TEST_F(MasterServiceSSDTest, EvictDiskReplica_NonExistentKeyReturnsError) {
    auto service_ = CreateMasterServiceWithSSDFeat("/mnt/ssd");

    UUID client_id = generate_uuid();
    auto evict_result = service_->EvictDiskReplica(
        client_id, "nonexistent_key", TenantId::Default(), ReplicaType::DISK);
    EXPECT_FALSE(evict_result.has_value());
    EXPECT_EQ(evict_result.error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST_F(MasterServiceSSDTest, EvictDiskReplica_InvalidReplicaTypeReturnsError) {
    auto service_ = CreateMasterServiceWithSSDFeat("/mnt/ssd");

    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 64;
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "test_segment";
    segment.base = buffer;
    segment.size = size;
    segment.te_endpoint = segment.name;
    UUID client_id = generate_uuid();

    auto mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    std::string key = "evict_invalid_type_key";
    auto put_result = service_->PutStart(client_id, key, TenantId::Default(),
                                         1024, {.replica_num = 1});
    ASSERT_TRUE(put_result.has_value());
    EXPECT_TRUE(
        service_
            ->PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    EXPECT_TRUE(
        service_->PutEnd(client_id, key, TenantId::Default(), ReplicaType::DISK)
            .has_value());

    // Attempting to evict with MEMORY type should fail
    auto evict_result = service_->EvictDiskReplica(
        client_id, key, TenantId::Default(), ReplicaType::MEMORY);
    EXPECT_FALSE(evict_result.has_value());
    EXPECT_EQ(evict_result.error(), ErrorCode::INVALID_PARAMS);
}

// `keep` unset leaves evict_disk_if_idle at its default.
std::unique_ptr<MasterService> CreateEvictIfIdleService(
    std::optional<bool> keep) {
    MasterServiceConfig config;
    config.enable_offload = true;
    config.default_kv_lease_ttl = 0;
    if (keep) config.evict_disk_if_idle = *keep;
    return std::make_unique<MasterService>(config);
}

bool HasLocalDiskReplica(MasterService& service, const std::string& key) {
    auto list = service.GetReplicaList(key, TenantId::Default());
    if (!list) return false;
    for (const auto& replica : list->replicas) {
        if (replica.is_local_disk_replica()) return true;
    }
    return false;
}

// BatchEvictDiskReplicaIfIdle: a group with a key read within the idle time
// asked is kept whole (with evict_disk_if_idle); keys the master does not
// have, or that are another client's, keep no group.
TEST_F(MasterServiceSSDTest, EvictIfIdleKeepsAGroupReadWithinTheIdleTime) {
    auto service = CreateEvictIfIdleService(/*keep=*/true);
    const UUID client = generate_uuid();
    const UUID other = generate_uuid();
    MountMemoryAndLocalDisk(*service, client, "if_idle_seg", 0x600000000);
    MountMemoryAndLocalDisk(*service, other, "if_idle_other", 0x700000000);
    for (const char* key : {"a1", "a2", "b1", "b2", "c1"}) {
        PutAndOffload(*service, client, key, 100, "if_idle_seg");
    }
    PutAndOffload(*service, other, "theirs", 100, "if_idle_other");
    std::this_thread::sleep_for(std::chrono::milliseconds(400));
    // b2 read now (any tier: the lease is renewed); "theirs" too, but it
    // is another client's.
    ASSERT_TRUE(service->ExistKey("b2", TenantId::Default()).value());
    ASSERT_TRUE(service->ExistKey("theirs", TenantId::Default()).value());
    auto& metrics = MasterMetricManager::instance();
    const int64_t kept0 = metrics.get_disk_evict_if_idle_groups("kept");
    const int64_t evicted0 = metrics.get_disk_evict_if_idle_groups("evicted");

    const auto response = service->BatchEvictDiskReplicaIfIdle(
        client, {"a1", "a2", "b1", "b2", "c1", "missing", "theirs"}, {2, 2, 3},
        /*min_idle_ms=*/200, TenantId::Default(), ReplicaType::LOCAL_DISK);
    ASSERT_EQ(response.results.size(), 7u);
    ASSERT_EQ(response.kept_idle_ms.size(), 3u);
    EXPECT_EQ(response.kept_idle_ms[0], -1);
    EXPECT_GE(response.kept_idle_ms[1], 0);
    EXPECT_LT(response.kept_idle_ms[1], 200);
    EXPECT_EQ(response.kept_idle_ms[2], -1);
    for (size_t i : {0, 1, 2, 3, 4}) {
        EXPECT_EQ(response.results[i], ErrorCode::OK) << i;
    }
    EXPECT_EQ(response.results[5], ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(response.results[6], ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_FALSE(HasLocalDiskReplica(*service, "a1"));
    EXPECT_FALSE(HasLocalDiskReplica(*service, "a2"));
    EXPECT_TRUE(HasLocalDiskReplica(*service, "b1"));
    EXPECT_TRUE(HasLocalDiskReplica(*service, "b2"));
    EXPECT_FALSE(HasLocalDiskReplica(*service, "c1"));
    EXPECT_TRUE(HasLocalDiskReplica(*service, "theirs"));
    EXPECT_EQ(metrics.get_disk_evict_if_idle_groups("kept") - kept0, 1);
    EXPECT_EQ(metrics.get_disk_evict_if_idle_groups("evicted") - evicted0, 2);
}

// On by default: a service whose config leaves evict_disk_if_idle alone
// keeps a group read within the idle time.
TEST_F(MasterServiceSSDTest, EvictIfIdleKeepsByDefault) {
    auto service = CreateEvictIfIdleService(/*keep=*/std::nullopt);
    const UUID client = generate_uuid();
    MountMemoryAndLocalDisk(*service, client, "if_idle_default", 0x600000000);
    for (const char* key : {"a1", "b1"}) {
        PutAndOffload(*service, client, key, 100, "if_idle_default");
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(400));
    ASSERT_TRUE(service->ExistKey("b1", TenantId::Default()).value());
    auto& metrics = MasterMetricManager::instance();
    const int64_t kept0 = metrics.get_disk_evict_if_idle_groups("kept");
    const int64_t would0 = metrics.get_disk_evict_if_idle_groups("would_keep");

    const auto response = service->BatchEvictDiskReplicaIfIdle(
        client, {"a1", "b1"}, {1, 1}, /*min_idle_ms=*/200, TenantId::Default(),
        ReplicaType::LOCAL_DISK);
    ASSERT_EQ(response.kept_idle_ms.size(), 2u);
    EXPECT_EQ(response.kept_idle_ms[0], -1);
    EXPECT_GE(response.kept_idle_ms[1], 0);
    EXPECT_FALSE(HasLocalDiskReplica(*service, "a1"));
    EXPECT_TRUE(HasLocalDiskReplica(*service, "b1"));
    EXPECT_EQ(metrics.get_disk_evict_if_idle_groups("kept") - kept0, 1);
    EXPECT_EQ(metrics.get_disk_evict_if_idle_groups("would_keep") - would0, 0);
}

// With evict_disk_if_idle off every group is evicted, and those it would
// have kept are counted.
TEST_F(MasterServiceSSDTest, EvictIfIdleOffEvictsAllAndCountsWhatItWouldKeep) {
    auto service = CreateEvictIfIdleService(/*keep=*/false);
    const UUID client = generate_uuid();
    MountMemoryAndLocalDisk(*service, client, "if_idle_off", 0x600000000);
    for (const char* key : {"a1", "b1"}) {
        PutAndOffload(*service, client, key, 100, "if_idle_off");
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(400));
    ASSERT_TRUE(service->ExistKey("b1", TenantId::Default()).value());
    auto& metrics = MasterMetricManager::instance();
    const int64_t would0 = metrics.get_disk_evict_if_idle_groups("would_keep");
    const int64_t evicted0 = metrics.get_disk_evict_if_idle_groups("evicted");
    const int64_t kept0 = metrics.get_disk_evict_if_idle_groups("kept");

    const auto response = service->BatchEvictDiskReplicaIfIdle(
        client, {"a1", "b1"}, {1, 1}, /*min_idle_ms=*/200, TenantId::Default(),
        ReplicaType::LOCAL_DISK);
    EXPECT_EQ(response.kept_idle_ms, (std::vector<int64_t>{-1, -1}));
    EXPECT_EQ(response.results,
              (std::vector<ErrorCode>{ErrorCode::OK, ErrorCode::OK}));
    EXPECT_FALSE(HasLocalDiskReplica(*service, "a1"));
    EXPECT_FALSE(HasLocalDiskReplica(*service, "b1"));
    EXPECT_EQ(metrics.get_disk_evict_if_idle_groups("would_keep") - would0, 1);
    EXPECT_EQ(metrics.get_disk_evict_if_idle_groups("evicted") - evicted0, 1);
    EXPECT_EQ(metrics.get_disk_evict_if_idle_groups("kept") - kept0, 0);
}

// Each key whose disk replica a client's eviction removes is one sample of
// how long it had been idle on any tier, whichever call removed it; keys not
// removed (unknown, another client's, kept) are none.
TEST_F(MasterServiceSSDTest, DiskEvictionRecordsEachRemovedKeysIdle) {
    auto service = CreateEvictIfIdleService(/*keep=*/true);
    const UUID client = generate_uuid();
    const UUID other = generate_uuid();
    MountMemoryAndLocalDisk(*service, client, "idle_seg", 0x600000000);
    MountMemoryAndLocalDisk(*service, other, "idle_other", 0x700000000);
    for (const char* key : {"k1", "k2", "k3", "k4", "hot"}) {
        PutAndOffload(*service, client, key, 100, "idle_seg");
    }
    PutAndOffload(*service, other, "theirs", 100, "idle_other");
    std::this_thread::sleep_for(std::chrono::milliseconds(400));
    ASSERT_TRUE(service->ExistKey("hot", TenantId::Default()).value());
    auto& metrics = MasterMetricManager::instance();
    const int64_t idle0 = metrics.get_disk_evicted_key_idle_count();
    const int64_t unknown0 = metrics.get_disk_evicted_keys_no_access_record();
    const auto idle = [&] {
        return metrics.get_disk_evicted_key_idle_count() - idle0;
    };

    auto results = service->BatchEvictDiskReplica(
        client, {"k1", "k2", "missing", "theirs"}, TenantId::Default(),
        ReplicaType::LOCAL_DISK);
    ASSERT_EQ(results.size(), 4u);
    EXPECT_TRUE(results[0].has_value());
    EXPECT_TRUE(results[1].has_value());
    EXPECT_EQ(idle(), 2);
    ASSERT_TRUE(service
                    ->EvictDiskReplica(client, "k3", TenantId::Default(),
                                       ReplicaType::LOCAL_DISK)
                    .has_value());
    EXPECT_EQ(idle(), 3);
    // "hot" is kept: not removed, no sample.
    const auto response = service->BatchEvictDiskReplicaIfIdle(
        client, {"k4", "hot"}, {1, 1}, /*min_idle_ms=*/200, TenantId::Default(),
        ReplicaType::LOCAL_DISK);
    ASSERT_EQ(response.kept_idle_ms.size(), 2u);
    EXPECT_EQ(response.kept_idle_ms[0], -1);
    EXPECT_GE(response.kept_idle_ms[1], 0);
    EXPECT_EQ(idle(), 4);
    // Every one of them had a lease: a known last access.
    EXPECT_EQ(metrics.get_disk_evicted_keys_no_access_record(), unknown0);
}

// An idle time of 0 keeps nothing, however recent; no keys is a probe; groups
// that do not add up, or another replica type, are refused.
TEST_F(MasterServiceSSDTest, EvictIfIdleBoundsAndBadRequests) {
    auto service = CreateEvictIfIdleService(/*keep=*/true);
    const UUID client = generate_uuid();
    MountMemoryAndLocalDisk(*service, client, "if_idle_bad", 0x600000000);
    PutAndOffload(*service, client, "fresh", 100, "if_idle_bad");
    ASSERT_TRUE(service->ExistKey("fresh", TenantId::Default()).value());

    auto probe = service->BatchEvictDiskReplicaIfIdle(
        client, {}, {}, 1000, TenantId::Default(), ReplicaType::LOCAL_DISK);
    EXPECT_TRUE(probe.results.empty());
    EXPECT_TRUE(probe.kept_idle_ms.empty());

    auto bad = service->BatchEvictDiskReplicaIfIdle(client, {"fresh"}, {2},
                                                    1000, TenantId::Default(),
                                                    ReplicaType::LOCAL_DISK);
    EXPECT_EQ(bad.results, (std::vector<ErrorCode>{ErrorCode::INVALID_PARAMS}));
    EXPECT_EQ(bad.kept_idle_ms, (std::vector<int64_t>{-1}));
    bad = service->BatchEvictDiskReplicaIfIdle(
        client, {"fresh"}, {1}, 1000, TenantId::Default(), ReplicaType::DISK);
    EXPECT_EQ(bad.results, (std::vector<ErrorCode>{ErrorCode::INVALID_PARAMS}));
    EXPECT_TRUE(HasLocalDiskReplica(*service, "fresh"));

    auto all = service->BatchEvictDiskReplicaIfIdle(
        client, {"fresh"}, {1}, /*min_idle_ms=*/0, TenantId::Default(),
        ReplicaType::LOCAL_DISK);
    EXPECT_EQ(all.kept_idle_ms, (std::vector<int64_t>{-1}));
    EXPECT_EQ(all.results, (std::vector<ErrorCode>{ErrorCode::OK}));
    EXPECT_FALSE(HasLocalDiskReplica(*service, "fresh"));
}

TEST_F(MasterServiceSSDTest, RemoveReleasesLocalDiskUsageTracking) {
    auto service = CreateSsdAwareOffloadService();
    UUID client1 = generate_uuid();
    UUID client2 = generate_uuid();
    const std::string segment1 = "ssd_remove_segment_1";
    const std::string segment2 = "ssd_remove_segment_2";
    MountMemoryAndLocalDisk(*service, client1, segment1, 0x400000000);
    MountMemoryAndLocalDisk(*service, client2, segment2, 0x500000000);

    PutAndOffload(*service, client1, "ssd_remove_released", 800, segment1);
    PutAndOffload(*service, client2, "ssd_remove_baseline", 100, segment2);

    ASSERT_TRUE(service->Remove("ssd_remove_released", TenantId::Default())
                    .has_value());

    ExpectNextAllocationOnSegment(*service, client1, "ssd_remove_probe",
                                  segment1);
}

TEST_F(MasterServiceSSDTest,
       BatchReplicaClearAllSegmentsReleasesLocalDiskUsageTracking) {
    auto service = CreateSsdAwareOffloadService();
    UUID client1 = generate_uuid();
    UUID client2 = generate_uuid();
    const std::string segment1 = "ssd_clear_segment_1";
    const std::string segment2 = "ssd_clear_segment_2";
    MountMemoryAndLocalDisk(*service, client1, segment1, 0x600000000);
    MountMemoryAndLocalDisk(*service, client2, segment2, 0x700000000);

    PutAndOffload(*service, client1, "ssd_clear_released", 800, segment1);
    PutAndOffload(*service, client2, "ssd_clear_baseline", 100, segment2);

    auto clear_result =
        service->BatchReplicaClear({"ssd_clear_released"}, client1, "");
    ASSERT_TRUE(clear_result.has_value());
    ASSERT_EQ(clear_result->size(), 1u);
    EXPECT_EQ((*clear_result)[0], "ssd_clear_released");

    ExpectNextAllocationOnSegment(*service, client1, "ssd_clear_probe",
                                  segment1);
}

// Test that after offloading more data to segment1, the next allocation prefers
// segment2 which has more SSD free space.
TEST_F(MasterServiceSSDTest, SsdFreeRatioFirstPrefersFresherSsdAfterOffload) {
    auto service = CreateSsdAwareOffloadService();
    UUID client1 = generate_uuid();
    UUID client2 = generate_uuid();
    const std::string segment1 = "ssd_fresher_seg_1";
    const std::string segment2 = "ssd_fresher_seg_2";
    // Each segment reports total SSD capacity = 1000 bytes
    MountMemoryAndLocalDisk(*service, client1, segment1, 0x800000000);
    MountMemoryAndLocalDisk(*service, client2, segment2, 0x900000000);

    // Offload 800 bytes to segment1 → ssd_used[seg1]=800, free=20%
    PutAndOffload(*service, client1, "ssd_fresher_heavy", 800, segment1);
    // Offload 100 bytes to segment2 → ssd_used[seg2]=100, free=90%
    PutAndOffload(*service, client2, "ssd_fresher_light", 100, segment2);

    // segment2 has higher SSD free ratio → allocation should prefer segment2
    ExpectNextAllocationOnSegment(*service, client2, "ssd_fresher_probe",
                                  segment2);
}

// Test that EvictDiskReplica decrements ssd_used_bytes so that the evicted
// segment becomes preferred again for the next allocation.
TEST_F(MasterServiceSSDTest, EvictDiskReplicaDecrementsLocalDiskUsageTracking) {
    auto service = CreateSsdAwareOffloadService();
    UUID client1 = generate_uuid();
    UUID client2 = generate_uuid();
    const std::string segment1 = "ssd_evict_dec_seg_1";
    const std::string segment2 = "ssd_evict_dec_seg_2";
    MountMemoryAndLocalDisk(*service, client1, segment1, 0xa00000000);
    MountMemoryAndLocalDisk(*service, client2, segment2, 0xb00000000);

    // Offload 800 bytes to segment1 → ssd_used[seg1]=800 (20% free)
    PutAndOffload(*service, client1, "ssd_evict_dec_heavy", 800, segment1);
    // Offload 100 bytes to segment2 → ssd_used[seg2]=100 (90% free)
    PutAndOffload(*service, client2, "ssd_evict_dec_light", 100, segment2);

    // segment2 has more SSD free space → should be preferred
    ExpectNextAllocationOnSegment(*service, client2, "ssd_evict_dec_probe1",
                                  segment2);

    // Evict the LOCAL_DISK replica of the heavy object from segment1.
    // NotifyOffloadSuccess creates a LOCAL_DISK replica (not DISK).
    // This decrements ssd_used[seg1] by 800 → ssd_used[seg1]=0 (100% free)
    auto evict_result =
        service->EvictDiskReplica(client1, "ssd_evict_dec_heavy",
                                  TenantId::Default(), ReplicaType::LOCAL_DISK);
    ASSERT_TRUE(evict_result.has_value());

    // After eviction: segment1 has 100% free, segment2 has 90% free
    // → segment1 should now be preferred
    ExpectNextAllocationOnSegment(*service, client1, "ssd_evict_dec_probe2",
                                  segment1);
}

// Evicting a LOCAL_DISK replica via EvictDiskReplica must decrement
// file_cache_nums_ even when the object still has a MEMORY replica (so
// accessor.Erase() does not run). Without SyncCacheTotalAccounting in the
// LOCAL_DISK eviction branch, the gauge would stay over-counted.
TEST_F(MasterServiceSSDTest, EvictDiskReplicaDecrementsFileCacheNums) {
    auto& metrics = MasterMetricManager::instance();
    auto service = CreateSsdAwareOffloadService();
    UUID client_id = generate_uuid();
    const std::string segment = "ssd_evict_cache_total_segment";
    MountMemoryAndLocalDisk(*service, client_id, segment, 0xc00000000);

    const int64_t baseline = metrics.get_file_cache_nums();
    const int64_t baseline_mem = metrics.get_mem_cache_nums();

    PutAndOffload(*service, client_id, "ssd_evict_cache_total_key", 128,
                  segment);

    // After offload: file_cache_nums_ increments by 1 (LOCAL_DISK replica),
    // mem_cache_nums_ also increments by 1 (MEMORY replica from PutEnd).
    EXPECT_EQ(metrics.get_file_cache_nums(), baseline + 1);
    EXPECT_EQ(metrics.get_mem_cache_nums(), baseline_mem + 1);

    auto evict_result =
        service->EvictDiskReplica(client_id, "ssd_evict_cache_total_key",
                                  TenantId::Default(), ReplicaType::LOCAL_DISK);
    ASSERT_TRUE(evict_result.has_value());

    // After evicting LOCAL_DISK: file_cache_nums_ returns to baseline,
    // mem_cache_nums_ unchanged (MEMORY replica still present).
    EXPECT_EQ(metrics.get_file_cache_nums(), baseline);
    EXPECT_EQ(metrics.get_mem_cache_nums(), baseline_mem + 1);
}

// Real-path performance comparison: MasterService PutStart throughput for
// three configurations:
//   (A) RANDOM, no offload        — baseline, original behavior
//   (B) RANDOM, with offload      — isolates disk-replica creation overhead
//   (C) SSD_FREE_RATIO_FIRST, with offload — adds SSD metrics lock + sorting
//
// Comparing A→B separates the cost of mounting LocalDisk segments.
// Comparing B→C isolates the pure SSD-ranking strategy overhead.
//
// Each round: PutStart → PutEnd(MEMORY) (timed) → Remove (not timed).
TEST_F(MasterServiceSSDTest,
       SsdFreeRatioFirstVsRandomMasterServicePerformance) {
    constexpr int kNumNodes = 32;
    constexpr size_t kSegmentSize = 8 * 1024 * 1024;  // 8 MiB each
    constexpr size_t kSliceSize = 512;  // 512 B – focus on strategy cost
    constexpr int kWarmupRounds = 50;
    constexpr int kBenchmarkRounds = 300;

    // Build a MasterService with kNumNodes segments. with_ssd=true also
    // mounts LocalDisk and reports varied SSD capacity per node.
    auto buildAndMount =
        [&](AllocationStrategyType strategy, bool with_ssd, size_t base_start,
            const std::string& tag) -> std::unique_ptr<MasterService> {
        MasterServiceConfig config;
        config.enable_offload = with_ssd;
        config.default_kv_lease_ttl = 10000;
        config.allocation_strategy_type = strategy;
        auto svc = std::make_unique<MasterService>(config);

        for (int i = 0; i < kNumNodes; i++) {
            UUID cid = generate_uuid();
            Segment seg;
            seg.id = generate_uuid();
            seg.name = "ms_perf_" + std::to_string(i) + "_" + tag;
            seg.base = base_start + static_cast<size_t>(i) * kSegmentSize;
            seg.size = kSegmentSize;
            seg.te_endpoint = seg.name;
            (void)svc->MountSegment(seg, cid);
            if (with_ssd) {
                (void)svc->MountLocalDiskSegment(cid, true);
                // Vary total SSD capacity so nodes have distinct free ratios
                (void)svc->ReportSsdCapacity(
                    cid, static_cast<int64_t>(1024 * 1024) * (i + 1));
            }
        }
        return svc;
    };

    // Measure kRounds of PutStart + PutEnd(MEMORY). Remove is called after
    // timing to free allocator space without inflating the measurement.
    auto runBenchmark = [&](MasterService& svc, const std::string& key_pfx,
                            int rounds) -> std::chrono::microseconds {
        const UUID writer = generate_uuid();
        ReplicateConfig cfg;
        cfg.replica_num = 1;
        std::chrono::microseconds total{0};

        for (int i = 0; i < rounds; i++) {
            const std::string key = key_pfx + std::to_string(i);
            auto t0 = std::chrono::steady_clock::now();
            (void)svc.PutStart(writer, key, TenantId::Default(), kSliceSize,
                               cfg);
            (void)svc.PutEnd(writer, key, TenantId::Default(),
                             ReplicaType::MEMORY);
            total += std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - t0);
            (void)svc.Remove(key, TenantId::Default(), /*force=*/true);
        }
        return total;
    };

    // (A) RANDOM, no offload – baseline
    auto svc_a = buildAndMount(AllocationStrategyType::RANDOM, false,
                               0xc00000000ULL, "A");
    (void)runBenchmark(*svc_a, "ms_A_wu_", kWarmupRounds);
    auto elapsed_a = runBenchmark(*svc_a, "ms_A_bm_", kBenchmarkRounds);

    // (B) RANDOM, with offload – quantify disk-replica overhead alone
    auto svc_b = buildAndMount(AllocationStrategyType::RANDOM, true,
                               0xd00000000ULL, "B");
    (void)runBenchmark(*svc_b, "ms_B_wu_", kWarmupRounds);
    auto elapsed_b = runBenchmark(*svc_b, "ms_B_bm_", kBenchmarkRounds);

    // (C) SSD_FREE_RATIO_FIRST, with offload – full new feature
    auto svc_c = buildAndMount(AllocationStrategyType::SSD_FREE_RATIO_FIRST,
                               true, 0xe00000000ULL, "C");
    (void)runBenchmark(*svc_c, "ms_C_wu_", kWarmupRounds);
    auto elapsed_c = runBenchmark(*svc_c, "ms_C_bm_", kBenchmarkRounds);

    auto us_per_op = [&](std::chrono::microseconds us) {
        return static_cast<double>(us.count()) / kBenchmarkRounds;
    };
    double ratio_b_a =
        static_cast<double>(elapsed_b.count()) / elapsed_a.count();
    double ratio_c_b =
        static_cast<double>(elapsed_c.count()) / elapsed_b.count();
    double ratio_c_a =
        static_cast<double>(elapsed_c.count()) / elapsed_a.count();

    std::cout
        << "\n=== MasterService Real-Path Performance (PutStart+PutEnd) ===\n"
        << "Nodes: " << kNumNodes << " | Slice: " << kSliceSize
        << " B | Rounds: " << kBenchmarkRounds << "\n\n"
        << "  (A) RANDOM, offload=OFF (baseline):         " << elapsed_a.count()
        << " us  |  " << std::fixed << std::setprecision(3)
        << us_per_op(elapsed_a) << " us/op\n"
        << "  (B) RANDOM, offload=ON  (disk replica cost):" << elapsed_b.count()
        << " us  |  " << us_per_op(elapsed_b) << " us/op  ["
        << std::setprecision(2) << ratio_b_a << "x vs A]\n"
        << "  (C) SSD_FREE_RATIO_FIRST, offload=ON:       " << elapsed_c.count()
        << " us  |  " << us_per_op(elapsed_c) << " us/op  [" << ratio_c_b
        << "x vs B]\n\n"
        << "  A→B  disk-replica overhead:   " << std::setprecision(1)
        << (ratio_b_a - 1.0) * 100.0 << "%\n"
        << "  B→C  SSD-ranking overhead:    " << (ratio_c_b - 1.0) * 100.0
        << "%\n"
        << "  A→C  total overhead vs origin:" << (ratio_c_a - 1.0) * 100.0
        << "%\n\n";
}

// A LOCAL_DISK segment used to leave the master only when its client expired,
// so a store that was shutting down stayed advertised as the owner of its
// offloaded keys for up to one client_ttl and readers were handed a peer that
// could no longer serve. These cover the operation that lets it deregister
// itself instead.

TEST_F(MasterServiceSSDTest, UnmountLocalDiskSegmentRequiresOffloadEnabled) {
    auto service = CreateMasterServiceWithSSDFeat("/mnt/ssd");

    auto result = service->UnmountLocalDiskSegment(generate_uuid());
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::UNABLE_OFFLOAD, result.error());
}

TEST_F(MasterServiceSSDTest, UnmountLocalDiskSegmentIsIdempotent) {
    auto service = CreateSsdAwareOffloadService();
    UUID client_id = generate_uuid();
    MountMemoryAndLocalDisk(*service, client_id, "ssd_unmount_idem_segment",
                            0xd00000000);

    ASSERT_TRUE(service->UnmountLocalDiskSegment(client_id).has_value());
    // A repeat finds nothing to do and still succeeds, the way
    // MountLocalDiskSegment reports an already-mounted segment as success.
    EXPECT_TRUE(service->UnmountLocalDiskSegment(client_id).has_value());
    // So does a client that never mounted one.
    EXPECT_TRUE(service->UnmountLocalDiskSegment(generate_uuid()).has_value());
}

TEST_F(MasterServiceSSDTest, UnmountLocalDiskSegmentStopsOffloadWork) {
    auto service = CreateSsdAwareOffloadService();
    UUID client_id = generate_uuid();
    MountMemoryAndLocalDisk(*service, client_id, "ssd_unmount_hb_segment",
                            0xe00000000);
    ASSERT_TRUE(service->OffloadObjectHeartbeat(client_id, true).has_value());

    ASSERT_TRUE(service->UnmountLocalDiskSegment(client_id).has_value());

    // The master hands this client no further offload work. The client reads
    // this as its cue to re-mount, which is why a draining store must latch
    // offloading off before calling.
    auto heartbeat = service->OffloadObjectHeartbeat(client_id, true);
    ASSERT_FALSE(heartbeat.has_value());
    EXPECT_EQ(ErrorCode::SEGMENT_NOT_FOUND, heartbeat.error());
}

TEST_F(MasterServiceSSDTest, UnmountLocalDiskSegmentDropsOnlyItsOwnReplicas) {
    auto service = CreateSsdAwareOffloadService();
    UUID leaving = generate_uuid();
    UUID staying = generate_uuid();
    const std::string leaving_segment = "ssd_unmount_leaving_segment";
    const std::string staying_segment = "ssd_unmount_staying_segment";
    MountMemoryAndLocalDisk(*service, leaving, leaving_segment, 0xf00000000);
    MountMemoryAndLocalDisk(*service, staying, staying_segment, 0x1000000000);

    PutAndOffload(*service, leaving, "ssd_unmount_leaving_key", 1024,
                  leaving_segment);
    PutAndOffload(*service, staying, "ssd_unmount_staying_key", 1024,
                  staying_segment);

    // Neither client has remounted, so neither is in the master's alive set.
    // That is the case that catches a deregistration which sweeps by liveness
    // instead of by owner: it would take the staying store's disk replicas with
    // it.
    ASSERT_TRUE(service->UnmountLocalDiskSegment(leaving).has_value());

    // The departing store is no longer advertised for its own key, while the
    // memory replica of that key is untouched.
    auto leaving_replicas =
        service->GetReplicaList("ssd_unmount_leaving_key", TenantId::Default());
    ASSERT_TRUE(leaving_replicas.has_value());
    ASSERT_EQ(1u, leaving_replicas.value().replicas.size());
    EXPECT_TRUE(leaving_replicas.value().replicas[0].is_memory_replica());

    // The other store keeps both of its replicas.
    auto staying_replicas =
        service->GetReplicaList("ssd_unmount_staying_key", TenantId::Default());
    ASSERT_TRUE(staying_replicas.has_value());
    EXPECT_EQ(2u, staying_replicas.value().replicas.size());
    bool staying_has_disk = false;
    for (const auto& replica : staying_replicas.value().replicas) {
        staying_has_disk |= replica.is_local_disk_replica();
    }
    EXPECT_TRUE(staying_has_disk);
}

TEST_F(MasterServiceSSDTest, UnmountLocalDiskSegmentKeepsReAdoptionWorking) {
    auto service = CreateSsdAwareOffloadService();
    UUID client_id = generate_uuid();
    const std::string segment = "ssd_unmount_readopt_segment";
    MountMemoryAndLocalDisk(*service, client_id, segment, 0x1100000000);

    // A key whose only replica is that disk, which is what a store's own files
    // look like to the master after it re-registers them.
    StorageObjectMetadata metadata;
    metadata.data_size = 1024;
    metadata.transport_endpoint = segment;
    OffloadTaskItem task{.tenant_id = TenantId::Default().value(),
                         .key = "ssd_unmount_disk_only_key",
                         .size = 1024};
    ASSERT_TRUE(service->NotifyOffloadSuccess(client_id, {task}, {metadata})
                    .has_value());
    ASSERT_TRUE(
        service
            ->GetReplicaList("ssd_unmount_disk_only_key", TenantId::Default())
            .has_value());

    ASSERT_TRUE(service->UnmountLocalDiskSegment(client_id).has_value());

    // Not readable from the call on, then erased by the sweep, the same as on
    // client expiry: the disk held its last replica. A read gets a clean miss
    // rather than a dead peer.
    EXPECT_FALSE(
        service
            ->GetReplicaList("ssd_unmount_disk_only_key", TenantId::Default())
            .has_value());

    // A store that comes back re-adopts its files, so deregistering costs a
    // restart nothing. Its mount waits for the sweep.
    ASSERT_TRUE(MountLocalDiskOnceSwept(*service, client_id));
    ASSERT_TRUE(service->NotifyOffloadSuccess(client_id, {task}, {metadata})
                    .has_value());
    auto restored = service->GetReplicaList("ssd_unmount_disk_only_key",
                                            TenantId::Default());
    ASSERT_TRUE(restored.has_value());
    ASSERT_EQ(1u, restored.value().replicas.size());
    EXPECT_TRUE(restored.value().replicas[0].is_local_disk_replica());
}

TEST_F(MasterServiceSSDTest, NotifyOffloadSuccessAfterUnmountIsRefused) {
    auto service = CreateSsdAwareOffloadService();
    UUID client_id = generate_uuid();
    const std::string segment = "ssd_gate_segment";
    MountMemoryAndLocalDisk(*service, client_id, segment, 0x1200000000);
    PutAndOffload(*service, client_id, "ssd_gate_key", 1024, segment);

    ASSERT_TRUE(service->UnmountLocalDiskSegment(client_id).has_value());

    // A registration that arrives after the deregistration -- an in-flight
    // rescan batch, or an offload completion racing the drain -- is refused,
    // so it cannot land after the sweep and leave the master advertising a
    // departed owner.
    StorageObjectMetadata metadata;
    metadata.data_size = 1024;
    metadata.transport_endpoint = segment;
    OffloadTaskItem swept_task{.tenant_id = TenantId::Default().value(),
                               .key = "ssd_gate_key",
                               .size = 1024};
    auto refused =
        service->NotifyOffloadSuccess(client_id, {swept_task}, {metadata});
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(ErrorCode::SEGMENT_NOT_FOUND, refused.error());

    // The swept key kept only its memory replica; the disk replica was not
    // re-created.
    auto replicas =
        service->GetReplicaList("ssd_gate_key", TenantId::Default());
    ASSERT_TRUE(replicas.has_value());
    ASSERT_EQ(1u, replicas.value().replicas.size());
    EXPECT_TRUE(replicas.value().replicas[0].is_memory_replica());

    // The orphan re-adoption path (a key the master has no metadata for) is
    // refused too, and the key is not created.
    OffloadTaskItem orphan_task{.tenant_id = TenantId::Default().value(),
                                .key = "ssd_gate_orphan_key",
                                .size = 1024};
    refused =
        service->NotifyOffloadSuccess(client_id, {orphan_task}, {metadata});
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(ErrorCode::SEGMENT_NOT_FOUND, refused.error());
    EXPECT_FALSE(
        service->GetReplicaList("ssd_gate_orphan_key", TenantId::Default())
            .has_value());
}

// Friended by MasterService: runs the two halves of UnmountLocalDiskSegment
// (deregistration, replica sweep) as separate steps, so a competing mount +
// register can be serialized between them -- the interleaving is pinned by
// construction instead of hoping a scheduler produces it. The helpers are
// members of this class because friendship does not extend to the
// TEST_F-generated subclasses.
class LocalDiskUnmountInterleavingTest : public MasterServiceSSDTest {
   protected:
    static void DeregisterHalf(MasterService& service, const UUID& client_id) {
        std::unique_lock<std::shared_mutex> snapshot_lock(
            service.snapshot_mutex_);
        service.local_ssd_manager_.UnregisterClient(client_id);
    }

    static void SweepHalf(MasterService& service, const UUID& client_id) {
        service.ClearLocalDiskHandlesOwnedBy(client_id);
    }
};

TEST_F(LocalDiskUnmountInterleavingTest,
       MountAndRegisterBetweenRemovalAndSweepSurvives) {
    auto service = CreateSsdAwareOffloadService();
    UUID leaving = generate_uuid();
    UUID late = generate_uuid();
    const std::string leaving_segment = "ssd_interleave_leaving_segment";
    const std::string late_segment = "ssd_interleave_late_segment";
    MountMemoryAndLocalDisk(*service, leaving, leaving_segment, 0x1300000000);
    PutAndOffload(*service, leaving, "ssd_interleave_leaving_key", 1024,
                  leaving_segment);

    // First half of UnmountLocalDiskSegment(leaving): the client is
    // deregistered; the sweep has not run.
    DeregisterHalf(*service, leaving);

    // The interleaving under test: another store mounts and registers a
    // replica before the sweep reaches its shard. Whether the client monitor
    // has admitted `late` to the alive set yet does not matter to an
    // owner-targeted sweep -- while a liveness-complement sweep taken before
    // this mount would classify the replica stale and erase it, and with it
    // the key, since this disk replica is the key's only one.
    MountMemoryAndLocalDisk(*service, late, late_segment, 0x1400000000);
    StorageObjectMetadata late_metadata;
    late_metadata.data_size = 1024;
    late_metadata.transport_endpoint = late_segment;
    OffloadTaskItem late_task{.tenant_id = TenantId::Default().value(),
                              .key = "ssd_interleave_late_key",
                              .size = 1024};
    ASSERT_TRUE(
        service->NotifyOffloadSuccess(late, {late_task}, {late_metadata})
            .has_value());

    // Second half: the sweep.
    SweepHalf(*service, leaving);

    // The leaving owner's disk replica is gone (the memory replica stays)...
    auto leaving_replicas = service->GetReplicaList(
        "ssd_interleave_leaving_key", TenantId::Default());
    ASSERT_TRUE(leaving_replicas.has_value());
    ASSERT_EQ(1u, leaving_replicas.value().replicas.size());
    EXPECT_TRUE(leaving_replicas.value().replicas[0].is_memory_replica());

    // ...while the late mounter's registration survived the sweep.
    auto late_replicas =
        service->GetReplicaList("ssd_interleave_late_key", TenantId::Default());
    ASSERT_TRUE(late_replicas.has_value());
    ASSERT_EQ(1u, late_replicas.value().replicas.size());
    EXPECT_TRUE(late_replicas.value().replicas[0].is_local_disk_replica());
}

// The LOCAL_DISK replicas of a client leave with that client (its expiry or
// UnmountLocalDiskSegment), never with an unmount of another segment, and an
// expiry sweep takes only the expired clients' replicas. Before, both sweeps
// also took the replicas of every client not in the master's alive set,
// which a live client is not between its mount and its first remount: a new
// client, or a restarted one re-registering its disk under a new id.
class LocalDiskOwnershipSweepTest : public MasterServiceSSDTest {
   protected:
    static Segment MountMemoryAndDisk(MasterService& service,
                                      const UUID& client_id,
                                      const std::string& name, size_t base) {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = name;
        segment.base = base;
        segment.size = 64 * 1024 * 1024;
        segment.te_endpoint = name;
        EXPECT_TRUE(service.MountSegment(segment, client_id).has_value());
        EXPECT_TRUE(service.MountLocalDiskSegment(client_id, true).has_value());
        EXPECT_TRUE(service.ReportSsdCapacity(client_id, 1 << 20).has_value());
        return segment;
    }

    static void PutOn(MasterService& service, const UUID& client_id,
                      const std::string& key, const std::string& segment) {
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {segment};
        ASSERT_TRUE(
            service.PutStart(client_id, key, TenantId::Default(), 1024, config)
                .has_value());
        ASSERT_TRUE(service
                        .PutEnd(client_id, key, TenantId::Default(),
                                ReplicaType::MEMORY)
                        .has_value());
    }

    static void OffloadTo(MasterService& service, const UUID& owner,
                          const std::string& key, const std::string& endpoint) {
        StorageObjectMetadata metadata;
        metadata.data_size = 1024;
        metadata.transport_endpoint = endpoint;
        OffloadTaskItem task{
            .tenant_id = TenantId::Default().value(), .key = key, .size = 1024};
        ASSERT_TRUE(service.NotifyOffloadSuccess(owner, {task}, {metadata})
                        .has_value());
    }

    // -- the sweep an unmount leaves to the eviction thread --

    static bool WaitForUnmountCleanup(MasterService& service) {
        return service.WaitForUnmountCleanupForTesting(
            std::chrono::seconds(15));
    }

    static void PauseUnmountCleanup(MasterService& service, bool paused) {
        service.unmount_cleanup_paused_for_testing_.store(paused);
        if (paused) {
            // Let an eviction loop that read the flag before it was set get
            // past its step.
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }

    static bool LocalDiskBeingCleanedUp(MasterService& service,
                                        const UUID& owner) {
        return service.IsLocalDiskBeingCleanedUp(owner);
    }

    // Pings `clients` every 100 ms until destroyed, as live clients do. A
    // client added on the way pings from then on, as one that recovered.
    class Pinger {
       public:
        Pinger(MasterService& service, std::vector<UUID> clients)
            : service_(service), clients_(std::move(clients)) {
            thread_ = std::thread([this] {
                while (running_.load()) {
                    std::vector<UUID> clients;
                    {
                        std::lock_guard<std::mutex> lock(mutex_);
                        clients = clients_;
                    }
                    for (const auto& client : clients) {
                        (void)service_.Ping(client);
                    }
                    std::this_thread::sleep_for(std::chrono::milliseconds(100));
                }
            });
        }
        ~Pinger() {
            running_.store(false);
            thread_.join();
        }
        void Add(const UUID& client) {
            std::lock_guard<std::mutex> lock(mutex_);
            clients_.push_back(client);
        }

       private:
        MasterService& service_;
        std::mutex mutex_;
        std::vector<UUID> clients_;
        std::atomic<bool> running_{true};
        std::thread thread_;
    };

    using ExpiryStep = MasterService::ClientExpiryStep;

    // Runs `action` on another thread at `step` of the next client expiry,
    // while the monitor thread waits: the monitor thread holds the snapshot
    // lock then, which the action's RPCs take too. Sets `swept` once that
    // expiry's sweep is done.
    static void AtExpiryStep(MasterService& service, ExpiryStep step,
                             std::function<void()> action,
                             std::atomic<bool>& swept) {
        service.client_expiry_observer_for_testing_ =
            [step, action = std::move(action), &swept,
             fired = false](ExpiryStep at) mutable {
                if (at == step && !fired) {
                    fired = true;
                    std::async(std::launch::async, action).get();
                }
                if (at == ExpiryStep::kSwept && fired) {
                    swept.store(true);
                }
            };
    }

    static void WaitFor(const std::atomic<bool>& flag) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(15);
        while (!flag.load() && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }

    // The local disk of an expiring client is unregistered and swept at its
    // TTL (--client_delist_s=0: delisted at client_ttl, client-state.md
    // 3.3), not kept.
    static MasterServiceConfig ExpiringConfig() {
        MasterServiceConfig config;
        config.enable_offload = true;
        config.default_kv_lease_ttl = 0;
        config.client_live_ttl_sec = 1;
        config.client_delist_s = 0;
        return config;
    }

    static bool LocalDiskRegistered(MasterService& service,
                                    const UUID& client_id) {
        return service.local_ssd_manager_.GetUsage(client_id).has_value();
    }

    static int64_t LocalDiskUsedBytes(MasterService& service,
                                      const UUID& client_id) {
        auto usage = service.local_ssd_manager_.GetUsage(client_id);
        return usage.has_value() ? usage->used_bytes : -1;
    }

    // -- requests that carry their keys (NotifyOffloadSuccess,
    // BatchEvictDiskReplica), processed on the eviction thread --

    static void PauseKeyedRequests(MasterService& service, bool paused) {
        service.keyed_requests_paused_for_testing_.store(paused);
        if (paused) {
            // Let an eviction loop that read the flag before it was set get
            // past its step (a no-op while nothing is queued).
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }

    static size_t PendingKeyedRequests(MasterService& service) {
        return service.keyed_requests_in_progress_.load();
    }

    // Set before queuing requests.
    static void SetKeyedRequestDeadline(MasterService& service,
                                        std::chrono::milliseconds deadline) {
        service.keyed_request_start_deadline_ = deadline;
    }

    // How long a client waits for a request, and a fixed time per key for
    // the estimate of a large eviction (the best rate).
    static void SetKeyedRequestTimingForTesting(
        MasterService& service, std::chrono::milliseconds client_wait,
        std::chrono::nanoseconds cost_per_key) {
        std::lock_guard<std::mutex> lock(service.keyed_process_mutex_);
        service.keyed_client_wait_ = client_wait;
        service.keyed_evict_cost_per_key_ = cost_per_key;
        service.keyed_evict_cost_fixed_for_testing_ = true;
    }

    using Results = std::vector<tl::expected<void, ErrorCode>>;

    // BatchEvictDiskReplicaAsync, its answer in a future.
    static std::future<Results> EvictAsync(MasterService& service,
                                           const UUID& owner,
                                           std::vector<std::string> keys) {
        auto promise = std::make_shared<std::promise<Results>>();
        auto future = promise->get_future();
        service.BatchEvictDiskReplicaAsync(
            owner, std::move(keys), TenantId::Default(),
            ReplicaType::LOCAL_DISK, [promise](Results results) {
                promise->set_value(std::move(results));
            });
        return future;
    }

    // NotifyOffloadSuccessAsync for `key` on `owner`'s disk, its answer in a
    // future.
    static std::future<tl::expected<void, ErrorCode>> RegisterAsync(
        MasterService& service, const UUID& owner, const std::string& key,
        const std::string& endpoint) {
        StorageObjectMetadata metadata;
        metadata.data_size = 1024;
        metadata.transport_endpoint = endpoint;
        OffloadTaskItem task{
            .tenant_id = TenantId::Default().value(), .key = key, .size = 1024};
        auto promise =
            std::make_shared<std::promise<tl::expected<void, ErrorCode>>>();
        auto future = promise->get_future();
        service.NotifyOffloadSuccessAsync(
            owner, {task}, {metadata},
            [promise](tl::expected<void, ErrorCode> result) {
                promise->set_value(std::move(result));
            });
        return future;
    }

    template <typename T>
    static bool Answered(std::future<T>& future,
                         std::chrono::milliseconds within) {
        return future.wait_for(within) == std::future_status::ready;
    }

    // NotifyOffloadSuccessAsync for `key` on `owner`'s disk; `on_answer` runs
    // where the request is answered (the eviction thread).
    static void RegisterThen(
        MasterService& service, const UUID& owner, const std::string& key,
        std::function<void(tl::expected<void, ErrorCode>)> on_answer) {
        StorageObjectMetadata metadata;
        metadata.data_size = 1024;
        metadata.transport_endpoint = "disk-endpoint";
        OffloadTaskItem task{
            .tenant_id = TenantId::Default().value(), .key = key, .size = 1024};
        service.NotifyOffloadSuccessAsync(owner, {task}, {metadata},
                                          std::move(on_answer));
    }

    // Runs `observer` on the eviction thread after each shard of an unmount
    // sweep and each batch of a memory eviction task (nullptr: none).
    static void ObserveScanUnits(MasterService& service,
                                 std::function<void()> observer) {
        service.SetScanUnitObserverForTesting(std::move(observer));
    }

    static constexpr int64_t kShardCount =
        static_cast<int64_t>(MasterService::kNumShards);

    // Runs `observer` at each step of the next client expiries, on the
    // thread that reaches it (kSwept: the eviction thread, holding no lock).
    // Set it before the clients it observes mount.
    static void OnClientExpiry(MasterService& service,
                               std::function<void(ExpiryStep)> observer) {
        service.client_expiry_observer_for_testing_ = std::move(observer);
    }

    static bool OnEvictionThread(MasterService& service) {
        return std::this_thread::get_id() == service.eviction_thread_id_.load();
    }

    // Calls `fn` with the accessor of `key`, under the locks a request takes.
    template <typename Fn>
    static void WithObject(MasterService& service, const std::string& key,
                           Fn&& fn) {
        std::shared_lock<std::shared_mutex> snapshot_lock(
            service.snapshot_mutex_);
        MasterService::MetadataAccessorRW accessor(
            &service,
            service.MakeObjectIdentityForRequest(key, TenantId::Default()));
        fn(accessor);
    }

    // Whether the master queued an offload of `key` that has not completed.
    static bool HasOffloadTask(MasterService& service, const std::string& key) {
        bool has_task = false;
        WithObject(service, key, [&](auto& accessor) {
            has_task = accessor.Exists() &&
                       accessor.GetTenantState().offloading_tasks.contains(key);
        });
        return has_task;
    }

    // Reference count of `key`'s memory replica, -1 if it has none.
    static int MemoryReplicaRefcount(MasterService& service,
                                     const std::string& key) {
        int refcount = -1;
        WithObject(service, key, [&](auto& accessor) {
            if (!accessor.Exists()) {
                return;
            }
            accessor.Get().VisitReplicas(
                [](const Replica& replica) {
                    return replica.is_memory_replica();
                },
                [&](const Replica& replica) {
                    refcount = static_cast<int>(replica.get_refcnt());
                });
        });
        return refcount;
    }

    // Adds `owner`'s LOCAL_DISK replica to `key` the way a registration
    // does, but leaves the key's offload task alone: a NotifyOffloadSuccess
    // of the key would take itself for the offload's completion.
    static void AddDiskReplicaBesideTheOffload(MasterService& service,
                                               const std::string& key,
                                               const UUID& owner,
                                               const std::string& endpoint) {
        WithObject(service, key, [&](auto& accessor) {
            ASSERT_TRUE(accessor.Exists());
            service.RegisterLocalDiskReplicaLocked(
                accessor.GetTenantState(), TenantId::Default(), key,
                accessor.Get(), accessor.GetShard(), owner,
                Replica(owner, 1024, endpoint, ReplicaStatus::COMPLETE));
        });
    }

    static bool WaitUntil(const std::function<bool()>& done) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(30);
        while (!done()) {
            if (std::chrono::steady_clock::now() >= deadline) {
                return false;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        return true;
    }

    // Offloading on, a client that stays alive for the whole test.
    static std::unique_ptr<MasterService> CreateDiskEvictionService() {
        MasterServiceConfig config;
        config.enable_offload = true;
        config.default_kv_lease_ttl = 0;
        config.client_live_ttl_sec = 3600;
        return std::make_unique<MasterService>(config);
    }

    // `count` keys "<prefix><i>" held only on `owner`'s disk.
    static std::vector<std::string> OffloadKeys(MasterService& service,
                                                const UUID& owner,
                                                const std::string& prefix,
                                                size_t count) {
        std::vector<std::string> keys;
        keys.reserve(count);
        for (size_t i = 0; i < count; ++i) {
            keys.push_back(prefix + std::to_string(i));
            OffloadTo(service, owner, keys.back(), "disk-endpoint");
        }
        return keys;
    }

    static size_t CountWithDiskReplica(MasterService& service,
                                       const std::vector<std::string>& keys) {
        size_t count = 0;
        for (const auto& key : keys) {
            for (const auto& replica : Replicas(service, key)) {
                if (replica.rfind("disk:", 0) == 0) {
                    ++count;
                    break;
                }
            }
        }
        return count;
    }

    // Objects with a completed LOCAL_DISK replica, summed over the shards.
    static long DiskObjectCount(MasterService& service) {
        long count = 0;
        for (size_t i = 0; i < MasterService::kNumShards; ++i) {
            MasterService::MetadataShardAccessorRO shard(&service, i);
            count += shard->disk_object_count;
        }
        return count;
    }

    // The replicas of `key`: memory ones by segment endpoint, local disk ones
    // as "disk:<owner>".
    static std::multiset<std::string> Replicas(MasterService& service,
                                               const std::string& key) {
        std::multiset<std::string> replicas;
        auto list = service.GetReplicaList(key, TenantId::Default());
        if (!list.has_value()) {
            return replicas;
        }
        for (const auto& replica : list->replicas) {
            if (replica.is_memory_replica()) {
                replicas.insert(replica.get_memory_descriptor()
                                    .buffer_descriptor.transport_endpoint_);
            } else if (replica.is_local_disk_replica()) {
                replicas.insert(
                    "disk:" +
                    UuidToString(
                        replica.get_local_disk_descriptor().client_id));
            }
        }
        return replicas;
    }
};

TEST_F(LocalDiskOwnershipSweepTest, UnmountSegmentKeepsEveryLocalDiskReplica) {
    auto service = CreateSsdAwareOffloadService();
    const UUID leaving = generate_uuid();
    const UUID staying = generate_uuid();
    // Neither client has remounted: neither is in the alive set.
    const Segment leaving_segment =
        MountMemoryAndDisk(*service, leaving, "sweep_leaving", 0x1500000000);
    MountMemoryAndDisk(*service, staying, "sweep_staying", 0x1600000000);
    PutOn(*service, leaving, "on_leaving", "sweep_leaving");
    OffloadTo(*service, staying, "on_leaving", "sweep_staying");
    PutOn(*service, staying, "on_staying", "sweep_staying");
    OffloadTo(*service, leaving, "on_staying", "sweep_leaving");

    ASSERT_TRUE(
        service->UnmountSegment(leaving_segment.id, leaving).has_value());
    ASSERT_TRUE(WaitForUnmountCleanup(*service));

    // The memory replica on the unmounted segment goes; every local disk
    // replica stays, the unmounting client's own one too.
    const std::string staying_disk = "disk:" + UuidToString(staying);
    const std::string leaving_disk = "disk:" + UuidToString(leaving);
    EXPECT_EQ(Replicas(*service, "on_leaving"),
              (std::multiset<std::string>{staying_disk}));
    EXPECT_EQ(Replicas(*service, "on_staying"),
              (std::multiset<std::string>{"sweep_staying", leaving_disk}));
}

TEST_F(LocalDiskOwnershipSweepTest, ExpiryKeepsLocalDiskReplicasOfLiveClients) {
    auto service = std::make_unique<MasterService>(ExpiringConfig());
    // `old_client` stops pinging and expires; `new_client` pings but never
    // remounts, as a restarted client still re-registering its disk.
    const UUID old_client = generate_uuid();
    const UUID new_client = generate_uuid();
    MountMemoryAndDisk(*service, old_client, "expiry_old", 0x1700000000);
    MountMemoryAndDisk(*service, new_client, "expiry_new", 0x1800000000);
    PutOn(*service, old_client, "old_only", "expiry_old");
    OffloadTo(*service, old_client, "old_only", "expiry_old");
    PutOn(*service, old_client, "shared", "expiry_old");
    OffloadTo(*service, new_client, "shared", "expiry_new");
    PutOn(*service, new_client, "new_only", "expiry_new");
    OffloadTo(*service, new_client, "new_only", "expiry_new");

    std::atomic<bool> pinging{true};
    std::thread pinger([&] {
        while (pinging.load()) {
            (void)service->Ping(new_client);
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (!Replicas(*service, "old_only").empty() &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    pinging.store(false);
    pinger.join();

    // The expired client's replicas, memory and disk, are gone...
    EXPECT_TRUE(Replicas(*service, "old_only").empty());
    EXPECT_FALSE(LocalDiskRegistered(*service, old_client));
    EXPECT_TRUE(LocalDiskRegistered(*service, new_client));
    // ...and the live client's disk replicas survived its sweep.
    const std::string new_disk = "disk:" + UuidToString(new_client);
    EXPECT_EQ(Replicas(*service, "shared"),
              (std::multiset<std::string>{new_disk}));
    EXPECT_EQ(Replicas(*service, "new_only"),
              (std::multiset<std::string>{"expiry_new", new_disk}));
}

// A mc-client restarted under a new client_id registers the files already on
// its disk again while the master still has them under the old id. An object
// keeps one LOCAL_DISK replica per host, and the restarted process is on the
// same host (same IP, a new port): the new registration replaces the old one,
// so the keys survive the old id's expiry. Before, a key that had any
// LOCAL_DISK replica was taken as already registered, the new id got nothing,
// and the expiry of the old id dropped every key held only on that disk
// (e.g., ~145 M of 175 M keys during a rolling restart).
TEST_F(LocalDiskOwnershipSweepTest, RestartedClientReplacesItsOldDiskReplicas) {
    auto service = std::make_unique<MasterService>(ExpiringConfig());
    const UUID old_id = generate_uuid();
    const UUID new_id = generate_uuid();
    MountMemoryAndDisk(*service, old_id, "restart_old", 0x1d00000000);
    // Only on disk, as once the memory copy is evicted: the rescan of a key
    // the master does not hold creates it.
    OffloadTo(*service, old_id, "disk_only", "10.0.0.1:17813");
    PutOn(*service, old_id, "memory_and_disk", "restart_old");
    OffloadTo(*service, old_id, "memory_and_disk", "10.0.0.1:17813");
    ASSERT_EQ(LocalDiskUsedBytes(*service, old_id), 2048);
    ASSERT_EQ(DiskObjectCount(*service), 2);

    MountMemoryAndDisk(*service, new_id, "restart_new", 0x1e00000000);
    OffloadTo(*service, new_id, "disk_only", "10.0.0.1:17814");
    OffloadTo(*service, new_id, "memory_and_disk", "10.0.0.1:17814");
    // Registering again under the same id keeps the replica, adds none.
    OffloadTo(*service, new_id, "disk_only", "10.0.0.1:17814");

    const std::string new_disk = "disk:" + UuidToString(new_id);
    EXPECT_EQ(Replicas(*service, "disk_only"),
              (std::multiset<std::string>{new_disk}));
    EXPECT_EQ(Replicas(*service, "memory_and_disk"),
              (std::multiset<std::string>{"restart_old", new_disk}));
    // The usage moved with the replicas; the disk object count is unchanged.
    EXPECT_EQ(LocalDiskUsedBytes(*service, old_id), 0);
    EXPECT_EQ(LocalDiskUsedBytes(*service, new_id), 2048);
    EXPECT_EQ(DiskObjectCount(*service), 2);

    // The old id stops pinging and expires; the new one stays alive.
    std::atomic<bool> pinging{true};
    std::thread pinger([&] {
        while (pinging.load()) {
            (void)service->Ping(new_id);
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (Replicas(*service, "memory_and_disk").count("restart_old") > 0 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    pinging.store(false);
    pinger.join();

    EXPECT_FALSE(LocalDiskRegistered(*service, old_id));
    EXPECT_EQ(Replicas(*service, "disk_only"),
              (std::multiset<std::string>{new_disk}));
    EXPECT_EQ(Replicas(*service, "memory_and_disk"),
              (std::multiset<std::string>{new_disk}));
    EXPECT_EQ(DiskObjectCount(*service), 2);
}

// A client that registers a key it already holds (a rescan batch that is
// retried, an offload that completes twice) keeps its replica as it is: still
// one replica, the same endpoint and size, the same usage and disk object
// count. The endpoints are long enough to live on the heap, as production
// endpoints do. The P0-A code copied the new endpoint through references into
// destroyed temporaries (GCC: -Wdangling-reference): it wrote into freed
// memory, or freed it a second time when the new endpoint was longer.
TEST_F(LocalDiskOwnershipSweepTest, RegisteringAKeyAgainKeepsTheReplica) {
    auto service = CreateSsdAwareOffloadService();
    const UUID owner = generate_uuid();
    MountMemoryAndDisk(*service, owner, "registered_again", 0x2500000000);
    const std::string endpoint = "10.120.33.14:17813/registered-first";
    const auto register_key = [&](const std::string& at, int64_t size) {
        StorageObjectMetadata metadata;
        metadata.data_size = size;
        metadata.transport_endpoint = at;
        OffloadTaskItem task{.tenant_id = TenantId::Default().value(),
                             .key = "again",
                             .size = size};
        return service->NotifyOffloadSuccess(owner, {task}, {metadata})
            .has_value();
    };
    ASSERT_TRUE(register_key(endpoint, 1024));
    ASSERT_EQ(LocalDiskUsedBytes(*service, owner), 1024);
    ASSERT_EQ(DiskObjectCount(*service), 1);

    ASSERT_TRUE(register_key(endpoint, 1024));
    ASSERT_TRUE(register_key(
        "10.120.33.14:17813/registered-second-with-a-longer-name", 4096));

    const auto list = service->GetReplicaList("again", TenantId::Default());
    ASSERT_TRUE(list.has_value());
    ASSERT_EQ(list->replicas.size(), 1u);
    ASSERT_TRUE(list->replicas[0].is_local_disk_replica());
    const auto& disk = list->replicas[0].get_local_disk_descriptor();
    EXPECT_EQ(disk.client_id, owner);
    EXPECT_EQ(disk.transport_endpoint, endpoint);
    EXPECT_EQ(disk.object_size, 1024u);
    EXPECT_EQ(LocalDiskUsedBytes(*service, owner), 1024);
    EXPECT_EQ(DiskObjectCount(*service), 1);
}

// BatchEvictDiskReplica answers once the eviction thread has removed the
// replicas: the client deletes its files on the answer. Before (f9b81e47) the
// master answered as soon as the keys were queued, while it still listed
// them; before that the handler removed every key itself, holding a master
// I/O thread for seconds to tens of seconds per watermark eviction (about
// 500 K keys).
TEST_F(LocalDiskOwnershipSweepTest, BatchEvictDiskReplicaAnswersOnceRemoved) {
    auto service = CreateDiskEvictionService();
    const UUID owner = generate_uuid();
    MountMemoryAndDisk(*service, owner, "batch_evict", 0x1f00000000);
    ASSERT_TRUE(service->ReportSsdCapacity(owner, 1LL << 40).has_value());
    constexpr size_t kKeys = 20000;
    const auto keys = OffloadKeys(*service, owner, "batch_evict_", kKeys);
    ASSERT_EQ(DiskObjectCount(*service), static_cast<long>(kKeys));

    const auto results = service->BatchEvictDiskReplica(
        owner, keys, TenantId::Default(), ReplicaType::LOCAL_DISK);
    ASSERT_EQ(results.size(), kKeys);
    for (const auto& result : results) {
        ASSERT_TRUE(result.has_value()) << toString(result.error());
    }
    EXPECT_EQ(CountWithDiskReplica(*service, keys), 0u);
    EXPECT_EQ(DiskObjectCount(*service), 0);
    EXPECT_EQ(LocalDiskUsedBytes(*service, owner), 0);
}

// A request that carries its keys waits unanswered while the eviction thread
// does not get to it, and is answered once processed, with what the
// synchronous call returns.
TEST_F(LocalDiskOwnershipSweepTest, QueuedRequestsAreAnsweredOnceProcessed) {
    auto service = CreateDiskEvictionService();
    const UUID owner = generate_uuid();
    MountMemoryAndDisk(*service, owner, "keyed_queue", 0x2000000000);
    const auto evicted = OffloadKeys(*service, owner, "keyed_evicted_", 8);

    PauseKeyedRequests(*service, true);
    auto registered =
        RegisterAsync(*service, owner, "keyed_registered", "keyed_queue");
    auto eviction = EvictAsync(*service, owner, evicted);
    EXPECT_FALSE(Answered(registered, std::chrono::milliseconds(200)));
    EXPECT_FALSE(Answered(eviction, std::chrono::milliseconds(0)));
    EXPECT_EQ(PendingKeyedRequests(*service), 2u);
    EXPECT_TRUE(Replicas(*service, "keyed_registered").empty());
    EXPECT_EQ(CountWithDiskReplica(*service, evicted), evicted.size());

    PauseKeyedRequests(*service, false);
    ASSERT_TRUE(Answered(registered, std::chrono::seconds(10)));
    ASSERT_TRUE(Answered(eviction, std::chrono::seconds(10)));
    EXPECT_TRUE(registered.get().has_value());
    for (const auto& result : eviction.get()) {
        EXPECT_TRUE(result.has_value());
    }
    EXPECT_EQ(PendingKeyedRequests(*service), 0u);
    const std::string owner_disk = "disk:" + UuidToString(owner);
    EXPECT_EQ(Replicas(*service, "keyed_registered"),
              (std::multiset<std::string>{owner_disk}));
    EXPECT_EQ(CountWithDiskReplica(*service, evicted), 0u);
}

// A remount goes ahead of the requests queued before it, as it did on its
// I/O thread: behind registrations it waited 1-3 s in the 11-09 scale run,
// and up to 9.6 s during a checkpoint. An unmount keeps its place: ahead of
// its client's registrations it would leave them pointing at an unmounted
// disk.
TEST_F(LocalDiskOwnershipSweepTest, RemountGoesAheadOfQueuedRequests) {
    auto service = CreateDiskEvictionService();
    const UUID owner = generate_uuid();
    MountMemoryAndDisk(*service, owner, "keyed_urgent", 0x2200000000);

    PauseKeyedRequests(*service, true);
    constexpr size_t kRegistrations = 8;
    std::vector<std::future<tl::expected<void, ErrorCode>>> registered;
    for (size_t i = 0; i < kRegistrations; ++i) {
        registered.push_back(RegisterAsync(*service, owner,
                                           "keyed_urgent_" + std::to_string(i),
                                           "keyed_urgent"));
    }
    // Requests still queued when each is answered.
    std::promise<size_t> remount_answered;
    auto pending_at_remount = remount_answered.get_future();
    service->ReMountSegmentAsync(
        {}, owner, [&](tl::expected<void, ErrorCode> result) {
            EXPECT_TRUE(result.has_value());
            remount_answered.set_value(PendingKeyedRequests(*service));
        });
    std::promise<size_t> unmount_answered;
    auto pending_at_unmount = unmount_answered.get_future();
    service->UnmountLocalDiskSegmentAsync(
        owner, [&](tl::expected<void, ErrorCode> result) {
            EXPECT_TRUE(result.has_value());
            unmount_answered.set_value(PendingKeyedRequests(*service));
        });
    EXPECT_EQ(PendingKeyedRequests(*service), kRegistrations + 2);
    PauseKeyedRequests(*service, false);

    ASSERT_TRUE(Answered(pending_at_remount, std::chrono::seconds(10)));
    ASSERT_TRUE(Answered(pending_at_unmount, std::chrono::seconds(10)));
    // A call answers as it runs, still counted. The remount first: the
    // registrations and the unmount still queued; the unmount last.
    EXPECT_EQ(pending_at_remount.get(), 1 + kRegistrations + 1);
    EXPECT_EQ(pending_at_unmount.get(), 1u);
    for (auto& future : registered) {
        ASSERT_TRUE(Answered(future, std::chrono::seconds(10)));
        EXPECT_TRUE(future.get().has_value());
    }
}

// A request not started within its deadline is refused unprocessed: its
// client may have given up on it and rolled back meanwhile (deleted the
// bucket it was registering, kept the files it was evicting), and processing
// it then would leave the master pointing at deleted files.
TEST_F(LocalDiskOwnershipSweepTest, KeyedRequestNotStartedInTimeIsRefused) {
    auto service = CreateDiskEvictionService();
    SetKeyedRequestDeadline(*service, std::chrono::milliseconds(200));
    const UUID owner = generate_uuid();
    MountMemoryAndDisk(*service, owner, "keyed_late", 0x2100000000);
    const auto kept = OffloadKeys(*service, owner, "keyed_kept_", 8);
    auto& metrics = MasterMetricManager::instance();
    const auto refused_before = metrics.get_keyed_requests_refused();

    PauseKeyedRequests(*service, true);
    auto registered =
        RegisterAsync(*service, owner, "keyed_too_late", "keyed_late");
    auto eviction = EvictAsync(*service, owner, kept);
    std::this_thread::sleep_for(std::chrono::milliseconds(400));
    PauseKeyedRequests(*service, false);

    ASSERT_TRUE(Answered(registered, std::chrono::seconds(10)));
    ASSERT_TRUE(Answered(eviction, std::chrono::seconds(10)));
    const auto registration = registered.get();
    ASSERT_FALSE(registration.has_value());
    EXPECT_EQ(registration.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    for (const auto& result : eviction.get()) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    EXPECT_EQ(metrics.get_keyed_requests_refused() - refused_before, 2);
    EXPECT_TRUE(Replicas(*service, "keyed_too_late").empty());
    EXPECT_EQ(CountWithDiskReplica(*service, kept), kept.size());
}

// While the node does not serve (its gate is closed) a new request is refused
// at once and a queued one waits; it is processed once the node serves
// again, within its deadline.
TEST_F(LocalDiskOwnershipSweepTest, KeyedRequestsWaitWhileNotServing) {
    auto service = CreateDiskEvictionService();
    const UUID owner = generate_uuid();
    MountMemoryAndDisk(*service, owner, "keyed_gate", 0x2200000000);
    const auto keys = OffloadKeys(*service, owner, "keyed_gate_", 64);

    PauseKeyedRequests(*service, true);
    auto queued = EvictAsync(*service, owner, keys);
    service->SetSimpleHAServeGate([] { return false; });
    const auto refused = service->BatchEvictDiskReplica(
        owner, keys, TenantId::Default(), ReplicaType::LOCAL_DISK);
    ASSERT_FALSE(refused.front().has_value());
    EXPECT_EQ(refused.front().error(),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    PauseKeyedRequests(*service, false);
    // Not processed (reads are refused too while not serving).
    EXPECT_FALSE(Answered(queued, std::chrono::milliseconds(300)));
    EXPECT_EQ(PendingKeyedRequests(*service), 1u);

    service->SetSimpleHAServeGate(nullptr);
    ASSERT_TRUE(Answered(queued, std::chrono::seconds(10)));
    for (const auto& result : queued.get()) {
        EXPECT_TRUE(result.has_value());
    }
    EXPECT_EQ(CountWithDiskReplica(*service, keys), 0u);
}

// The eviction thread takes the queued requests in turn, an eviction a slice
// of keys at a time: a registration queued behind a large eviction is
// answered before the eviction is done.
TEST_F(LocalDiskOwnershipSweepTest, LargeEvictionHoldsUpNoOtherRequest) {
    auto service = CreateDiskEvictionService();
    const UUID evicting = generate_uuid();
    const UUID registering = generate_uuid();
    MountMemoryAndDisk(*service, evicting, "keyed_large", 0x2300000000);
    MountMemoryAndDisk(*service, registering, "keyed_small", 0x2400000000);
    ASSERT_TRUE(service->ReportSsdCapacity(evicting, 1LL << 40).has_value());
    const auto keys = OffloadKeys(*service, evicting, "keyed_large_", 20000);

    std::atomic<int> answers{0};
    std::atomic<int> eviction_answer{0};
    std::atomic<int> registration_answer{0};
    PauseKeyedRequests(*service, true);
    service->BatchEvictDiskReplicaAsync(
        evicting, keys, TenantId::Default(), ReplicaType::LOCAL_DISK,
        [&](Results) { eviction_answer.store(++answers); });
    StorageObjectMetadata metadata;
    metadata.data_size = 1024;
    metadata.transport_endpoint = "keyed_small";
    OffloadTaskItem task{.tenant_id = TenantId::Default().value(),
                         .key = "keyed_small_key",
                         .size = 1024};
    service->NotifyOffloadSuccessAsync(
        registering, {task}, {metadata},
        [&](tl::expected<void, ErrorCode> result) {
            EXPECT_TRUE(result.has_value());
            registration_answer.store(++answers);
        });
    PauseKeyedRequests(*service, false);

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (answers.load() < 2 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_EQ(answers.load(), 2);
    EXPECT_EQ(registration_answer.load(), 1);
    EXPECT_EQ(eviction_answer.load(), 2);
    EXPECT_EQ(CountWithDiskReplica(*service, keys), 0u);
}

// A request that arrives while an unmount sweep runs waits for the shard the
// sweep is on, not for the rest of its step (64 shards here); one queued
// while requests are served is served with them, before the sweep goes on.
TEST_F(LocalDiskOwnershipSweepTest, RequestsWaitForOneShardOfAnUnmountSweep) {
    MasterServiceConfig config;
    config.enable_offload = true;
    config.default_kv_lease_ttl = 0;
    config.client_live_ttl_sec = 3600;
    config.unmount_cleanup_shards_per_round = 64;
    auto service = std::make_unique<MasterService>(config);
    const UUID leaving = generate_uuid();
    const UUID registering = generate_uuid();
    MountMemoryAndDisk(*service, leaving, "unit_leaving", 0x2500000000);
    MountMemoryAndDisk(*service, registering, "unit_registering", 0x2600000000);
    OffloadKeys(*service, leaving, "unit_leaving_", 64);

    // Units (swept shards) counted on the eviction thread. The first one
    // queues a registration; its answer queues another.
    std::atomic<int> units{0};
    std::atomic<int> queued_at{-1};
    std::atomic<int> first_answered_at{-1};
    std::atomic<int> second_answered_at{-1};
    ObserveScanUnits(*service, [&] {
        const int unit = ++units;
        if (queued_at.load() >= 0) {
            return;
        }
        queued_at.store(unit);
        RegisterThen(*service, registering, "unit_first",
                     [&](tl::expected<void, ErrorCode> result) {
                         EXPECT_TRUE(result.has_value());
                         first_answered_at.store(units.load());
                         RegisterThen(
                             *service, registering, "unit_second",
                             [&](tl::expected<void, ErrorCode> second) {
                                 EXPECT_TRUE(second.has_value());
                                 second_answered_at.store(units.load());
                             });
                     });
    });
    ASSERT_TRUE(service->UnmountLocalDiskSegment(leaving).has_value());
    ASSERT_TRUE(WaitForUnmountCleanup(*service));
    ASSERT_TRUE(WaitUntil([&] { return second_answered_at.load() >= 0; }));
    ObserveScanUnits(*service, nullptr);

    EXPECT_EQ(first_answered_at.load(), queued_at.load())
        << "the sweep went on for "
        << first_answered_at.load() - queued_at.load()
        << " shard(s) before answering";
    EXPECT_EQ(second_answered_at.load(), queued_at.load());
}

// The same for a memory eviction task: a request waits for the batch of
// shards the task is on, not for the rest of its step (64 shards, 4
// batches).
TEST_F(LocalDiskOwnershipSweepTest, RequestsWaitForOneBatchOfAMemoryEviction) {
    MasterServiceConfig config;
    config.default_kv_lease_ttl = 0;
    config.client_live_ttl_sec = 3600;
    config.eviction_high_watermark_ratio = 0.5;
    config.eviction_ratio = 0.1;
    auto service = std::make_unique<MasterService>(config);
    const UUID writer = generate_uuid();
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "batch_writer";
    segment.base = 0x2700000000;
    segment.size = 16 * 1024 * 1024;
    segment.te_endpoint = segment.name;
    ASSERT_TRUE(service->MountSegment(segment, writer).has_value());

    std::atomic<int> units{0};
    std::atomic<int> queued_at{-1};
    std::atomic<int> answered_at{-1};
    ObserveScanUnits(*service, [&] {
        const int unit = ++units;
        if (queued_at.load() >= 0) {
            return;
        }
        queued_at.store(unit);
        // Any request that carries its keys; this one names no stored key.
        service->BatchEvictDiskReplicaAsync(
            writer, {"batch_absent"}, TenantId::Default(),
            ReplicaType::LOCAL_DISK,
            [&](Results) { answered_at.store(units.load()); });
    });
    // 64 KiB objects up to 90% of the segment: the task that starts past the
    // high watermark has a quota of less than an object a shard, so each
    // shard frees one object and a batch does not free the task's target.
    constexpr size_t kObjectSize = 64 * 1024;
    for (size_t i = 0; i < 230; ++i) {
        ReplicateConfig replicate;
        replicate.replica_num = 1;
        const std::string key = "batch_" + std::to_string(i);
        if (!service
                 ->PutStart(writer, key, TenantId::Default(), kObjectSize,
                            replicate)
                 .has_value()) {
            continue;
        }
        ASSERT_TRUE(
            service
                ->PutEnd(writer, key, TenantId::Default(), ReplicaType::MEMORY)
                .has_value());
    }
    ASSERT_TRUE(WaitUntil([&] { return answered_at.load() >= 0; }));
    ObserveScanUnits(*service, nullptr);

    EXPECT_EQ(answered_at.load(), queued_at.load())
        << "the task went on for " << answered_at.load() - queued_at.load()
        << " batch(es) before answering";
}

// Evictions of more than one slice run one at a time, in arrival order: the
// second is untouched when the first is answered, and does not slow it.
TEST_F(LocalDiskOwnershipSweepTest, LargeEvictionsRunOneAtATime) {
    auto service = CreateDiskEvictionService();
    const UUID owner = generate_uuid();
    MountMemoryAndDisk(*service, owner, "fifo_owner", 0x2800000000);
    ASSERT_TRUE(service->ReportSsdCapacity(owner, 1LL << 40).has_value());
    const auto first = OffloadKeys(*service, owner, "fifo_first_", 5000);
    const auto second = OffloadKeys(*service, owner, "fifo_second_", 5000);

    std::atomic<long> second_left{-1};
    std::promise<void> first_answered;
    PauseKeyedRequests(*service, true);
    service->BatchEvictDiskReplicaAsync(
        owner, first, TenantId::Default(), ReplicaType::LOCAL_DISK,
        [&](Results results) {
            for (const auto& result : results) {
                EXPECT_TRUE(result.has_value());
            }
            second_left.store(
                static_cast<long>(CountWithDiskReplica(*service, second)));
            first_answered.set_value();
        });
    auto second_answer = EvictAsync(*service, owner, second);
    PauseKeyedRequests(*service, false);

    ASSERT_EQ(first_answered.get_future().wait_for(std::chrono::seconds(30)),
              std::future_status::ready);
    ASSERT_TRUE(Answered(second_answer, std::chrono::seconds(30)));
    EXPECT_EQ(second_left.load(), static_cast<long>(second.size()))
        << "the second eviction started before the first was answered";
    for (const auto& result : second_answer.get()) {
        EXPECT_TRUE(result.has_value());
    }
    EXPECT_EQ(CountWithDiskReplica(*service, first), 0u);
    EXPECT_EQ(CountWithDiskReplica(*service, second), 0u);
}

// A large eviction that, by its estimate, could no longer finish before its
// client gives up is refused before it starts, and the master changes
// nothing: the client keeps its files and evicts again later. One that fits
// at the best rate but not at the worst is started; one too large to fit at
// all is started anyway (its retry finds the keys gone).
TEST_F(LocalDiskOwnershipSweepTest, LargeEvictionThatWouldBeLateIsNotStarted) {
    auto service = CreateDiskEvictionService();
    // 2 s allowed per request, and 100 us per key at the best rate (four
    // times that at the worst).
    SetKeyedRequestTimingForTesting(*service, std::chrono::milliseconds(2000),
                                    std::chrono::microseconds(100));
    const UUID owner = generate_uuid();
    MountMemoryAndDisk(*service, owner, "late_owner", 0x2900000000);
    ASSERT_TRUE(service->ReportSsdCapacity(owner, 1LL << 40).has_value());
    // Best / worst estimates: 0.11 / 0.44 s, 0.4 / 1.6 s, 0.6 / 2.4 s,
    // 2.5 / 10 s.
    const auto fits = OffloadKeys(*service, owner, "late_fits_", 1100);
    const auto late = OffloadKeys(*service, owner, "late_late_", 4000);
    const auto best_only = OffloadKeys(*service, owner, "late_best_", 6000);
    const auto never = OffloadKeys(*service, owner, "late_never_", 25000);
    auto& metrics = MasterMetricManager::instance();
    const auto refused_before = metrics.get_keyed_requests_refused();

    PauseKeyedRequests(*service, true);
    auto fits_answer = EvictAsync(*service, owner, fits);
    auto late_answer = EvictAsync(*service, owner, late);
    auto best_only_answer = EvictAsync(*service, owner, best_only);
    auto never_answer = EvictAsync(*service, owner, never);
    // Waited 0.6 s: 0.6 + 1.6 > 2 s, the others still fit (or never do).
    std::this_thread::sleep_for(std::chrono::milliseconds(600));
    PauseKeyedRequests(*service, false);

    for (auto* answer :
         {&fits_answer, &late_answer, &best_only_answer, &never_answer}) {
        ASSERT_TRUE(Answered(*answer, std::chrono::seconds(60)));
    }
    for (const auto& result : late_answer.get()) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    EXPECT_EQ(CountWithDiskReplica(*service, late), late.size());
    EXPECT_EQ(metrics.get_keyed_requests_refused() - refused_before, 1);
    for (auto* answer : {&fits_answer, &best_only_answer, &never_answer}) {
        for (const auto& result : answer->get()) {
            EXPECT_TRUE(result.has_value());
        }
    }
    EXPECT_EQ(CountWithDiskReplica(*service, fits), 0u);
    EXPECT_EQ(CountWithDiskReplica(*service, best_only), 0u);
    EXPECT_EQ(CountWithDiskReplica(*service, never), 0u);
}

// Beside requests that keep coming, a large eviction gets about as much time
// as they do, not one slice per turn: here registrations of 5 K keys each,
// the next sent once the last is answered, as a client's rescan does.
TEST_F(LocalDiskOwnershipSweepTest, LargeEvictionKeepsUpBesideRegistrations) {
    auto service = CreateDiskEvictionService();
    const UUID evicting = generate_uuid();
    const UUID registering = generate_uuid();
    MountMemoryAndDisk(*service, evicting, "share_evicting", 0x2a00000000);
    MountMemoryAndDisk(*service, registering, "share_registering",
                       0x2b00000000);
    ASSERT_TRUE(service->ReportSsdCapacity(evicting, 1LL << 40).has_value());
    ASSERT_TRUE(service->ReportSsdCapacity(registering, 1LL << 40).has_value());
    // 20 slices.
    const auto keys = OffloadKeys(*service, evicting, "share_evicted_", 20480);

    constexpr int kMaxRegistrations = 40;
    constexpr size_t kKeysPerRegistration = 5000;
    std::atomic<bool> evicted{false};
    std::atomic<int> registered{0};
    std::atomic<int> registered_before_eviction{-1};
    std::atomic<bool> registering_done{false};
    std::function<void()> register_next = [&] {
        const int batch = registered.load();
        if (evicted.load() || batch >= kMaxRegistrations) {
            registering_done.store(true);
            return;
        }
        std::vector<OffloadTaskItem> tasks;
        std::vector<StorageObjectMetadata> metadatas;
        tasks.reserve(kKeysPerRegistration);
        metadatas.reserve(kKeysPerRegistration);
        for (size_t i = 0; i < kKeysPerRegistration; ++i) {
            tasks.push_back(OffloadTaskItem{
                .tenant_id = TenantId::Default().value(),
                .key = "share_registered_" + std::to_string(batch) + "_" +
                       std::to_string(i),
                .size = 1024});
            StorageObjectMetadata metadata;
            metadata.data_size = 1024;
            metadata.transport_endpoint = "share_registering";
            metadatas.push_back(std::move(metadata));
        }
        service->NotifyOffloadSuccessAsync(
            registering, std::move(tasks), std::move(metadatas),
            [&](tl::expected<void, ErrorCode> result) {
                EXPECT_TRUE(result.has_value());
                ++registered;
                register_next();
            });
    };

    PauseKeyedRequests(*service, true);
    service->BatchEvictDiskReplicaAsync(
        evicting, keys, TenantId::Default(), ReplicaType::LOCAL_DISK,
        [&](Results) {
            registered_before_eviction.store(registered.load());
            evicted.store(true);
        });
    register_next();
    PauseKeyedRequests(*service, false);

    ASSERT_TRUE(WaitUntil([&] { return evicted.load(); }));
    ASSERT_TRUE(WaitUntil([&] { return registering_done.load(); }));
    EXPECT_EQ(CountWithDiskReplica(*service, keys), 0u);
    LOG(INFO) << "an eviction of " << keys.size() << " keys was answered after "
              << registered_before_eviction.load() << " registrations of "
              << kKeysPerRegistration << " keys";
    // One slice per turn took about 20 registrations.
    EXPECT_LE(registered_before_eviction.load(), 8)
        << "the eviction got one slice per registration";
}

// An offload the master queued (PutEnd with offload on) completes for a key
// that meanwhile got another client's LOCAL_DISK replica on the same host, as
// when a restarted client's rescan registered it: the completion follows the
// rule of every registration. The key keeps one LOCAL_DISK replica, the
// completing client's, the usage moves with it, and the offload task and the
// reference on its source replica are released.
TEST_F(LocalDiskOwnershipSweepTest,
       OffloadCompletionReplacesAnotherClientsDiskReplica) {
    auto service = CreateDiskEvictionService();
    const UUID writer = generate_uuid();
    const UUID other = generate_uuid();
    MountMemoryAndDisk(*service, writer, "completion_writer", 0x2c00000000);
    MountMemoryAndDisk(*service, other, "completion_other", 0x2d00000000);
    const std::string key = "completion_key";
    PutOn(*service, writer, key, "completion_writer");
    ASSERT_TRUE(HasOffloadTask(*service, key));
    ASSERT_EQ(MemoryReplicaRefcount(*service, key), 1);
    AddDiskReplicaBesideTheOffload(*service, key, other, "10.0.0.2:17813");
    ASSERT_EQ(Replicas(*service, key),
              (std::multiset<std::string>{"completion_writer",
                                          "disk:" + UuidToString(other)}));
    const int64_t other_used = LocalDiskUsedBytes(*service, other);
    const int64_t writer_used = LocalDiskUsedBytes(*service, writer);

    OffloadTo(*service, writer, key, "10.0.0.2:17814");

    EXPECT_EQ(Replicas(*service, key),
              (std::multiset<std::string>{"completion_writer",
                                          "disk:" + UuidToString(writer)}));
    EXPECT_FALSE(HasOffloadTask(*service, key));
    EXPECT_EQ(MemoryReplicaRefcount(*service, key), 0);
    EXPECT_EQ(LocalDiskUsedBytes(*service, other), other_used - 1024);
    EXPECT_EQ(LocalDiskUsedBytes(*service, writer), writer_used + 1024);
}

// The synchronous NotifyOffloadSuccess and BatchEvictDiskReplica called on
// the eviction thread, here where it commits a client expiry's sweep,
// process the request in place: waiting for the eviction thread there would
// wait for itself.
TEST_F(LocalDiskOwnershipSweepTest,
       SyncRequestsOnTheEvictionThreadAreProcessedInPlace) {
    auto service = std::make_unique<MasterService>(ExpiringConfig());
    const UUID expiring = generate_uuid();
    const UUID live = generate_uuid();
    std::vector<std::string> evicted;
    std::atomic<bool> fired{false};
    bool on_eviction_thread = false;
    tl::expected<void, ErrorCode> registration =
        tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    Results eviction;
    std::promise<void> answered;
    OnClientExpiry(*service, [&](ExpiryStep step) {
        if (step != ExpiryStep::kSwept || fired.exchange(true)) {
            return;
        }
        on_eviction_thread = OnEvictionThread(*service);
        StorageObjectMetadata metadata;
        metadata.data_size = 1024;
        metadata.transport_endpoint = "inplace_live";
        OffloadTaskItem task{.tenant_id = TenantId::Default().value(),
                             .key = "inplace_registered",
                             .size = 1024};
        registration = service->NotifyOffloadSuccess(live, {task}, {metadata});
        eviction = service->BatchEvictDiskReplica(
            live, evicted, TenantId::Default(), ReplicaType::LOCAL_DISK);
        answered.set_value();
    });
    MountMemoryAndDisk(*service, live, "inplace_live", 0x2e00000000);
    Pinger pinger(*service, {live});
    evicted = OffloadKeys(*service, live, "inplace_evicted_", 4);
    // Never pings: it expires after its TTL.
    MountMemoryAndDisk(*service, expiring, "inplace_expiring", 0x2f00000000);

    ASSERT_EQ(answered.get_future().wait_for(std::chrono::seconds(20)),
              std::future_status::ready);
    EXPECT_TRUE(on_eviction_thread);
    EXPECT_TRUE(registration.has_value()) << toString(registration.error());
    ASSERT_EQ(eviction.size(), evicted.size());
    for (const auto& result : eviction) {
        EXPECT_TRUE(result.has_value());
    }
    EXPECT_EQ(CountWithDiskReplica(*service, {"inplace_registered"}), 1u);
    EXPECT_EQ(CountWithDiskReplica(*service, evicted), 0u);
}

// The unmount cleanup counts the replicas it removes and the objects it
// erases, and publishes the shards the next commit has yet to sweep.
TEST_F(LocalDiskOwnershipSweepTest, UnmountCleanupCountsWhatItRemoves) {
    auto service = CreateDiskEvictionService();
    const UUID leaving = generate_uuid();
    MountMemoryAndDisk(*service, leaving, "count_leaving", 0x3000000000);
    OffloadKeys(*service, leaving, "count_disk_only_", 30);
    // With a memory replica too: only their disk replica goes.
    for (int i = 0; i < 10; ++i) {
        const std::string key = "count_both_" + std::to_string(i);
        PutOn(*service, leaving, key, "count_leaving");
        OffloadTo(*service, leaving, key, "disk-endpoint");
    }
    auto& metrics = MasterMetricManager::instance();
    const int64_t replicas_before =
        metrics.get_unmount_cleanup_removed_replicas();
    const int64_t objects_before =
        metrics.get_unmount_cleanup_removed_objects();
    std::atomic<int64_t> most_left{0};
    ObserveScanUnits(*service, [&] {
        most_left.store(std::max(most_left.load(),
                                 metrics.get_unmount_cleanup_shards_left()));
    });

    ASSERT_TRUE(service->UnmountLocalDiskSegment(leaving).has_value());
    ASSERT_TRUE(WaitForUnmountCleanup(*service));
    ObserveScanUnits(*service, nullptr);

    EXPECT_EQ(metrics.get_unmount_cleanup_removed_replicas() - replicas_before,
              40);
    EXPECT_EQ(metrics.get_unmount_cleanup_removed_objects() - objects_before,
              30);
    // Seen while the sweep went on (published after each step), none left
    // once it is committed.
    EXPECT_GT(most_left.load(), 0);
    EXPECT_LT(most_left.load(), kShardCount);
    // Published right after the commit that ended the wait.
    EXPECT_TRUE(WaitUntil(
        [&] { return metrics.get_unmount_cleanup_shards_left() == 0; }));
}

// The eviction thread counts the keys of each request by result: removed,
// unknown to the master, or holding no replica of the caller (replaced by
// another client's registration). The client gets the same per key.
TEST_F(LocalDiskOwnershipSweepTest, DiskEvictionCountsKeysByResult) {
    auto service = CreateDiskEvictionService();
    const UUID owner = generate_uuid();
    const UUID other = generate_uuid();
    MountMemoryAndDisk(*service, owner, "disk_owner", 0x2500000000);
    MountMemoryAndDisk(*service, other, "disk_other", 0x2600000000);
    const auto owned = OffloadKeys(*service, owner, "owned_", 3);
    const auto replaced = OffloadKeys(*service, owner, "replaced_", 2);
    // `other` is on the owner's host (a restarted client on another port):
    // its registration replaces the owner's replica. On another host both
    // would be kept.
    for (const auto& key : replaced) {
        OffloadTo(*service, other, key, "disk-endpoint:17814");
    }
    std::vector<std::string> keys = owned;
    keys.insert(keys.end(), replaced.begin(), replaced.end());
    for (size_t i = 0; i < 4; ++i) {
        keys.push_back("unknown_" + std::to_string(i));
    }

    auto& metrics = MasterMetricManager::instance();
    const auto removed_before = metrics.get_disk_evict_removed_keys();
    const auto not_found_before = metrics.get_disk_evict_not_found_keys();
    const auto not_owned_before = metrics.get_disk_evict_not_owned_keys();
    const auto failed_before = metrics.get_disk_evict_failed_keys();
    const auto results = service->BatchEvictDiskReplica(
        owner, keys, TenantId::Default(), ReplicaType::LOCAL_DISK);
    ASSERT_EQ(results.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        if (i < owned.size()) {
            EXPECT_TRUE(results[i].has_value()) << keys[i];
        } else {
            ASSERT_FALSE(results[i].has_value()) << keys[i];
            EXPECT_EQ(results[i].error(), ErrorCode::OBJECT_NOT_FOUND);
        }
    }

    EXPECT_EQ(metrics.get_disk_evict_removed_keys() - removed_before, 3);
    EXPECT_EQ(metrics.get_disk_evict_not_found_keys() - not_found_before, 4);
    EXPECT_EQ(metrics.get_disk_evict_not_owned_keys() - not_owned_before, 2);
    EXPECT_EQ(metrics.get_disk_evict_failed_keys() - failed_before, 0);
    EXPECT_EQ(CountWithDiskReplica(*service, owned), 0u);
    const std::string other_disk = "disk:" + UuidToString(other);
    for (const auto& key : replaced) {
        EXPECT_EQ(Replicas(*service, key),
                  (std::multiset<std::string>{other_disk}));
    }
}

// A disk replica registration of an expiring client (its pings stalled, or a
// batch was still in flight) that arrives after the sweep passed the key's
// shard is refused: the local disk was deregistered before the sweep. Before,
// it was deregistered after the sweep, and the registration stayed, owned by
// a client the master no longer knew.
TEST_F(LocalDiskOwnershipSweepTest, ExpiryRefusesRegistrationAfterTheSweep) {
    auto service = std::make_unique<MasterService>(ExpiringConfig());
    const UUID expiring = generate_uuid();
    const UUID live = generate_uuid();
    std::atomic<bool> swept{false};
    // The sweep's last step runs on the eviction thread, which processes the
    // registration: it is queued there, and answered later.
    std::future<tl::expected<void, ErrorCode>> late_answer;
    AtExpiryStep(
        *service, ExpiryStep::kSwept,
        [&] {
            late_answer =
                RegisterAsync(*service, expiring, "raced", "race_expiring");
        },
        swept);
    MountMemoryAndDisk(*service, expiring, "race_expiring", 0x1900000000);
    MountMemoryAndDisk(*service, live, "race_live", 0x1a00000000);
    PutOn(*service, live, "raced", "race_live");

    std::atomic<bool> pinging{true};
    std::thread pinger([&] {
        while (pinging.load()) {
            (void)service->Ping(live);
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    });
    WaitFor(swept);
    pinging.store(false);
    pinger.join();

    ASSERT_TRUE(swept.load());
    ASSERT_TRUE(late_answer.valid());
    ASSERT_TRUE(Answered(late_answer, std::chrono::seconds(10)));
    const auto late = late_answer.get();
    ASSERT_FALSE(late.has_value());
    EXPECT_EQ(late.error(), ErrorCode::SEGMENT_NOT_FOUND);
    EXPECT_FALSE(LocalDiskRegistered(*service, expiring));
    EXPECT_EQ(Replicas(*service, "raced"),
              (std::multiset<std::string>{"race_live"}));
}

// An expired client that is alive mounts its local disk again once it sees
// it gone. While its expiry is being swept the mount is refused, or the sweep
// would take what it registers from then on; the client retries. Once the
// sweep is done it mounts and registers its files again, which are still on
// its disk. Before, without HA, nothing made the mount wait, and the sweep
// kept the replicas of an owner that had mounted again.
TEST_F(LocalDiskOwnershipSweepTest,
       ExpiredClientMountsItsDiskAgainAfterItsSweep) {
    auto service = std::make_unique<MasterService>(ExpiringConfig());
    const UUID expiring = generate_uuid();
    const UUID live = generate_uuid();
    std::atomic<bool> refused{false};
    std::atomic<bool> swept{false};
    AtExpiryStep(
        *service, ExpiryStep::kDeregistered,
        [&] {
            auto early = service->MountLocalDiskSegment(expiring, true);
            refused.store(!early.has_value() &&
                          early.error() ==
                              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        },
        swept);
    MountMemoryAndDisk(*service, expiring, "remount_expiring", 0x1b00000000);
    MountMemoryAndDisk(*service, live, "remount_live", 0x1c00000000);
    PutOn(*service, live, "had", "remount_live");
    OffloadTo(*service, expiring, "had", "remount_expiring");

    // `live` pings throughout; `expiring` stops, then pings again once it
    // mounted again, as a client whose pings stalled and recovered.
    Pinger pinger(*service, {live});
    WaitFor(swept);
    ASSERT_TRUE(swept.load());
    EXPECT_TRUE(refused.load());
    // The sweep took the replica the expired client had.
    EXPECT_EQ(Replicas(*service, "had"),
              (std::multiset<std::string>{"remount_live"}));

    ASSERT_TRUE(service->MountLocalDiskSegment(expiring, true).has_value());
    pinger.Add(expiring);
    OffloadTo(*service, expiring, "had", "remount_expiring");
    OffloadTo(*service, expiring, "registered_again", "remount_expiring");
    const std::string expiring_disk = "disk:" + UuidToString(expiring);
    EXPECT_TRUE(LocalDiskRegistered(*service, expiring));
    EXPECT_EQ(Replicas(*service, "had"),
              (std::multiset<std::string>{"remount_live", expiring_disk}));
    EXPECT_EQ(Replicas(*service, "registered_again"),
              (std::multiset<std::string>{expiring_disk}));
}

// Without HA, UnmountLocalDiskSegment swept every object in the RPC handler,
// on the I/O thread of the caller's connection. It now deregisters the disk
// and leaves the sweep to the eviction thread: the owner's replicas are not
// handed out from the call on, and the owner mounts its disk again once they
// are gone.
TEST_F(LocalDiskOwnershipSweepTest,
       UnmountLocalDiskSegmentLeavesItsSweepToTheEvictionThread) {
    auto service = CreateSsdAwareOffloadService();
    const UUID leaving = generate_uuid();
    const UUID staying = generate_uuid();
    MountMemoryAndDisk(*service, leaving, "queued_leaving", 0x2100000000);
    MountMemoryAndDisk(*service, staying, "queued_staying", 0x2200000000);
    PutOn(*service, staying, "shared", "queued_staying");
    OffloadTo(*service, leaving, "shared", "queued_leaving");
    OffloadTo(*service, leaving, "disk_only", "queued_leaving");
    ASSERT_EQ(service->GetKeyCount(), 2u);

    PauseUnmountCleanup(*service, true);
    ASSERT_TRUE(service->UnmountLocalDiskSegment(leaving).has_value());

    // Returned before the sweep: the objects are still there...
    EXPECT_EQ(service->GetKeyCount(), 2u);
    EXPECT_TRUE(LocalDiskBeingCleanedUp(*service, leaving));
    // ...but the owner's replicas are not handed out...
    EXPECT_EQ(Replicas(*service, "shared"),
              (std::multiset<std::string>{"queued_staying"}));
    EXPECT_TRUE(Replicas(*service, "disk_only").empty());
    // ...and its disk cannot be mounted again while they are being swept.
    auto early = service->MountLocalDiskSegment(leaving, true);
    ASSERT_FALSE(early.has_value());
    EXPECT_EQ(early.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    PauseUnmountCleanup(*service, false);
    ASSERT_TRUE(WaitForUnmountCleanup(*service));
    EXPECT_FALSE(LocalDiskBeingCleanedUp(*service, leaving));
    EXPECT_EQ(service->GetKeyCount(), 1u);
    EXPECT_EQ(Replicas(*service, "shared"),
              (std::multiset<std::string>{"queued_staying"}));
    EXPECT_TRUE(service->MountLocalDiskSegment(leaving, true).has_value());
}

// Without HA, a client expiry swept every object on the client monitor
// thread, which meanwhile expired no other client (P0-1 of 2026-11-04). The
// expiry now commits the client's memory segments at once, as before,
// deregisters its local disk and leaves the sweep to the eviction thread.
TEST_F(LocalDiskOwnershipSweepTest,
       ClientExpiryLeavesItsSweepToTheEvictionThread) {
    auto service = std::make_unique<MasterService>(ExpiringConfig());
    const UUID expiring = generate_uuid();
    const UUID live = generate_uuid();
    std::atomic<bool> queued{false};
    std::atomic<bool> swept{false};
    AtExpiryStep(
        *service, ExpiryStep::kQueued, [&] { queued.store(true); }, swept);
    PauseUnmountCleanup(*service, true);
    const Segment expiring_segment =
        MountMemoryAndDisk(*service, expiring, "expiry_queued", 0x2300000000);
    MountMemoryAndDisk(*service, live, "expiry_live", 0x2400000000);
    Pinger pinger(*service, {live});
    PutOn(*service, expiring, "on_memory", "expiry_queued");
    PutOn(*service, live, "on_disk", "expiry_live");
    OffloadTo(*service, expiring, "on_disk", "expiry_queued");
    OffloadTo(*service, expiring, "disk_only", "expiry_queued");
    ASSERT_EQ(service->GetKeyCount(), 3u);
    WaitFor(queued);
    ASSERT_TRUE(queued.load());

    // The monitor thread did not sweep: every object is still there (read
    // before any read of the memory replica, which a read clears)...
    EXPECT_EQ(service->GetKeyCount(), 3u);
    // ...but none of the expired client's replicas is handed out.
    EXPECT_FALSE(LocalDiskRegistered(*service, expiring));
    EXPECT_TRUE(LocalDiskBeingCleanedUp(*service, expiring));
    EXPECT_EQ(Replicas(*service, "on_disk"),
              (std::multiset<std::string>{"expiry_live"}));
    EXPECT_TRUE(Replicas(*service, "disk_only").empty());
    EXPECT_TRUE(Replicas(*service, "on_memory").empty());
    // Its local disk waits for the sweep; its memory segment was committed,
    // so the client mounts it again at once.
    auto early = service->MountLocalDiskSegment(expiring, true);
    ASSERT_FALSE(early.has_value());
    EXPECT_EQ(early.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_TRUE(service->MountSegment(expiring_segment, expiring).has_value());
    pinger.Add(expiring);

    PauseUnmountCleanup(*service, false);
    WaitFor(swept);
    ASSERT_TRUE(swept.load());
    EXPECT_FALSE(LocalDiskBeingCleanedUp(*service, expiring));
    EXPECT_EQ(service->GetKeyCount(), 1u);
    EXPECT_EQ(Replicas(*service, "on_disk"),
              (std::multiset<std::string>{"expiry_live"}));
    EXPECT_TRUE(service->MountLocalDiskSegment(expiring, true).has_value());
}

// ---------------------------------------------------------------------------
// Cross-host replicas (docs/source/design/store/cross-host-replica.md, M1):
// every memory replica of a key is offloaded by its own owner and pinned
// until that owner reports, and a key keeps one LOCAL_DISK replica per host.
// ---------------------------------------------------------------------------

class CrossHostOffloadTest : public LocalDiskOwnershipSweepTest {
   protected:
    // Random allocation, which places a replica on each preferred segment.
    static std::unique_ptr<MasterService> CreateService() {
        MasterServiceConfig config;
        config.enable_offload = true;
        config.default_kv_lease_ttl = 0;
        return std::make_unique<MasterService>(config);
    }

    // Puts `key` with one memory replica on each of `segments`.
    static void PutOnEach(MasterService& service, const UUID& client_id,
                          const std::string& key,
                          const std::vector<std::string>& segments) {
        ReplicateConfig config;
        config.replica_num = segments.size();
        config.preferred_segments = segments;
        auto start =
            service.PutStart(client_id, key, TenantId::Default(), 1024, config);
        ASSERT_TRUE(start.has_value());
        ASSERT_EQ(start->size(), segments.size());
        ASSERT_TRUE(service
                        .PutEnd(client_id, key, TenantId::Default(),
                                ReplicaType::MEMORY)
                        .has_value());
    }

    // Reference count of `key`'s memory replica on `segment`, -1 if none.
    static int RefcountOn(MasterService& service, const std::string& key,
                          const std::string& segment) {
        int refcount = -1;
        WithObject(service, key, [&](auto& accessor) {
            if (!accessor.Exists()) {
                return;
            }
            accessor.Get().VisitReplicas(
                [&](const Replica& replica) {
                    if (!replica.is_memory_replica()) {
                        return false;
                    }
                    const auto names = replica.get_segment_names();
                    return !names.empty() && names[0] == segment;
                },
                [&](const Replica& replica) {
                    refcount = static_cast<int>(replica.get_refcnt());
                });
        });
        return refcount;
    }

    // Clients with a source in the offload task of `key`.
    static std::multiset<UUID> SourceClients(MasterService& service,
                                             const std::string& key) {
        std::multiset<UUID> clients;
        WithObject(service, key, [&](auto& accessor) {
            if (!accessor.Exists()) {
                return;
            }
            auto& tasks = accessor.GetTenantState().offloading_tasks;
            auto it = tasks.find(key);
            if (it == tasks.end()) {
                return;
            }
            for (const auto& source : it->second.sources) {
                clients.insert(source.client_id);
            }
        });
        return clients;
    }

    static void NackOffload(MasterService& service, const UUID& owner,
                            const std::string& key) {
        StorageObjectMetadata metadata;
        metadata.data_size = -1;
        OffloadTaskItem task{
            .tenant_id = TenantId::Default().value(), .key = key, .size = 1024};
        ASSERT_TRUE(service.NotifyOffloadSuccess(owner, {task}, {metadata})
                        .has_value());
    }
};

// Both memory replicas are pinned, each by its own owner's offload; the
// success of one owner releases only its own pin, the task stays for the
// other one.
TEST_F(CrossHostOffloadTest, EachMemoryReplicaIsPinnedUntilItsOwnerReports) {
    auto service = CreateService();
    const UUID a = generate_uuid();
    const UUID b = generate_uuid();
    MountMemoryAndDisk(*service, a, "pin_a", 0x3100000000);
    MountMemoryAndDisk(*service, b, "pin_b", 0x3200000000);
    PutOnEach(*service, a, "pinned", {"pin_a", "pin_b"});

    EXPECT_EQ(RefcountOn(*service, "pinned", "pin_a"), 1);
    EXPECT_EQ(RefcountOn(*service, "pinned", "pin_b"), 1);
    EXPECT_EQ(SourceClients(*service, "pinned"), (std::multiset<UUID>{a, b}));

    OffloadTo(*service, a, "pinned", "10.0.1.1:17813");
    EXPECT_EQ(RefcountOn(*service, "pinned", "pin_a"), 0);
    EXPECT_EQ(RefcountOn(*service, "pinned", "pin_b"), 1);
    EXPECT_EQ(SourceClients(*service, "pinned"), (std::multiset<UUID>{b}));

    OffloadTo(*service, b, "pinned", "10.0.1.2:17813");
    EXPECT_EQ(RefcountOn(*service, "pinned", "pin_b"), 0);
    EXPECT_FALSE(HasOffloadTask(*service, "pinned"));
    // Two hosts: both LOCAL_DISK replicas are kept.
    EXPECT_EQ(
        Replicas(*service, "pinned"),
        (std::multiset<std::string>{"pin_a", "pin_b", "disk:" + UuidToString(a),
                                    "disk:" + UuidToString(b)}));
}

// A NACK, and a heartbeat that turns offload off, release only the reporting
// client's source.
TEST_F(CrossHostOffloadTest, NackAndDisabledOffloadReleaseOnlyTheirOwnSource) {
    auto service = CreateService();
    const UUID a = generate_uuid();
    const UUID b = generate_uuid();
    MountMemoryAndDisk(*service, a, "nack_a", 0x3300000000);
    MountMemoryAndDisk(*service, b, "nack_b", 0x3400000000);
    PutOnEach(*service, a, "nacked", {"nack_a", "nack_b"});
    PutOnEach(*service, a, "disabled", {"nack_a", "nack_b"});

    NackOffload(*service, a, "nacked");
    EXPECT_EQ(RefcountOn(*service, "nacked", "nack_a"), 0);
    EXPECT_EQ(RefcountOn(*service, "nacked", "nack_b"), 1);
    EXPECT_EQ(SourceClients(*service, "nacked"), (std::multiset<UUID>{b}));

    // b turns offload off: its pending offloads of both keys are dropped.
    ASSERT_TRUE(service->OffloadObjectHeartbeat(b, false).has_value());
    EXPECT_FALSE(HasOffloadTask(*service, "nacked"));
    EXPECT_EQ(RefcountOn(*service, "nacked", "nack_b"), 0);
    EXPECT_EQ(RefcountOn(*service, "disabled", "nack_a"), 1);
    EXPECT_EQ(RefcountOn(*service, "disabled", "nack_b"), 0);
    EXPECT_EQ(SourceClients(*service, "disabled"), (std::multiset<UUID>{a}));
}

// A client whose disk leaves before it reports loses its source in the
// unmount sweep. The other owner's completion then ends the task, and an
// upsert of the key is no longer refused for a pending offload.
TEST_F(CrossHostOffloadTest, DepartedClientsSourceIsDroppedByTheSweep) {
    auto service = CreateService();
    const UUID a = generate_uuid();
    const UUID b = generate_uuid();
    MountMemoryAndDisk(*service, a, "gone_a", 0x3500000000);
    MountMemoryAndDisk(*service, b, "gone_b", 0x3600000000);
    PutOnEach(*service, a, "departed", {"gone_a", "gone_b"});
    // Both workers took the task.
    ASSERT_TRUE(service->OffloadObjectHeartbeat(a, true).has_value());
    ASSERT_TRUE(service->OffloadObjectHeartbeat(b, true).has_value());

    ASSERT_TRUE(service->UnmountLocalDiskSegment(b).has_value());
    ASSERT_TRUE(WaitForUnmountCleanup(*service));
    EXPECT_EQ(SourceClients(*service, "departed"), (std::multiset<UUID>{a}));
    EXPECT_EQ(RefcountOn(*service, "departed", "gone_b"), 0);

    OffloadTo(*service, a, "departed", "10.0.2.1:17813");
    EXPECT_FALSE(HasOffloadTask(*service, "departed"));

    ReplicateConfig config;
    config.replica_num = 1;
    auto upsert =
        service->UpsertStart(a, "departed", TenantId::Default(), 1024, config);
    EXPECT_TRUE(upsert.has_value() ||
                upsert.error() != ErrorCode::OBJECT_HAS_REPLICATION_TASK);
}

TEST_F(CrossHostOffloadTest, ExpiredSourceLeavesTheLiveSourcePinned) {
    MasterServiceConfig config;
    config.enable_offload = true;
    config.default_kv_lease_ttl = 0;
    config.client_live_ttl_sec = 1;
    config.put_start_release_timeout_sec = 300;
    auto service = std::make_unique<MasterService>(config);
    const UUID live = generate_uuid();
    const UUID expired = generate_uuid();
    MountMemoryAndDisk(*service, live, "live_source", 0x3a00000000);
    MountMemoryAndDisk(*service, expired, "expired_source", 0x3b00000000);
    PutOnEach(*service, live, "expiry_pins", {"live_source", "expired_source"});
    // Both tasks are in flight, so queued-task cancellation cannot explain
    // the departed source disappearing.
    ASSERT_TRUE(service->OffloadObjectHeartbeat(live, true).has_value());
    ASSERT_TRUE(service->OffloadObjectHeartbeat(expired, true).has_value());
    ASSERT_EQ(SourceClients(*service, "expiry_pins"),
              (std::multiset<UUID>{live, expired}));
    ASSERT_EQ(RefcountOn(*service, "expiry_pins", "live_source"), 1);
    ASSERT_EQ(RefcountOn(*service, "expiry_pins", "expired_source"), 1);

    // Its source replica goes with its memory segment; its local disk is
    // kept (client-state.md 3.2).
    ASSERT_TRUE(WaitUntil([&] {
        (void)service->Ping(live);
        return SourceClients(*service, "expiry_pins") ==
               std::multiset<UUID>{live};
    }));
    EXPECT_TRUE(LocalDiskRegistered(*service, expired));
    EXPECT_EQ(RefcountOn(*service, "expiry_pins", "expired_source"), -1);
    EXPECT_EQ(RefcountOn(*service, "expiry_pins", "live_source"), 1);
    EXPECT_TRUE(HasOffloadTask(*service, "expiry_pins"));
    OffloadTo(*service, live, "expiry_pins", "10.28.0.1:17813");
    EXPECT_EQ(RefcountOn(*service, "expiry_pins", "live_source"), 0);
    EXPECT_FALSE(HasOffloadTask(*service, "expiry_pins"));
    ReplicateConfig replication;
    replication.replica_num = 1;
    EXPECT_TRUE(service
                    ->UpsertStart(live, "expiry_pins", TenantId::Default(),
                                  1024, replication)
                    .has_value());
}

TEST_F(CrossHostOffloadTest, CancellingAllPendingSourcesReleasesEveryPin) {
    auto service = CreateService();
    const UUID a = generate_uuid();
    const UUID b = generate_uuid();
    MountMemoryAndDisk(*service, a, "pending_a", 0x3c00000000);
    MountMemoryAndDisk(*service, b, "pending_b", 0x3d00000000);
    PutOnEach(*service, a, "cancel_pins", {"pending_a", "pending_b"});
    ASSERT_EQ(SourceClients(*service, "cancel_pins"),
              (std::multiset<UUID>{a, b}));
    ASSERT_EQ(RefcountOn(*service, "cancel_pins", "pending_a"), 1);
    ASSERT_EQ(RefcountOn(*service, "cancel_pins", "pending_b"), 1);
    // No owner has fetched the tasks: same-size Upsert cancels both and
    // reuses the memory replicas, which makes their released pins visible.
    ReplicateConfig replication;
    replication.replica_num = 2;
    auto upsert = service->UpsertStart(a, "cancel_pins", TenantId::Default(),
                                       1024, replication);
    ASSERT_TRUE(upsert.has_value());
    ASSERT_EQ(upsert->size(), 2u);
    EXPECT_FALSE(HasOffloadTask(*service, "cancel_pins"));
    EXPECT_EQ(RefcountOn(*service, "cancel_pins", "pending_a"), 0);
    EXPECT_EQ(RefcountOn(*service, "cancel_pins", "pending_b"), 0);
    for (const auto& owner : {a, b}) {
        auto queued = service->OffloadObjectHeartbeat(owner, true);
        ASSERT_TRUE(queued.has_value());
        EXPECT_TRUE(queued->empty());
    }
}

// A key keeps one LOCAL_DISK replica per host: one on another host is kept,
// one of another client on the same host is replaced. A disk eviction takes
// only the caller's own replica.
TEST_F(CrossHostOffloadTest, OneLocalDiskReplicaPerHost) {
    auto service = CreateService();
    const UUID a = generate_uuid();
    const UUID b = generate_uuid();
    const UUID b_restarted = generate_uuid();
    MountMemoryAndDisk(*service, a, "host_a", 0x3700000000);
    MountMemoryAndDisk(*service, b, "host_b", 0x3800000000);
    MountMemoryAndDisk(*service, b_restarted, "host_b2", 0x3900000000);
    OffloadTo(*service, a, "per_host", "10.0.3.1:17813");
    OffloadTo(*service, b, "per_host", "10.0.3.2:17813");
    const std::string disk_a = "disk:" + UuidToString(a);
    const std::string disk_b = "disk:" + UuidToString(b);
    const std::string disk_b2 = "disk:" + UuidToString(b_restarted);
    EXPECT_EQ(Replicas(*service, "per_host"),
              (std::multiset<std::string>{disk_a, disk_b}));

    OffloadTo(*service, b_restarted, "per_host", "10.0.3.2:17814");
    EXPECT_EQ(Replicas(*service, "per_host"),
              (std::multiset<std::string>{disk_a, disk_b2}));
    EXPECT_EQ(LocalDiskUsedBytes(*service, b), 0);
    EXPECT_EQ(DiskObjectCount(*service), 1);

    ASSERT_TRUE(service
                    ->EvictDiskReplica(a, "per_host", TenantId::Default(),
                                       ReplicaType::LOCAL_DISK)
                    .has_value());
    EXPECT_EQ(Replicas(*service, "per_host"),
              (std::multiset<std::string>{disk_b2}));
}

}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
