#include "master_service.h"
#include "rpc_service.h"

#include <glog/logging.h>
#include <gtest/gtest.h>
#include <ylt/struct_json/json_reader.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <map>
#include <numeric>
#include <memory>
#include <limits>
#include <optional>
#include <random>
#include <set>
#include <shared_mutex>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include <unordered_set>

#include <unistd.h>

#include "serialize/serializer.h"
#include "tenant_quota_policy_store.h"
#include "types.h"
#include "utils.h"

namespace mooncake::test {

std::vector<ObjectMeta> MakeObjectMetas(const std::vector<std::string>& keys) {
    std::vector<ObjectMeta> object_metas;
    object_metas.reserve(keys.size());
    for (const auto& key : keys) {
        object_metas.emplace_back(ObjectMeta{key, std::nullopt});
    }
    return object_metas;
}

class ScopedEnvVar {
   public:
    explicit ScopedEnvVar(const char* name) : name_(name) {
        Capture();
        ::unsetenv(name_.c_str());
    }

    ScopedEnvVar(const char* name, const char* value) : name_(name) {
        Capture();
        ::setenv(name_.c_str(), value, 1);
    }

    ~ScopedEnvVar() {
        if (previous_value_.has_value()) {
            ::setenv(name_.c_str(), previous_value_->c_str(), 1);
        } else {
            ::unsetenv(name_.c_str());
        }
    }

   private:
    void Capture() {
        const char* value = ::getenv(name_.c_str());
        if (value != nullptr) {
            previous_value_ = value;
        }
    }

    std::string name_;
    std::optional<std::string> previous_value_;
};

class MasterServiceTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("MasterServiceTest");
        FLAGS_logtostderr = true;
    }

    struct MountedSegmentContext {
        UUID segment_id;
        UUID client_id;
    };

    // Pings the master for `clients` every 500 ms while it lives: a client
    // not heard from for 3 s is sub-healthy, and its segments take no new
    // allocation (client-state.md 3.1).
    class KeepAlive {
       public:
        KeepAlive(MasterService& service, std::vector<UUID> clients)
            : service_(service), clients_(std::move(clients)) {
            thread_ = std::thread([this] {
                while (running_.load()) {
                    for (const auto& id : clients_) (void)service_.Ping(id);
                    std::this_thread::sleep_for(std::chrono::milliseconds(500));
                }
            });
        }
        ~KeepAlive() {
            running_.store(false);
            thread_.join();
        }

       private:
        MasterService& service_;
        const std::vector<UUID> clients_;
        std::atomic<bool> running_{true};
        std::thread thread_;
    };

    static constexpr size_t kDefaultSegmentBase = 0x300000000;
    static constexpr size_t kDefaultSegmentSize = 1024 * 1024 * 16;
    static constexpr uint64_t kStrictTenantQuotaBytes = 4 * 1024 * 1024;

    // Holds off the sweep an unmount leaves to the eviction thread.
    void PauseReplicaCleanup(MasterService& service) {
        service.unmount_cleanup_paused_for_testing_.store(true);
        // Let an eviction loop that read the flag before it was set get past
        // its step.
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    void ResumeReplicaCleanup(MasterService& service) {
        service.unmount_cleanup_paused_for_testing_.store(false);
    }

    bool WaitForReplicaCleanup(MasterService& service) {
        return service.WaitForUnmountCleanupForTesting(
            std::chrono::seconds(15));
    }

    std::shared_mutex& ClientMutex(MasterService& service) {
        return service.client_mutex_;
    }

    // -- memory eviction task (shard by shard, against a byte target) --

    struct MemoryEvictionOutcome {
        bool reached{false};
        size_t steps{0};
        // Shards processed, and those that freed less than their quota.
        size_t shards{0};
        long short_shards{0};
        double evict_fraction{0.0};
        // Most shards processed by a single step.
        size_t max_shards_in_a_step{0};
        long evicted_objects{0};
        uint64_t freed_bytes{0};
        size_t cursor{0};
        // How long the evicted keys had been idle.
        long idle_keys{0};
        uint64_t idle_sum_seconds{0};
        uint32_t idle_min_seconds{0};
        uint32_t idle_max_seconds{0};
        long no_access_record{0};
        // Memory index entries visited, and those dropped (no memory left).
        long scanned{0};
        long index_dropped{0};
        // By lease: heap pops, stale heads, shard locks, pending moves.
        bool by_lease{false};
        long popped{0};
        long stale_heads{0};
        long locks{0};
        long capped_locks{0};
        long to_pending{0};
        long from_pending{0};
        std::optional<double> inversion_seconds;
        uint64_t inverted_bytes{0};
        size_t boundary_shards{0};
    };

    // Runs one memory eviction task on this thread, as the eviction thread
    // would: sized to bring memory down to `target_ratio`,
    // `shards_per_step` shards per step. Use with a high watermark of 1.0 so
    // the eviction thread stays idle.
    MemoryEvictionOutcome RunMemoryEvictionTask(MasterService& service,
                                                double target_ratio,
                                                size_t shards_per_step,
                                                size_t start_cursor = 0,
                                                uint64_t min_free_bytes = 0,
                                                bool ignore_soft_pins = false) {
        MasterService::MemoryEvictionTask task;
        task.target_ratio = target_ratio;
        task.min_free_bytes = min_free_bytes;
        task.cursor = start_cursor;
        task.allow_soft_pinned = ignore_soft_pins;
        task.from_eviction_thread = false;
        service.PlanMemoryEvictionTask(task);
        MemoryEvictionOutcome outcome;
        bool done = false;
        while (!done) {
            const size_t cursor_before = task.cursor;
            done = service.StepMemoryEvictionTask(task, shards_per_step);
            ++outcome.steps;
            outcome.max_shards_in_a_step = std::max(
                outcome.max_shards_in_a_step,
                (task.cursor + MasterService::kNumShards - cursor_before) %
                    MasterService::kNumShards);
        }
        outcome.reached = task.reached;
        outcome.shards = task.shards_done;
        outcome.short_shards = task.stats.short_shards;
        outcome.evict_fraction = task.evict_fraction;
        outcome.evicted_objects = task.stats.evicted_objects;
        outcome.freed_bytes = task.stats.freed_bytes;
        outcome.cursor = task.cursor;
        outcome.idle_keys = task.stats.idle_keys;
        outcome.idle_sum_seconds = task.stats.idle_sum_seconds;
        outcome.idle_min_seconds = task.stats.idle_min_seconds;
        outcome.idle_max_seconds = task.stats.idle_max_seconds;
        outcome.no_access_record = task.stats.no_access_record;
        outcome.scanned = task.stats.scanned;
        outcome.index_dropped = task.stats.index_dropped;
        outcome.by_lease = task.by_lease;
        outcome.popped = task.stats.popped;
        outcome.stale_heads = task.stats.stale_heads;
        outcome.locks = task.stats.locks;
        outcome.capped_locks = task.stats.capped_locks;
        outcome.to_pending = task.stats.to_pending;
        outcome.from_pending = task.stats.from_pending;
        const auto order = service.MemoryEvictionOrderOf(
            task, std::chrono::system_clock::now());
        outcome.inversion_seconds = order.inversion_seconds;
        outcome.inverted_bytes = order.inverted_bytes;
        outcome.boundary_shards = order.boundary_shards;
        return outcome;
    }

    // Has every shard scan its memory as a memory eviction does, with
    // nothing to free: every candidate is kept. Returns the objects evicted
    // and the candidates kept of no known age. (A task with nothing to free
    // would not scan at all.)
    std::pair<long, long> ScanShardsKeepingEverything(MasterService& service) {
        const auto now = std::chrono::system_clock::now();
        std::atomic<int64_t> budget{0};
        std::atomic<long> offload_queued{0};
        MasterService::MemoryEvictionStats total;
        for (size_t shard = 0; shard < MasterService::kNumShards; ++shard) {
            MasterService::MemoryEvictionStats stats;
            service.EvictMemoryFromShard(shard, 0.0, nullptr, false, now,
                                         budget, offload_queued, stats);
            total.evicted_objects += stats.evicted_objects;
            total.kept_unknown_age += stats.kept_unknown_age;
        }
        return {total.evicted_objects, total.kept_unknown_age};
    }

    void NoteServingStateReplaced(MasterService& service) {
        service.NoteServingStateReplaced();
    }

    // Runs a task by lease for one heap pop, replaces the serving state, and
    // runs it to its end. Returns whether the heap was built again, and
    // whether the task reached its target.
    std::pair<bool, bool> RunByLeaseAcrossAReplacedState(MasterService& service,
                                                         double target_ratio) {
        MasterService::MemoryEvictionTask task;
        task.target_ratio = target_ratio;
        task.from_eviction_thread = false;
        service.PlanMemoryEvictionTask(task);
        EXPECT_FALSE(service.StepMemoryEvictionTask(task, 1));
        const uint64_t built = task.heap_generation;
        service.NoteServingStateReplaced();
        while (!service.StepMemoryEvictionTask(task, 64)) {
        }
        return {task.heap_generation != built, task.reached};
    }

    // The oldest lease each shard's last scan kept.
    std::vector<std::chrono::system_clock::time_point> ShardKeptOldestLeases(
        MasterService& service) {
        std::vector<std::chrono::system_clock::time_point> leases;
        for (const auto& record : service.mem_evict_shard_records_) {
            leases.push_back(record.kept_oldest_lease);
        }
        return leases;
    }

    double MemoryUsedRatio(MasterService& service) {
        return service.segment_manager_.GetMemoryUsage().used_ratio();
    }

    static constexpr size_t kMetadataShards = MasterService::kNumShards;

    // Evicts all the memory that can be evicted (BatchEvict).
    void EvictAllMemory(MasterService& service) {
        service.BatchEvict(1.0, 1.0);
    }

    bool PauseMemoryEviction(MasterService& service) {
        return service.PauseMemoryEvictionForTesting(std::chrono::seconds(10));
    }

    // Runs one memory eviction task on this thread the way the eviction
    // thread does (from its trigger to its end), with that thread paused.
    // Returns false if no task started.
    bool RunEvictionThreadTask(MasterService& service) {
        if (!service.RunMemoryEvictionStep()) {
            return false;
        }
        while (service.mem_evict_task_.active) {
            service.RunMemoryEvictionStep();
        }
        return true;
    }

    // Whether `key` holds a memory replica, read from the metadata: unlike
    // GetReplicaList, grants no lease (which would move the object to the
    // tail of its memory list).
    bool HoldsMemory(MasterService& service, const std::string& key) {
        const TenantId tenant_id = TenantId::Default();
        MasterService::MetadataShardAccessorRO shard(
            &service, service.getMetadataShardIndex(tenant_id, key));
        const auto tenant = shard->tenants.find(tenant_id);
        if (tenant == shard->tenants.end()) {
            return false;
        }
        const auto it = tenant->second.metadata.find(key);
        return it != tenant->second.metadata.end() &&
               it->second.CountReplicas(&Replica::fn_is_memory_replica) > 0;
    }

    // The memory each metadata shard holds, in bytes.
    std::vector<uint64_t> ShardMemoryBytes(MasterService& service) {
        std::vector<uint64_t> bytes(MasterService::kNumShards, 0);
        for (size_t i = 0; i < bytes.size(); ++i) {
            MasterService::MetadataShardAccessorRO shard(&service, i);
            for (const auto& [tenant_id, tenant_state] : shard->tenants) {
                for (const auto& [key, metadata] : tenant_state.metadata) {
                    bytes[i] +=
                        metadata.size *
                        metadata.CountReplicas(&Replica::fn_is_memory_replica);
                }
            }
        }
        return bytes;
    }

    std::shared_mutex& SnapshotMutex(MasterService& service) {
        return service.snapshot_mutex_;
    }

    void ExpectKeyHiddenFromReadApis(MasterService& service,
                                     const std::string& key) {
        auto get = service.GetReplicaList(key, TenantId::Default());
        ASSERT_FALSE(get.has_value());
        EXPECT_EQ(ErrorCode::REPLICA_IS_NOT_READY, get.error());

        auto exists = service.ExistKey(key, TenantId::Default());
        ASSERT_TRUE(exists.has_value());
        EXPECT_FALSE(*exists);

        auto batch_exists = service.BatchExistKey({key}, TenantId::Default());
        ASSERT_EQ(1u, batch_exists.size());
        ASSERT_TRUE(batch_exists[0].has_value());
        EXPECT_FALSE(*batch_exists[0]);

        auto all_keys = service.GetAllKeys(TenantId::Default());
        ASSERT_TRUE(all_keys.has_value());
        EXPECT_EQ(all_keys->end(),
                  std::find(all_keys->begin(), all_keys->end(), key));
    }

    std::optional<std::chrono::system_clock::time_point> GetSoftPinDeadline(
        MasterService& service, const std::string& key,
        const std::string& tenant_id = "default") {
        const TenantId normalized_tenant =
            service.ResolveRequestTenantId(TenantId(tenant_id));
        const size_t shard_idx =
            service.getMetadataShardIndex(normalized_tenant, key);
        MasterService::MetadataShardAccessorRO shard(&service, shard_idx);
        const auto tenant_it = shard->tenants.find(normalized_tenant);
        if (tenant_it == shard->tenants.end()) {
            return std::nullopt;
        }
        const auto metadata_it = tenant_it->second.metadata.find(key);
        if (metadata_it == tenant_it->second.metadata.end()) {
            return std::nullopt;
        }
        return metadata_it->second.GetCommittedSoftPinTimeout();
    }

    void CleanupExpiredSoftPinsAt(
        MasterService& service,
        const std::chrono::system_clock::time_point& now) {
        service.CleanupExpiredSoftPins(now);
    }

    size_t MetadataShardIndex(MasterService& service, const std::string& key,
                              const TenantId& tenant_id = TenantId::Default()) {
        return service.getShardIndex(tenant_id, key);
    }

    size_t MetadataBucketCount(
        MasterService& service, size_t shard_idx,
        const TenantId& tenant_id = TenantId::Default()) {
        MasterService::MetadataShardAccessorRO shard(&service, shard_idx);
        const auto tenant_it = shard->tenants.find(tenant_id);
        return tenant_it == shard->tenants.end()
                   ? 0
                   : tenant_it->second.metadata.bucket_count();
    }

    float MetadataMaxLoadFactor(
        MasterService& service, size_t shard_idx,
        const TenantId& tenant_id = TenantId::Default()) {
        MasterService::MetadataShardAccessorRO shard(&service, shard_idx);
        const auto tenant_it = shard->tenants.find(tenant_id);
        return tenant_it == shard->tenants.end()
                   ? 0.0f
                   : tenant_it->second.metadata.max_load_factor();
    }

    static float ExpectedShardMaxLoadFactor(size_t shard_idx) {
        return MasterService::ShardMaxLoadFactor(shard_idx);
    }

    static size_t ShardReservedBuckets() {
        return MasterService::ShardReservedBuckets();
    }
    static constexpr size_t kNumMetadataShards = MasterService::kNumShards;
    static constexpr size_t kObjectMapReserveAt =
        MasterService::kObjectMapReserveAt;

    // A checkpoint read as a serving worker makes it: yield to a waiting
    // writer, then hold snapshot_mutex_ shared for `hold` (a shard copy).
    static void CheckpointReadHoldingSnapshot(MasterService& service,
                                              std::chrono::milliseconds hold) {
        service.YieldToSnapshotWriters();
        std::shared_lock<std::shared_mutex> lock(service.snapshot_mutex_);
        std::this_thread::sleep_for(hold);
    }

    static bool SerializeCheckpointShard(MasterService& service,
                                         uint32_t shard_index) {
        return service
            .SerializeSimpleHATenantShard(std::string(TenantId::kDefaultValue),
                                          shard_index)
            .has_value();
    }

    // Counts an exclusive acquisition as waiting until reset.
    static std::unique_ptr<MasterService::SnapshotExclusiveWait>
    StartExclusiveWait(MasterService& service) {
        return std::make_unique<MasterService::SnapshotExclusiveWait>(&service,
                                                                      "test");
    }

    static std::chrono::milliseconds CheckpointWriterYieldMax() {
        return MasterService::kCheckpointWriterYieldMax;
    }

    bool HasRareFieldsForTest(MasterService& service, const std::string& key,
                              const std::string& tenant_id = "default") {
        const TenantId normalized_tenant =
            service.ResolveRequestTenantId(TenantId(tenant_id));
        const size_t shard_idx =
            service.getMetadataShardIndex(normalized_tenant, key);
        MasterService::MetadataShardAccessorRO shard(&service, shard_idx);
        const auto& metadata =
            shard->tenants.at(normalized_tenant).metadata.at(key);
        return metadata.HasRareFieldsForTest();
    }

    bool HasPendingSoftPinFlagForTest(
        MasterService& service, const std::string& key,
        const std::string& tenant_id = "default") {
        const TenantId normalized_tenant =
            service.ResolveRequestTenantId(TenantId(tenant_id));
        const size_t shard_idx =
            service.getMetadataShardIndex(normalized_tenant, key);
        MasterService::MetadataShardAccessorRO shard(&service, shard_idx);
        const auto& metadata =
            shard->tenants.at(normalized_tenant).metadata.at(key);
        return metadata.HasPendingSoftPin();
    }

    size_t PendingSoftPinMapSizeForTest(
        MasterService& service, const std::string& key,
        const std::string& tenant_id = "default") {
        const TenantId normalized_tenant =
            service.ResolveRequestTenantId(TenantId(tenant_id));
        const size_t shard_idx =
            service.getMetadataShardIndex(normalized_tenant, key);
        MasterService::MetadataShardAccessorRO shard(&service, shard_idx);
        auto tenant_it = shard->tenants.find(normalized_tenant);
        if (tenant_it == shard->tenants.end()) {
            return 0;
        }
        return tenant_it->second.pending_soft_pin_actions.size();
    }

    static constexpr size_t ObjectMetadataSizeForTest() {
        return sizeof(MasterService::ObjectMetadata);
    }

    bool HasHeapReplicasForTest(MasterService& service, const std::string& key,
                                const std::string& tenant_id = "default") {
        const TenantId normalized_tenant =
            service.ResolveRequestTenantId(TenantId(tenant_id));
        const size_t shard_idx =
            service.getMetadataShardIndex(normalized_tenant, key);
        MasterService::MetadataShardAccessorRO shard(&service, shard_idx);
        const auto& metadata =
            shard->tenants.at(normalized_tenant).metadata.at(key);
        return metadata.HasHeapReplicasForTest();
    }

    bool AllLocalDiskReplicasInternedForTest(
        MasterService& service, const std::string& key,
        const std::string& tenant_id = "default") {
        const TenantId normalized_tenant =
            service.ResolveRequestTenantId(TenantId(tenant_id));
        const size_t shard_idx =
            service.getMetadataShardIndex(normalized_tenant, key);
        MasterService::MetadataShardAccessorRO shard(&service, shard_idx);
        const auto& metadata =
            shard->tenants.at(normalized_tenant).metadata.at(key);
        bool saw_disk = false;
        for (const auto& replica : metadata.GetAllReplicas()) {
            if (replica.is_local_disk_replica()) {
                saw_disk = true;
                if (!replica.is_interned_local_disk()) {
                    return false;
                }
            }
        }
        return saw_disk;
    }

    size_t EraseMemoryReplicasForTest(MasterService& service,
                                      const std::string& key,
                                      const std::string& tenant_id = "default") {
        MasterService::MetadataAccessorRW accessor(
            &service,
            MasterService::MakeObjectIdentity(key, TenantId(tenant_id)));
        if (!accessor.Exists()) {
            return 0;
        }
        return accessor.Get().EraseReplica(ReplicaType::MEMORY);
    }

    static void RunObjectMetadataMultiReplicaTransitionsTest() {
        const int64_t baseline_file_bytes =
            MasterMetricManager::instance().get_allocated_file_size();
        constexpr uint64_t kObjSize = 4096;
        constexpr uint64_t kDiskSize = 8192;

        {
            MasterService::ObjectMetadata meta(
                UUID{1, 1}, std::chrono::system_clock::now(), kObjSize,
                std::vector<Replica>{});
            EXPECT_EQ(meta.CountReplicas(), 0u);
            EXPECT_FALSE(meta.HasHeapReplicasForTest());

            // 0 -> 1 (inline DISK replica)
            MasterService::ObjectMap::AddNonMemoryReplica(
                meta, Replica("/tmp/f1", kDiskSize, ReplicaStatus::COMPLETE));
            EXPECT_EQ(meta.CountReplicas(), 1u);
            EXPECT_FALSE(meta.HasHeapReplicasForTest());
            EXPECT_EQ(MasterMetricManager::instance().get_allocated_file_size(),
                      baseline_file_bytes + static_cast<int64_t>(kDiskSize));

            // 1 -> 2 (heap: DISK + LOCAL_DISK)
            const UUID c1{10, 1};
            MasterService::ObjectMap::AddNonMemoryReplica(
                meta, Replica::MakeLocalDisk(c1, "10.0.0.1:17813",
                                             ReplicaStatus::COMPLETE,
                                             PackDiskLocation(1, 0)));
            EXPECT_EQ(meta.CountReplicas(), 2u);
            EXPECT_TRUE(meta.HasHeapReplicasForTest());
            EXPECT_EQ(MasterMetricManager::instance().get_allocated_file_size(),
                      baseline_file_bytes +
                          static_cast<int64_t>(kDiskSize + kObjSize));

            // 2 -> 3 (heap growth: DISK + 2 LOCAL_DISK)
            const UUID c2{10, 2};
            MasterService::ObjectMap::AddNonMemoryReplica(
                meta, Replica::MakeLocalDisk(c2, "10.0.0.2:17813",
                                             ReplicaStatus::COMPLETE,
                                             PackDiskLocation(2, 64)));
            EXPECT_EQ(meta.CountReplicas(), 3u);
            EXPECT_TRUE(meta.HasHeapReplicasForTest());
            EXPECT_EQ(MasterMetricManager::instance().get_allocated_file_size(),
                      baseline_file_bytes +
                          static_cast<int64_t>(kDiskSize + 2 * kObjSize));

            // 3 -> 2 (in-place EraseReplicas removes DISK replica)
            EXPECT_EQ(meta.EraseReplicas(&Replica::fn_is_disk_replica), 1u);
            EXPECT_EQ(meta.CountReplicas(), 2u);
            EXPECT_TRUE(meta.HasHeapReplicasForTest());
            EXPECT_EQ(MasterMetricManager::instance().get_allocated_file_size(),
                      baseline_file_bytes + static_cast<int64_t>(2 * kObjSize));

            // 2 -> 1 (PopReplicas removes c1 -> shrinks heap back to inline)
            auto popped = meta.PopReplicas([&c1](const Replica& r) {
                return r.get_local_disk_client_id() == c1;
            });
            ASSERT_EQ(popped.size(), 1u);
            EXPECT_EQ(meta.CountReplicas(), 1u);
            EXPECT_FALSE(meta.HasHeapReplicasForTest());
            EXPECT_EQ(MasterMetricManager::instance().get_allocated_file_size(),
                      baseline_file_bytes + static_cast<int64_t>(kObjSize));

            // 1 -> 0 via no-arg PopReplicas()
            auto rest = meta.PopReplicas();
            ASSERT_EQ(rest.size(), 1u);
            EXPECT_EQ(meta.CountReplicas(), 0u);
            EXPECT_FALSE(meta.HasHeapReplicasForTest());
            EXPECT_EQ(MasterMetricManager::instance().get_allocated_file_size(),
                      baseline_file_bytes);

            // Re-add 2 replicas and verify no-arg EraseReplicas() drains both.
            MasterService::ObjectMap::AddNonMemoryReplica(
                meta, Replica("/tmp/f2", kDiskSize, ReplicaStatus::COMPLETE));
            MasterService::ObjectMap::AddNonMemoryReplica(
                meta, Replica::MakeLocalDisk(c2, "10.0.0.2:17813",
                                             ReplicaStatus::COMPLETE,
                                             PackDiskLocation(3, 128)));
            EXPECT_EQ(meta.CountReplicas(), 2u);
            EXPECT_EQ(meta.EraseReplicas(), 2u);
            EXPECT_EQ(meta.CountReplicas(), 0u);
            EXPECT_EQ(MasterMetricManager::instance().get_allocated_file_size(),
                      baseline_file_bytes);
        }

        // Destroying ObjectMetadata with active replicas restores metric.
        {
            MasterService::ObjectMetadata meta(
                UUID{2, 2}, std::chrono::system_clock::now(), kObjSize,
                std::vector<Replica>{});
            MasterService::ObjectMap::AddNonMemoryReplica(
                meta, Replica("/tmp/f3", kDiskSize, ReplicaStatus::COMPLETE));
            MasterService::ObjectMap::AddNonMemoryReplica(
                meta, Replica::MakeLocalDisk(UUID{20, 1}, "10.0.0.3:17813",
                                             ReplicaStatus::COMPLETE));
            EXPECT_EQ(MasterMetricManager::instance().get_allocated_file_size(),
                      baseline_file_bytes +
                          static_cast<int64_t>(kDiskSize + kObjSize));
        }
        EXPECT_EQ(MasterMetricManager::instance().get_allocated_file_size(),
                  baseline_file_bytes);
    }

    void SetSoftPinDeadlineForTest(
        MasterService& service, const std::string& key,
        const std::chrono::system_clock::time_point& deadline,
        const std::string& tenant_id = "default") {
        const TenantId normalized_tenant =
            service.ResolveRequestTenantId(TenantId(tenant_id));
        const size_t shard_idx =
            service.getMetadataShardIndex(normalized_tenant, key);
        MasterService::MetadataShardAccessorRW shard(&service, shard_idx);
        auto& metadata = shard->tenants.at(normalized_tenant).metadata.at(key);
        metadata.SetSoftPinTimeoutForTest(deadline);
        service.soft_pin_deadline_index_.Upsert(
            normalized_tenant.MakeScopedKey(key), shard_idx, deadline);
    }

    // Sets a key's read lease and the start of its write, as a write and
    // reads at those times would have. An unset lease is that of a key
    // restored from HA state or a snapshot.
    void SetReadLeaseForTest(
        MasterService& service, const std::string& key,
        std::chrono::system_clock::time_point lease_timeout,
        std::chrono::system_clock::time_point put_start_time) {
        const TenantId tenant_id = TenantId::Default();
        MasterService::MetadataShardAccessorRW shard(
            &service, service.getMetadataShardIndex(tenant_id, key));
        auto& objects = shard->tenants.at(tenant_id).metadata;
        auto it = objects.find(key);
        ASSERT_NE(it, objects.end());
        auto& metadata = it->second;
        metadata.put_start_time = put_start_time;
        {
            SpinLocker locker(&metadata.lock);
            metadata.lease_timeout = lease_timeout;
        }
        // As a read granting it would leave it: at the tail of its memory
        // list (a test that sets leases oldest first keeps the list in
        // lease order).
        objects.MoveToLruTail(*it);
    }

    size_t SoftPinDeadlineHeapSize(MasterService& service) {
        return service.soft_pin_deadline_index_.HeapSizeForTest();
    }

    size_t SoftPinRegistrationCount(MasterService& service) {
        return service.soft_pin_deadline_index_.RegistrationCountForTest();
    }

    std::optional<uint32_t> GetReplicaRefcntBySegmentName(
        MasterService& service, const std::string& key,
        const std::string& segment_name) {
        MasterService::MetadataAccessorRO accessor(
            &service,
            service.MakeObjectIdentityForRequest(key, TenantId::Default()));
        if (!accessor.Exists()) {
            return std::nullopt;
        }

        for (const auto& replica : accessor.Get().GetAllReplicas()) {
            for (const auto& name : replica.get_segment_names()) {
                if (name.has_value() && *name == segment_name) {
                    return replica.get_refcnt();
                }
            }
        }
        return std::nullopt;
    }

    void UpsertSoftPinDeadlineIndexForTest(
        MasterService& service, const std::string& key, size_t shard_idx,
        const std::chrono::system_clock::time_point& deadline,
        const std::string& tenant_id = "default") {
        service.soft_pin_deadline_index_.Upsert(
            TenantId(tenant_id).MakeScopedKey(key), shard_idx, deadline);
    }

    size_t PopExpiredSoftPinDeadlinesForTest(
        MasterService& service,
        const std::chrono::system_clock::time_point& now) {
        return service.soft_pin_deadline_index_.PopExpired(now).size();
    }

    std::chrono::system_clock::time_point ComputeSoftPinDeadlineForTest(
        const std::chrono::system_clock::time_point& now, uint64_t ttl_ms) {
        return MasterService::ObjectMetadata::ComputeSoftPinDeadline(now,
                                                                     ttl_ms);
    }

    std::string WriteTenantPolicyFile(
        const std::map<std::string, uint64_t>& tenant_quotas) {
        TenantQuotaPolicySnapshot snapshot;
        snapshot.tenant_quotas = tenant_quotas;
        auto path =
            std::filesystem::temp_directory_path() /
            ("mooncake_master_service_test_" + std::to_string(::getpid()) +
             "_" + std::to_string(next_policy_file_++) + ".yaml");
        std::ofstream out(path);
        out << FormatTenantQuotaPolicyYaml(snapshot);
        out.close();
        policy_files_.push_back(path.string());
        return path.string();
    }

    MasterServiceConfig MakeStrictTenantConfig(
        const std::vector<std::string>& tenants) {
        std::map<std::string, uint64_t> tenant_quotas;
        for (const auto& tenant : tenants) {
            tenant_quotas.emplace(tenant, kStrictTenantQuotaBytes);
        }
        return MasterServiceConfig::builder()
            .set_enable_multi_tenants(true)
            .set_tenant_quota_connector_type("file")
            .set_tenant_quota_connector_uri(
                WriteTenantPolicyFile(tenant_quotas))
            .build();
    }

    WrappedMasterServiceConfig MakeStrictWrappedConfig(
        const std::vector<std::string>& tenants) {
        WrappedMasterServiceConfig config;
        config.default_kv_lease_ttl = 100;
        config.enable_metric_reporting = false;
        config.enable_multi_tenants = true;
        config.tenant_quota_connector_type = "file";
        std::map<std::string, uint64_t> tenant_quotas;
        for (const auto& tenant : tenants) {
            tenant_quotas.emplace(tenant, kStrictTenantQuotaBytes);
        }
        config.tenant_quota_connector_uri =
            WriteTenantPolicyFile(tenant_quotas);
        return config;
    }

    Segment MakeSegment(std::string name = "test_segment",
                        size_t base = kDefaultSegmentBase,
                        size_t size = kDefaultSegmentSize,
                        std::string host_id = "") const {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = std::move(name);
        segment.base = base;
        segment.size = size;
        segment.te_endpoint = segment.name;
        segment.host_id = std::move(host_id);
        return segment;
    }

#ifdef USE_NOF
    NoFSegment MakeNoFSegment(
        std::string name = "test_nof_segment",
        std::string endpoint = "test_nof_segment_endpoint",
        size_t base = kDefaultSegmentBase + kDefaultSegmentSize,
        size_t size = kDefaultSegmentSize) const {
        NoFSegment segment;
        segment.id = generate_uuid();
        segment.name = std::move(name);
        segment.base = base;
        segment.size = size;
        segment.te_endpoint = std::move(endpoint);
        return segment;
    }
#endif

    MountedSegmentContext PrepareSimpleSegment(
        MasterService& service, std::string name = "test_segment",
        size_t base = kDefaultSegmentBase, size_t size = kDefaultSegmentSize,
        std::string host_id = "") const {
        Segment segment =
            MakeSegment(std::move(name), base, size, std::move(host_id));
        UUID client_id = generate_uuid();
        auto mount_result = service.MountSegment(segment, client_id);
        EXPECT_TRUE(mount_result.has_value());
        return {.segment_id = segment.id, .client_id = client_id};
    }

    std::string PutObjectOnSegment(MasterService& service,
                                   const UUID& client_id,
                                   const std::string& segment_name,
                                   size_t slice_length = 1024) const {
        static std::atomic<uint64_t> counter{0};
        std::string key =
            "drain_job_key_" + std::to_string(counter.fetch_add(1));

        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segment = segment_name;

        auto put_start = service.PutStart(client_id, key, TenantId::Default(),
                                          slice_length, config);
        EXPECT_TRUE(put_start.has_value());
        EXPECT_TRUE(service
                        .PutEnd(client_id, key, TenantId::Default(),
                                ReplicaType::MEMORY)
                        .has_value());
        return key;
    }

    std::string FindGroupIdOnDifferentShard(const std::string& key) const {
        static constexpr size_t kMetadataShardCountForTest = 1024;
        const size_t key_shard =
            std::hash<std::string>{}(key) % kMetadataShardCountForTest;
        for (int i = 0; i < 10000; ++i) {
            std::string group_id = key + "_group_" + std::to_string(i);
            if (std::hash<std::string>{}(group_id) %
                    kMetadataShardCountForTest !=
                key_shard) {
                return group_id;
            }
        }
        return key + "_fallback_group";
    }

    void PutCompletedObject(MasterService& service, const UUID& client_id,
                            const std::string& key,
                            const ReplicateConfig& config,
                            uint64_t slice_length = 1024) const {
        auto put_start = service.PutStart(client_id, key, TenantId::Default(),
                                          slice_length, config);
        ASSERT_TRUE(put_start.has_value())
            << "PutStart failed for key=" << key
            << ", error=" << toString(put_start.error());
        ASSERT_TRUE(service
                        .PutEnd(client_id, key, TenantId::Default(),
                                ReplicaType::MEMORY)
                        .has_value());
    }

    void PutCompletedObject(MasterService& service, const UUID& client_id,
                            const std::string& key, const TenantId& tenant_id,
                            const ReplicateConfig& config,
                            uint64_t slice_length = 1024) const {
        auto put_start =
            service.PutStart(client_id, key, tenant_id, slice_length, config);
        ASSERT_TRUE(put_start.has_value())
            << "PutStart failed for key=" << key << ", tenant_id=" << tenant_id
            << ", error=" << toString(put_start.error());
        ASSERT_TRUE(
            service.PutEnd(client_id, key, tenant_id, ReplicaType::MEMORY)
                .has_value());
    }

    bool ExecutePendingMoveTasks(MasterService& service,
                                 const UUID& client_id) const {
        auto fetched = service.FetchTasks(client_id, /*batch_size=*/16);
        EXPECT_TRUE(fetched.has_value());
        if (!fetched.has_value() || fetched->empty()) {
            return false;
        }

        bool processed = false;
        for (const auto& assignment : *fetched) {
            if (assignment.type != TaskType::REPLICA_MOVE) {
                continue;
            }

            ReplicaMovePayload payload;
            struct_json::from_json(payload, assignment.payload);

            const TenantId tenant_id(payload.tenant_id);
            EXPECT_TRUE(tenant_id.IsValid());
            if (!tenant_id.IsValid()) {
                return false;
            }
            auto move_start =
                service.MoveStart(client_id, payload.key, tenant_id,
                                  payload.source, payload.target);
            EXPECT_TRUE(move_start.has_value());
            EXPECT_TRUE(
                service.MoveEnd(client_id, payload.key, tenant_id).has_value());

            TaskCompleteRequest complete_request;
            complete_request.id = assignment.id;
            complete_request.status = TaskStatus::SUCCESS;
            complete_request.message = "move_done";
            EXPECT_TRUE(service.MarkTaskToComplete(client_id, complete_request)
                            .has_value());
            processed = true;
        }
        return processed;
    }

    bool FailPendingMoveTasks(MasterService& service,
                              const UUID& client_id) const {
        auto fetched = service.FetchTasks(client_id, /*batch_size=*/16);
        EXPECT_TRUE(fetched.has_value());
        if (!fetched.has_value() || fetched->empty()) {
            return false;
        }

        bool processed = false;
        for (const auto& assignment : *fetched) {
            if (assignment.type != TaskType::REPLICA_MOVE) {
                continue;
            }

            TaskCompleteRequest complete_request;
            complete_request.id = assignment.id;
            complete_request.status = TaskStatus::FAILED;
            complete_request.message = "move_failed";
            EXPECT_TRUE(service.MarkTaskToComplete(client_id, complete_request)
                            .has_value());
            processed = true;
        }
        return processed;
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

    std::vector<Replica::Descriptor> replica_list;
    std::vector<std::string> policy_files_;
    size_t next_policy_file_ = 0;

    void TearDown() override {
        for (const auto& path : policy_files_) {
            std::error_code ec;
            std::filesystem::remove(path, ec);
        }
        google::ShutdownGoogleLogging();
    }
};

TEST_F(MasterServiceTest, ObjectChecksumIsStoredAndClearedByUpsert) {
    MasterService service;
    const auto segment = PrepareSimpleSegment(service, "checksum_segment");
    const std::string key = "checksum_key";
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "checksum_segment";

    ASSERT_TRUE(
        service
            .PutStart(segment.client_id, key, TenantId::Default(), 1024, config)
            .has_value());
    constexpr uint64_t kChecksum = 0;
    ASSERT_TRUE(service
                    .PutEnd(segment.client_id, ObjectMeta{key, kChecksum},
                            TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());

    auto query = service.GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(query.has_value());
    ASSERT_TRUE(query->object_checksum.has_value());
    EXPECT_EQ(*query->object_checksum, kChecksum);

    ASSERT_TRUE(service
                    .UpsertStart(segment.client_id, key, TenantId::Default(),
                                 1024, config)
                    .has_value());
    ASSERT_TRUE(service
                    .UpsertEnd(segment.client_id, ObjectMeta{key, std::nullopt},
                               TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());
    query = service.GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(query.has_value());
    EXPECT_FALSE(query->object_checksum.has_value());
}

TEST(TenantScopedStorageKeyTest, RoundTripsAndParsesLegacyKeys) {
    const auto scoped =
        TenantId("tenant:with:colon").MakeScopedKey("path/key:with:colon");
    EXPECT_NE(scoped.find('\0'), std::string::npos);

    auto [tenant_id, key] = TenantId::ParseScopedKey(scoped);
    EXPECT_EQ(tenant_id.value(), "tenant:with:colon");
    EXPECT_EQ(key, "path/key:with:colon");

    auto [default_tenant, default_key] = TenantId::ParseScopedKey("raw_key");
    EXPECT_EQ(default_tenant.value(), TenantId::kDefaultValue);
    EXPECT_EQ(default_key, "raw_key");

    std::string legacy = "legacy_tenant";
    legacy.push_back('\0');
    legacy.append("legacy_key");
    auto [legacy_tenant, legacy_key] = TenantId::ParseScopedKey(legacy);
    EXPECT_EQ(legacy_tenant.value(), "legacy_tenant");
    EXPECT_EQ(legacy_key, "legacy_key");
}

std::string GenerateKeyForSegment(const UUID& client_id,
                                  const std::unique_ptr<MasterService>& service,
                                  const std::string& segment_name) {
    static std::atomic<uint64_t> counter(0);

    while (true) {
        std::string key = "key_" + std::to_string(counter.fetch_add(1));
        std::vector<Replica::Descriptor> replica_list;

        // Check if the key already exists.
        auto exist_result = service->ExistKey(key, TenantId::Default());
        if (exist_result.has_value() && exist_result.value()) {
            continue;  // Retry if the key already exists
        }

        // Attempt to put the key.
        auto put_result = service->PutStart(client_id, key, TenantId::Default(),
                                            {1024}, {.replica_num = 1});
        if (put_result.has_value()) {
            replica_list = std::move(put_result.value());
        }
        ErrorCode code =
            put_result.has_value() ? ErrorCode::OK : put_result.error();

        if (code == ErrorCode::OBJECT_ALREADY_EXISTS) {
            continue;  // Retry if the key already exists
        }
        if (code != ErrorCode::OK) {
            throw std::runtime_error("PutStart failed with code: " +
                                     std::to_string(static_cast<int>(code)));
        }
        auto put_end_result = service->PutEnd(
            client_id, key, TenantId::Default(), ReplicaType::MEMORY);
        if (!put_end_result.has_value()) {
            throw std::runtime_error("PutEnd failed");
        }
        if (replica_list[0]
                .get_memory_descriptor()
                .buffer_descriptor.transport_endpoint_ == segment_name) {
            return key;
        }
        // Clean up failed attempt
        auto remove_result = service->Remove(key, TenantId::Default());
        if (!remove_result.has_value()) {
            // Ignore cleanup failure
        }
    }
}

TEST_F(MasterServiceTest, MountUnmountSegmentWithCachelibAllocator) {
    // Create a MasterService instance for testing.
    auto service_config =
        MasterServiceConfig::builder()
            .set_memory_allocator(BufferAllocatorType::CACHELIB)
            .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    auto segment = MakeSegment();
    UUID client_id = generate_uuid();
    const auto original_base = segment.base;
    const auto original_size = segment.size;

    // Test invalid parameters.
    // Invalid buffer address (0).
    segment.base = 0;
    segment.size = original_size;
    auto mount_result1 = service_->MountSegment(segment, client_id);
    EXPECT_FALSE(mount_result1.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, mount_result1.error());

    // Invalid segment size (0).
    segment.base = original_base;
    segment.size = 0;
    auto mount_result2 = service_->MountSegment(segment, client_id);
    EXPECT_FALSE(mount_result2.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, mount_result2.error());

    // Base is not aligned
    segment.base = original_base + 1;
    segment.size = original_size;
    auto mount_result3 = service_->MountSegment(segment, client_id);
    EXPECT_FALSE(mount_result3.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, mount_result3.error());

    // Size is not aligned
    segment.base = original_base;
    segment.size = original_size + 1;
    auto mount_result4 = service_->MountSegment(segment, client_id);
    EXPECT_FALSE(mount_result4.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, mount_result4.error());

    // Test normal mount operation.
    segment.base = original_base;
    segment.size = original_size;
    auto mount_result5 = service_->MountSegment(segment, client_id);
    EXPECT_TRUE(mount_result5.has_value());

    // Test mounting the same segment again (idempotent request should succeed).
    auto mount_result6 = service_->MountSegment(segment, client_id);
    EXPECT_TRUE(mount_result6.has_value());

    // Test unmounting the segment.
    auto unmount_result1 = service_->UnmountSegment(segment.id, client_id);
    EXPECT_TRUE(unmount_result1.has_value());

    // Test unmounting the same segment again (idempotent request should
    // succeed).
    auto unmount_result2 = service_->UnmountSegment(segment.id, client_id);
    EXPECT_TRUE(unmount_result2.has_value());

    // Test unmounting a non-existent segment (idempotent request should
    // succeed).
    UUID non_existent_id = generate_uuid();
    auto unmount_result3 = service_->UnmountSegment(non_existent_id, client_id);
    EXPECT_TRUE(unmount_result3.has_value());

    // Test remounting after unmount.
    auto mount_result7 = service_->MountSegment(segment, client_id);
    EXPECT_TRUE(mount_result7.has_value());
    auto unmount_result4 = service_->UnmountSegment(segment.id, client_id);
    EXPECT_TRUE(unmount_result4.has_value());
}

TEST_F(MasterServiceTest, MountUnmountSegmentWithOffsetAllocator) {
    // Create a MasterService instance for testing.
    auto service_config = MasterServiceConfig::builder()
                              .set_memory_allocator(BufferAllocatorType::OFFSET)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    auto segment = MakeSegment();
    UUID client_id = generate_uuid();
    const auto original_base = segment.base;
    const auto original_size = segment.size;

    // Test invalid parameters.
    // Invalid buffer address (0).
    segment.base = 0;
    segment.size = original_size;
    auto mount_result1 = service_->MountSegment(segment, client_id);
    EXPECT_FALSE(mount_result1.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, mount_result1.error());

    // Invalid segment size (0).
    segment.base = original_base;
    segment.size = 0;
    auto mount_result2 = service_->MountSegment(segment, client_id);
    EXPECT_FALSE(mount_result2.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, mount_result2.error());

    // Test normal mount operation.
    segment.base = original_base;
    segment.size = original_size;
    auto mount_result5 = service_->MountSegment(segment, client_id);
    EXPECT_TRUE(mount_result5.has_value());

    // Test mounting the same segment again (idempotent request should succeed).
    auto mount_result6 = service_->MountSegment(segment, client_id);
    EXPECT_TRUE(mount_result6.has_value());

    // Test unmounting the segment.
    auto unmount_result1 = service_->UnmountSegment(segment.id, client_id);
    EXPECT_TRUE(unmount_result1.has_value());

    // Test unmounting the same segment again (idempotent request should
    // succeed).
    auto unmount_result2 = service_->UnmountSegment(segment.id, client_id);
    EXPECT_TRUE(unmount_result2.has_value());

    // Test unmounting a non-existent segment (idempotent request should
    // succeed).
    UUID non_existent_id = generate_uuid();
    auto unmount_result3 = service_->UnmountSegment(non_existent_id, client_id);
    EXPECT_TRUE(unmount_result3.has_value());

    // Test remounting after unmount.
    auto mount_result7 = service_->MountSegment(segment, client_id);
    EXPECT_TRUE(mount_result7.has_value());
    auto unmount_result4 = service_->UnmountSegment(segment.id, client_id);
    EXPECT_TRUE(unmount_result4.has_value());
}

TEST_F(MasterServiceTest, RandomMountUnmountSegment) {
    // Create a MasterService instance for testing.
    std::unique_ptr<MasterService> service_(new MasterService());
    // Define a constant buffer address for the segment.
    constexpr size_t kBufferAddress = 0x300000000;
    // Define the name of the test segment.
    std::string segment_name = "test_random_segment";
    UUID segment_id = generate_uuid();
    UUID client_id = generate_uuid();
    size_t times = 10;
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<> dis(1, 10);
    while (times--) {
        int random_number = dis(gen);
        // Define the size of the segment (16MB).
        size_t kSegmentSize = 1024 * 1024 * 16 * random_number;

        auto segment = MakeSegment(segment_name, kBufferAddress, kSegmentSize);
        segment.id = segment_id;

        // Test remounting after unmount.
        auto mount_result = service_->MountSegment(segment, client_id);
        EXPECT_TRUE(mount_result.has_value());
        auto unmount_result = service_->UnmountSegment(segment.id, client_id);
        EXPECT_TRUE(unmount_result.has_value());
    }
}

TEST_F(MasterServiceTest, ConcurrentMountUnmount) {
    std::unique_ptr<MasterService> service_(new MasterService());
    constexpr size_t num_threads = 4;
    constexpr size_t iterations = 100;
    std::vector<std::thread> threads;
    std::atomic<int> success_count{0};

    // Launch multiple threads to mount/unmount segments concurrently
    for (size_t i = 0; i < num_threads; i++) {
        threads.emplace_back([&service_, i, &success_count, this]() {
            auto segment =
                MakeSegment("segment_" + std::to_string(i),
                            0x300000000 + i * 0x10000000, 16 * 1024 * 1024);
            UUID client_id = generate_uuid();

            for (size_t j = 0; j < iterations; j++) {
                auto mount_result = service_->MountSegment(segment, client_id);
                if (mount_result.has_value()) {
                    auto unmount_result =
                        service_->UnmountSegment(segment.id, client_id);
                    EXPECT_TRUE(unmount_result.has_value());
                    success_count++;
                }
            }
        });
    }

    // Wait for all threads to complete
    for (auto& thread : threads) {
        thread.join();
    }

    // Verify that some mount/unmount operations succeeded
    EXPECT_GT(success_count, 0);
}

TEST_F(MasterServiceTest, PutStartInvalidParams) {
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    std::string key = "test_key";
    ReplicateConfig config;

    // Test invalid replica config
    config.replica_num = 0;
    config.nof_replica_num = 0;
    auto put_result1 =
        service_->PutStart(client_id, key, TenantId::Default(), 1024, config);
    EXPECT_FALSE(put_result1.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, put_result1.error());

    // Test zero slice_length
    config.replica_num = 1;
    auto put_result2 =
        service_->PutStart(client_id, key, TenantId::Default(), 0, config);
    EXPECT_FALSE(put_result2.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, put_result2.error());

    // Test prefer_alloc_in_same_node with nof replicas
    config.nof_replica_num = 1;
    config.prefer_alloc_in_same_node = true;
    auto put_result3 =
        service_->PutStart(client_id, key, TenantId::Default(), 1024, config);
    EXPECT_FALSE(put_result3.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, put_result3.error());
}

TEST_F(MasterServiceTest, SoftPinRequestValidation) {
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_soft_pin_ttl(50)
                              .set_max_kv_soft_pin_ttl(100)
                              .build();
    std::unique_ptr<MasterService> service(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service);
    const UUID client_id = generate_uuid();

    ReplicateConfig config;
    config.soft_pin_ttl_ms = 10;
    auto preserve_with_ttl = service->PutStart(
        client_id, "preserve_with_ttl", TenantId::Default(), 1024, config);
    ASSERT_FALSE(preserve_with_ttl.has_value());
    EXPECT_EQ(preserve_with_ttl.error(), ErrorCode::INVALID_PARAMS);

    config.soft_pin_action = SoftPinAction::DISABLE;
    auto disable_with_ttl = service->PutStart(
        client_id, "disable_with_ttl", TenantId::Default(), 1024, config);
    ASSERT_FALSE(disable_with_ttl.has_value());
    EXPECT_EQ(disable_with_ttl.error(), ErrorCode::INVALID_PARAMS);

    config.soft_pin_action = SoftPinAction::ENABLE;
    config.soft_pin_ttl_ms = 101;
    auto over_limit = service->PutStart(client_id, "over_limit",
                                        TenantId::Default(), 1024, config);
    ASSERT_FALSE(over_limit.has_value());
    EXPECT_EQ(over_limit.error(), ErrorCode::INVALID_PARAMS);

    config.soft_pin_action = static_cast<SoftPinAction>(255);
    config.soft_pin_ttl_ms.reset();
    auto invalid_action = service->PutStart(client_id, "invalid_action",
                                            TenantId::Default(), 1024, config);
    ASSERT_FALSE(invalid_action.has_value());
    EXPECT_EQ(invalid_action.error(), ErrorCode::INVALID_PARAMS);

    const int64_t baseline =
        MasterMetricManager::instance().get_soft_pin_key_count();
    config.soft_pin_action = SoftPinAction::ENABLE;
    config.soft_pin_ttl_ms = 0;
    ASSERT_TRUE(
        service
            ->PutStart(client_id, "zero_ttl", TenantId::Default(), 1024, config)
            .has_value());
    ASSERT_TRUE(service
                    ->PutEnd(client_id, "zero_ttl", TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());
    EXPECT_FALSE(GetSoftPinDeadline(*service, "zero_ttl").has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);
}

TEST_F(MasterServiceTest, SoftPinMasterConfigRejectsDefaultAboveMaximum) {
    auto invalid_config = MasterServiceConfig::builder()
                              .set_default_kv_soft_pin_ttl(101)
                              .set_max_kv_soft_pin_ttl(100)
                              .build();
    EXPECT_THROW(MasterService service(invalid_config), std::invalid_argument);
}

TEST_F(MasterServiceTest, SoftPinDeadlineCalculationSaturatesAtMaximum) {
    using Clock = std::chrono::system_clock;

    const auto normal_now = Clock::time_point(std::chrono::seconds(10));
    EXPECT_EQ(ComputeSoftPinDeadlineForTest(normal_now, 25),
              normal_now + std::chrono::milliseconds(25));
    EXPECT_EQ(ComputeSoftPinDeadlineForTest(
                  normal_now, std::numeric_limits<uint64_t>::max()),
              Clock::time_point::max());

    const auto near_max =
        Clock::time_point::max() - std::chrono::milliseconds(5);
    EXPECT_EQ(ComputeSoftPinDeadlineForTest(near_max, 10),
              Clock::time_point::max());
}

#ifdef USE_NOF
TEST_F(MasterServiceTest, PutEndAllCompletesMemoryAndNoFReplicas) {
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto mem_context = PrepareSimpleSegment(*service_);
    NoFSegment nof_segment = MakeNoFSegment();
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service_->MountNoFSegment(nof_segment, client_id).has_value());

    ReplicateConfig config;
    config.replica_num = 1;
    config.nof_replica_num = 1;
    auto put_start_result = service_->PutStart(
        client_id, "test_key_all", TenantId::Default(), 1024, config);
    ASSERT_TRUE(put_start_result.has_value());

    auto put_end_result = service_->PutEnd(
        client_id, "test_key_all", TenantId::Default(), ReplicaType::ALL);
    ASSERT_TRUE(put_end_result.has_value());

    auto get_replica_result =
        service_->GetReplicaList("test_key_all", TenantId::Default());
    ASSERT_TRUE(get_replica_result.has_value());

    bool has_complete_memory = false;
    bool has_complete_nof = false;
    for (const auto& replica : get_replica_result->replicas) {
        if (replica.is_memory_replica() &&
            replica.status == ReplicaStatus::COMPLETE) {
            has_complete_memory = true;
        }
        if (replica.is_nof_replica() &&
            replica.status == ReplicaStatus::COMPLETE) {
            has_complete_nof = true;
        }
    }
    EXPECT_TRUE(has_complete_memory);
    EXPECT_TRUE(has_complete_nof);
}

TEST_F(MasterServiceTest, PutEndMemoryDoesNotCompleteNoFReplica) {
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto mem_context = PrepareSimpleSegment(*service_);
    NoFSegment nof_segment =
        MakeNoFSegment("test_nof_segment_2", "test_nof_segment_endpoint_2");
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service_->MountNoFSegment(nof_segment, client_id).has_value());

    ReplicateConfig config;
    config.replica_num = 1;
    config.nof_replica_num = 1;
    auto put_start_result = service_->PutStart(
        client_id, "test_key_split", TenantId::Default(), 1024, config);
    ASSERT_TRUE(put_start_result.has_value());

    auto put_end_result = service_->PutEnd(
        client_id, "test_key_split", TenantId::Default(), ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    auto get_replica_result =
        service_->GetReplicaList("test_key_split", TenantId::Default());
    ASSERT_TRUE(get_replica_result.has_value());
    ASSERT_EQ(get_replica_result->replicas.size(), 1u);
    EXPECT_TRUE(get_replica_result->replicas[0].is_memory_replica());
    EXPECT_EQ(get_replica_result->replicas[0].status, ReplicaStatus::COMPLETE);

    auto put_revoke_result = service_->PutRevoke(
        client_id, "test_key_split", TenantId::Default(), ReplicaType::NOF_SSD);
    ASSERT_TRUE(put_revoke_result.has_value());

    auto final_replica_result =
        service_->GetReplicaList("test_key_split", TenantId::Default());
    ASSERT_TRUE(final_replica_result.has_value());
    ASSERT_EQ(final_replica_result->replicas.size(), 1u);
    EXPECT_TRUE(final_replica_result->replicas[0].is_memory_replica());
    EXPECT_EQ(final_replica_result->replicas[0].status,
              ReplicaStatus::COMPLETE);
}

TEST_F(MasterServiceTest, PartialRevokePreservesPendingSoftPin) {
    std::unique_ptr<MasterService> service(new MasterService());
    [[maybe_unused]] const auto mem_context = PrepareSimpleSegment(*service);
    NoFSegment nof_segment =
        MakeNoFSegment("soft_pin_nof", "soft_pin_nof_endpoint");
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service->MountNoFSegment(nof_segment, client_id).has_value());

    const int64_t baseline =
        MasterMetricManager::instance().get_soft_pin_key_count();
    ReplicateConfig config;
    config.replica_num = 1;
    config.nof_replica_num = 1;
    config.soft_pin_action = SoftPinAction::ENABLE;
    ASSERT_TRUE(service
                    ->PutStart(client_id, "partial_revoke_soft_pin",
                               TenantId::Default(), 1024, config)
                    .has_value());
    ASSERT_TRUE(service
                    ->PutRevoke(client_id, "partial_revoke_soft_pin",
                                TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);

    ASSERT_TRUE(service
                    ->PutEnd(client_id, "partial_revoke_soft_pin",
                             TenantId::Default(), ReplicaType::NOF_SSD)
                    .has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline + 1);
    EXPECT_TRUE(
        GetSoftPinDeadline(*service, "partial_revoke_soft_pin").has_value());
}

TEST_F(MasterServiceTest, LaterReplicaEndDoesNotRefreshSoftPin) {
    std::unique_ptr<MasterService> service(new MasterService());
    [[maybe_unused]] const auto mem_context = PrepareSimpleSegment(*service);
    NoFSegment nof_segment =
        MakeNoFSegment("soft_pin_later_end", "soft_pin_later_end_endpoint");
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service->MountNoFSegment(nof_segment, client_id).has_value());

    ReplicateConfig config;
    config.replica_num = 1;
    config.nof_replica_num = 1;
    config.soft_pin_action = SoftPinAction::ENABLE;
    ASSERT_TRUE(service
                    ->PutStart(client_id, "later_end_soft_pin",
                               TenantId::Default(), 1024, config)
                    .has_value());
    ASSERT_TRUE(service
                    ->PutEnd(client_id, "later_end_soft_pin",
                             TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());
    const auto first_deadline =
        GetSoftPinDeadline(*service, "later_end_soft_pin");
    ASSERT_TRUE(first_deadline.has_value());

    ASSERT_TRUE(service
                    ->PutEnd(client_id, "later_end_soft_pin",
                             TenantId::Default(), ReplicaType::NOF_SSD)
                    .has_value());
    EXPECT_EQ(GetSoftPinDeadline(*service, "later_end_soft_pin"),
              first_deadline);
}

TEST_F(MasterServiceTest, PutStartOnePlusOneAllowsSingleAllocatedReplica) {
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto mem_context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    ReplicateConfig config;
    config.replica_num = 1;
    config.nof_replica_num = 1;
    auto put_start_result = service_->PutStart(
        client_id, "test_key_one_plus_one", TenantId::Default(), 1024, config);
    ASSERT_TRUE(put_start_result.has_value());
    ASSERT_EQ(put_start_result->size(), 1u);
    EXPECT_TRUE(put_start_result->front().is_memory_replica());
}
#endif

TEST_F(MasterServiceTest, DfsPutEndAllAndUpsertTopologyAreAtomic) {
    const auto dfs_root = (std::filesystem::temp_directory_path() /
                           ("master_dfs_sync_" + std::to_string(::getpid())))
                              .string();
    std::filesystem::create_directories(dfs_root);
    ScopedEnvVar enable_dfs("MOONCAKE_ENABLE_DFS", "1");
    ScopedEnvVar fs_adapter("MOONCAKE_DFS_FS_ADAPTER", "posix");
    ScopedEnvVar root_dir("MOONCAKE_DFS_ROOT_DIR", dfs_root.c_str());
    ScopedEnvVar shard_count("MOONCAKE_DFS_SHARD_COUNT", "1");
    ScopedEnvVar shard_capacity("MOONCAKE_DFS_SHARD_CAPACITY", "1048576");
    ScopedEnvVar alignment("MOONCAKE_DFS_ALIGNMENT", "4096");
    ScopedEnvVar eviction("MOONCAKE_DFS_EVICTION_ENABLED", "0");
    ScopedEnvVar deferred_free("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
    ScopedEnvVar single_tenant("MOONCAKE_DFS_SINGLE_TENANT", "true");

    {
        MasterService service;
        const auto context = PrepareSimpleSegment(service);
        ReplicateConfig config;
        config.replica_num = 1;
        config.dfs_replica_num = 1;

        auto start = service.PutStart(context.client_id, "dfs_atomic",
                                      TenantId::Default(), 4096, config);
        ASSERT_TRUE(start.has_value());
        ASSERT_EQ(start->size(), 2);
        ASSERT_TRUE(service
                        .PutEnd(context.client_id, "dfs_atomic",
                                TenantId::Default(), ReplicaType::ALL)
                        .has_value());

        auto query = service.GetReplicaList("dfs_atomic", TenantId::Default());
        ASSERT_TRUE(query.has_value());
        ASSERT_EQ(query->replicas.size(), 2);
        for (const auto& replica : query->replicas) {
            EXPECT_EQ(replica.status, ReplicaStatus::COMPLETE);
        }

        ReplicateConfig mismatched_config;
        mismatched_config.replica_num = 1;
        auto upsert =
            service.UpsertStart(context.client_id, "dfs_atomic",
                                TenantId::Default(), 4096, mismatched_config);
        ASSERT_FALSE(upsert.has_value());
        EXPECT_EQ(upsert.error(), ErrorCode::INVALID_PARAMS);

        query = service.GetReplicaList("dfs_atomic", TenantId::Default());
        ASSERT_TRUE(query.has_value());
        ASSERT_EQ(query->replicas.size(), 2);
        for (const auto& replica : query->replicas) {
            EXPECT_EQ(replica.status, ReplicaStatus::COMPLETE);
        }

        auto revoke_start = service.PutStart(context.client_id, "dfs_revoke",
                                             TenantId::Default(), 4096, config);
        ASSERT_TRUE(revoke_start.has_value());
        ASSERT_TRUE(service
                        .PutRevoke(context.client_id, "dfs_revoke",
                                   TenantId::Default(), ReplicaType::ALL)
                        .has_value());
        auto revoked =
            service.GetReplicaList("dfs_revoke", TenantId::Default());
        ASSERT_FALSE(revoked.has_value());
        EXPECT_EQ(revoked.error(), ErrorCode::OBJECT_NOT_FOUND);
    }

    {
        MasterService service(MakeStrictTenantConfig({"default"}));
        const auto context = PrepareSimpleSegment(service);
        ReplicateConfig dfs_config;
        dfs_config.replica_num = 1;
        dfs_config.dfs_replica_num = 1;

        auto failed = service.PutStart(context.client_id, "dfs_quota_failure",
                                       TenantId::Default(),
                                       kStrictTenantQuotaBytes, dfs_config);
        ASSERT_FALSE(failed.has_value());
        EXPECT_EQ(failed.error(), ErrorCode::NO_AVAILABLE_HANDLE);

        ReplicateConfig memory_config;
        memory_config.replica_num = 1;
        auto retry = service.PutStart(
            context.client_id, "quota_after_dfs_failure", TenantId::Default(),
            kStrictTenantQuotaBytes, memory_config);
        ASSERT_TRUE(retry.has_value()) << toString(retry.error());
        ASSERT_TRUE(service
                        .PutRevoke(context.client_id, "quota_after_dfs_failure",
                                   TenantId::Default(), ReplicaType::ALL)
                        .has_value());
    }
    std::error_code ec;
    std::filesystem::remove_all(dfs_root, ec);
}

TEST_F(MasterServiceTest, DfsEvictionSplitsAcceptedAndRejectedCandidates) {
    auto run_case = [&](const std::string& case_name,
                        const std::vector<size_t>& leased_indexes,
                        const std::vector<std::optional<size_t>>&
                            expected_replica_counts,
                        bool evict_memory_first = false) {
        const auto dfs_root = (std::filesystem::temp_directory_path() /
                               ("master_dfs_evict_" +
                                std::to_string(::getpid()) + "_" + case_name))
                                  .string();
        std::filesystem::create_directories(dfs_root);
        ScopedEnvVar enable_dfs("MOONCAKE_ENABLE_DFS", "1");
        ScopedEnvVar fs_adapter("MOONCAKE_DFS_FS_ADAPTER", "posix");
        ScopedEnvVar root_dir("MOONCAKE_DFS_ROOT_DIR", dfs_root.c_str());
        ScopedEnvVar shard_count("MOONCAKE_DFS_SHARD_COUNT", "1");
        ScopedEnvVar shard_capacity("MOONCAKE_DFS_SHARD_CAPACITY", "32768");
        ScopedEnvVar alignment("MOONCAKE_DFS_ALIGNMENT", "4096");
        // Keep the background path disabled so the test drives one exact
        // transaction through the public test hook.
        ScopedEnvVar eviction("MOONCAKE_DFS_EVICTION_ENABLED", "0");
        ScopedEnvVar high_watermark("MOONCAKE_DFS_EVICTION_HIGH_WATERMARK",
                                    "0.9");
        ScopedEnvVar low_watermark("MOONCAKE_DFS_EVICTION_LOW_WATERMARK",
                                   "0.7");
        ScopedEnvVar deferred_free("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
        ScopedEnvVar single_tenant("MOONCAKE_DFS_SINGLE_TENANT", "true");

        {
            MasterService service;
            const auto context = PrepareSimpleSegment(service);
            ReplicateConfig config;
            config.replica_num = 1;
            config.dfs_replica_num = 1;

            std::vector<std::string> keys;
            for (int i = 0; i < 4; ++i) {
                keys.push_back("dfs_evict_" + std::to_string(i));
                auto start = service.PutStart(context.client_id, keys.back(),
                                              TenantId::Default(), 100, config);
                ASSERT_TRUE(start.has_value()) << "allocation " << i;
                ASSERT_TRUE(service
                                .PutEnd(context.client_id, keys.back(),
                                        TenantId::Default(), ReplicaType::ALL)
                                .has_value());
            }

            for (const size_t index : leased_indexes) {
                ASSERT_LT(index, keys.size());
                ASSERT_TRUE(
                    service.GetReplicaList(keys[index], TenantId::Default())
                        .has_value());
            }

            if (evict_memory_first) {
                service.RunBatchEvictForTesting(1.0, 1.0);
            }
            service.RunDfsEvictionForTesting();

            for (size_t i = 0; i < keys.size(); ++i) {
                auto result =
                    service.GetReplicaList(keys[i], TenantId::Default());
                if (!expected_replica_counts[i].has_value()) {
                    ASSERT_FALSE(result.has_value()) << "key=" << keys[i];
                    EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND)
                        << "key=" << keys[i];
                    continue;
                }
                ASSERT_TRUE(result.has_value());
                EXPECT_EQ(result->replicas.size(), *expected_replica_counts[i])
                    << "key=" << keys[i];
            }

            if (evict_memory_first) {
                auto reclaimed =
                    service.PutStart(context.client_id, "dfs_evict_reclaimed",
                                     TenantId::Default(), 100, config);
                ASSERT_TRUE(reclaimed.has_value()) << reclaimed.error();
                ASSERT_TRUE(
                    service
                        .PutRevoke(context.client_id, "dfs_evict_reclaimed",
                                   TenantId::Default(), ReplicaType::ALL)
                        .has_value());
            }
        }

        std::error_code ec;
        std::filesystem::remove_all(dfs_root, ec);
    };

    run_case("commit", {}, {1, 1, 2, 2});
    run_case("reject", {0, 1, 2, 3}, {2, 2, 2, 2});
    // k1 shares the first prepared batch with k0. Rejecting k1 must not roll
    // back k0, and the same high-watermark trigger must continue to k2 so the
    // shard reaches its low watermark.
    run_case("mixed", {1}, {1, 2, 1, 2});
    // Memory eviction may leave DFS as the only remaining replica. DFS
    // eviction must still reclaim those allocations and erase metadata for
    // objects whose final replica was removed.
    run_case("last_replica", {},
             {std::nullopt, std::nullopt, size_t{1}, size_t{1}}, true);
}

TEST_F(MasterServiceTest, PutStartGroupIdsValidation) {
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    ReplicateConfig config;
    config.replica_num = 1;

    config.group_ids = std::vector<std::string>{};
    auto empty_group_ids = service_->PutStart(
        client_id, "empty_group_ids", TenantId::Default(), 1024, config);
    EXPECT_FALSE(empty_group_ids.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, empty_group_ids.error());

    config.group_ids = std::vector<std::string>{"g0", "g1"};
    auto too_many_group_ids = service_->PutStart(
        client_id, "too_many_group_ids", TenantId::Default(), 1024, config);
    EXPECT_FALSE(too_many_group_ids.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, too_many_group_ids.error());

    config.group_ids = std::vector<std::string>{""};
    auto ungrouped = service_->PutStart(client_id, "explicit_ungrouped",
                                        TenantId::Default(), 1024, config);
    ASSERT_TRUE(ungrouped.has_value());
    ASSERT_TRUE(service_
                    ->PutEnd(client_id, "explicit_ungrouped",
                             TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());
    auto exists = service_->ExistKey("explicit_ungrouped", TenantId::Default());
    ASSERT_TRUE(exists.has_value());
    EXPECT_TRUE(exists.value());
}

TEST_F(MasterServiceTest, GroupedObjectRoutesKeyLevelLookupAndRemove) {
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    const std::string key = "grouped_route_key";
    ReplicateConfig config;
    config.replica_num = 1;
    config.group_ids =
        std::vector<std::string>{FindGroupIdOnDifferentShard(key)};

    PutCompletedObject(*service_, client_id, key, config);

    auto exists = service_->ExistKey(key, TenantId::Default());
    ASSERT_TRUE(exists.has_value());
    EXPECT_TRUE(exists.value());
    EXPECT_TRUE(service_->GetReplicaList(key, TenantId::Default()).has_value());

    ASSERT_TRUE(
        service_->Remove(key, TenantId::Default(), /*force=*/true).has_value());
    auto exists_after_remove = service_->ExistKey(key, TenantId::Default());
    ASSERT_TRUE(exists_after_remove.has_value());
    EXPECT_FALSE(exists_after_remove.value());
}

TEST_F(MasterServiceTest, GroupRoutingIsTenantScopedForSameUserKey) {
    const std::string key = "tenant_grouped_shared_user_key";
    const TenantId tenant_a("tenant_group_route_a");
    const TenantId tenant_b("tenant_group_route_b");
    auto service_ = std::make_unique<MasterService>(
        MakeStrictTenantConfig({tenant_a.value(), tenant_b.value()}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    const std::string group_a = FindGroupIdOnDifferentShard(key);
    std::string group_b;
    for (int i = 0; i < 10000; ++i) {
        group_b = key + "_tenant_b_group_" + std::to_string(i);
        if (std::hash<std::string>{}(group_b) % 1024 !=
            std::hash<std::string>{}(group_a) % 1024) {
            break;
        }
    }

    ReplicateConfig config_a;
    config_a.replica_num = 1;
    config_a.group_ids = std::vector<std::string>{group_a};
    ReplicateConfig config_b;
    config_b.replica_num = 1;
    config_b.group_ids = std::vector<std::string>{group_b};

    ASSERT_TRUE(service_->PutStart(client_id, key, tenant_a, 1024, config_a)
                    .has_value());
    ASSERT_TRUE(service_->PutEnd(client_id, key, tenant_a, ReplicaType::MEMORY)
                    .has_value());
    ASSERT_TRUE(service_->PutStart(client_id, key, tenant_b, 2048, config_b)
                    .has_value());
    ASSERT_TRUE(service_->PutEnd(client_id, key, tenant_b, ReplicaType::MEMORY)
                    .has_value());

    EXPECT_TRUE(service_->ExistKey(key, tenant_a).value_or(false));
    EXPECT_TRUE(service_->ExistKey(key, tenant_b).value_or(false));
    EXPECT_TRUE(service_->GetReplicaList(key, tenant_a).has_value());
    EXPECT_TRUE(service_->GetReplicaList(key, tenant_b).has_value());

    ASSERT_TRUE(service_->Remove(key, tenant_a, /*force=*/true).has_value());
    EXPECT_FALSE(service_->GetReplicaList(key, tenant_a).has_value());
    EXPECT_TRUE(service_->GetReplicaList(key, tenant_b).has_value());
}

TEST_F(MasterServiceTest, StandbySnapshotRestorePreservesTenantScopedKeys) {
    const TenantId tenant_a("tenant_restore_a");
    const TenantId tenant_b("tenant_restore_b");
    MasterService service(
        MakeStrictTenantConfig({tenant_a.value(), tenant_b.value()}));
    const std::string key = "shared_restore_key";

    Replica replica(generate_uuid(), 128, "local://standby",
                    ReplicaStatus::COMPLETE);
    StandbyObjectMetadata metadata;
    metadata.client_id = generate_uuid();
    metadata.size = 128;
    metadata.replicas.push_back(replica.get_descriptor());

    ASSERT_TRUE(
        service
            .RestoreFromStandbySnapshot({{tenant_a.value(), key, metadata}},
                                        /*initial_oplog_sequence_id=*/0, {})
            .has_value());

    EXPECT_TRUE(service.ExistKey(key, tenant_a).value_or(false));
    EXPECT_FALSE(service.ExistKey(key, tenant_b).value_or(true));
    EXPECT_FALSE(service.ExistKey(key, TenantId::Default()).value_or(true));
}

TEST_F(MasterServiceTest, BatchGetReplicaListPreservesOrderWithGroupedKeys) {
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    const std::string grouped_key_a = "batch_get_grouped_a";
    const std::string missing_key = "batch_get_missing";
    const std::string ungrouped_key = "batch_get_ungrouped";
    const std::string grouped_key_b = "batch_get_grouped_b";
    const std::string pending_key = "batch_get_pending";

    ReplicateConfig grouped_config_a;
    grouped_config_a.replica_num = 1;
    grouped_config_a.group_ids =
        std::vector<std::string>{FindGroupIdOnDifferentShard(grouped_key_a)};
    PutCompletedObject(*service_, client_id, grouped_key_a, grouped_config_a);

    ReplicateConfig ungrouped_config;
    ungrouped_config.replica_num = 1;
    PutCompletedObject(*service_, client_id, ungrouped_key, ungrouped_config);

    ReplicateConfig grouped_config_b;
    grouped_config_b.replica_num = 1;
    grouped_config_b.group_ids =
        std::vector<std::string>{FindGroupIdOnDifferentShard(grouped_key_b)};
    PutCompletedObject(*service_, client_id, grouped_key_b, grouped_config_b);

    ASSERT_TRUE(service_
                    ->PutStart(client_id, pending_key, TenantId::Default(),
                               1024, ungrouped_config)
                    .has_value());

    const std::vector<std::string> keys = {
        grouped_key_a, missing_key, ungrouped_key, grouped_key_b, pending_key};
    auto results = service_->BatchGetReplicaList(keys, TenantId::Default());

    ASSERT_EQ(results.size(), keys.size());
    ASSERT_TRUE(results[0].has_value());
    EXPECT_FALSE(results[0]->replicas.empty());
    ASSERT_FALSE(results[1].has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, results[1].error());
    ASSERT_TRUE(results[2].has_value());
    EXPECT_FALSE(results[2]->replicas.empty());
    ASSERT_TRUE(results[3].has_value());
    EXPECT_FALSE(results[3]->replicas.empty());
    ASSERT_FALSE(results[4].has_value());
    EXPECT_EQ(ErrorCode::REPLICA_IS_NOT_READY, results[4].error());
}

TEST_F(MasterServiceTest, BatchGetReplicaListKeepsTenantIsolation) {
    const std::string key = "batch_get_tenant_shared_key";
    const TenantId tenant_a("batch_get_tenant_a");
    const TenantId tenant_b("batch_get_tenant_b");
    auto service_ = std::make_unique<MasterService>(
        MakeStrictTenantConfig({std::string(TenantId::kDefaultValue),
                                tenant_a.value(), tenant_b.value()}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    ReplicateConfig config_a;
    config_a.replica_num = 1;
    config_a.group_ids =
        std::vector<std::string>{FindGroupIdOnDifferentShard(key)};
    ASSERT_TRUE(service_->PutStart(client_id, key, tenant_a, 1024, config_a)
                    .has_value());
    ASSERT_TRUE(service_->PutEnd(client_id, key, tenant_a, ReplicaType::MEMORY)
                    .has_value());

    ReplicateConfig config_b;
    config_b.replica_num = 1;
    ASSERT_TRUE(service_->PutStart(client_id, key, tenant_b, 2048, config_b)
                    .has_value());
    ASSERT_TRUE(service_->PutEnd(client_id, key, tenant_b, ReplicaType::MEMORY)
                    .has_value());

    auto tenant_a_results = service_->BatchGetReplicaList({key}, tenant_a);
    auto tenant_b_results = service_->BatchGetReplicaList({key}, tenant_b);
    auto default_results =
        service_->BatchGetReplicaList({key}, TenantId::Default());

    ASSERT_EQ(tenant_a_results.size(), 1u);
    ASSERT_EQ(tenant_b_results.size(), 1u);
    ASSERT_EQ(default_results.size(), 1u);
    EXPECT_TRUE(tenant_a_results[0].has_value());
    EXPECT_TRUE(tenant_b_results[0].has_value());
    ASSERT_FALSE(default_results[0].has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, default_results[0].error());
}

TEST_F(MasterServiceTest, GetAllKeysListsOnlyRequestedTenant) {
    const TenantId tenant_a("tenant_get_all_keys_a");
    auto service_ = std::make_unique<MasterService>(MakeStrictTenantConfig(
        {std::string(TenantId::kDefaultValue), tenant_a.value()}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    const std::string shared_key = "shared_listing_key";
    const std::string default_only_key = "default_listing_key";
    const std::string tenant_only_key = "tenant_listing_key";

    ReplicateConfig config;
    config.replica_num = 1;
    ASSERT_TRUE(
        service_
            ->PutStart(client_id, shared_key, TenantId::Default(), 1024, config)
            .has_value());
    ASSERT_TRUE(service_
                    ->PutEnd(client_id, shared_key, TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());
    ASSERT_TRUE(service_
                    ->PutStart(client_id, default_only_key, TenantId::Default(),
                               1024, config)
                    .has_value());
    ASSERT_TRUE(service_
                    ->PutEnd(client_id, default_only_key, TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());
    ASSERT_TRUE(
        service_->PutStart(client_id, shared_key, tenant_a, 1024, config)
            .has_value());
    ASSERT_TRUE(
        service_->PutEnd(client_id, shared_key, tenant_a, ReplicaType::MEMORY)
            .has_value());
    ASSERT_TRUE(
        service_->PutStart(client_id, tenant_only_key, tenant_a, 1024, config)
            .has_value());
    ASSERT_TRUE(
        service_
            ->PutEnd(client_id, tenant_only_key, tenant_a, ReplicaType::MEMORY)
            .has_value());

    auto default_keys = service_->GetAllKeys(TenantId::Default());
    ASSERT_TRUE(default_keys.has_value());
    EXPECT_NE(std::find(default_keys->begin(), default_keys->end(), shared_key),
              default_keys->end());
    EXPECT_NE(
        std::find(default_keys->begin(), default_keys->end(), default_only_key),
        default_keys->end());
    EXPECT_EQ(
        std::find(default_keys->begin(), default_keys->end(), tenant_only_key),
        default_keys->end());

    auto tenant_keys = service_->GetAllKeys(tenant_a);
    ASSERT_TRUE(tenant_keys.has_value());
    EXPECT_NE(std::find(tenant_keys->begin(), tenant_keys->end(), shared_key),
              tenant_keys->end());
    EXPECT_NE(
        std::find(tenant_keys->begin(), tenant_keys->end(), tenant_only_key),
        tenant_keys->end());
    EXPECT_EQ(
        std::find(tenant_keys->begin(), tenant_keys->end(), default_only_key),
        tenant_keys->end());
}

TEST_F(MasterServiceTest,
       ConcurrentGroupedAndUngroupedFirstCreateDoesNotDuplicateMetadata) {
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    const std::string key = "concurrent_grouped_ungrouped_first_create";
    const TenantId tenant_id("tenant_concurrent_first_create");
    ReplicateConfig ungrouped_config;
    ungrouped_config.replica_num = 1;
    ReplicateConfig grouped_config;
    grouped_config.replica_num = 1;
    grouped_config.group_ids =
        std::vector<std::string>{FindGroupIdOnDifferentShard(key)};

    static constexpr size_t kThreadCount = 16;
    std::atomic<size_t> ready{0};
    std::atomic<bool> start{false};
    std::vector<int> put_start_success(kThreadCount, 0);
    std::vector<int> put_end_success(kThreadCount, 0);
    std::vector<std::thread> threads;
    threads.reserve(kThreadCount);

    for (size_t i = 0; i < kThreadCount; ++i) {
        threads.emplace_back([&, i]() {
            ready.fetch_add(1, std::memory_order_acq_rel);
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            const auto& config =
                (i % 2 == 0) ? grouped_config : ungrouped_config;
            auto put_start =
                service_->PutStart(client_id, key, tenant_id, 1024, config);
            put_start_success[i] = put_start.has_value() ? 1 : 0;
            if (put_start.has_value()) {
                put_end_success[i] = service_->PutEnd(client_id, key, tenant_id,
                                                      ReplicaType::MEMORY)
                                             .has_value()
                                         ? 1
                                         : 0;
            } else {
                EXPECT_EQ(ErrorCode::OBJECT_ALREADY_EXISTS, put_start.error());
            }
        });
    }

    while (ready.load(std::memory_order_acquire) < kThreadCount) {
        std::this_thread::yield();
    }
    start.store(true, std::memory_order_release);
    for (auto& thread : threads) {
        thread.join();
    }

    EXPECT_EQ(std::count(put_start_success.begin(), put_start_success.end(), 1),
              1);
    EXPECT_EQ(std::count(put_end_success.begin(), put_end_success.end(), 1), 1);
    EXPECT_EQ(service_->GetKeyCount(), 1u);
    EXPECT_TRUE(service_->GetReplicaList(key, tenant_id).has_value());
}

TEST_F(MasterServiceTest,
       ConcurrentDifferentGroupedFirstCreateDoesNotDuplicateMetadata) {
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    const std::string key = "concurrent_different_grouped_first_create";
    const TenantId tenant_id("tenant_concurrent_grouped_first_create");
    const std::string group_a = FindGroupIdOnDifferentShard(key);
    std::string group_b;
    for (int i = 0; i < 10000; ++i) {
        group_b = key + "_other_group_" + std::to_string(i);
        if (std::hash<std::string>{}(group_b) % 1024 !=
            std::hash<std::string>{}(group_a) % 1024) {
            break;
        }
    }
    ReplicateConfig config_a;
    config_a.replica_num = 1;
    config_a.group_ids = std::vector<std::string>{group_a};
    ReplicateConfig config_b;
    config_b.replica_num = 1;
    config_b.group_ids = std::vector<std::string>{group_b};

    static constexpr size_t kThreadCount = 16;
    std::atomic<size_t> ready{0};
    std::atomic<bool> start{false};
    std::vector<int> put_start_success(kThreadCount, 0);
    std::vector<int> put_end_success(kThreadCount, 0);
    std::vector<std::thread> threads;
    threads.reserve(kThreadCount);

    for (size_t i = 0; i < kThreadCount; ++i) {
        threads.emplace_back([&, i]() {
            ready.fetch_add(1, std::memory_order_acq_rel);
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            const auto& config = (i % 2 == 0) ? config_a : config_b;
            auto put_start =
                service_->PutStart(client_id, key, tenant_id, 1024, config);
            put_start_success[i] = put_start.has_value() ? 1 : 0;
            if (put_start.has_value()) {
                put_end_success[i] = service_->PutEnd(client_id, key, tenant_id,
                                                      ReplicaType::MEMORY)
                                             .has_value()
                                         ? 1
                                         : 0;
            } else {
                EXPECT_EQ(ErrorCode::OBJECT_ALREADY_EXISTS, put_start.error());
            }
        });
    }

    while (ready.load(std::memory_order_acquire) < kThreadCount) {
        std::this_thread::yield();
    }
    start.store(true, std::memory_order_release);
    for (auto& thread : threads) {
        thread.join();
    }

    EXPECT_EQ(std::count(put_start_success.begin(), put_start_success.end(), 1),
              1);
    EXPECT_EQ(std::count(put_end_success.begin(), put_end_success.end(), 1), 1);
    EXPECT_EQ(service_->GetKeyCount(), 1u);
    EXPECT_TRUE(service_->GetReplicaList(key, tenant_id).has_value());
}

TEST_F(MasterServiceTest, ExpiredGroupedPutCanBeReplacedByUngroupedPut) {
    auto service_config = MasterServiceConfig::builder()
                              .set_put_start_discard_timeout_sec(0)
                              .set_put_start_release_timeout_sec(1)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = context.client_id;

    const std::string key = "expired_grouped_put_to_ungrouped";
    ReplicateConfig grouped_config;
    grouped_config.replica_num = 1;
    grouped_config.group_ids =
        std::vector<std::string>{FindGroupIdOnDifferentShard(key)};

    ASSERT_TRUE(service_
                    ->PutStart(client_id, key, TenantId::Default(), 1024,
                               grouped_config)
                    .has_value());
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    ReplicateConfig ungrouped_config;
    ungrouped_config.replica_num = 1;
    auto put_start = service_->PutStart(client_id, key, TenantId::Default(),
                                        1024, ungrouped_config);
    ASSERT_TRUE(put_start.has_value()) << toString(put_start.error());
    ASSERT_TRUE(
        service_
            ->PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    EXPECT_TRUE(service_->ExistKey(key, TenantId::Default()).value_or(false));
}

TEST_F(MasterServiceTest, BatchRemoveUnregistersGroupedRoute) {
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    const std::string key = "batch_remove_grouped_route";
    ReplicateConfig grouped_config;
    grouped_config.replica_num = 1;
    grouped_config.group_ids =
        std::vector<std::string>{FindGroupIdOnDifferentShard(key)};
    PutCompletedObject(*service_, client_id, key, grouped_config);

    auto remove_results = service_->BatchRemove(
        std::vector<std::string>{key}, TenantId::Default(), /*force=*/true);
    ASSERT_EQ(remove_results.size(), 1u);
    ASSERT_TRUE(remove_results[0].has_value());

    ReplicateConfig ungrouped_config;
    ungrouped_config.replica_num = 1;
    PutCompletedObject(*service_, client_id, key, ungrouped_config);
    EXPECT_TRUE(service_->GetReplicaList(key, TenantId::Default()).has_value());
}

TEST_F(MasterServiceTest, RemoveByRegexUnregistersGroupedRoute) {
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    const std::string key = "regex_remove_grouped_route";
    ReplicateConfig grouped_config;
    grouped_config.replica_num = 1;
    grouped_config.group_ids =
        std::vector<std::string>{FindGroupIdOnDifferentShard(key)};
    PutCompletedObject(*service_, client_id, key, grouped_config);

    auto removed = service_->RemoveByRegex("^regex_remove_grouped_route$",
                                           TenantId::Default(),
                                           /*force=*/true);
    ASSERT_TRUE(removed.has_value());
    EXPECT_EQ(removed.value(), 1);

    ReplicateConfig ungrouped_config;
    ungrouped_config.replica_num = 1;
    PutCompletedObject(*service_, client_id, key, ungrouped_config);
    EXPECT_TRUE(service_->GetReplicaList(key, TenantId::Default()).has_value());
}

TEST_F(MasterServiceTest, GroupedLeaseRefreshNearExpiryProtectsCurrentMembers) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(200).build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    const std::string key_a = "lease_group_key_a";
    const std::string key_b = "lease_group_key_b";
    const std::string group_id = FindGroupIdOnDifferentShard(key_a);

    ReplicateConfig config_a;
    config_a.replica_num = 1;
    config_a.group_ids = std::vector<std::string>{group_id};
    ReplicateConfig config_b = config_a;

    PutCompletedObject(*service_, client_id, key_a, config_a);
    PutCompletedObject(*service_, client_id, key_b, config_b);

    auto exists = service_->ExistKey(key_a, TenantId::Default());
    ASSERT_TRUE(exists.has_value());
    ASSERT_TRUE(exists.value());

    std::this_thread::sleep_for(std::chrono::milliseconds(120));
    exists = service_->ExistKey(key_a, TenantId::Default());
    ASSERT_TRUE(exists.has_value());
    ASSERT_TRUE(exists.value());
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    auto remove_group_peer = service_->Remove(key_b, TenantId::Default());
    ASSERT_FALSE(remove_group_peer.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_HAS_LEASE, remove_group_peer.error());

    EXPECT_TRUE(service_->Remove(key_a, TenantId::Default(), /*force=*/true)
                    .has_value());
    EXPECT_TRUE(service_->Remove(key_b, TenantId::Default(), /*force=*/true)
                    .has_value());
}

TEST_F(MasterServiceTest,
       GroupedLeaseRefreshAfterMembershipChangeDoesNotWaitForTriggerExpiry) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(500).build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    const std::string key_a = "lease_group_dirty_key_a";
    const std::string key_b = "lease_group_dirty_key_b";
    const std::string group_id = FindGroupIdOnDifferentShard(key_a);

    ReplicateConfig config;
    config.replica_num = 1;
    config.group_ids = std::vector<std::string>{group_id};

    PutCompletedObject(*service_, client_id, key_a, config);
    ASSERT_TRUE(service_->ExistKey(key_a, TenantId::Default()).value_or(false));

    PutCompletedObject(*service_, client_id, key_b, config);
    std::this_thread::sleep_for(std::chrono::milliseconds(150));

    auto exists = service_->ExistKey(key_a, TenantId::Default());
    ASSERT_TRUE(exists.has_value());
    ASSERT_TRUE(exists.value());
    std::this_thread::sleep_for(std::chrono::milliseconds(390));

    auto remove_group_peer = service_->Remove(key_b, TenantId::Default());
    ASSERT_FALSE(remove_group_peer.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_HAS_LEASE, remove_group_peer.error());

    EXPECT_TRUE(service_->Remove(key_a, TenantId::Default(), /*force=*/true)
                    .has_value());
    EXPECT_TRUE(service_->Remove(key_b, TenantId::Default(), /*force=*/true)
                    .has_value());
}

TEST_F(MasterServiceTest, RemoveGroupedMemberPreservesOtherMembers) {
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    const std::string key_a = "remove_group_key_a";
    const std::string key_b = "remove_group_key_b";
    const std::string group_id = FindGroupIdOnDifferentShard(key_a);

    ReplicateConfig config;
    config.replica_num = 1;
    config.group_ids = std::vector<std::string>{group_id};
    PutCompletedObject(*service_, client_id, key_a, config);
    PutCompletedObject(*service_, client_id, key_b, config);

    ASSERT_TRUE(service_->Remove(key_a, TenantId::Default(), /*force=*/true)
                    .has_value());

    auto removed_exists = service_->ExistKey(key_a, TenantId::Default());
    ASSERT_TRUE(removed_exists.has_value());
    EXPECT_FALSE(removed_exists.value());
    EXPECT_TRUE(
        service_->GetReplicaList(key_b, TenantId::Default()).has_value());

    ASSERT_TRUE(service_->Remove(key_b, TenantId::Default(), /*force=*/true)
                    .has_value());
    auto group_empty = service_->ExistKey(key_b, TenantId::Default());
    ASSERT_TRUE(group_empty.has_value());
    EXPECT_FALSE(group_empty.value());
}

TEST_F(MasterServiceTest, UpsertPreservesGroupMembership) {
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    const std::string key = "upsert_group_key";
    const std::string group_id = FindGroupIdOnDifferentShard(key);

    ReplicateConfig grouped_config;
    grouped_config.replica_num = 1;
    grouped_config.group_ids = std::vector<std::string>{group_id};
    PutCompletedObject(*service_, client_id, key, grouped_config);

    ReplicateConfig unset_group_config;
    unset_group_config.replica_num = 1;
    auto preserve_result = service_->UpsertStart(
        client_id, key, TenantId::Default(), 1024, unset_group_config);
    ASSERT_TRUE(preserve_result.has_value())
        << "Unset group_ids should preserve existing group membership";
    ASSERT_TRUE(service_
                    ->UpsertEnd(client_id, key, TenantId::Default(),
                                ReplicaType::MEMORY)
                    .has_value());
    EXPECT_TRUE(service_->GetReplicaList(key, TenantId::Default()).has_value());

    ReplicateConfig different_group_config;
    different_group_config.replica_num = 1;
    different_group_config.group_ids =
        std::vector<std::string>{FindGroupIdOnDifferentShard(key + "_other")};
    auto different_group_result = service_->UpsertStart(
        client_id, key, TenantId::Default(), 1024, different_group_config);
    ASSERT_FALSE(different_group_result.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, different_group_result.error());

    ReplicateConfig explicit_ungrouped_config;
    explicit_ungrouped_config.replica_num = 1;
    explicit_ungrouped_config.group_ids = std::vector<std::string>{""};
    auto explicit_ungrouped_result = service_->UpsertStart(
        client_id, key, TenantId::Default(), 1024, explicit_ungrouped_config);
    ASSERT_FALSE(explicit_ungrouped_result.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, explicit_ungrouped_result.error());
}

TEST_F(MasterServiceTest, IncompleteGroupedUpsertCanBecomeUngrouped) {
    std::unique_ptr<MasterService> service_(new MasterService());
    const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = context.client_id;

    const std::string key = "incomplete_grouped_upsert_to_ungrouped";
    ReplicateConfig grouped_config;
    grouped_config.replica_num = 1;
    grouped_config.group_ids =
        std::vector<std::string>{FindGroupIdOnDifferentShard(key)};

    ASSERT_TRUE(service_
                    ->PutStart(client_id, key, TenantId::Default(), 1024,
                               grouped_config)
                    .has_value());
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    ReplicateConfig ungrouped_config;
    ungrouped_config.replica_num = 1;
    auto upsert_start = service_->UpsertStart(
        client_id, key, TenantId::Default(), 1024, ungrouped_config);
    ASSERT_TRUE(upsert_start.has_value()) << toString(upsert_start.error());
    ASSERT_TRUE(service_
                    ->UpsertEnd(client_id, key, TenantId::Default(),
                                ReplicaType::MEMORY)
                    .has_value());
    EXPECT_TRUE(service_->ExistKey(key, TenantId::Default()).value_or(false));
}

TEST_F(MasterServiceTest, UpsertRejectsExistingUngroupedToGrouped) {
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    const std::string key = "upsert_ungrouped_to_grouped";
    ReplicateConfig ungrouped_config;
    ungrouped_config.replica_num = 1;
    PutCompletedObject(*service_, client_id, key, ungrouped_config);

    ReplicateConfig grouped_config;
    grouped_config.replica_num = 1;
    grouped_config.group_ids =
        std::vector<std::string>{FindGroupIdOnDifferentShard(key)};
    auto upsert_start = service_->UpsertStart(
        client_id, key, TenantId::Default(), 2048, grouped_config);
    ASSERT_FALSE(upsert_start.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, upsert_start.error());

    EXPECT_TRUE(service_->GetReplicaList(key, TenantId::Default()).has_value());
}

TEST_F(MasterServiceTest,
       GroupedEvictionExpandsSafeMembersAndSkipsLeasedGroup) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(1000).build();
    constexpr size_t kSegmentSize = 4 * 1024 * 1024;
    constexpr size_t kObjectSize = 2 * 1024 * 1024;

    {
        std::unique_ptr<MasterService> service_(
            new MasterService(service_config));
        [[maybe_unused]] const auto context =
            PrepareSimpleSegment(*service_, "grouped_evict_segment",
                                 kDefaultSegmentBase, kSegmentSize);
        const UUID client_id = generate_uuid();

        const std::string evict_key_a = "grouped_evict_key_a";
        const std::string evict_key_b = "grouped_evict_key_b";
        ReplicateConfig evict_config;
        evict_config.replica_num = 1;
        evict_config.group_ids =
            std::vector<std::string>{FindGroupIdOnDifferentShard(evict_key_a)};
        PutCompletedObject(*service_, client_id, evict_key_a, evict_config,
                           kObjectSize);
        PutCompletedObject(*service_, client_id, evict_key_b, evict_config,
                           kObjectSize);

        ReplicateConfig trigger_config;
        trigger_config.replica_num = 1;
        auto trigger_result = service_->PutStart(
            client_id, "trigger_grouped_eviction", TenantId::Default(),
            kObjectSize, trigger_config);
        ASSERT_FALSE(trigger_result.has_value());
        EXPECT_EQ(ErrorCode::NO_AVAILABLE_HANDLE, trigger_result.error());

        std::this_thread::sleep_for(std::chrono::milliseconds(200));

        EXPECT_FALSE(service_->ExistKey(evict_key_a, TenantId::Default())
                         .value_or(true));
        EXPECT_FALSE(service_->ExistKey(evict_key_b, TenantId::Default())
                         .value_or(true));
    }

    {
        std::unique_ptr<MasterService> service_(
            new MasterService(service_config));
        [[maybe_unused]] const auto context =
            PrepareSimpleSegment(*service_, "grouped_lease_segment",
                                 kDefaultSegmentBase, kSegmentSize);
        const UUID client_id = generate_uuid();

        const std::string leased_key_a = "grouped_leased_key_a";
        const std::string leased_key_b = "grouped_leased_key_b";
        ReplicateConfig leased_config;
        leased_config.replica_num = 1;
        leased_config.group_ids =
            std::vector<std::string>{FindGroupIdOnDifferentShard(leased_key_a)};
        PutCompletedObject(*service_, client_id, leased_key_a, leased_config,
                           kObjectSize);
        PutCompletedObject(*service_, client_id, leased_key_b, leased_config,
                           kObjectSize);

        auto exists = service_->ExistKey(leased_key_a, TenantId::Default());
        ASSERT_TRUE(exists.has_value());
        ASSERT_TRUE(exists.value());

        ReplicateConfig trigger_config;
        trigger_config.replica_num = 1;
        auto trigger_result = service_->PutStart(
            client_id, "trigger_leased_group_eviction", TenantId::Default(),
            kObjectSize, trigger_config);
        ASSERT_FALSE(trigger_result.has_value());
        EXPECT_EQ(ErrorCode::NO_AVAILABLE_HANDLE, trigger_result.error());

        std::this_thread::sleep_for(std::chrono::milliseconds(200));

        EXPECT_TRUE(service_->GetReplicaList(leased_key_a, TenantId::Default())
                        .has_value());
        EXPECT_TRUE(service_->GetReplicaList(leased_key_b, TenantId::Default())
                        .has_value());
    }
}

TEST_F(MasterServiceTest, GroupedEvictionSkipsUnsafeMembersAndEvictsSafePeers) {
    constexpr size_t kSegmentSize = 4 * 1024 * 1024;
    constexpr size_t kObjectSize = 2 * 1024 * 1024;
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto context =
        PrepareSimpleSegment(*service_, "grouped_mixed_safety_segment",
                             kDefaultSegmentBase, kSegmentSize);
    const UUID client_id = generate_uuid();

    const std::string safe_key = "grouped_mixed_safe_key";
    const std::string hard_pinned_key = "grouped_mixed_hard_pinned_key";
    const std::string group_id = FindGroupIdOnDifferentShard(safe_key);

    ReplicateConfig safe_config;
    safe_config.replica_num = 1;
    safe_config.group_ids = std::vector<std::string>{group_id};
    PutCompletedObject(*service_, client_id, safe_key, safe_config,
                       kObjectSize);

    ReplicateConfig hard_pinned_config = safe_config;
    hard_pinned_config.with_hard_pin = true;
    PutCompletedObject(*service_, client_id, hard_pinned_key,
                       hard_pinned_config, kObjectSize);

    ReplicateConfig trigger_config;
    trigger_config.replica_num = 1;
    auto trigger_result =
        service_->PutStart(client_id, "trigger_mixed_safety_group_eviction",
                           TenantId::Default(), kObjectSize, trigger_config);
    ASSERT_FALSE(trigger_result.has_value());
    EXPECT_EQ(ErrorCode::NO_AVAILABLE_HANDLE, trigger_result.error());

    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    EXPECT_FALSE(
        service_->ExistKey(safe_key, TenantId::Default()).value_or(true));
    EXPECT_TRUE(service_->GetReplicaList(hard_pinned_key, TenantId::Default())
                    .has_value());
    EXPECT_TRUE(
        service_->Remove(hard_pinned_key, TenantId::Default(), /*force=*/true)
            .has_value());
}

TEST_F(MasterServiceTest, BatchUpsertStartMixedGroupIdsPreservesOrder) {
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    const std::vector<std::string> keys = {
        "batch_grouped_a",
        "batch_ungrouped",
        "batch_grouped_b",
    };
    const std::vector<uint64_t> sizes = {1024, 2048, 4096};

    ReplicateConfig config;
    config.replica_num = 1;
    config.group_ids =
        std::vector<std::string>{FindGroupIdOnDifferentShard(keys[0]), "",
                                 FindGroupIdOnDifferentShard(keys[2])};

    auto results = service_->BatchUpsertStart(
        client_id, keys, TenantId::Default(), sizes, config);
    ASSERT_EQ(results.size(), keys.size());
    for (const auto& result : results) {
        ASSERT_TRUE(result.has_value());
    }

    auto end_results = service_->BatchUpsertEnd(
        client_id, MakeObjectMetas(keys), TenantId::Default());
    ASSERT_EQ(end_results.size(), keys.size());
    for (const auto& result : end_results) {
        ASSERT_TRUE(result.has_value());
    }

    for (const auto& key : keys) {
        EXPECT_TRUE(
            service_->GetReplicaList(key, TenantId::Default()).has_value());
    }

    ReplicateConfig invalid_config = config;
    invalid_config.group_ids = std::vector<std::string>{"only_one"};
    auto invalid_results = service_->BatchUpsertStart(
        client_id, keys, TenantId::Default(), sizes, invalid_config);
    ASSERT_EQ(invalid_results.size(), keys.size());
    for (const auto& result : invalid_results) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(ErrorCode::INVALID_PARAMS, result.error());
    }
}

TEST_F(MasterServiceTest, WrappedBatchPutStartMixedGroupIdsPreservesOrder) {
    WrappedMasterServiceConfig service_config;
    service_config.default_kv_lease_ttl = 100;
    service_config.enable_metric_reporting = false;
    WrappedMasterService service_(service_config);

    Segment segment = MakeSegment("wrapped_batch_group_segment");
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service_.MountSegment(segment, client_id).has_value());

    const std::vector<std::string> keys = {
        "wrapped_batch_grouped_a",
        "wrapped_batch_ungrouped",
        "wrapped_batch_grouped_b",
    };
    const std::vector<uint64_t> sizes = {1024, 2048, 4096};

    ReplicateConfig config;
    config.replica_num = 1;
    config.group_ids =
        std::vector<std::string>{FindGroupIdOnDifferentShard(keys[0]), "",
                                 FindGroupIdOnDifferentShard(keys[2])};

    auto results = service_.BatchPutStart(client_id, keys, sizes, config);
    ASSERT_EQ(results.size(), keys.size());
    for (const auto& result : results) {
        ASSERT_TRUE(result.has_value()) << toString(result.error());
    }

    auto end_results = service_.BatchPutEnd(client_id, MakeObjectMetas(keys));
    ASSERT_EQ(end_results.size(), keys.size());
    for (const auto& result : end_results) {
        ASSERT_TRUE(result.has_value());
    }

    for (const auto& key : keys) {
        EXPECT_TRUE(
            service_.GetReplicaList(key, std::string(TenantId::kDefaultValue))
                .has_value());
    }

    ReplicateConfig invalid_config = config;
    invalid_config.group_ids = std::vector<std::string>{"only_one"};
    auto invalid_group_results =
        service_.BatchPutStart(client_id, keys, sizes, invalid_config);
    ASSERT_EQ(invalid_group_results.size(), keys.size());
    for (const auto& result : invalid_group_results) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(ErrorCode::INVALID_PARAMS, result.error());
    }

    auto invalid_size_results =
        service_.BatchPutStart(client_id, keys, {1024}, config);
    ASSERT_EQ(invalid_size_results.size(), keys.size());
    for (const auto& result : invalid_size_results) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(ErrorCode::INVALID_PARAMS, result.error());
    }
}

TEST_F(MasterServiceTest, TenantPutGetRemoveIsolatesSameUserKey) {
    const std::string key = "shared_user_key";
    const TenantId tenant_a("tenant_a");
    const TenantId tenant_b("tenant_b");
    auto service_ = std::make_unique<MasterService>(
        MakeStrictTenantConfig({std::string(TenantId::kDefaultValue),
                                tenant_a.value(), tenant_b.value()}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    ReplicateConfig config;
    config.replica_num = 1;

    ASSERT_TRUE(
        service_->PutStart(client_id, key, tenant_a, 1024, config).has_value());
    ASSERT_TRUE(service_->PutEnd(client_id, key, tenant_a, ReplicaType::MEMORY)
                    .has_value());
    ASSERT_TRUE(
        service_->PutStart(client_id, key, tenant_b, 2048, config).has_value());
    ASSERT_TRUE(service_->PutEnd(client_id, key, tenant_b, ReplicaType::MEMORY)
                    .has_value());

    EXPECT_FALSE(
        service_->GetReplicaList(key, TenantId::Default()).has_value());
    EXPECT_FALSE(service_->ExistKey(key, TenantId::Default()).value());
    EXPECT_TRUE(service_->ExistKey(key, tenant_a).value());
    EXPECT_TRUE(service_->ExistKey(key, tenant_b).value());
    EXPECT_TRUE(service_->GetReplicaList(key, tenant_a).has_value());
    EXPECT_TRUE(service_->GetReplicaList(key, tenant_b).has_value());
    EXPECT_EQ(service_->GetKeyCount(), 2u);

    ASSERT_TRUE(service_->Remove(key, tenant_a, /*force=*/true).has_value());
    EXPECT_FALSE(service_->GetReplicaList(key, tenant_a).has_value());
    EXPECT_TRUE(service_->GetReplicaList(key, tenant_b).has_value());
    EXPECT_EQ(service_->GetKeyCount(), 1u);
}

TEST_F(MasterServiceTest, RegexOperationsAreTenantScoped) {
    const std::string key = "regex_shared_key";
    const TenantId tenant_a("tenant_regex_a");
    const TenantId tenant_b("tenant_regex_b");
    auto service_ = std::make_unique<MasterService>(
        MakeStrictTenantConfig({std::string(TenantId::kDefaultValue),
                                tenant_a.value(), tenant_b.value()}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    ReplicateConfig config;
    config.replica_num = 1;

    ASSERT_TRUE(
        service_->PutStart(client_id, key, TenantId::Default(), 1024, config)
            .has_value());
    ASSERT_TRUE(
        service_
            ->PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    ASSERT_TRUE(
        service_->PutStart(client_id, key, tenant_a, 1024, config).has_value());
    ASSERT_TRUE(service_->PutEnd(client_id, key, tenant_a, ReplicaType::MEMORY)
                    .has_value());
    ASSERT_TRUE(
        service_->PutStart(client_id, key, tenant_b, 1024, config).has_value());
    ASSERT_TRUE(service_->PutEnd(client_id, key, tenant_b, ReplicaType::MEMORY)
                    .has_value());

    auto default_matches =
        service_->GetReplicaListByRegex("^regex_shared", TenantId::Default());
    ASSERT_TRUE(default_matches.has_value());
    EXPECT_EQ(default_matches->size(), 1);

    auto remove_default = service_->RemoveByRegex(
        "^regex_shared", TenantId::Default(), /*force=*/true);
    ASSERT_TRUE(remove_default.has_value());
    EXPECT_EQ(remove_default.value(), 1);
    EXPECT_FALSE(
        service_->GetReplicaList(key, TenantId::Default()).has_value());
    EXPECT_TRUE(service_->GetReplicaList(key, tenant_a).has_value());
    EXPECT_TRUE(service_->GetReplicaList(key, tenant_b).has_value());

    auto remove_tenant_a =
        service_->RemoveByRegex("^regex_shared", tenant_a, /*force=*/true);
    ASSERT_TRUE(remove_tenant_a.has_value());
    EXPECT_EQ(remove_tenant_a.value(), 1);
    EXPECT_FALSE(service_->GetReplicaList(key, tenant_a).has_value());
    EXPECT_TRUE(service_->GetReplicaList(key, tenant_b).has_value());
}

TEST_F(MasterServiceTest, TenantBatchUpsertAndRevokeAreScoped) {
    const std::vector<std::string> keys = {"tenant_batch_upsert_key_a",
                                           "tenant_batch_upsert_key_b"};
    const std::vector<uint64_t> sizes = {1024, 2048};
    const TenantId tenant_a("tenant_batch_upsert_a");
    const TenantId tenant_b("tenant_batch_upsert_b");
    auto svc = std::make_unique<MasterService>(
        MakeStrictTenantConfig({std::string(TenantId::kDefaultValue),
                                tenant_a.value(), tenant_b.value()}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*svc);
    const UUID client_id = generate_uuid();

    ReplicateConfig config;
    config.replica_num = 1;

    auto tenant_a_results =
        svc->BatchUpsertStart(client_id, keys, tenant_a, sizes, config);
    ASSERT_EQ(tenant_a_results.size(), keys.size());
    for (const auto& result : tenant_a_results) {
        ASSERT_TRUE(result.has_value());
    }
    auto tenant_a_end =
        svc->BatchUpsertEnd(client_id, MakeObjectMetas(keys), tenant_a);
    ASSERT_EQ(tenant_a_end.size(), keys.size());
    for (const auto& result : tenant_a_end) {
        ASSERT_TRUE(result.has_value());
    }

    auto tenant_b_results =
        svc->BatchUpsertStart(client_id, keys, tenant_b, sizes, config);
    ASSERT_EQ(tenant_b_results.size(), keys.size());
    for (const auto& result : tenant_b_results) {
        ASSERT_TRUE(result.has_value());
    }
    auto tenant_b_end =
        svc->BatchUpsertEnd(client_id, MakeObjectMetas(keys), tenant_b);
    ASSERT_EQ(tenant_b_end.size(), keys.size());
    for (const auto& result : tenant_b_end) {
        ASSERT_TRUE(result.has_value());
    }

    for (const auto& key : keys) {
        EXPECT_FALSE(svc->GetReplicaList(key, TenantId::Default()).has_value());
        EXPECT_TRUE(svc->GetReplicaList(key, tenant_a).has_value());
        EXPECT_TRUE(svc->GetReplicaList(key, tenant_b).has_value());
    }

    const std::string revoke_key = "tenant_batch_upsert_revoke_key";
    auto revoke_start =
        svc->UpsertStart(client_id, revoke_key, tenant_a, 1024, config);
    ASSERT_TRUE(revoke_start.has_value());
    ASSERT_TRUE(
        svc->UpsertRevoke(client_id, revoke_key, tenant_a, ReplicaType::MEMORY)
            .has_value());
    EXPECT_FALSE(svc->GetReplicaList(revoke_key, tenant_a).has_value());
}

TEST_F(MasterServiceTest, TenantBatchRemoveAndRemoveAllAreScoped) {
    const std::string shared_key = "tenant_batch_remove_shared_key";
    const TenantId tenant_a("tenant_batch_remove_a");
    const TenantId tenant_b("tenant_batch_remove_b");
    auto svc = std::make_unique<MasterService>(
        MakeStrictTenantConfig({std::string(TenantId::kDefaultValue),
                                tenant_a.value(), tenant_b.value()}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*svc);
    const UUID client_id = generate_uuid();

    ReplicateConfig config;
    config.replica_num = 1;

    ASSERT_TRUE(
        svc->PutStart(client_id, shared_key, TenantId::Default(), 1024, config)
            .has_value());
    ASSERT_TRUE(svc->PutEnd(client_id, shared_key, TenantId::Default(),
                            ReplicaType::MEMORY)
                    .has_value());
    ASSERT_TRUE(svc->PutStart(client_id, shared_key, tenant_a, 1024, config)
                    .has_value());
    ASSERT_TRUE(
        svc->PutEnd(client_id, shared_key, tenant_a, ReplicaType::MEMORY)
            .has_value());
    ASSERT_TRUE(svc->PutStart(client_id, shared_key, tenant_b, 1024, config)
                    .has_value());
    ASSERT_TRUE(
        svc->PutEnd(client_id, shared_key, tenant_b, ReplicaType::MEMORY)
            .has_value());

    auto remove_a = svc->BatchRemove({shared_key}, tenant_a, /*force=*/true);
    ASSERT_EQ(remove_a.size(), 1u);
    ASSERT_TRUE(remove_a[0].has_value());
    EXPECT_FALSE(svc->GetReplicaList(shared_key, tenant_a).has_value());
    EXPECT_TRUE(
        svc->GetReplicaList(shared_key, TenantId::Default()).has_value());
    EXPECT_TRUE(svc->GetReplicaList(shared_key, tenant_b).has_value());

    EXPECT_EQ(svc->RemoveAll(tenant_b, /*force=*/true), 1);
    EXPECT_FALSE(svc->GetReplicaList(shared_key, tenant_b).has_value());
    EXPECT_TRUE(
        svc->GetReplicaList(shared_key, TenantId::Default()).has_value());

    EXPECT_EQ(svc->RemoveAll(/*force=*/true), 1);
    EXPECT_FALSE(
        svc->GetReplicaList(shared_key, TenantId::Default()).has_value());
}

TEST_F(MasterServiceTest, LegacyRemoveAllRemovesAllTenants) {
    const std::string key = "legacy_remove_all_shared_key";
    const TenantId tenant_a("legacy_remove_all_a");
    const TenantId tenant_b("legacy_remove_all_b");
    auto svc = std::make_unique<MasterService>(
        MakeStrictTenantConfig({std::string(TenantId::kDefaultValue),
                                tenant_a.value(), tenant_b.value()}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*svc);
    const UUID client_id = generate_uuid();

    ReplicateConfig config;
    config.replica_num = 1;

    ASSERT_TRUE(svc->PutStart(client_id, key, TenantId::Default(), 1024, config)
                    .has_value());
    ASSERT_TRUE(
        svc->PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    ASSERT_TRUE(
        svc->PutStart(client_id, key, tenant_a, 1024, config).has_value());
    ASSERT_TRUE(
        svc->PutEnd(client_id, key, tenant_a, ReplicaType::MEMORY).has_value());
    ASSERT_TRUE(
        svc->PutStart(client_id, key, tenant_b, 1024, config).has_value());
    ASSERT_TRUE(
        svc->PutEnd(client_id, key, tenant_b, ReplicaType::MEMORY).has_value());

    EXPECT_EQ(svc->RemoveAll(/*force=*/true), 3);
    EXPECT_FALSE(svc->GetReplicaList(key, TenantId::Default()).has_value());
    EXPECT_FALSE(svc->GetReplicaList(key, tenant_a).has_value());
    EXPECT_FALSE(svc->GetReplicaList(key, tenant_b).has_value());
    EXPECT_EQ(svc->RemoveAll(/*force=*/true), 0);
}

TEST_F(MasterServiceTest, PutWithPreferredSegment) {
    // For backward compatibility, test the deprecated single preferred_segment
    std::unique_ptr<MasterService> service_(new MasterService());
    const UUID client_id = generate_uuid();

    // Mount 3 segments, each 16MB
    constexpr size_t kBaseAddr = 0x300000000;
    constexpr size_t kSegmentSize = 1024 * 1024 * 16;  // 16MB
    for (int i = 0; i < 3; ++i) {
        [[maybe_unused]] const auto context = PrepareSimpleSegment(
            *service_, "segment_" + std::to_string(i),
            kBaseAddr + static_cast<size_t>(i) * kSegmentSize, kSegmentSize);
    }

    // Prepare preferred segments
    std::string preferred_segment = "segment_1";

    // Test PutStart with multiple preferred segments
    std::string key = "test_key";
    uint64_t value_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = preferred_segment;

    auto put_start_result = service_->PutStart(
        client_id, key, TenantId::Default(), value_length, config);
    EXPECT_TRUE(put_start_result.has_value());
    replica_list = put_start_result.value();
    EXPECT_EQ(1, replica_list.size());
    EXPECT_EQ(ReplicaStatus::PROCESSING, replica_list[0].status);
    const auto& mem_desc = replica_list[0].get_memory_descriptor();
    EXPECT_EQ(preferred_segment,
              mem_desc.buffer_descriptor.transport_endpoint_);

    // Complete the Put operation
    auto put_end_result = service_->PutEnd(client_id, key, TenantId::Default(),
                                           ReplicaType::MEMORY);
    EXPECT_TRUE(put_end_result.has_value());
}

TEST_F(MasterServiceTest, PutWithPreferredSegments) {
    std::unique_ptr<MasterService> service_(new MasterService());
    const UUID client_id = generate_uuid();

    // Mount 3 segments, each 16MB
    constexpr size_t kBaseAddr = 0x300000000;
    constexpr size_t kSegmentSize = 1024 * 1024 * 16;  // 16MB
    for (int i = 0; i < 3; ++i) {
        [[maybe_unused]] const auto context = PrepareSimpleSegment(
            *service_, "segment_" + std::to_string(i),
            kBaseAddr + static_cast<size_t>(i) * kSegmentSize, kSegmentSize);
    }

    // Prepare preferred segments
    std::vector<std::string> preferred_segments = {"segment_0", "segment_1"};

    // Test PutStart with multiple preferred segments
    std::string key = "test_key";
    uint64_t value_length = 1024;
    ReplicateConfig config;
    config.replica_num = 2;
    config.preferred_segments = preferred_segments;

    auto put_start_result = service_->PutStart(
        client_id, key, TenantId::Default(), value_length, config);
    EXPECT_TRUE(put_start_result.has_value());
    replica_list = put_start_result.value();
    EXPECT_EQ(2, replica_list.size());
    EXPECT_EQ(ReplicaStatus::PROCESSING, replica_list[0].status);
    EXPECT_EQ(ReplicaStatus::PROCESSING, replica_list[1].status);
    const auto& mem_desc1 = replica_list[0].get_memory_descriptor();
    const auto& mem_desc2 = replica_list[1].get_memory_descriptor();
    std::unordered_set<std::string> used_segments = {
        mem_desc1.buffer_descriptor.transport_endpoint_,
        mem_desc2.buffer_descriptor.transport_endpoint_};
    EXPECT_TRUE(used_segments.find("segment_0") != used_segments.end());
    EXPECT_TRUE(used_segments.find("segment_1") != used_segments.end());

    // Complete the Put operation
    auto put_end_result = service_->PutEnd(client_id, key, TenantId::Default(),
                                           ReplicaType::MEMORY);
    EXPECT_TRUE(put_end_result.has_value());
}

TEST_F(MasterServiceTest,
       ResolveMooncakeHostIdUsesLocalHostnameAndRejectsLoopback) {
    {
        EXPECT_EQ(ResolveMooncakeHostId("hostB:5000"), "hostB");
        EXPECT_EQ(ResolveMooncakeHostId("hostB:5001"), "hostB");
        EXPECT_EQ(ResolveMooncakeHostId("[2001:db8::1]:5000"), "2001:db8::1");
        EXPECT_TRUE(ResolveMooncakeHostId("localhost:5000").empty());
        EXPECT_TRUE(ResolveMooncakeHostId("127.0.0.1:5000").empty());
        EXPECT_TRUE(ResolveMooncakeHostId("0.0.0.0:5000").empty());
        EXPECT_TRUE(ResolveMooncakeHostId("::1").empty());
        EXPECT_TRUE(ResolveMooncakeHostId("[::1]:5000").empty());
        EXPECT_TRUE(ResolveMooncakeHostId("::").empty());
        EXPECT_TRUE(ResolveMooncakeHostId("[::]").empty());
        EXPECT_TRUE(ResolveMooncakeHostId("[::]:5000").empty());
    }
}

TEST_F(MasterServiceTest, MasterConfigParsesLocalFirstStrategy) {
    MasterConfig config{};
    config.allocation_strategy = "local_first";

    WrappedMasterServiceConfig wrapped_config(config, 0);
    MasterServiceConfig service_config(wrapped_config);
    EXPECT_EQ(service_config.allocation_strategy_type,
              AllocationStrategyType::LOCAL_FIRST);
}

TEST_F(MasterServiceTest, LocalFirstPutPrefersWriterHost) {
    auto service_config =
        MasterServiceConfig::builder()
            .set_allocation_strategy_type(AllocationStrategyType::LOCAL_FIRST)
            .build();
    MasterService service(service_config);
    const UUID writer_client_id = generate_uuid();

    [[maybe_unused]] const auto host0 = PrepareSimpleSegment(
        service, "segment_host0", 0x300000000, kDefaultSegmentSize, "host0");
    [[maybe_unused]] const auto host1 = PrepareSimpleSegment(
        service, "segment_host1", 0x400000000, kDefaultSegmentSize, "host1");

    ReplicateConfig config;
    config.replica_num = 1;
    config.host_id = "host1";

    auto put_start = service.PutStart(writer_client_id, "local_first_key",
                                      TenantId::Default(), 1024, config);
    ASSERT_TRUE(put_start.has_value());
    ASSERT_EQ(put_start->size(), 1u);
    EXPECT_EQ((*put_start)[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "segment_host1");
}

TEST_F(MasterServiceTest, PreferSameNodeUsesHostAwareLocalFirstPlacement) {
    MasterService service;
    const UUID writer_client_id = generate_uuid();

    [[maybe_unused]] const auto host0 = PrepareSimpleSegment(
        service, "segment_host0", 0x300000000, kDefaultSegmentSize, "host0");
    [[maybe_unused]] const auto host1 = PrepareSimpleSegment(
        service, "segment_host1", 0x400000000, kDefaultSegmentSize, "host1");

    ReplicateConfig config;
    config.replica_num = 1;
    config.prefer_alloc_in_same_node = true;
    config.host_id = "host1";

    auto put_start = service.PutStart(writer_client_id, "prefer_same_node_key",
                                      TenantId::Default(), 1024, config);
    ASSERT_TRUE(put_start.has_value());
    ASSERT_EQ(put_start->size(), 1u);
    EXPECT_EQ((*put_start)[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "segment_host1");
}

TEST_F(MasterServiceTest, LocalFirstPutFallsBackToNextOrderedHost) {
    auto service_config =
        MasterServiceConfig::builder()
            .set_allocation_strategy_type(AllocationStrategyType::LOCAL_FIRST)
            .build();
    MasterService service(service_config);
    const UUID writer_client_id = generate_uuid();

    [[maybe_unused]] const auto host0 = PrepareSimpleSegment(
        service, "segment_host0", 0x300000000, kDefaultSegmentSize, "host0");
    [[maybe_unused]] const auto host2 = PrepareSimpleSegment(
        service, "segment_host2", 0x400000000, kDefaultSegmentSize, "host2");

    ReplicateConfig config;
    config.replica_num = 1;
    config.host_id = "host1";

    auto put_start = service.PutStart(writer_client_id, "ordered_fallback_key",
                                      TenantId::Default(), 1024, config);
    ASSERT_TRUE(put_start.has_value());
    ASSERT_EQ(put_start->size(), 1u);
    EXPECT_EQ((*put_start)[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "segment_host2");
}

TEST_F(MasterServiceTest, LocalFirstPutFallsBackWhenLocalSegmentIsFull) {
    auto service_config =
        MasterServiceConfig::builder()
            .set_allocation_strategy_type(AllocationStrategyType::LOCAL_FIRST)
            .build();
    MasterService service(service_config);
    const UUID writer_client_id = generate_uuid();

    [[maybe_unused]] const auto local = PrepareSimpleSegment(
        service, "segment_host1", 0x300000000, 1024, "host1");
    [[maybe_unused]] const auto remote = PrepareSimpleSegment(
        service, "segment_host2", 0x400000000, kDefaultSegmentSize, "host2");

    ReplicateConfig config;
    config.replica_num = 1;
    config.host_id = "host1";

    auto fill_start = service.PutStart(writer_client_id, "fill_local_segment",
                                       TenantId::Default(), 1024, config);
    ASSERT_TRUE(fill_start.has_value());
    ASSERT_EQ(fill_start->size(), 1u);
    EXPECT_EQ((*fill_start)[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "segment_host1");
    ASSERT_TRUE(service
                    .PutEnd(writer_client_id, "fill_local_segment",
                            TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());

    auto fallback_start =
        service.PutStart(writer_client_id, "fallback_after_local_full",
                         TenantId::Default(), 1, config);
    ASSERT_TRUE(fallback_start.has_value());
    ASSERT_EQ(fallback_start->size(), 1u);
    EXPECT_EQ((*fallback_start)[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "segment_host2");
}

TEST_F(MasterServiceTest, ExplicitPreferredSegmentOverridesLocalFirst) {
    auto service_config =
        MasterServiceConfig::builder()
            .set_allocation_strategy_type(AllocationStrategyType::LOCAL_FIRST)
            .build();
    MasterService service(service_config);
    const UUID writer_client_id = generate_uuid();

    [[maybe_unused]] const auto host0 = PrepareSimpleSegment(
        service, "segment_host0", 0x300000000, kDefaultSegmentSize, "host0");
    [[maybe_unused]] const auto host1 = PrepareSimpleSegment(
        service, "segment_host1", 0x400000000, kDefaultSegmentSize, "host1");

    ReplicateConfig config;
    config.replica_num = 1;
    config.host_id = "host1";
    config.preferred_segment = "segment_host0";

    auto put_start =
        service.PutStart(writer_client_id, "explicit_preferred_key",
                         TenantId::Default(), 1024, config);
    ASSERT_TRUE(put_start.has_value());
    ASSERT_EQ(put_start->size(), 1u);
    EXPECT_EQ((*put_start)[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "segment_host0");
}

TEST_F(MasterServiceTest, ExplicitPreferredSegmentFallsBackToLocalFirst) {
    auto service_config =
        MasterServiceConfig::builder()
            .set_allocation_strategy_type(AllocationStrategyType::LOCAL_FIRST)
            .build();
    MasterService service(service_config);
    const UUID writer_client_id = generate_uuid();

    [[maybe_unused]] const auto preferred = PrepareSimpleSegment(
        service, "segment_host0", 0x300000000, 1024, "host0");
    [[maybe_unused]] const auto local = PrepareSimpleSegment(
        service, "segment_host1", 0x400000000, kDefaultSegmentSize, "host1");

    ReplicateConfig config;
    config.replica_num = 1;
    config.host_id = "host1";
    config.preferred_segment = "segment_host0";

    auto fill_start = service.PutStart(writer_client_id, "fill_preferred",
                                       TenantId::Default(), 1024, config);
    ASSERT_TRUE(fill_start.has_value());
    ASSERT_EQ(fill_start->size(), 1u);
    EXPECT_EQ((*fill_start)[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "segment_host0");
    ASSERT_TRUE(service
                    .PutEnd(writer_client_id, "fill_preferred",
                            TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());

    auto fallback_start =
        service.PutStart(writer_client_id, "fallback_after_preferred_full",
                         TenantId::Default(), 1, config);
    ASSERT_TRUE(fallback_start.has_value());
    ASSERT_EQ(fallback_start->size(), 1u);
    EXPECT_EQ((*fallback_start)[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "segment_host1");
}

TEST_F(MasterServiceTest, GetReplicaListByRegex) {
    const uint64_t kv_lease_ttl = 50;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    const UUID client_id = generate_uuid();
    // Test getting non-existent key
    auto get_result =
        service_->GetReplicaList(".*non_existent.*", TenantId::Default());
    EXPECT_FALSE(get_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, get_result.error());

    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);

    int times = 10;
    while (times--) {
        std::string key = "test_key" + std::to_string(times);
        uint64_t value_length = 1024;
        ReplicateConfig config;
        config.replica_num = 1;
        auto put_start_result = service_->PutStart(
            client_id, key, TenantId::Default(), value_length, config);
        ASSERT_TRUE(put_start_result.has_value());
        auto put_end_result = service_->PutEnd(
            client_id, key, TenantId::Default(), ReplicaType::MEMORY);
        ASSERT_TRUE(put_end_result.has_value());
        auto exist_result = service_->ExistKey(key, TenantId::Default());
        ASSERT_TRUE(exist_result.has_value());
    }
    // wait for all the lease to expire
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl));

    // Test getting existing key
    auto get_result2 =
        service_->GetReplicaListByRegex("^test_key", TenantId::Default());
    EXPECT_TRUE(get_result2.has_value());
    auto replica_list_local = get_result2.value();
    EXPECT_EQ(10, replica_list_local.size());
}

// Helper function to put an object, making the test cleaner
void put_object(MasterService& service, const UUID& client_id,
                const std::string& key) {
    uint64_t value_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;
    auto put_start_result = service.PutStart(
        client_id, key, TenantId::Default(), value_length, config);
    ASSERT_TRUE(put_start_result.has_value())
        << "Failed to PutStart for key: " << key;
    auto put_end_result = service.PutEnd(client_id, key, TenantId::Default(),
                                         ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value())
        << "Failed to PutEnd for key: " << key;
    auto exist_result = service.ExistKey(key, TenantId::Default());
    ASSERT_TRUE(exist_result.has_value())
        << "Key does not exist after put: " << key;
}

TEST_F(MasterServiceTest, GetReplicaListByRegexComplex) {
    const uint64_t kv_lease_ttl = 100;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    auto service_ = std::make_unique<MasterService>(service_config);
    const UUID client_id = generate_uuid();

    // 1. Mount segment
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);

    // 2. Prepare a diverse set of keys
    std::vector<std::string> keys_to_put = {
        // Basic keys for prefix matching
        "test_key_01", "test_key_02", "test_key_10",
        // Keys with different prefixes
        "prod_key_alpha", "prod_key_beta",
        // Keys with numbers in the middle
        "data_part_1_chunk_a", "data_part_2_chunk_b",
        // Keys with special characters (if your system supports them)
        "config/user/settings.json", "logs/app-2025-08-13.log",
        // Keys with varying lengths
        "short", "a_very_very_very_long_key_that_tests_length_limits",
        // Keys that look similar but should not match certain regex
        "test-key-extra", "another_key"};

    for (const auto& key : keys_to_put) {
        put_object(*service_, client_id, key);
    }

    // Wait for all leases to be written to the underlying KV store.
    // In a real system, you might not need this if PutEnd is synchronous.
    // For this test, let's assume it's needed for consistency.
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl));

    // 3. Run a series of regex tests

    // Test 3.1: Simple prefix matching
    {
        auto result =
            service_->GetReplicaListByRegex("^test_key_", TenantId::Default());
        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(result.value().size(),
                  3);  // Matches test_key_01, test_key_02, test_key_10
    }

    // Test 3.2: Matching with a wildcard for any number
    {
        auto result = service_->GetReplicaListByRegex("^test_key_\\d+$",
                                                      TenantId::Default());
        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(result.value().size(), 3);
    }

    // Test 3.3: Matching a specific pattern with wildcards
    {
        // Matches "data_part_1_chunk_a" and "data_part_2_chunk_b"
        auto result = service_->GetReplicaListByRegex("^data_part_\\d_chunk_.$",
                                                      TenantId::Default());
        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(result.value().size(), 2);
    }

    // Test 3.4: Matching keys containing a specific substring
    {
        // Matches all keys with "key" in them
        auto result =
            service_->GetReplicaListByRegex("key", TenantId::Default());
        ASSERT_TRUE(result.has_value());
        // Expected: test_key_01, test_key_02, test_key_10,
        //           prod_key_alpha, prod_key_beta,
        //           a_very_very_very_long_key_that_tests_length_limits,
        //           test-key-extra, another_key
        EXPECT_EQ(result.value().size(), 8);
    }

    // Test 3.5: Matching based on file-like paths
    {
        // Match all .log files
        auto result =
            service_->GetReplicaListByRegex("\\.log$", TenantId::Default());
        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(result.value().size(), 1);
        EXPECT_EQ(result.value().begin()->first, "logs/app-2025-08-13.log");
    }

    // Test 3.6: OR condition using |
    {
        // Match keys starting with "prod" OR ending with "json"
        auto result = service_->GetReplicaListByRegex("^prod|\\.json$",
                                                      TenantId::Default());
        ASSERT_TRUE(result.has_value());
        // Expected: prod_key_alpha, prod_key_beta, config/user/settings.json
        EXPECT_EQ(result.value().size(), 3);
    }

    // Test 3.7: Regex that should not match anything
    {
        auto result = service_->GetReplicaListByRegex("^non_existent_prefix_",
                                                      TenantId::Default());
        // This should succeed but return an empty map.
        ASSERT_TRUE(result.has_value());
        EXPECT_TRUE(result.value().empty());
    }

    // Test 3.8: Exact match regex
    {
        auto result =
            service_->GetReplicaListByRegex("^short$", TenantId::Default());
        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(result.value().size(), 1);
        EXPECT_EQ(result.value().begin()->first, "short");
    }

    // Test 3.9: Initial test for non-existent key (as a sanity check)
    {
        auto get_result = service_->GetReplicaListByRegex(
            ".*absolutely_non_existent.*", TenantId::Default());
        // Depending on implementation, this could return an empty map or an
        // error. Let's assume it returns an empty map for a valid regex with no
        // matches.
        ASSERT_TRUE(get_result.has_value());
        EXPECT_TRUE(get_result.value().empty());
    }
}

TEST_F(MasterServiceTest, RemoveByRegex) {
    const uint64_t kv_lease_ttl = 50;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();
    int times = 10;
    while (times--) {
        std::string key = "test_key" + std::to_string(times);
        uint64_t value_length = 1024;
        ReplicateConfig config;
        config.replica_num = 1;
        auto put_start_result = service_->PutStart(
            client_id, key, TenantId::Default(), value_length, config);
        ASSERT_TRUE(put_start_result.has_value());
        auto put_end_result = service_->PutEnd(
            client_id, key, TenantId::Default(), ReplicaType::MEMORY);
        ASSERT_TRUE(put_end_result.has_value());
        auto exist_result = service_->ExistKey(key, TenantId::Default());
        ASSERT_TRUE(exist_result.has_value());
    }
    // wait for all the lease to expire
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl));
    auto res = service_->RemoveByRegex("^test_key", TenantId::Default());
    ASSERT_TRUE(res.has_value());
    ASSERT_EQ(10, res.value());
    times = 10;
    while (times--) {
        std::string key = "test_key" + std::to_string(times);
        auto exist_result = service_->ExistKey(key, TenantId::Default());
        ASSERT_TRUE(exist_result.has_value());
        ASSERT_FALSE(exist_result.value());
    }
}

TEST_F(MasterServiceTest, CopyStart) {
    const uint64_t kv_lease_ttl = 50;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));

    // Mount 4 segments (segment_1, segment_2, segment_3, segment_4) with
    // PrepareSimpleSegment
    [[maybe_unused]] const auto context1 =
        PrepareSimpleSegment(*service_, "segment_1");
    [[maybe_unused]] const auto context2 =
        PrepareSimpleSegment(*service_, "segment_2");
    [[maybe_unused]] const auto context3 =
        PrepareSimpleSegment(*service_, "segment_3");
    [[maybe_unused]] const auto context4 =
        PrepareSimpleSegment(*service_, "segment_4");

    UUID client_id = generate_uuid();

    // Test Case 1: CopyStart a non-existent key, should fail.
    auto copy_result =
        service_->CopyStart(client_id, "non_existent_key", TenantId::Default(),
                            "segment_1", {"segment_2"});
    EXPECT_FALSE(copy_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, copy_result.error());

    // PutStart an object with 1 replica and preferred_segment=segment_1 for
    // testing
    std::string key = "test_key";
    uint64_t slice_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_1";

    auto put_start_result = service_->PutStart(
        client_id, key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());

    // Test Case 2: CopyStart to segment_2 and segment_3, should fail because
    // the only replica is not completed.
    copy_result = service_->CopyStart(client_id, key, TenantId::Default(),
                                      "segment_1", {"segment_2", "segment_3"});
    EXPECT_FALSE(copy_result.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_NOT_FOUND, copy_result.error());

    // PutEnd the object.
    auto put_end_result = service_->PutEnd(client_id, key, TenantId::Default(),
                                           ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    // Test Case 3: CopyStart to segment_2 and segment_3, should success.
    copy_result = service_->CopyStart(client_id, key, TenantId::Default(),
                                      "segment_1", {"segment_2", "segment_3"});
    EXPECT_TRUE(copy_result.has_value());
    auto copy_response = copy_result.value();
    EXPECT_EQ("segment_1", copy_response.source.get_memory_descriptor()
                               .buffer_descriptor.transport_endpoint_);
    EXPECT_EQ(2, copy_response.targets.size());

    // Test Case 4: Try remove the object, should fail because it is copying.
    auto remove_result = service_->Remove(key, TenantId::Default());
    EXPECT_FALSE(remove_result.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_IS_NOT_READY, remove_result.error());

    // Test Case 5: CopyStart to segment_4, should fail because there is an
    // ongoing copy task.
    copy_result = service_->CopyStart(client_id, key, TenantId::Default(),
                                      "segment_1", {"segment_4"});
    EXPECT_FALSE(copy_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_HAS_REPLICATION_TASK, copy_result.error());

    // Test Case 6: CopyEnd, should success and the object now has 3 replicas.
    auto copy_end_result =
        service_->CopyEnd(client_id, key, TenantId::Default());
    EXPECT_TRUE(copy_end_result.has_value());
    auto get_result = service_->GetReplicaList(key, TenantId::Default());
    EXPECT_TRUE(get_result.has_value());
    EXPECT_EQ(3, get_result.value().replicas.size());

    // Test Case 7: Copy from a non-existent replica to segment_3 and
    // segment_4, should fail.
    copy_result =
        service_->CopyStart(client_id, key, TenantId::Default(),
                            "non_existent_segment", {"segment_3", "segment_4"});
    EXPECT_FALSE(copy_result.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_NOT_FOUND, copy_result.error());

    // Test Case 8: Copy to segment_4 and a non-existent segment, should fail.
    copy_result =
        service_->CopyStart(client_id, key, TenantId::Default(), "segment_1",
                            {"segment_4", "non_existent_segment"});
    EXPECT_FALSE(copy_result.has_value());
    EXPECT_EQ(ErrorCode::SEGMENT_NOT_FOUND, copy_result.error());

    // Test Case 9: Copy to segment_3 and segment_4, should skip segment_3 and
    // successfully copy to segment_4.
    copy_result = service_->CopyStart(client_id, key, TenantId::Default(),
                                      "segment_1", {"segment_3", "segment_4"});
    EXPECT_TRUE(copy_result.has_value());
    copy_response = copy_result.value();
    EXPECT_EQ("segment_1", copy_response.source.get_memory_descriptor()
                               .buffer_descriptor.transport_endpoint_);
    EXPECT_EQ(1, copy_response.targets
                     .size());  // Only 1 replica since segment_3 is skipped
    EXPECT_EQ("segment_4", copy_response.targets[0]
                               .get_memory_descriptor()
                               .buffer_descriptor.transport_endpoint_);

    // End the copy operation to clean up state
    copy_end_result = service_->CopyEnd(client_id, key, TenantId::Default());
    EXPECT_TRUE(copy_end_result.has_value());
    get_result = service_->GetReplicaList(key, TenantId::Default());
    EXPECT_TRUE(get_result.has_value());
    EXPECT_EQ(4, get_result.value().replicas.size());

    // Test Case 10: Copy to segment_4 again, should skip because it's already
    // used.
    copy_result = service_->CopyStart(client_id, key, TenantId::Default(),
                                      "segment_1", {"segment_4"});
    EXPECT_TRUE(copy_result.has_value());
    copy_response = copy_result.value();
    EXPECT_EQ("segment_1", copy_response.source.get_memory_descriptor()
                               .buffer_descriptor.transport_endpoint_);
    EXPECT_EQ(0,
              copy_response.targets
                  .size());  // No replicas since segment_4 is already used

    // Wait for the lease to expire
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl * 2));

    // Test Case 11: Try remove the object, should fail because it is copying.
    remove_result = service_->Remove(key, TenantId::Default());
    EXPECT_FALSE(remove_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_HAS_REPLICATION_TASK, remove_result.error());

    // Clean up the copy operation
    copy_end_result = service_->CopyEnd(client_id, key, TenantId::Default());
    EXPECT_TRUE(copy_end_result.has_value());

    // Wait for the lease to expire
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl * 2));

    // Test Case 12: Try remove the object, should success.
    remove_result = service_->Remove(key, TenantId::Default());
    EXPECT_TRUE(remove_result.has_value());
}

TEST_F(MasterServiceTest, CopyEnd) {
    std::unique_ptr<MasterService> service_(new MasterService());

    // Mount 3 segments (segment_1, segment_2, segment_3) with
    // PrepareSimpleSegment
    [[maybe_unused]] const auto context1 =
        PrepareSimpleSegment(*service_, "segment_1");
    [[maybe_unused]] const auto context2 =
        PrepareSimpleSegment(*service_, "segment_2");
    [[maybe_unused]] const auto context3 =
        PrepareSimpleSegment(*service_, "segment_3");

    UUID client_id = generate_uuid();
    UUID invalid_client_id = generate_uuid();

    // Test Case 1: CopyEnd a non-existent key, should fail.
    auto copy_end_result =
        service_->CopyEnd(client_id, "non_existent_key", TenantId::Default());
    EXPECT_FALSE(copy_end_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, copy_end_result.error());

    // Put an object with 1 replica and preferred_segment=segment_1 for testing
    std::string key = "test_key";
    uint64_t slice_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_1";

    auto put_start_result = service_->PutStart(
        client_id, key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    auto put_end_result = service_->PutEnd(client_id, key, TenantId::Default(),
                                           ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    // Test Case 2: CopyEnd the object, should fail because there is no ongoing
    // copy task.
    copy_end_result = service_->CopyEnd(client_id, key, TenantId::Default());
    EXPECT_FALSE(copy_end_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NO_REPLICATION_TASK, copy_end_result.error());

    // CopyStart the object to segment_2
    auto copy_start_result = service_->CopyStart(
        client_id, key, TenantId::Default(), "segment_1", {"segment_2"});
    ASSERT_TRUE(copy_start_result.has_value());

    // Test Case 3: CopyEnd with an invalid client id, should fail.
    copy_end_result =
        service_->CopyEnd(invalid_client_id, key, TenantId::Default());
    EXPECT_FALSE(copy_end_result.has_value());
    EXPECT_EQ(ErrorCode::ILLEGAL_CLIENT, copy_end_result.error());

    // Test Case 4: MoveEnd the object, should fail because the ongoing task is
    // Copy.
    auto move_end_result =
        service_->MoveEnd(client_id, key, TenantId::Default());
    EXPECT_FALSE(move_end_result.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, move_end_result.error());

    // Test Case 5: CopyEnd, should success.
    copy_end_result = service_->CopyEnd(client_id, key, TenantId::Default());
    EXPECT_TRUE(copy_end_result.has_value());

    // Verify we now have 2 replicas
    auto get_result = service_->GetReplicaList(key, TenantId::Default());
    EXPECT_TRUE(get_result.has_value());
    EXPECT_EQ(2, get_result.value().replicas.size());

    // CopyStart the object from segment_1 to segment_3, then unmount segment_1
    copy_start_result = service_->CopyStart(client_id, key, TenantId::Default(),
                                            "segment_1", {"segment_3"});
    ASSERT_TRUE(copy_start_result.has_value());

    // Unmount segment_1 to simulate source gone
    auto unmount_result =
        service_->UnmountSegment(context1.segment_id, context1.client_id);
    ASSERT_TRUE(unmount_result.has_value());

    // Test Case 6: CopyEnd, should fail because the source is gone, the object
    // should have only 1 replica from segment_2.
    copy_end_result = service_->CopyEnd(client_id, key, TenantId::Default());
    EXPECT_FALSE(copy_end_result.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_IS_GONE, copy_end_result.error());
    get_result = service_->GetReplicaList(key, TenantId::Default());
    EXPECT_TRUE(get_result.has_value());
    auto& replicas = get_result.value().replicas;
    EXPECT_EQ(1, replicas.size());
    EXPECT_EQ("segment_2", replicas[0]
                               .get_memory_descriptor()
                               .buffer_descriptor.transport_endpoint_);

    // CopyStart the object from segment_2 to segment_3, then unmount segment_3
    copy_start_result = service_->CopyStart(client_id, key, TenantId::Default(),
                                            "segment_2", {"segment_3"});
    ASSERT_TRUE(copy_start_result.has_value());

    // Unmount segment_3 to simulate target gone
    unmount_result =
        service_->UnmountSegment(context3.segment_id, context3.client_id);
    ASSERT_TRUE(unmount_result.has_value());

    // Test Case 7: CopyEnd, should fail because the target is gone, the object
    // should have only 1 replica from segment_2.
    copy_end_result = service_->CopyEnd(client_id, key, TenantId::Default());
    EXPECT_FALSE(copy_end_result.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_IS_GONE, copy_end_result.error());
    get_result = service_->GetReplicaList(key, TenantId::Default());
    EXPECT_TRUE(get_result.has_value());
    replicas = get_result.value().replicas;
    EXPECT_EQ(1, replicas.size());
    EXPECT_EQ("segment_2", replicas[0]
                               .get_memory_descriptor()
                               .buffer_descriptor.transport_endpoint_);
}

TEST_F(MasterServiceTest, CopyRevoke) {
    std::unique_ptr<MasterService> service_(new MasterService());

    // Mount 2 segments (segment_1, segment_2) with
    // PrepareSimpleSegment
    [[maybe_unused]] const auto context1 =
        PrepareSimpleSegment(*service_, "segment_1");
    [[maybe_unused]] const auto context2 =
        PrepareSimpleSegment(*service_, "segment_2");

    UUID client_id = generate_uuid();
    UUID invalid_client_id = generate_uuid();

    // Test Case 1: CopyRevoke a non-existent key, should fail.
    auto copy_revoke_result = service_->CopyRevoke(
        client_id, "non_existent_key", TenantId::Default());
    EXPECT_FALSE(copy_revoke_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, copy_revoke_result.error());

    // Put an object with 1 replica and preferred_segment=segment_1 for testing
    std::string key = "test_key";
    uint64_t slice_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_1";

    auto put_start_result = service_->PutStart(
        client_id, key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    auto put_end_result = service_->PutEnd(client_id, key, TenantId::Default(),
                                           ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    // Test Case 2: CopyRevoke the object, should fail because there is no
    // ongoing copy task.
    copy_revoke_result =
        service_->CopyRevoke(client_id, key, TenantId::Default());
    EXPECT_FALSE(copy_revoke_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NO_REPLICATION_TASK,
              copy_revoke_result.error());

    // CopyStart the object to segment_2
    auto copy_start_result = service_->CopyStart(
        client_id, key, TenantId::Default(), "segment_1", {"segment_2"});
    ASSERT_TRUE(copy_start_result.has_value());

    // Test Case 3: CopyRevoke with an invalid client id, should fail.
    copy_revoke_result =
        service_->CopyRevoke(invalid_client_id, key, TenantId::Default());
    EXPECT_FALSE(copy_revoke_result.has_value());
    EXPECT_EQ(ErrorCode::ILLEGAL_CLIENT, copy_revoke_result.error());

    // Test Case 4: MoveRevoke the object, should fail because the ongoing task
    // is Copy.
    auto move_revoke_result =
        service_->MoveRevoke(client_id, key, TenantId::Default());
    EXPECT_FALSE(move_revoke_result.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, move_revoke_result.error());

    // Test Case 5: CopyRevoke, should success.
    copy_revoke_result =
        service_->CopyRevoke(client_id, key, TenantId::Default());
    EXPECT_TRUE(copy_revoke_result.has_value());

    // Verify we still have 1 replica (the copy was revoked)
    auto get_result = service_->GetReplicaList(key, TenantId::Default());
    EXPECT_TRUE(get_result.has_value());
    EXPECT_EQ(1, get_result.value().replicas.size());

    // CopyStart the object from segment_1 to segment_2 again, then unmount
    // segment_1
    copy_start_result = service_->CopyStart(client_id, key, TenantId::Default(),
                                            "segment_1", {"segment_2"});
    ASSERT_TRUE(copy_start_result.has_value());

    // Unmount segment_1 to simulate source gone
    auto unmount_result =
        service_->UnmountSegment(context1.segment_id, context1.client_id);
    ASSERT_TRUE(unmount_result.has_value());

    // Test Case 6: CopyRevoke, should success even though the source is gone,
    // the object should be erased too.
    copy_revoke_result =
        service_->CopyRevoke(client_id, key, TenantId::Default());
    EXPECT_TRUE(copy_revoke_result.has_value());

    // Verify the object has been removed.
    get_result = service_->GetReplicaList(key, TenantId::Default());
    EXPECT_FALSE(get_result.has_value());
}

TEST_F(MasterServiceTest, MoveStart) {
    const uint64_t kv_lease_ttl = 50;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));

    // Mount 3 segments (segment_1, segment_2, segment_3) with
    // PrepareSimpleSegment
    [[maybe_unused]] const auto context1 =
        PrepareSimpleSegment(*service_, "segment_1");
    [[maybe_unused]] const auto context2 =
        PrepareSimpleSegment(*service_, "segment_2");
    [[maybe_unused]] const auto context3 =
        PrepareSimpleSegment(*service_, "segment_3");

    UUID client_id = generate_uuid();

    // Test Case 1: MoveStart a non-existent key, should fail.
    auto move_start_result =
        service_->MoveStart(client_id, "non_existent_key", TenantId::Default(),
                            "segment_1", "segment_2");
    EXPECT_FALSE(move_start_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, move_start_result.error());

    // Put an object with 1 replica and preferred_segment=segment_1 for testing
    std::string key = "test_key";
    uint64_t slice_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_1";

    auto put_start_result = service_->PutStart(
        client_id, key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());

    // Test Case 2: MoveStart the object, should fail because the only replica
    // is not completed.
    move_start_result = service_->MoveStart(client_id, key, TenantId::Default(),
                                            "segment_1", "segment_2");
    EXPECT_FALSE(move_start_result.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_NOT_FOUND, move_start_result.error());

    // PutEnd the object.
    auto put_end_result = service_->PutEnd(client_id, key, TenantId::Default(),
                                           ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    // Copy the object to segment_3.
    auto copy_start_result = service_->CopyStart(
        client_id, key, TenantId::Default(), "segment_1", {"segment_3"});
    ASSERT_TRUE(copy_start_result.has_value());
    auto copy_end_result =
        service_->CopyEnd(client_id, key, TenantId::Default());
    ASSERT_TRUE(copy_end_result.has_value());

    // Test Case 3: MoveStart with source and target be the same, should fail.
    move_start_result = service_->MoveStart(client_id, key, TenantId::Default(),
                                            "segment_1", "segment_1");
    EXPECT_FALSE(move_start_result.has_value());
    EXPECT_EQ(move_start_result.error(), ErrorCode::INVALID_PARAMS);

    // Test Case 4: MoveStart to segment_2, should succeed.
    move_start_result = service_->MoveStart(client_id, key, TenantId::Default(),
                                            "segment_1", "segment_2");
    EXPECT_TRUE(move_start_result.has_value());
    auto move_response = move_start_result.value();
    EXPECT_EQ("segment_1", move_response.source.get_memory_descriptor()
                               .buffer_descriptor.transport_endpoint_);
    EXPECT_TRUE(move_response.target.has_value());
    EXPECT_EQ("segment_2", move_response.target.value()
                               .get_memory_descriptor()
                               .buffer_descriptor.transport_endpoint_);

    // Test Case 5: Try remove the object, should fail because it is moving.
    auto remove_result = service_->Remove(key, TenantId::Default());
    EXPECT_FALSE(remove_result.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_IS_NOT_READY, remove_result.error());

    // Test Case 6: MoveStart again, should fail because there is an ongoing
    // move task.
    move_start_result = service_->MoveStart(client_id, key, TenantId::Default(),
                                            "segment_1", "segment_3");
    EXPECT_FALSE(move_start_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_HAS_REPLICATION_TASK,
              move_start_result.error());

    // Test Case 7: MoveEnd, should succeed and the object now has 2 replicas
    // from segment_2 and segment_3
    auto move_end_result =
        service_->MoveEnd(client_id, key, TenantId::Default());
    EXPECT_TRUE(move_end_result.has_value());

    auto get_result = service_->GetReplicaList(key, TenantId::Default());
    EXPECT_TRUE(get_result.has_value());
    auto& replicas = get_result.value().replicas;
    EXPECT_EQ(2, replicas.size());

    // Test Case 8: Move from a non-existent replica to segment_1, should fail.
    move_start_result =
        service_->MoveStart(client_id, key, TenantId::Default(),
                            "non_existent_segment", "segment_1");
    EXPECT_FALSE(move_start_result.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_NOT_FOUND, move_start_result.error());

    // Test Case 8.5: Move to a non-existent target segment, should fail.
    move_start_result =
        service_->MoveStart(client_id, key, TenantId::Default(), "segment_2",
                            "non_existent_segment");
    EXPECT_FALSE(move_start_result.has_value());
    EXPECT_EQ(ErrorCode::SEGMENT_NOT_FOUND, move_start_result.error());

    // Test Case 9: Move to an already existing segment, should succeed but
    // return nullopt.
    move_start_result = service_->MoveStart(client_id, key, TenantId::Default(),
                                            "segment_2", "segment_3");
    EXPECT_TRUE(move_start_result.has_value());
    move_response = move_start_result.value();
    EXPECT_EQ("segment_2", move_response.source.get_memory_descriptor()
                               .buffer_descriptor.transport_endpoint_);
    EXPECT_FALSE(move_response.target.has_value());

    // Test Case 10: Try remove the object, should fail because it is moving.
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl * 2));
    remove_result = service_->Remove(key, TenantId::Default());
    EXPECT_FALSE(remove_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_HAS_REPLICATION_TASK, remove_result.error());

    // End the move.
    move_end_result = service_->MoveEnd(client_id, key, TenantId::Default());
    EXPECT_TRUE(move_end_result.has_value());

    // Now the object should have only 1 replica on segment_3.
    get_result = service_->GetReplicaList(key, TenantId::Default());
    EXPECT_TRUE(get_result.has_value());
    replicas = get_result.value().replicas;
    EXPECT_EQ(1, replicas.size());
    EXPECT_EQ("segment_3", replicas[0]
                               .get_memory_descriptor()
                               .buffer_descriptor.transport_endpoint_);

    // Test Case 11: Try remove the object, should succeed after lease expires.
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl * 2));
    remove_result = service_->Remove(key, TenantId::Default());
    EXPECT_TRUE(remove_result.has_value());
}

TEST_F(MasterServiceTest, MoveEnd) {
    std::unique_ptr<MasterService> service_(new MasterService());

    // Mount 2 segments (segment_1, segment_2) with
    // PrepareSimpleSegment
    [[maybe_unused]] const auto context1 =
        PrepareSimpleSegment(*service_, "segment_1");
    [[maybe_unused]] const auto context2 =
        PrepareSimpleSegment(*service_, "segment_2");

    UUID client_id = generate_uuid();
    UUID invalid_client_id = generate_uuid();

    // Test Case 1: MoveEnd a non-existent key, should fail.
    auto move_end_result =
        service_->MoveEnd(client_id, "non_existent_key", TenantId::Default());
    EXPECT_FALSE(move_end_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, move_end_result.error());

    // Put an object with 1 replica and preferred_segment=segment_1 for testing
    std::string key = "test_key";
    uint64_t slice_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_1";

    auto put_start_result = service_->PutStart(
        client_id, key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    auto put_end_result = service_->PutEnd(client_id, key, TenantId::Default(),
                                           ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    // Test Case 2: MoveEnd the object, should fail because there is no ongoing
    // move task.
    move_end_result = service_->MoveEnd(client_id, key, TenantId::Default());
    EXPECT_FALSE(move_end_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NO_REPLICATION_TASK, move_end_result.error());

    // MoveStart the object to segment_2
    auto move_start_result = service_->MoveStart(
        client_id, key, TenantId::Default(), "segment_1", "segment_2");
    ASSERT_TRUE(move_start_result.has_value());

    // Test Case 3: MoveEnd with an invalid client id, should fail.
    move_end_result =
        service_->MoveEnd(invalid_client_id, key, TenantId::Default());
    EXPECT_FALSE(move_end_result.has_value());
    EXPECT_EQ(ErrorCode::ILLEGAL_CLIENT, move_end_result.error());

    // Test Case 4: CopyEnd the object, should fail because the ongoing task is
    // Move.
    auto copy_end_result =
        service_->CopyEnd(client_id, key, TenantId::Default());
    EXPECT_FALSE(copy_end_result.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, copy_end_result.error());

    // Test Case 5: MoveEnd, should success.
    move_end_result = service_->MoveEnd(client_id, key, TenantId::Default());
    EXPECT_TRUE(move_end_result.has_value());

    // Verify we still have 1 replica (the move was successful)
    auto get_result = service_->GetReplicaList(key, TenantId::Default());
    EXPECT_TRUE(get_result.has_value());
    EXPECT_EQ(1, get_result.value().replicas.size());

    // MoveStart the object from segment_2 to segment_1 again, then unmount
    // segment_2
    move_start_result = service_->MoveStart(client_id, key, TenantId::Default(),
                                            "segment_2", "segment_1");
    ASSERT_TRUE(move_start_result.has_value());

    // Unmount segment_2 to simulate source gone
    auto unmount_result =
        service_->UnmountSegment(context2.segment_id, context2.client_id);
    ASSERT_TRUE(unmount_result.has_value());

    // Test Case 6: MoveEnd, should fail because the source is gone.
    move_end_result = service_->MoveEnd(client_id, key, TenantId::Default());
    EXPECT_FALSE(move_end_result.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_IS_GONE, move_end_result.error());

    // Remount segment_2 for target-gone test.
    const auto remounted_context2 =
        PrepareSimpleSegment(*service_, "segment_2");

    // Put another object with 1 replica on segment_1 for target-gone test.
    std::string target_gone_key = "target_gone_key";
    config.preferred_segment = "segment_1";
    put_start_result = service_->PutStart(
        client_id, target_gone_key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    put_end_result = service_->PutEnd(client_id, target_gone_key,
                                      TenantId::Default(), ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    // MoveStart the object from segment_1 to segment_2, then unmount
    // segment_2
    move_start_result =
        service_->MoveStart(client_id, target_gone_key, TenantId::Default(),
                            "segment_1", "segment_2");
    ASSERT_TRUE(move_start_result.has_value());

    // Unmount segment_2 to simulate target gone
    unmount_result = service_->UnmountSegment(remounted_context2.segment_id,
                                              remounted_context2.client_id);
    ASSERT_TRUE(unmount_result.has_value());

    // Test Case 7: MoveEnd, should fail because the target is gone, but the
    // source refcnt must be released before the move task is erased.
    move_end_result =
        service_->MoveEnd(client_id, target_gone_key, TenantId::Default());
    EXPECT_FALSE(move_end_result.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_IS_GONE, move_end_result.error());

    const auto source_refcnt =
        GetReplicaRefcntBySegmentName(*service_, target_gone_key, "segment_1");
    ASSERT_TRUE(source_refcnt.has_value());
    EXPECT_EQ(0, source_refcnt.value());

    auto upsert_start_result = service_->UpsertStart(
        client_id, target_gone_key, TenantId::Default(), slice_length, config);
    EXPECT_TRUE(upsert_start_result.has_value());

    auto move_revoke_result =
        service_->MoveRevoke(client_id, target_gone_key, TenantId::Default());
    EXPECT_FALSE(move_revoke_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NO_REPLICATION_TASK,
              move_revoke_result.error());

    if (upsert_start_result.has_value()) {
        EXPECT_TRUE(service_
                        ->UpsertRevoke(client_id, target_gone_key,
                                       TenantId::Default(), ReplicaType::MEMORY)
                        .has_value());
    }
}

TEST_F(MasterServiceTest, MoveRevoke) {
    std::unique_ptr<MasterService> service_(new MasterService());

    // Mount 2 segments (segment_1, segment_2) with PrepareSimpleSegment
    [[maybe_unused]] const auto context1 =
        PrepareSimpleSegment(*service_, "segment_1");
    [[maybe_unused]] const auto context2 =
        PrepareSimpleSegment(*service_, "segment_2");

    UUID client_id = generate_uuid();
    UUID invalid_client_id = generate_uuid();

    // Test Case 1: MoveRevoke a non-existent key, should fail.
    auto move_revoke_result = service_->MoveRevoke(
        client_id, "non_existent_key", TenantId::Default());
    EXPECT_FALSE(move_revoke_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, move_revoke_result.error());

    // Put an object with 1 replica and preferred_segment=segment_1 for testing
    std::string key = "test_key";
    uint64_t slice_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_1";

    auto put_start_result = service_->PutStart(
        client_id, key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    auto put_end_result = service_->PutEnd(client_id, key, TenantId::Default(),
                                           ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    // Test Case 2: MoveRevoke the object, should fail because there is no
    // ongoing move task.
    move_revoke_result =
        service_->MoveRevoke(client_id, key, TenantId::Default());
    EXPECT_FALSE(move_revoke_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NO_REPLICATION_TASK,
              move_revoke_result.error());

    // MoveStart the object from segment_1 to segment_2
    auto move_start_result = service_->MoveStart(
        client_id, key, TenantId::Default(), "segment_1", "segment_2");
    ASSERT_TRUE(move_start_result.has_value());

    // Test Case 3: MoveRevoke with an invalid client id, should fail.
    move_revoke_result =
        service_->MoveRevoke(invalid_client_id, key, TenantId::Default());
    EXPECT_FALSE(move_revoke_result.has_value());
    EXPECT_EQ(ErrorCode::ILLEGAL_CLIENT, move_revoke_result.error());

    // Test Case 4: CopyRevoke the object, should fail because the ongoing task
    // is Move.
    auto copy_revoke_result =
        service_->CopyRevoke(client_id, key, TenantId::Default());
    EXPECT_FALSE(copy_revoke_result.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, copy_revoke_result.error());

    // Test Case 5: MoveRevoke, should succeed.
    move_revoke_result =
        service_->MoveRevoke(client_id, key, TenantId::Default());
    EXPECT_TRUE(move_revoke_result.has_value());

    // Verify we still have 1 replica (the move was revoked)
    auto get_result = service_->GetReplicaList(key, TenantId::Default());
    EXPECT_TRUE(get_result.has_value());
    auto& replicas = get_result.value().replicas;
    EXPECT_EQ(1, replicas.size());
    EXPECT_EQ("segment_1", replicas[0]
                               .get_memory_descriptor()
                               .buffer_descriptor.transport_endpoint_);

    // MoveStart the object from segment_1 to segment_2 again, then unmount
    // segment_1
    move_start_result = service_->MoveStart(client_id, key, TenantId::Default(),
                                            "segment_1", "segment_2");
    ASSERT_TRUE(move_start_result.has_value());

    // Unmount segment_1 to simulate source gone
    auto unmount_result =
        service_->UnmountSegment(context1.segment_id, context1.client_id);
    ASSERT_TRUE(unmount_result.has_value());

    // Test Case 6: MoveRevoke, should succeed even though the source is gone.
    move_revoke_result =
        service_->MoveRevoke(client_id, key, TenantId::Default());
    EXPECT_TRUE(move_revoke_result.has_value());

    // The object should be erased as there is no replica left.
    get_result = service_->GetReplicaList(key, TenantId::Default());
    EXPECT_FALSE(get_result.has_value());
}

TEST_F(MasterServiceTest, ProtectCopyMoveSourceFromEviction) {
    const uint64_t kv_lease_ttl = 100;
    const uint64_t client_live_ttl = 600;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .set_client_live_ttl_sec(client_live_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));

    // Mount 2 segments (segment_1, segment_2) with PrepareSimpleSegment, each
    // 16 MB
    constexpr size_t kBaseAddr = 0x100000000;
    constexpr size_t kSegmentSize = 16 * 1024 * 1024;  // 16 MB
    [[maybe_unused]] const auto context1 =
        PrepareSimpleSegment(*service_, "segment_1", kBaseAddr, kSegmentSize);
    [[maybe_unused]] const auto context2 =
        PrepareSimpleSegment(*service_, "segment_2", kBaseAddr, kSegmentSize);
    // The segments' clients ping: allocated on throughout.
    KeepAlive alive(*service_, {context1.client_id, context2.client_id});

    UUID client_id = generate_uuid();

    const std::string copy_key = "copy_key";
    const std::string move_key = "move_key";
    uint64_t slice_length = 1024 * 1024;
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_1";

    // Put two objects for move and copy tests.
    auto put_start_result = service_->PutStart(
        client_id, copy_key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    auto put_end_result = service_->PutEnd(
        client_id, copy_key, TenantId::Default(), ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    put_start_result = service_->PutStart(
        client_id, move_key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    put_end_result = service_->PutEnd(client_id, move_key, TenantId::Default(),
                                      ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    // Start copy and move operations.
    auto copy_start_result = service_->CopyStart(
        client_id, copy_key, TenantId::Default(), "segment_1", {"segment_2"});
    ASSERT_TRUE(copy_start_result.has_value());

    auto move_start_result = service_->MoveStart(
        client_id, move_key, TenantId::Default(), "segment_1", "segment_2");
    ASSERT_TRUE(move_start_result.has_value());

    // Put more objects to trigger eviction. Do not prefer any segments.
    config.preferred_segment = "";
    for (size_t i = 0; i < 128 * (kSegmentSize * 2 / slice_length); ++i) {
        std::string key = "test_key_" + std::to_string(i);
        auto put_start_result = service_->PutStart(
            client_id, key, TenantId::Default(), slice_length, config);
        if (put_start_result.has_value()) {
            auto put_end_result = service_->PutEnd(
                client_id, key, TenantId::Default(), ReplicaType::MEMORY);
            ASSERT_TRUE(put_end_result.has_value());
        } else {
            // wait for eviction to work
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }

    // Wait all objects lease expiring and then remove them.
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl * 2));
    auto remove_all_result = service_->RemoveAll();
    ASSERT_TRUE(remove_all_result > 0);

    // Try end copy and move operations, should success.
    auto copy_end_result =
        service_->CopyEnd(client_id, copy_key, TenantId::Default());
    EXPECT_TRUE(copy_end_result.has_value());

    auto move_end_result =
        service_->MoveEnd(client_id, move_key, TenantId::Default());
    EXPECT_TRUE(move_end_result.has_value());
}

TEST_F(MasterServiceTest, DiscardTimeoutCopyMove) {
    const uint64_t kv_lease_ttl = 100;
    const uint64_t client_live_ttl = 600;
    const uint64_t put_discard_timeout = 1;
    const uint64_t put_release_timeout = 2;
    auto service_config =
        MasterServiceConfig::builder()
            .set_default_kv_lease_ttl(kv_lease_ttl)
            .set_client_live_ttl_sec(client_live_ttl)
            .set_put_start_discard_timeout_sec(put_discard_timeout)
            .set_put_start_release_timeout_sec(put_release_timeout)
            .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));

    // Mount 2 segments (segment_1, segment_2) with PrepareSimpleSegment, each
    // 16 MB
    constexpr size_t kBaseAddr = 0x100000000;
    constexpr size_t kSegmentSize = 16 * 1024 * 1024;  // 16 MB
    [[maybe_unused]] const auto context1 =
        PrepareSimpleSegment(*service_, "segment_1", kBaseAddr, kSegmentSize);
    [[maybe_unused]] const auto context2 =
        PrepareSimpleSegment(*service_, "segment_2", kBaseAddr, kSegmentSize);
    // The segments' clients ping: allocated on throughout.
    KeepAlive alive(*service_, {context1.client_id, context2.client_id});

    UUID client_id = generate_uuid();

    const std::string copy_key = "copy_key";
    const std::string move_key = "move_key";
    uint64_t slice_length = 1024 * 1024;
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_1";

    // Put two objects for move and copy tests.
    auto put_start_result = service_->PutStart(
        client_id, copy_key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    auto put_end_result = service_->PutEnd(
        client_id, copy_key, TenantId::Default(), ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    put_start_result = service_->PutStart(
        client_id, move_key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    put_end_result = service_->PutEnd(client_id, move_key, TenantId::Default(),
                                      ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    // Start copy and move operations.
    auto copy_start_result = service_->CopyStart(
        client_id, copy_key, TenantId::Default(), "segment_1", {"segment_2"});
    ASSERT_TRUE(copy_start_result.has_value());

    auto move_start_result = service_->MoveStart(
        client_id, move_key, TenantId::Default(), "segment_1", "segment_2");
    ASSERT_TRUE(move_start_result.has_value());

    // Wait for the operations timeout.
    std::this_thread::sleep_for(std::chrono::seconds(put_release_timeout));

    // Put more objects to trigger eviction. Do not prefer any segments.
    config.preferred_segment = "";
    for (size_t i = 0; i < 128 * (kSegmentSize * 2 / slice_length); ++i) {
        std::string key = "test_key_" + std::to_string(i);
        auto put_start_result = service_->PutStart(
            client_id, key, TenantId::Default(), slice_length, config);
        if (put_start_result.has_value()) {
            auto put_end_result = service_->PutEnd(
                client_id, key, TenantId::Default(), ReplicaType::MEMORY);
            ASSERT_TRUE(put_end_result.has_value());
        } else {
            // wait for eviction to work
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }

    // Try end copy and move operations, should fail because the objects are
    // evicted.
    auto copy_end_result =
        service_->CopyEnd(client_id, copy_key, TenantId::Default());
    EXPECT_FALSE(copy_end_result.has_value());
    EXPECT_EQ(copy_end_result.error(), ErrorCode::OBJECT_NOT_FOUND);

    auto move_end_result =
        service_->MoveEnd(client_id, move_key, TenantId::Default());
    EXPECT_FALSE(move_end_result.has_value());
    EXPECT_EQ(move_end_result.error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST_F(MasterServiceTest, RemoveByRegexComplex) {
    const uint64_t kv_lease_ttl = 100;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    auto service_ = std::make_unique<MasterService>(service_config);
    const UUID client_id = generate_uuid();

    // 1. Mount segment
    [[maybe_unused]] const auto context =
        PrepareSimpleSegment(*service_, "test_segment_remove");

    // A helper lambda to repopulate the store for each test case
    auto populate_store = [&]() {
        std::vector<std::string> keys_to_put = {
            "test_key_01",
            "test_key_02",
            "test_key_10",
            "prod_key_alpha",
            "prod_key_beta",
            "data_part_1_chunk_a",
            "data_part_2_chunk_b",
            "config/user/settings.json",
            "logs/app-2025-08-13.log",
            "short",
            "a_very_very_very_long_key_that_tests_length_limits",
            "test-key-extra",
            "another_key"};
        for (const auto& key : keys_to_put) {
            put_object(*service_, client_id, key);
        }
        // Wait for potential lease propagation
        std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl));
    };

    // --- Test Case 1: Remove a specific subset and verify ---
    {
        SCOPED_TRACE("Test Case 1: Removing keys with prefix 'test_key_'");
        populate_store();

        // Action: Remove keys starting with "test_key_"
        auto remove_result =
            service_->RemoveByRegex("^test_key_", TenantId::Default());
        ASSERT_TRUE(remove_result.has_value());
        EXPECT_EQ(remove_result.value(), 3);  // Should remove 3 keys

        // Verification: Check which keys were deleted and which remain
        std::vector<std::string> deleted_keys = {"test_key_01", "test_key_02",
                                                 "test_key_10"};
        for (const auto& key : deleted_keys) {
            auto exist_result = service_->ExistKey(key, TenantId::Default());
            ASSERT_TRUE(exist_result.has_value());
            EXPECT_FALSE(exist_result.value())
                << "Key " << key << " should have been deleted.";
        }

        std::vector<std::string> remaining_keys = {
            "prod_key_alpha", "short", "test-key-extra"};  // Sample a few
        for (const auto& key : remaining_keys) {
            auto exist_result = service_->ExistKey(key, TenantId::Default());
            ASSERT_TRUE(exist_result.has_value());
            EXPECT_TRUE(exist_result.value())
                << "Key " << key << " should NOT have been deleted.";
        }
    }

    // --- Test Case 2: Remove everything ---
    {
        SCOPED_TRACE("Test Case 2: Removing all keys with '.*'");
        // Store is already populated from the previous (failed) test run, or we
        // can repopulate For isolation, let's assume we start fresh
        auto service_config = MasterServiceConfig::builder()
                                  .set_default_kv_lease_ttl(kv_lease_ttl)
                                  .build();
        service_ = std::make_unique<MasterService>(service_config);
        [[maybe_unused]] const auto context_reset =
            PrepareSimpleSegment(*service_, "test_segment_remove");
        populate_store();

        size_t total_keys = 13;  // Count from the keys_to_put vector

        // Action: Remove all keys
        auto remove_result = service_->RemoveByRegex(".*", TenantId::Default());
        ASSERT_TRUE(remove_result.has_value());
        EXPECT_EQ(remove_result.value(), total_keys);

        // Verification: Check that no keys remain
        auto get_all_result =
            service_->GetReplicaListByRegex(".*", TenantId::Default());
        ASSERT_TRUE(get_all_result.has_value());
        EXPECT_TRUE(get_all_result.value().empty());
    }

    // --- Test Case 3: Attempt to remove with a non-matching pattern ---
    {
        SCOPED_TRACE("Test Case 3: Removing with a non-matching pattern");
        auto service_config = MasterServiceConfig::builder()
                                  .set_default_kv_lease_ttl(kv_lease_ttl)
                                  .build();
        service_ = std::make_unique<MasterService>(
            service_config);  // Reset the service
        [[maybe_unused]] const auto context_reset =
            PrepareSimpleSegment(*service_, "test_segment_remove");
        populate_store();

        size_t total_keys_before_remove = 13;

        // Action: Attempt to remove using a pattern that matches nothing
        auto remove_result = service_->RemoveByRegex("^nonexistent-pattern-",
                                                     TenantId::Default());
        ASSERT_TRUE(remove_result.has_value());
        EXPECT_EQ(remove_result.value(), 0);  // Should remove 0 keys

        // Verification: Check that all keys still exist
        auto get_all_result =
            service_->GetReplicaListByRegex(".*", TenantId::Default());
        ASSERT_TRUE(get_all_result.has_value());
        EXPECT_EQ(get_all_result.value().size(), total_keys_before_remove);
    }

    // --- Test Case 4: Remove based on a complex pattern and verify ---
    {
        SCOPED_TRACE(
            "Test Case 4: Removing based on file paths or containing digits");
        auto service_config = MasterServiceConfig::builder()
                                  .set_default_kv_lease_ttl(kv_lease_ttl)
                                  .build();
        service_ = std::make_unique<MasterService>(service_config);  // Reset
        [[maybe_unused]] const auto context_reset =
            PrepareSimpleSegment(*service_, "test_segment_remove");
        populate_store();

        // Action: Remove all keys that contain a slash '/' OR end with a number
        auto remove_result =
            service_->RemoveByRegex("/|\\d$", TenantId::Default());
        ASSERT_TRUE(remove_result.has_value());
        // Matches: "config/user/settings.json", "logs/app-2025-08-13.log",
        //          "test_key_01", "test_key_02", "test_key_10"
        // Note: logs/app-2025-08-13.log matches both, but is counted once.
        EXPECT_EQ(remove_result.value(),
                  5);  // The two paths + test_key_01 and test_key_02.
                       // (test_key_10 ends with 0) wait, no, 10 ends with 0.
        // Ah, \d$ matches a single digit at the end. So test_key_01,
        // test_key_02. test_key_10 does NOT match \d$. Let's refine the regex.
    }

    // --- Test Case 4 ---
    {
        SCOPED_TRACE(
            "Test Case 4 (Corrected): Removing based on complex pattern");
        auto service_config = MasterServiceConfig::builder()
                                  .set_default_kv_lease_ttl(kv_lease_ttl)
                                  .build();
        service_ = std::make_unique<MasterService>(service_config);  // Reset
        [[maybe_unused]] const auto context_reset =
            PrepareSimpleSegment(*service_, "test_segment_remove");
        populate_store();

        // Action: Remove all keys that contain "chunk" OR "config"
        auto remove_result =
            service_->RemoveByRegex("chunk|config", TenantId::Default());
        ASSERT_TRUE(remove_result.has_value());
        // Matches: "data_part_1_chunk_a", "data_part_2_chunk_b",
        // "config/user/settings.json"
        EXPECT_EQ(remove_result.value(), 3);

        // Verification
        auto exist_result_chunk =
            service_->ExistKey("data_part_1_chunk_a", TenantId::Default());
        ASSERT_TRUE(exist_result_chunk.has_value());
        EXPECT_FALSE(exist_result_chunk.value());

        auto exist_result_config = service_->ExistKey(
            "config/user/settings.json", TenantId::Default());
        ASSERT_TRUE(exist_result_config.has_value());
        EXPECT_FALSE(exist_result_config.value());

        auto exist_result_untouched =
            service_->ExistKey("prod_key_alpha", TenantId::Default());
        ASSERT_TRUE(exist_result_untouched.has_value());
        EXPECT_TRUE(exist_result_untouched.value());
    }
}

TEST_F(MasterServiceTest, RemoveAll) {
    const uint64_t kv_lease_ttl = 50;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();
    int times = 10;
    while (times--) {
        std::string key = "test_key" + std::to_string(times);
        uint64_t value_length = 1024;
        ReplicateConfig config;
        config.replica_num = 1;
        auto put_start_result = service_->PutStart(
            client_id, key, TenantId::Default(), value_length, config);
        ASSERT_TRUE(put_start_result.has_value());
        auto put_end_result = service_->PutEnd(
            client_id, key, TenantId::Default(), ReplicaType::MEMORY);
        ASSERT_TRUE(put_end_result.has_value());
        auto exist_result = service_->ExistKey(key, TenantId::Default());
        ASSERT_TRUE(exist_result.has_value());
    }
    // wait for all the lease to expire
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl));
    ASSERT_EQ(10, service_->RemoveAll());
    times = 10;
    while (times--) {
        std::string key = "test_key" + std::to_string(times);
        auto exist_result = service_->ExistKey(key, TenantId::Default());
        ASSERT_TRUE(exist_result.has_value());
        ASSERT_FALSE(exist_result.value());
    }
}

TEST_F(MasterServiceTest, SingleSliceMultiReplicaFlow) {
    const uint64_t kv_lease_ttl = 50;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    const UUID client_id = generate_uuid();

    // Mount 3 segments, each 64MB
    constexpr size_t kBaseAddr = 0x300000000;
    constexpr size_t kSegmentSize = 1024 * 1024 * 64;  // 64MB
    for (int i = 0; i < 3; ++i) {
        [[maybe_unused]] const auto context = PrepareSimpleSegment(
            *service_, "segment_" + std::to_string(i),
            kBaseAddr + static_cast<size_t>(i) * kSegmentSize, kSegmentSize);
    }

    // Test parameters
    std::string key = "multi_slice_object";
    constexpr size_t num_replicas = 3;
    constexpr size_t slice_length = 1024 * 1024 * 5;  // 5MB

    // Configure replication
    ReplicateConfig config;
    config.replica_num = num_replicas;
    std::vector<Replica::Descriptor> replica_list;

    // Test PutStart with multiple slices and replicas
    auto put_start_result = service_->PutStart(
        client_id, key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    replica_list = put_start_result.value();

    // Verify replica list properties
    ASSERT_EQ(num_replicas, replica_list.size());
    for (const auto& replica : replica_list) {
        // Verify replica status
        EXPECT_EQ(ReplicaStatus::PROCESSING, replica.status);

        // Verify slice length matches buffer descriptor
        EXPECT_EQ(slice_length,
                  replica.get_memory_descriptor().buffer_descriptor.size_);
    }

    // Test GetReplicaList during processing (should fail)
    auto get_result = service_->GetReplicaList(key, TenantId::Default());
    EXPECT_FALSE(get_result.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_IS_NOT_READY, get_result.error());

    // Complete the put operation
    auto put_end_result = service_->PutEnd(client_id, key, TenantId::Default(),
                                           ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    // Test GetReplicaList after completion
    auto get_result2 = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(get_result2.has_value());
    auto retrieved_replicas = get_result2.value().replicas;
    ASSERT_EQ(num_replicas, retrieved_replicas.size());

    // Verify final state of all replicas
    for (const auto& replica : retrieved_replicas) {
        EXPECT_EQ(ReplicaStatus::COMPLETE, replica.status);
        ASSERT_EQ(slice_length,
                  replica.get_memory_descriptor().buffer_descriptor.size_);
    }
}

TEST_F(MasterServiceTest, CleanupStaleHandlesTest) {
    std::unique_ptr<MasterService> service_(new MasterService());

    // Mount a segment for testing
    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 16;  // 16MB
    auto segment = MakeSegment("test_segment", buffer, size);
    UUID client_id = generate_uuid();

    // Mount the segment
    auto mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    // Create an object that will be stored in the segment
    std::string key = "segment_object";
    uint64_t slice_length = 1024 * 1024;  // One 1MB slice
    ReplicateConfig config;
    config.replica_num = 1;  // One replica

    // Create the object
    auto put_start_result = service_->PutStart(
        client_id, key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    auto put_end_result = service_->PutEnd(client_id, key, TenantId::Default(),
                                           ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    // Verify object exists
    auto get_result = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(get_result.has_value());
    auto retrieved_replicas = get_result.value().replicas;
    ASSERT_EQ(1, retrieved_replicas.size());

    // Unmount the segment
    auto unmount_result1 = service_->UnmountSegment(segment.id, client_id);
    ASSERT_TRUE(unmount_result1.has_value());

    // Try to get the object - it should be automatically removed since the
    // replica is invalid
    auto get_result2 = service_->GetReplicaList(key, TenantId::Default());
    EXPECT_FALSE(get_result2.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, get_result2.error());

    // Mount the segment again
    mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    // Create another object
    std::string key2 = "another_segment_object";
    auto put_start_result2 = service_->PutStart(
        client_id, key2, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result2.has_value());
    auto put_end_result2 = service_->PutEnd(
        client_id, key2, TenantId::Default(), ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result2.has_value());

    // Verify we can get it
    auto get_result3 = service_->GetReplicaList(key2, TenantId::Default());
    ASSERT_TRUE(get_result3.has_value());

    // Unmount the segment
    auto unmount_result2 = service_->UnmountSegment(segment.id, client_id);
    ASSERT_TRUE(unmount_result2.has_value());

    // Try to remove the object that should already be cleaned up
    auto remove_result = service_->Remove(key2, TenantId::Default());
    EXPECT_FALSE(remove_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, remove_result.error());
}

TEST_F(MasterServiceTest, ConcurrentWriteAndRemoveAll) {
    std::unique_ptr<MasterService> service_(new MasterService());
    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 256;  // 256MB for concurrent testing
    auto segment = MakeSegment("concurrent_segment", buffer, size);
    UUID client_id = generate_uuid();
    auto mount_result_concurrent = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result_concurrent.has_value());

    constexpr int num_threads = 4;
    constexpr int objects_per_thread = 100;
    std::atomic success_writes(0);
    std::atomic remove_all_done(false);
    std::atomic total_removed(0);

    // Writer threads
    std::vector<std::thread> writers;
    for (int i = 0; i < num_threads; ++i) {
        writers.emplace_back([&, i]() {
            for (int j = 0; j < objects_per_thread; ++j) {
                std::string key =
                    "key_" + std::to_string(i) + "_" + std::to_string(j);
                uint64_t slice_length = 1024;
                ReplicateConfig config;
                config.replica_num = 1;
                std::vector<Replica::Descriptor> replica_list;

                auto put_start_result = service_->PutStart(
                    client_id, key, TenantId::Default(), slice_length, config);
                if (put_start_result.has_value()) {
                    auto put_end_result =
                        service_->PutEnd(client_id, key, TenantId::Default(),
                                         ReplicaType::MEMORY);
                    if (put_end_result.has_value()) {
                        success_writes++;
                    }
                }

                // Random sleep to increase concurrency complexity
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(rand() % 10));
            }
        });
    }

    // RemoveAll thread
    std::thread remove_thread([&]() {
        std::this_thread::sleep_for(
            std::chrono::milliseconds(50));  // Let some writes start
        long removed = service_->RemoveAll();
        LOG(INFO) << "Removed " << removed
                  << " objects during concurrent writes";
        ASSERT_GT(removed, 0);
        remove_all_done = true;
        total_removed.fetch_add(removed);
    });

    // Join all threads
    for (auto& t : writers) {
        t.join();
    }
    remove_thread.join();

    // Verify results
    EXPECT_GT(success_writes, 0);
    EXPECT_TRUE(remove_all_done);

    // Final RemoveAll to ensure clean state
    long final_removed = service_->RemoveAll();
    LOG(INFO) << "Final RemoveAll removed " << final_removed << " objects";
    ASSERT_GT(final_removed, 0);
    total_removed.fetch_add(final_removed);
    ASSERT_EQ(total_removed, num_threads * objects_per_thread);
}

TEST_F(MasterServiceTest, ConcurrentReadAndRemoveAll) {
    // set a large kv_lease_ttl so the granted lease will not quickly expire
    const uint64_t kv_lease_ttl = 200;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 256;  // 256MB for concurrent testing
    auto segment = MakeSegment("concurrent_segment", buffer, size);
    UUID client_id = generate_uuid();
    auto mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    // Pre-populate with test data
    constexpr int num_objects = 1000;
    for (int i = 0; i < num_objects; ++i) {
        std::string key = "pre_key_" + std::to_string(i);
        uint64_t slice_length = 1024;
        ReplicateConfig config;
        config.replica_num = 1;

        auto put_start_result = service_->PutStart(
            client_id, key, TenantId::Default(), slice_length, config);
        ASSERT_TRUE(put_start_result.has_value());
        auto put_end_result = service_->PutEnd(
            client_id, key, TenantId::Default(), ReplicaType::MEMORY);
        ASSERT_TRUE(put_end_result.has_value());
    }

    std::atomic<int> success_reads(0);
    std::atomic<bool> remove_all_done(false);

    // Reader threads
    std::vector<std::thread> readers;
    for (int i = 0; i < 4; ++i) {
        readers.emplace_back([&]() {
            for (int j = 0; j < num_objects; ++j) {
                std::string key = "pre_key_" + std::to_string(j);
                auto get_result =
                    service_->GetReplicaList(key, TenantId::Default());
                if (get_result.has_value()) {
                    success_reads++;
                }

                // Random sleep to increase concurrency complexity
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(rand() % 5));
            }
        });
    }

    // RemoveAll thread
    std::thread remove_thread([&]() {
        std::this_thread::sleep_for(
            std::chrono::milliseconds(10));  // Let some reads start
        long removed = service_->RemoveAll();
        LOG(INFO) << "Removed " << removed
                  << " objects during concurrent reads";
        remove_all_done = true;
    });

    // Join all threads
    for (auto& t : readers) {
        t.join();
    }
    remove_thread.join();

    EXPECT_TRUE(remove_all_done);
    // Verify 0 < success_reads < num_objects
    EXPECT_GT(success_reads, 0);
    EXPECT_NE(success_reads, num_objects);

    // wait for all the lease to expire
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl));
    long removed = service_->RemoveAll();
    LOG(INFO) << "Removed " << removed << " objects after kv lease expired";

    // Verify all objects were removed
    for (int i = 0; i < num_objects; ++i) {
        std::string key = "pre_key_" + std::to_string(i);
        auto get_result = service_->GetReplicaList(key, TenantId::Default());
        EXPECT_FALSE(get_result.has_value());
        EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, get_result.error());
    }
}

TEST_F(MasterServiceTest, ConcurrentRemoveAllOperations) {
    std::unique_ptr<MasterService> service_(new MasterService());
    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 16 * 100;
    auto segment = MakeSegment("concurrent_segment", buffer, size);
    UUID client_id = generate_uuid();
    auto mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    // Pre-populate with test data
    constexpr int num_objects = 1000;
    for (int i = 0; i < num_objects; ++i) {
        std::string key = "pre_key_" + std::to_string(i);
        uint64_t slice_length = 1024;
        ReplicateConfig config;
        config.replica_num = 1;

        auto put_start_result = service_->PutStart(
            client_id, key, TenantId::Default(), slice_length, config);
        ASSERT_TRUE(put_start_result.has_value());
        auto put_end_result = service_->PutEnd(
            client_id, key, TenantId::Default(), ReplicaType::MEMORY);
        ASSERT_TRUE(put_end_result.has_value());
    }

    std::atomic<int> remove_all_count(0);

    // Two RemoveAll threads
    std::vector<std::thread> remove_threads;
    for (int i = 0; i < 2; ++i) {
        remove_threads.emplace_back([&]() {
            long removed = service_->RemoveAll();
            LOG(INFO) << "RemoveAll removed " << removed << " objects";
            remove_all_count += removed;
        });
    }

    // Join all threads
    for (auto& t : remove_threads) {
        t.join();
    }

    // Verify results - one RemoveAll should return num_objects, the other 0
    EXPECT_EQ(num_objects, remove_all_count);

    // Verify all objects were removed
    for (int i = 0; i < num_objects; ++i) {
        std::string key = "pre_key_" + std::to_string(i);
        auto get_result = service_->GetReplicaList(key, TenantId::Default());
        EXPECT_FALSE(get_result.has_value());
        EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, get_result.error());
    }
}

TEST_F(MasterServiceTest, UnmountSegmentHidesReplicasBeforeAsyncCleanup) {
    std::unique_ptr<MasterService> service_(new MasterService());

    // Mount two segments for testing
    constexpr size_t buffer1 = 0x300000000;
    constexpr size_t buffer2 = 0x400000000;
    constexpr size_t size = 1024 * 1024 * 16;

    auto segment1 = MakeSegment("segment1", buffer1, size);
    auto segment2 = MakeSegment("segment2", buffer2, size);
    UUID client_id = generate_uuid();
    auto mount_result1 = service_->MountSegment(segment1, client_id);
    ASSERT_TRUE(mount_result1.has_value());
    auto mount_result2 = service_->MountSegment(segment2, client_id);
    ASSERT_TRUE(mount_result2.has_value());

    // Create two objects in the two segments
    std::string key1 =
        GenerateKeyForSegment(client_id, service_, segment1.name);
    std::string key2 =
        GenerateKeyForSegment(client_id, service_, segment2.name);
    uint64_t slice_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;

    PauseReplicaCleanup(*service_);

    // Unmount segment1. The allocator becomes unavailable synchronously while
    // physical metadata cleanup runs on the eviction thread.
    auto unmount_result1 = service_->UnmountSegment(segment1.id, client_id);
    ASSERT_TRUE(unmount_result1.has_value());

    // Query paths must not expose the unavailable replica while its physical
    // metadata is still waiting for background cleanup.
    ASSERT_EQ(2u, service_->GetKeyCount());
    auto get_result1 = service_->GetReplicaList(key1, TenantId::Default());
    ASSERT_FALSE(get_result1.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, get_result1.error());

    auto exists1 = service_->ExistKey(key1, TenantId::Default());
    ASSERT_TRUE(exists1.has_value());
    EXPECT_FALSE(*exists1);
    auto exists2 = service_->ExistKey(key2, TenantId::Default());
    ASSERT_TRUE(exists2.has_value());
    EXPECT_TRUE(*exists2);

    auto batch_exists =
        service_->BatchExistKey({key1, key2}, TenantId::Default());
    ASSERT_EQ(2u, batch_exists.size());
    ASSERT_TRUE(batch_exists[0].has_value());
    EXPECT_FALSE(*batch_exists[0]);
    ASSERT_TRUE(batch_exists[1].has_value());
    EXPECT_TRUE(*batch_exists[1]);

    auto all_keys = service_->GetAllKeys(TenantId::Default());
    ASSERT_TRUE(all_keys.has_value());
    EXPECT_EQ(all_keys->end(),
              std::find(all_keys->begin(), all_keys->end(), key1));
    EXPECT_NE(all_keys->end(),
              std::find(all_keys->begin(), all_keys->end(), key2));

    // Verify objects in segment2 is still there
    auto get_result2 = service_->GetReplicaList(key2, TenantId::Default());
    ASSERT_TRUE(get_result2.has_value());

    // The eviction thread eventually removes the old physical metadata,
    // after which the same key can be inserted again.
    ResumeReplicaCleanup(*service_);
    ASSERT_TRUE(WaitForReplicaCleanup(*service_));
    ASSERT_EQ(1u, service_->GetKeyCount());

    // Verify put key1 will put into segment2 rather than segment1
    auto put_start_result = service_->PutStart(
        client_id, key1, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    replica_list = put_start_result.value();
    auto put_end_result = service_->PutEnd(client_id, key1, TenantId::Default(),
                                           ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());
    auto get_result3 = service_->GetReplicaList(key1, TenantId::Default());
    ASSERT_TRUE(get_result3.has_value());
    auto retrieved = get_result3.value();
    ASSERT_EQ(replica_list[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              segment2.name);
    EXPECT_EQ(2u, service_->GetKeyCount());
}

TEST_F(MasterServiceTest, UnmountSegmentKeepsSynchronousCleanupInHaMode) {
    auto config = MasterServiceConfig::builder().set_enable_ha(true).build();
    auto service = std::make_unique<MasterService>(config);

    auto segment = MakeSegment("ha_sync_segment");
    UUID client_id = generate_uuid();
    ASSERT_TRUE(service->MountSegment(segment, client_id).has_value());
    const auto key = GenerateKeyForSegment(client_id, service, segment.name);
    auto exists = service->ExistKey(key, TenantId::Default());
    ASSERT_TRUE(exists.has_value());
    ASSERT_TRUE(exists.value());

    ASSERT_TRUE(service->UnmountSegment(segment.id, client_id).has_value());
    EXPECT_EQ(0u, service->GetKeyCount());
}

TEST_F(MasterServiceTest, CopyInProgressDoesNotKeepUnmountedSourceVisible) {
    auto service = std::make_unique<MasterService>();
    const auto source =
        PrepareSimpleSegment(*service, "copy_source", kDefaultSegmentBase);
    PrepareSimpleSegment(*service, "copy_target",
                         kDefaultSegmentBase + kDefaultSegmentSize);

    const UUID client_id = generate_uuid();
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "copy_source";
    PutCompletedObject(*service, client_id, "copy_key", config);
    ASSERT_TRUE(service
                    ->CopyStart(client_id, "copy_key", TenantId::Default(),
                                "copy_source", {"copy_target"})
                    .has_value());

    PauseReplicaCleanup(*service);
    ASSERT_TRUE(service->UnmountSegment(source.segment_id, source.client_id)
                    .has_value());

    ExpectKeyHiddenFromReadApis(*service, "copy_key");

    ASSERT_TRUE(service->CopyRevoke(client_id, "copy_key", TenantId::Default())
                    .has_value());
    ResumeReplicaCleanup(*service);
}

TEST_F(MasterServiceTest, MoveInProgressDoesNotKeepUnmountedSourceVisible) {
    auto service = std::make_unique<MasterService>();
    const auto source =
        PrepareSimpleSegment(*service, "move_source", kDefaultSegmentBase);
    PrepareSimpleSegment(*service, "move_target",
                         kDefaultSegmentBase + kDefaultSegmentSize);

    const UUID client_id = generate_uuid();
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "move_source";
    PutCompletedObject(*service, client_id, "move_key", config);
    ASSERT_TRUE(service
                    ->MoveStart(client_id, "move_key", TenantId::Default(),
                                "move_source", "move_target")
                    .has_value());

    PauseReplicaCleanup(*service);
    ASSERT_TRUE(service->UnmountSegment(source.segment_id, source.client_id)
                    .has_value());

    ExpectKeyHiddenFromReadApis(*service, "move_key");

    ASSERT_TRUE(service->MoveRevoke(client_id, "move_key", TenantId::Default())
                    .has_value());
    ResumeReplicaCleanup(*service);
}

TEST_F(MasterServiceTest, ReadableAfterPartialUnmountWithReplication) {
    std::unique_ptr<MasterService> service_(new MasterService());

    // Mount two large segments
    constexpr size_t buffer1 = 0x300000000;
    constexpr size_t buffer2 = 0x400000000;
    constexpr size_t segment_size = 1024 * 1024 * 64;  // 64MB
    constexpr size_t object_size = 1024 * 1024;        // 1MB

    auto segment1 = MakeSegment("segment1", buffer1, segment_size);
    auto segment2 = MakeSegment("segment2", buffer2, segment_size);
    UUID client_id = generate_uuid();
    auto mount_result1 = service_->MountSegment(segment1, client_id);
    ASSERT_TRUE(mount_result1.has_value());
    auto mount_result2 = service_->MountSegment(segment2, client_id);
    ASSERT_TRUE(mount_result2.has_value());

    // Put a key with 2 replicas
    std::string key = "replicated_key";
    uint64_t slice_length = object_size;
    ReplicateConfig config;
    config.replica_num = 2;

    auto put_start_result = service_->PutStart(
        client_id, key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    ASSERT_EQ(2u, put_start_result->size());
    ASSERT_TRUE(
        service_
            ->PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());

    // Verify two replicas exist and they are on distinct segments
    auto get_result = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(get_result.has_value());
    auto replicas = get_result.value().replicas;
    ASSERT_EQ(2u, replicas.size());
    std::unordered_set<std::string> seg_names;
    for (const auto& rep : replicas) {
        ASSERT_EQ(ReplicaStatus::COMPLETE, rep.status);
        const auto& mem = rep.get_memory_descriptor();
        ASSERT_EQ(slice_length, mem.buffer_descriptor.size_);
        seg_names.insert(mem.buffer_descriptor.transport_endpoint_);
    }
    ASSERT_EQ(2u, seg_names.size())
        << "Replicas should be on different segments";

    // Unmount one segment
    ASSERT_TRUE(service_->UnmountSegment(segment1.id, client_id).has_value());

    // Key should still be readable via the remaining replica
    auto get_after_unmount = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(get_after_unmount.has_value())
        << "Object should remain accessible with surviving replica";
    ASSERT_EQ(1u, get_after_unmount->replicas.size());
    EXPECT_EQ(segment2.name, get_after_unmount->replicas[0]
                                 .get_memory_descriptor()
                                 .buffer_descriptor.transport_endpoint_);
}

TEST_F(MasterServiceTest, PutStartPartialAllocationIsObservable) {
    std::unique_ptr<MasterService> service_(new MasterService());

    // Mount two segments only
    constexpr size_t buffer1 = 0x300000000;
    constexpr size_t buffer2 = 0x400000000;
    constexpr size_t segment_size = 1024 * 1024 * 64;  // 64MB

    auto segment1 = MakeSegment("segment1", buffer1, segment_size);
    auto segment2 = MakeSegment("segment2", buffer2, segment_size);
    UUID client_id = generate_uuid();
    ASSERT_TRUE(service_->MountSegment(segment1, client_id).has_value());
    ASSERT_TRUE(service_->MountSegment(segment2, client_id).has_value());

    auto& metrics = MasterMetricManager::instance();
    const int64_t partial_before = metrics.get_put_start_partial_allocations();

    // Request more replicas than available segments: best-effort keeps the
    // put successful but the degradation must be recorded.
    ReplicateConfig config;
    config.replica_num = 3;
    auto put_start_result = service_->PutStart(
        client_id, "partial_alloc_key", TenantId::Default(), 1024, config);
    ASSERT_TRUE(put_start_result.has_value());
    ASSERT_EQ(2u, put_start_result->size());
    ASSERT_EQ(metrics.get_put_start_partial_allocations(), partial_before + 1);

    // A fully satisfied allocation must not be counted as partial.
    ReplicateConfig full_config;
    full_config.replica_num = 2;
    auto full_result = service_->PutStart(
        client_id, "full_alloc_key", TenantId::Default(), 1024, full_config);
    ASSERT_TRUE(full_result.has_value());
    ASSERT_EQ(2u, full_result->size());
    ASSERT_EQ(metrics.get_put_start_partial_allocations(), partial_before + 1);
}

TEST_F(MasterServiceTest, UnmountSegmentPerformance) {
    std::unique_ptr<MasterService> service_(new MasterService());
    constexpr size_t kBufferAddress = 0x300000000;
    constexpr size_t kSegmentSize = 1024 * 1024 * 256;  // 256MB
    std::string segment_name = "perf_test_segment";
    auto segment = MakeSegment(segment_name, kBufferAddress, kSegmentSize);
    UUID client_id = generate_uuid();

    // Mount a segment for testing
    auto mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    // Create 10000 keys for testing
    constexpr int kNumKeys = 1000;
    std::vector<std::string> keys;
    keys.reserve(kNumKeys);

    auto start = std::chrono::steady_clock::now();

    // Create `kNumKeys` keys
    for (int i = 0; i < kNumKeys; ++i) {
        std::string key =
            GenerateKeyForSegment(client_id, service_, segment_name);
        keys.push_back(key);
    }

    auto create_end = std::chrono::steady_clock::now();

    // Execute unmount operation and record operation time
    auto unmount_start = std::chrono::steady_clock::now();
    auto unmount_result = service_->UnmountSegment(segment.id, client_id);
    EXPECT_TRUE(unmount_result.has_value());
    auto unmount_end = std::chrono::steady_clock::now();

    auto unmount_duration =
        std::chrono::duration_cast<std::chrono::milliseconds>(unmount_end -
                                                              unmount_start);

    // Unmount operation should be very fast, so we set 1s limit
    EXPECT_LE(unmount_duration.count(), 1000)
        << "Unmount operation took " << unmount_duration.count()
        << "ms which exceeds 1 second limit";

    // Verify all keys are gone
    for (const auto& key : keys) {
        auto get_result = service_->GetReplicaList(key, TenantId::Default());
        EXPECT_FALSE(get_result.has_value());
        EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, get_result.error());
    }

    // Output performance report
    auto total_create_duration =
        std::chrono::duration_cast<std::chrono::milliseconds>(create_end -
                                                              start);
    std::cout << "\nPerformance Metrics:\n"
              << "Keys created: " << kNumKeys << "\n"
              << "Creation time: " << total_create_duration.count() << "ms\n"
              << "Unmount time: " << unmount_duration.count() << "ms\n";
}

TEST_F(MasterServiceTest, RemoveLeasedObject) {
    const uint64_t kv_lease_ttl = 50;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    std::string key = "test_key";
    uint64_t slice_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;

    // Verify lease is granted on ExistsKey
    auto put_start_result = service_->PutStart(
        client_id, key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    auto put_end_result = service_->PutEnd(client_id, key, TenantId::Default(),
                                           ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());
    auto exist_result = service_->ExistKey(key, TenantId::Default());
    ASSERT_TRUE(exist_result.has_value());
    auto remove_result = service_->Remove(key, TenantId::Default());
    EXPECT_FALSE(remove_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_HAS_LEASE, remove_result.error());
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl));
    auto remove_result2 = service_->Remove(key, TenantId::Default());
    EXPECT_TRUE(remove_result2.has_value());

    // Verify lease is extended on successive ExistsKey
    auto put_start_result2 = service_->PutStart(
        client_id, key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result2.has_value());
    auto put_end_result2 = service_->PutEnd(client_id, key, TenantId::Default(),
                                            ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result2.has_value());
    auto exist_result2 = service_->ExistKey(key, TenantId::Default());
    ASSERT_TRUE(exist_result2.has_value());
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl));
    auto exist_result3 = service_->ExistKey(key, TenantId::Default());
    ASSERT_TRUE(exist_result3.has_value());
    auto remove_result3 = service_->Remove(key, TenantId::Default());
    EXPECT_FALSE(remove_result3.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_HAS_LEASE, remove_result3.error());
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl));
    auto remove_result4 = service_->Remove(key, TenantId::Default());
    EXPECT_TRUE(remove_result4.has_value());

    // Verify lease is granted on GetReplicaList
    auto put_start_result3 = service_->PutStart(
        client_id, key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result3.has_value());
    auto put_end_result3 = service_->PutEnd(client_id, key, TenantId::Default(),
                                            ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result3.has_value());
    auto get_result = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(get_result.has_value());
    auto remove_result5 = service_->Remove(key, TenantId::Default());
    EXPECT_FALSE(remove_result5.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_HAS_LEASE, remove_result5.error());
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl));
    auto remove_result6 = service_->Remove(key, TenantId::Default());
    EXPECT_TRUE(remove_result6.has_value());

    // Verify lease is extended on successive GetReplicaList
    auto put_start_result4 = service_->PutStart(
        client_id, key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result4.has_value());
    auto put_end_result4 = service_->PutEnd(client_id, key, TenantId::Default(),
                                            ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result4.has_value());
    auto get_result2 = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(get_result2.has_value());
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl));
    auto get_result3 = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(get_result3.has_value());
    auto remove_result7 = service_->Remove(key, TenantId::Default());
    EXPECT_FALSE(remove_result7.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_HAS_LEASE, remove_result7.error());
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl));
    auto remove_result8 = service_->Remove(key, TenantId::Default());
    EXPECT_TRUE(remove_result8.has_value());

    // Verify object is removed
    auto get_result4 = service_->GetReplicaList(key, TenantId::Default());
    EXPECT_FALSE(get_result4.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, get_result4.error());
}

TEST_F(MasterServiceTest, RemoveAllLeasedObject) {
    const uint64_t kv_lease_ttl = 50;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();
    for (int i = 0; i < 10; ++i) {
        std::string key = "test_key" + std::to_string(i);
        uint64_t slice_length = 1024;
        ReplicateConfig config;
        config.replica_num = 1;
        auto put_start_result = service_->PutStart(
            client_id, key, TenantId::Default(), slice_length, config);
        ASSERT_TRUE(put_start_result.has_value());
        auto put_end_result = service_->PutEnd(
            client_id, key, TenantId::Default(), ReplicaType::MEMORY);
        ASSERT_TRUE(put_end_result.has_value());
        if (i >= 5) {
            auto exist_result = service_->ExistKey(key, TenantId::Default());
            ASSERT_TRUE(exist_result.has_value());
        }
    }
    ASSERT_EQ(5, service_->RemoveAll());
    for (int i = 0; i < 5; ++i) {
        std::string key = "test_key" + std::to_string(i);
        auto exist_result = service_->ExistKey(key, TenantId::Default());
        ASSERT_FALSE(exist_result.value());
    }
    // wait for all the lease to expire
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl));
    ASSERT_EQ(5, service_->RemoveAll());
    for (int i = 5; i < 10; ++i) {
        std::string key = "test_key" + std::to_string(i);
        auto exist_result = service_->ExistKey(key, TenantId::Default());
        ASSERT_FALSE(exist_result.value());
    }
}

TEST_F(MasterServiceTest, EvictObject) {
    // set a large kv_lease_ttl so the granted lease will not quickly expire
    const uint64_t kv_lease_ttl = 2000;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    const UUID client_id = generate_uuid();
    // Mount a segment that can hold about 1024 * 16 objects.
    // As the eviction is processed separately for each shard,
    // we need to fill each shard with enough objects to thoroughly
    // test the eviction process.
    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 16 * 15;
    constexpr size_t object_size = 1024 * 15;
    [[maybe_unused]] const auto context =
        PrepareSimpleSegment(*service_, "test_segment", buffer, size);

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
            auto put_end_result = service_->PutEnd(
                client_id, key, TenantId::Default(), ReplicaType::MEMORY);
            ASSERT_TRUE(put_end_result.has_value());
            success_puts++;
        } else {
            // wait for eviction to work
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
    ASSERT_GT(success_puts, 1024 * 16);
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl));
    service_->RemoveAll();
}

TEST_F(MasterServiceTest, ShrinkBucketsIfSparseThresholds) {
    // Small containers stay untouched regardless of sparsity: their bucket
    // memory is negligible and rehash churn is not worth it.
    std::unordered_map<std::string, int> small;
    small.emplace("small_key", 0);
    const size_t small_buckets = small.bucket_count();
    ASSERT_LE(small_buckets, kShrinkMinBucketCount);
    ShrinkBucketsIfSparse(small);
    EXPECT_EQ(small.bucket_count(), small_buckets);

    // Grow a map well past the bucket floor, then erase most entries: the
    // bucket array keeps its high-water size until explicitly shrunk.
    std::unordered_map<std::string, int> map;
    for (size_t i = 0; i < 4 * kShrinkMinBucketCount; ++i) {
        map.emplace("key" + std::to_string(i), 0);
    }
    const size_t high_water = map.bucket_count();
    ASSERT_GT(high_water, kShrinkMinBucketCount);

    // At exactly a quarter full there is nothing to shrink yet.
    while (map.size() > high_water / 4) {
        map.erase(map.begin());
    }
    ShrinkBucketsIfSparse(map);
    EXPECT_EQ(map.bucket_count(), high_water);

    // One more erase crosses the threshold and triggers the shrink.
    map.erase(map.begin());
    ShrinkBucketsIfSparse(map);
    EXPECT_LT(map.bucket_count(), high_water);
    EXPECT_GE(map.bucket_count(), map.size());
}

// Grown past its load factor, shrunk once less than a quarter full, to half
// full: a map whose size moves by less than half keeps its buckets, as a
// Schmitt trigger. With a floor (the reserved buckets of an object map) it is
// never shrunk below it, however few entries it holds.
TEST_F(MasterServiceTest, ShrinkBucketsIfSparseIsASchmittTriggerWithAFloor) {
    size_t next_key = 0;
    const auto insert = [&](std::unordered_map<std::string, int>& map,
                            size_t floor_buckets) {
        // As a standby insert (FitObjectMapForInsert).
        ShrinkBucketsIfSparse(map, floor_buckets);
        map.emplace("key" + std::to_string(next_key++), 0);
    };
    const auto erase = [](std::unordered_map<std::string, int>& map,
                          size_t floor_buckets) {
        map.erase(map.begin());
        // As after an eviction pass (ShrinkObjectMapIfSparse).
        ShrinkBucketsIfSparse(map, floor_buckets);
    };

    std::unordered_map<std::string, int> map;
    map.max_load_factor(0.75f);
    for (size_t i = 0; i < 40'000; ++i) {
        insert(map, 0);
    }
    const size_t grown = map.bucket_count();
    while (map.size() >= grown / 4) {
        erase(map, 0);
    }
    const size_t shrunk = map.bucket_count();
    // About half full (rounded up to the next bucket count in the table).
    ASSERT_GE(shrunk, 2 * map.size());
    ASSERT_LT(shrunk, grown * 6 / 10);
    const size_t low = map.size();
    // Up to 1.4 times and back, again and again: no rehash either way.
    for (int round = 0; round < 3; ++round) {
        while (map.size() < low * 14 / 10) {
            insert(map, 0);
            ASSERT_EQ(map.bucket_count(), shrunk) << map.size() << " entries";
        }
        while (map.size() > low) {
            erase(map, 0);
            ASSERT_EQ(map.bucket_count(), shrunk) << map.size() << " entries";
        }
    }

    // Reserved buckets: kept down to no entry at all.
    constexpr size_t kFloor = 20'000;
    std::unordered_map<std::string, int> sized;
    sized.max_load_factor(0.75f);
    sized.rehash(kFloor);
    const size_t reserved = sized.bucket_count();
    for (size_t i = 0; i < 1000; ++i) {
        insert(sized, kFloor);
    }
    while (!sized.empty()) {
        erase(sized, kFloor);
    }
    EXPECT_EQ(sized.bucket_count(), reserved);
    // Grown past them and emptied: back to them, no further.
    for (size_t i = 0; i < 4 * kFloor; ++i) {
        insert(sized, kFloor);
    }
    ASSERT_GT(sized.bucket_count(), 2 * kFloor);
    while (!sized.empty()) {
        erase(sized, kFloor);
    }
    EXPECT_GE(sized.bucket_count(), kFloor);
    EXPECT_LT(sized.bucket_count(), 2 * kFloor);
}

TEST_F(MasterServiceTest, BatchEvictShrinksSparseMetadataMaps) {
    // Without reserved buckets: a sized map does not shrink below them.
    gflags::FlagSaver flags;
    FLAGS_metadata_expected_keys = 0;
    // Zero lease TTL so every committed object is immediately evictable.
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    const UUID client_id = generate_uuid();
    constexpr size_t buffer = 0x300000000;
    constexpr size_t object_size = 1024;
    constexpr size_t object_count = 2 * kShrinkMinBucketCount;
    // Size the segment with ample headroom so the background eviction
    // thread never fires; only the explicit call below evicts.
    [[maybe_unused]] const auto context = PrepareSimpleSegment(
        *service_, "test_segment", buffer, object_size * object_count * 16);

    // Pick keys that all hash to one shard so its metadata map grows past
    // the shrink floor; random keys would spread these objects thinly
    // across all 1024 shards.
    const size_t target_shard = MetadataShardIndex(*service_, "shrink_key_0");
    std::vector<std::string> keys;
    for (size_t i = 0; keys.size() < object_count; ++i) {
        std::string key = "shrink_key_" + std::to_string(i);
        if (MetadataShardIndex(*service_, key) != target_shard) continue;
        keys.push_back(std::move(key));
    }

    ReplicateConfig config;
    config.replica_num = 1;
    for (const auto& key : keys) {
        // Hard-pin the first object: it is excluded from eviction, so the
        // tenant (and its metadata map) deterministically survives the
        // full eviction below and the shrunk bucket count stays
        // observable.
        config.with_hard_pin = (&key == &keys.front());
        ASSERT_TRUE(service_
                        ->PutStart(client_id, key, TenantId::Default(),
                                   object_size, config)
                        .has_value());
        ASSERT_TRUE(service_
                        ->PutEnd(client_id, key, TenantId::Default(),
                                 ReplicaType::MEMORY)
                        .has_value());
    }

    const size_t buckets_before = MetadataBucketCount(*service_, target_shard);
    ASSERT_GT(buckets_before, kShrinkMinBucketCount);

    service_->RunBatchEvictForTesting(1.0, 1.0);

    const size_t buckets_after = MetadataBucketCount(*service_, target_shard);
    ASSERT_GT(buckets_after, 0u);
    // Without the post-eviction shrink the bucket array would still sit at
    // its high-water mark and this assertion would fail.
    EXPECT_LT(buckets_after, buckets_before / 2);
}

// A map sized for the expected keys does not shrink below them, however few
// objects an eviction leaves it: shrunk, its next inserts would grow it back
// (3762 rehashes of the 1024 shards in two eviction rounds of the 11-09 scale
// run, 184 s with their shard held). Grown past them, it shrinks back to them.
TEST_F(MasterServiceTest, BatchEvictShrinksASizedMetadataMapToItsReservedSize) {
    gflags::FlagSaver flags;
    constexpr size_t kShare = 4096;
    FLAGS_metadata_expected_keys = kShare * kNumMetadataShards;
    const size_t reserved = ShardReservedBuckets();
    // The test does not ping: past the client TTL its segment would be
    // unmounted, with every object on it. It runs 5-9 s, 10-14 s on a loaded
    // host.
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(0)
                              .set_client_live_ttl_sec(3600)
                              .build();
    auto service = std::make_unique<MasterService>(service_config);
    const UUID client_id = generate_uuid();
    constexpr size_t object_size = 1024;
    // Past the reserved buckets at the highest load factor (1.5).
    constexpr size_t kObjects = 3 * kShare;
    [[maybe_unused]] const auto context = PrepareSimpleSegment(
        *service, "test_segment", 0x300000000, object_size * kObjects * 16);
    const size_t target_shard = MetadataShardIndex(*service, "sized_evict_0");
    std::vector<std::string> keys;
    for (size_t i = 0; keys.size() < kObjects; ++i) {
        std::string key = "sized_evict_" + std::to_string(i);
        if (MetadataShardIndex(*service, key) == target_shard) {
            keys.push_back(std::move(key));
        }
    }
    ReplicateConfig config;
    config.replica_num = 1;
    for (size_t i = 0; i < keys.size(); ++i) {
        // The first one is hard-pinned: the only object left.
        config.with_hard_pin = i == 0;
        ASSERT_TRUE(service
                        ->PutStart(client_id, keys[i], TenantId::Default(),
                                   object_size, config)
                        .has_value());
        ASSERT_TRUE(service
                        ->PutEnd(client_id, keys[i], TenantId::Default(),
                                 ReplicaType::MEMORY)
                        .has_value());
    }
    const size_t buckets_before = MetadataBucketCount(*service, target_shard);
    ASSERT_GT(buckets_before, 2 * reserved);

    service->RunBatchEvictForTesting(1.0, 1.0);

    EXPECT_FALSE(
        service->ExistKey(keys.back(), TenantId::Default()).value_or(true));
    EXPECT_TRUE(
        service->ExistKey(keys.front(), TenantId::Default()).value_or(false));
    const size_t buckets_after = MetadataBucketCount(*service, target_shard);
    EXPECT_GE(buckets_after, reserved);
    EXPECT_LT(buckets_after, 2 * reserved);

    // Another eviction pass leaves it there.
    ASSERT_TRUE(service
                    ->PutStart(client_id, keys.back(), TenantId::Default(),
                               object_size, config)
                    .has_value());
    ASSERT_TRUE(service
                    ->PutEnd(client_id, keys.back(), TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());
    service->RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_EQ(MetadataBucketCount(*service, target_shard), buckets_after);
}

TEST_F(MasterServiceTest, TryEvictLeasedObject) {
    // set a large kv_lease_ttl so the granted lease will not quickly expire
    const uint64_t kv_lease_ttl = 500;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    const UUID client_id = generate_uuid();
    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 16;
    constexpr size_t object_size = 1024 * 1024;
    [[maybe_unused]] const auto context =
        PrepareSimpleSegment(*service_, "test_segment", buffer, size);

    // Verify leased object will not be evicted.
    int success_puts = 0;
    int failed_puts = 0;
    std::vector<std::string> leased_keys;
    for (int i = 0; i < 16 + 10; ++i) {
        std::string key = "test_key" + std::to_string(i);
        uint64_t slice_length = object_size;
        ReplicateConfig config;
        config.replica_num = 1;
        auto put_start_result = service_->PutStart(
            client_id, key, TenantId::Default(), slice_length, config);
        if (put_start_result.has_value()) {
            auto put_end_result = service_->PutEnd(
                client_id, key, TenantId::Default(), ReplicaType::MEMORY);
            ASSERT_TRUE(put_end_result.has_value());
            // the object is leased
            auto get_result =
                service_->GetReplicaList(key, TenantId::Default());
            ASSERT_TRUE(get_result.has_value());
            leased_keys.push_back(key);
            success_puts++;
        } else {
            failed_puts++;
        }
    }
    ASSERT_GT(success_puts, 0);
    ASSERT_GT(failed_puts, 0);
    // wait for eviction to do eviction
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    // All leased objects should be accessible
    for (const auto& key : leased_keys) {
        auto get_result = service_->GetReplicaList(key, TenantId::Default());
        ASSERT_TRUE(get_result.has_value());
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl));
    service_->RemoveAll();
}

TEST_F(MasterServiceTest, RemoveSoftPinObject) {
    const uint64_t kv_lease_ttl = 200;
    // set a large soft_pin_ttl so the granted soft pin will not quickly expire
    const uint64_t kv_soft_pin_ttl = 10000;
    const bool allow_evict_soft_pinned_objects = true;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .set_default_kv_soft_pin_ttl(kv_soft_pin_ttl)
                              .set_allow_evict_soft_pinned_objects(
                                  allow_evict_soft_pinned_objects)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    const UUID client_id = generate_uuid();
    // Mount segment and put an object
    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 16;
    [[maybe_unused]] const auto context =
        PrepareSimpleSegment(*service_, "test_segment", buffer, size);

    std::string key = "test_key";
    uint64_t slice_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;
    config.soft_pin_action = SoftPinAction::ENABLE;

    // Verify soft pin does not block remove
    ASSERT_TRUE(service_
                    ->PutStart(client_id, key, TenantId::Default(),
                               slice_length, config)
                    .has_value());
    ASSERT_TRUE(
        service_
            ->PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    EXPECT_EQ(SoftPinRegistrationCount(*service_), 1u);
    EXPECT_TRUE(service_->Remove(key, TenantId::Default()).has_value());
    EXPECT_EQ(SoftPinRegistrationCount(*service_), 0u);

    // Verify soft pin does not block RemoveAll
    ASSERT_TRUE(service_
                    ->PutStart(client_id, key, TenantId::Default(),
                               slice_length, config)
                    .has_value());
    ASSERT_TRUE(
        service_
            ->PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    EXPECT_EQ(SoftPinRegistrationCount(*service_), 1u);
    EXPECT_EQ(1, service_->RemoveAll());
    EXPECT_EQ(SoftPinRegistrationCount(*service_), 0u);
}

TEST_F(MasterServiceTest, SoftPinActionsCommitOnFirstReadableUpsert) {
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_soft_pin_ttl(10000)
                              .build();
    std::unique_ptr<MasterService> service(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service);
    const UUID client_id = generate_uuid();
    const int64_t baseline =
        MasterMetricManager::instance().get_soft_pin_key_count();

    ReplicateConfig enable;
    enable.soft_pin_action = SoftPinAction::ENABLE;
    enable.soft_pin_ttl_ms = 5000;
    ASSERT_TRUE(service
                    ->PutStart(client_id, "action_key", TenantId::Default(),
                               1024, enable)
                    .has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);
    const auto before_first_completion = std::chrono::system_clock::now();
    ASSERT_TRUE(service
                    ->PutEnd(client_id, "action_key", TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());
    const auto initial_deadline = GetSoftPinDeadline(*service, "action_key");
    ASSERT_TRUE(initial_deadline.has_value());
    EXPECT_GT(*initial_deadline,
              before_first_completion + std::chrono::seconds(4));
    EXPECT_LT(*initial_deadline,
              before_first_completion + std::chrono::seconds(9));
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline + 1);

    ReplicateConfig preserve;
    ASSERT_TRUE(service
                    ->UpsertStart(client_id, "action_key", TenantId::Default(),
                                  1024, preserve)
                    .has_value());
    EXPECT_EQ(GetSoftPinDeadline(*service, "action_key"), initial_deadline);
    ASSERT_TRUE(service
                    ->UpsertEnd(client_id, "action_key", TenantId::Default(),
                                ReplicaType::MEMORY)
                    .has_value());
    EXPECT_EQ(GetSoftPinDeadline(*service, "action_key"), initial_deadline);

    ReplicateConfig disable;
    disable.soft_pin_action = SoftPinAction::DISABLE;
    ASSERT_TRUE(service
                    ->UpsertStart(client_id, "action_key", TenantId::Default(),
                                  2048, disable)
                    .has_value());
    EXPECT_TRUE(GetSoftPinDeadline(*service, "action_key").has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline + 1);
    ASSERT_TRUE(service
                    ->UpsertEnd(client_id, "action_key", TenantId::Default(),
                                ReplicaType::MEMORY)
                    .has_value());
    EXPECT_FALSE(GetSoftPinDeadline(*service, "action_key").has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);

    ReplicateConfig enable_again;
    enable_again.soft_pin_action = SoftPinAction::ENABLE;
    enable_again.soft_pin_ttl_ms = 3000;
    ASSERT_TRUE(service
                    ->UpsertStart(client_id, "action_key", TenantId::Default(),
                                  2048, enable_again)
                    .has_value());
    EXPECT_FALSE(GetSoftPinDeadline(*service, "action_key").has_value());
    const auto before_enable_again = std::chrono::system_clock::now();
    ASSERT_TRUE(service
                    ->UpsertEnd(client_id, "action_key", TenantId::Default(),
                                ReplicaType::MEMORY)
                    .has_value());
    const auto enabled_again_deadline =
        GetSoftPinDeadline(*service, "action_key");
    ASSERT_TRUE(enabled_again_deadline.has_value());
    EXPECT_GT(*enabled_again_deadline,
              before_enable_again + std::chrono::seconds(2));
    EXPECT_LT(*enabled_again_deadline,
              before_enable_again + std::chrono::seconds(5));
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline + 1);
}

TEST_F(MasterServiceTest, SoftPinDeadlineIndexExpiresOnlyDueEntries) {
    std::unique_ptr<MasterService> service(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service);
    const UUID client_id = generate_uuid();
    const int64_t baseline =
        MasterMetricManager::instance().get_soft_pin_key_count();

    ReplicateConfig config;
    config.soft_pin_action = SoftPinAction::ENABLE;
    PutCompletedObject(*service, client_id, "deadline_key", config);

    ReplicateConfig grouped_config = config;
    grouped_config.group_ids = std::vector<std::string>{
        FindGroupIdOnDifferentShard("grouped_deadline_key")};
    PutCompletedObject(*service, client_id, "grouped_deadline_key",
                       grouped_config);

    const auto first_deadline =
        std::chrono::system_clock::now() + std::chrono::hours(1);
    const auto second_deadline = first_deadline + std::chrono::seconds(1);
    SetSoftPinDeadlineForTest(*service, "deadline_key", first_deadline);
    SetSoftPinDeadlineForTest(*service, "grouped_deadline_key",
                              second_deadline);

    EXPECT_EQ(SoftPinRegistrationCount(*service), 2u);
    CleanupExpiredSoftPinsAt(*service, first_deadline);
    EXPECT_FALSE(GetSoftPinDeadline(*service, "deadline_key").has_value());
    EXPECT_EQ(GetSoftPinDeadline(*service, "grouped_deadline_key"),
              second_deadline);
    EXPECT_EQ(SoftPinRegistrationCount(*service), 1u);
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline + 1);

    CleanupExpiredSoftPinsAt(*service, second_deadline);
    EXPECT_FALSE(
        GetSoftPinDeadline(*service, "grouped_deadline_key").has_value());
    EXPECT_EQ(SoftPinRegistrationCount(*service), 0u);
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);
}

TEST_F(MasterServiceTest, SoftPinTtlUpdateInvalidatesOldHeapEntry) {
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_soft_pin_ttl(5000)
                              .build();
    std::unique_ptr<MasterService> service(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service);
    const UUID client_id = generate_uuid();
    const int64_t baseline =
        MasterMetricManager::instance().get_soft_pin_key_count();

    ReplicateConfig enable;
    enable.soft_pin_action = SoftPinAction::ENABLE;
    PutCompletedObject(*service, client_id, "ttl_update_key", enable);
    const auto first_deadline = GetSoftPinDeadline(*service, "ttl_update_key");
    ASSERT_TRUE(first_deadline.has_value());

    enable.soft_pin_ttl_ms = 20000;
    ASSERT_TRUE(service
                    ->UpsertStart(client_id, "ttl_update_key",
                                  TenantId::Default(), 1024, enable)
                    .has_value());
    ASSERT_TRUE(service
                    ->UpsertEnd(client_id, "ttl_update_key",
                                TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());
    const auto updated_deadline =
        GetSoftPinDeadline(*service, "ttl_update_key");
    ASSERT_TRUE(updated_deadline.has_value());
    EXPECT_GT(*updated_deadline, *first_deadline);
    EXPECT_EQ(SoftPinRegistrationCount(*service), 1u);
    EXPECT_GE(SoftPinDeadlineHeapSize(*service), 2u);
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline + 1);

    CleanupExpiredSoftPinsAt(*service, *first_deadline);
    EXPECT_EQ(GetSoftPinDeadline(*service, "ttl_update_key"), updated_deadline);
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline + 1);

    CleanupExpiredSoftPinsAt(*service, *updated_deadline);
    EXPECT_FALSE(GetSoftPinDeadline(*service, "ttl_update_key").has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);
}

TEST_F(MasterServiceTest,
       SizeChangingUpsertIndexesInheritedDeadlineBeforeCompletion) {
    std::unique_ptr<MasterService> service(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service);
    const UUID client_id = generate_uuid();
    const int64_t baseline =
        MasterMetricManager::instance().get_soft_pin_key_count();

    ReplicateConfig enable;
    enable.soft_pin_action = SoftPinAction::ENABLE;
    PutCompletedObject(*service, client_id, "resize_pending", enable);
    const auto inherited_deadline =
        std::chrono::system_clock::now() + std::chrono::hours(1);
    SetSoftPinDeadlineForTest(*service, "resize_pending", inherited_deadline);

    ReplicateConfig preserve;
    ASSERT_TRUE(service
                    ->UpsertStart(client_id, "resize_pending",
                                  TenantId::Default(), 2048, preserve)
                    .has_value());
    EXPECT_EQ(GetSoftPinDeadline(*service, "resize_pending"),
              inherited_deadline);
    EXPECT_EQ(SoftPinRegistrationCount(*service), 1u);

    CleanupExpiredSoftPinsAt(*service, inherited_deadline);
    EXPECT_FALSE(GetSoftPinDeadline(*service, "resize_pending").has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);

    ASSERT_TRUE(service
                    ->UpsertEnd(client_id, "resize_pending",
                                TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());
    EXPECT_FALSE(GetSoftPinDeadline(*service, "resize_pending").has_value());
    EXPECT_EQ(SoftPinRegistrationCount(*service), 0u);
}

TEST_F(MasterServiceTest, SoftPinDeadlineHeapCompactsRepeatedUpdates) {
    MasterService service;
    const auto base = std::chrono::system_clock::now();
    constexpr size_t kUpdates = 5000;
    for (size_t i = 0; i < kUpdates; ++i) {
        UpsertSoftPinDeadlineIndexForTest(
            service, "compaction_key", 0,
            base + std::chrono::milliseconds(i + 1));
    }

    EXPECT_EQ(SoftPinRegistrationCount(service), 1u);
    EXPECT_LE(SoftPinDeadlineHeapSize(service), 4096u);
    EXPECT_EQ(PopExpiredSoftPinDeadlinesForTest(
                  service, base + std::chrono::milliseconds(kUpdates - 1)),
              0u);
    EXPECT_EQ(SoftPinRegistrationCount(service), 1u);
    EXPECT_EQ(PopExpiredSoftPinDeadlinesForTest(
                  service, base + std::chrono::milliseconds(kUpdates)),
              1u);
}

TEST_F(MasterServiceTest,
       ExpiredSoftPinIsNotCarriedAcrossUpsertMetadataReplacement) {
    std::unique_ptr<MasterService> service(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service);
    const UUID client_a = generate_uuid();
    const UUID client_b = generate_uuid();
    const int64_t baseline =
        MasterMetricManager::instance().get_soft_pin_key_count();

    ReplicateConfig enable;
    enable.soft_pin_action = SoftPinAction::ENABLE;
    enable.soft_pin_ttl_ms = 10000;
    ReplicateConfig preserve;

    ASSERT_TRUE(
        service
            ->PutStart(client_a, "preempted", TenantId::Default(), 1024, enable)
            .has_value());
    ASSERT_TRUE(service
                    ->PutEnd(client_a, "preempted", TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());
    SetSoftPinDeadlineForTest(
        *service, "preempted",
        std::chrono::system_clock::now() - std::chrono::seconds(1));
    ASSERT_TRUE(service
                    ->UpsertStart(client_a, "preempted", TenantId::Default(),
                                  1024, preserve)
                    .has_value());
    ASSERT_TRUE(service
                    ->UpsertStart(client_b, "preempted", TenantId::Default(),
                                  1024, preserve)
                    .has_value());
    EXPECT_FALSE(GetSoftPinDeadline(*service, "preempted").has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);

    ASSERT_TRUE(
        service
            ->PutStart(client_a, "resized", TenantId::Default(), 1024, enable)
            .has_value());
    ASSERT_TRUE(service
                    ->PutEnd(client_a, "resized", TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());
    SetSoftPinDeadlineForTest(
        *service, "resized",
        std::chrono::system_clock::now() - std::chrono::seconds(1));
    ASSERT_TRUE(service
                    ->UpsertStart(client_a, "resized", TenantId::Default(),
                                  2048, preserve)
                    .has_value());
    EXPECT_FALSE(GetSoftPinDeadline(*service, "resized").has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);
}

TEST_F(MasterServiceTest, RepeatedPutEndDoesNotRefreshSoftPin) {
    std::unique_ptr<MasterService> service(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service);
    const UUID client_id = generate_uuid();

    ReplicateConfig config;
    config.soft_pin_action = SoftPinAction::ENABLE;
    config.soft_pin_ttl_ms = 5000;
    ASSERT_TRUE(service
                    ->PutStart(client_id, "repeat_end", TenantId::Default(),
                               1024, config)
                    .has_value());
    ASSERT_TRUE(service
                    ->PutEnd(client_id, "repeat_end", TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());
    const auto first_deadline = GetSoftPinDeadline(*service, "repeat_end");
    ASSERT_TRUE(first_deadline.has_value());

    ASSERT_TRUE(service
                    ->PutEnd(client_id, "repeat_end", TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());
    EXPECT_EQ(GetSoftPinDeadline(*service, "repeat_end"), first_deadline);
}

TEST_F(MasterServiceTest, SoftPinObjectsNotEvictedBeforeOtherObjects) {
    const uint64_t kv_lease_ttl = 200;
    // set a large soft_pin_ttl so the granted soft pin will not quickly expire
    const uint64_t kv_soft_pin_ttl = 10000;
    const double eviction_ratio = 0.5;
    const bool allow_evict_soft_pinned_objects = true;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .set_default_kv_soft_pin_ttl(kv_soft_pin_ttl)
                              .set_allow_evict_soft_pinned_objects(
                                  allow_evict_soft_pinned_objects)
                              .set_eviction_ratio(eviction_ratio)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    const UUID client_id = generate_uuid();

    // Mount segment and put an object
    constexpr size_t buffer = 0x300000000;
    constexpr size_t segment_size = 1024 * 1024 * 16;
    constexpr size_t value_size = 1024 * 1024;
    [[maybe_unused]] const auto context =
        PrepareSimpleSegment(*service_, "test_segment", buffer, segment_size);
    // The segment's client pings: allocated on throughout.
    KeepAlive alive(*service_, {context.client_id});

    // The eviction has random factors, so test 5 times
    for (int test_i = 0; test_i < 5; test_i++) {
        // Put pin_key first
        for (int i = 0; i < 2; i++) {
            std::string pin_key = "pin_key" + std::to_string(i);
            uint64_t slice_length = value_size;
            ReplicateConfig soft_pin_config;
            soft_pin_config.replica_num = 1;
            soft_pin_config.soft_pin_action = SoftPinAction::ENABLE;

            ASSERT_TRUE(service_
                            ->PutStart(client_id, pin_key, TenantId::Default(),
                                       slice_length, soft_pin_config)
                            .has_value());
            ASSERT_TRUE(service_
                            ->PutEnd(client_id, pin_key, TenantId::Default(),
                                     ReplicaType::MEMORY)
                            .has_value());
        }

        // Fill the segment to trigger eviction
        int failed_puts = 0;
        for (int i = 0; i < 20; i++) {
            std::string key = "key" + std::to_string(i);
            uint64_t slice_length = value_size;
            ReplicateConfig config;
            config.replica_num = 1;
            if (service_
                    ->PutStart(client_id, key, TenantId::Default(),
                               slice_length, config)
                    .has_value()) {
                ASSERT_TRUE(service_
                                ->PutEnd(client_id, key, TenantId::Default(),
                                         ReplicaType::MEMORY)
                                .has_value());
            } else {
                failed_puts++;
            }
        }
        ASSERT_GT(failed_puts, 0);
        // wait for eviction to do eviction
        std::this_thread::sleep_for(
            std::chrono::milliseconds(kv_lease_ttl + 1000));
        // pin_key should still be accessible
        for (int i = 0; i < 2; i++) {
            std::string pin_key = "pin_key" + std::to_string(i);
            ASSERT_TRUE(service_->GetReplicaList(pin_key, TenantId::Default())
                            .has_value());
        }

        // wait for the lease to expire
        std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl));
        // remove all objects before the next turn
        service_->RemoveAll();
    }
}

TEST_F(MasterServiceTest, SoftPinObjectsCanBeEvicted) {
    const uint64_t kv_lease_ttl = 200;
    // set a large soft_pin_ttl so the granted soft pin will not quickly expire
    const uint64_t kv_soft_pin_ttl = 10000;
    const bool allow_evict_soft_pinned_objects = true;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .set_default_kv_soft_pin_ttl(kv_soft_pin_ttl)
                              .set_allow_evict_soft_pinned_objects(
                                  allow_evict_soft_pinned_objects)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    const UUID client_id = generate_uuid();

    // Mount segment and put an object
    constexpr size_t buffer = 0x300000000;
    constexpr size_t segment_size = 1024 * 1024 * 16;
    constexpr size_t value_size = 1024 * 1024;
    [[maybe_unused]] const auto context =
        PrepareSimpleSegment(*service_, "test_segment", buffer, segment_size);

    // Verify if we can put objects more than the segment can hold
    int success_puts = 0;
    for (int i = 0; i < 16 + 50; ++i) {
        std::string key = "test_key" + std::to_string(i);
        uint64_t slice_length = value_size;
        ReplicateConfig config;
        config.replica_num = 1;
        config.soft_pin_action = SoftPinAction::ENABLE;
        if (service_
                ->PutStart(client_id, key, TenantId::Default(), slice_length,
                           config)
                .has_value()) {
            ASSERT_TRUE(service_
                            ->PutEnd(client_id, key, TenantId::Default(),
                                     ReplicaType::MEMORY)
                            .has_value());
            success_puts++;
        } else {
            // wait for eviction to work
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
    ASSERT_GT(success_puts, 16);
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl));
    service_->RemoveAll();
}

TEST_F(MasterServiceTest, SoftPinExpiresAndGetDoesNotReactivate) {
    const uint64_t kv_lease_ttl = 200;
    const uint64_t kv_soft_pin_ttl = 20;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .set_default_kv_soft_pin_ttl(kv_soft_pin_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    const UUID client_id = generate_uuid();

    constexpr size_t buffer = 0x300000000;
    constexpr size_t segment_size = 1024 * 1024 * 16;
    constexpr size_t value_size = 1024;
    [[maybe_unused]] const auto context =
        PrepareSimpleSegment(*service_, "test_segment", buffer, segment_size);

    const int64_t baseline =
        MasterMetricManager::instance().get_soft_pin_key_count();
    ReplicateConfig config;
    config.soft_pin_action = SoftPinAction::ENABLE;
    ASSERT_TRUE(service_
                    ->PutStart(client_id, "pin_key", TenantId::Default(),
                               value_size, config)
                    .has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);
    ASSERT_TRUE(service_
                    ->PutEnd(client_id, "pin_key", TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline + 1);

    const auto deadline = GetSoftPinDeadline(*service_, "pin_key");
    ASSERT_TRUE(deadline.has_value());
    CleanupExpiredSoftPinsAt(*service_, *deadline);
    ASSERT_TRUE(
        service_->GetReplicaList("pin_key", TenantId::Default()).has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);

    ASSERT_TRUE(service_->ExistKey("pin_key", TenantId::Default()).value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);
    service_->RemoveAll();
}

TEST_F(MasterServiceTest, SoftPinObjectsNotAllowEvict) {
    const uint64_t kv_lease_ttl = 200;
    // set a large soft_pin_ttl so the granted soft pin will not quickly expire
    const uint64_t kv_soft_pin_ttl = 10000;
    // set allow_evict_soft_pinned_objects to false to disable eviction of soft
    // pinned objects
    const bool allow_evict_soft_pinned_objects = false;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .set_default_kv_soft_pin_ttl(kv_soft_pin_ttl)
                              .set_allow_evict_soft_pinned_objects(
                                  allow_evict_soft_pinned_objects)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    const UUID client_id = generate_uuid();

    // Mount segment and put an object
    constexpr size_t buffer = 0x300000000;
    constexpr size_t segment_size = 1024 * 1024 * 16;
    constexpr size_t value_size = 1024 * 1024;
    [[maybe_unused]] const auto context =
        PrepareSimpleSegment(*service_, "test_segment", buffer, segment_size);

    // Put objects more than the segment can hold
    std::vector<std::string> success_keys;
    for (int i = 0; i < 16 + 50; ++i) {
        std::string key = "test_key" + std::to_string(i);
        uint64_t slice_length = value_size;
        ReplicateConfig config;
        config.replica_num = 1;
        config.soft_pin_action = SoftPinAction::ENABLE;
        if (service_
                ->PutStart(client_id, key, TenantId::Default(), slice_length,
                           config)
                .has_value()) {
            ASSERT_TRUE(service_
                            ->PutEnd(client_id, key, TenantId::Default(),
                                     ReplicaType::MEMORY)
                            .has_value());
            success_keys.push_back(key);
        } else {
            // wait for eviction to work
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
    ASSERT_LE(success_keys.size(), 17);
    // All soft pinned objects should be accessible
    for (const auto& key : success_keys) {
        ASSERT_TRUE(
            service_->GetReplicaList(key, TenantId::Default()).has_value());
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl));
    service_->RemoveAll();
}

TEST_F(MasterServiceTest, ReplicaSegmentsAreUnique) {
    std::unique_ptr<MasterService> service_(new MasterService());
    const UUID client_id = generate_uuid();

    // Mount 20 segments, each 16MB and slab-aligned
    constexpr size_t kBaseAddr = 0x300000000;
    constexpr size_t kSegmentSize = 1024 * 1024 * 16;  // 16MB
    for (int i = 0; i < 20; ++i) {
        [[maybe_unused]] const auto context = PrepareSimpleSegment(
            *service_, "segment_" + std::to_string(i),
            kBaseAddr + static_cast<size_t>(i) * kSegmentSize, kSegmentSize);
    }

    // Object with 16 slices of ~1MB and replication factor 10
    const std::string key = "replica_uniqueness_test_key";
    uint64_t slice_length = 1024 * 1024 - 16;
    ReplicateConfig config;
    config.replica_num = 10;

    auto put_start_result = service_->PutStart(
        client_id, key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    auto replica_list_local = put_start_result.value();
    ASSERT_EQ(config.replica_num, replica_list_local.size());

    // Segment names across replicas must be unique
    std::unordered_set<std::string> segment_names;
    for (const auto& replica : replica_list_local) {
        ASSERT_TRUE(replica.is_memory_replica());
        const auto& mem = replica.get_memory_descriptor();
        ASSERT_EQ(slice_length, mem.buffer_descriptor.size_);
        segment_names.insert(mem.buffer_descriptor.transport_endpoint_);
    }
    EXPECT_EQ(segment_names.size(), config.replica_num)
        << "Duplicate segment found";

    ASSERT_TRUE(
        service_
            ->PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
}

TEST_F(MasterServiceTest, ReplicationFactorTwoWithSingleSegment) {
    std::unique_ptr<MasterService> service_(new MasterService());
    const UUID client_id = generate_uuid();

    // Mount a single 16MB segment
    constexpr size_t kBaseAddr = 0x300000000;
    constexpr size_t kSegmentSize = 1024 * 1024 * 16;  // 16MB
    [[maybe_unused]] const auto context = PrepareSimpleSegment(
        *service_, "single_segment", kBaseAddr, kSegmentSize);

    // Request replication factor 2 with a single 1KB slice.
    // With best-effort semantics, should succeed with 1 replica.
    const std::string key = "replication_factor_two_single_segment";
    uint64_t slice_length = 1024;
    ReplicateConfig config;
    config.replica_num = 2;

    auto put_start_result = service_->PutStart(
        client_id, key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    auto replicas = put_start_result.value();

    // Should get 1 replica instead of the requested 2 (best-effort).
    EXPECT_EQ(1u, replicas.size());
    EXPECT_TRUE(replicas[0].is_memory_replica());

    // Verify the replica is properly allocated on the single segment.
    auto mem_desc = replicas[0].get_memory_descriptor();
    EXPECT_EQ("single_segment", mem_desc.buffer_descriptor.transport_endpoint_);
    EXPECT_EQ(1024u, mem_desc.buffer_descriptor.size_);
}

TEST_F(MasterServiceTest, BatchExistKeyTest) {
    std::unique_ptr<MasterService> service_(new MasterService());
    const UUID client_id = generate_uuid();

    // Mount a segment
    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 128;
    constexpr size_t value_size = 1024;
    [[maybe_unused]] const auto context =
        PrepareSimpleSegment(*service_, "test_segment", buffer, size);

    int test_object_num = 10;
    std::vector<std::string> test_keys;
    for (int i = 0; i < test_object_num; ++i) {
        test_keys.push_back("test_key" + std::to_string(i));
        ReplicateConfig config;
        config.replica_num = 1;
        uint64_t slice_length = value_size;
        auto put_start_result = service_->PutStart(
            client_id, test_keys[i], TenantId::Default(), slice_length, config);
        ASSERT_TRUE(put_start_result.has_value());
        auto put_end_result = service_->PutEnd(
            client_id, test_keys[i], TenantId::Default(), ReplicaType::MEMORY);
        ASSERT_TRUE(put_end_result.has_value());
    }

    // Test individual ExistKey calls to verify the underlying functionality
    for (int i = 0; i < test_object_num; ++i) {
        auto exist_result =
            service_->ExistKey(test_keys[i], TenantId::Default());
        EXPECT_TRUE(exist_result.value());
    }

    // Tets batch
    test_keys.push_back("non_existent_key");
    auto exist_resp = service_->BatchExistKey(test_keys, TenantId::Default());
    for (int i = 0; i < test_object_num; ++i) {
        ASSERT_TRUE(exist_resp[i].value());
    }
    ASSERT_FALSE(exist_resp[test_object_num].value());
}

TEST_F(MasterServiceTest, BatchExistKeyGroupedAndIncompletePreservesOrder) {
    std::unique_ptr<MasterService> service_(new MasterService());
    const UUID client_id = generate_uuid();

    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 128;
    [[maybe_unused]] const auto context =
        PrepareSimpleSegment(*service_, "test_segment", buffer, size);

    const std::string grouped_key_a = "batch_grouped_key_a";
    const std::string grouped_key_b = "batch_grouped_key_b";
    const std::string group_id = FindGroupIdOnDifferentShard(grouped_key_a);
    ReplicateConfig grouped_config;
    grouped_config.replica_num = 1;
    grouped_config.group_ids = std::vector<std::string>{group_id};
    PutCompletedObject(*service_, client_id, grouped_key_a, grouped_config);
    PutCompletedObject(*service_, client_id, grouped_key_b, grouped_config);

    const std::string completed_key = "batch_completed_key";
    ReplicateConfig config;
    config.replica_num = 1;
    PutCompletedObject(*service_, client_id, completed_key, config);

    const std::string incomplete_key = "batch_incomplete_key";
    ASSERT_TRUE(service_
                    ->PutStart(client_id, incomplete_key, TenantId::Default(),
                               1024, config)
                    .has_value());

    const std::string missing_key = "batch_missing_key";
    std::vector<std::string> keys = {grouped_key_a, completed_key,
                                     incomplete_key, missing_key,
                                     grouped_key_b};

    auto resp = service_->BatchExistKey(keys, TenantId::Default());
    ASSERT_EQ(resp.size(), keys.size());
    ASSERT_TRUE(resp[0].has_value());
    ASSERT_TRUE(resp[1].has_value());
    ASSERT_TRUE(resp[2].has_value());
    ASSERT_TRUE(resp[3].has_value());
    ASSERT_TRUE(resp[4].has_value());
    EXPECT_TRUE(resp[0].value());
    EXPECT_TRUE(resp[1].value());
    EXPECT_FALSE(resp[2].value());
    EXPECT_FALSE(resp[3].value());
    EXPECT_TRUE(resp[4].value());
}

TEST_F(MasterServiceTest, BatchExistKeyTenantAwarePreservesOrder) {
    const TenantId tenant_id("tenant_batch_exist");
    auto service_ = std::make_unique<MasterService>(MakeStrictTenantConfig(
        {std::string(TenantId::kDefaultValue), tenant_id.value()}));
    const UUID client_id = generate_uuid();

    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 128;
    [[maybe_unused]] const auto context =
        PrepareSimpleSegment(*service_, "test_segment", buffer, size);

    ReplicateConfig config;
    config.replica_num = 1;

    const std::string tenant_only_key = "batch_tenant_only";
    const std::string default_only_key = "batch_default_only";
    const std::string incomplete_key = "batch_tenant_incomplete";
    const std::string missing_key = "batch_tenant_missing";

    PutCompletedObject(*service_, client_id, tenant_only_key, tenant_id,
                       config);
    PutCompletedObject(*service_, client_id, default_only_key, config);
    ASSERT_TRUE(
        service_->PutStart(client_id, incomplete_key, tenant_id, 1024, config)
            .has_value());

    std::vector<std::string> tenant_keys = {tenant_only_key, default_only_key,
                                            missing_key, incomplete_key,
                                            tenant_only_key};
    auto tenant_resp = service_->BatchExistKey(tenant_keys, tenant_id);
    ASSERT_EQ(tenant_resp.size(), tenant_keys.size());
    EXPECT_TRUE(tenant_resp[0].value());
    EXPECT_FALSE(tenant_resp[1].value());
    EXPECT_FALSE(tenant_resp[2].value());
    EXPECT_FALSE(tenant_resp[3].value());
    EXPECT_TRUE(tenant_resp[4].value());

    std::vector<std::string> default_keys = {tenant_only_key, default_only_key};
    auto default_resp =
        service_->BatchExistKey(default_keys, TenantId::Default());
    ASSERT_EQ(default_resp.size(), default_keys.size());
    EXPECT_FALSE(default_resp[0].value());
    EXPECT_TRUE(default_resp[1].value());
}

TEST_F(MasterServiceTest, WrappedBatchExistKeyUsesTenantAwareBatchPath) {
    const TenantId tenant_id("wrapped_batch_exist_tenant");
    auto service_config = MakeStrictWrappedConfig(
        {std::string(TenantId::kDefaultValue), tenant_id.value()});
    WrappedMasterService service_(service_config);

    Segment segment = MakeSegment("wrapped_batch_exist_segment");
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service_.MountSegment(segment, client_id).has_value());

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string tenant_key_a = "wrapped_batch_tenant_a";
    const std::string tenant_key_b = "wrapped_batch_tenant_b";
    const std::string default_only_key = "wrapped_batch_default_only";
    const std::string missing_key = "wrapped_batch_missing";

    std::vector<std::string> tenant_keys = {tenant_key_a, tenant_key_b};
    std::vector<uint64_t> tenant_sizes = {1024, 2048};
    auto tenant_put_start = service_.BatchPutStart(
        client_id, tenant_keys, tenant_sizes, config, tenant_id.value());
    ASSERT_EQ(tenant_put_start.size(), tenant_keys.size());
    for (const auto& result : tenant_put_start) {
        ASSERT_TRUE(result.has_value()) << toString(result.error());
    }
    auto tenant_put_end =
        service_.BatchPutEnd(client_id, MakeObjectMetas(tenant_keys),
                             ReplicaType::MEMORY, tenant_id.value());
    ASSERT_EQ(tenant_put_end.size(), tenant_keys.size());
    for (const auto& result : tenant_put_end) {
        ASSERT_TRUE(result.has_value()) << toString(result.error());
    }

    auto default_put_start =
        service_.PutStart(client_id, default_only_key, 1024, config);
    ASSERT_TRUE(default_put_start.has_value());
    ASSERT_TRUE(service_
                    .PutEnd(client_id,
                            ObjectMeta{default_only_key, std::nullopt},
                            ReplicaType::MEMORY)
                    .has_value());

    auto& metrics = MasterMetricManager::instance();
    const auto base_requests = metrics.get_batch_exist_key_requests();
    const auto base_items = metrics.get_batch_exist_key_items();
    const auto base_failures = metrics.get_batch_exist_key_failures();
    const auto base_partial = metrics.get_batch_exist_key_partial_successes();
    const auto base_failed_items = metrics.get_batch_exist_key_failed_items();

    std::vector<std::string> lookup_keys = {tenant_key_a, default_only_key,
                                            missing_key, tenant_key_b};
    auto resp = service_.BatchExistKey(lookup_keys, tenant_id.value());
    ASSERT_EQ(resp.size(), lookup_keys.size());
    EXPECT_TRUE(resp[0].value());
    EXPECT_FALSE(resp[1].value());
    EXPECT_FALSE(resp[2].value());
    EXPECT_TRUE(resp[3].value());

    EXPECT_EQ(base_requests + 1, metrics.get_batch_exist_key_requests());
    EXPECT_EQ(base_items + lookup_keys.size(),
              metrics.get_batch_exist_key_items());
    EXPECT_EQ(base_failures, metrics.get_batch_exist_key_failures());
    EXPECT_EQ(base_partial, metrics.get_batch_exist_key_partial_successes());
    EXPECT_EQ(base_failed_items, metrics.get_batch_exist_key_failed_items());
}

TEST_F(MasterServiceTest, WrappedWriteBoundaryRejectsInvalidTenantIds) {
    WrappedMasterService service(
        MakeStrictWrappedConfig({"registered-tenant"}));
    ReplicateConfig config;
    config.replica_num = 1;
    const UUID client_id = generate_uuid();

    auto empty =
        service.PutStart(client_id, "empty-tenant-key", 1024, config, "");
    ASSERT_FALSE(empty.has_value());
    EXPECT_EQ(empty.error(), ErrorCode::TENANT_NOT_REGISTERED);

    const std::string control_tenant("tenant\0bad", 10);
    auto invalid = service.PutStart(client_id, "invalid-tenant-key", 1024,
                                    config, control_tenant);
    ASSERT_FALSE(invalid.has_value());
    EXPECT_EQ(invalid.error(), ErrorCode::TENANT_NOT_REGISTERED);
}

TEST_F(MasterServiceTest, WrappedRequestBoundaryRejectsInvalidTenantIds) {
    WrappedMasterService service(
        MakeStrictWrappedConfig({std::string(TenantId::kDefaultValue)}));

    auto invalid = service.GetReplicaList("missing-key", "_invalid-tenant");
    ASSERT_FALSE(invalid.has_value());
    EXPECT_EQ(invalid.error(), ErrorCode::INVALID_PARAMS);

    const std::string control_tenant("tenant\0bad", 10);
    auto batch =
        service.BatchGetReplicaList({"key-a", "key-b"}, control_tenant);
    ASSERT_EQ(batch.size(), 2u);
    for (const auto& result : batch) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }

    std::vector<OffloadTaskItem> tasks = {
        {.tenant_id = "_invalid-tenant", .key = "key", .size = 1}};
    std::vector<StorageObjectMetadata> metadatas = {
        {.bucket_id = 0,
         .offset = 0,
         .key_size = 3,
         .data_size = 1,
         .transport_endpoint = "segment"}};
    // NotifyOffloadSuccess answers through its RPC context; its boundary is
    // checked on its own.
    ASSERT_EQ(metadatas.size(), tasks.size());
    auto offload = service.ValidateOffloadTasks(tasks);
    ASSERT_FALSE(offload.has_value());
    EXPECT_EQ(offload.error(), ErrorCode::INVALID_PARAMS);

    // RemoveAll has a legacy scalar return type and cannot carry ErrorCode:
    // RemoveAllObjects, its body, answers 0.
    auto remove_all = service.RemoveAllObjects(false, "_invalid-tenant");
    ASSERT_TRUE(remove_all.has_value());
    EXPECT_EQ(remove_all.value(), 0);
}

TEST_F(MasterServiceTest, WrappedRequestBoundaryPreservesTenantNormalization) {
    WrappedMasterService multi_tenant_service(
        MakeStrictWrappedConfig({std::string(TenantId::kDefaultValue)}));
    auto empty = multi_tenant_service.ExistKey("missing-key", "");
    ASSERT_TRUE(empty.has_value());
    EXPECT_FALSE(empty.value());

    WrappedMasterServiceConfig single_tenant_config;
    single_tenant_config.default_kv_lease_ttl = 100;
    single_tenant_config.enable_metric_reporting = false;
    single_tenant_config.enable_multi_tenants = false;
    WrappedMasterService single_tenant_service(single_tenant_config);
    auto invalid =
        single_tenant_service.ExistKey("missing-key", "_invalid-tenant");
    ASSERT_TRUE(invalid.has_value());
    EXPECT_FALSE(invalid.value());
}

TEST_F(MasterServiceTest, BatchQueryIpTest) {
    std::unique_ptr<MasterService> service_(new MasterService());
    const UUID client_id = generate_uuid();

    // Mount a segment with a specific te_endpoint (IP:Port format)
    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 16;
    Segment segment = MakeSegment("test_segment", buffer, size);
    segment.te_endpoint = "127.0.0.1:12345";  // Set IP:Port format for testing
    auto mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    // Test BatchQueryIp with a single client_id
    std::vector<UUID> client_ids = {client_id};
    auto query_result = service_->BatchQueryIp(client_ids);

    ASSERT_TRUE(query_result.has_value())
        << "BatchQueryIp failed: " << toString(query_result.error());

    const auto& results = query_result.value();
    ASSERT_FALSE(results.empty()) << "BatchQueryIp returned empty results";

    auto it = results.find(client_id);
    ASSERT_NE(it, results.end()) << "Client ID not found in results";

    const auto& ip_addresses = it->second;
    ASSERT_FALSE(ip_addresses.empty()) << "No IP addresses found for client";
    ASSERT_EQ(1u, ip_addresses.size()) << "Expected exactly 1 IP address";
    EXPECT_EQ("127.0.0.1", ip_addresses[0]) << "IP address mismatch";

    // Test BatchQueryIp with multiple client_ids (one valid, one invalid)
    UUID non_existent_client_id = generate_uuid();
    std::vector<UUID> mixed_client_ids = {client_id, non_existent_client_id};
    auto mixed_query_result = service_->BatchQueryIp(mixed_client_ids);

    ASSERT_TRUE(mixed_query_result.has_value());
    const auto& mixed_results = mixed_query_result.value();

    // Valid client_id should be in results
    ASSERT_NE(mixed_results.find(client_id), mixed_results.end())
        << "Valid client_id should be in results";

    // Invalid client_id should not be in results (silently skipped)
    EXPECT_EQ(mixed_results.find(non_existent_client_id), mixed_results.end())
        << "Invalid client_id should not be in results";
}

TEST_F(MasterServiceTest, BatchQueryIpMultipleSegmentsTest) {
    std::unique_ptr<MasterService> service_(new MasterService());
    const UUID client_id = generate_uuid();

    // Mount multiple segments with different IPs for the same client
    constexpr size_t buffer1 = 0x300000000;
    constexpr size_t buffer2 = 0x400000000;
    constexpr size_t size = 1024 * 1024 * 16;

    Segment segment1 = MakeSegment("segment1", buffer1, size);
    segment1.te_endpoint = "127.0.0.1:12345";
    auto mount_result1 = service_->MountSegment(segment1, client_id);
    ASSERT_TRUE(mount_result1.has_value());

    Segment segment2 = MakeSegment("segment2", buffer2, size);
    segment2.te_endpoint = "127.0.0.1:12346";  // Same IP, different port
    auto mount_result2 = service_->MountSegment(segment2, client_id);
    ASSERT_TRUE(mount_result2.has_value());

    Segment segment3 = MakeSegment("segment3", 0x500000000, size);
    segment3.te_endpoint = "192.168.1.1:12345";  // Different IP
    auto mount_result3 = service_->MountSegment(segment3, client_id);
    ASSERT_TRUE(mount_result3.has_value());

    // Test BatchQueryIp - should return unique IPs
    std::vector<UUID> client_ids = {client_id};
    auto query_result = service_->BatchQueryIp(client_ids);

    ASSERT_TRUE(query_result.has_value());
    const auto& results = query_result.value();
    auto it = results.find(client_id);
    ASSERT_NE(it, results.end());

    const auto& ip_addresses = it->second;
    // Should have 2 unique IPs: 127.0.0.1 and 192.168.1.1
    ASSERT_EQ(2u, ip_addresses.size()) << "Expected 2 unique IP addresses";

    // Verify both IPs are present
    std::unordered_set<std::string> ip_set(ip_addresses.begin(),
                                           ip_addresses.end());
    EXPECT_NE(ip_set.find("127.0.0.1"), ip_set.end());
    EXPECT_NE(ip_set.find("192.168.1.1"), ip_set.end());
}

TEST_F(MasterServiceTest, BatchQueryIpEmptyClientIdTest) {
    std::unique_ptr<MasterService> service_(new MasterService());

    // Test with empty client_ids list
    std::vector<UUID> empty_client_ids;
    auto query_result = service_->BatchQueryIp(empty_client_ids);

    ASSERT_TRUE(query_result.has_value());
    const auto& results = query_result.value();
    EXPECT_TRUE(results.empty())
        << "Empty client_ids should return empty results";
}

TEST_F(MasterServiceTest, BatchQueryIpMultipleSegmentsEmptyTeEndpointTest) {
    std::unique_ptr<MasterService> service_(new MasterService());
    const UUID client_id = generate_uuid();

    // Mount multiple segments, all with empty te_endpoint
    constexpr size_t buffer1 = 0x300000000;
    constexpr size_t buffer2 = 0x400000000;
    constexpr size_t size = 1024 * 1024 * 16;

    Segment segment1 = MakeSegment("segment1", buffer1, size);
    segment1.te_endpoint = "";  // Empty te_endpoint
    auto mount_result1 = service_->MountSegment(segment1, client_id);
    ASSERT_TRUE(mount_result1.has_value());

    Segment segment2 = MakeSegment("segment2", buffer2, size);
    segment2.te_endpoint = "";  // Empty te_endpoint
    auto mount_result2 = service_->MountSegment(segment2, client_id);
    ASSERT_TRUE(mount_result2.has_value());

    // Test BatchQueryIp - should return client with empty IP vector
    std::vector<UUID> client_ids = {client_id};
    auto query_result = service_->BatchQueryIp(client_ids);

    ASSERT_TRUE(query_result.has_value());
    const auto& results = query_result.value();
    ASSERT_FALSE(results.empty())
        << "BatchQueryIp should include client in results even with empty IPs";

    auto it = results.find(client_id);
    ASSERT_NE(it, results.end()) << "Client ID should be found in results even "
                                    "with all empty te_endpoints";

    // Verify the IP vector is empty
    const auto& ip_addresses = it->second;
    EXPECT_TRUE(ip_addresses.empty())
        << "Client with all empty te_endpoints should have empty IP vector";
}

TEST_F(MasterServiceTest, BatchQueryIpBracketedIpv6Test) {
    std::unique_ptr<MasterService> service_(new MasterService());
    const UUID client_id = generate_uuid();

    // Mount a segment with a bracketed IPv6 endpoint
    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 16;
    Segment segment = MakeSegment("test_segment", buffer, size);
    segment.te_endpoint = "[::1]:17813";
    auto mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    std::vector<UUID> client_ids = {client_id};
    auto query_result = service_->BatchQueryIp(client_ids);
    ASSERT_TRUE(query_result.has_value());

    const auto& results = query_result.value();
    auto it = results.find(client_id);
    ASSERT_NE(it, results.end());

    const auto& ip_addresses = it->second;
    ASSERT_EQ(1u, ip_addresses.size());
    EXPECT_EQ("::1", ip_addresses[0]);
}

TEST_F(MasterServiceTest, BatchQueryIpLinkLocalIpv6WithScopeTest) {
    std::unique_ptr<MasterService> service_(new MasterService());
    const UUID client_id = generate_uuid();

    // Mount a segment with a link-local IPv6 address with scope ID
    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 16;
    Segment segment = MakeSegment("test_segment", buffer, size);
    segment.te_endpoint = "fe80::a236:bcff:fecb:a1be%eno2:15773";
    auto mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    std::vector<UUID> client_ids = {client_id};
    auto query_result = service_->BatchQueryIp(client_ids);
    ASSERT_TRUE(query_result.has_value());

    const auto& results = query_result.value();
    auto it = results.find(client_id);
    ASSERT_NE(it, results.end());

    const auto& ip_addresses = it->second;
    ASSERT_EQ(1u, ip_addresses.size());
    EXPECT_EQ("fe80::a236:bcff:fecb:a1be%eno2", ip_addresses[0]);
}

TEST_F(MasterServiceTest, BatchQueryIpIpv6NoPortTest) {
    std::unique_ptr<MasterService> service_(new MasterService());
    const UUID client_id = generate_uuid();

    // Mount a segment with an IPv6 address without port
    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 16;
    Segment segment = MakeSegment("test_segment", buffer, size);
    segment.te_endpoint = "::1";
    auto mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    std::vector<UUID> client_ids = {client_id};
    auto query_result = service_->BatchQueryIp(client_ids);
    ASSERT_TRUE(query_result.has_value());

    const auto& results = query_result.value();
    auto it = results.find(client_id);
    ASSERT_NE(it, results.end());

    const auto& ip_addresses = it->second;
    ASSERT_EQ(1u, ip_addresses.size());
    EXPECT_EQ("::1", ip_addresses[0]);
}

TEST_F(MasterServiceTest, BatchQueryIpMixedIpv4AndIpv6Test) {
    std::unique_ptr<MasterService> service_(new MasterService());
    const UUID client_id = generate_uuid();

    // Mount segments with IPv4 and IPv6 endpoints for the same client
    constexpr size_t buffer1 = 0x300000000;
    constexpr size_t buffer2 = 0x400000000;
    constexpr size_t size = 1024 * 1024 * 16;

    Segment segment1 = MakeSegment("segment1", buffer1, size);
    segment1.te_endpoint = "192.168.1.1:12345";
    auto mount_result1 = service_->MountSegment(segment1, client_id);
    ASSERT_TRUE(mount_result1.has_value());

    Segment segment2 = MakeSegment("segment2", buffer2, size);
    segment2.te_endpoint = "[::1]:17813";
    auto mount_result2 = service_->MountSegment(segment2, client_id);
    ASSERT_TRUE(mount_result2.has_value());

    std::vector<UUID> client_ids = {client_id};
    auto query_result = service_->BatchQueryIp(client_ids);
    ASSERT_TRUE(query_result.has_value());

    const auto& results = query_result.value();
    auto it = results.find(client_id);
    ASSERT_NE(it, results.end());

    const auto& ip_addresses = it->second;
    ASSERT_EQ(2u, ip_addresses.size());

    std::unordered_set<std::string> ip_set(ip_addresses.begin(),
                                           ip_addresses.end());
    EXPECT_NE(ip_set.find("192.168.1.1"), ip_set.end());
    EXPECT_NE(ip_set.find("::1"), ip_set.end());
}

TEST_F(MasterServiceTest, PutStartExpiringTest) {
    // Reset storage space metrics.
    MasterMetricManager::instance().reset_allocated_mem_size();
    MasterMetricManager::instance().reset_total_mem_capacity();

    MasterServiceConfig master_config;
    master_config.put_start_discard_timeout_sec = 3;
    master_config.put_start_release_timeout_sec = 5;
    std::unique_ptr<MasterService> service_(new MasterService(master_config));

    constexpr size_t kReplicaCnt = 3;
    constexpr size_t kBaseAddr = 0x300000000;
    constexpr size_t kSegmentSize = 1024 * 1024 * 16;  // 16MB

    // Mount 3 segments.
    std::vector<MountedSegmentContext> contexts;
    contexts.reserve(kReplicaCnt);
    for (size_t i = 0; i < kReplicaCnt; ++i) {
        auto context = PrepareSimpleSegment(
            *service_, "segment_" + std::to_string(i),
            kBaseAddr + static_cast<size_t>(i) * kSegmentSize, kSegmentSize);
        contexts.push_back(context);
    }

    // The client_id used to put objects.
    auto client_id = generate_uuid();
    std::string key_1 = "test_key_1", key_2 = "test_key_2";
    uint64_t value_length = 6 * 1024 * 1024;  // 6MB
    uint64_t slice_length = value_length;
    ReplicateConfig config;
    config.replica_num = kReplicaCnt;

    // Put key_1, should success.
    auto put_start_result = service_->PutStart(
        client_id, key_1, TenantId::Default(), slice_length, config);
    EXPECT_TRUE(put_start_result.has_value());
    replica_list = put_start_result.value();
    EXPECT_EQ(replica_list.size(), kReplicaCnt);
    for (size_t i = 0; i < kReplicaCnt; i++) {
        EXPECT_EQ(ReplicaStatus::PROCESSING, replica_list[i].status);
    }

    // Put key_1 again, should fail because the key exists.
    put_start_result = service_->PutStart(client_id, key_1, TenantId::Default(),
                                          slice_length, config);
    EXPECT_FALSE(put_start_result.has_value());
    EXPECT_EQ(put_start_result.error(), ErrorCode::OBJECT_ALREADY_EXISTS);

    // Wait for a while until the put-start expired.
    for (size_t i = 0; i <= master_config.put_start_discard_timeout_sec; i++) {
        for (auto& context : contexts) {
            auto result = service_->Ping(context.client_id);
            EXPECT_TRUE(result.has_value());
        }
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    // Put key_1 again, should success because the old one has expired and will
    // be discarded by this put.
    put_start_result = service_->PutStart(client_id, key_1, TenantId::Default(),
                                          slice_length, config);
    EXPECT_TRUE(put_start_result.has_value());
    replica_list = put_start_result.value();
    EXPECT_EQ(replica_list.size(), kReplicaCnt);
    for (size_t i = 0; i < kReplicaCnt; i++) {
        EXPECT_EQ(ReplicaStatus::PROCESSING, replica_list[i].status);
    }

    // Complete key_1.
    auto put_end_result = service_->PutEnd(
        client_id, key_1, TenantId::Default(), ReplicaType::MEMORY);
    EXPECT_TRUE(put_end_result.has_value());

    // Protect key_1 from eviction.
    auto get_result = service_->GetReplicaList(key_1, TenantId::Default());
    EXPECT_TRUE(get_result.has_value());

    // Put key_2, should fail because the key_1 occupied 12MB (6MB processing,
    // 6MB discarded but not yet released) on each segment.
    put_start_result = service_->PutStart(client_id, key_2, TenantId::Default(),
                                          slice_length, config);
    EXPECT_FALSE(put_start_result.has_value());
    EXPECT_EQ(put_start_result.error(), ErrorCode::NO_AVAILABLE_HANDLE);

    // Wait for a while until the discarded replicas are released.
    for (size_t i = 0; i <= master_config.put_start_release_timeout_sec -
                                master_config.put_start_discard_timeout_sec;
         i++) {
        for (auto& context : contexts) {
            auto result = service_->Ping(context.client_id);
            EXPECT_TRUE(result.has_value());
        }
        // Protect key_1 from eviction.
        auto get_result = service_->GetReplicaList(key_1, TenantId::Default());
        EXPECT_TRUE(get_result.has_value());
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    // Put key_2 again, should success because the discarded replica has been
    // released.
    put_start_result = service_->PutStart(client_id, key_2, TenantId::Default(),
                                          slice_length, config);
    EXPECT_TRUE(put_start_result.has_value());
    replica_list = put_start_result.value();
    EXPECT_EQ(replica_list.size(), kReplicaCnt);
    for (size_t i = 0; i < kReplicaCnt; i++) {
        EXPECT_EQ(ReplicaStatus::PROCESSING, replica_list[i].status);
    }

    // Wait for a while until key_2 can be discarded and released.
    for (size_t i = 0; i <= master_config.put_start_release_timeout_sec; i++) {
        for (auto& context : contexts) {
            auto result = service_->Ping(context.client_id);
            EXPECT_TRUE(result.has_value());
        }
        // Protect key_1 from eviction.
        auto get_result = service_->GetReplicaList(key_1, TenantId::Default());
        EXPECT_TRUE(get_result.has_value());
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    // Put key_2 again, should fail because eviction has not been triggered. And
    // this PutStart should trigger the eviction. Only BatchEvict moves the
    // eviction attempt counter, so take the baseline before the trigger: the
    // eviction thread polls every 10 ms, and sampling after the failing
    // PutStart could race a completed BatchEvict and wait for a second one
    // that never comes.
    const int64_t eviction_attempts_before =
        MasterMetricManager::instance().get_mem_eviction_attempts();
    put_start_result = service_->PutStart(client_id, key_2, TenantId::Default(),
                                          slice_length, config);
    EXPECT_FALSE(put_start_result.has_value());
    EXPECT_EQ(put_start_result.error(), ErrorCode::NO_AVAILABLE_HANDLE);

    // The failed PutStart above sets need_mem_eviction_, and the eviction
    // thread answers with an asynchronous BatchEvict. Polling PutStart for up
    // to put_start_release_timeout_sec cannot tell that path apart from the
    // periodic DiscardExpiredProcessingReplicas fallback, which releases the
    // same replicas on the same 5 s scale and would pass the test without
    // exercising the immediate eviction, and the periodic path never touches
    // the attempt counter.
    WaitUntil([&] {
        return MasterMetricManager::instance().get_mem_eviction_attempts() >
               eviction_attempts_before;
    });
    put_start_result = service_->PutStart(client_id, key_2, TenantId::Default(),
                                          slice_length, config);
    ASSERT_TRUE(put_start_result.has_value())
        << toString(put_start_result.error());
    replica_list = put_start_result.value();
    EXPECT_EQ(replica_list.size(), kReplicaCnt);
    for (size_t i = 0; i < kReplicaCnt; i++) {
        EXPECT_EQ(ReplicaStatus::PROCESSING, replica_list[i].status);
    }

    // Complete key_2.
    put_end_result = service_->PutEnd(client_id, key_2, TenantId::Default(),
                                      ReplicaType::MEMORY);
    EXPECT_TRUE(put_end_result.has_value());
}

TEST_F(MasterServiceTest, ConcurrentMountLocalDiskSegment) {
    MasterServiceConfig config;
    config.enable_offload = true;
    std::unique_ptr<MasterService> service_(new MasterService(config));

    constexpr size_t num_threads = 100;
    std::vector<std::thread> threads;
    std::atomic<int> success_count{0};

    // Launch multiple threads to mount local disk segments concurrently
    for (size_t i = 0; i < num_threads; i++) {
        threads.emplace_back([&service_, i, &success_count, this]() {
            UUID client_id = generate_uuid();
            auto mount_result =
                service_->MountLocalDiskSegment(client_id, true);
            ASSERT_TRUE(mount_result.has_value());
            ++success_count;
        });
    }

    // Wait for all threads to complete
    for (auto& thread : threads) {
        thread.join();
    }

    // Verify that some mount/unmount operations succeeded
    EXPECT_GT(success_count, 0);
}

TEST_F(MasterServiceTest, OffloadObjectHeartbeat) {
    constexpr size_t key_cnt = 3000;
    MasterServiceConfig config;
    config.enable_offload = true;
    std::unique_ptr<MasterService> service_(new MasterService(config));
    UUID client_id = generate_uuid();
    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 16;
    auto segment = MakeSegment("segment", buffer, size);
    auto mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());
    auto mount_local_disk_result =
        service_->MountLocalDiskSegment(client_id, false);
    ASSERT_TRUE(mount_local_disk_result.has_value());
    for (size_t i = 0; i < key_cnt; i++) {
        auto key = GenerateKeyForSegment(client_id, service_, segment.name);
    }
    auto res = service_->OffloadObjectHeartbeat(client_id, true);
    if (!res) {
        LOG(ERROR) << "OffloadObjectHeartbeat failed with error: "
                   << res.error();
        ASSERT_TRUE(res);
    }
    ASSERT_EQ(res->size(), 0);
    std::vector<std::string> keys;
    for (size_t i = 0; i < key_cnt; i++) {
        auto key = GenerateKeyForSegment(client_id, service_, segment.name);
        keys.push_back(key);
    }
    res = service_->OffloadObjectHeartbeat(client_id, true);
    if (!res) {
        LOG(ERROR) << "OffloadObjectHeartbeat failed with error: "
                   << res.error();
        ASSERT_TRUE(res);
    }
    ASSERT_EQ(res->size(), keys.size());
    for (auto& key : keys) {
        auto it = std::find_if(
            res->begin(), res->end(),
            [&key](const OffloadTaskItem& task) { return task.key == key; });
        ASSERT_TRUE(it != res->end());
        ASSERT_EQ(it->size, 1024);
    }

    keys.clear();
    for (size_t i = 0; i < key_cnt; i++) {
        auto key = GenerateKeyForSegment(client_id, service_, segment.name);
        keys.push_back(key);
    }
    res = service_->OffloadObjectHeartbeat(client_id, true);
    if (!res) {
        LOG(ERROR) << "OffloadObjectHeartbeat failed with error: "
                   << res.error();
        ASSERT_TRUE(res);
    }
    ASSERT_EQ(res->size(), keys.size());
    for (auto& key : keys) {
        auto it = std::find_if(
            res->begin(), res->end(),
            [&key](const OffloadTaskItem& task) { return task.key == key; });
        ASSERT_TRUE(it != res->end());
        ASSERT_EQ(it->size, 1024);
    }
}

TEST_F(MasterServiceTest, BatchReplicaClearAllSegments) {
    const uint64_t kv_lease_ttl = 50;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    // Create multiple objects
    std::vector<std::string> keys;
    const int num_objects = 5;
    for (int i = 0; i < num_objects; ++i) {
        std::string key = "batch_clear_key_" + std::to_string(i);
        keys.push_back(key);
        uint64_t value_length = 1024;
        ReplicateConfig config;
        config.replica_num = 1;
        auto put_start_result = service_->PutStart(
            client_id, key, TenantId::Default(), value_length, config);
        ASSERT_TRUE(put_start_result.has_value());
        auto put_end_result = service_->PutEnd(
            client_id, key, TenantId::Default(), ReplicaType::MEMORY);
        ASSERT_TRUE(put_end_result.has_value());
    }

    // Verify objects exist
    for (const auto& key : keys) {
        auto exist_result = service_->ExistKey(key, TenantId::Default());
        ASSERT_TRUE(exist_result.has_value());
        ASSERT_TRUE(exist_result.value());
    }

    // Wait for lease to expire
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl + 10));

    // Clear all replicas (empty segment_name means clear all segments)
    auto clear_result = service_->BatchReplicaClear(keys, client_id, "");
    ASSERT_TRUE(clear_result.has_value());

    const auto& cleared_keys = clear_result.value();
    ASSERT_EQ(num_objects, cleared_keys.size()) << "All keys should be cleared";

    // Verify objects are removed
    for (const auto& key : keys) {
        auto exist_result = service_->ExistKey(key, TenantId::Default());
        ASSERT_TRUE(exist_result.has_value());
        ASSERT_FALSE(exist_result.value())
            << "Key " << key << " should be removed";
    }
}

TEST_F(MasterServiceTest, BatchReplicaClearSpecificSegment) {
    // 1. Setup: Control the lease time
    const uint64_t kv_lease_ttl = 200;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    const UUID client_id = generate_uuid();

    // 2. Setup: Mount segments
    Segment segment1 = MakeSegment("segment1", 0x300000000, 1024 * 1024 * 16);
    Segment segment2 = MakeSegment("segment2", 0x400000000, 1024 * 1024 * 16);
    ASSERT_TRUE(service_->MountSegment(segment1, client_id).has_value());
    ASSERT_TRUE(service_->MountSegment(segment2, client_id).has_value());

    // 3. Setup: Create the object on segment1 using preferred_segment
    std::string key = "segment_specific_key";
    std::string segment_name = segment1.name;
    uint64_t value_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment =
        segment_name;  // Ensure object is placed on segment1
    auto put_start_result = service_->PutStart(
        client_id, key, TenantId::Default(), value_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    auto put_end_result = service_->PutEnd(client_id, key, TenantId::Default(),
                                           ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    // 4. Wait for lease to expire and verify it's actually expired
    // PutEnd grants a zero-duration read lease, setting lease_timeout to now.
    // Due to clock precision and timing, we need to ensure the lease is
    // actually expired before calling BatchReplicaClear.
    // Use a small delay and then poll to ensure lease is expired.
    std::this_thread::sleep_for(std::chrono::milliseconds(10));

    // Poll until lease is expired (with timeout to avoid infinite loop)
    const auto timeout = std::chrono::seconds(5);
    const auto start_time = std::chrono::steady_clock::now();
    bool lease_expired = false;
    std::vector<std::string> keys = {key};
    tl::expected<std::vector<std::string>, ErrorCode> clear_result;

    while (std::chrono::steady_clock::now() - start_time < timeout) {
        // Try to clear - if it succeeds, lease is expired
        clear_result =
            service_->BatchReplicaClear(keys, client_id, segment_name);
        ASSERT_TRUE(clear_result.has_value());

        if (clear_result.value().size() == 1) {
            lease_expired = true;
            break;
        }

        // Lease not expired yet, wait a bit and retry
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    ASSERT_TRUE(lease_expired) << "Lease did not expire within timeout period";

    // 5. Verify the key was cleared
    const auto& cleared_keys = clear_result.value();
    ASSERT_EQ(1u, cleared_keys.size()) << "Key should be cleared";

    auto exist_result = service_->ExistKey(key, TenantId::Default());
    ASSERT_TRUE(exist_result.has_value());
    ASSERT_FALSE(exist_result.value())
        << "Key should be removed after being cleared.";
}

TEST_F(MasterServiceTest, BatchReplicaClearWithLeaseActive) {
    const uint64_t kv_lease_ttl = 2000;  // Long lease
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    // Create an object
    std::string key = "lease_active_key";
    uint64_t value_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;
    auto put_start_result = service_->PutStart(
        client_id, key, TenantId::Default(), value_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    auto put_end_result = service_->PutEnd(client_id, key, TenantId::Default(),
                                           ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    // Grant a lease by calling GetReplicaList (similar to normal usage)
    auto get_result = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(get_result.has_value());

    // Try to clear immediately (lease should still be active)
    std::vector<std::string> keys = {key};
    auto clear_result = service_->BatchReplicaClear(keys, client_id, "");
    ASSERT_TRUE(clear_result.has_value());

    // Should return empty list because lease is still active
    const auto& cleared_keys = clear_result.value();
    EXPECT_TRUE(cleared_keys.empty())
        << "No keys should be cleared when lease is active";

    // Verify object still exists
    auto exist_result = service_->ExistKey(key, TenantId::Default());
    ASSERT_TRUE(exist_result.has_value());
    ASSERT_TRUE(exist_result.value()) << "Key should still exist";
}

TEST_F(MasterServiceTest, BatchReplicaClearWithDifferentClientId) {
    const uint64_t kv_lease_ttl = 50;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id1 = generate_uuid();
    const UUID client_id2 = generate_uuid();

    // Create an object with client_id1
    std::string key = "client_specific_key";
    uint64_t value_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;
    auto put_start_result = service_->PutStart(
        client_id1, key, TenantId::Default(), value_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    auto put_end_result = service_->PutEnd(client_id1, key, TenantId::Default(),
                                           ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    // Wait for lease to expire
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl + 10));

    // Try to clear with different client_id
    std::vector<std::string> keys = {key};
    auto clear_result = service_->BatchReplicaClear(keys, client_id2, "");
    ASSERT_TRUE(clear_result.has_value());

    // Should return empty list because client_id doesn't match
    const auto& cleared_keys = clear_result.value();
    EXPECT_TRUE(cleared_keys.empty())
        << "No keys should be cleared for different client_id";

    // Verify object still exists
    auto exist_result = service_->ExistKey(key, TenantId::Default());
    ASSERT_TRUE(exist_result.has_value());
    ASSERT_TRUE(exist_result.value()) << "Key should still exist";
}

TEST_F(MasterServiceTest, BatchReplicaClearWithNonExistentKeys) {
    const uint64_t kv_lease_ttl = 50;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    // Try to clear non-existent keys
    std::vector<std::string> keys = {"non_existent_key1", "non_existent_key2"};
    auto clear_result = service_->BatchReplicaClear(keys, client_id, "");
    ASSERT_TRUE(clear_result.has_value());

    // Should return empty list
    const auto& cleared_keys = clear_result.value();
    EXPECT_TRUE(cleared_keys.empty())
        << "No keys should be cleared for non-existent keys";
}

TEST_F(MasterServiceTest, BatchReplicaClearWithEmptyKeys) {
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    // Try to clear empty keys list
    std::vector<std::string> empty_keys;
    auto clear_result = service_->BatchReplicaClear(empty_keys, client_id, "");
    ASSERT_TRUE(clear_result.has_value());

    // Should return empty list
    const auto& cleared_keys = clear_result.value();
    EXPECT_TRUE(cleared_keys.empty())
        << "Empty keys list should return empty result";
}

TEST_F(MasterServiceTest, BatchReplicaClearWithEmptyStringKeys) {
    const uint64_t kv_lease_ttl = 50;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    // Create a valid object
    std::string valid_key = "valid_key";
    uint64_t value_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;
    auto put_start_result = service_->PutStart(
        client_id, valid_key, TenantId::Default(), value_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    auto put_end_result = service_->PutEnd(
        client_id, valid_key, TenantId::Default(), ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    // Wait for lease to expire
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl + 10));

    // Try to clear with empty string keys mixed with valid keys
    std::vector<std::string> keys = {"", valid_key, "", "another_empty"};
    auto clear_result = service_->BatchReplicaClear(keys, client_id, "");
    ASSERT_TRUE(clear_result.has_value());

    // Should only clear the valid key, skip empty strings
    const auto& cleared_keys = clear_result.value();
    ASSERT_EQ(1u, cleared_keys.size()) << "Only valid key should be cleared";
    EXPECT_EQ(valid_key, cleared_keys[0]);
}

TEST_F(MasterServiceTest, BatchReplicaClearMixedScenario) {
    const uint64_t kv_lease_ttl = 50;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id1 = generate_uuid();
    const UUID client_id2 = generate_uuid();

    // Create objects with different client_ids
    std::string key1 = "mixed_key1";  // client_id1
    std::string key2 = "mixed_key2";  // client_id1
    std::string key3 = "mixed_key3";  // client_id2

    uint64_t value_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;

    // Create key1 and key2 with client_id1
    auto put_start1 = service_->PutStart(client_id1, key1, TenantId::Default(),
                                         value_length, config);
    ASSERT_TRUE(put_start1.has_value());
    auto put_end1 = service_->PutEnd(client_id1, key1, TenantId::Default(),
                                     ReplicaType::MEMORY);
    ASSERT_TRUE(put_end1.has_value());

    auto put_start2 = service_->PutStart(client_id1, key2, TenantId::Default(),
                                         value_length, config);
    ASSERT_TRUE(put_start2.has_value());
    auto put_end2 = service_->PutEnd(client_id1, key2, TenantId::Default(),
                                     ReplicaType::MEMORY);
    ASSERT_TRUE(put_end2.has_value());

    // Create key3 with client_id2
    auto put_start3 = service_->PutStart(client_id2, key3, TenantId::Default(),
                                         value_length, config);
    ASSERT_TRUE(put_start3.has_value());
    auto put_end3 = service_->PutEnd(client_id2, key3, TenantId::Default(),
                                     ReplicaType::MEMORY);
    ASSERT_TRUE(put_end3.has_value());

    // Wait for lease to expire
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl + 10));

    // Try to clear with mixed keys (some belong to client_id1, some to
    // client_id2)
    std::vector<std::string> keys = {key1, key2, key3, "non_existent", ""};
    auto clear_result = service_->BatchReplicaClear(keys, client_id1, "");
    ASSERT_TRUE(clear_result.has_value());

    // Should only clear key1 and key2 (belonging to client_id1)
    const auto& cleared_keys = clear_result.value();
    ASSERT_EQ(2u, cleared_keys.size())
        << "Only keys belonging to client_id1 should be cleared";

    // Verify key1 and key2 are cleared
    auto exist1 = service_->ExistKey(key1, TenantId::Default());
    ASSERT_TRUE(exist1.has_value());
    ASSERT_FALSE(exist1.value()) << "key1 should be cleared";

    auto exist2 = service_->ExistKey(key2, TenantId::Default());
    ASSERT_TRUE(exist2.has_value());
    ASSERT_FALSE(exist2.value()) << "key2 should be cleared";

    // Verify key3 still exists (different client_id)
    auto exist3 = service_->ExistKey(key3, TenantId::Default());
    ASSERT_TRUE(exist3.has_value());
    ASSERT_TRUE(exist3.value())
        << "key3 should still exist (different client_id)";
}

TEST_F(MasterServiceTest, CreateCopyTaskTest) {
    // Reset storage space metrics.
    MasterMetricManager::instance().reset_allocated_mem_size();
    MasterMetricManager::instance().reset_total_mem_capacity();

    // Create MasterService
    std::unique_ptr<MasterService> service_(new MasterService());

    // Mount 3 segments.
    constexpr size_t kReplicaCnt = 3;
    constexpr size_t kBaseAddr = 0x300000000;
    constexpr size_t kSegmentSize = 1024 * 1024 * 16;  // 16MB
    std::vector<MountedSegmentContext> contexts;
    contexts.reserve(kReplicaCnt);
    for (size_t i = 0; i < kReplicaCnt; ++i) {
        const auto context = PrepareSimpleSegment(
            *service_, "segment_" + std::to_string(i),
            kBaseAddr + static_cast<size_t>(i) * kSegmentSize, kSegmentSize);
        contexts.push_back(context);
    }

    // The client putting the object to segment_0
    auto client_id = generate_uuid();
    std::string key1 = "test_key_1";
    uint64_t value_length = 6 * 1024 * 1024;  // 6MB
    uint64_t slice_length = value_length;
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_0";
    auto put_start_result = service_->PutStart(
        client_id, key1, TenantId::Default(), slice_length, config);
    EXPECT_TRUE(put_start_result.has_value());
    auto put_end_result = service_->PutEnd(client_id, key1, TenantId::Default(),
                                           ReplicaType::MEMORY);
    EXPECT_TRUE(put_end_result.has_value());

    // Copy key1 to "segment_1" and "segment_2"
    auto copy_result = service_->CreateCopyTask(key1, TenantId::Default(),
                                                {"segment_1", "segment_2"});
    EXPECT_TRUE(copy_result.has_value());

    // verify the copy task is created and assigned to the client who executed
    // the copy
    auto task = service_->QueryTask(copy_result.value());
    EXPECT_TRUE(task.has_value());
    EXPECT_EQ(TaskType::REPLICA_COPY, task.value().type);
    EXPECT_EQ(contexts[0].client_id, task.value().assigned_client);

    // Copy with empty targets should fail
    auto copy_result1 = service_->CreateCopyTask(key1, TenantId::Default(), {});
    EXPECT_FALSE(copy_result1.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, copy_result1.error());

    // Copy not exist key should fail
    auto copy_result2 = service_->CreateCopyTask(
        "not_exist_key", TenantId::Default(), {"segment_1"});
    EXPECT_FALSE(copy_result2.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, copy_result2.error());

    // Copy to segment that not mounted should fail
    auto copy_result3 = service_->CreateCopyTask(key1, TenantId::Default(),
                                                 {"not_mounted_segment"});
    EXPECT_FALSE(copy_result3.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, copy_result3.error());
}

TEST_F(MasterServiceTest, CreateMoveTaskTest) {
    // Reset storage space metrics.
    MasterMetricManager::instance().reset_allocated_mem_size();
    MasterMetricManager::instance().reset_total_mem_capacity();

    // Create MasterService
    std::unique_ptr<MasterService> service_(new MasterService());

    // Mount 3 segments.
    constexpr size_t kReplicaCnt = 3;
    constexpr size_t kBaseAddr = 0x300000000;
    constexpr size_t kSegmentSize = 1024 * 1024 * 16;  // 16MB
    std::vector<MountedSegmentContext> contexts;
    contexts.reserve(kReplicaCnt);
    for (size_t i = 0; i < kReplicaCnt; ++i) {
        const auto context = PrepareSimpleSegment(
            *service_, "segment_" + std::to_string(i),
            kBaseAddr + static_cast<size_t>(i) * kSegmentSize, kSegmentSize);
        contexts.push_back(context);
    }

    // The client putting the object to segment_0
    auto client_id = generate_uuid();
    std::string key1 = "test_key_1";
    uint64_t value_length = 6 * 1024 * 1024;  // 6MB
    uint64_t slice_length = value_length;
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_0";
    auto put_start_result = service_->PutStart(
        client_id, key1, TenantId::Default(), slice_length, config);
    EXPECT_TRUE(put_start_result.has_value());
    auto put_end_result = service_->PutEnd(client_id, key1, TenantId::Default(),
                                           ReplicaType::MEMORY);
    EXPECT_TRUE(put_end_result.has_value());

    // Move key1 from "segment_0" to "segment_1"
    auto move_result = service_->CreateMoveTask(key1, TenantId::Default(),
                                                "segment_0", "segment_1");
    EXPECT_TRUE(move_result.has_value());

    // Verify the move task is created and assigned to the client owning the
    // source segment
    auto task = service_->QueryTask(move_result.value());
    EXPECT_TRUE(task.has_value());
    EXPECT_EQ(TaskType::REPLICA_MOVE, task.value().type);
    EXPECT_EQ(contexts[0].client_id, task.value().assigned_client);

    // Move non-existent key should fail
    auto move_result1 = service_->CreateMoveTask(
        "not_exist_key", TenantId::Default(), "segment_0", "segment_1");
    EXPECT_FALSE(move_result1.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, move_result1.error());

    // Move to segment that is same as source should fail
    auto move_result_same = service_->CreateMoveTask(key1, TenantId::Default(),
                                                     "segment_1", "segment_1");
    EXPECT_FALSE(move_result_same.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, move_result_same.error());

    // Move to segment that is not mounted should fail
    auto move_result2 = service_->CreateMoveTask(
        key1, TenantId::Default(), "segment_0", "not_mounted_segment");
    EXPECT_FALSE(move_result2.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, move_result2.error());

    // Move from segment that does not have the replica should fail
    auto move_result3 = service_->CreateMoveTask(key1, TenantId::Default(),
                                                 "segment_2", "segment_1");
    EXPECT_FALSE(move_result3.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, move_result3.error());

    // Move from segment that is not mounted should fail
    auto move_result4 = service_->CreateMoveTask(
        key1, TenantId::Default(), "not_mounted_segment", "segment_1");
    EXPECT_FALSE(move_result4.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, move_result4.error());
}

TEST_F(MasterServiceTest, QueryTaskTest) {
    // Reset storage space metrics.
    MasterMetricManager::instance().reset_allocated_mem_size();
    MasterMetricManager::instance().reset_total_mem_capacity();

    // Create MasterService
    std::unique_ptr<MasterService> service_(new MasterService());

    // Mount 3 segments.
    constexpr size_t kReplicaCnt = 3;
    constexpr size_t kBaseAddr = 0x300000000;
    constexpr size_t kSegmentSize = 1024 * 1024 * 16;  // 16MB
    std::vector<MountedSegmentContext> contexts;
    contexts.reserve(kReplicaCnt);
    for (size_t i = 0; i < kReplicaCnt; ++i) {
        const auto context = PrepareSimpleSegment(
            *service_, "segment_" + std::to_string(i),
            kBaseAddr + static_cast<size_t>(i) * kSegmentSize, kSegmentSize);
        contexts.push_back(context);
    }

    // The client putting the object to segment_0
    auto client_id = generate_uuid();
    std::string key1 = "test_key_1";
    uint64_t value_length = 6 * 1024 * 1024;  // 6MB
    uint64_t slice_length = value_length;
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_0";
    auto put_start_result = service_->PutStart(
        client_id, key1, TenantId::Default(), slice_length, config);
    EXPECT_TRUE(put_start_result.has_value());
    auto put_end_result = service_->PutEnd(client_id, key1, TenantId::Default(),
                                           ReplicaType::MEMORY);
    EXPECT_TRUE(put_end_result.has_value());

    // Move key1 from "segment_0" to "segment_1"
    auto move_result = service_->CreateMoveTask(key1, TenantId::Default(),
                                                "segment_0", "segment_1");
    EXPECT_TRUE(move_result.has_value());

    // Query non-existent task should fail
    auto query_result = service_->QueryTask(UUID{0, 0});
    EXPECT_FALSE(query_result.has_value());
    EXPECT_EQ(ErrorCode::TASK_NOT_FOUND, query_result.error());

    // Query the move task
    auto query_result_move = service_->QueryTask(move_result.value());
    EXPECT_TRUE(query_result_move.has_value());
    EXPECT_EQ(TaskType::REPLICA_MOVE, query_result_move.value().type);
    EXPECT_EQ(contexts[0].client_id, query_result_move.value().assigned_client);
}

TEST_F(MasterServiceTest, FetchTasksEmptyWhenNoTasks) {
    std::unique_ptr<MasterService> service_(new MasterService());
    const auto ctx0 = PrepareSimpleSegment(*service_, "segment_0", 0x300000000,
                                           kDefaultSegmentSize);

    auto fetch = service_->FetchTasks(ctx0.client_id, /*batch_size=*/16);
    ASSERT_TRUE(fetch.has_value());
    EXPECT_TRUE(fetch->empty());
}

TEST_F(MasterServiceTest, FetchTasksReturnsAssignedTasksOnlyAndDrainsQueue) {
    std::unique_ptr<MasterService> service_(new MasterService());
    const auto ctx0 = PrepareSimpleSegment(*service_, "segment_0", 0x300000000,
                                           kDefaultSegmentSize);
    const auto ctx1 = PrepareSimpleSegment(*service_, "segment_1", 0x400000000,
                                           kDefaultSegmentSize);
    // Put an object with its (only) replica on segment_0 so Copy/Move
    // assignment is deterministic.
    const UUID put_client_id = generate_uuid();
    const std::string key = "fetch_tasks_key_0";

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_0";

    ASSERT_TRUE(service_
                    ->PutStart(put_client_id, key, TenantId::Default(),
                               /*slice_length=*/1024, config)
                    .has_value());
    ASSERT_TRUE(service_
                    ->PutEnd(put_client_id, key, TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());

    // Create two tasks; both should be assigned to the client owning source
    // segment_0.
    auto copy_task_id =
        service_->CreateCopyTask(key, TenantId::Default(), {"segment_1"});
    ASSERT_TRUE(copy_task_id.has_value());

    auto move_task_id = service_->CreateMoveTask(key, TenantId::Default(),
                                                 "segment_0", "segment_1");
    ASSERT_TRUE(move_task_id.has_value());

    // Fetch from client_0 should get both tasks (order not guaranteed).
    auto fetch0 = service_->FetchTasks(ctx0.client_id, /*batch_size=*/16);
    ASSERT_TRUE(fetch0.has_value());
    ASSERT_EQ(fetch0->size(), 2u);

    std::vector<UUID> fetched_ids;
    fetched_ids.reserve(fetch0->size());
    for (const auto& a : *fetch0) {
        fetched_ids.push_back(
            a.id);  // TaskAssignment is expected to carry id/type/payload
    }

    EXPECT_NE(
        std::find(fetched_ids.begin(), fetched_ids.end(), copy_task_id.value()),
        fetched_ids.end());
    EXPECT_NE(
        std::find(fetched_ids.begin(), fetched_ids.end(), move_task_id.value()),
        fetched_ids.end());

    // Fetch from client_1 should return empty (no tasks assigned to it).
    auto fetch1 = service_->FetchTasks(ctx1.client_id, /*batch_size=*/16);
    ASSERT_TRUE(fetch1.has_value());
    EXPECT_TRUE(fetch1->empty());

    // Fetch again from client_0 should be empty if pop_tasks drains pending
    // queue.
    auto fetch0_again = service_->FetchTasks(ctx0.client_id, /*batch_size=*/16);
    ASSERT_TRUE(fetch0_again.has_value());
    EXPECT_TRUE(fetch0_again->empty());
}

TEST_F(MasterServiceTest, TenantTasksCarryTenantInPayload) {
    const TenantId tenant_id("tenant_for_async_task");
    auto service = std::make_unique<MasterService>(
        MakeStrictTenantConfig({tenant_id.value()}));
    const auto ctx0 = PrepareSimpleSegment(*service, "segment_0", 0x300000000,
                                           kDefaultSegmentSize);
    [[maybe_unused]] const auto ctx1 = PrepareSimpleSegment(
        *service, "segment_1", 0x400000000, kDefaultSegmentSize);

    const UUID put_client_id = generate_uuid();
    const std::string key = "tenant_task_key";

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_0";

    ASSERT_TRUE(service
                    ->PutStart(put_client_id, key, tenant_id,
                               /*slice_length=*/1024, config)
                    .has_value());
    ASSERT_TRUE(
        service->PutEnd(put_client_id, key, tenant_id, ReplicaType::MEMORY)
            .has_value());

    auto copy_task_id = service->CreateCopyTask(key, tenant_id, {"segment_1"});
    ASSERT_TRUE(copy_task_id.has_value());
    auto move_task_id =
        service->CreateMoveTask(key, tenant_id, "segment_0", "segment_1");
    ASSERT_TRUE(move_task_id.has_value());

    auto fetched = service->FetchTasks(ctx0.client_id, /*batch_size=*/16);
    ASSERT_TRUE(fetched.has_value());
    ASSERT_EQ(fetched->size(), 2u);

    bool saw_copy = false;
    bool saw_move = false;
    for (const auto& assignment : *fetched) {
        if (assignment.id == copy_task_id.value()) {
            ReplicaCopyPayload payload;
            struct_json::from_json(payload, assignment.payload);
            EXPECT_EQ(payload.tenant_id, tenant_id.value());
            EXPECT_EQ(payload.key, key);
            saw_copy = true;
        } else if (assignment.id == move_task_id.value()) {
            ReplicaMovePayload payload;
            struct_json::from_json(payload, assignment.payload);
            EXPECT_EQ(payload.tenant_id, tenant_id.value());
            EXPECT_EQ(payload.key, key);
            saw_move = true;
        }
    }
    EXPECT_TRUE(saw_copy);
    EXPECT_TRUE(saw_move);
}

TEST_F(MasterServiceTest, LegacyTaskPayloadDefaultsTenant) {
    ReplicaCopyPayload copy_payload;
    struct_json::from_json(
        copy_payload,
        R"({"key":"legacy_copy_key","source":"segment_0","targets":["segment_1"]})");
    EXPECT_EQ(copy_payload.tenant_id, TenantId::kDefaultValue);
    EXPECT_EQ(copy_payload.key, "legacy_copy_key");
    EXPECT_EQ(copy_payload.source, "segment_0");
    ASSERT_EQ(copy_payload.targets.size(), 1u);
    EXPECT_EQ(copy_payload.targets[0], "segment_1");

    ReplicaMovePayload move_payload;
    struct_json::from_json(
        move_payload,
        R"({"key":"legacy_move_key","source":"segment_0","target":"segment_1"})");
    EXPECT_EQ(move_payload.tenant_id, TenantId::kDefaultValue);
    EXPECT_EQ(move_payload.key, "legacy_move_key");
    EXPECT_EQ(move_payload.source, "segment_0");
    EXPECT_EQ(move_payload.target, "segment_1");
}

TEST_F(MasterServiceTest, FetchTasksRespectsBatchSize) {
    std::unique_ptr<MasterService> service_(new MasterService());

    const auto ctx0 = PrepareSimpleSegment(*service_, "segment_0", 0x300000000,
                                           kDefaultSegmentSize);
    [[maybe_unused]] const auto ctx1 = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);

    const UUID put_client_id = generate_uuid();
    const std::string key = "fetch_tasks_key_1";

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_0";

    ASSERT_TRUE(service_
                    ->PutStart(put_client_id, key, TenantId::Default(),
                               /*slice_length=*/1024, config)
                    .has_value());
    ASSERT_TRUE(service_
                    ->PutEnd(put_client_id, key, TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());

    auto t1 = service_->CreateCopyTask(key, TenantId::Default(), {"segment_1"});
    ASSERT_TRUE(t1.has_value());
    auto t2 = service_->CreateMoveTask(key, TenantId::Default(), "segment_0",
                                       "segment_1");
    ASSERT_TRUE(t2.has_value());

    auto fetch_first = service_->FetchTasks(ctx0.client_id, /*batch_size=*/1);
    ASSERT_TRUE(fetch_first.has_value());
    ASSERT_EQ(fetch_first->size(), 1u);

    auto fetch_second = service_->FetchTasks(ctx0.client_id, /*batch_size=*/1);
    ASSERT_TRUE(fetch_second.has_value());
    ASSERT_EQ(fetch_second->size(), 1u);

    // Combined should contain both task ids (order not guaranteed).
    std::vector<UUID> ids;
    ids.push_back(fetch_first->at(0).id);
    ids.push_back(fetch_second->at(0).id);

    EXPECT_NE(std::find(ids.begin(), ids.end(), t1.value()), ids.end());
    EXPECT_NE(std::find(ids.begin(), ids.end(), t2.value()), ids.end());

    auto fetch_third = service_->FetchTasks(ctx0.client_id, /*batch_size=*/1);
    ASSERT_TRUE(fetch_third.has_value());
    EXPECT_TRUE(fetch_third->empty());
}

TEST_F(MasterServiceTest, UpdateTaskSuccessFlow) {
    auto service_ = std::make_unique<MasterService>();

    const auto ctx0 = PrepareSimpleSegment(*service_, "segment_0", 0x300000000,
                                           kDefaultSegmentSize);
    [[maybe_unused]] const auto ctx1 = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);

    // Put an object with its (only) replica on segment_0 so task assignment is
    // deterministic.
    const UUID put_client_id = generate_uuid();
    const std::string key = "update_task_key_success";

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_0";

    ASSERT_TRUE(service_
                    ->PutStart(put_client_id, key, TenantId::Default(),
                               /*slice_length=*/1024, config)
                    .has_value());
    ASSERT_TRUE(service_
                    ->PutEnd(put_client_id, key, TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());

    // Create a task assigned to client owning segment_0.
    auto task_id_res =
        service_->CreateCopyTask(key, TenantId::Default(), {"segment_1"});
    ASSERT_TRUE(task_id_res.has_value());
    const UUID task_id = task_id_res.value();

    // Poll once so the task transitions to PROCESSING (typical semantics).
    auto fetched = service_->FetchTasks(ctx0.client_id, /*batch_size=*/16);
    ASSERT_TRUE(fetched.has_value());
    ASSERT_EQ(fetched->size(), 1u);
    EXPECT_EQ(fetched->at(0).id, task_id);

    // Update task to SUCCESS.
    TaskCompleteRequest req{};
    req.id = task_id;
    req.status = TaskStatus::SUCCESS;
    req.message = "done";

    auto update_res = service_->MarkTaskToComplete(ctx0.client_id, req);
    ASSERT_TRUE(update_res.has_value()) << "MarkTaskToComplete failed";

    // Verify task state via QueryTask.
    auto qt = service_->QueryTask(task_id);
    ASSERT_TRUE(qt.has_value());
    EXPECT_EQ(qt->id, task_id);
    EXPECT_EQ(qt->status, TaskStatus::SUCCESS);
    EXPECT_EQ(qt->assigned_client, ctx0.client_id);
    EXPECT_EQ(qt->message, "done");

    // Queue should be drained for that client.
    auto fetched_again =
        service_->FetchTasks(ctx0.client_id, /*batch_size=*/16);
    ASSERT_TRUE(fetched_again.has_value());
    EXPECT_TRUE(fetched_again->empty());
}

TEST_F(MasterServiceTest, UpdateTaskRejectsWrongClient) {
    auto service_ = std::make_unique<MasterService>();

    const auto ctx0 = PrepareSimpleSegment(*service_, "segment_0", 0x300000000,
                                           kDefaultSegmentSize);
    const auto ctx1 = PrepareSimpleSegment(*service_, "segment_1", 0x400000000,
                                           kDefaultSegmentSize);

    const UUID put_client_id = generate_uuid();
    const std::string key = "update_task_wrong_client";

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_0";

    ASSERT_TRUE(service_
                    ->PutStart(put_client_id, key, TenantId::Default(),
                               /*slice_length=*/1024, config)
                    .has_value());
    ASSERT_TRUE(service_
                    ->PutEnd(put_client_id, key, TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());

    auto task_id_res = service_->CreateMoveTask(key, TenantId::Default(),
                                                "segment_0", "segment_1");
    ASSERT_TRUE(task_id_res.has_value());
    const UUID task_id = task_id_res.value();

    // Poll by the correct client to take the task.
    auto fetched = service_->FetchTasks(ctx0.client_id, /*batch_size=*/16);
    ASSERT_TRUE(fetched.has_value());
    ASSERT_EQ(fetched->size(), 1u);
    EXPECT_EQ(fetched->at(0).id, task_id);

    // Try to update with a different client id, should fail.
    TaskCompleteRequest req{};
    req.id = task_id;
    req.status = TaskStatus::SUCCESS;
    req.message = "should_not_work";

    auto update_res = service_->MarkTaskToComplete(ctx1.client_id, req);
    ASSERT_FALSE(update_res.has_value());
    EXPECT_EQ(update_res.error(), ErrorCode::ILLEGAL_CLIENT);
}

TEST_F(MasterServiceTest, UpdateTaskNotFound) {
    auto service_ = std::make_unique<MasterService>();
    const auto ctx0 = PrepareSimpleSegment(*service_, "segment_0", 0x300000000,
                                           kDefaultSegmentSize);

    TaskCompleteRequest req{};
    req.id = generate_uuid();  // non-existent task id
    req.status = TaskStatus::FAILED;
    req.message = "not_found";

    auto update_res = service_->MarkTaskToComplete(ctx0.client_id, req);
    ASSERT_FALSE(update_res.has_value());
    EXPECT_EQ(update_res.error(), ErrorCode::TASK_NOT_FOUND);
}

TEST_F(MasterServiceTest,
       CreateDrainJobMarksSegmentDrainingAndSkipsAllocation) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    auto service_ = std::make_unique<MasterService>(service_config);

    const auto ctx0 = PrepareSimpleSegment(*service_, "segment_0", 0x300000000,
                                           kDefaultSegmentSize);
    [[maybe_unused]] const auto ctx1 = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);

    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.target_segments = {"segment_1"};
    request.max_concurrency = 1;

    auto job_id = service_->CreateDrainJob(request);
    ASSERT_TRUE(job_id.has_value());

    auto segment_status = service_->QuerySegmentStatus("segment_0");
    ASSERT_TRUE(segment_status.has_value());
    EXPECT_EQ(segment_status.value(), SegmentStatus::DRAINING);

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_0";

    auto put_result =
        service_->PutStart(ctx0.client_id, "drain_skip_allocation_key",
                           TenantId::Default(), 1024, config);
    ASSERT_TRUE(put_result.has_value());
    ASSERT_EQ(put_result->size(), 1u);
    EXPECT_EQ(put_result->front()
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "segment_1");
    ASSERT_TRUE(service_
                    ->PutEnd(ctx0.client_id, "drain_skip_allocation_key",
                             TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());
}

TEST_F(MasterServiceTest, DrainJobSchedulesMoveTaskAndConvergesToDrained) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    auto service_ = std::make_unique<MasterService>(service_config);

    const auto ctx0 = PrepareSimpleSegment(*service_, "segment_0", 0x300000000,
                                           kDefaultSegmentSize);
    [[maybe_unused]] const auto ctx1 = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);

    const UUID put_client_id = generate_uuid();
    const std::string key =
        PutObjectOnSegment(*service_, put_client_id, "segment_0");

    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.target_segments = {"segment_1"};
    request.max_concurrency = 1;

    auto job_id = service_->CreateDrainJob(request);
    ASSERT_TRUE(job_id.has_value());

    WaitUntil(
        [&] { return ExecutePendingMoveTasks(*service_, ctx0.client_id); });

    WaitUntil([&] {
        auto query = service_->QueryDrainJob(job_id.value());
        return query.has_value() && query->status == JobStatus::SUCCEEDED;
    });

    auto query = service_->QueryDrainJob(job_id.value());
    ASSERT_TRUE(query.has_value());
    EXPECT_EQ(query->status, JobStatus::SUCCEEDED);
    EXPECT_EQ(query->active_units, 0u);
    EXPECT_GE(query->succeeded_units, 1u);

    auto segment_status = service_->QuerySegmentStatus("segment_0");
    ASSERT_TRUE(segment_status.has_value());
    EXPECT_EQ(segment_status.value(), SegmentStatus::DRAINED);

    auto replicas = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(replicas.has_value());
    std::unordered_set<std::string> segment_names;
    for (const auto& replica : replicas->replicas) {
        segment_names.insert(replica.get_memory_descriptor()
                                 .buffer_descriptor.transport_endpoint_);
    }
    EXPECT_TRUE(segment_names.contains("segment_1"));
    EXPECT_FALSE(segment_names.contains("segment_0"));
}

TEST_F(MasterServiceTest, CancelDrainJobRestoresSegmentStatus) {
    auto service_ = std::make_unique<MasterService>();

    [[maybe_unused]] const auto ctx0 = PrepareSimpleSegment(
        *service_, "segment_0", 0x300000000, kDefaultSegmentSize);
    [[maybe_unused]] const auto ctx1 = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);

    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.target_segments = {"segment_1"};
    request.max_concurrency = 1;

    auto job_id = service_->CreateDrainJob(request);
    ASSERT_TRUE(job_id.has_value());

    auto draining_status = service_->QuerySegmentStatus("segment_0");
    ASSERT_TRUE(draining_status.has_value());
    EXPECT_EQ(draining_status.value(), SegmentStatus::DRAINING);

    auto cancel_result = service_->CancelDrainJob(job_id.value());
    ASSERT_TRUE(cancel_result.has_value());

    auto job = service_->QueryDrainJob(job_id.value());
    ASSERT_TRUE(job.has_value());
    EXPECT_EQ(job->status, JobStatus::CANCELED);

    auto restored_status = service_->QuerySegmentStatus("segment_0");
    ASSERT_TRUE(restored_status.has_value());
    EXPECT_EQ(restored_status.value(), SegmentStatus::OK);
}

TEST_F(MasterServiceTest, CancelDrainJobRejectsActiveMoveTasks) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    auto service_ = std::make_unique<MasterService>(service_config);

    const auto ctx0 = PrepareSimpleSegment(*service_, "segment_0", 0x300000000,
                                           kDefaultSegmentSize);
    [[maybe_unused]] const auto ctx1 = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);

    const UUID put_client_id = generate_uuid();
    PutObjectOnSegment(*service_, put_client_id, "segment_0");

    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.target_segments = {"segment_1"};
    request.max_concurrency = 1;

    auto job_id = service_->CreateDrainJob(request);
    ASSERT_TRUE(job_id.has_value());

    WaitUntil([&] {
        auto fetched = service_->FetchTasks(ctx0.client_id, /*batch_size=*/16);
        return fetched.has_value() && !fetched->empty();
    });

    auto cancel_result = service_->CancelDrainJob(job_id.value());
    ASSERT_FALSE(cancel_result.has_value());
    EXPECT_EQ(cancel_result.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST_F(MasterServiceTest, DrainJobFailsAfterRetryBudgetExhausted) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    auto service_ = std::make_unique<MasterService>(service_config);

    const auto ctx0 = PrepareSimpleSegment(*service_, "segment_0", 0x300000000,
                                           kDefaultSegmentSize);
    [[maybe_unused]] const auto ctx1 = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);

    const UUID put_client_id = generate_uuid();
    PutObjectOnSegment(*service_, put_client_id, "segment_0");

    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.target_segments = {"segment_1"};
    request.max_concurrency = 1;

    auto job_id = service_->CreateDrainJob(request);
    ASSERT_TRUE(job_id.has_value());

    for (int attempt = 0; attempt < 3; ++attempt) {
        WaitUntil(
            [&] { return FailPendingMoveTasks(*service_, ctx0.client_id); });
    }

    WaitUntil([&] {
        auto query = service_->QueryDrainJob(job_id.value());
        return query.has_value() && query->status == JobStatus::FAILED;
    });

    auto query = service_->QueryDrainJob(job_id.value());
    ASSERT_TRUE(query.has_value());
    EXPECT_EQ(query->status, JobStatus::FAILED);
    EXPECT_EQ(query->active_units, 0u);
    EXPECT_GE(query->failed_units, 3u);

    auto segment_status = service_->QuerySegmentStatus("segment_0");
    ASSERT_TRUE(segment_status.has_value());
    EXPECT_EQ(segment_status.value(), SegmentStatus::OK);
}

TEST_F(MasterServiceTest, ForceRemoveLeasedObject) {
    // Set a long lease TTL so objects will have active leases
    const uint64_t kv_lease_ttl = 10000;  // 10 seconds
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    // Put an object
    std::string key = "leased_key";
    uint64_t slice_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;
    auto put_start_result = service_->PutStart(
        client_id, key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    auto put_end_result = service_->PutEnd(client_id, key, TenantId::Default(),
                                           ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    // Verify object exists
    auto exist_result = service_->ExistKey(key, TenantId::Default());
    ASSERT_TRUE(exist_result.has_value());
    ASSERT_TRUE(exist_result.value());

    // Normal remove should fail because object has active lease
    auto remove_result_no_force =
        service_->Remove(key, TenantId::Default(), false);
    EXPECT_FALSE(remove_result_no_force.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_HAS_LEASE, remove_result_no_force.error());

    // Force remove should succeed even with active lease
    auto remove_result_force = service_->Remove(key, TenantId::Default(), true);
    EXPECT_TRUE(remove_result_force.has_value());

    // Verify object is removed
    auto get_result = service_->GetReplicaList(key, TenantId::Default());
    EXPECT_FALSE(get_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, get_result.error());
}

// Test force RemoveByRegex - should bypass lease check
TEST_F(MasterServiceTest, ForceRemoveByRegexLeasedObjects) {
    // Set a long lease TTL so objects will have active leases
    const uint64_t kv_lease_ttl = 10000;  // 10 seconds
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    // Put 5 objects and grant them active leases by reading
    for (int i = 0; i < 5; ++i) {
        std::string key = "force_regex_key_" + std::to_string(i);
        uint64_t slice_length = 1024;
        ReplicateConfig config;
        config.replica_num = 1;
        auto put_start_result = service_->PutStart(
            client_id, key, TenantId::Default(), slice_length, config);
        ASSERT_TRUE(put_start_result.has_value());
        auto put_end_result = service_->PutEnd(
            client_id, key, TenantId::Default(), ReplicaType::MEMORY);
        ASSERT_TRUE(put_end_result.has_value());
        // Grant lease by reading the object
        auto exist_result = service_->ExistKey(key, TenantId::Default());
        ASSERT_TRUE(exist_result.has_value());
        ASSERT_TRUE(exist_result.value());
    }

    // Normal RemoveByRegex should remove 0 because all objects have active
    // leases
    auto remove_result_no_force = service_->RemoveByRegex(
        "^force_regex_key_", TenantId::Default(), false);
    ASSERT_TRUE(remove_result_no_force.has_value());
    EXPECT_EQ(0, remove_result_no_force.value());

    // All objects should still exist
    for (int i = 0; i < 5; ++i) {
        std::string key = "force_regex_key_" + std::to_string(i);
        auto exist_result = service_->ExistKey(key, TenantId::Default());
        ASSERT_TRUE(exist_result.has_value());
        ASSERT_TRUE(exist_result.value());
    }

    // Force RemoveByRegex should remove all 5 objects
    auto remove_result_force =
        service_->RemoveByRegex("^force_regex_key_", TenantId::Default(), true);
    ASSERT_TRUE(remove_result_force.has_value());
    EXPECT_EQ(5, remove_result_force.value());

    // All objects should be removed
    for (int i = 0; i < 5; ++i) {
        std::string key = "force_regex_key_" + std::to_string(i);
        auto exist_result = service_->ExistKey(key, TenantId::Default());
        ASSERT_TRUE(exist_result.has_value());
        ASSERT_FALSE(exist_result.value());
    }
}

// Test force RemoveAll - should bypass lease check
TEST_F(MasterServiceTest, ForceRemoveAllLeasedObjects) {
    // Set a long lease TTL so objects will have active leases
    const uint64_t kv_lease_ttl = 10000;  // 10 seconds
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    // Put 10 objects and grant them active leases by reading
    for (int i = 0; i < 10; ++i) {
        std::string key = "force_all_key_" + std::to_string(i);
        uint64_t slice_length = 1024;
        ReplicateConfig config;
        config.replica_num = 1;
        auto put_start_result = service_->PutStart(
            client_id, key, TenantId::Default(), slice_length, config);
        ASSERT_TRUE(put_start_result.has_value());
        auto put_end_result = service_->PutEnd(
            client_id, key, TenantId::Default(), ReplicaType::MEMORY);
        ASSERT_TRUE(put_end_result.has_value());
        // Grant lease by reading the object
        auto exist_result = service_->ExistKey(key, TenantId::Default());
        ASSERT_TRUE(exist_result.has_value());
        ASSERT_TRUE(exist_result.value());
    }

    // Normal RemoveAll should remove 0 because all objects have active leases
    EXPECT_EQ(0, service_->RemoveAll(false));

    // All objects should still exist
    for (int i = 0; i < 10; ++i) {
        std::string key = "force_all_key_" + std::to_string(i);
        auto exist_result = service_->ExistKey(key, TenantId::Default());
        ASSERT_TRUE(exist_result.has_value());
        ASSERT_TRUE(exist_result.value());
    }

    // Force RemoveAll should remove all 10 objects
    EXPECT_EQ(10, service_->RemoveAll(true));

    // All objects should be removed
    for (int i = 0; i < 10; ++i) {
        std::string key = "force_all_key_" + std::to_string(i);
        auto exist_result = service_->ExistKey(key, TenantId::Default());
        ASSERT_TRUE(exist_result.has_value());
        ASSERT_FALSE(exist_result.value());
    }
}
// ===================== Upsert Tests =====================

TEST_F(MasterServiceTest, UpsertSameSize) {
    // Case B: key exists with same size — in-place update
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    std::string key = "upsert_same_size";
    uint64_t slice_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;

    // First: PutStart + PutEnd to create the object
    auto put_result = service_->PutStart(client_id, key, TenantId::Default(),
                                         slice_length, config);
    ASSERT_TRUE(put_result.has_value());
    auto original_replicas = put_result.value();
    auto put_end = service_->PutEnd(client_id, key, TenantId::Default(),
                                    ReplicaType::MEMORY);
    ASSERT_TRUE(put_end.has_value());

    // UpsertStart with same size — should reuse buffers
    const UUID new_client_id = generate_uuid();
    auto upsert_result = service_->UpsertStart(
        new_client_id, key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(upsert_result.has_value());
    auto upsert_replicas = upsert_result.value();
    EXPECT_EQ(1, upsert_replicas.size());
    EXPECT_EQ(ReplicaStatus::PROCESSING, upsert_replicas[0].status);

    // Verify same buffer address (in-place reuse)
    EXPECT_EQ(original_replicas[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_,
              upsert_replicas[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_);

    // UpsertEnd with the new client_id
    auto end_result = service_->UpsertEnd(
        new_client_id, key, TenantId::Default(), ReplicaType::MEMORY);
    ASSERT_TRUE(end_result.has_value());

    // Verify replica is COMPLETE again
    auto final_result = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(final_result.has_value());
    EXPECT_EQ(ReplicaStatus::COMPLETE, final_result.value().replicas[0].status);
}

TEST_F(MasterServiceTest, UpsertDifferentSize) {
    // Case C: key exists with different size — delete and reallocate
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    std::string key = "upsert_diff_size";
    uint64_t original_size = 1024;
    uint64_t new_size = 2048;
    ReplicateConfig config;
    config.replica_num = 1;

    // Create object with original_size
    auto put_result = service_->PutStart(client_id, key, TenantId::Default(),
                                         original_size, config);
    ASSERT_TRUE(put_result.has_value());
    auto original_replicas = put_result.value();
    auto put_end = service_->PutEnd(client_id, key, TenantId::Default(),
                                    ReplicaType::MEMORY);
    ASSERT_TRUE(put_end.has_value());

    // UpsertStart with different size
    auto upsert_result = service_->UpsertStart(
        client_id, key, TenantId::Default(), new_size, config);
    ASSERT_TRUE(upsert_result.has_value());
    auto new_replicas = upsert_result.value();
    EXPECT_EQ(1, new_replicas.size());
    EXPECT_EQ(ReplicaStatus::PROCESSING, new_replicas[0].status);

    // Buffer address should be different (reallocated)
    EXPECT_NE(original_replicas[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_,
              new_replicas[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_);

    // UpsertEnd
    auto end_result = service_->UpsertEnd(client_id, key, TenantId::Default(),
                                          ReplicaType::MEMORY);
    ASSERT_TRUE(end_result.has_value());

    // Verify the object is complete
    auto final_result = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(final_result.has_value());
    EXPECT_EQ(ReplicaStatus::COMPLETE, final_result.value().replicas[0].status);
}

TEST_F(MasterServiceTest, UpsertConflictReplicationTask) {
    // Upsert should fail if Copy is in progress
    const uint64_t kv_lease_ttl = 50;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));

    [[maybe_unused]] const auto ctx1 =
        PrepareSimpleSegment(*service_, "segment_1");
    [[maybe_unused]] const auto ctx2 =
        PrepareSimpleSegment(*service_, "segment_2");
    UUID client_id = generate_uuid();

    std::string key = "upsert_conflict_copy";
    uint64_t slice_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_1";

    // Create object
    auto put_result = service_->PutStart(client_id, key, TenantId::Default(),
                                         slice_length, config);
    ASSERT_TRUE(put_result.has_value());
    auto put_end = service_->PutEnd(client_id, key, TenantId::Default(),
                                    ReplicaType::MEMORY);
    ASSERT_TRUE(put_end.has_value());

    // Start a Copy
    auto copy_result = service_->CopyStart(client_id, key, TenantId::Default(),
                                           "segment_1", {"segment_2"});
    ASSERT_TRUE(copy_result.has_value());

    // UpsertStart should fail with OBJECT_HAS_REPLICATION_TASK
    auto upsert_result = service_->UpsertStart(
        client_id, key, TenantId::Default(), slice_length, config);
    EXPECT_FALSE(upsert_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_HAS_REPLICATION_TASK, upsert_result.error());
}

TEST_F(MasterServiceTest, BatchUpsertStart) {
    // Test batch upsert with a mix of new and existing keys
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    ReplicateConfig config;
    config.replica_num = 1;

    // Create key_1 with size 1024
    auto put_result = service_->PutStart(client_id, "key_1",
                                         TenantId::Default(), 1024, config);
    ASSERT_TRUE(put_result.has_value());
    auto put_end = service_->PutEnd(client_id, "key_1", TenantId::Default(),
                                    ReplicaType::MEMORY);
    ASSERT_TRUE(put_end.has_value());

    // BatchUpsertStart: key_1 (same size), key_2 (new)
    std::vector<std::string> keys = {"key_1", "key_2"};
    std::vector<uint64_t> slice_lengths = {1024, 2048};

    auto results = service_->BatchUpsertStart(
        client_id, keys, TenantId::Default(), slice_lengths, config);
    ASSERT_EQ(2, results.size());
    EXPECT_TRUE(results[0].has_value());  // key_1: Case B (in-place)
    EXPECT_TRUE(results[1].has_value());  // key_2: Case A (new)

    // Complete both
    auto end_results = service_->BatchUpsertEnd(
        client_id, MakeObjectMetas(keys), TenantId::Default());
    ASSERT_EQ(2, end_results.size());
    EXPECT_TRUE(end_results[0].has_value());
    EXPECT_TRUE(end_results[1].has_value());
}

// ===================== Hard Pin Tests =====================

TEST_F(MasterServiceTest, HardPinObjectNotEvicted) {
    // Hard-pinned objects must survive eviction under memory pressure,
    // even after lease expires and all non-pinned objects are gone.
    const uint64_t kv_lease_ttl = 200;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    const UUID client_id = generate_uuid();

    constexpr size_t buffer = 0x300000000;
    constexpr size_t segment_size = 1024 * 1024 * 16;
    constexpr size_t value_size = 1024 * 1024;
    [[maybe_unused]] const auto context =
        PrepareSimpleSegment(*service_, "test_segment", buffer, segment_size);

    // Put a hard-pinned object
    {
        ReplicateConfig config;
        config.replica_num = 1;
        config.with_hard_pin = true;
        auto result = service_->PutStart(
            client_id, "pinned_model", TenantId::Default(), value_size, config);
        ASSERT_TRUE(result.has_value());
        ASSERT_TRUE(service_
                        ->PutEnd(client_id, "pinned_model", TenantId::Default(),
                                 ReplicaType::MEMORY)
                        .has_value());
    }

    // Fill remaining space with normal objects to trigger eviction
    for (int i = 0; i < 20; i++) {
        std::string key = "filler_" + std::to_string(i);
        ReplicateConfig config;
        config.replica_num = 1;
        auto result = service_->PutStart(client_id, key, TenantId::Default(),
                                         value_size, config);
        if (result.has_value()) {
            service_->PutEnd(client_id, key, TenantId::Default(),
                             ReplicaType::MEMORY);
        }
    }

    // Wait for leases to expire and eviction to kick in
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl + 500));

    // Hard-pinned object must still be there
    auto get_result =
        service_->GetReplicaList("pinned_model", TenantId::Default());
    ASSERT_TRUE(get_result.has_value())
        << "Hard-pinned object was evicted, but it should never be";

    // Explicit Remove should still work on hard-pinned objects
    auto remove_result =
        service_->Remove("pinned_model", TenantId::Default(), /*force=*/true);
    ASSERT_TRUE(remove_result.has_value());
    auto exist_result = service_->ExistKey("pinned_model", TenantId::Default());
    ASSERT_TRUE(exist_result.has_value());
    ASSERT_FALSE(exist_result.value());

    service_->RemoveAll();
}

TEST_F(MasterServiceTest, HardPinWithSoftPinEvictionOrder) {
    // Verify eviction priority: non-pinned first, then soft-pinned,
    // and hard-pinned objects are never evicted even under extreme pressure.
    const uint64_t kv_lease_ttl = 200;
    const uint64_t kv_soft_pin_ttl = 10000;
    const bool allow_evict_soft_pinned_objects = true;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .set_default_kv_soft_pin_ttl(kv_soft_pin_ttl)
                              .set_allow_evict_soft_pinned_objects(
                                  allow_evict_soft_pinned_objects)
                              .set_eviction_ratio(0.5)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    const UUID client_id = generate_uuid();

    constexpr size_t buffer = 0x300000000;
    constexpr size_t segment_size = 1024 * 1024 * 16;
    constexpr size_t value_size = 1024 * 1024;
    [[maybe_unused]] const auto context =
        PrepareSimpleSegment(*service_, "test_segment", buffer, segment_size);

    // Put a hard-pinned object
    {
        ReplicateConfig config;
        config.replica_num = 1;
        config.with_hard_pin = true;
        ASSERT_TRUE(service_
                        ->PutStart(client_id, "hard_pinned",
                                   TenantId::Default(), value_size, config)
                        .has_value());
        ASSERT_TRUE(service_
                        ->PutEnd(client_id, "hard_pinned", TenantId::Default(),
                                 ReplicaType::MEMORY)
                        .has_value());
    }

    // Put a soft-pinned object
    {
        ReplicateConfig config;
        config.replica_num = 1;
        config.soft_pin_action = SoftPinAction::ENABLE;
        ASSERT_TRUE(service_
                        ->PutStart(client_id, "soft_pinned",
                                   TenantId::Default(), value_size, config)
                        .has_value());
        ASSERT_TRUE(service_
                        ->PutEnd(client_id, "soft_pinned", TenantId::Default(),
                                 ReplicaType::MEMORY)
                        .has_value());
    }

    // Fill the rest
    for (int i = 0; i < 20; i++) {
        std::string key = "normal_" + std::to_string(i);
        ReplicateConfig config;
        config.replica_num = 1;
        auto result = service_->PutStart(client_id, key, TenantId::Default(),
                                         value_size, config);
        if (result.has_value()) {
            service_->PutEnd(client_id, key, TenantId::Default(),
                             ReplicaType::MEMORY);
        }
    }

    // Let leases expire, trigger eviction
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl + 500));

    // Hard-pinned always survives
    ASSERT_TRUE(service_->GetReplicaList("hard_pinned", TenantId::Default())
                    .has_value())
        << "Hard-pinned object was evicted";

    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl));
    service_->RemoveAll();
}

TEST_F(MasterServiceTest, HardPinDefaultIsFalse) {
    // Objects created without with_hard_pin should not be hard-pinned
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(5000).build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    const UUID client_id = generate_uuid();

    constexpr size_t buffer = 0x300000000;
    constexpr size_t segment_size = 1024 * 1024 * 16;
    [[maybe_unused]] const auto context =
        PrepareSimpleSegment(*service_, "test_segment", buffer, segment_size);

    // Put without hard_pin (default)
    ReplicateConfig config;
    config.replica_num = 1;
    ASSERT_TRUE(service_
                    ->PutStart(client_id, "normal_key", TenantId::Default(),
                               1024, config)
                    .has_value());
    ASSERT_TRUE(service_
                    ->PutEnd(client_id, "normal_key", TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());

    // Put with hard_pin
    ReplicateConfig hp_config;
    hp_config.replica_num = 1;
    hp_config.with_hard_pin = true;
    ASSERT_TRUE(service_
                    ->PutStart(client_id, "hp_key", TenantId::Default(), 1024,
                               hp_config)
                    .has_value());
    ASSERT_TRUE(service_
                    ->PutEnd(client_id, "hp_key", TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());

    // Both should exist
    ASSERT_TRUE(service_->GetReplicaList("normal_key", TenantId::Default())
                    .has_value());
    ASSERT_TRUE(
        service_->GetReplicaList("hp_key", TenantId::Default()).has_value());

    service_->RemoveAll();
}

// ===================== Graceful Unmount Tests =====================

TEST_F(MasterServiceTest, GracefulUnmountSegment_SetsCorrectStatus) {
    std::unique_ptr<MasterService> service_(new MasterService());
    auto segment = MakeSegment("graceful_test_segment");
    UUID client_id = generate_uuid();

    // Mount segment
    ASSERT_TRUE(service_->MountSegment(segment, client_id).has_value());

    // Verify initial status
    auto status_before = service_->QuerySegmentStatus(segment.name);
    ASSERT_TRUE(status_before.has_value());
    EXPECT_EQ(status_before.value(), SegmentStatus::OK);

    // Graceful unmount with 1 second grace period
    auto graceful_result = service_->GracefulUnmountSegment(
        segment.id, client_id, /*grace_period_ms=*/1000);
    ASSERT_TRUE(graceful_result.has_value())
        << "Graceful unmount should succeed: "
        << toString(graceful_result.error());

    // Verify status is GRACEFULLY_UNMOUNTING
    auto status_after = service_->QuerySegmentStatus(segment.name);
    ASSERT_TRUE(status_after.has_value());
    EXPECT_EQ(status_after.value(), SegmentStatus::GRACEFULLY_UNMOUNTING);

    // Wait for timer to expire and clean up
    std::this_thread::sleep_for(std::chrono::milliseconds(1500));
}

TEST_F(MasterServiceTest, GracefulUnmountSegment_RejectWrongClient) {
    std::unique_ptr<MasterService> service_(new MasterService());
    auto segment = MakeSegment("graceful_owner_segment");
    UUID owner_client = generate_uuid();
    UUID wrong_client = generate_uuid();

    ASSERT_TRUE(service_->MountSegment(segment, owner_client).has_value());

    // Wrong client trying to graceful unmount should fail
    auto graceful_result = service_->GracefulUnmountSegment(
        segment.id, wrong_client, /*grace_period_ms=*/1000);
    ASSERT_FALSE(graceful_result.has_value());
    EXPECT_EQ(graceful_result.error(), ErrorCode::SEGMENT_NOT_FOUND);

    // Owner should still be able to unmount
    auto owner_result = service_->GracefulUnmountSegment(
        segment.id, owner_client, /*grace_period_ms=*/1000);
    EXPECT_TRUE(owner_result.has_value());

    std::this_thread::sleep_for(std::chrono::milliseconds(1500));
}

TEST_F(MasterServiceTest, GracefulUnmountSegment_Idempotent) {
    std::unique_ptr<MasterService> service_(new MasterService());
    auto segment = MakeSegment("graceful_idempotent_segment");
    UUID client_id = generate_uuid();

    ASSERT_TRUE(service_->MountSegment(segment, client_id).has_value());

    // First graceful unmount should succeed
    auto result1 = service_->GracefulUnmountSegment(segment.id, client_id,
                                                    /*grace_period_ms=*/1000);
    ASSERT_TRUE(result1.has_value());

    // Second graceful unmount on the same segment should also succeed
    // (idempotent)
    auto result2 = service_->GracefulUnmountSegment(segment.id, client_id,
                                                    /*grace_period_ms=*/1000);
    EXPECT_TRUE(result2.has_value()) << "Graceful unmount should be idempotent";

    std::this_thread::sleep_for(std::chrono::milliseconds(1500));
}

TEST_F(MasterServiceTest, GracefulUnmountSegment_TimerExpiresAndUnmounts) {
    std::unique_ptr<MasterService> service_(new MasterService());
    auto segment = MakeSegment("graceful_timer_segment");
    UUID client_id = generate_uuid();

    ASSERT_TRUE(service_->MountSegment(segment, client_id).has_value());

    // Graceful unmount with a short grace period (50ms)
    auto graceful_result = service_->GracefulUnmountSegment(
        segment.id, client_id, /*grace_period_ms=*/50);
    ASSERT_TRUE(graceful_result.has_value());

    // Immediately after graceful unmount, segment should still exist
    auto status_immediate = service_->QuerySegmentStatus(segment.name);
    ASSERT_TRUE(status_immediate.has_value());
    EXPECT_EQ(status_immediate.value(), SegmentStatus::GRACEFULLY_UNMOUNTING);

    // Wait for timer to expire and unmount (give some margin)
    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    // After timer expires, segment should be fully unmounted (UNDEFINED or
    // error)
    auto status_after = service_->QuerySegmentStatus(segment.name);
    // Segment may be UNDEFINED (not found) or return an error
    EXPECT_TRUE(!status_after.has_value() ||
                status_after.value() == SegmentStatus::UNDEFINED)
        << "Segment should be unmounted after timer expires, got status="
        << (status_after.has_value() ? static_cast<int>(status_after.value())
                                     : -1);
}

TEST_F(MasterServiceTest,
       GracefulUnmountSegment_QueryStatusByIdWithReusedName) {
    std::unique_ptr<MasterService> service_(new MasterService());
    auto old_segment = MakeSegment("graceful_reused_name_segment");
    auto new_segment = MakeSegment(old_segment.name, /*base=*/0x400000000);
    UUID client_id = generate_uuid();

    ASSERT_TRUE(service_->MountSegment(old_segment, client_id).has_value());
    ASSERT_TRUE(service_
                    ->GracefulUnmountSegment(old_segment.id, client_id,
                                             /*grace_period_ms=*/50)
                    .has_value());
    ASSERT_TRUE(service_->MountSegment(new_segment, client_id).has_value());

    auto old_status = service_->QuerySegmentStatusById(old_segment.id);
    ASSERT_TRUE(old_status.has_value());
    EXPECT_EQ(old_status.value(), SegmentStatus::GRACEFULLY_UNMOUNTING);

    auto new_status = service_->QuerySegmentStatusById(new_segment.id);
    ASSERT_TRUE(new_status.has_value());
    EXPECT_EQ(new_status.value(), SegmentStatus::OK);

    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    EXPECT_FALSE(service_->QuerySegmentStatusById(old_segment.id).has_value());
    ASSERT_TRUE(service_->QuerySegmentStatusById(new_segment.id).has_value());

    auto status_by_name = service_->QuerySegmentStatus(new_segment.name);
    ASSERT_TRUE(status_by_name.has_value());
    EXPECT_EQ(status_by_name.value(), SegmentStatus::OK);
}

TEST_F(MasterServiceTest, GracefulUnmountSegment_EarlierTimerPreemptsWait) {
    std::unique_ptr<MasterService> service_(new MasterService());
    auto long_segment = MakeSegment("graceful_long_timer_segment");
    auto short_segment =
        MakeSegment("graceful_short_timer_segment", /*base=*/0x400000000);
    UUID client_id = generate_uuid();

    ASSERT_TRUE(service_->MountSegment(long_segment, client_id).has_value());
    ASSERT_TRUE(service_->MountSegment(short_segment, client_id).has_value());

    ASSERT_TRUE(service_
                    ->GracefulUnmountSegment(long_segment.id, client_id,
                                             /*grace_period_ms=*/1000)
                    .has_value());
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    ASSERT_TRUE(service_
                    ->GracefulUnmountSegment(short_segment.id, client_id,
                                             /*grace_period_ms=*/50)
                    .has_value());

    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    auto short_status = service_->QuerySegmentStatus(short_segment.name);
    EXPECT_TRUE(!short_status.has_value() ||
                short_status.value() == SegmentStatus::UNDEFINED);

    auto long_status = service_->QuerySegmentStatus(long_segment.name);
    ASSERT_TRUE(long_status.has_value());
    EXPECT_EQ(long_status.value(), SegmentStatus::GRACEFULLY_UNMOUNTING);
}

TEST_F(MasterServiceTest, GracefulUnmountSegment_PreventAllocation) {
    std::unique_ptr<MasterService> service_(new MasterService());
    auto segment1 = MakeSegment("graceful_seg1");
    auto segment2 = MakeSegment("graceful_seg2", /*base=*/0x400000000);
    UUID client_id = generate_uuid();

    ASSERT_TRUE(service_->MountSegment(segment1, client_id).has_value());
    ASSERT_TRUE(service_->MountSegment(segment2, client_id).has_value());

    // Put an object on segment1
    std::string key = "test_key_prevent_alloc";
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = segment1.name;

    auto put_start =
        service_->PutStart(client_id, key, TenantId::Default(), 1024, config);
    ASSERT_TRUE(put_start.has_value());
    ASSERT_TRUE(
        service_
            ->PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());

    // Graceful unmount segment1
    ASSERT_TRUE(service_->GracefulUnmountSegment(segment1.id, client_id, 1000)
                    .has_value());

    // Segment1 status should be GRACEFULLY_UNMOUNTING
    auto status1 = service_->QuerySegmentStatus(segment1.name);
    ASSERT_TRUE(status1.has_value());
    EXPECT_EQ(status1.value(), SegmentStatus::GRACEFULLY_UNMOUNTING);

    // Existing replicas on the graceful segment should remain readable during
    // the grace window.
    auto existing_replicas = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(existing_replicas.has_value());
    ASSERT_EQ(existing_replicas->replicas.size(), 1u);
    EXPECT_EQ(existing_replicas->replicas[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              segment1.name);

    // Segment2 status should still be OK
    auto status2 = service_->QuerySegmentStatus(segment2.name);
    ASSERT_TRUE(status2.has_value());
    EXPECT_EQ(status2.value(), SegmentStatus::OK);

    // New put without preferred_segment should succeed on segment2
    std::string key2 = "test_key_after_graceful";
    ReplicateConfig config2;
    config2.replica_num = 1;

    auto put_start2 =
        service_->PutStart(client_id, key2, TenantId::Default(), 1024, config2);
    ASSERT_TRUE(put_start2.has_value());
    auto replicas = put_start2.value();
    ASSERT_EQ(replicas.size(), 1u);
    // Should be placed on segment2, not segment1
    EXPECT_EQ(replicas[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              segment2.name);

    std::this_thread::sleep_for(std::chrono::milliseconds(1500));
}

// The TTL refresh happens inside Ping, so a ping parked behind a writer of
// client_mutex_ lets the client expire while it is pinging every second.
TEST_F(MasterServiceTest, PingDoesNotWaitForClientMutexWriter) {
    MasterService service;
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service.ReMountSegment({}, client_id).has_value());

    std::unique_lock<std::shared_mutex> writer(ClientMutex(service));
    auto ping = std::async(std::launch::async,
                           [&] { return service.Ping(client_id); });
    const auto status = ping.wait_for(std::chrono::seconds(5));
    // Release before asserting so a parked ping can finish and the future's
    // destructor cannot hang the test binary.
    writer.unlock();
    ASSERT_EQ(std::future_status::ready, status)
        << "Ping waited for the client_mutex_ writer";
    auto result = ping.get();
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(ClientStatus::OK, result->client_status);

    // The contended answer is a stand-in: once the lock is free, a client the
    // master does not know is told to remount again.
    auto unknown = service.Ping(generate_uuid());
    ASSERT_TRUE(unknown.has_value());
    EXPECT_EQ(ClientStatus::NEED_REMOUNT, unknown->client_status);
}

// snapshot_mutex_ is held shared for the whole run of a mutation, including
// the full-store stale-handle sweep after a client expiry. A remount that
// waited for it with client_mutex_ held exclusively parked every Ping behind
// that sweep and expired the remaining clients.
TEST_F(MasterServiceTest, ReMountWaitsForMutationsWithoutHoldingClientMutex) {
    MasterService service;
    const UUID client_id = generate_uuid();

    std::shared_lock<std::shared_mutex> mutation(SnapshotMutex(service));
    auto remount = std::async(std::launch::async, [&] {
        return service.ReMountSegment({}, client_id);
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    const bool remount_waited = remount.wait_for(std::chrono::seconds(0)) !=
                                std::future_status::ready;

    // The remount briefly takes client_mutex_ between attempts; a reader
    // must get in within a few tries.
    bool client_mutex_free = false;
    for (int attempt = 0; attempt < 50 && !client_mutex_free; ++attempt) {
        if (ClientMutex(service).try_lock_shared()) {
            ClientMutex(service).unlock_shared();
            client_mutex_free = true;
        } else {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    }

    mutation.unlock();
    ASSERT_EQ(std::future_status::ready,
              remount.wait_for(std::chrono::seconds(5)));
    EXPECT_TRUE(remount_waited)
        << "ReMountSegment did not wait for the in-flight mutation";
    EXPECT_TRUE(client_mutex_free)
        << "ReMountSegment held client_mutex_ while waiting for "
           "snapshot_mutex_";
    EXPECT_TRUE(remount.get().has_value());
}

// -- memory eviction, shard by shard against a byte target -------------------

namespace {

constexpr size_t kEvictObjectSize = 64 * 1024;  // 256 fill a 16 MiB segment

// The eviction thread stays idle: no high watermark, and with eviction_ratio
// 0 an allocation failure does not start a task either. The tests drive the
// task themselves.
MasterServiceConfig IdleEvictionConfig() {
    MasterServiceConfig config;
    config.default_kv_lease_ttl = 0;
    config.eviction_high_watermark_ratio = 1.0;
    config.eviction_ratio = 0.0;
    return config;
}

// Puts objects of kEvictObjectSize until the segment is full.
size_t FillSegment(MasterService& service, const UUID& client_id,
                   const std::string& prefix,
                   SoftPinAction soft_pin = SoftPinAction::PRESERVE,
                   size_t limit = std::numeric_limits<size_t>::max()) {
    size_t count = 0;
    while (count < limit) {
        ReplicateConfig config;
        config.replica_num = 1;
        config.soft_pin_action = soft_pin;
        const std::string key = prefix + std::to_string(count);
        if (!service
                 .PutStart(client_id, key, TenantId::Default(),
                           kEvictObjectSize, config)
                 .has_value()) {
            break;
        }
        EXPECT_TRUE(service
                        .PutEnd(client_id, key, TenantId::Default(),
                                ReplicaType::MEMORY)
                        .has_value());
        ++count;
    }
    return count;
}

size_t CountPresent(MasterService& service, const std::string& prefix,
                    size_t count) {
    size_t present = 0;
    for (size_t i = 0; i < count; ++i) {
        present +=
            service
                .GetReplicaList(prefix + std::to_string(i), TenantId::Default())
                .has_value();
    }
    return present;
}

}  // namespace

// A task frees what it takes to reach its target ratio and stops there,
// whatever the leases are: here they all tie, as after a Simple HA promotion.
TEST_F(MasterServiceTest, MemoryEvictionStopsAtItsTarget) {
    auto service = std::make_unique<MasterService>(IdleEvictionConfig());
    const auto context = PrepareSimpleSegment(*service);
    const size_t objects = FillSegment(*service, context.client_id, "k");
    ASSERT_EQ(objects, kDefaultSegmentSize / kEvictObjectSize);

    const auto outcome = RunMemoryEvictionTask(*service, 0.7, 1024);
    EXPECT_TRUE(outcome.reached);
    EXPECT_LE(MemoryUsedRatio(*service), 0.7);
    // At most one object beyond the target.
    EXPECT_GE(MemoryUsedRatio(*service),
              0.7 - static_cast<double>(kEvictObjectSize) /
                        static_cast<double>(kDefaultSegmentSize));
    EXPECT_EQ(static_cast<size_t>(outcome.evicted_objects),
              objects - CountPresent(*service, "k", objects));
}

namespace {

// Puts objects of `size` until the segment is full; returns their keys, in
// put order (which is lease order: each PutEnd grants a 0 ms lease).
std::vector<std::string> FillSegmentWith(MasterService& service,
                                         const UUID& client_id, size_t size) {
    std::vector<std::string> keys;
    while (true) {
        ReplicateConfig config;
        config.replica_num = 1;
        std::string key = "k" + std::to_string(keys.size());
        if (!service.PutStart(client_id, key, TenantId::Default(), size, config)
                 .has_value()) {
            break;
        }
        EXPECT_TRUE(service
                        .PutEnd(client_id, key, TenantId::Default(),
                                ReplicaType::MEMORY)
                        .has_value());
        keys.push_back(std::move(key));
    }
    return keys;
}

}  // namespace

// Within a shard the oldest leases go first: every object a shard evicts was
// leased before every object it keeps.
TEST_F(MasterServiceTest, MemoryEvictionTakesTheOldestObjectsOfEachShard) {
    auto service = std::make_unique<MasterService>(IdleEvictionConfig());
    const auto context = PrepareSimpleSegment(*service);
    // 4 KiB objects: 4096 fill the segment, about 4 per shard.
    constexpr size_t kSmallObjectSize = 4 * 1024;
    const auto keys =
        FillSegmentWith(*service, context.client_id, kSmallObjectSize);
    ASSERT_EQ(keys.size(), kDefaultSegmentSize / kSmallObjectSize);

    const auto outcome = RunMemoryEvictionTask(*service, 0.5, 1024, 77);
    EXPECT_GT(outcome.evicted_objects, 0);
    EXPECT_LE(static_cast<size_t>(outcome.evicted_objects), keys.size() / 2);

    // Per shard: the newest evicted object and the oldest kept one, by put
    // order.
    std::map<size_t, std::pair<long, long>> by_shard;
    for (size_t i = 0; i < keys.size(); ++i) {
        auto& [newest_evicted, oldest_kept] =
            by_shard
                .try_emplace(MetadataShardIndex(*service, keys[i]), -1,
                             static_cast<long>(keys.size()))
                .first->second;
        if (service->GetReplicaList(keys[i], TenantId::Default()).has_value()) {
            oldest_kept = std::min(oldest_kept, static_cast<long>(i));
        } else {
            newest_evicted = std::max(newest_evicted, static_cast<long>(i));
        }
    }
    size_t out_of_order = 0;
    for (const auto& [shard, bounds] : by_shard) {
        out_of_order += bounds.first > bounds.second;
    }
    EXPECT_EQ(out_of_order, 0u)
        << out_of_order << " of " << by_shard.size()
        << " shards evicted an object newer than one they kept";
}

// A task is sized when it starts, as a share of the memory in use, and every
// shard frees that share of the memory it holds, wherever the pass reaches
// it. Before, a shard's quota was its share of what was left: the shards that
// ended a pass took up what the others had not freed and the writes made
// during the pass, and with the cursor back at its start after every task the
// same shards ended every pass, until they had nothing left to evict and
// every task rescanned the table 8 times.
TEST_F(MasterServiceTest, MemoryEvictionTakesTheSameShareOfEveryShard) {
    // Eviction by fraction (by lease, the default, takes the oldest objects
    // whatever their shard: MemoryEvictionByLeaseTest).
    auto config = IdleEvictionConfig();
    config.enable_global_lru_eviction = false;
    auto service = std::make_unique<MasterService>(config);
    const auto context = PrepareSimpleSegment(*service);
    // 4 KiB objects: 6 in each even shard, 2 in each odd one, which fills the
    // segment. Down to 0.5, every shard frees half of its memory: 3 objects
    // or 1, with no remainder.
    constexpr size_t kSmallObjectSize = 4 * 1024;
    const auto wanted = [](size_t shard) -> size_t {
        return shard % 2 == 0 ? 6 : 2;
    };
    std::vector<size_t> held(kMetadataShards, 0);
    std::vector<std::string> keys;
    for (size_t i = 0;
         keys.size() < kDefaultSegmentSize / kSmallObjectSize && i < 1'000'000;
         ++i) {
        std::string key = "k" + std::to_string(i);
        const size_t shard = MetadataShardIndex(*service, key);
        if (held[shard] == wanted(shard)) {
            continue;
        }
        ReplicateConfig config;
        config.replica_num = 1;
        ASSERT_TRUE(service
                        ->PutStart(context.client_id, key, TenantId::Default(),
                                   kSmallObjectSize, config)
                        .has_value());
        ASSERT_TRUE(service
                        ->PutEnd(context.client_id, key, TenantId::Default(),
                                 ReplicaType::MEMORY)
                        .has_value());
        ++held[shard];
        keys.push_back(std::move(key));
    }
    ASSERT_EQ(keys.size(), kDefaultSegmentSize / kSmallObjectSize);

    constexpr size_t kStart = 900;  // the pass wraps around
    const auto outcome = RunMemoryEvictionTask(*service, 0.5, 64, kStart);
    EXPECT_DOUBLE_EQ(outcome.evict_fraction, 0.5);
    EXPECT_TRUE(outcome.reached);
    EXPECT_EQ(outcome.shards, kMetadataShards);
    EXPECT_EQ(outcome.cursor, kStart);
    EXPECT_EQ(outcome.short_shards, 0);
    EXPECT_EQ(static_cast<size_t>(outcome.evicted_objects), keys.size() / 2);

    std::vector<size_t> evicted(kMetadataShards, 0);
    for (const auto& key : keys) {
        if (!service->GetReplicaList(key, TenantId::Default()).has_value()) {
            ++evicted[MetadataShardIndex(*service, key)];
        }
    }
    size_t wrong = 0;
    for (size_t shard = 0; shard < kMetadataShards && wrong < 5; ++shard) {
        if (evicted[shard] != wanted(shard) / 2) {
            ++wrong;
            ADD_FAILURE() << "shard " << shard << " (pass position "
                          << (shard + kMetadataShards - kStart) %
                                 kMetadataShards
                          << ") held " << held[shard] << ", evicted "
                          << evicted[shard] << ", expected "
                          << wanted(shard) / 2;
        }
    }
}

// Task after task, with writes spread over the shards as their keys hash,
// the shards stay even: none is drained or left to grow, wherever the passes
// start and end. Equal bytes from every shard would let the shards drift
// apart with the writes; with the cursor kept across tasks, the shards that
// end the pass would lose their quota to the overshoot of the others every
// task.
TEST_F(MasterServiceTest, MemoryEvictionKeepsTheShardsEven) {
    MasterServiceConfig config;
    config.default_kv_lease_ttl = 0;
    config.eviction_high_watermark_ratio = 0.8;
    config.eviction_ratio = 0.1;
    config.client_live_ttl_sec = 3600;  // the test does not ping
    auto service = std::make_unique<MasterService>(config);
    ASSERT_TRUE(PauseMemoryEviction(*service));
    // 256 MiB of 4 KiB objects, 64 a shard when full; a task frees about 6.4
    // objects a shard, so a shard's quota is not a whole number of objects.
    constexpr size_t kSegmentSize = 256 * 1024 * 1024;
    constexpr size_t kSmallObjectSize = 4 * 1024;
    const auto context = PrepareSimpleSegment(
        *service, "even_segment", kDefaultSegmentBase, kSegmentSize);
    size_t next_key = 0;
    const auto write_over_high_watermark = [&] {
        while (MemoryUsedRatio(*service) <= 0.8) {
            ReplicateConfig put_config;
            put_config.replica_num = 1;
            const std::string key = "k" + std::to_string(next_key++);
            ASSERT_TRUE(service
                            ->PutStart(context.client_id, key,
                                       TenantId::Default(), kSmallObjectSize,
                                       put_config)
                            .has_value());
            ASSERT_TRUE(service
                            ->PutEnd(context.client_id, key,
                                     TenantId::Default(), ReplicaType::MEMORY)
                            .has_value());
        }
    };
    constexpr int kTasks = 30;
    for (int task = 0; task < kTasks; ++task) {
        write_over_high_watermark();
        ASSERT_TRUE(RunEvictionThreadTask(*service)) << "task " << task;
        ASSERT_LE(MemoryUsedRatio(*service), 0.71) << "task " << task;
    }

    // Groups of 64 shards, against the mean. A pass ends a little short of
    // its last shards (the shards' overshoot, about 0.6 object of their 6.4,
    // uses up the target first), wherever it starts; a shard that skipped a
    // task holds 1/8 more until later tasks take it back. Shards skipped task
    // after task would hold 1/8 more for every task.
    const auto bytes = ShardMemoryBytes(*service);
    constexpr size_t kGroup = 64;
    const double mean = static_cast<double>(std::accumulate(
                            bytes.begin(), bytes.end(), uint64_t{0})) /
                        static_cast<double>(kMetadataShards / kGroup);
    double lowest = 1e9;
    double highest = 0;
    for (size_t group = 0; group < kMetadataShards / kGroup; ++group) {
        const double held = static_cast<double>(
            std::accumulate(bytes.begin() + group * kGroup,
                            bytes.begin() + (group + 1) * kGroup, uint64_t{0}));
        lowest = std::min(lowest, held / mean);
        highest = std::max(highest, held / mean);
    }
    RecordProperty("lowest_group", std::to_string(lowest));
    RecordProperty("highest_group", std::to_string(highest));
    EXPECT_GT(lowest, 0.75) << "highest " << highest;
    EXPECT_LT(highest, 1.5) << "lowest " << lowest;
}

// Each step processes at most the configured number of shards, and the task
// goes on from where its last step stopped.
TEST_F(MasterServiceTest, MemoryEvictionStepsAFewShardsAtATime) {
    // Eviction by fraction, which steps through the shards with a cursor.
    auto config = IdleEvictionConfig();
    config.enable_global_lru_eviction = false;
    auto service = std::make_unique<MasterService>(config);
    const auto context = PrepareSimpleSegment(*service);
    const size_t objects = FillSegment(*service, context.client_id, "k");

    // Down to 0.5, 128 of 256 objects: a shard frees half of its memory,
    // rounded up to an object, so more than 8 shards are needed.
    const auto outcome = RunMemoryEvictionTask(*service, 0.5, 8, 1000);
    EXPECT_TRUE(outcome.reached);
    EXPECT_GT(outcome.steps, 10u);
    EXPECT_EQ(outcome.max_shards_in_a_step, 8u);
    EXPECT_LE(MemoryUsedRatio(*service), 0.5);
    EXPECT_GT(CountPresent(*service, "k", objects), 0u);
}

// A task leaves soft-pinned objects alone; one that ignores soft pins takes
// them by their lease, like any other object.
TEST_F(MasterServiceTest, MemoryEvictionIgnoringSoftPinsGoesByLeaseAlone) {
    auto config = IdleEvictionConfig();
    config.allow_evict_soft_pinned_objects = true;
    auto service = std::make_unique<MasterService>(config);
    const auto context = PrepareSimpleSegment(*service);
    // The soft-pinned objects first: their leases are the oldest.
    const size_t pinned = FillSegment(*service, context.client_id, "pinned",
                                      SoftPinAction::ENABLE, 64);
    const size_t plain = FillSegment(*service, context.client_id, "plain");
    ASSERT_EQ(pinned, 64u);
    ASSERT_EQ(pinned + plain, kDefaultSegmentSize / kEvictObjectSize);

    auto outcome = RunMemoryEvictionTask(*service, 0.7, 1024);
    EXPECT_TRUE(outcome.reached);
    EXPECT_EQ(CountPresent(*service, "pinned", pinned), pinned);

    outcome = RunMemoryEvictionTask(*service, 0.4, 1024, 0, 0,
                                    /*ignore_soft_pins=*/true);
    EXPECT_GT(outcome.evicted_objects, 0);
    EXPECT_LT(CountPresent(*service, "pinned", pinned), pinned);
}

// The eviction thread ignores soft pins in a task that follows one which left
// memory over the high watermark, and starts that task at once rather than
// after the back-off.
TEST_F(MasterServiceTest,
       MemoryEvictionIgnoresSoftPinsAfterATaskLeftMemoryOverTheHighWatermark) {
    MasterServiceConfig config;
    config.default_kv_lease_ttl = 0;
    config.eviction_high_watermark_ratio = 0.5;
    config.eviction_ratio = 0.1;
    config.allow_evict_soft_pinned_objects = true;
    auto service = std::make_unique<MasterService>(config);
    const auto context = PrepareSimpleSegment(*service);
    // Only soft-pinned objects: the first task frees nothing.
    const size_t pinned = FillSegment(*service, context.client_id, "pinned",
                                      SoftPinAction::ENABLE, 192);
    ASSERT_EQ(pinned, 192u);

    const auto start = std::chrono::steady_clock::now();
    while (MemoryUsedRatio(*service) > 0.5 &&
           std::chrono::steady_clock::now() - start <
               std::chrono::seconds(10)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    EXPECT_LE(MemoryUsedRatio(*service), 0.5);
    EXPECT_LT(CountPresent(*service, "pinned", pinned), pinned);
    // The back-off is 1 s.
    EXPECT_LT(std::chrono::steady_clock::now() - start,
              std::chrono::milliseconds(900));
}

TEST_F(MasterServiceTest, MemoryEvictionKeepsSoftPinnedObjectsWhenNotAllowed) {
    auto config = IdleEvictionConfig();
    config.allow_evict_soft_pinned_objects = false;
    auto service = std::make_unique<MasterService>(config);
    const auto context = PrepareSimpleSegment(*service);
    const size_t pinned = FillSegment(*service, context.client_id, "pinned",
                                      SoftPinAction::ENABLE, 128);
    const size_t plain = FillSegment(*service, context.client_id, "plain");

    // Everything that can be evicted, through as many passes as it takes.
    EvictAllMemory(*service);
    EXPECT_EQ(CountPresent(*service, "plain", plain), 0u);
    EXPECT_EQ(CountPresent(*service, "pinned", pinned), pinned);
}

// Objects held only on disk hold no memory: they are neither part of the
// target nor evicted. (#2286 sized the target by every object, disk-only ones
// included, and over-evicted.)
TEST_F(MasterServiceTest, MemoryEvictionIgnoresDiskOnlyObjects) {
    auto config = IdleEvictionConfig();
    config.enable_offload = true;
    config.offload_on_evict = false;
    auto service = std::make_unique<MasterService>(config);
    const auto context = PrepareSimpleSegment(*service);
    ASSERT_TRUE(
        service->MountLocalDiskSegment(context.client_id, true).has_value());
    constexpr size_t kDiskOnly = 1024;
    for (size_t i = 0; i < kDiskOnly; ++i) {
        StorageObjectMetadata metadata;
        metadata.data_size = kEvictObjectSize;
        metadata.transport_endpoint = "disk-endpoint";
        OffloadTaskItem task{.tenant_id = TenantId::Default().value(),
                             .key = "disk" + std::to_string(i),
                             .size = static_cast<int64_t>(kEvictObjectSize)};
        ASSERT_TRUE(
            service->NotifyOffloadSuccess(context.client_id, {task}, {metadata})
                .has_value());
    }
    const size_t objects = FillSegment(*service, context.client_id, "k");
    // Each new object was queued for offload, which pins its memory replica.
    // Fail those offloads so the objects are plain memory objects.
    auto queued = service->OffloadObjectHeartbeat(context.client_id, true);
    ASSERT_TRUE(queued.has_value());
    std::vector<StorageObjectMetadata> failed(queued->size());
    for (auto& metadata : failed) {
        metadata.data_size = -1;
    }
    ASSERT_TRUE(
        service->NotifyOffloadSuccess(context.client_id, *queued, failed)
            .has_value());

    const auto outcome = RunMemoryEvictionTask(*service, 0.7, 1024);
    EXPECT_TRUE(outcome.reached);
    EXPECT_LE(static_cast<size_t>(outcome.evicted_objects),
              objects * 3 / 10 + 1);
    EXPECT_EQ(CountPresent(*service, "disk", kDiskOnly), kDiskOnly);
}

// Memory eviction walks the memory index of each object map, not the map:
// the disk-only objects are never visited. An object evicted down to its
// disk replica leaves the index, and so does one that is removed.
TEST_F(MasterServiceTest, MemoryEvictionWalksOnlyTheObjectsHoldingMemory) {
    auto config = IdleEvictionConfig();
    config.enable_offload = true;
    config.offload_on_evict = false;
    auto service = std::make_unique<MasterService>(config);
    const auto context = PrepareSimpleSegment(*service);
    ASSERT_TRUE(
        service->MountLocalDiskSegment(context.client_id, true).has_value());
    constexpr size_t kDiskOnly = 1024;
    for (size_t i = 0; i < kDiskOnly; ++i) {
        StorageObjectMetadata metadata;
        metadata.data_size = kEvictObjectSize;
        metadata.transport_endpoint = "disk-endpoint";
        OffloadTaskItem task{.tenant_id = TenantId::Default().value(),
                             .key = "disk" + std::to_string(i),
                             .size = static_cast<int64_t>(kEvictObjectSize)};
        ASSERT_TRUE(
            service->NotifyOffloadSuccess(context.client_id, {task}, {metadata})
                .has_value());
    }
    auto census = service->CheckMemoryIndexesForTesting();
    ASSERT_TRUE(census.has_value());
    EXPECT_EQ(census->entries, 0);

    const size_t objects = FillSegment(*service, context.client_id, "k");
    ASSERT_GT(objects, 0u);
    census = service->CheckMemoryIndexesForTesting();
    ASSERT_TRUE(census.has_value());
    EXPECT_EQ(census->entries, static_cast<long>(objects));
    EXPECT_EQ(census->holders, static_cast<long>(objects));

    // Every other offload succeeds: those objects keep their memory replica
    // and gain a disk one. The others fail, which unpins them as plain
    // memory objects.
    auto queued = service->OffloadObjectHeartbeat(context.client_id, true);
    ASSERT_TRUE(queued.has_value());
    std::vector<StorageObjectMetadata> results(queued->size());
    for (size_t i = 0; i < results.size(); ++i) {
        if (i % 2 == 0) {
            results[i].data_size = kEvictObjectSize;
            results[i].transport_endpoint = "disk-endpoint";
        } else {
            results[i].data_size = -1;
        }
    }
    ASSERT_TRUE(
        service->NotifyOffloadSuccess(context.client_id, *queued, results)
            .has_value());
    census = service->CheckMemoryIndexesForTesting();
    ASSERT_TRUE(census.has_value());
    EXPECT_EQ(census->entries, static_cast<long>(objects));

    const auto outcome = RunMemoryEvictionTask(*service, 0.7, 1024);
    EXPECT_TRUE(outcome.reached);
    EXPECT_GT(outcome.evicted_objects, 0);
    // Only memory objects were visited: the 1024 disk-only ones were not.
    EXPECT_GT(outcome.scanned, 0);
    EXPECT_LE(outcome.scanned, static_cast<long>(objects));
    EXPECT_EQ(outcome.index_dropped, 0);
    // The index is the objects still holding memory: the evicted ones left
    // it, whether they were erased or kept their disk replica.
    census = service->CheckMemoryIndexesForTesting();
    ASSERT_TRUE(census.has_value());
    EXPECT_EQ(census->entries, census->holders);
    EXPECT_EQ(census->holders,
              static_cast<long>(objects) - outcome.evicted_objects);
    EXPECT_EQ(CountPresent(*service, "disk", kDiskOnly), kDiskOnly);

    for (size_t i = 0; i < objects; i += 3) {
        service->Remove("k" + std::to_string(i), TenantId::Default());
    }
    census = service->CheckMemoryIndexesForTesting();
    ASSERT_TRUE(census.has_value());
    EXPECT_EQ(census->entries, census->holders);

    // The next task walks what is left in the index, and nothing else.
    const long left = census->entries;
    const auto again = RunMemoryEvictionTask(*service, 0.4, 1024);
    EXPECT_LE(again.scanned, left);
    census = service->CheckMemoryIndexesForTesting();
    ASSERT_TRUE(census.has_value());
    EXPECT_EQ(census->entries, census->holders);
}

// The memory list of each object map keeps its objects in the order they got
// their memory replica, oldest first, and leaves the hard-pinned ones out.
TEST_F(MasterServiceTest, MemoryListKeepsTheOrderObjectsGotMemoryIn) {
    auto config = IdleEvictionConfig();
    config.enable_global_lru_eviction = true;
    auto service = std::make_unique<MasterService>(config);
    const auto context = PrepareSimpleSegment(
        *service, "lru_segment", kDefaultSegmentBase, size_t{512} << 20);
    constexpr size_t kObjects = 4096;
    ASSERT_EQ(FillSegment(*service, context.client_id, "k",
                          SoftPinAction::PRESERVE, kObjects),
              kObjects);
    ReplicateConfig pinned;
    pinned.replica_num = 1;
    pinned.with_hard_pin = true;
    ASSERT_TRUE(service
                    ->PutStart(context.client_id, "pinned", TenantId::Default(),
                               kEvictObjectSize, pinned)
                    .has_value());
    ASSERT_TRUE(service
                    ->PutEnd(context.client_id, "pinned", TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());

    size_t listed = 0;
    std::set<std::string> seen;
    for (size_t i = 0; i < kObjects; ++i) {
        const std::string key = "k" + std::to_string(i);
        if (seen.contains(key)) continue;
        const auto keys =
            service->MemoryListKeysForTesting(key, TenantId::Default());
        ASSERT_TRUE(keys.has_value());
        long last = -1;
        for (const auto& listed_key : *keys) {
            ASSERT_EQ(listed_key[0], 'k') << listed_key;
            const long n = std::stol(listed_key.substr(1));
            EXPECT_GT(n, last) << "out of put order in the list of " << key;
            last = n;
            seen.insert(listed_key);
        }
        listed += keys->size();
    }
    EXPECT_EQ(listed, kObjects);
    const auto pinned_list =
        service->MemoryListKeysForTesting("pinned", TenantId::Default());
    ASSERT_TRUE(pinned_list.has_value());
    EXPECT_EQ(std::count(pinned_list->begin(), pinned_list->end(), "pinned"),
              0);
    const auto census = service->CheckMemoryIndexesForTesting();
    ASSERT_TRUE(census.has_value());
    EXPECT_EQ(census->entries, static_cast<long>(kObjects) + 1);
    // A put's lease is its first: PutEnd moves the object to the tail (it
    // is there already); the hard-pinned one is in no memory list.
    EXPECT_EQ(service->MemoryLruTouchesForTesting().touches, kObjects);
}

// A read whose lease moves into a later cell moves the object to the tail
// of its list; a read that leaves the lease where it was does not, and
// neither does any read with enable_global_lru_eviction off.
TEST_F(MasterServiceTest, ReadIntoALaterLeaseCellMovesTheObjectToTheTail) {
    for (const bool touch : {true, false}) {
        SCOPED_TRACE(touch ? "touch on" : "touch off");
        auto config = IdleEvictionConfig();
        config.enable_global_lru_eviction = touch;
        auto service = std::make_unique<MasterService>(config);
        const auto context = PrepareSimpleSegment(
            *service, "lru_segment", kDefaultSegmentBase, size_t{512} << 20);
        constexpr size_t kObjects = 4096;
        ASSERT_EQ(FillSegment(*service, context.client_id, "k",
                              SoftPinAction::PRESERVE, kObjects),
                  kObjects);
        // A list of at least three objects.
        std::vector<std::string> list;
        for (size_t i = 0; i < kObjects && list.size() < 3; ++i) {
            list = *service->MemoryListKeysForTesting("k" + std::to_string(i),
                                                      TenantId::Default());
        }
        ASSERT_GE(list.size(), 3u);
        const std::string head = list.front();
        const auto now = std::chrono::system_clock::now();
        const uint64_t touches_before =
            service->MemoryLruTouchesForTesting().touches;

        // A lease ahead of what a read grants: the read leaves it, and the
        // object, where they are.
        ASSERT_TRUE(service->SetReadLeaseForTesting(
            head, TenantId::Default(), now + std::chrono::hours(1)));
        ASSERT_TRUE(service->ExistKey(head, TenantId::Default()).value());
        EXPECT_EQ(service->MemoryListKeysForTesting(head, TenantId::Default())
                      ->front(),
                  head);

        // A lease a minute old: the read moves it into a later cell.
        ASSERT_TRUE(service->SetReadLeaseForTesting(
            head, TenantId::Default(), now - std::chrono::minutes(1)));
        ASSERT_TRUE(service->ExistKey(head, TenantId::Default()).value());
        const auto after =
            *service->MemoryListKeysForTesting(head, TenantId::Default());
        ASSERT_EQ(after.size(), list.size());
        if (touch) {
            EXPECT_EQ(after.back(), head);
            EXPECT_EQ(after.front(), list[1]);
            EXPECT_EQ(service->MemoryLruTouchesForTesting().touches,
                      touches_before + 1);
        } else {
            EXPECT_EQ(after, list);
            EXPECT_EQ(service->MemoryLruTouchesForTesting().touches, 0u);
        }

        // GetReplicaList grants the lease too.
        const std::string second = after.front();
        ASSERT_TRUE(service->SetReadLeaseForTesting(
            second, TenantId::Default(), now - std::chrono::minutes(1)));
        ASSERT_TRUE(
            service->GetReplicaList(second, TenantId::Default()).has_value());
        const auto last =
            *service->MemoryListKeysForTesting(head, TenantId::Default());
        EXPECT_EQ(last.back() == second, touch);
        const auto census = service->CheckMemoryIndexesForTesting();
        ASSERT_TRUE(census.has_value());
        EXPECT_EQ(census->entries, static_cast<long>(kObjects));
    }
}

// Reads on many threads move objects in the same lists at once; the lists
// stay consistent, and each object whose lease was old moves once.
TEST_F(MasterServiceTest, ConcurrentReadsMoveObjectsInTheListsConsistently) {
    auto config = IdleEvictionConfig();
    config.enable_global_lru_eviction = true;
    auto service = std::make_unique<MasterService>(config);
    const auto context = PrepareSimpleSegment(
        *service, "lru_segment", kDefaultSegmentBase, size_t{512} << 20);
    constexpr size_t kObjects = 4096;
    ASSERT_EQ(FillSegment(*service, context.client_id, "k",
                          SoftPinAction::PRESERVE, kObjects),
              kObjects);
    const auto old = std::chrono::system_clock::now() - std::chrono::minutes(1);
    std::vector<std::string> keys;
    for (size_t i = 0; i < kObjects; ++i) {
        keys.push_back("k" + std::to_string(i));
        ASSERT_TRUE(service->SetReadLeaseForTesting(keys.back(),
                                                    TenantId::Default(), old));
    }
    constexpr int kThreads = 8;
    std::vector<std::thread> readers;
    for (int t = 0; t < kThreads; ++t) {
        readers.emplace_back([&, t] {
            std::mt19937_64 rng(t);
            for (int round = 0; round < 4; ++round) {
                std::vector<std::string> batch;
                for (size_t i = 0; i < kObjects; ++i) {
                    batch.push_back(keys[rng() % kObjects]);
                    if (batch.size() == 256) {
                        if (rng() & 1) {
                            service->BatchExistKey(batch, TenantId::Default());
                        } else {
                            service->BatchGetReplicaList(batch,
                                                         TenantId::Default());
                        }
                        batch.clear();
                    }
                }
            }
        });
    }
    for (auto& reader : readers) reader.join();
    const auto census = service->CheckMemoryIndexesForTesting();
    ASSERT_TRUE(census.has_value());
    EXPECT_EQ(census->entries, static_cast<long>(kObjects));
    const auto touches = service->MemoryLruTouchesForTesting();
    // The puts' first leases, then every key read once at least (8 threads
    // draw 131072 keys of 4096: a key is missed with odds of about e^-32);
    // a key moves again only if the reads cross into another cell.
    EXPECT_GE(touches.touches, 2 * kObjects);
    EXPECT_LE(touches.touches, 3 * kObjects);
}

// A task that cannot reach its target ends, and the eviction thread waits
// before the next one instead of rescanning every shard every loop.
TEST_F(MasterServiceTest, MemoryEvictionBacksOffWhenNothingCanBeEvicted) {
    MasterServiceConfig config;
    config.default_kv_lease_ttl = 0;
    config.eviction_high_watermark_ratio = 0.5;
    config.eviction_ratio = 0.1;
    auto service = std::make_unique<MasterService>(config);
    const auto context = PrepareSimpleSegment(*service);
    // Hard-pinned: over the high watermark, and nothing can be evicted.
    constexpr size_t kObjects = 192;
    for (size_t i = 0; i < kObjects; ++i) {
        ReplicateConfig put_config;
        put_config.replica_num = 1;
        put_config.with_hard_pin = true;
        const std::string key = "k" + std::to_string(i);
        ASSERT_TRUE(service
                        ->PutStart(context.client_id, key, TenantId::Default(),
                                   kEvictObjectSize, put_config)
                        .has_value());
        ASSERT_TRUE(service
                        ->PutEnd(context.client_id, key, TenantId::Default(),
                                 ReplicaType::MEMORY)
                        .has_value());
    }
    ASSERT_GT(MemoryUsedRatio(*service), 0.5);

    auto& metrics = MasterMetricManager::instance();
    const int64_t attempts_before = metrics.get_mem_eviction_attempts();
    std::this_thread::sleep_for(std::chrono::milliseconds(2500));
    const int64_t tasks = metrics.get_mem_eviction_attempts() - attempts_before;
    // A task every loop (10 ms) would be about 250. Here: the first task,
    // the one right after it that ignores soft pins, then one a second.
    EXPECT_GE(tasks, 1);
    EXPECT_LE(tasks, 5);
    EXPECT_EQ(CountPresent(*service, "k", kObjects), kObjects);
}

// An allocation that fails below the low watermark still frees a batch.
TEST_F(MasterServiceTest, MemoryEvictionFreesABatchAfterAnAllocationFailure) {
    auto service = std::make_unique<MasterService>(IdleEvictionConfig());
    const auto context = PrepareSimpleSegment(*service);
    const size_t objects = FillSegment(*service, context.client_id, "k");

    // The target is already met; min_free_bytes is what an allocation
    // failure asks for (eviction_ratio of the capacity).
    const uint64_t batch = kDefaultSegmentSize / 10;
    const auto outcome = RunMemoryEvictionTask(*service, 1.0, 1024, 0, batch);
    EXPECT_TRUE(outcome.reached);
    EXPECT_GE(outcome.freed_bytes, batch);
    EXPECT_LT(outcome.freed_bytes, batch + 2 * kEvictObjectSize);
    EXPECT_EQ(objects - CountPresent(*service, "k", objects),
              static_cast<size_t>(outcome.evicted_objects));
}

// A memory eviction task of the eviction thread publishes its outcome: the
// tasks finished and those short of their target, and the usage ratios the
// last one started at, ended at and aimed for. Here an allocation failure
// starts it (no high watermark), and it frees eviction_ratio of the
// capacity.
TEST_F(MasterServiceTest, MemoryEvictionTaskPublishesItsOutcome) {
    MasterServiceConfig config;
    config.default_kv_lease_ttl = 0;
    config.eviction_high_watermark_ratio = 1.0;
    config.eviction_ratio = 0.1;
    auto service = std::make_unique<MasterService>(config);
    auto& metrics = MasterMetricManager::instance();
    const int64_t tasks_before = metrics.get_mem_evict_tasks();
    const int64_t short_before = metrics.get_mem_evict_tasks_short();
    const auto context = PrepareSimpleSegment(*service);
    // Up to the first allocation that fails.
    FillSegment(*service, context.client_id, "k");

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (metrics.get_mem_evict_tasks() == tasks_before &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_EQ(metrics.get_mem_evict_tasks(), tasks_before + 1);
    EXPECT_EQ(metrics.get_mem_evict_tasks_short(), short_before);
    // The low watermark: eviction_high_watermark_ratio - eviction_ratio.
    EXPECT_NEAR(metrics.get_mem_evict_last_task_target_ratio(), 0.9, 1e-9);
    EXPECT_GT(metrics.get_mem_evict_last_task_start_ratio(), 0.9);
    EXPECT_LE(metrics.get_mem_evict_last_task_end_ratio(), 0.9 + 1e-9);
}

// A key's last access is the end of its write until it is read, then its
// latest read: a read grants the lease for the lease TTL, and the end of a
// write sets it to then. An unset lease has no known last access.
TEST_F(MasterServiceTest, MemoryEvictionIdleTellsAReadFromTheWrite) {
    using std::chrono::milliseconds;
    using std::chrono::seconds;
    const std::chrono::system_clock::time_point put_start{seconds(100000)};
    const milliseconds ttl = seconds(10);
    const auto idle = [&](std::chrono::system_clock::time_point lease,
                          std::chrono::system_clock::time_point now) {
        return MemoryEvictionIdle(lease, put_start, ttl, now);
    };

    // Not read: the lease is the end of the write, 1 s after its start.
    EXPECT_EQ(idle(put_start + seconds(1), put_start + seconds(301)), 300u);
    // Read at put_start + 40 s: the lease ends a TTL later.
    EXPECT_EQ(idle(put_start + seconds(50), put_start + seconds(340)), 300u);
    // Read right after a write that took 2 s: still a read.
    EXPECT_EQ(idle(put_start + seconds(12), put_start + seconds(62)), 60u);
    // Whole seconds, rounded down.
    EXPECT_EQ(idle(put_start + seconds(1), put_start + milliseconds(61999)),
              60u);
    // A last access after `now` (a clock step) is not negative.
    EXPECT_EQ(idle(put_start + seconds(50), put_start + seconds(10)), 0u);
    // With a TTL of 0 a read and the write look the same.
    EXPECT_EQ(MemoryEvictionIdle(put_start + seconds(5), put_start,
                                 milliseconds(0), put_start + seconds(65)),
              60u);
    EXPECT_FALSE(idle({}, put_start + seconds(5)).has_value());
}

// Memory eviction records how long each key it evicts had been idle: per
// task, and in the master's metrics.
TEST_F(MasterServiceTest, MemoryEvictionRecordsHowLongEvictedKeysWereIdle) {
    using std::chrono::seconds;
    MasterServiceConfig config;
    config.eviction_high_watermark_ratio = 1.0;
    auto service = std::make_unique<MasterService>(config);
    const auto context = PrepareSimpleSegment(*service);
    for (const std::string key : {"written", "read", "restored"}) {
        ReplicateConfig put_config;
        put_config.replica_num = 1;
        ASSERT_TRUE(service
                        ->PutStart(context.client_id, key, TenantId::Default(),
                                   kEvictObjectSize, put_config)
                        .has_value());
        ASSERT_TRUE(service
                        ->PutEnd(context.client_id, key, TenantId::Default(),
                                 ReplicaType::MEMORY)
                        .has_value());
    }
    // Written 1000 s ago, and not read since: idle from the end of the
    // write. The default lease TTL is 10 s.
    const auto now = std::chrono::system_clock::now();
    const auto put_start = now - seconds(1000);
    SetReadLeaseForTest(*service, "written", put_start + seconds(1), put_start);
    // Last read 310 s ago.
    SetReadLeaseForTest(*service, "read", now - seconds(300), put_start);
    SetReadLeaseForTest(*service, "restored", {}, put_start);

    auto& metrics = MasterMetricManager::instance();
    const int64_t count_before = metrics.get_mem_evicted_key_idle_count();
    const int64_t no_record_before =
        metrics.get_mem_evicted_keys_no_access_record();

    const auto outcome = RunMemoryEvictionTask(*service, 0.0, kMetadataShards);
    EXPECT_EQ(outcome.evicted_objects, 3);
    EXPECT_EQ(outcome.idle_keys, 2);
    EXPECT_EQ(outcome.no_access_record, 1);
    // The task's clock reads a little after `now`.
    EXPECT_GE(outcome.idle_min_seconds, 310u);
    EXPECT_LE(outcome.idle_min_seconds, 312u);
    EXPECT_GE(outcome.idle_max_seconds, 999u);
    EXPECT_LE(outcome.idle_max_seconds, 1001u);
    EXPECT_EQ(outcome.idle_sum_seconds,
              outcome.idle_min_seconds + outcome.idle_max_seconds);

    EXPECT_EQ(metrics.get_mem_evicted_key_idle_count(), count_before + 2);
    EXPECT_EQ(metrics.get_mem_evicted_keys_no_access_record(),
              no_record_before + 1);
    // Other tests' evictions of the last minute may widen the range.
    const auto recent = metrics.get_mem_evicted_key_idle_recent_min_max();
    ASSERT_TRUE(recent.has_value());
    EXPECT_LE(recent->min, outcome.idle_min_seconds);
    EXPECT_GE(recent->max, outcome.idle_max_seconds);
}

class MemoryEvictionByLeaseTest : public MasterServiceTest {
   protected:
    static constexpr size_t kSmallObjectSize = 4 * 1024;

    MasterServiceConfig Config(bool by_lease) {
        MasterServiceConfig config = IdleEvictionConfig();
        config.enable_global_lru_eviction = by_lease;
        return config;
    }

    // Puts 4 KiB objects until the segment is full, and leases them 1 to
    // 60 minutes ago (in the middle of their minute), unevenly over the
    // shards, oldest first so each memory list is in lease order (as reads
    // would leave it). Returns each key's lease.
    std::map<std::string, std::chrono::system_clock::time_point> FillWithAges(
        MasterService& service, const UUID& client_id) {
        const auto keys = FillSegmentWith(service, client_id, kSmallObjectSize);
        const auto now = std::chrono::system_clock::now();
        const auto minute_start = std::chrono::floor<std::chrono::minutes>(now);
        std::map<std::string, std::chrono::system_clock::time_point> leases;
        std::vector<
            std::pair<std::chrono::system_clock::time_point, std::string>>
            by_age;
        for (size_t i = 0; i < keys.size(); ++i) {
            const int age_minutes = 1 + static_cast<int>((i * 7919) % 60);
            const auto lease = minute_start -
                               std::chrono::minutes(age_minutes) +
                               std::chrono::seconds(30);
            by_age.emplace_back(lease, keys[i]);
            leases.emplace(keys[i], lease);
        }
        std::sort(by_age.begin(), by_age.end());
        for (const auto& [lease, key] : by_age) {
            SetReadLeaseForTest(service, key, lease,
                                lease - std::chrono::seconds(1));
        }
        return leases;
    }

    // The newest lease evicted and the oldest kept, by the keys still held.
    std::pair<std::chrono::system_clock::time_point,
              std::chrono::system_clock::time_point>
    EvictionBounds(
        MasterService& service,
        const std::map<std::string, std::chrono::system_clock::time_point>&
            leases) {
        auto newest_evicted = std::chrono::system_clock::time_point::min();
        auto oldest_kept = std::chrono::system_clock::time_point::max();
        for (const auto& [key, lease] : leases) {
            if (HoldsMemory(service, key)) {
                oldest_kept = std::min(oldest_kept, lease);
            } else {
                newest_evicted = std::max(newest_evicted, lease);
            }
        }
        return {newest_evicted, oldest_kept};
    }
};

// Every shard frees the same share: with the shards' ages uneven, a shard
// evicts objects newer than some another keeps. This is what eviction by
// lease is for.
TEST_F(MemoryEvictionByLeaseTest, ByFractionShardsKeepOlderObjects) {
    auto service = std::make_unique<MasterService>(Config(false));
    const auto context = PrepareSimpleSegment(*service);
    const auto leases = FillWithAges(*service, context.client_id);
    // The task stops at its target: the shards it does not reach count with
    // what their last scan kept.
    ScanShardsKeepingEverything(*service);

    const auto outcome = RunMemoryEvictionTask(*service, 0.5, 1024);
    EXPECT_FALSE(outcome.by_lease);
    const auto [newest_evicted, oldest_kept] = EvictionBounds(*service, leases);
    EXPECT_GT(newest_evicted - oldest_kept, std::chrono::minutes(10));
    ASSERT_TRUE(outcome.inversion_seconds.has_value());
    EXPECT_DOUBLE_EQ(
        *outcome.inversion_seconds,
        std::chrono::duration<double>(newest_evicted - oldest_kept).count());
    EXPECT_GT(outcome.inverted_bytes, 0u);
}

// By lease the oldest objects go first, whatever their shard: no object
// kept is older than one evicted by more than the batch window, and the
// task stops at its target, not at the end of a pass.
TEST_F(MemoryEvictionByLeaseTest, TheOldestGoFirstAcrossShards) {
    auto service = std::make_unique<MasterService>(Config(true));
    const auto context = PrepareSimpleSegment(*service);
    const auto leases = FillWithAges(*service, context.client_id);
    const double used_before = MemoryUsedRatio(*service);

    const auto outcome = RunMemoryEvictionTask(*service, 0.5, 64, 300);
    EXPECT_TRUE(outcome.by_lease);
    EXPECT_TRUE(outcome.reached);
    // Half the memory, to within an object of the target.
    const double freed_ratio = used_before - MemoryUsedRatio(*service);
    EXPECT_NEAR(freed_ratio, used_before - 0.5, 0.01);

    const auto [newest_evicted, oldest_kept] = EvictionBounds(*service, leases);
    EXPECT_LE(newest_evicted, oldest_kept + std::chrono::seconds(10));
    ASSERT_TRUE(outcome.inversion_seconds.has_value());
    EXPECT_LE(*outcome.inversion_seconds, 10.0);
    EXPECT_EQ(outcome.inverted_bytes, 0u);
    EXPECT_GT(outcome.locks, 0);
    // It walked what it evicted, not every memory object.
    EXPECT_LE(outcome.scanned,
              outcome.evicted_objects + outcome.locks + outcome.to_pending);
    const auto census = service->CheckMemoryIndexesForTesting();
    ASSERT_TRUE(census.has_value());
    EXPECT_EQ(census->entries, census->holders);
}

// A round's maps go to the workers by shard: one, eight or sixteen, the
// oldest objects go first across the shards within the window, the target
// is met, and the lists stay consistent. Rounds and locks are the same work
// spread differently.
TEST_F(MemoryEvictionByLeaseTest, OneOrManyWorkersEvictTheOldestFirst) {
    for (const uint32_t threads : {1u, 8u, 16u}) {
        SCOPED_TRACE("threads " + std::to_string(threads));
        auto config = Config(true);
        config.memory_eviction_threads = threads;
        auto service = std::make_unique<MasterService>(config);
        const auto context = PrepareSimpleSegment(*service);
        const auto leases = FillWithAges(*service, context.client_id);
        const double used_before = MemoryUsedRatio(*service);

        const auto outcome = RunMemoryEvictionTask(*service, 0.5, 1024);
        EXPECT_TRUE(outcome.by_lease);
        EXPECT_TRUE(outcome.reached);
        EXPECT_NEAR(used_before - MemoryUsedRatio(*service), used_before - 0.5,
                    0.01);
        const auto [newest_evicted, oldest_kept] =
            EvictionBounds(*service, leases);
        EXPECT_LE(newest_evicted, oldest_kept + std::chrono::seconds(10));
        ASSERT_TRUE(outcome.inversion_seconds.has_value());
        EXPECT_LE(*outcome.inversion_seconds, 10.0);
        EXPECT_GT(outcome.locks, 0);
        const auto census = service->CheckMemoryIndexesForTesting();
        ASSERT_TRUE(census.has_value());
        EXPECT_EQ(census->entries, census->holders);
    }
}

// Objects written in a burst share one window: the per-lock cap splits a
// map's share of it over several locks of its shard, in the same round, and
// what goes and in what order does not change.
TEST_F(MemoryEvictionByLeaseTest, APerLockCapSplitsABurstOverLocks) {
    for (const uint32_t threads : {1u, 8u, 16u}) {
        SCOPED_TRACE("threads " + std::to_string(threads));
        auto config = Config(true);
        config.memory_eviction_batch_window_sec = 24 * 3600;
        config.memory_eviction_max_objects_per_lock = 1;
        config.memory_eviction_threads = threads;
        auto service = std::make_unique<MasterService>(config);
        const auto context = PrepareSimpleSegment(*service);
        FillWithAges(*service, context.client_id);
        const double used_before = MemoryUsedRatio(*service);

        const auto outcome = RunMemoryEvictionTask(*service, 0.5, 1024);
        EXPECT_TRUE(outcome.by_lease);
        EXPECT_TRUE(outcome.reached);
        EXPECT_NEAR(used_before - MemoryUsedRatio(*service), used_before - 0.5,
                    0.01);
        // One object a lock: as many locks as objects evicted, at least, and
        // some maps had more of the window than a lock took.
        EXPECT_GE(outcome.locks, outcome.evicted_objects);
        EXPECT_GT(outcome.capped_locks, 0);
        const auto census = service->CheckMemoryIndexesForTesting();
        ASSERT_TRUE(census.has_value());
        EXPECT_EQ(census->entries, census->holders);
    }
}

// A read moves an object to the tail of its list: a hot object read since
// the others were leased outlives them though it was written first.
TEST_F(MemoryEvictionByLeaseTest, AReadKeepsAnOldObject) {
    auto service = std::make_unique<MasterService>(Config(true));
    const auto context = PrepareSimpleSegment(*service);
    const auto leases = FillWithAges(*service, context.client_id);
    // The oldest object, read now.
    const auto oldest = std::min_element(
        leases.begin(), leases.end(),
        [](const auto& a, const auto& b) { return a.second < b.second; });
    ASSERT_TRUE(service->ExistKey(oldest->first, TenantId::Default()).value());

    RunMemoryEvictionTask(*service, 0.5, 1024);
    EXPECT_TRUE(HoldsMemory(*service, oldest->first));
}

// An object that cannot be evicted yet (its write not ended) goes to the
// pending list, not in the way of the next task; once its write ends it is
// back in the memory list, and a later task evicts it.
TEST_F(MemoryEvictionByLeaseTest, AnObjectThatCannotGoWaitsInPending) {
    auto service = std::make_unique<MasterService>(Config(true));
    const auto context = PrepareSimpleSegment(*service);
    ReplicateConfig config;
    config.replica_num = 1;
    ASSERT_TRUE(service
                    ->PutStart(context.client_id, "writing",
                               TenantId::Default(), kSmallObjectSize, config)
                    .has_value());
    FillWithAges(*service, context.client_id);

    // Everything that can go.
    auto outcome = RunMemoryEvictionTask(*service, 0.0, 1024);
    EXPECT_TRUE(outcome.by_lease);
    EXPECT_GE(outcome.to_pending, 1);
    auto pending =
        service->MemoryListKeysForTesting("writing", TenantId::Default(), true);
    ASSERT_TRUE(pending.has_value());
    EXPECT_NE(std::find(pending->begin(), pending->end(), "writing"),
              pending->end());

    // Its write ends: back in the memory list, which a later task evicts.
    ASSERT_TRUE(service
                    ->PutEnd(context.client_id, "writing", TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());
    pending =
        service->MemoryListKeysForTesting("writing", TenantId::Default(), true);
    ASSERT_TRUE(pending.has_value());
    EXPECT_EQ(std::find(pending->begin(), pending->end(), "writing"),
              pending->end());
    outcome = RunMemoryEvictionTask(*service, 0.0, 1024);
    EXPECT_FALSE(HoldsMemory(*service, "writing"));
    const auto census = service->CheckMemoryIndexesForTesting();
    ASSERT_TRUE(census.has_value());
    EXPECT_EQ(census->entries, census->holders);
}

// A soft-pinned object waits in pending while the task keeps soft pins; a
// task that ignores them takes it back and evicts it.
TEST_F(MemoryEvictionByLeaseTest, ATaskIgnoringSoftPinsTakesThemBack) {
    auto service = std::make_unique<MasterService>(Config(true));
    const auto context = PrepareSimpleSegment(*service);
    const size_t pinned = FillSegment(*service, context.client_id, "soft",
                                      SoftPinAction::ENABLE, 16);
    ASSERT_EQ(pinned, 16u);
    FillWithAges(*service, context.client_id);

    auto outcome = RunMemoryEvictionTask(*service, 0.0, 1024);
    EXPECT_GE(outcome.to_pending, 16);
    for (size_t i = 0; i < pinned; ++i) {
        EXPECT_TRUE(HoldsMemory(*service, "soft" + std::to_string(i)));
    }
    outcome = RunMemoryEvictionTask(*service, 0.0, 1024, 0, 0,
                                    /*ignore_soft_pins=*/true);
    EXPECT_GE(outcome.from_pending, 16);
    for (size_t i = 0; i < pinned; ++i) {
        EXPECT_FALSE(HoldsMemory(*service, "soft" + std::to_string(i)));
    }
}

// An allocation failure asking for more than can be evicted: the task takes
// everything once and ends.
TEST_F(MemoryEvictionByLeaseTest,
       AnAllocationFailureAskingForMoreTakesEverythingOnce) {
    auto service = std::make_unique<MasterService>(Config(true));
    const auto context = PrepareSimpleSegment(*service);
    FillWithAges(*service, context.client_id);

    const auto outcome =
        RunMemoryEvictionTask(*service, -1.0, 1024, 0, 2 * kDefaultSegmentSize);
    EXPECT_TRUE(outcome.by_lease);
    EXPECT_FALSE(outcome.reached);
    const auto bytes = ShardMemoryBytes(*service);
    EXPECT_EQ(std::accumulate(bytes.begin(), bytes.end(), uint64_t{0}), 0u);
}

// The serving state replaced during a task (a promotion): the next step
// builds the heap again from the new state, and the task goes on.
TEST_F(MemoryEvictionByLeaseTest, AReplacedServingStateRebuildsTheHeap) {
    auto service = std::make_unique<MasterService>(Config(true));
    const auto context = PrepareSimpleSegment(*service);
    FillWithAges(*service, context.client_id);
    const auto [rebuilt, reached] =
        RunByLeaseAcrossAReplacedState(*service, 0.5);
    EXPECT_TRUE(rebuilt);
    EXPECT_TRUE(reached);
}

// A batch window wider than every lease: one lock of a shard evicts all its
// map can give (up to the target), so a task locks each map about once.
TEST_F(MemoryEvictionByLeaseTest, AWideWindowEvictsAMapInOneLock) {
    auto config = Config(true);
    config.memory_eviction_batch_window_sec = 24 * 3600;
    auto service = std::make_unique<MasterService>(config);
    const auto context = PrepareSimpleSegment(*service);
    FillWithAges(*service, context.client_id);

    const auto outcome = RunMemoryEvictionTask(*service, 0.0, 1024);
    EXPECT_TRUE(outcome.by_lease);
    EXPECT_GT(outcome.evicted_objects, 0);
    EXPECT_LE(outcome.locks, static_cast<long>(kMetadataShards));
    EXPECT_LT(outcome.locks, outcome.evicted_objects);
}

// A candidate kept with a lease never set (restored, not accessed since)
// has no known age: it is counted apart, not taken as the oldest lease kept
// (which would make an inversion of the epoch's age).
TEST_F(MemoryEvictionByLeaseTest, AKeptLeaseOfNoKnownAgeIsLeftOut) {
    auto service = std::make_unique<MasterService>(Config(false));
    const auto context = PrepareSimpleSegment(*service);
    const auto leases = FillWithAges(*service, context.client_id);
    long restored = 0;
    for (const auto& [key, lease] : leases) {
        if (std::hash<std::string>{}(key) % 8 == 0) {
            SetReadLeaseForTest(*service, key, {}, lease);
            ++restored;
        }
    }
    ASSERT_GT(restored, 0);
    const auto [evicted, kept_unknown_age] =
        ScanShardsKeepingEverything(*service);
    EXPECT_EQ(evicted, 0);
    EXPECT_EQ(kept_unknown_age, restored);
    for (const auto& lease : ShardKeptOldestLeases(*service)) {
        EXPECT_NE(lease, std::chrono::system_clock::time_point{});
    }
}

// The eviction thread publishes each task's idle range and inversion.
TEST_F(MemoryEvictionByLeaseTest, ATaskPublishesItsIdleRangeAndInversion) {
    MasterServiceConfig config = Config(true);
    config.eviction_high_watermark_ratio = 0.8;
    config.eviction_ratio = 0.1;
    config.client_live_ttl_sec = 3600;  // the test does not ping
    auto service = std::make_unique<MasterService>(config);
    ASSERT_TRUE(PauseMemoryEviction(*service));
    const auto context = PrepareSimpleSegment(*service);
    FillWithAges(*service, context.client_id);

    ASSERT_TRUE(RunEvictionThreadTask(*service));
    auto& metrics = MasterMetricManager::instance();
    const int64_t idle_min = metrics.get_mem_evict_round_idle_min_seconds();
    const int64_t idle_max = metrics.get_mem_evict_round_idle_max_seconds();
    // The oldest objects went: an hour old, give or take a minute.
    EXPECT_GE(idle_min, 30 * 60);
    EXPECT_LE(idle_max, 61 * 60);
    EXPECT_LE(idle_min, idle_max);
    EXPECT_LE(metrics.get_mem_evict_round_inversion_seconds(), 10.0);
    EXPECT_EQ(metrics.get_mem_evict_round_inverted_bytes(), 0);
}

// Keys hash evenly over the shards, so object maps that share a
// max_load_factor rehash together: 10-15 s of rehashing in a row at each
// doubling of the key count in the 11-06 scale run. Each shard's maps get
// their own load factor, spread over a factor of 2.
TEST_F(MasterServiceTest, ShardObjectMapsRehashAtStaggeredLoadFactors) {
    auto service = std::make_unique<MasterService>();
    const auto context = PrepareSimpleSegment(*service);
    ReplicateConfig config;
    config.replica_num = 1;
    std::set<float> load_factors;
    for (int i = 0; i < 400; ++i) {
        const std::string key = "staggered_" + std::to_string(i);
        PutCompletedObject(*service, context.client_id, key, config,
                           /*slice_length=*/64);
        const size_t shard_idx = MetadataShardIndex(*service, key);
        const float load_factor = MetadataMaxLoadFactor(*service, shard_idx);
        EXPECT_FLOAT_EQ(load_factor, ExpectedShardMaxLoadFactor(shard_idx))
            << "shard " << shard_idx;
        EXPECT_GE(load_factor, 0.75f);
        EXPECT_LT(load_factor, 1.5f);
        load_factors.insert(load_factor);
    }
    // 400 keys land on about 330 of the 1024 shards.
    EXPECT_GT(load_factors.size(), 250u);
    EXPECT_FLOAT_EQ(ExpectedShardMaxLoadFactor(0), 0.75f);
    EXPECT_LT(ExpectedShardMaxLoadFactor(1023), 1.5f);
    EXPECT_GT(ExpectedShardMaxLoadFactor(1023), 1.49f);
}

// A rehash holds its shard while it runs, and the reads of the shard and the
// pings behind them on their I/O threads wait: 60-110 ms at 1.3e5-1.7e5
// keys a shard in the 11-09 scale run. An object map gets the buckets for
// its share of --metadata_expected_keys while it is still small, and keeps
// them up to that share, past it at its staggered load factor.
TEST_F(MasterServiceTest, ShardObjectMapIsSizedForTheExpectedKeysEarly) {
    // Default is 0 (dynamic growth); verify 1e9 keys reserves 1,302,084
    // buckets per shard (~10 GiB across 1024 shards).
    EXPECT_EQ(FLAGS_metadata_expected_keys, 0u);
    EXPECT_EQ(ShardReservedBuckets(), 0u);

    gflags::FlagSaver flags;
    FLAGS_metadata_expected_keys = 1'000'000'000u;
    EXPECT_EQ(ShardReservedBuckets(), 1'302'084u);
    FLAGS_metadata_expected_keys = 0;
    EXPECT_EQ(ShardReservedBuckets(), 0u);
    constexpr size_t kShare = 4096;
    FLAGS_metadata_expected_keys = kShare * kNumMetadataShards;
    const size_t reserved = ShardReservedBuckets();
    EXPECT_EQ(reserved, 5462u);  // 4096 / 0.75

    auto service = std::make_unique<MasterService>();
    const auto context = PrepareSimpleSegment(
        *service, "sized_segment", kDefaultSegmentBase, 256 * 1024 * 1024);
    ReplicateConfig config;
    config.replica_num = 1;
    const size_t shard_idx = MetadataShardIndex(*service, "sized_0");
    std::vector<std::string> keys;
    for (size_t i = 0; keys.size() < kShare; ++i) {
        std::string key = "sized_" + std::to_string(i);
        if (MetadataShardIndex(*service, key) == shard_idx) {
            keys.push_back(std::move(key));
        }
    }
    size_t sized = 0;
    for (size_t i = 0; i < keys.size(); ++i) {
        PutCompletedObject(*service, context.client_id, keys[i], config,
                           /*slice_length=*/64);
        const size_t buckets = MetadataBucketCount(*service, shard_idx);
        if (i + 1 < kObjectMapReserveAt) {
            ASSERT_LT(buckets, reserved) << (i + 1) << " objects";
        } else if (sized == 0) {
            sized = buckets;
            EXPECT_GE(sized, reserved);
        } else {
            ASSERT_EQ(buckets, sized)
                << "rehashed at " << (i + 1) << " objects";
        }
    }
    EXPECT_GE(
        static_cast<double>(sized) * ExpectedShardMaxLoadFactor(shard_idx),
        static_cast<double>(kShare));
}

// The workers serving a Simple HA checkpoint take snapshot_mutex_ shared
// one shard after another, 32 at once. glibc's rwlock lets new readers in
// while a writer waits, so a remount waiting for the lock exclusively waited
// 3.77 s in the 11-06 scale run. A checkpoint read now holds off while an
// exclusive acquisition waits.
TEST_F(MasterServiceTest, RemountGetsTheSnapshotLockWhileACheckpointIsServed) {
    auto service = std::make_unique<MasterService>();
    std::atomic<bool> stop{false};
    std::vector<std::thread> readers;
    for (int i = 0; i < 16; ++i) {
        readers.emplace_back([&] {
            while (!stop.load()) {
                CheckpointReadHoldingSnapshot(*service,
                                              std::chrono::milliseconds(5));
            }
        });
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    // The remounts run on their own thread, so a remount that never gets the
    // lock fails the test instead of hanging it: the readers stop after 5 s.
    std::atomic<int64_t> longest_ms{0};
    std::atomic<int> remounted{0};
    std::thread remounts([&] {
        for (int i = 0; i < 5; ++i) {
            const auto start = std::chrono::steady_clock::now();
            EXPECT_TRUE(
                service->ReMountSegment({}, generate_uuid()).has_value());
            const int64_t ms =
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::steady_clock::now() - start)
                    .count();
            longest_ms.store(std::max(longest_ms.load(), ms));
            remounted.fetch_add(1);
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (remounted.load() < 5 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    const int done = remounted.load();
    stop.store(true);
    for (auto& reader : readers) {
        reader.join();
    }
    remounts.join();
    // A remount waits for the shard copies in progress (5 ms here). Without
    // the yield the readers overlap without a gap and it waits for good.
    EXPECT_EQ(done, 5) << "remounts done while the checkpoint was served";
    EXPECT_LT(longest_ms.load(), 500)
        << "a remount waited " << longest_ms.load() << " ms";
}

// A checkpoint read waits for a waiting writer to get the lock, but for no
// longer than kCheckpointWriterYieldMax: a run of exclusive acquisitions
// cannot starve the checkpoint.
TEST_F(MasterServiceTest, CheckpointReadYieldsToAWaitingWriterForABoundedTime) {
    auto service = std::make_unique<MasterService>();
    auto& metrics = MasterMetricManager::instance();

    const int64_t yields_before = metrics.get_checkpoint_writer_yields();
    auto start = std::chrono::steady_clock::now();
    ASSERT_TRUE(SerializeCheckpointShard(*service, 0));
    EXPECT_LT(std::chrono::steady_clock::now() - start,
              std::chrono::milliseconds(50))
        << "no writer waits: no yield";
    EXPECT_EQ(metrics.get_checkpoint_writer_yields(), yields_before);

    // A writer that never gets the lock (it never asks for it here).
    auto waiting = StartExclusiveWait(*service);
    start = std::chrono::steady_clock::now();
    ASSERT_TRUE(SerializeCheckpointShard(*service, 1));
    const auto waited = std::chrono::steady_clock::now() - start;
    EXPECT_GE(waited,
              CheckpointWriterYieldMax() - std::chrono::milliseconds(5));
    EXPECT_LT(waited,
              CheckpointWriterYieldMax() + std::chrono::milliseconds(300));
    EXPECT_EQ(metrics.get_checkpoint_writer_yields(), yields_before + 1);

    // A writer that gets the lock releases the waiting read at once.
    std::thread release([&] {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        waiting.reset();
    });
    start = std::chrono::steady_clock::now();
    ASSERT_TRUE(SerializeCheckpointShard(*service, 2));
    const auto released = std::chrono::steady_clock::now() - start;
    release.join();
    EXPECT_GE(released, std::chrono::milliseconds(40));
    EXPECT_LT(released, std::chrono::milliseconds(150));
}

TEST_F(MasterServiceTest, ObjectMetadataSizeAndLazyRareFields) {
    EXPECT_LE(ObjectMetadataSizeForTest(), 80u);

    MasterService service;
    const auto segment = PrepareSimpleSegment(service, "slim_meta_segment");
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "slim_meta_segment";

    // Plain object: no group, no soft-pin, no checksum, single-tenant.
    // Must not allocate RareFields or insert into pending_soft_pin_actions.
    const std::string plain_key = "plain_key";
    ASSERT_TRUE(service
                    .PutStart(segment.client_id, plain_key, TenantId::Default(),
                              1024, config)
                    .has_value());
    EXPECT_FALSE(HasRareFieldsForTest(service, plain_key));
    EXPECT_FALSE(HasPendingSoftPinFlagForTest(service, plain_key));
    EXPECT_EQ(PendingSoftPinMapSizeForTest(service, plain_key), 0u);
    ASSERT_TRUE(service
                    .PutEnd(segment.client_id,
                            ObjectMeta{plain_key, std::nullopt, std::nullopt},
                            TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());
    EXPECT_FALSE(HasRareFieldsForTest(service, plain_key));
    EXPECT_FALSE(HasPendingSoftPinFlagForTest(service, plain_key));
    EXPECT_EQ(PendingSoftPinMapSizeForTest(service, plain_key), 0u);

    // Object with checksum allocates RareFields on PutEnd and returns it.
    const std::string csum_key = "checksum_rare_key";
    ASSERT_TRUE(service
                    .PutStart(segment.client_id, csum_key, TenantId::Default(),
                              1024, config)
                    .has_value());
    EXPECT_FALSE(HasRareFieldsForTest(service, csum_key));
    constexpr uint64_t kChecksum = 0x123456789abcdef0ULL;
    ASSERT_TRUE(service
                    .PutEnd(segment.client_id,
                            ObjectMeta{csum_key, kChecksum, std::nullopt},
                            TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());
    EXPECT_TRUE(HasRareFieldsForTest(service, csum_key));
    auto csum_query = service.GetReplicaList(csum_key, TenantId::Default());
    ASSERT_TRUE(csum_query.has_value());
    ASSERT_TRUE(csum_query->object_checksum.has_value());
    EXPECT_EQ(*csum_query->object_checksum, kChecksum);

    // Grouped object allocates RareFields on PutStart.
    ReplicateConfig grouped_config = config;
    grouped_config.group_ids = std::vector<std::string>{"grp_alpha"};
    const std::string grouped_key = "grouped_rare_key";
    ASSERT_TRUE(service
                    .PutStart(segment.client_id, grouped_key,
                              TenantId::Default(), 1024, grouped_config)
                    .has_value());
    EXPECT_TRUE(HasRareFieldsForTest(service, grouped_key));
    ASSERT_TRUE(service
                    .PutEnd(segment.client_id,
                            ObjectMeta{grouped_key, std::nullopt, std::nullopt},
                            TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());
    EXPECT_TRUE(
        service.GetReplicaList(grouped_key, TenantId::Default()).has_value());
}

TEST_F(MasterServiceTest, PendingSoftPinActionMapLifecycle) {
    MasterService service;
    const auto segment = PrepareSimpleSegment(service, "soft_pin_map_segment");
    ReplicateConfig enable_cfg;
    enable_cfg.replica_num = 1;
    enable_cfg.preferred_segment = "soft_pin_map_segment";
    enable_cfg.soft_pin_action = SoftPinAction::ENABLE;
    enable_cfg.soft_pin_ttl_ms = 60000;

    // 1. ENABLE: PutStart inserts into pending_soft_pin_actions; PutEnd
    //    commits into RareFields and drains the pending map entry.
    const std::string commit_key = "sp_commit_key";
    ASSERT_TRUE(service
                    .PutStart(segment.client_id, commit_key,
                              TenantId::Default(), 1024, enable_cfg)
                    .has_value());
    EXPECT_FALSE(HasRareFieldsForTest(service, commit_key));
    EXPECT_TRUE(HasPendingSoftPinFlagForTest(service, commit_key));
    EXPECT_EQ(PendingSoftPinMapSizeForTest(service, commit_key), 1u);

    ASSERT_TRUE(service
                    .PutEnd(segment.client_id,
                            ObjectMeta{commit_key, std::nullopt, std::nullopt},
                            TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());
    EXPECT_TRUE(HasRareFieldsForTest(service, commit_key));
    EXPECT_FALSE(HasPendingSoftPinFlagForTest(service, commit_key));
    EXPECT_EQ(PendingSoftPinMapSizeForTest(service, commit_key), 0u);

    // 2. DISABLE via same-size UpsertStart/UpsertEnd drains pending map and
    //    clears committed soft-pin.
    ReplicateConfig disable_cfg = enable_cfg;
    disable_cfg.soft_pin_action = SoftPinAction::DISABLE;
    disable_cfg.soft_pin_ttl_ms = std::nullopt;
    ASSERT_TRUE(service
                    .UpsertStart(segment.client_id, commit_key,
                                 TenantId::Default(), 1024, disable_cfg)
                    .has_value());
    EXPECT_TRUE(HasPendingSoftPinFlagForTest(service, commit_key));
    EXPECT_EQ(PendingSoftPinMapSizeForTest(service, commit_key), 1u);
    ASSERT_TRUE(
        service
            .UpsertEnd(segment.client_id,
                       ObjectMeta{commit_key, std::nullopt, std::nullopt},
                       TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    EXPECT_FALSE(HasPendingSoftPinFlagForTest(service, commit_key));
    EXPECT_EQ(PendingSoftPinMapSizeForTest(service, commit_key), 0u);

    // 3. PutRevoke removes pending_soft_pin_actions entry without leaking.
    const std::string revoke_key = "sp_revoke_key";
    ASSERT_TRUE(service
                    .PutStart(segment.client_id, revoke_key,
                              TenantId::Default(), 1024, enable_cfg)
                    .has_value());
    EXPECT_TRUE(HasPendingSoftPinFlagForTest(service, revoke_key));
    EXPECT_EQ(PendingSoftPinMapSizeForTest(service, revoke_key), 1u);
    ASSERT_TRUE(service
                    .PutRevoke(segment.client_id, revoke_key,
                               TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());
    EXPECT_EQ(PendingSoftPinMapSizeForTest(service, revoke_key), 0u);

    // 4. UpsertStart preemption of an in-flight PutStart also cleans up the
    //    pending_soft_pin_actions entry cleanly.
    const std::string preempt_key = "sp_preempt_key";
    ASSERT_TRUE(service
                    .PutStart(segment.client_id, preempt_key,
                              TenantId::Default(), 1024, enable_cfg)
                    .has_value());
    EXPECT_EQ(PendingSoftPinMapSizeForTest(service, preempt_key), 1u);
    ReplicateConfig preserve_cfg;
    preserve_cfg.replica_num = 1;
    preserve_cfg.preferred_segment = "soft_pin_map_segment";
    ASSERT_TRUE(service
                    .UpsertStart(segment.client_id, preempt_key,
                                 TenantId::Default(), 1024, preserve_cfg)
                    .has_value());
    EXPECT_FALSE(HasPendingSoftPinFlagForTest(service, preempt_key));
    EXPECT_EQ(PendingSoftPinMapSizeForTest(service, preempt_key), 0u);
    ASSERT_TRUE(
        service
            .UpsertEnd(segment.client_id,
                       ObjectMeta{preempt_key, std::nullopt, std::nullopt},
                       TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    EXPECT_FALSE(HasRareFieldsForTest(service, preempt_key));
}

TEST_F(MasterServiceTest, CompactReplicaAndBufferSizeInvariants) {
    EXPECT_EQ(sizeof(Replica), 24u);
    EXPECT_LE(sizeof(AllocatedBuffer), 80u);
    EXPECT_LE(ObjectMetadataSizeForTest(), 80u);
}

TEST_F(MasterServiceTest, LocalDiskOwnerTableInternAndConcurrentLookup) {
    // 1. Deduplication and distinct entries on a standalone table.
    {
        LocalDiskOwnerTable table;
        const UUID c1{1, 10};
        const UUID c2{2, 20};
        const uint16_t idx1 = table.Intern(c1, "10.0.0.1:17813");
        const uint16_t idx1_dup = table.Intern(c1, "10.0.0.1:17813");
        const uint16_t idx1_ep2 = table.Intern(c1, "10.0.0.1:17814");
        const uint16_t idx2 = table.Intern(c2, "10.0.0.2:17813");

        EXPECT_NE(idx1, LocalDiskOwnerTable::kInvalidIdx);
        EXPECT_NE(idx1, LocalDiskOwnerTable::kOverflowIdx);
        EXPECT_EQ(idx1, idx1_dup);
        EXPECT_NE(idx1, idx1_ep2);
        EXPECT_NE(idx1, idx2);

        const auto& e1 = table.Get(idx1);
        EXPECT_EQ(e1.client_id, c1);
        EXPECT_EQ(e1.transport_endpoint, "10.0.0.1:17813");
        EXPECT_EQ(table.Get(idx1_ep2).transport_endpoint, "10.0.0.1:17814");
        EXPECT_EQ(table.Get(idx2).client_id, c2);
        EXPECT_EQ(table.Size(), 3u);
    }

    // 2. Stack-reused table must not hit stale TLS cache entries from the
    //    destroyed table above (instance_id_ disambiguates them).
    {
        LocalDiskOwnerTable table2;
        const UUID c1{1, 10};
        const uint16_t idx = table2.Intern(c1, "10.0.0.1:17813");
        EXPECT_EQ(idx, 1u);
        EXPECT_EQ(table2.Get(idx).client_id, c1);
        EXPECT_EQ(table2.Get(idx).transport_endpoint, "10.0.0.1:17813");
        EXPECT_EQ(table2.Size(), 1u);
    }

    // 3. Concurrent multi-thread Intern + lock-free Get across > 1 chunk
    //    (512 distinct owners > kChunkSize=256).
    LocalDiskOwnerTable concurrent_table;
    constexpr int kThreads = 4;
    constexpr int kOwners = 320;
    std::vector<std::vector<uint16_t>> results(kThreads,
                                               std::vector<uint16_t>(kOwners));
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t]() {
            for (int i = 0; i < kOwners; ++i) {
                const UUID cid{100u, static_cast<uint64_t>(i)};
                const std::string ep = "10.0.1." + std::to_string(i) + ":17813";
                const uint16_t idx = concurrent_table.Intern(cid, ep);
                results[t][i] = idx;
                const auto& entry = concurrent_table.Get(idx);
                EXPECT_EQ(entry.client_id, cid);
                EXPECT_EQ(entry.transport_endpoint, ep);
            }
        });
    }
    for (auto& th : threads) {
        th.join();
    }
    EXPECT_EQ(concurrent_table.Size(), static_cast<size_t>(kOwners));
    for (int i = 0; i < kOwners; ++i) {
        for (int t = 1; t < kThreads; ++t) {
            EXPECT_EQ(results[0][i], results[t][i]);
        }
    }
}

TEST_F(MasterServiceTest, ObjectMetadataInlineReplicaShrinkAndFileAccounting) {
    auto config = MasterServiceConfig::builder()
                      .set_default_kv_lease_ttl(0)
                      .set_enable_offload(false)
                      .build();
    MasterService service(config);
    const auto segment = PrepareSimpleSegment(service, "inline_shrink_seg");

    const int64_t baseline_file_bytes =
        MasterMetricManager::instance().get_allocated_file_size();

    const std::string key = "inline_shrink_key";
    constexpr uint64_t kObjectSize = 4096;
    ReplicateConfig rep_cfg;
    rep_cfg.replica_num = 1;
    rep_cfg.preferred_segment = "inline_shrink_seg";

    ASSERT_TRUE(service
                    .PutStart(segment.client_id, key, TenantId::Default(),
                              kObjectSize, rep_cfg)
                    .has_value());
    ASSERT_TRUE(service
                    .PutEnd(segment.client_id,
                            ObjectMeta{key, std::nullopt, std::nullopt},
                            TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());

    // Single MEMORY replica stays inline inside ObjectMetadata.
    EXPECT_FALSE(HasHeapReplicasForTest(service, key));

    // Add a LOCAL_DISK replica (2 replicas -> grows to heap, interns owner,
    // accounts allocated_file_size).
    const UUID disk_client = generate_uuid();
    const uint64_t disk_loc = PackDiskLocation(42, 8192);
    Replica disk_replica(disk_client, kObjectSize, "10.0.0.9:17813",
                         ReplicaStatus::COMPLETE, disk_loc);
    auto add_res = service.AddReplica(disk_client, key, TenantId::Default(),
                                      disk_replica);
    ASSERT_TRUE(add_res.has_value());
    EXPECT_TRUE(add_res.value());
    EXPECT_TRUE(HasHeapReplicasForTest(service, key));
    EXPECT_TRUE(AllLocalDiskReplicasInternedForTest(service, key));
    EXPECT_EQ(MasterMetricManager::instance().get_allocated_file_size(),
              baseline_file_bytes + static_cast<int64_t>(kObjectSize));

    // Evict the MEMORY replica -> remaining single LOCAL_DISK replica must
    // immediately shrink back from heap to inline storage.
    EXPECT_EQ(EraseMemoryReplicasForTest(service, key), 1u);
    EXPECT_FALSE(HasHeapReplicasForTest(service, key));
    EXPECT_TRUE(AllLocalDiskReplicasInternedForTest(service, key));

    // GetReplicaList reconstructs exact LOCAL_DISK descriptor from intern table
    // + ObjectMetadata::size.
    auto get_res = service.GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(get_res.has_value());
    ASSERT_EQ(get_res->replicas.size(), 1u);
    EXPECT_TRUE(get_res->replicas[0].is_local_disk_replica());
    const auto& disk_desc = get_res->replicas[0].get_local_disk_descriptor();
    EXPECT_EQ(disk_desc.client_id, disk_client);
    EXPECT_EQ(disk_desc.object_size, kObjectSize);
    EXPECT_EQ(disk_desc.transport_endpoint, "10.0.0.9:17813");
    EXPECT_EQ(disk_desc.disk_loc, disk_loc);

    // Removing the object frees the LOCAL_DISK replica and restores file metric.
    ASSERT_TRUE(service.Remove(key, TenantId::Default(), /*force=*/true)
                    .has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_allocated_file_size(),
              baseline_file_bytes);
}

TEST_F(MasterServiceTest, AllocatedBufferCxlProtocolOverride) {
    auto alloc = std::make_shared<OffsetBufferAllocator>(
        "cxl_test_seg", DEFAULT_CXL_BASE + 0x100000, 1024 * 1024,
        "10.0.0.1:17813");
    auto buf = alloc->allocate(4096);
    ASSERT_NE(buf, nullptr);
    EXPECT_FALSE(buf->is_cxl());
    void* const orig_vaddr = buf->data();
    {
        const auto desc = buf->get_descriptor();
        EXPECT_EQ(desc.transport_endpoint_, "10.0.0.1:17813");
        EXPECT_EQ(desc.protocol_, "tcp");
        EXPECT_EQ(desc.size_, 4096u);
    }
    buf->change_to_cxl("cxl_client_seg");
    EXPECT_TRUE(buf->is_cxl());
    {
        const auto desc = buf->get_descriptor();
        EXPECT_EQ(desc.transport_endpoint_, "cxl_client_seg");
        EXPECT_EQ(desc.protocol_, "cxl");
        EXPECT_EQ(desc.buffer_address_,
                  reinterpret_cast<uintptr_t>(orig_vaddr) - DEFAULT_CXL_BASE);
    }
    EXPECT_EQ(buf->get_vaddr_from_cxl(), orig_vaddr);
    buf.reset();
}

TEST_F(MasterServiceTest, LocalDiskOwnerTableOverflowFallback) {
    LocalDiskOwnerTable table;
    constexpr uint32_t kMaxEntries =
        static_cast<uint32_t>(LocalDiskOwnerTable::kOverflowIdx) - 1;
    for (uint32_t i = 0; i < kMaxEntries; ++i) {
        const UUID cid{9000u, i};
        const uint16_t idx = table.Intern(cid, "10.9.0.1:17813");
        ASSERT_EQ(idx, static_cast<uint16_t>(i + 1));
    }
    EXPECT_EQ(table.Size(), kMaxEntries);

    // Existing entry still resolves cleanly even when table is full.
    EXPECT_EQ(table.Intern(UUID{9000u, 0}, "10.9.0.1:17813"), 1u);
    EXPECT_EQ(table.Intern(UUID{9000u, kMaxEntries - 1}, "10.9.0.1:17813"),
              static_cast<uint16_t>(kMaxEntries));

    // New distinct entry beyond 65,534 overflows cleanly to kOverflowIdx.
    EXPECT_EQ(table.Intern(UUID{9000u, kMaxEntries}, "10.9.0.1:17813"),
              LocalDiskOwnerTable::kOverflowIdx);
    EXPECT_EQ(table.Size(), kMaxEntries);

    // Spot-check lookups across first and last chunks.
    EXPECT_EQ(table.Get(1).client_id, (UUID{9000u, 0}));
    EXPECT_EQ(table.Get(static_cast<uint16_t>(kMaxEntries)).client_id,
              (UUID{9000u, kMaxEntries - 1}));

    // Verify overflow-state Replica lifecycle (legacy ctor starts in overflow,
    // supports reassign_local_disk, get_descriptor, and clean destruction).
    Replica overflow_rep(UUID{77, 1}, 2048, "10.77.0.1:17813",
                         ReplicaStatus::COMPLETE, PackDiskLocation(5, 256));
    EXPECT_FALSE(overflow_rep.is_interned_local_disk());
    EXPECT_EQ(overflow_rep.get_descriptor().get_local_disk_descriptor().object_size,
              2048u);
    overflow_rep.reassign_local_disk(UUID{77, 2}, "10.77.0.2:17813",
                                     PackDiskLocation(6, 512));
    EXPECT_TRUE(overflow_rep.is_interned_local_disk());
    const auto desc = overflow_rep.get_descriptor(4096);
    EXPECT_EQ(desc.get_local_disk_descriptor().client_id, (UUID{77, 2}));
    EXPECT_EQ(desc.get_local_disk_descriptor().transport_endpoint,
              "10.77.0.2:17813");
    EXPECT_EQ(desc.get_local_disk_descriptor().object_size, 4096u);
    EXPECT_EQ(desc.get_local_disk_descriptor().disk_loc,
              PackDiskLocation(6, 512));
}

TEST_F(MasterServiceTest, ReplicaMoveAndSelfMoveAcrossAllStorageKinds) {
    auto alloc = std::make_shared<OffsetBufferAllocator>(
        "move_test_seg", 0x200000, 1024 * 1024, "10.0.0.10:17813");

    // 1. MEMORY
    {
        Replica r1(alloc->allocate(1024), ReplicaStatus::COMPLETE);
        r1.inc_refcnt();
        const ReplicaID orig_id = r1.id();
        Replica r2(std::move(r1));
        EXPECT_TRUE(r2.is_memory_replica());
        EXPECT_EQ(r2.id(), orig_id);
        EXPECT_EQ(r2.get_refcnt(), 1u);
        auto* self = &r2;
        r2 = std::move(*self);
        EXPECT_TRUE(r2.is_memory_replica());
        EXPECT_EQ(r2.id(), orig_id);
        EXPECT_EQ(r2.get_memory_buffer_size(), 1024u);
    }

    // 2. NOF_SSD
    {
        Replica r1(alloc->allocate(2048), ReplicaStatus::PROCESSING,
                   ReplicaType::NOF_SSD);
        Replica r2(std::move(r1));
        Replica r3("/tmp/placeholder", 16, ReplicaStatus::COMPLETE);
        r3 = std::move(r2);
        auto* self = &r3;
        r3 = std::move(*self);
        EXPECT_TRUE(r3.is_nof_replica());
        EXPECT_EQ(r3.status(), ReplicaStatus::PROCESSING);
        EXPECT_EQ(r3.get_descriptor()
                      .get_nof_descriptor()
                      .buffer_descriptor.size_,
                  2048u);
    }

    // 3. DISK
    {
        Replica r1("/tmp/disk_move", 512, ReplicaStatus::COMPLETE);
        Replica r2(std::move(r1));
        auto* self = &r2;
        r2 = std::move(*self);
        EXPECT_TRUE(r2.is_disk_replica());
        EXPECT_EQ(r2.get_disk_object_size(), 512u);
        EXPECT_EQ(r2.get_descriptor().get_disk_descriptor().file_path,
                  "/tmp/disk_move");
    }

    // 4. LOCAL_DISK (interned) + operator<< formatting
    {
        Replica r1 = Replica::MakeLocalDisk(UUID{88, 1}, "10.88.0.1:17813",
                                            ReplicaStatus::COMPLETE,
                                            PackDiskLocation(9, 1024));
        Replica r2(std::move(r1));
        auto* self = &r2;
        r2 = std::move(*self);
        EXPECT_TRUE(r2.is_interned_local_disk());
        EXPECT_EQ(r2.get_local_disk_location(), PackDiskLocation(9, 1024));
        std::ostringstream oss;
        oss << r2;
        EXPECT_NE(oss.str().find("<interned>"), std::string::npos);
    }

    // 5. LOCAL_DISK (overflow)
    {
        Replica r1(UUID{88, 2}, 4096, "10.88.0.2:17813",
                   ReplicaStatus::COMPLETE, PackDiskLocation(10, 0));
        Replica r2(std::move(r1));
        auto* self = &r2;
        r2 = std::move(*self);
        EXPECT_FALSE(r2.is_interned_local_disk());
        EXPECT_EQ(r2.get_descriptor().get_local_disk_descriptor().object_size,
                  4096u);
    }

    // 6. DFS
    {
        DistributedFSDescriptor dfs_desc;
        dfs_desc.file_path = "/dfs/shard0";
        dfs_desc.offset = 4096;
        dfs_desc.object_size = 1024;
        dfs_desc.aligned_size = 4096;
        dfs_desc.shard_idx = 3;
        Replica r1(dfs_desc, ReplicaStatus::COMPLETE);
        Replica r2(std::move(r1));
        auto* self = &r2;
        r2 = std::move(*self);
        EXPECT_TRUE(r2.is_dfs_replica());
        EXPECT_EQ(r2.get_dfs_descriptor().file_path, "/dfs/shard0");
        EXPECT_EQ(r2.get_dfs_descriptor().shard_idx, 3);
    }
}

TEST_F(MasterServiceTest, ObjectMetadataMultiReplicaTransitionsAndDiskFileAccounting) {
    RunObjectMetadataMultiReplicaTransitionsTest();
}

TEST_F(MasterServiceTest, SerializerReplicaInternedLocalDiskRoundTrip) {
    const UUID owner{1234, 5678};
    constexpr uint64_t kObjectSize = 65536;
    const uint64_t loc = PackDiskLocation(17, 4096);
    Replica orig = Replica::MakeLocalDisk(owner, "10.12.34.56:17813",
                                          ReplicaStatus::COMPLETE, loc);
    ASSERT_TRUE(orig.is_interned_local_disk());

    msgpack::sbuffer sbuf;
    MsgpackPacker packer(sbuf);
    SegmentManager seg_mgr(BufferAllocatorType::OFFSET);
    auto ser_res = Serializer<Replica>::serialize(orig, seg_mgr.getView(),
                                                  packer, kObjectSize);
    ASSERT_TRUE(ser_res.has_value()) << ser_res.error().message;

    auto oh = msgpack::unpack(sbuf.data(), sbuf.size());
    auto deser_res =
        Serializer<Replica>::deserialize(oh.get(), seg_mgr.getView());
    ASSERT_TRUE(deser_res.has_value()) << deser_res.error().message;

    const Replica& restored = *deser_res.value();
    EXPECT_TRUE(restored.is_local_disk_replica());
    EXPECT_EQ(restored.status(), ReplicaStatus::COMPLETE);
    const auto desc = restored.get_descriptor();
    const auto& ld = desc.get_local_disk_descriptor();
    EXPECT_EQ(ld.client_id, owner);
    EXPECT_EQ(ld.object_size, kObjectSize);
    EXPECT_EQ(ld.transport_endpoint, "10.12.34.56:17813");
}

}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
