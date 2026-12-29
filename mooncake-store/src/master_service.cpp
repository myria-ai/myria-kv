#include "master_service.h"

#include <algorithm>
#include <array>
#include <algorithm>
#include <bitset>
#include <cassert>
#include <cctype>
#include <cmath>
#include <cstdlib>
#include <cstdint>
#include <cstring>
#include <future>
#include <limits>
#include <set>
#include <shared_mutex>
#include <sstream>
#include <stdexcept>
#include <thread>
#include <tuple>
#include <regex>
#include <unordered_set>
#include <utility>
#include <unistd.h>
#include <sys/wait.h>
#include <fcntl.h>
#include <ylt/util/tl/expected.hpp>
#include <boost/algorithm/string.hpp>

#include "http_metadata_server.h"
#include "master_metric_manager.h"
#include "ascii_string.h"
#include "common.h"
#include "environ.h"
#include "segment.h"
#ifdef USE_HTTP
#include "transfer_metadata_plugin.h"
#endif
#ifdef USE_NOF
#include "spdk/spdk_wrapper.h"
#endif
#ifdef STORE_USE_ETCD
#include "etcd_helper.h"
#include "ha/kv/etcd_ha_kv_backend.h"
#endif
#include "ha/oplog/oplog_batch_storage.h"
#include "ha/oplog/ordered_oplog_writer.h"
#include "ha/simple_ha/simple_ha_metrics.h"
#include "ha/simple_ha/simple_ha_wal_codec.h"
#include "ha/snapshot/catalog/backends/embedded/embedded_snapshot_catalog_store.h"
#include "ha/snapshot/catalog/backends/redis/redis_snapshot_catalog_store.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "ha/snapshot/snapshot_constants.h"
#include "types.h"
#include "serialize/serializer.h"
#include "ha/snapshot/snapshot_logger.h"
#include "utils/zstd_util.h"
#include "utils/file_util.h"
#include "storage/distributed/dfs_global_allocator.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "random.h"
#include "ec_metrics.h"
#include "utils.h"
#include "kv_event/kv_event_config.h"
#include "master_snapshot_manager.h"
#include "master_snapshot_repository.h"
#include "ha_metric_manager.h"
#include "metadata_store.h"

// Sizes the object maps early (MasterService::ConfigureShardObjectMaps):
// 0 (the default) lets maps grow dynamically as keys are inserted. For
// large-scale production clusters (e.g. 1e9 keys), setting
// --metadata_expected_keys=1000000000 pre-sizes buckets (~10 GiB per tenant
// on leader and standby) once a tenant reaches ~1e6 keys to avoid rehash pauses.
DEFINE_uint64(metadata_expected_keys, 0,
              "Keys of a tenant the object maps are pre-sized for once they "
              "hold about 1e6 of its keys: they rehash only past this many, "
              "a shard at a time. About 11 bytes of memory per key, on the "
              "leader and on the Simple HA standby. 0 (default) lets maps "
              "grow dynamically; set e.g. 1000000000 for billion-key clusters.");
DEFINE_validator(metadata_expected_keys,
                 [](const char* flagname, uint64_t value) {
                     // 1e11 keys: about 1 TiB of buckets.
                     if (value > 100'000'000'000ULL) {
                         LOG(ERROR) << flagname << " must be at most 1e11";
                         return false;
                     }
                     return true;
                 });

namespace mooncake {

namespace {

constexpr int kMaxTenantQuotaEvictionRetries = 2;

// The comma-separated key suffixes of --skip_offload_key_suffixes, entries
// trimmed and empty ones dropped. Also parses the built-in default, so that
// a copy of it spelled with other spacing compares equal.
std::vector<std::string> ParseKeySuffixList(const std::string& list) {
    std::vector<std::string> suffixes;
    std::stringstream stream(list);
    std::string entry;
    while (std::getline(stream, entry, ',')) {
        const std::string_view trimmed = TrimAsciiWhitespace(entry);
        if (!trimmed.empty()) {
            suffixes.emplace_back(trimmed);
        }
    }
    return suffixes;
}

// The host of a LOCAL_DISK replica: its endpoint without the port. Empty when
// unknown (no endpoint, or a loopback address).
std::string LocalDiskHostOf(const Replica& replica) {
    return ResolveMooncakeHostId(std::string(replica.get_local_disk_endpoint()));
}

// Whether a new LOCAL_DISK replica of `client_id` on `host` replaces
// `existing`. An object keeps one LOCAL_DISK replica per host: one of another
// client on the same host is replaced (a restarted mc-client re-registering
// its files under a new client_id), one on another host is kept (the second
// replica of a cross-host pair). A replica whose host is unknown, on either
// side, is replaced as before.
bool ReplacedByLocalDiskOf(const Replica& existing, const UUID& client_id,
                           const std::string& host) {
    if (!existing.is_local_disk_replica() ||
        existing.get_local_disk_client_id() == client_id) {
        return false;
    }
    const std::string existing_host = LocalDiskHostOf(existing);
    return host.empty() || existing_host.empty() || existing_host == host;
}

// Rounds of the deferred acquisition in LockClientThenSnapshotExclusive()
// before it falls back to plain ordered blocking.
constexpr int kClientSnapshotLockRounds = 64;

// Takes client_mutex_ and snapshot_mutex_ exclusively, avoiding waiting for
// snapshot_mutex_ while client_mutex_ is held.
//
// Mutating paths hold snapshot_mutex_ shared for their whole run, and the
// stale-handle sweep after a client expires is one of them: it walks every
// key and can run for tens of seconds on a large store. Waiting for
// snapshot_mutex_ with client_mutex_ held would park Ping and every RPC that
// reads client state behind that sweep, long enough for the remaining clients
// to miss their TTL and expire in turn. The wait for in-flight mutations
// happens with client_mutex_ released instead; client_mutex_ is only ever
// try-locked while snapshot_mutex_ is held, so the client -> snapshot order
// used everywhere else cannot deadlock against it. The try-lock loses only
// to a holder of client_mutex_ at that instant (a short reader, or a reader
// about to take snapshot_mutex_ shared after us); after a bounded number of
// such losses it falls back to the plain ordered acquisition, i.e. the
// behavior before this helper, and logs it.
void LockClientThenSnapshotExclusive(
    std::unique_lock<std::shared_mutex>& client_lock,
    std::unique_lock<std::shared_mutex>& snapshot_lock) {
    for (int round = 0; round < kClientSnapshotLockRounds; ++round) {
        client_lock.lock();
        if (snapshot_lock.try_lock()) {
            return;
        }
        client_lock.unlock();
        snapshot_lock.lock();
        if (client_lock.try_lock()) {
            return;
        }
        snapshot_lock.unlock();
        std::this_thread::yield();
    }
    LOG(WARNING) << "action=lock_client_then_snapshot, rounds="
                 << kClientSnapshotLockRounds
                 << ", warn=falling_back_to_ordered_blocking";
    client_lock.lock();
    snapshot_lock.lock();
}

// Per-cycle offload cap as a fraction of `offloading_queue_limit_`. Used only
// when offload-on-evict mode is active. Defers memory eviction for at most
// this fraction of the queue limit per BatchEvict cycle; beyond that, eviction
// falls back according to `offload_force_evict_`.
// NOTE: Both offloading_queue_limit_ and offload_cap_ratio_ are now
// configurable via --offloading_queue_limit and --offload_cap_ratio flags.

enum class SnapshotCatalogBackendKind {
    kEmbedded,
    kRedis,
};

tl::expected<SnapshotCatalogBackendKind, std::string> ParseSnapshotCatalogKind(
    std::string_view store_type) {
    if (store_type.empty() || store_type == "embedded" ||
        store_type == "payload") {
        return SnapshotCatalogBackendKind::kEmbedded;
    }
    if (store_type == "redis") {
        return SnapshotCatalogBackendKind::kRedis;
    }
    return tl::make_unexpected("unknown snapshot catalog store type: " +
                               std::string(store_type));
}

uint64_t SaturatingAdd(uint64_t lhs, uint64_t rhs) {
    if (lhs > std::numeric_limits<uint64_t>::max() - rhs) {
        return std::numeric_limits<uint64_t>::max();
    }
    return lhs + rhs;
}

uint64_t SaturatingMultiply(uint64_t lhs, uint64_t rhs) {
    if (lhs != 0 && rhs > std::numeric_limits<uint64_t>::max() / lhs) {
        return std::numeric_limits<uint64_t>::max();
    }
    return lhs * rhs;
}

// Decides whether PutStart may proceed with the replicas that were
// actually allocated. Three deliberately different policies apply:
//
//  - Memory-only (nof_replica_num == 0): best-effort. Fewer than
//    config.replica_num replicas (but at least one) still succeed, even
//    though DetermineReplicaWriteMode() classifies such configs as
//    RELIABLE_MULTI_REPLICA. The shortfall is surfaced via a WARNING log
//    (action=put_start_partial_allocation) and the
//    master_put_start_partial_allocations_total metric.
//  - FLEXIBLE_DUAL_REPLICA (1 memory + 1 NoF): allocating either side
//    alone is sufficient.
//  - Any other config with nof_replica_num > 0: strict. Both replica
//    types must match the requested counts exactly, otherwise PutStart
//    fails with NO_AVAILABLE_HANDLE.
//
// The "reliable" guarantee of RELIABLE_MULTI_REPLICA is enforced at the
// transfer stage (all allocated replicas must complete or the put is
// revoked), not at the allocation stage for memory-only configs.
bool HasExpectedReplicaAllocation(const ReplicateConfig& config,
                                  size_t allocated_memory_replicas,
                                  size_t allocated_nof_replicas) {
    if (config.nof_replica_num == 0 && config.dfs_replica_num == 0) {
        return allocated_memory_replicas > 0;
    }
    if (DetermineReplicaWriteMode(config) ==
        ReplicaWriteMode::FLEXIBLE_DUAL_REPLICA) {
        return allocated_memory_replicas + allocated_nof_replicas > 0;
    }
    return allocated_memory_replicas == config.replica_num &&
           allocated_nof_replicas == config.nof_replica_num;
}

void LogTenantQuotaLedgerError(const TenantQuotaResult& result,
                               std::string_view operation,
                               const TenantId& tenant_id,
                               std::string_view key) {
    if (result) {
        return;
    }
    LOG(ERROR) << "tenant quota ledger error operation=" << operation
               << ", tenant=" << tenant_id.value() << ", key=" << key
               << ", error=" << static_cast<int>(result.error());
}

tl::expected<std::string, ErrorCode> GetGroupIdForKey(
    const ReplicateConfig& config, size_t key_count, size_t key_index) {
    if (!config.group_ids.has_value()) {
        return "";
    }
    if (config.group_ids->size() != key_count || key_index >= key_count) {
        LOG(ERROR) << "group_ids.size()=" << config.group_ids->size()
                   << ", key_count=" << key_count
                   << ", error=invalid_group_ids";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return config.group_ids->at(key_index);
}

// Suppresses Simple HA WAL appends while serving state is being installed.
class SimpleHAWalSuppression {
   public:
    explicit SimpleHAWalSuppression(std::atomic<bool>& flag)
        : flag_(flag),
          previous_(flag.exchange(true, std::memory_order_relaxed)) {}
    ~SimpleHAWalSuppression() {
        flag_.store(previous_, std::memory_order_relaxed);
    }

    SimpleHAWalSuppression(const SimpleHAWalSuppression&) = delete;
    SimpleHAWalSuppression& operator=(const SimpleHAWalSuppression&) = delete;

   private:
    std::atomic<bool>& flag_;
    const bool previous_;
};

// The service whose per-object WAL appends this thread suppresses, if any.
thread_local const MasterService* simple_ha_object_suppressed_service = nullptr;

// Suppresses the per-object WAL appends this thread makes to `service` while
// it applies an UNMOUNT post-image: the standby derives the same replica
// cleanup from the segment entry. Only this thread: the sweep locks one shard
// at a time, and what other threads write meanwhile are ordinary mutations.
class SimpleHAObjectSuppression {
   public:
    explicit SimpleHAObjectSuppression(const MasterService* service)
        : previous_(
              std::exchange(simple_ha_object_suppressed_service, service)) {}
    ~SimpleHAObjectSuppression() {
        simple_ha_object_suppressed_service = previous_;
    }

    SimpleHAObjectSuppression(const SimpleHAObjectSuppression&) = delete;
    SimpleHAObjectSuppression& operator=(const SimpleHAObjectSuppression&) =
        delete;

   private:
    const MasterService* const previous_;
};

}  // namespace

MasterService::MasterService() : MasterService(MasterServiceConfig()) {}

MasterService::MasterService(const MasterServiceConfig& config)
    : graceful_unmount_scheduler_(
          [this](const GracefulUnmountDeadlineRecord& record) {
              auto result =
                  this->UnmountSegment(record.segment_id, record.client_id);
              if (!result.has_value()) {
                  LOG(WARNING)
                      << "Failed to complete graceful unmount, segment_id="
                      << record.segment_id << ", client_id=" << record.client_id
                      << ", error=" << toString(result.error());
              }
          }),
      background_work_on_eviction_thread_(
          config.enable_simple_ha ||
          (!config.enable_ha && !config.enable_snapshot && !config.enable_cxl)),
      default_kv_lease_ttl_(config.default_kv_lease_ttl),
      default_kv_soft_pin_ttl_(config.default_kv_soft_pin_ttl),
      max_kv_soft_pin_ttl_(config.max_kv_soft_pin_ttl),
      allow_evict_soft_pinned_objects_(config.allow_evict_soft_pinned_objects),
      enable_global_lru_eviction_(config.enable_global_lru_eviction),
      memory_eviction_batch_window_(config.memory_eviction_batch_window_sec),
      memory_eviction_threads_(std::clamp<size_t>(
          config.memory_eviction_threads, 1, kMaxMemoryEvictionThreads)),
      memory_eviction_max_objects_per_lock_(
          config.memory_eviction_max_objects_per_lock),
      eviction_ratio_(config.eviction_ratio),
      eviction_high_watermark_ratio_(config.eviction_high_watermark_ratio),
      eviction_low_watermark_ratio_(
          config.eviction_low_watermark_ratio < 0.0
              ? std::max(0.0, config.eviction_high_watermark_ratio -
                                  config.eviction_ratio)
              : config.eviction_low_watermark_ratio),
      mem_evict_shards_per_round_(config.mem_evict_shards_per_round),
      unmount_cleanup_shards_per_round_(
          config.unmount_cleanup_shards_per_round),
      nof_eviction_ratio_(config.nof_eviction_ratio),
      nof_eviction_high_watermark_ratio_(
          config.nof_eviction_high_watermark_ratio),
      view_version_(config.view_version),
      client_live_ttl_sec_(config.client_live_ttl_sec),
      heartbeat_lost_threshold_(
          std::chrono::milliseconds(config.client_heartbeat_lost_ms)),
      nof_heartbeat_interval_sec_(
          std::chrono::seconds(config.nof_heartbeat_interval_sec)),
      nof_heartbeat_probe_timeout_ms_(
          std::chrono::milliseconds(config.nof_heartbeat_probe_timeout_ms)),
      nof_heartbeat_failures_threshold_(
          config.nof_heartbeat_failures_threshold),
      enable_ha_(config.enable_ha),
      enable_offload_(config.enable_offload),
      enable_oplog_(config.enable_ha && config.enable_oplog &&
                    config.ha_backend_type == "etcd"),
      oplog_batch_max_entries_(config.oplog_batch_max_entries),
      cluster_id_(config.cluster_id),
      root_fs_dir_(config.root_fs_dir),
      enable_disk_eviction_(config.enable_disk_eviction),
      quota_bytes_(config.quota_bytes),
      enable_multi_tenants_(config.enable_multi_tenants),
      segment_manager_(config.memory_allocator, config.enable_cxl),
      nof_segment_manager_(config.memory_allocator),
      memory_allocator_type_(config.memory_allocator),
      allocation_strategy_type_(config.enable_cxl
                                    ? AllocationStrategyType::CXL
                                    : config.allocation_strategy_type),
      allocation_strategy_(CreateAllocationStrategy(allocation_strategy_type_,
                                                    local_ssd_manager_)),
      put_start_discard_timeout_sec_(config.put_start_discard_timeout_sec),
      put_start_release_timeout_sec_(config.put_start_release_timeout_sec),
      offloading_queue_limit_(config.offloading_queue_limit),
      offload_cap_ratio_(config.offload_cap_ratio),
      task_manager_(config.task_manager_config),
      simple_ha_wal_slots_(config.simple_ha_wal_slots),
      simple_ha_wal_max_bytes_(config.simple_ha_wal_max_bytes),
      simple_ha_checkpoint_timeout_ms_(
          config.simple_ha_checkpoint_session_timeout_ms),
      simple_ha_restored_client_grace_ms_(
          config.simple_ha_restored_client_grace_ms),
      simple_ha_checkpoint_shard_worker_num_(
          config.simple_ha_checkpoint_shard_worker_num),
      batch_oplog_writer_factory_(
          [](OrderedOpLogWriterConfig writer_config,
             OrderedOpLogWriter::WriteBatchFn write_batch) {
              return std::make_unique<OrderedOpLogWriter>(
                  std::move(writer_config), std::move(write_batch));
          }) {
    ConfigureShardObjectMaps(metadata_shards_);
    if (const size_t buckets = ShardReservedBuckets(); buckets > 0) {
        LOG(INFO) << "metadata_expected_keys=" << FLAGS_metadata_expected_keys
                  << ": a tenant's object map gets " << buckets
                  << " buckets a shard once it holds " << kObjectMapReserveAt
                  << " objects (about "
                  << (buckets * sizeof(void*) * kNumShards) / (1ULL << 20)
                  << " MiB a tenant)";
    }
    if (default_kv_soft_pin_ttl_ > max_kv_soft_pin_ttl_) {
        LOG(ERROR) << "Invalid soft-pin TTL configuration: default="
                   << default_kv_soft_pin_ttl_
                   << ", max=" << max_kv_soft_pin_ttl_;
        throw std::invalid_argument("Invalid soft-pin TTL configuration");
    }

    if (config.enable_simple_ha) {
        // The standby places replicated buffers at their addresses, which
        // only the offset allocator supports (master.cpp checks it first).
        if (config.memory_allocator != BufferAllocatorType::OFFSET) {
            throw std::invalid_argument(
                "Simple HA requires the offset memory allocator");
        }
        if (config.simple_ha_checkpoint_segment_worker_num == 0 ||
            config.simple_ha_checkpoint_segment_worker_num >
                ha::simple_ha::kMaxCheckpointSyncWorkers) {
            throw std::invalid_argument(
                "Simple HA checkpoint segment worker count out of range");
        }
        simple_ha_local_checkpoint_ =
            std::make_shared<ha::simple_ha::LocalCheckpoint>(
                MakeSimpleHAHotStore());
        simple_ha_checkpoint_serve_pool_ =
            std::make_unique<ha::simple_ha::SimpleHACheckpointServePool>(
                std::max<uint32_t>(simple_ha_checkpoint_shard_worker_num_, 1),
                [](size_t depth) {
                    ha::simple_ha::SimpleHAMetrics::instance()
                        .checkpoint_serve_queue_depth.update(
                            static_cast<int64_t>(depth));
                });
        simple_ha_segment_pool_ =
            std::make_unique<ha::simple_ha::SimpleHACheckpointServePool>(
                config.simple_ha_checkpoint_segment_worker_num, nullptr,
                "checkpoint segment worker");
        simple_ha_standby_pool_ =
            std::make_unique<ha::simple_ha::SimpleHACheckpointServePool>(
                std::max<uint32_t>(simple_ha_checkpoint_shard_worker_num_, 1),
                nullptr, "standby worker");
        // An UNMOUNT's replica sweep scans every object; its shards run on
        // the standby's workers.
        simple_ha_local_checkpoint_->SetReplayRunner(
            [pool = simple_ha_standby_pool_.get()](
                std::vector<std::function<void()>> tasks) {
                pool->RunAll(std::move(tasks));
            });
        if (!config.simple_ha_incarnation.empty()) {
            StartSimpleHALeaderLocked(config.simple_ha_incarnation);
        }
    }

    // Initialize HTTP metadata key prefix (read env var once at startup)
    const char* custom_prefix = std::getenv("MC_METADATA_CLUSTER_ID");
    if (custom_prefix && std::strlen(custom_prefix) > 0) {
        http_metadata_prefix_ = "mooncake/" + std::string(custom_prefix);
        if (http_metadata_prefix_.back() != '/') {
            http_metadata_prefix_ += '/';
        }
    } else {
        http_metadata_prefix_ = "mooncake/";
    }
    if (allocation_strategy_type_ == AllocationStrategyType::LOCAL_FIRST) {
        LOG(INFO) << "Local-first allocation strategy enabled";
    }

    const bool use_snapshot_backup_dir = !config.snapshot_backup_dir.empty();
    if (config.enable_snapshot || config.enable_snapshot_restore) {
        try {
            auto object_store_type =
                ParseSnapshotObjectStoreType(config.snapshot_object_store_type);
            snapshot_object_store_ =
                SnapshotObjectStore::Create(object_store_type);
            snapshot_catalog_store_ = CreateSnapshotCatalogStore(config);
        } catch (const std::exception& e) {
            LOG(ERROR) << "Failed to create snapshot stores: " << e.what();
            throw std::runtime_error(
                fmt::format("Failed to create snapshot stores: {}", e.what()));
        }
        // Initialize repository and codec for both save and restore
        snapshot_repository_ = std::make_unique<MasterSnapshotRepository>(
            snapshot_object_store_.get(), snapshot_catalog_store_.get(),
            config.snapshot_backup_dir, use_snapshot_backup_dir);
        snapshot_codec_ = std::make_unique<ha::MasterSnapshotCodec>();
    }

    if (enable_multi_tenants_) {
        auto store = CreateTenantQuotaPolicyStore(
            config.tenant_quota_connector_type,
            config.tenant_quota_connector_uri, cluster_id_);
        if (!store) {
            throw std::invalid_argument(store.error());
        }
        tenant_quota_policy_store_ = std::move(store.value());
    }

    // Read by the restore (client-state.md 3.4).
    client_delist_s_ = config.client_delist_s;
    if (config.enable_snapshot_restore) {
        RestoreState();
    }
    if (enable_multi_tenants_) {
        LoadTenantQuotaPoliciesFromStoreOrThrow();
        RebuildTenantQuotaUsageFromMetadata();
    }
    if (config.enable_snapshot && config.snapshot_retention_count == 0) {
        LOG(ERROR) << "snapshot_retention_count must be greater than 0";
        throw std::invalid_argument("snapshot_retention_count must be > 0");
    }
    if (eviction_ratio_ < 0.0 || eviction_ratio_ > 1.0) {
        LOG(ERROR) << "Eviction ratio must be between 0.0 and 1.0, "
                   << "current value: " << eviction_ratio_;
        throw std::invalid_argument("Invalid eviction ratio");
    }
    if (eviction_high_watermark_ratio_ < 0.0 ||
        eviction_high_watermark_ratio_ > 1.0) {
        LOG(ERROR)
            << "Eviction high watermark ratio must be between 0.0 and 1.0, "
            << "current value: " << eviction_high_watermark_ratio_;
        throw std::invalid_argument("Invalid eviction high watermark ratio");
    }
    // Equal is allowed: eviction_ratio 0 derives the low watermark at the
    // high one.
    if (eviction_low_watermark_ratio_ > eviction_high_watermark_ratio_) {
        LOG(ERROR) << "eviction_low_watermark_ratio must not exceed "
                   << "eviction_high_watermark_ratio, current values: "
                   << eviction_low_watermark_ratio_ << " and "
                   << eviction_high_watermark_ratio_;
        throw std::invalid_argument("Invalid eviction low watermark ratio");
    }
    if (mem_evict_shards_per_round_ == 0 ||
        mem_evict_shards_per_round_ > kNumShards) {
        LOG(ERROR) << "mem_evict_shards_per_round must be in [1, " << kNumShards
                   << "], current value: " << mem_evict_shards_per_round_;
        throw std::invalid_argument("Invalid mem_evict_shards_per_round");
    }
    if (unmount_cleanup_shards_per_round_ == 0 ||
        unmount_cleanup_shards_per_round_ > kNumShards) {
        LOG(ERROR) << "unmount_cleanup_shards_per_round must be in [1, "
                   << kNumShards
                   << "], current value: " << unmount_cleanup_shards_per_round_;
        throw std::invalid_argument("Invalid unmount_cleanup_shards_per_round");
    }

    // Validate offload tuning knobs here (not only via gflags validator),
    // because values loaded from a configuration file bypass the gflags
    // validator chain.
    if (offload_cap_ratio_ < 0.0 || offload_cap_ratio_ > 1.0) {
        LOG(ERROR) << "offload_cap_ratio must be between 0.0 and 1.0, "
                   << "current value: " << offload_cap_ratio_;
        throw std::invalid_argument("Invalid offload_cap_ratio");
    }
    if (offloading_queue_limit_ == 0) {
        LOG(ERROR) << "offloading_queue_limit must be greater than 0";
        throw std::invalid_argument("Invalid offloading_queue_limit");
    }
    if (offloading_queue_limit_ > 100'000'000ULL) {
        LOG(ERROR) << "offloading_queue_limit must be <= 100000000 to avoid "
                   << "overflow when computing offload_cap, current value: "
                   << offloading_queue_limit_;
        throw std::invalid_argument("Invalid offloading_queue_limit");
    }

    if (put_start_release_timeout_sec_ <= put_start_discard_timeout_sec_) {
        LOG(ERROR) << "put_start_release_timeout="
                   << put_start_release_timeout_sec_.count()
                   << " must be larger than put_start_discard_timeout_sec="
                   << put_start_discard_timeout_sec_.count();
        throw std::invalid_argument(
            "put_start_release_timeout must be larger than "
            "put_start_discard_timeout_sec");
    }

#ifdef USE_NOF
    if (nof_heartbeat_interval_sec_.count() <= 0) {
        LOG(ERROR) << "nof_heartbeat_interval_sec must be positive, current "
                   << nof_heartbeat_interval_sec_.count();
        throw std::invalid_argument("Invalid nof heartbeat interval");
    }
    if (nof_heartbeat_probe_timeout_ms_.count() <= 0) {
        LOG(ERROR) << "nof_heartbeat_probe_timeout_ms must be positive, "
                   << "current " << nof_heartbeat_probe_timeout_ms_.count();
        throw std::invalid_argument("Invalid nof heartbeat probe timeout");
    }
    if (nof_heartbeat_failures_threshold_ == 0) {
        LOG(ERROR) << "nof_heartbeat_failures_threshold must be positive";
        throw std::invalid_argument("Invalid nof heartbeat failure threshold");
    }

    nof_probe_fn_ = [](const std::string& te_endpoint, uint32_t timeout_ms,
                       std::string* error_reason) {
        return SpdkWrapper::GetInstance().ProbeNofSegment(
            te_endpoint, timeout_ms, error_reason);
    };
#endif

    // Offload-on-evict: defer LOCAL_DISK offload to eviction time
    offload_on_evict_ = enable_offload_ && config.offload_on_evict;
    evict_disk_if_idle_ = config.evict_disk_if_idle;
    if (offload_on_evict_) {
        LOG(INFO) << "Offload-on-evict mode enabled: DRAM offload to "
                     "LOCAL_DISK will occur at eviction time instead of "
                     "PutEnd";
        offload_force_evict_ = config.offload_force_evict;
        if (offload_force_evict_) {
            LOG(INFO) << "Force-evict enabled: objects exceeding offload "
                         "cap will be evicted without disk offload";
        }
    }

    // Skip-offload key suffixes: parse the comma-separated list once
    // (entries trimmed, empty ones dropped).
    skip_offload_key_suffixes_ =
        ParseKeySuffixList(config.skip_offload_key_suffixes);
    if (!skip_offload_key_suffixes_.empty()) {
        if (!enable_offload_) {
            // Only when it was configured: the flag is on by default, and
            // a master without offload did not ask for anything. Compared
            // after parsing, so that the built-in default written with other
            // spacing stays quiet too.
            static const std::vector<std::string> kDefault =
                ParseKeySuffixList(kDefaultSkipOffloadKeySuffixes);
            if (skip_offload_key_suffixes_ != kDefault) {
                LOG(WARNING) << "skip_offload_key_suffixes is set but has no "
                                "effect: it needs enable_offload";
            }
        } else {
            std::string joined;
            for (const auto& suffix : skip_offload_key_suffixes_) {
                if (!joined.empty()) {
                    joined += ", ";
                }
                joined += suffix;
            }
            LOG(INFO) << "Skip-offload key suffixes: a key ending in ["
                      << joined
                      << "] never offloads; it lives in the memory tier only";
        }
    }

    // Cross-host replicas: the second replica is only allocated on a host
    // whose client offloads to a local disk, and is offloaded at PutEnd.
    // mem1_ssd_ecN allocates as off and protects the SSD tier by erasure
    // coding across hosts (erasure-coding.md); it is turned off in the same
    // cases, and with enable_oplog.
    cross_host_replica_mode_ = config.cross_host_replica_mode;
    second_memory_drop_queue_limit_ = config.mem1_ssd2_drop_queue_limit;
    ec_max_stripe_width_ = config.ec_max_stripe_width;
    ec_min_stripe_width_ = config.ec_min_stripe_width;
    ec_rebuild_read_bytes_per_host_ = config.ec_rebuild_read_bytes_per_host;
    ec_fault_domain_ = config.ec_fault_domain;
    // Configuration errors (master.cpp checks the flags the same way,
    // CheckEcConfig), not unmet conditions: refused in every mode.
    if (cross_host_replica_mode_ == CrossHostReplicaMode::MEM1_SSD_EC &&
        (ec_max_stripe_width_ < kMinEcMaxStripeWidth ||
         ec_max_stripe_width_ > kMaxEcMaxStripeWidth)) {
        LOG(ERROR) << "mem1_ssd_ecN needs an N of " << kMinEcMaxStripeWidth
                   << " to " << kMaxEcMaxStripeWidth
                   << ", current value: " << ec_max_stripe_width_;
        throw std::invalid_argument("Invalid ec_max_stripe_width");
    }
    const uint32_t ec_width_limit =
        cross_host_replica_mode_ == CrossHostReplicaMode::MEM1_SSD_EC
            ? ec_max_stripe_width_
            : kMaxEcMaxStripeWidth;
    if (ec_min_stripe_width_ < 1 || ec_min_stripe_width_ > ec_width_limit) {
        LOG(ERROR) << "ec_min_stripe_width must be in [1, " << ec_width_limit
                   << "], current value: " << ec_min_stripe_width_;
        throw std::invalid_argument("Invalid ec_min_stripe_width");
    }
    if (ec_rebuild_read_bytes_per_host_ == 0) {
        LOG(ERROR) << "ec_rebuild_read_bytes_per_host must be positive";
        throw std::invalid_argument("Invalid ec_rebuild_read_bytes_per_host");
    }
    if (cross_host_replica_mode_ != CrossHostReplicaMode::OFF) {
        const char* off_reason = nullptr;
        if (allocation_strategy_type_ == AllocationStrategyType::CXL) {
            off_reason = "allocation_strategy=cxl has a single allocator";
        } else if (!enable_offload_) {
            off_reason = "it needs enable_offload";
        } else if (offload_on_evict_) {
            off_reason = "offload_on_evict does not offload at PutEnd";
        } else if (cross_host_replica_mode_ ==
                       CrossHostReplicaMode::MEM1_SSD_EC &&
                   enable_oplog_) {
            // The oplog carries the replicas as the client protocol does,
            // without the values' locations (erasure-coding.md 4.2).
            off_reason = "it does not run with enable_oplog";
        }
        if (off_reason != nullptr) {
            LOG(WARNING) << "cross_host_replica_mode="
                         << ToString(cross_host_replica_mode_,
                                     ec_max_stripe_width_)
                         << " has no effect: " << off_reason;
            cross_host_replica_mode_ = CrossHostReplicaMode::OFF;
        } else if (cross_host_replica_mode_ ==
                       CrossHostReplicaMode::MEM1_SSD2 &&
                   enable_oplog_) {
            // With the oplog a removed replica is persisted first; the
            // deferred drop of the second memory replica does not do that.
            LOG(WARNING) << "cross_host_replica_mode=mem1_ssd2 runs as "
                            "mem2_ssd2: the second memory replica is not "
                            "dropped with enable_oplog";
            cross_host_replica_mode_ = CrossHostReplicaMode::MEM2_SSD2;
        } else if (IsEcMode()) {
            LOG(INFO) << "cross_host_replica_mode="
                      << ToString(cross_host_replica_mode_,
                                  ec_max_stripe_width_)
                      << ", ec_min_stripe_width=" << ec_min_stripe_width_
                      << ", ec_rebuild_read_bytes_per_host="
                      << ec_rebuild_read_bytes_per_host_
                      << ", ec_fault_domain=" << ToString(ec_fault_domain_);
        } else {
            LOG(INFO)
                << "cross_host_replica_mode="
                << ToString(cross_host_replica_mode_)
                << (cross_host_replica_mode_ == CrossHostReplicaMode::MEM1_SSD2
                        ? ", mem1_ssd2_drop_queue_limit=" +
                              std::to_string(second_memory_drop_queue_limit_)
                        : "");
        }
    }

    // Promotion-on-hit: when Get observes a LOCAL_DISK-only key, queue an
    // async copy back to MEMORY. Only meaningful when offload is enabled
    // (otherwise no LOCAL_DISK replicas exist in the first place).
    promotion_on_hit_ = enable_offload_ && config.promotion_on_hit;
    promotion_admission_threshold_ = config.promotion_admission_threshold;
    promotion_queue_limit_ = config.promotion_queue_limit;
    promotion_max_per_heartbeat_ = config.promotion_max_per_heartbeat;
    // Clamp to >=1: 0 would make PromotionObjectHeartbeat return an empty
    // batch every call, silently disabling promotion delivery.
    if (promotion_max_per_heartbeat_ == 0) {
        promotion_max_per_heartbeat_ = 1;
    }
    // Defense-in-depth clamp: master.cpp clamps threshold into [1, 255]
    // at flag-parse time, but direct MasterServiceConfig construction
    // (tests, embedded users) bypasses that. Without the clamp here,
    // threshold=0 would silently bypass the frequency gate entirely
    // (freq < 0 is never true for uint8_t).
    if (promotion_admission_threshold_ == 0) {
        promotion_admission_threshold_ = 1;
    } else if (promotion_admission_threshold_ > 255) {
        promotion_admission_threshold_ = 255;
    }
    if (config.promotion_on_hit && !enable_offload_) {
        LOG(WARNING) << "promotion_on_hit=true was requested but "
                     << "enable_offload=false; promotion is silently "
                     << "disabled because it requires offload to produce "
                     << "LOCAL_DISK replicas. Set enable_offload=true to "
                     << "use this feature.";
    }
    if (promotion_on_hit_) {
        promotion_sketch_ = std::make_unique<CountMinSketch>();
        LOG(INFO) << "Promotion-on-hit mode enabled: LOCAL_DISK-only Gets "
                     "will queue async promotion to MEMORY (threshold="
                  << promotion_admission_threshold_
                  << ", queue_limit=" << promotion_queue_limit_
                  << ", max_per_heartbeat=" << promotion_max_per_heartbeat_
                  << ")";
    }

    if (config.dynamic_replication_mode == "observe") {
        dynamic_replication_mode_ = DynamicReplicationMode::kObserve;
    } else if (config.dynamic_replication_mode == "enforce") {
        dynamic_replication_mode_ = DynamicReplicationMode::kEnforce;
    } else {
        dynamic_replication_mode_ = DynamicReplicationMode::kOff;
    }
    dynamic_replication_heat_window_seconds_ =
        std::max<uint32_t>(1, config.dynamic_replication_heat_window_seconds);
    dynamic_replication_admission_qps_threshold_ =
        config.dynamic_replication_admission_qps_threshold > 0.0
            ? config.dynamic_replication_admission_qps_threshold
            : 0.8;
    dynamic_replication_max_memory_replicas_ =
        std::max<size_t>(1, config.dynamic_replication_max_memory_replicas);
    if (DynamicReplicationEnabled()) {
        LOG(INFO) << "Dynamic MEMORY replication mode enabled: mode="
                  << config.dynamic_replication_mode << ", heat_window_seconds="
                  << dynamic_replication_heat_window_seconds_
                  << ", admission_qps_threshold="
                  << dynamic_replication_admission_qps_threshold_
                  << ", max_memory_replicas="
                  << dynamic_replication_max_memory_replicas_;
    }

    InitDfsAllocatorFromEnvironment(config);
    kv_event_publisher_ =
        std::make_unique<KvEventPublisher>(BuildKvEventConfig(config));

    if (enable_oplog_ && !cluster_id_.empty()) {
#ifdef STORE_USE_ETCD
        if (config.ha_backend_connstring.empty()) {
            LOG(INFO) << "Skipping automatic batch-record OpLog writer "
                         "initialization; no HA backend connstring configured";
        } else {
            ErrorCode connect_err = EtcdHelper::ConnectToEtcdStoreClient(
                config.ha_backend_connstring.c_str());
            if (connect_err != ErrorCode::OK) {
                throw std::runtime_error(fmt::format(
                    "failed to connect HA batch-record OpLog writer to etcd: "
                    "{}",
                    toString(connect_err)));
            }
            auto backend = std::make_shared<EtcdHaKvBackend>();
            ErrorCode err = InitializeBatchOpLogWriter(std::move(backend));
            if (err != ErrorCode::OK) {
                throw std::runtime_error(fmt::format(
                    "failed to create HA batch-record OpLog writer: {}",
                    toString(err)));
            }
        }
#else
        if (config.ha_backend_connstring.empty()) {
            LOG(INFO) << "Skipping automatic batch-record OpLog writer "
                         "initialization; no HA backend connstring configured";
        } else {
            throw std::runtime_error(
                "failed to create HA batch-record OpLog writer: ETCD support "
                "not compiled in");
        }
#endif
    }

    eviction_running_ = true;
    eviction_thread_ = std::thread(&MasterService::EvictionThreadFunc, this);
    VLOG(1) << "action=start_eviction_thread";

    // Start client monitor thread in all modes so TTL/heartbeat works
    client_monitor_running_ = true;
    client_monitor_thread_ =
        std::thread(&MasterService::ClientMonitorFunc, this);
    VLOG(1) << "action=start_client_monitor_thread";

#ifdef USE_NOF
    nof_heartbeat_running_ = true;
    nof_heartbeat_thread_ =
        std::thread(&MasterService::NofHeartbeatThreadFunc, this);
    VLOG(1) << "action=start_nof_heartbeat_thread";
#endif

    // Start task cleanup thread
    task_cleanup_running_ = true;
    task_cleanup_thread_ =
        std::thread(&MasterService::TaskCleanupThreadFunc, this);
    VLOG(1) << "action=start_task_cleanup_thread";

    // NOTE: The async HTTP metadata cleanup worker is started lazily in
    // setHttpMetadataRemoteUrl() once http_metadata_remote_ is initialized,
    // since that happens after this constructor returns (in
    // WrappedMasterService).

    job_dispatch_running_ = true;
    job_dispatch_thread_ =
        std::thread(&MasterService::JobDispatchThreadFunc, this);
    VLOG(1) << "action=start_job_dispatch_thread";

    dynamic_replication_admission_running_ = true;
    dynamic_replication_admission_thread_ = std::thread(
        &MasterService::DynamicReplicationAdmissionThreadFunc, this);
    VLOG(1) << "action=start_dynamic_replication_admission_thread";

    if (!root_fs_dir_.empty()) {
        use_disk_replica_ = true;
        if (config.global_file_segment_size ==
            std::numeric_limits<int64_t>::max()) {
            MasterMetricManager::instance().set_dfs_capacity_unlimited(true);
        } else {
            MasterMetricManager::instance().inc_total_file_capacity(
                config.global_file_segment_size);
        }
    }

    if (config.enable_snapshot && !enable_oplog_) {
        if (memory_allocator_type_ == BufferAllocatorType::OFFSET) {
            // Initialize and start snapshot manager
            MasterSnapshotManagerOptions snapshot_options;
            snapshot_options.snapshot_interval_seconds =
                config.snapshot_interval_seconds;
            snapshot_options.snapshot_child_timeout_seconds =
                config.snapshot_child_timeout_seconds;
            snapshot_options.snapshot_retention_count =
                config.snapshot_retention_count;
            snapshot_options.snapshot_backup_dir = config.snapshot_backup_dir;
            snapshot_options.use_snapshot_backup_dir = use_snapshot_backup_dir;

            snapshot_manager_ = std::make_unique<MasterSnapshotManager>(
                this, snapshot_options, snapshot_mutex_,
                snapshot_object_store_.get(), snapshot_catalog_store_.get());
            snapshot_manager_->Start();
        }
    } else if (config.enable_snapshot && enable_oplog_) {
        LOG(INFO) << "Skipping primary snapshot generation in batch-record "
                     "OpLog mode; snapshots are owned by standby";
    }

    if (config.enable_cxl) {
        allocation_strategy_ = std::make_shared<CxlAllocationStrategy>();
        segment_manager_.initializeCxlAllocator(config.cxl_path,
                                                config.cxl_size);
        VLOG(1) << "action=start_cxl_global_allocator";
    }

    MasterMetricManager::instance().set_active_clients(0);

    // The EC bucket manager runs on the node that serves: this one, unless
    // it is a Simple HA standby (StartSimpleHALeader starts one then).
    if (IsEcMode() && (!config.enable_simple_ha || LoadSimpleHAWal())) {
        StartEcBucketManager();
    }
}

void MasterService::InitDfsAllocatorFromEnvironment(
    const MasterServiceConfig& config) {
    enable_dfs_ = Environ::GetBool(
        "MOONCAKE_ENABLE_DFS", Environ::GetBool("MOONCAKE_DFS_ENABLED", false));
    if (!enable_dfs_) return;

    if (config.enable_snapshot || config.enable_snapshot_restore ||
        enable_oplog_) {
        LOG(ERROR) << "DFS cannot be enabled with snapshot or oplog recovery "
                      "until DFS allocator state restoration is supported";
        throw std::invalid_argument(
            "DFS is incompatible with snapshot/oplog recovery");
    }

    const auto dfs_config = DistributedStorageConfig::FromEnvironment();
    if (!dfs_config.single_tenant) {
        LOG(ERROR) << "Currently, DFS backend is not supported in "
                      "multi-tenant mode";
        enable_dfs_ = false;
        return;
    }

    dfs_allocator_ = std::make_unique<DfsGlobalAllocator>();
    auto init_result = dfs_allocator_->Init(dfs_config);
    if (!init_result) {
        LOG(ERROR) << "Failed to initialize DFS allocator, error="
                   << init_result.error() << ", config={"
                   << dfs_config.FormatStr() << "}";
        dfs_allocator_.reset();
        enable_dfs_ = false;
        return;
    }

    LOG(INFO) << "DFS allocator initialized, config={" << dfs_config.FormatStr()
              << "}";
}

std::unique_ptr<ha::SnapshotCatalogStore>
MasterService::CreateSnapshotCatalogStore(const MasterServiceConfig& config) {
    auto catalog_kind =
        ParseSnapshotCatalogKind(config.snapshot_catalog_store_type);
    if (!catalog_kind) {
        throw std::invalid_argument(catalog_kind.error());
    }

    switch (catalog_kind.value()) {
        case SnapshotCatalogBackendKind::kEmbedded:
            return std::make_unique<
                ha::backends::embedded::EmbeddedSnapshotCatalogStore>(
                snapshot_object_store_.get(), cluster_id_);
        case SnapshotCatalogBackendKind::kRedis: {
#ifndef STORE_USE_REDIS
            throw std::invalid_argument(
                "redis snapshot catalog store is unavailable in the current "
                "build");
#else
            const auto connstring =
                !config.snapshot_catalog_store_connstring.empty()
                    ? config.snapshot_catalog_store_connstring
                    : config.ha_backend_connstring;
            if (connstring.empty()) {
                throw std::invalid_argument(
                    "redis snapshot catalog store requires a connection "
                    "string");
            }
            return std::make_unique<
                ha::backends::redis::RedisSnapshotCatalogStore>(
                snapshot_object_store_.get(), connstring, cluster_id_);
#endif
        }
    }

    throw std::invalid_argument("unknown snapshot catalog store type");
}

MasterService::~MasterService() {
    // Its thread reads the local disk registrations.
    StopEcBucketManager();
    // Answer the queued requests that carry their keys while the RPC server
    // they came through still exists: each holds its connection.
    RefuseKeyedRequests();
    // Answer the PullWal requests parked on a WAL still serving while the
    // service is whole: their answers redo the pull on this service.
    if (const auto wal = LoadSimpleHAWal()) {
        wal->ClosePullWaiters();
    }
    // Run the queued checkpoint chunks while the service is whole: they read
    // its shards.
    simple_ha_checkpoint_serve_pool_.reset();
    // The sync controllers are gone (the node is destroyed first), so the
    // standby's workers are idle; the local checkpoint outlives them.
    if (simple_ha_local_checkpoint_) {
        simple_ha_local_checkpoint_->SetReplayRunner({});
    }
    simple_ha_standby_pool_.reset();
    simple_ha_segment_pool_.reset();
    if (ordered_oplog_writer_) {
        ordered_oplog_writer_->Stop();
    }

    // Stop and join the threads
    eviction_running_ = false;
    WakeEvictionThread();
    client_monitor_running_ = false;

    // Stop snapshot manager (non-blocking)
    if (snapshot_manager_) {
        snapshot_manager_->Stop();
    }

    task_cleanup_running_ = false;
    job_dispatch_running_ = false;
    dynamic_replication_admission_running_ = false;
    http_metadata_cleanup_running_ = false;
    graceful_unmount_scheduler_.Stop();
#ifdef USE_NOF
    nof_heartbeat_running_ = false;
#endif

    // Wake sleepers so join() doesn't block for long sleep intervals.
    task_cleanup_cv_.notify_all();
    dynamic_replication_admission_cv_.notify_all();
    http_metadata_cleanup_cv_.notify_all();

    if (eviction_thread_.joinable()) {
        eviction_thread_.join();
    }
    if (client_monitor_thread_.joinable()) {
        client_monitor_thread_.join();
    }
#ifdef USE_NOF
    if (nof_heartbeat_thread_.joinable()) {
        nof_heartbeat_thread_.join();
    }
#endif
    if (task_cleanup_thread_.joinable()) {
        task_cleanup_thread_.join();
    }
    if (http_metadata_cleanup_thread_.joinable()) {
        http_metadata_cleanup_thread_.join();
    }
    if (job_dispatch_thread_.joinable()) {
        job_dispatch_thread_.join();
    }
    if (dynamic_replication_admission_thread_.joinable()) {
        dynamic_replication_admission_thread_.join();
    }

    // Reset snapshot manager after all other threads have joined
    // This triggers the destructor which joins the snapshot thread
    if (snapshot_manager_) {
        snapshot_manager_.reset();
    }
    for (const auto& [segment, bytes] : standby_accounted_memory_bytes_) {
        MasterMetricManager::instance().dec_allocated_mem_size(
            segment, static_cast<int64_t>(bytes));
        MasterMetricManager::instance().remove_segment_metrics(segment);
    }

    // Segments still mounted here never went through CommitUnmountSegment;
    // release their capacity contribution so the process-lifetime
    // MasterMetricManager stays consistent when the next leadership term
    // constructs a fresh MasterService and the clients remount.
    segment_manager_.releaseCapacityMetrics();
    MasterMetricManager::instance().set_active_clients(0);
    // The hot standby store refers to this service; drop its records while
    // the service is whole, in case the local checkpoint outlives it.
    if (simple_ha_local_checkpoint_) {
        simple_ha_local_checkpoint_->Clear();
    }
}

ErrorCode MasterService::SetBatchOpLogBackendForTesting(
    std::shared_ptr<HaKvBackend> backend) {
    return InitializeBatchOpLogWriter(std::move(backend));
}

void MasterService::SetBatchOpLogWriterFactoryForTesting(
    BatchOpLogWriterFactory factory) {
    assert(factory);
    assert(!ordered_oplog_writer_);
    batch_oplog_writer_factory_ = std::move(factory);
}

void MasterService::RunBatchEvictForTesting(double evict_ratio_target,
                                            double evict_ratio_lowerbound) {
    BatchEvict(evict_ratio_target, evict_ratio_lowerbound);
}

void MasterService::RunNoFBatchEvictForTesting(double evict_ratio_target,
                                               double evict_ratio_lowerbound) {
    NoFBatchEvict(evict_ratio_target, evict_ratio_lowerbound);
}

void MasterService::RunDfsEvictionForTesting() { RunDfsEviction(); }

void MasterService::SetNoFProbeFnForTesting(NoFProbeFn fn) {
#ifdef USE_NOF
    std::lock_guard<std::mutex> lock(nof_probe_fn_mutex_);
    if (fn) {
        nof_probe_fn_ = std::move(fn);
        return;
    }
    nof_probe_fn_ = [](const std::string& te_endpoint, uint32_t timeout_ms,
                       std::string* error_reason) {
        return SpdkWrapper::GetInstance().ProbeNofSegment(
            te_endpoint, timeout_ms, error_reason);
    };
#else
    (void)fn;
#endif
}

size_t MasterService::GetMountedNoFSegmentCountForTesting() {
    std::vector<MountedNoFSegmentSnapshot> mounted_segments;
    nof_segment_manager_.GetMountedSegmentsSnapshot(mounted_segments);
    return mounted_segments.size();
}

bool MasterService::IsNoFSegmentMountedForTesting(const UUID& segment_id) {
    std::vector<MountedNoFSegmentSnapshot> mounted_segments;
    nof_segment_manager_.GetMountedSegmentsSnapshot(mounted_segments);
    return std::any_of(
        mounted_segments.begin(), mounted_segments.end(),
        [&segment_id](const MountedNoFSegmentSnapshot& snapshot) {
            return snapshot.segment_id == segment_id &&
                   snapshot.status == SegmentStatus::OK;
        });
}

std::optional<uint32_t> MasterService::GetNoFHeartbeatFailureCountForTesting(
    const UUID& segment_id) {
    std::lock_guard<std::mutex> lock(nof_heartbeat_mutex_);
    auto it = nof_heartbeat_states_.find(segment_id);
    if (it == nof_heartbeat_states_.end()) {
        return std::nullopt;
    }
    return it->second.consecutive_failures;
}

TieredStorageUsageSnapshot MasterService::GetStorageUsageSnapshot() const {
    return {
        .memory = segment_manager_.GetMemoryUsageSnapshot(),
        .nof = nof_segment_manager_.GetUsageSnapshot(),
    };
}

bool MasterService::IsTenantQuotaEnabled() const {
    return enable_multi_tenants_;
}

std::vector<TenantQuotaSnapshot> MasterService::ListTenantQuotaSnapshots()
    const {
    return tenant_quota_table_.ListTenantSnapshots();
}

std::optional<TenantQuotaSnapshot> MasterService::GetTenantQuotaSnapshot(
    const TenantId& tenant_id) const {
    assert(tenant_id.IsValid());
    return tenant_quota_table_.GetTenantSnapshot(tenant_id);
}

tl::expected<TenantQuotaSnapshot, ErrorCode>
MasterService::UpsertTenantQuotaPolicy(const TenantId& tenant_id,
                                       uint64_t requested_quota_bytes) {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    assert(tenant_id.IsValid());
    if (!enable_multi_tenants_) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (requested_quota_bytes == 0 ||
        requested_quota_bytes > TenantQuotaAccount::kMaxChargedBytes) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::lock_guard<std::mutex> policy_lock(tenant_quota_policy_mutex_);
    auto policy = BuildTenantQuotaPolicySnapshot();
    policy.tenant_quotas[tenant_id.value()] = requested_quota_bytes;
    auto save_result = tenant_quota_policy_store_->Save(policy);
    if (!save_result) {
        LOG(ERROR) << "failed to save tenant quota policy: "
                   << save_result.error();
        return tl::make_unexpected(ErrorCode::PERSISTENT_FAIL);
    }
    ApplyTenantQuotaPolicies(policy);
    auto result_snapshot = GetTenantQuotaSnapshot(tenant_id);
    if (!result_snapshot.has_value()) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return result_snapshot.value();
}

tl::expected<std::optional<TenantQuotaSnapshot>, ErrorCode>
MasterService::DeleteTenantQuotaPolicy(const TenantId& tenant_id) {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    assert(tenant_id.IsValid());
    if (!enable_multi_tenants_) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }

    std::lock_guard<std::mutex> policy_lock(tenant_quota_policy_mutex_);
    auto policy = BuildTenantQuotaPolicySnapshot();
    auto policy_it = policy.tenant_quotas.find(tenant_id.value());
    if (policy_it == policy.tenant_quotas.end()) {
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }
    const uint64_t requested_quota_bytes = policy_it->second;

    auto restore_policy = [&] {
        std::lock_guard<std::mutex> recompute_lock(
            tenant_quota_recompute_mutex_);
        const uint64_t capacity = GetTenantQuotaAllocatableCapacityBytes();
        auto result = tenant_quota_table_.UpsertTenantPolicy(
            tenant_id, requested_quota_bytes, capacity);
        if (!result) {
            LOG(ERROR) << "failed to restore tenant quota policy tenant="
                       << tenant_id.value();
        }
    };

    auto disable_result =
        tenant_quota_table_.DisableTenantPolicyIfEmpty(tenant_id);
    if (!disable_result) {
        return tl::make_unexpected(disable_result.error() ==
                                           TenantQuotaError::kTenantNotEmpty
                                       ? ErrorCode::TENANT_NOT_EMPTY
                                       : ErrorCode::OBJECT_NOT_FOUND);
    }

    if (TenantHasObjects(tenant_id)) {
        restore_policy();
        return tl::make_unexpected(ErrorCode::TENANT_NOT_EMPTY);
    }

    policy.tenant_quotas.erase(policy_it);
    auto save_result = tenant_quota_policy_store_->Save(policy);
    if (!save_result) {
        restore_policy();
        LOG(ERROR) << "failed to save tenant quota policy: "
                   << save_result.error();
        return tl::make_unexpected(ErrorCode::PERSISTENT_FAIL);
    }
    ApplyTenantQuotaPolicies(policy);
    return GetTenantQuotaSnapshot(tenant_id);
}

auto MasterService::MountSegment(const Segment& segment, const UUID& client_id)
    -> tl::expected<void, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    ErrorCode mount_result = ErrorCode::OK;
    {
        std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
        ScopedSegmentAccess segment_access =
            segment_manager_.getSegmentAccess();

        // Tell the client monitor thread to start timing for this client. To
        // avoid the following undesired situations, this message must be sent
        // after locking the segment mutex and before the mounting operation
        // completes:
        // 1. Sending the message before the lock: the client expires and
        // unmouting invokes before this mounting are completed, which prevents
        // this segment being able to be unmounted forever;
        // 2. Sending the message after mounting the segment: After mounting
        // this segment, when trying to push id to the queue, the queue is
        // already full. However, at this point, the message must be sent,
        // otherwise this client cannot be monitored and expired.
        {
            PodUUID pod_client_id;
            pod_client_id.first = client_id.first;
            pod_client_id.second = client_id.second;
            if (!client_ping_queue_.push(pod_client_id)) {
                client_ping_queue_overflowed_.store(true,
                                                    std::memory_order_relaxed);
                LOG(ERROR) << "segment_name=" << segment.name
                           << ", error=client_ping_queue_full";
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
        }

        LOG(INFO) << "client_id=" << client_id
                  << ", action=mount_segment, segment_name=" << segment.name;

        auto err = segment_access.MountSegment(segment, client_id);
        if (err == ErrorCode::SEGMENT_ALREADY_EXISTS) {
            // Return OK because this is an idempotent operation
            mount_result = err;
        } else if (err != ErrorCode::OK) {
            return tl::make_unexpected(err);
        }
        AppendSimpleHASegmentMount(MakeSimpleHASegmentRecord(
            segment, client_id, ha::simple_ha::SegmentKind::kMemory));
    }

    if (enable_oplog_ && ordered_oplog_writer_) {
        SegmentMountOp op;
        op.segment_name = segment.name;
        op.transport_endpoint = segment.te_endpoint;
        op.capacity = segment.size;
        op.is_memory_segment = true;
        op.file_path.clear();
        auto bytes = struct_pack::serialize(op);
        PersistSegmentOpForHAOrEnqueue("MountSegment", OpType::SEGMENT_MOUNT,
                                       segment.te_endpoint,
                                       std::string(bytes.begin(), bytes.end()));
    }
    UpdateClientHostId(client_id, segment.host_id);
    if (mount_result == ErrorCode::OK) {
        RecomputeTenantEffectiveQuotas();
    }
    return {};
}

auto MasterService::MountNoFSegment(const NoFSegment& segment,
                                    const UUID& client_id)
    -> tl::expected<void, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
#ifndef USE_NOF
    LOG(ERROR) << "client_id=" << client_id << ", segment_name=" << segment.name
               << ", error=nof_pool_disabled";
    return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
#else
    ScopedNoFSegmentAccess nof_segment_access =
        nof_segment_manager_.getNoFSegmentAccess();

    LOG(INFO) << "NoF segment mount: "
              << "client_id=" << client_id
              << ", action=mount_segment, segment_name=" << segment.name;

    auto err = nof_segment_access.MountSegment(segment, client_id);
    if (err == ErrorCode::SEGMENT_ALREADY_EXISTS) {
        // Return OK because this is an idempotent operation
        return {};
    } else if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }
    AppendSimpleHASegmentMount(
        MakeSimpleHASegmentRecord(segment, client_id));
    return {};
#endif
}

ErrorCode MasterService::ValidateStandbyRemountSegment(
    const Segment& segment) const {
    const StandbySegmentInfo* match = nullptr;
    for (const auto& standby : standby_memory_segments_) {
        if (standby.transport_endpoint == segment.te_endpoint ||
            standby.segment_name == segment.name) {
            if (match != nullptr && match != &standby) {
                return ErrorCode::INVALID_PARAMS;
            }
            match = &standby;
        }
    }
    if (match != nullptr && segment.protocol == "cxl") {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_MODE;
    }
    if (match != nullptr && (match->segment_name != segment.name ||
                             match->transport_endpoint != segment.te_endpoint ||
                             match->capacity != segment.size)) {
        return ErrorCode::INVALID_PARAMS;
    }
    return ErrorCode::OK;
}

auto MasterService::ReMountSegment(const std::vector<Segment>& segments,
                                   const UUID& client_id)
    -> tl::expected<void, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    {
        std::unique_lock<std::shared_mutex> client_lock(client_mutex_,
                                                        std::defer_lock);
        std::unique_lock<std::shared_mutex> snapshot_lock(snapshot_mutex_,
                                                          std::defer_lock);
        {
            SnapshotExclusiveWait wait(this, "ReMountSegment");
            LockClientThenSnapshotExclusive(client_lock, snapshot_lock);
        }
        for (const auto& segment : segments) {
            if (!segment.host_id.empty()) {
                client_host_id_[client_id] = segment.host_id;
                break;
            }
        }
        {
            auto segment_access = segment_manager_.getSegmentAccess();
            for (const auto& segment : segments) {
                auto standby_validation =
                    ValidateStandbyRemountSegment(segment);
                if (standby_validation != ErrorCode::OK) {
                    return tl::make_unexpected(standby_validation);
                }
                auto validation =
                    segment_access.ValidateRemountSegment(segment, client_id);
                if (validation != ErrorCode::OK) {
                    return tl::make_unexpected(validation);
                }
            }
        }
        // A client restored by a Simple HA promotion is already in
        // ok_client_ but still has to remount once.
        if (ok_client_.contains(client_id) &&
            !simple_ha_pending_remount_clients_.contains(client_id)) {
            LOG(WARNING) << "client_id=" << client_id
                         << ", warn=client_already_remounted";
            // Return OK because this is an idempotent operation
            return {};
        }

        struct SegmentRestore {
            Segment segment;
            std::shared_ptr<BufferAllocatorBase> old_allocator;
            std::shared_ptr<BufferAllocatorBase> restored_allocator;
            std::vector<Replica*> replicas;
            std::vector<AllocatedBuffer::Descriptor> descriptors;
            std::vector<std::unique_ptr<AllocatedBuffer>> buffers;
            uint64_t imported_size{0};
        };
        std::vector<SegmentRestore> restores;
        restores.reserve(segments.size());
        std::vector<bool> segment_existed(segments.size());
        auto rollback_new_segments = [&] {
            ScopedSegmentAccess segment_access =
                segment_manager_.getSegmentAccess();
            for (size_t i = 0; i < segments.size(); ++i) {
                if (segment_existed[i] ||
                    !segment_access.GetAllocator(segments[i].id)) {
                    continue;
                }
                size_t capacity = 0;
                if (segment_access.PrepareUnmountSegment(
                        segments[i].id, capacity) != ErrorCode::OK) {
                    LOG(ERROR) << "segment_name=" << segments[i].name
                               << ", error=remount_rollback_prepare_failed";
                    continue;
                }
                if (segment_access.CommitUnmountSegment(
                        segments[i].id, client_id, capacity) != ErrorCode::OK) {
                    LOG(ERROR) << "segment_name=" << segments[i].name
                               << ", error=remount_rollback_commit_failed";
                }
            }
        };
        auto fail_remount =
            [&](ErrorCode error) -> tl::expected<void, ErrorCode> {
            rollback_new_segments();
            return tl::make_unexpected(error);
        };

        ErrorCode remount_error = ErrorCode::OK;
        {
            ScopedSegmentAccess segment_access =
                segment_manager_.getSegmentAccess();
            for (size_t i = 0; i < segments.size(); ++i) {
                segment_existed[i] =
                    segment_access.GetAllocator(segments[i].id) != nullptr;
            }

            // Tell the client monitor thread to start timing for this client.
            // To avoid the following undesired situations, this message must be
            // sent after locking the segment mutex or client mutex and before
            // the remounting operation completes:
            // 1. Sending the message before the lock: the client expires and
            // unmouting invokes before this remounting are completed, which
            // prevents this segment being able to be unmounted forever;
            // 2. Sending the message after remounting the segments: After
            // remounting these segments, when trying to push id to the queue,
            // the queue is already full. However, at this point, the message
            // must be sent, otherwise this client cannot be monitored and
            // expired.
            PodUUID pod_client_id;
            pod_client_id.first = client_id.first;
            pod_client_id.second = client_id.second;
            if (!client_ping_queue_.push(pod_client_id)) {
                client_ping_queue_overflowed_.store(true,
                                                    std::memory_order_relaxed);
                LOG(ERROR) << "client_id=" << client_id
                           << ", error=client_ping_queue_full";
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }

            remount_error = segment_access.ReMountSegment(segments, client_id);
            if (remount_error == ErrorCode::OK) {
                for (const auto& segment : segments) {
                    auto allocator = segment_access.GetAllocator(segment.id);
                    Segment authoritative;
                    if (!allocator ||
                        !segment_access.GetSegment(segment.id, authoritative)) {
                        remount_error = ErrorCode::INTERNAL_ERROR;
                        break;
                    }
                    restores.push_back({std::move(authoritative),
                                        std::move(allocator),
                                        nullptr,
                                        {},
                                        {},
                                        {},
                                        0});
                }
            }
        }
        if (remount_error != ErrorCode::OK) {
            return fail_remount(remount_error);
        }

        bool ambiguous_endpoint = false;
        bool unsupported_cxl = false;
        // With the ObjectMap holding each, for its memory list.
        struct AffectedObject {
            const ObjectMap* objects;
            const TenantId* tenant_id;
            const std::string* key;
        };
        std::unordered_map<ObjectMetadata*, AffectedObject> affected_objects;
        bool any_standby_kept_alive = std::any_of(
            segments.begin(), segments.end(), [this](const Segment& segment) {
                return standby_accounted_memory_bytes_.contains(segment.name);
            });
        for (size_t shard_index = 0;
             any_standby_kept_alive && shard_index < kNumShards;
             ++shard_index) {
            MetadataShardAccessorRW shard(this, shard_index);
            for (auto& [tenant_id, tenant] : shard->tenants) {
                for (auto& [key, metadata] : tenant.metadata) {
                    metadata.VisitReplicas(
                        [](const Replica& replica) {
                            return replica.is_memory_replica() &&
                                   replica.status() != ReplicaStatus::REMOVED &&
                                   replica.status() != ReplicaStatus::FAILED;
                        },
                        [&](Replica& replica) {
                            auto descriptor = replica.get_descriptor()
                                                  .get_memory_descriptor()
                                                  .buffer_descriptor;
                            SegmentRestore* match = nullptr;
                            for (auto& restore : restores) {
                                if (descriptor.transport_endpoint_ ==
                                        restore.segment.te_endpoint ||
                                    descriptor.transport_endpoint_ ==
                                        restore.segment.name) {
                                    if (match != nullptr) {
                                        ambiguous_endpoint = true;
                                        return;
                                    }
                                    match = &restore;
                                }
                            }
                            if (match != nullptr) {
                                if (descriptor.protocol_ == "cxl") {
                                    unsupported_cxl = true;
                                    return;
                                }
                                descriptor.transport_endpoint_ =
                                    match->segment.te_endpoint;
                                match->replicas.push_back(&replica);
                                match->descriptors.push_back(descriptor);
                                affected_objects.emplace(
                                    &metadata,
                                    AffectedObject{&tenant.metadata, &tenant_id,
                                                   &key});
                            }
                        });
                }
            }
        }
        if (ambiguous_endpoint) {
            return fail_remount(ErrorCode::INVALID_PARAMS);
        }
        if (unsupported_cxl) {
            return fail_remount(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
        }

        for (auto& restore : restores) {
            if (restore.descriptors.empty()) {
                continue;
            }
            if (std::dynamic_pointer_cast<OffsetBufferAllocator>(
                    restore.old_allocator)) {
                auto restored = RestoreOffsetBufferAllocator(
                    restore.segment.name, restore.segment.base,
                    restore.segment.size, restore.segment.te_endpoint,
                    restore.descriptors);
                if (!restored) {
                    return fail_remount(ErrorCode::INVALID_PARAMS);
                }
                restore.restored_allocator = std::move(restored->allocator);
                restore.buffers = std::move(restored->buffers);
            } else if (std::dynamic_pointer_cast<CachelibBufferAllocator>(
                           restore.old_allocator)) {
                auto restored = RestoreCachelibBufferAllocator(
                    restore.segment.name, restore.segment.base,
                    restore.segment.size, restore.segment.te_endpoint,
                    restore.descriptors);
                if (!restored) {
                    return fail_remount(ErrorCode::INVALID_PARAMS);
                }
                restore.restored_allocator = std::move(restored->allocator);
                restore.buffers = std::move(restored->buffers);
            } else {
                return fail_remount(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
            }
        }

        std::vector<ScopedSegmentAccess::AllocatorReplacement>
            allocator_replacements;
        for (auto& restore : restores) {
            if (restore.restored_allocator) {
                if (restore.buffers.size() != restore.replicas.size() ||
                    std::any_of(restore.buffers.begin(), restore.buffers.end(),
                                [](const auto& buffer) { return !buffer; })) {
                    return fail_remount(ErrorCode::INTERNAL_ERROR);
                }
                restore.imported_size = std::accumulate(
                    restore.descriptors.begin(), restore.descriptors.end(),
                    uint64_t{0}, [](uint64_t sum, const auto& descriptor) {
                        return sum + descriptor.size_;
                    });
                auto accounted =
                    standby_accounted_memory_bytes_.find(restore.segment.name);
                if (accounted == standby_accounted_memory_bytes_.end() ||
                    accounted->second < restore.imported_size) {
                    return fail_remount(ErrorCode::INTERNAL_ERROR);
                }
                allocator_replacements.push_back({restore.segment.id,
                                                  restore.old_allocator,
                                                  restore.restored_allocator});
            }
        }
        bool allocators_replaced = false;
        {
            ScopedSegmentAccess segment_access =
                segment_manager_.getSegmentAccess();
            allocators_replaced =
                segment_access.ReplaceAllocators(allocator_replacements);
        }
        if (!allocators_replaced) {
            return fail_remount(ErrorCode::INTERNAL_ERROR);
        }
        for (auto& restore : restores) {
            if (restore.imported_size != 0) {
                MasterMetricManager::instance().dec_allocated_mem_size(
                    restore.segment.name,
                    static_cast<int64_t>(restore.imported_size));
                auto accounted =
                    standby_accounted_memory_bytes_.find(restore.segment.name);
                accounted->second -= restore.imported_size;
                if (accounted->second == 0) {
                    standby_accounted_memory_bytes_.erase(accounted);
                }
            }
            for (size_t i = 0; i < restore.replicas.size(); ++i) {
                (void)restore.replicas[i]->replace_memory_buffer(
                    std::move(restore.buffers[i]));
            }
            invalid_replica_endpoints_.erase(restore.segment.te_endpoint);
            invalid_replica_endpoints_.erase(restore.segment.name);
            standby_allocator_keepalive_.erase(restore.segment.te_endpoint);
            standby_allocator_keepalive_.erase(restore.segment.name);
        }
        for (const auto& [metadata, affected] : affected_objects) {
            GrantObjectReadLease(affected.objects, *affected.tenant_id,
                                 *affected.key, *metadata,
                                 default_kv_lease_ttl_);
        }

        // Change the client status to OK
        ok_client_.insert(client_id);
        simple_ha_pending_remount_clients_.erase(client_id);
        MasterMetricManager::instance().set_active_clients(
            static_cast<int64_t>(ok_client_.size()));
        for (const auto& seg : segments) {
            AppendSimpleHASegmentMount(MakeSimpleHASegmentRecord(
                seg, client_id, ha::simple_ha::SegmentKind::kMemory));
        }
    }

    if (enable_oplog_ && ordered_oplog_writer_) {
        for (const auto& seg : segments) {
            SegmentMountOp op;
            op.segment_name = seg.name;
            op.transport_endpoint = seg.te_endpoint;
            op.capacity = seg.size;
            op.is_memory_segment = true;
            op.file_path.clear();
            auto bytes = struct_pack::serialize(op);
            PersistSegmentOpForHAOrEnqueue(
                "ReMountSegment", OpType::SEGMENT_MOUNT, seg.name,
                std::string(bytes.begin(), bytes.end()));
        }
    }
    RecomputeTenantEffectiveQuotas();

    return {};
}

auto MasterService::ReMountNoFSegment(const std::vector<NoFSegment>& segments,
                                      const UUID& client_id)
    -> tl::expected<void, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
#ifndef USE_NOF
    LOG(ERROR) << "client_id=" << client_id
               << ", segments_count=" << segments.size()
               << ", error=nof_pool_disabled";
    return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
#else
    ScopedNoFSegmentAccess nof_segment_access =
        nof_segment_manager_.getNoFSegmentAccess();
    ErrorCode err = nof_segment_access.ReMountSegment(segments, client_id);
    if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }
    for (const auto& segment : segments) {
        AppendSimpleHASegmentMount(
            MakeSimpleHASegmentRecord(segment, client_id));
    }
    return {};
#endif
}

void MasterService::UpdateClientHostId(const UUID& client_id,
                                       const std::string& host_id) {
    if (host_id.empty()) {
        return;
    }
    {
        std::shared_lock<std::shared_mutex> lock(client_mutex_);
        auto it = client_host_id_.find(client_id);
        if (it != client_host_id_.end() && it->second == host_id) {
            return;
        }
    }

    std::unique_lock<std::shared_mutex> lock(client_mutex_);
    auto it = client_host_id_.find(client_id);
    if (it == client_host_id_.end() || it->second != host_id) {
        client_host_id_[client_id] = host_id;
    }
}

std::string MasterService::GetClientHostId(const UUID& client_id) const {
    std::shared_lock<std::shared_mutex> lock(client_mutex_);
    auto it = client_host_id_.find(client_id);
    return it == client_host_id_.end() ? std::string() : it->second;
}

size_t MasterService::getMetadataShardIndex(const TenantId& tenant_id,
                                            const std::string& key) const {
    std::shared_lock<std::shared_mutex> lock(group_routing_mutex_);
    return getMetadataShardIndexLocked(tenant_id, key);
}

size_t MasterService::getMetadataShardIndexLocked(
    const TenantId& tenant_id, const std::string& key) const {
    if (object_group_ids_.empty()) {
        return getShardIndex(tenant_id, key);
    }
    auto it = object_group_ids_.find(tenant_id.MakeScopedKey(key));
    if (it == object_group_ids_.end()) {
        return getShardIndex(tenant_id, key);
    }
    return getShardIndex(it->second);
}

const TenantId& MasterService::ResolveRequestTenantId(
    const TenantId& tenant_id) const {
    assert(tenant_id.IsValid());
    if (!enable_multi_tenants_) {
        return TenantId::Default();
    }
    return tenant_id;
}

MasterService::ObjectIdentity MasterService::MakeObjectIdentityForRequest(
    const std::string& user_key, const TenantId& tenant_id) const {
    return {ResolveRequestTenantId(tenant_id), user_key};
}

bool MasterService::IsTenantRegistered(const TenantId& tenant_id) const {
    if (!enable_multi_tenants_) {
        return true;
    }
    return tenant_quota_table_.IsTenantRegistered(tenant_id);
}

tl::expected<TenantId, ErrorCode> MasterService::ResolveTenantIdForWrite(
    const TenantId& tenant_id) const {
    assert(tenant_id.IsValid());
    if (!enable_multi_tenants_) {
        return TenantId::Default();
    }
    std::lock_guard<std::mutex> policy_lock(tenant_quota_policy_mutex_);
    return ResolveTenantIdForWriteLocked(tenant_id);
}

tl::expected<TenantId, ErrorCode> MasterService::ResolveTenantIdForWriteLocked(
    const TenantId& tenant_id) const {
    assert(tenant_id.IsValid());
    if (!enable_multi_tenants_) {
        return TenantId::Default();
    }
    if (!IsTenantRegistered(tenant_id)) {
        return tl::make_unexpected(ErrorCode::TENANT_NOT_REGISTERED);
    }
    return tenant_id;
}

bool MasterService::TenantHasObjects(const TenantId& tenant_id) const {
    for (size_t i = 0; i < kNumShards; ++i) {
        MetadataShardAccessorRO shard(this, i);
        auto tenant_it = shard->tenants.find(tenant_id);
        if (tenant_it != shard->tenants.end() &&
            !tenant_it->second.metadata.empty()) {
            return true;
        }
    }
    return false;
}

TenantQuotaPolicySnapshot MasterService::BuildTenantQuotaPolicySnapshot()
    const {
    TenantQuotaPolicySnapshot snapshot;
    for (const auto& [tenant_id, requested_quota_bytes] :
         tenant_quota_table_.GetTenantPolicies()) {
        snapshot.tenant_quotas.emplace(tenant_id.value(),
                                       requested_quota_bytes);
    }
    return snapshot;
}

void MasterService::ApplyTenantQuotaPolicies(
    const TenantQuotaPolicySnapshot& snapshot) {
    TenantQuotaPolicyMap policies;
    for (const auto& [tenant_id, requested_quota_bytes] :
         snapshot.tenant_quotas) {
        policies.emplace(TenantId(tenant_id), requested_quota_bytes);
    }
    std::lock_guard<std::mutex> recompute_lock(tenant_quota_recompute_mutex_);
    const uint64_t capacity = GetTenantQuotaAllocatableCapacityBytes();
    auto result = tenant_quota_table_.ApplyTenantPolicies(policies, capacity);
    if (!result) {
        throw std::invalid_argument(
            "tenant quota policy exceeds atomic accounting range");
    }
}

void MasterService::LoadTenantQuotaPoliciesFromStoreOrThrow() {
    if (!enable_multi_tenants_) {
        return;
    }
    if (!tenant_quota_policy_store_) {
        throw std::runtime_error(
            "tenant quota policy store is not initialized");
    }
    std::lock_guard<std::mutex> policy_lock(tenant_quota_policy_mutex_);
    auto snapshot = tenant_quota_policy_store_->Load();
    if (!snapshot) {
        throw std::runtime_error("failed to load tenant quota policy: " +
                                 snapshot.error());
    }
    ApplyTenantQuotaPolicies(snapshot.value());
}

uint64_t MasterService::CompletedMemoryQuotaCharge(
    const ObjectMetadata& metadata) const {
    const auto completed_replicas =
        metadata.CountReplicas([](const Replica& replica) {
            return replica.is_memory_replica() && replica.is_completed();
        });
    const unsigned __int128 charge =
        static_cast<unsigned __int128>(metadata.size) * completed_replicas;
    return charge > std::numeric_limits<uint64_t>::max()
               ? std::numeric_limits<uint64_t>::max()
               : static_cast<uint64_t>(charge);
}

uint64_t MasterService::RequestedMemoryQuotaCharge(
    uint64_t value_length, const ReplicateConfig& config) const {
    const unsigned __int128 charge =
        static_cast<unsigned __int128>(value_length) * config.replica_num;
    if (charge > std::numeric_limits<uint64_t>::max()) {
        return std::numeric_limits<uint64_t>::max();
    }
    return static_cast<uint64_t>(charge);
}

uint64_t MasterService::GetTenantQuotaAllocatableCapacityBytes() {
    uint64_t capacity = 0;
    ScopedSegmentAccess segment_access = segment_manager_.getSegmentAccess();
    std::vector<std::pair<Segment, UUID>> segments;
    if (segment_access.GetAllSegments(segments) != ErrorCode::OK) {
        return 0;
    }
    for (const auto& [segment, _] : segments) {
        if (capacity > std::numeric_limits<uint64_t>::max() - segment.size) {
            return std::numeric_limits<uint64_t>::max();
        }
        capacity += segment.size;
    }
    return capacity;
}

void MasterService::RecomputeTenantEffectiveQuotas() {
    if (!enable_multi_tenants_) {
        return;
    }
    std::lock_guard<std::mutex> recompute_lock(tenant_quota_recompute_mutex_);
    const uint64_t capacity = GetTenantQuotaAllocatableCapacityBytes();
    tenant_quota_table_.RecomputeEffectiveQuotas(capacity);
}

float MasterService::ShardMaxLoadFactor(size_t shard_index) {
    return 0.75f * (1.0f + static_cast<float>(shard_index % kNumShards) /
                               static_cast<float>(kNumShards));
}

size_t MasterService::ShardReservedBuckets() {
    const uint64_t expected = FLAGS_metadata_expected_keys;
    if (expected == 0) {
        return 0;
    }
    const uint64_t share = (expected + kNumShards - 1) / kNumShards;
    return static_cast<size_t>(
        std::ceil(static_cast<double>(share) / ShardMaxLoadFactor(0)));
}

void MasterService::ConfigureShardObjectMaps(
    std::array<MetadataShard, kNumShards>& shards) {
    const size_t reserved_buckets = ShardReservedBuckets();
    for (size_t i = 0; i < kNumShards; ++i) {
        shards[i].metadata_max_load_factor = ShardMaxLoadFactor(i);
        shards[i].metadata_reserved_buckets = reserved_buckets;
    }
}

void MasterService::PrepareObjectMapInsert(const MetadataShard& shard,
                                           TenantState& state) {
    auto& map = state.metadata;
    if (map.size() + 1 >= kObjectMapReserveAt &&
        map.bucket_count() < shard.metadata_reserved_buckets) {
        map.rehash(shard.metadata_reserved_buckets);
    }
}

void MasterService::ShrinkObjectMapIfSparse(const MetadataShard& shard,
                                            TenantState& state) {
    ShrinkBucketsIfSparse(state.metadata, shard.metadata_reserved_buckets);
}

void MasterService::FitObjectMapForInsert(const MetadataShard& shard,
                                          TenantState& state) {
    ShrinkObjectMapIfSparse(shard, state);
    PrepareObjectMapInsert(shard, state);
}

MasterService::SnapshotExclusiveWait::SnapshotExclusiveWait(
    MasterService* service, const char* caller)
    : service_(service),
      caller_(caller),
      start_(std::chrono::steady_clock::now()) {
    service_->snapshot_exclusive_waiters_.fetch_add(1,
                                                    std::memory_order_acq_rel);
}

void MasterService::SnapshotExclusiveWait::Acquired() {
    if (!counted_) {
        return;
    }
    counted_ = false;
    if (service_->snapshot_exclusive_waiters_.fetch_sub(
            1, std::memory_order_acq_rel) == 1) {
        // Taken and let go so a checkpoint read about to wait cannot miss
        // the notification.
        {
            std::lock_guard<std::mutex> lock(
                service_->snapshot_writer_yield_mutex_);
        }
        service_->snapshot_writer_yield_cv_.notify_all();
    }
    const auto waited = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start_);
    MasterMetricManager::instance().observe_snapshot_exclusive_wait_ms(
        waited.count());
    if (waited >= kSnapshotExclusiveWaitLogged) {
        LOG(WARNING) << "action=snapshot_exclusive_wait, caller=" << caller_
                     << ", waited_ms=" << waited.count();
    }
}

std::unique_lock<std::shared_mutex> MasterService::LockSnapshotExclusive(
    const char* caller) {
    SnapshotExclusiveWait wait(this, caller);
    std::unique_lock<std::shared_mutex> lock(snapshot_mutex_);
    wait.Acquired();
    return lock;
}

void MasterService::YieldToSnapshotWriters() {
    if (snapshot_exclusive_waiters_.load(std::memory_order_acquire) == 0) {
        return;
    }
    MasterMetricManager::instance().inc_checkpoint_writer_yields();
    std::unique_lock<std::mutex> lock(snapshot_writer_yield_mutex_);
    snapshot_writer_yield_cv_.wait_for(lock, kCheckpointWriterYieldMax, [this] {
        return snapshot_exclusive_waiters_.load(std::memory_order_acquire) == 0;
    });
}

MasterService::TenantState& MasterService::GetOrCreateTenantState(
    MetadataShard& shard, const TenantId& tenant_id) {
    auto [it, inserted] = shard.tenants.try_emplace(tenant_id);
    if (inserted) {
        // Kept when the state moves (a promotion, a move-drain).
        it->second.metadata.max_load_factor(shard.metadata_max_load_factor);
    }
    if (enable_multi_tenants_ && it->second.quota_account == nullptr) {
        it->second.quota_account =
            tenant_quota_table_.GetOrCreateTenantHandle(tenant_id);
    }
    return it->second;
}

TenantQuotaHandle MasterService::GetBoundTenantQuotaHandle(
    const TenantState& tenant_state) const {
    if (!enable_multi_tenants_) {
        return nullptr;
    }
    assert(tenant_state.quota_account != nullptr);
    return tenant_state.quota_account;
}

tl::expected<void, ErrorCode> MasterService::ChargeTenantQuota(
    TenantQuotaHandle account, uint64_t bytes, uint64_t* deficit_bytes) {
    if (!enable_multi_tenants_) {
        return {};
    }
    if (account == nullptr) {
        LOG(ERROR) << "tenant quota charge attempted without a bound handle";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    auto result = account->TryCharge(bytes);
    if (result) {
        if (deficit_bytes != nullptr) {
            *deficit_bytes = 0;
        }
        return {};
    }
    if (deficit_bytes != nullptr) {
        *deficit_bytes = result.error().deficit_bytes;
    }
    return tl::make_unexpected(
        result.error().error == TenantQuotaError::kTenantNotRegistered
            ? ErrorCode::TENANT_NOT_REGISTERED
        : result.error().error == TenantQuotaError::kQuotaExceeded
            ? ErrorCode::TENANT_QUOTA_EXCEEDED
        : result.error().error == TenantQuotaError::kInvalidArgument
            ? ErrorCode::INVALID_PARAMS
            : ErrorCode::INTERNAL_ERROR);
}

void MasterService::ReleaseTenantQuota(TenantQuotaHandle account,
                                       uint64_t bytes) {
    if (!enable_multi_tenants_ || bytes == 0) {
        return;
    }
    if (account == nullptr) {
        LOG(ERROR) << "tenant quota release attempted without a bound handle"
                   << ", bytes=" << bytes;
        return;
    }
    if (!account->Release(bytes)) {
        LOG(ERROR) << "tenant quota release mismatch bytes=" << bytes;
    }
}

void MasterService::RebuildTenantQuotaUsageFromMetadata() {
    if (!enable_multi_tenants_) {
        return;
    }

    TenantQuotaUsageMap usage;
    for (size_t i = 0; i < kNumShards; ++i) {
        MetadataShardAccessorRO shard(this, i);
        for (const auto& [tenant_id, tenant_state] : shard->tenants) {
            for (const auto& [_, metadata] : tenant_state.metadata) {
                auto& charged_bytes = usage[tenant_id];
                const uint64_t charge = CompletedMemoryQuotaCharge(metadata);
                if (charge > TenantQuotaAccount::kMaxChargedBytes ||
                    charged_bytes >
                        TenantQuotaAccount::kMaxChargedBytes - charge) {
                    throw std::overflow_error(
                        "rebuilt tenant quota exceeds 2^63 - 1 bytes");
                }
                charged_bytes += charge;
            }
        }
    }

    for (size_t i = 0; i < kNumShards; ++i) {
        MetadataShardAccessorRW shard(this, i);
        for (auto& [tenant_id, tenant_state] : shard->tenants) {
            tenant_state.quota_account =
                tenant_quota_table_.GetOrCreateTenantHandle(tenant_id);
            for (auto& [key, metadata] : tenant_state.metadata) {
                const uint64_t charge = CompletedMemoryQuotaCharge(metadata);
                if (charge == 0 && !metadata.QuotaLedgerIfPresent()) {
                    continue;
                }
                auto rebuild_result = metadata.MutableQuotaLedger().Rebuild(
                    tenant_state.quota_account, charge);
                if (!rebuild_result) {
                    throw std::runtime_error(
                        "failed to rebuild object tenant quota ledger for " +
                        tenant_id.value() + "/" + key);
                }
            }
        }
    }

    for (const auto& [tenant_id, _] : usage) {
        if (!tenant_quota_table_.IsTenantRegistered(tenant_id)) {
            LOG(WARNING)
                << "tenant " << tenant_id.value()
                << " exists in metadata but has no connector quota policy; "
                   "creating orphan quota state";
        }
    }
    std::lock_guard<std::mutex> recompute_lock(tenant_quota_recompute_mutex_);
    const uint64_t capacity = GetTenantQuotaAllocatableCapacityBytes();
    auto rebuild_result = tenant_quota_table_.RebuildUsage(usage, capacity);
    if (!rebuild_result) {
        throw std::runtime_error("failed to rebuild tenant quota usage");
    }
}

std::optional<std::string> MasterService::GetGroupRoute(
    const TenantId& tenant_id, const std::string& key) const {
    std::shared_lock<std::shared_mutex> lock(group_routing_mutex_);
    auto it = object_group_ids_.find(tenant_id.MakeScopedKey(key));
    if (it == object_group_ids_.end()) {
        return std::nullopt;
    }
    return it->second;
}

MasterService::ObjectOperationLock MasterService::AcquireObjectOperationLock(
    const TenantId& tenant_id, const std::string& key) {
    const auto scoped_key = tenant_id.MakeScopedKey(key);
    const auto stripe_idx =
        std::hash<std::string>{}(scoped_key) % kObjectOperationLockStripes;
    return {std::unique_lock<std::mutex>(object_operation_locks_[stripe_idx])};
}

void MasterService::RegisterGroupMember(TenantState& tenant_state,
                                        const TenantId& tenant_id,
                                        const std::string& key,
                                        const std::string& group_id) {
    if (group_id.empty()) {
        return;
    }
    std::unique_lock<std::shared_mutex> lock(group_routing_mutex_);
    object_group_ids_[tenant_id.MakeScopedKey(key)] = group_id;
    groups_needing_lease_refresh_.insert(tenant_id.MakeScopedKey(group_id));
    tenant_state.group_members[group_id].insert(key);
}

void MasterService::UnregisterGroupMember(TenantState& tenant_state,
                                          const TenantId& tenant_id,
                                          const std::string& key,
                                          const std::string& group_id) {
    if (group_id.empty()) {
        return;
    }
    bool group_empty = false;
    auto group_it = tenant_state.group_members.find(group_id);
    if (group_it != tenant_state.group_members.end()) {
        group_it->second.erase(key);
        if (group_it->second.empty()) {
            tenant_state.group_members.erase(group_it);
            group_empty = true;
        }
    }
    std::unique_lock<std::shared_mutex> lock(group_routing_mutex_);
    auto route_it = object_group_ids_.find(tenant_id.MakeScopedKey(key));
    if (route_it != object_group_ids_.end() && route_it->second == group_id) {
        object_group_ids_.erase(route_it);
    }
    if (group_empty) {
        groups_needing_lease_refresh_.erase(tenant_id.MakeScopedKey(group_id));
    }
}

bool MasterService::HasCompletedMemoryCacheReplica(
    const ObjectMetadata& metadata) {
    return metadata.HasReplica([](const Replica& replica) {
        return replica.is_memory_replica() && replica.is_completed();
    });
}

bool MasterService::HasCompletedDiskCacheReplica(
    const ObjectMetadata& metadata) {
    return metadata.HasReplica([](const Replica& replica) {
        return (replica.is_disk_replica() || replica.is_local_disk_replica()) &&
               replica.is_completed();
    });
}

void MasterService::SyncCacheTotalAccounting(ObjectMetadata& metadata) {
    const bool has_memory_cache_replica =
        HasCompletedMemoryCacheReplica(metadata);
    const bool has_disk_cache_replica = HasCompletedDiskCacheReplica(metadata);

    if (!metadata.IsMemoryCacheTotalAccounted() && has_memory_cache_replica) {
        MasterMetricManager::instance().inc_mem_cache_nums();
        metadata.SetMemoryCacheTotalAccounted(true);
    } else if (metadata.IsMemoryCacheTotalAccounted() &&
               !has_memory_cache_replica) {
        MasterMetricManager::instance().dec_mem_cache_nums();
        metadata.SetMemoryCacheTotalAccounted(false);
    }

    if (!metadata.IsDiskCacheTotalAccounted() && has_disk_cache_replica) {
        MasterMetricManager::instance().inc_file_cache_nums();
        metadata.SetDiskCacheTotalAccounted(true);
    } else if (metadata.IsDiskCacheTotalAccounted() &&
               !has_disk_cache_replica) {
        MasterMetricManager::instance().dec_file_cache_nums();
        metadata.SetDiskCacheTotalAccounted(false);
    }
}

void MasterService::AccountCacheTotalRemoval(ObjectMetadata& metadata) {
    if (metadata.IsMemoryCacheTotalAccounted()) {
        MasterMetricManager::instance().dec_mem_cache_nums();
        metadata.SetMemoryCacheTotalAccounted(false);
    }
    if (metadata.IsDiskCacheTotalAccounted()) {
        MasterMetricManager::instance().dec_file_cache_nums();
        metadata.SetDiskCacheTotalAccounted(false);
    }
}

void MasterService::RebuildCacheTotalAccounting() {
    MasterMetricManager::instance().reset_cache_total_nums();
    for (auto& shard : metadata_shards_) {
        for (auto& tenant_entry : shard.tenants) {
            for (auto& metadata_entry : tenant_entry.second.metadata) {
                SyncCacheTotalAccounting(metadata_entry.second);
            }
        }
    }
}

std::vector<Replica> MasterService::PopReplicasWithCacheTotalAccounting(
    ObjectMetadata& metadata,
    const std::function<bool(const Replica&)>& pred_fn) {
    auto replicas = metadata.PopReplicas(pred_fn);
    SyncCacheTotalAccounting(metadata);
    return replicas;
}

std::vector<Replica> MasterService::PopReplicasWithCacheTotalAccounting(
    ObjectMetadata& metadata) {
    auto replicas = metadata.PopReplicas();
    SyncCacheTotalAccounting(metadata);
    return replicas;
}

size_t MasterService::RecordDynamicReplicaRemoval(
    ObjectMetadata& metadata, const std::vector<ReplicaID>& replica_ids) {
    if (replica_ids.empty()) {
        return 0;
    }
    const size_t removed = metadata.ForgetDynamicReplicas(replica_ids);
    if (removed > 0) {
        metadata.SetDynamicReplicationRecreateAfter(
            std::chrono::steady_clock::now() +
            kDynamicReplicationRecreateCooldown);
    }
    return removed;
}

size_t MasterService::EraseReplicasWithCacheTotalAccounting(
    const std::string& key, ObjectMetadata& metadata,
    const std::function<bool(const Replica&)>& pred_fn,
    std::vector<ReplicaID>* erased_replica_ids) {
    auto erased_replicas =
        PopReplicasWithCacheTotalAccounting(metadata, pred_fn);
    if (erased_replica_ids != nullptr) {
        erased_replica_ids->reserve(erased_replica_ids->size() +
                                    erased_replicas.size());
        for (const auto& replica : erased_replicas) {
            erased_replica_ids->push_back(replica.id());
        }
    }
    std::vector<ReplicaID> erased_ids;
    erased_ids.reserve(erased_replicas.size());
    for (const auto& replica : erased_replicas) {
        erased_ids.push_back(replica.id());
    }
    RecordDynamicReplicaRemoval(metadata, erased_ids);
    // Release SSD/local-disk usage for any local-disk replicas being removed.
    // No-op for memory/noF replicas, so it is safe to call unconditionally.
    ReleaseLocalDiskUsage(metadata.size, erased_replicas);
    FreeDfsReplicas(key, erased_replicas);
    return erased_replicas.size();
}

tl::expected<void, ErrorCode> MasterService::SettlePrimaryWriteQuotaIfReady(
    TenantState& tenant_state, const TenantId& tenant_id,
    const std::string& key, ObjectMetadata& metadata) {
    if (!enable_multi_tenants_) {
        return {};
    }
    if (!metadata.IsValid()) {
        LOG(ERROR) << "tenant quota surviving-object settlement attempted for "
                      "invalid metadata, tenant="
                   << tenant_id.value() << ", key=" << key;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (metadata.HasReplica([](const Replica& replica) {
            return replica.is_memory_replica() && replica.is_processing();
        })) {
        return {};
    }

    const uint64_t actual_committed_bytes =
        CompletedMemoryQuotaCharge(metadata);
    if (actual_committed_bytes == 0 && !metadata.QuotaLedgerIfPresent()) {
        return {};
    }
    auto account = GetBoundTenantQuotaHandle(tenant_state);
    auto settle_result = metadata.MutableQuotaLedger().SettlePrimaryWrite(
        account, actual_committed_bytes);
    if (!settle_result) {
        LogTenantQuotaLedgerError(settle_result, "settle_primary_write",
                                  tenant_id, key);
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return {};
}

void MasterService::FinalizeRemovedReplicasAfterDurable(
    const OpLogEntry& durable_entry, const std::vector<ReplicaID>& replica_ids,
    QuotaEraseMode quota_mode) {
    if (replica_ids.empty()) {
        return;
    }

    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    const TenantId tenant_id(durable_entry.tenant_id);
    const size_t shard_idx =
        getMetadataShardIndex(tenant_id, durable_entry.object_key);
    MetadataShardAccessorRW shard(this, shard_idx);
    auto tenant_it = shard->tenants.find(tenant_id);
    if (tenant_it == shard->tenants.end()) {
        return;
    }
    auto& tenant_state = tenant_it->second;
    auto metadata_it = tenant_state.metadata.find(durable_entry.object_key);
    if (metadata_it == tenant_state.metadata.end()) {
        return;
    }

    std::unordered_set<ReplicaID> ids(replica_ids.begin(), replica_ids.end());
    auto& metadata = metadata_it->second;
    auto erased_replicas = PopReplicasWithCacheTotalAccounting(
        metadata, [&ids](const Replica& replica) {
            return replica.status() == ReplicaStatus::REMOVED &&
                   ids.contains(replica.id());
        });
    if (erased_replicas.empty()) {
        return;
    }
    std::vector<ReplicaID> erased_replica_ids;
    erased_replica_ids.reserve(erased_replicas.size());
    for (const auto& replica : erased_replicas) {
        erased_replica_ids.push_back(replica.id());
    }
    RecordDynamicReplicaRemoval(metadata, erased_replica_ids);
    const uint64_t erased_memory_replicas = static_cast<uint64_t>(std::count_if(
        erased_replicas.begin(), erased_replicas.end(),
        [](const Replica& replica) { return replica.is_memory_replica(); }));
    const bool has_processing_memory =
        metadata.HasReplica([](const Replica& replica) {
            return replica.is_memory_replica() && replica.is_processing();
        });
    if (enable_multi_tenants_ && erased_memory_replicas > 0 &&
        has_processing_memory) {
        const uint64_t committed_charge = metadata.QuotaCommittedBytes();
        if (metadata.size > committed_charge / erased_memory_replicas) {
            LOG(ERROR) << "tenant quota removed-replica release exceeds "
                          "committed bytes, tenant="
                       << tenant_id.value()
                       << ", key=" << durable_entry.object_key
                       << ", object_size=" << metadata.size
                       << ", erased_memory_replicas=" << erased_memory_replicas
                       << ", committed_bytes=" << committed_charge;
        } else {
            const uint64_t release_bytes =
                metadata.size * erased_memory_replicas;
            auto release_result =
                metadata.MutableQuotaLedger().ReleaseCommitted(
                    GetBoundTenantQuotaHandle(tenant_state), release_bytes);
            LogTenantQuotaLedgerError(release_result, "release_committed",
                                      tenant_id, durable_entry.object_key);
        }
    }
    const bool erased_local_disk = std::any_of(
        erased_replicas.begin(), erased_replicas.end(),
        [](const Replica& replica) { return replica.is_local_disk_replica(); });
    ReleaseLocalDiskUsage(metadata.size, erased_replicas);
    FreeDfsReplicas(durable_entry.object_key, erased_replicas);
    if (erased_local_disk) {
        shard.OnDiskReplicaRemoved(erased_local_disk, metadata);
    }
    CancelPromotionTaskForRemovedReplicas(tenant_state, tenant_id,
                                          durable_entry.object_key, metadata,
                                          erased_replica_ids);
    if (!metadata.IsValid()) {
        EraseMetadata(tenant_state, metadata_it, tenant_id, quota_mode, &shard);
        if (tenant_state.Empty()) {
            shard->tenants.erase(tenant_it);
        }
    } else {
        auto settle_result = SettlePrimaryWriteQuotaIfReady(
            tenant_state, tenant_id, durable_entry.object_key, metadata);
        if (settle_result && metadata.AllReplicas(&Replica::fn_is_completed)) {
            tenant_state.processing_keys.erase(durable_entry.object_key);
        }
    }
}

void MasterService::FinalizeMetadataEraseAfterDurable(
    const OpLogEntry& durable_entry, QuotaEraseMode quota_mode) {
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    const TenantId tenant_id(durable_entry.tenant_id);
    const size_t shard_idx =
        getMetadataShardIndex(tenant_id, durable_entry.object_key);
    MetadataShardAccessorRW shard(this, shard_idx);
    auto tenant_it = shard->tenants.find(tenant_id);
    if (tenant_it == shard->tenants.end()) {
        return;
    }
    auto& tenant_state = tenant_it->second;
    auto metadata_it = tenant_state.metadata.find(durable_entry.object_key);
    if (metadata_it == tenant_state.metadata.end()) {
        return;
    }
    EraseMetadata(tenant_state, metadata_it, tenant_id, quota_mode, &shard);
    if (tenant_state.Empty()) {
        shard->tenants.erase(tenant_it);
    }
}

void MasterService::FinalizeExpiredProcessingReplicasAfterDurable(
    const OpLogEntry& durable_entry,
    const std::chrono::system_clock::time_point& ttl) {
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    const TenantId tenant_id(durable_entry.tenant_id);
    MetadataAccessorRW accessor(this, MakeObjectIdentityForRequest(
                                          durable_entry.object_key, tenant_id));
    if (!accessor.Exists()) {
        return;
    }

    auto& metadata = accessor.Get();
    auto replicas = PopReplicasWithCacheTotalAccounting(
        metadata, &Replica::fn_is_processing);
    metadata.ClearPendingSoftPinIfNoViableReplica(
        accessor.GetTenantState().pending_soft_pin_actions,
        durable_entry.object_key);
    if (!replicas.empty()) {
        FreeDfsReplicas(durable_entry.object_key, replicas);
        std::lock_guard lock(discarded_replicas_mutex_);
        discarded_replicas_.emplace_back(std::move(replicas), ttl,
                                         metadata.size);
    }
    if (!metadata.IsValid()) {
        accessor.Erase();
    } else {
        auto settle_result = SettlePrimaryWriteQuotaIfReady(
            accessor.GetTenantState(), tenant_id, durable_entry.object_key,
            metadata);
        if (settle_result && accessor.InProcessing()) {
            accessor.EraseFromProcessing();
        }
    }
}

void MasterService::FinalizeExpiredReplicationTaskAfterDurable(
    const OpLogEntry& durable_entry, ReplicaID source_id,
    const std::vector<ReplicaID>& target_ids,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch,
    const std::chrono::system_clock::time_point& ttl) {
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    const TenantId tenant_id(durable_entry.tenant_id);
    MetadataAccessorRW accessor(this, MakeObjectIdentityForRequest(
                                          durable_entry.object_key, tenant_id));
    if (!accessor.Exists()) {
        return;
    }

    if (!accessor.HasReplicationTask()) {
        return;
    }
    auto& task = accessor.GetReplicationTask();
    if (!task.durable_cleanup_pending || task.source_id != source_id ||
        task.replica_ids != target_ids ||
        task.dynamic_replication_lease_id != dynamic_replication_lease_id ||
        task.dynamic_replication_version_epoch !=
            dynamic_replication_version_epoch) {
        return;
    }

    auto& metadata = accessor.Get();
    if (auto source = metadata.GetReplicaByID(source_id); source != nullptr) {
        source->dec_refcnt();
    }

    std::unordered_set<ReplicaID> ids(target_ids.begin(), target_ids.end());
    auto replicas = PopReplicasWithCacheTotalAccounting(
        metadata,
        [&ids](const Replica& replica) { return ids.contains(replica.id()); });
    std::vector<ReplicaID> erased_replica_ids;
    erased_replica_ids.reserve(replicas.size());
    for (const auto& replica : replicas) {
        erased_replica_ids.push_back(replica.id());
    }
    const bool dynamic_task = dynamic_replication_lease_id != UUID{} ||
                              dynamic_replication_version_epoch != 0;
    RecordDynamicReplicaRemoval(metadata, erased_replica_ids);
    if (!replicas.empty()) {
        FreeDfsReplicas(durable_entry.object_key, replicas);
        std::lock_guard lock(discarded_replicas_mutex_);
        discarded_replicas_.emplace_back(std::move(replicas), ttl,
                                         metadata.size);
    }
    if (dynamic_task) {
        ClearDynamicReplicationStateForKey(accessor.GetTenantState(),
                                           durable_entry.object_key);
    }
    if (!metadata.IsValid()) {
        accessor.Erase();
    } else if (accessor.HasReplicationTask()) {
        const auto& task = accessor.GetReplicationTask();
        ReleaseTenantQuota(GetBoundTenantQuotaHandle(accessor.GetTenantState()),
                           task.pending_quota_charge_bytes);
        accessor.EraseReplicationTask();
    }
}

MasterService::StaleHandleCleanupPlan
MasterService::BuildStaleHandleCleanupPlan(
    const ObjectMetadata& metadata,
    const std::unordered_set<UUID, boost::hash<UUID>>& alive_clients) const {
    return BuildStaleHandleCleanupPlan(
        metadata, [this, &alive_clients](const Replica& replica) {
            return (replica.has_invalid_mem_handle() ||
                    replica.has_invalid_nof_handle() ||
                    IsStaleLocalDiskReplica(replica, alive_clients)) &&
                   replica.is_completed();
        });
}

MasterService::StaleHandleCleanupPlan
MasterService::BuildStaleHandleCleanupPlan(
    const ObjectMetadata& metadata,
    const std::function<bool(const Replica&)>& is_stale) const {
    StaleHandleCleanupPlan plan;
    bool has_valid_after_cleanup = false;
    for (const auto& replica : metadata.GetAllReplicas()) {
        if (is_stale(replica)) {
            plan.removed_ids.push_back(replica.id());
            continue;
        }
        if (replica.status() == ReplicaStatus::COMPLETE) {
            plan.remaining.push_back(metadata.GetReplicaDescriptor(replica));
        }
        if (!replica.is_memory_replica() || !replica.has_invalid_mem_handle()) {
            has_valid_after_cleanup = true;
        }
    }
    plan.would_invalidate = metadata.size == 0 || !has_valid_after_cleanup;
    return plan;
}

tl::expected<void, ErrorCode> MasterService::PersistStaleHandleCleanupForHA(
    const std::string& why, const TenantId& tenant_id, const std::string& key,
    ObjectMetadata& metadata, const StaleHandleCleanupPlan& plan) {
    if (plan.removed_ids.empty() || !enable_oplog_) {
        return {};
    }

    const auto op_type =
        plan.would_invalidate ? OpType::REMOVE : OpType::PUT_END;
    const std::string payload =
        plan.would_invalidate ? std::string{}
                              : SerializeMetadataForOpLogFromReplicaDescriptors(
                                    metadata, plan.remaining);

    auto reservation = ReserveBatchOpLogSlot();
    if (!reservation) {
        return tl::make_unexpected(reservation.error());
    }
    const std::unordered_set<ReplicaID> ids(plan.removed_ids.begin(),
                                            plan.removed_ids.end());
    metadata.VisitReplicas(
        [&ids](const Replica& replica) { return ids.contains(replica.id()); },
        [](Replica& replica) { replica.mark_removed(); });
    auto result = AppendReservedOpLogWithDurableFinalize(
        std::move(reservation.value()), op_type, tenant_id.value(), key,
        payload,
        [this,
         removed_ids = plan.removed_ids](const OpLogEntry& durable_entry) {
            FinalizeRemovedReplicasAfterDurable(durable_entry, removed_ids,
                                                QuotaEraseMode::kFull);
        });
    if (!result) {
        LOG(WARNING) << why
                     << ": stale cleanup OpLog queue failed for key=" << key
                     << ", err=" << static_cast<int>(result.error());
        return tl::make_unexpected(result.error());
    }
    return {};
}

std::unordered_map<std::string, MasterService::ObjectMetadata>::iterator
MasterService::EraseMetadata(
    TenantState& tenant_state,
    std::unordered_map<std::string, ObjectMetadata>::iterator it,
    const TenantId& tenant_id) {
    return EraseMetadata(tenant_state, it, tenant_id, QuotaEraseMode::kFull);
}

std::unordered_map<std::string, MasterService::ObjectMetadata>::iterator
MasterService::EraseMetadata(
    TenantState& tenant_state,
    std::unordered_map<std::string, ObjectMetadata>::iterator it,
    const TenantId& tenant_id, QuotaEraseMode quota_mode) {
    return EraseMetadata(tenant_state, it, tenant_id, quota_mode, nullptr);
}

// EraseMetadata deletes the object metadata and also cleans up all
// associated per-key state: offloading_tasks (with dec_refcnt),
// processing_keys, replication_tasks, and promotion tasks.
// Callers no longer need to clean these up manually before calling.
std::unordered_map<std::string, MasterService::ObjectMetadata>::iterator
MasterService::EraseMetadata(
    TenantState& tenant_state,
    std::unordered_map<std::string, ObjectMetadata>::iterator it,
    const TenantId& tenant_id, QuotaEraseMode quota_mode,
    MetadataShardAccessorRW* shard) {
    bool had_completed_disk = it->second.HasReplica([](const Replica& r) {
        return r.is_local_disk_replica() && r.is_completed();
    });
    const std::string key = it->first;
    const std::string group_id = it->second.GroupId();
    auto& metadata = it->second;

    // Clean up offloading_task + dec_refcnt before erasing metadata.
    // When BatchEvict deletes metadata, Store Worker may still have an
    // in-flight offload for this key. Without this cleanup the task
    // becomes an orphan that only expires after 600s.
    auto offload_it = tenant_state.offloading_tasks.find(key);
    if (offload_it != tenant_state.offloading_tasks.end()) {
        ReleaseAllOffloadSources(&metadata, offload_it->second);
        tenant_state.offloading_tasks.erase(offload_it);

        // The mailbox entry must be dropped too, otherwise the next
        // OffloadObjectHeartbeat drains a task-less key back to the client and
        // produces an orphan bucket.
        local_ssd_manager_.RemoveOffloadFromAll(tenant_id, key);
    }
    tenant_state.processing_keys.erase(key);
    metadata.ClearPendingSoftPinAction(tenant_state.pending_soft_pin_actions,
                                       key);
    auto replication_task_it = tenant_state.replication_tasks.find(key);
    if (replication_task_it != tenant_state.replication_tasks.end()) {
        auto source =
            metadata.GetReplicaByID(replication_task_it->second.source_id);
        if (source != nullptr) {
            source->dec_refcnt();
        }
        ReleaseTenantQuota(
            GetBoundTenantQuotaHandle(tenant_state),
            replication_task_it->second.pending_quota_charge_bytes);
        tenant_state.replication_tasks.erase(replication_task_it);
    }
    ErasePromotionTaskIfPresent(tenant_state, key);
    ClearDynamicReplicationStateForKey(tenant_state, key);

    ReleaseLocalDiskUsage(metadata.size, metadata.GetAllReplicas());
    FreeDfsReplicas(key, metadata.GetAllReplicas());
    AccountCacheTotalRemoval(metadata);
    if (metadata.GetCommittedSoftPinTimeout()) {
        soft_pin_deadline_index_.Remove(tenant_id.MakeScopedKey(key));
    }
    switch (quota_mode) {
        case QuotaEraseMode::kFull:
            if (enable_multi_tenants_ &&
                metadata.QuotaTotalChargedBytes() != 0) {
                auto release_result = metadata.MutableQuotaLedger().ReleaseAll(
                    GetBoundTenantQuotaHandle(tenant_state));
                LogTenantQuotaLedgerError(release_result, "release_all",
                                          tenant_id, key);
            }
            break;
        case QuotaEraseMode::kPreserveOld:
        case QuotaEraseMode::kAbortOnly:
            if (enable_multi_tenants_ && metadata.QuotaPendingBytes() != 0) {
                auto refund_result =
                    metadata.MutableQuotaLedger().RefundPending(
                        GetBoundTenantQuotaHandle(tenant_state));
                LogTenantQuotaLedgerError(refund_result, "refund_pending",
                                          tenant_id, key);
            }
            if (enable_multi_tenants_ &&
                metadata.QuotaTotalChargedBytes() != 0) {
                LOG(ERROR)
                    << "tenant quota ledger still owns bytes during preserved "
                       "metadata erase tenant="
                    << tenant_id.value() << ", key=" << key
                    << ", bytes=" << metadata.QuotaTotalChargedBytes();
            }
            break;
    }
    auto next = tenant_state.metadata.erase(it);
    if (had_completed_disk && shard) {
        shard->OnDiskReplicaRemoved(had_completed_disk);
    }
    UnregisterGroupMember(tenant_state, tenant_id, key, group_id);
    AppendSimpleHAObjectDelete(tenant_id, key);
    return next;
}

void MasterService::ReleaseLocalDiskUsage(size_t object_size,
                                          std::span<const Replica> replicas) {
    if (object_size == 0) {
        return;
    }
    std::unordered_map<UUID, int64_t, boost::hash<UUID>> bytes_by_client;
    for (const auto& replica : replicas) {
        const auto client_id = replica.get_local_disk_client_id();
        if (!client_id.has_value()) {
            continue;
        }
        bytes_by_client[*client_id] += static_cast<int64_t>(object_size);
    }
    if (bytes_by_client.empty()) {
        return;
    }

    for (const auto& [client_id, bytes] : bytes_by_client) {
        local_ssd_manager_.AdjustUsedBytes(client_id, -bytes);
    }
}

void MasterService::RebuildGroupRoutingIndex() {
    std::unordered_map<std::string, std::string> rebuilt_group_ids;
    std::unordered_set<std::string> groups_needing_refresh;
    for (size_t shard_idx = 0; shard_idx < kNumShards; ++shard_idx) {
        MetadataShardAccessorRW shard(this, shard_idx);
        for (auto& [tenant_id, tenant_state] : shard->tenants) {
            tenant_state.group_members.clear();
            for (const auto& [key, metadata] : tenant_state.metadata) {
                if (!metadata.IsGrouped()) {
                    continue;
                }
                const auto& group_id = metadata.GroupId();
                tenant_state.group_members[group_id].insert(key);
                rebuilt_group_ids[tenant_id.MakeScopedKey(key)] = group_id;
                groups_needing_refresh.insert(
                    tenant_id.MakeScopedKey(group_id));
            }
        }
    }
    {
        std::unique_lock<std::shared_mutex> lock(group_routing_mutex_);
        object_group_ids_ = std::move(rebuilt_group_ids);
        groups_needing_lease_refresh_ = std::move(groups_needing_refresh);
    }
}

void MasterService::SoftPinDeadlineIndex::MaybeCompactLocked() {
    const size_t live_count = registrations_.size();
    const size_t ratio_limit =
        live_count > std::numeric_limits<size_t>::max() / kCompactionRatio
            ? std::numeric_limits<size_t>::max()
            : live_count * kCompactionRatio;
    const size_t threshold = std::max(kMinCompactionThreshold, ratio_limit);
    if (heap_.size() <= threshold) {
        return;
    }

    decltype(heap_) rebuilt;
    for (const auto& [scoped_key, registration] : registrations_) {
        rebuilt.push(
            Entry{registration.deadline, registration.shard_idx, scoped_key});
    }
    heap_.swap(rebuilt);
}

void MasterService::SoftPinDeadlineIndex::Upsert(std::string scoped_key,
                                                 size_t shard_idx,
                                                 const TimePoint& deadline) {
    std::lock_guard lock(mutex_);
    const auto it = registrations_.find(scoped_key);
    if (it != registrations_.end() && it->second.deadline == deadline &&
        it->second.shard_idx == shard_idx) {
        return;
    }

    auto [registration_it, inserted] = registrations_.insert_or_assign(
        scoped_key, Registration{deadline, shard_idx});
    (void)inserted;
    heap_.push(Entry{deadline, shard_idx, registration_it->first});
    MaybeCompactLocked();
}

void MasterService::SoftPinDeadlineIndex::Remove(
    const std::string& scoped_key) {
    std::lock_guard lock(mutex_);
    if (registrations_.erase(scoped_key) > 0) {
        MaybeCompactLocked();
    }
}

void MasterService::SoftPinDeadlineIndex::RemoveIfMatches(
    const std::string& scoped_key, size_t shard_idx,
    const TimePoint& deadline) {
    std::lock_guard lock(mutex_);
    const auto it = registrations_.find(scoped_key);
    if (it != registrations_.end() && it->second.deadline == deadline &&
        it->second.shard_idx == shard_idx) {
        registrations_.erase(it);
        MaybeCompactLocked();
    }
}

std::vector<MasterService::SoftPinDeadlineIndex::Entry>
MasterService::SoftPinDeadlineIndex::PopExpired(const TimePoint& now) {
    std::vector<Entry> expired;
    std::lock_guard lock(mutex_);
    while (!heap_.empty() && heap_.top().deadline <= now) {
        Entry entry = heap_.top();
        heap_.pop();

        const auto it = registrations_.find(entry.scoped_key);
        if (it == registrations_.end() ||
            it->second.deadline != entry.deadline ||
            it->second.shard_idx != entry.shard_idx) {
            continue;
        }
        registrations_.erase(it);
        expired.push_back(std::move(entry));
    }
    MaybeCompactLocked();
    return expired;
}

void MasterService::SoftPinDeadlineIndex::Clear() {
    std::lock_guard lock(mutex_);
    registrations_.clear();
    decltype(heap_) empty;
    heap_.swap(empty);
}

size_t MasterService::SoftPinDeadlineIndex::HeapSizeForTest() const {
    std::lock_guard lock(mutex_);
    return heap_.size();
}

size_t MasterService::SoftPinDeadlineIndex::RegistrationCountForTest() const {
    std::lock_guard lock(mutex_);
    return registrations_.size();
}

auto MasterService::ResolveSoftPinRequest(const ReplicateConfig& config) const
    -> tl::expected<ResolvedSoftPinRequest, ErrorCode> {
    switch (config.soft_pin_action) {
        case SoftPinAction::PRESERVE:
        case SoftPinAction::DISABLE:
            if (config.soft_pin_ttl_ms.has_value()) {
                LOG(ERROR) << "soft_pin_action=" << config.soft_pin_action
                           << ", soft_pin_ttl_ms=" << *config.soft_pin_ttl_ms
                           << ", error=ttl_requires_enable";
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            return ResolvedSoftPinRequest{config.soft_pin_action, 0};
        case SoftPinAction::ENABLE: {
            const uint64_t ttl_ms =
                config.soft_pin_ttl_ms.value_or(default_kv_soft_pin_ttl_);
            if (ttl_ms > max_kv_soft_pin_ttl_) {
                LOG(ERROR) << "soft_pin_ttl_ms=" << ttl_ms
                           << ", max_kv_soft_pin_ttl=" << max_kv_soft_pin_ttl_
                           << ", error=soft_pin_ttl_exceeds_limit";
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            return ResolvedSoftPinRequest{config.soft_pin_action, ttl_ms};
        }
    }
    LOG(ERROR) << "soft_pin_action="
               << static_cast<uint32_t>(config.soft_pin_action)
               << ", error=invalid_soft_pin_action";
    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
}

void MasterService::ApplySoftPinMetricDelta(int metric_delta) {
    if (metric_delta > 0) {
        MasterMetricManager::instance().inc_soft_pin_key_count(metric_delta);
    } else if (metric_delta < 0) {
        MasterMetricManager::instance().dec_soft_pin_key_count(-metric_delta);
    }
}

size_t MasterService::GetMetadataShardIndex(
    const TenantId& tenant_id, const std::string& key,
    const ObjectMetadata& metadata) const {
    return !metadata.IsGrouped() ? getShardIndex(tenant_id, key)
                                 : getShardIndex(metadata.GroupId());
}

void MasterService::ApplySoftPinEvaluation(
    const TenantId& tenant_id, const std::string& key,
    const ObjectMetadata& metadata,
    const ObjectMetadata::SoftPinEvaluation& result) const {
    if (!result.deadline_to_index && !result.removed_deadline) {
        ApplySoftPinMetricDelta(result.metric_delta);
        return;
    }

    const size_t shard_idx = GetMetadataShardIndex(tenant_id, key, metadata);
    const auto scoped_key = tenant_id.MakeScopedKey(key);
    if (result.deadline_to_index) {
        soft_pin_deadline_index_.Upsert(scoped_key, shard_idx,
                                        *result.deadline_to_index);
    } else if (result.removed_deadline) {
        soft_pin_deadline_index_.RemoveIfMatches(scoped_key, shard_idx,
                                                 *result.removed_deadline);
    }
    ApplySoftPinMetricDelta(result.metric_delta);
}

bool MasterService::IsSoftPinActive(
    const TenantId& tenant_id, const std::string& key,
    const ObjectMetadata& metadata,
    const std::chrono::system_clock::time_point& now) const {
    const auto evaluation = metadata.EvaluateSoftPin(now);
    ApplySoftPinEvaluation(tenant_id, key, metadata, evaluation);
    return evaluation.active;
}

void MasterService::CleanupExpiredSoftPins(
    const std::chrono::system_clock::time_point& now) {
    auto expired_entries = soft_pin_deadline_index_.PopExpired(now);
    std::sort(expired_entries.begin(), expired_entries.end(),
              [](const auto& lhs, const auto& rhs) {
                  return lhs.shard_idx < rhs.shard_idx;
              });

    int expired_count = 0;
    for (size_t begin = 0; begin < expired_entries.size();) {
        const size_t shard_idx = expired_entries[begin].shard_idx;
        size_t end = begin + 1;
        while (end < expired_entries.size() &&
               expired_entries[end].shard_idx == shard_idx) {
            ++end;
        }

        MetadataShardAccessorRO shard(this, shard_idx);
        for (size_t i = begin; i < end; ++i) {
            const auto& entry = expired_entries[i];
            const auto [tenant_id, key] =
                TenantId::ParseScopedKey(entry.scoped_key);
            const auto tenant_it = shard->tenants.find(tenant_id);
            if (tenant_it == shard->tenants.end()) {
                continue;
            }
            const auto metadata_it = tenant_it->second.metadata.find(key);
            if (metadata_it == tenant_it->second.metadata.end()) {
                continue;
            }
            if (metadata_it->second.ExpireSoftPinIfDeadlineMatches(
                    entry.deadline, now)) {
                ++expired_count;
                // Kept by its soft pin: a pending object goes back to the
                // memory list (under the shared lock: lru_lock_).
                ReturnFromPendingIfEvictable(tenant_it->second.metadata,
                                             tenant_id, key,
                                             metadata_it->second);
            }
        }
        begin = end;
    }
    if (expired_count > 0) {
        MasterMetricManager::instance().dec_soft_pin_key_count(expired_count);
    }
}

void MasterService::GrantLeaseForGroup(const TenantState& tenant_state,
                                       const TenantId& tenant_id,
                                       const std::string& key,
                                       const ObjectMetadata& metadata) const {
    if (!metadata.IsGrouped()) {
        GrantObjectReadLease(&tenant_state.metadata, tenant_id, key, metadata,
                             default_kv_lease_ttl_);
        return;
    }

    const auto& group_id = metadata.GroupId();
    bool needs_refresh = metadata.NeedsReadLeaseRefresh(default_kv_lease_ttl_);
    if (!needs_refresh) {
        std::shared_lock<std::shared_mutex> lock(group_routing_mutex_);
        needs_refresh =
            groups_needing_lease_refresh_.find(tenant_id.MakeScopedKey(
                group_id)) != groups_needing_lease_refresh_.end();
    }
    if (!needs_refresh) {
        return;
    }

    auto group_it = tenant_state.group_members.find(group_id);
    if (group_it == tenant_state.group_members.end()) {
        GrantObjectReadLease(&tenant_state.metadata, tenant_id, key, metadata,
                             default_kv_lease_ttl_);
        return;
    }

    for (const auto& member_key : group_it->second) {
        auto mit = tenant_state.metadata.find(member_key);
        if (mit != tenant_state.metadata.end()) {
            GrantObjectReadLease(&tenant_state.metadata, tenant_id, member_key,
                                 mit->second, default_kv_lease_ttl_);
        }
    }
    if (group_it->second.find(key) == group_it->second.end()) {
        GrantObjectReadLease(&tenant_state.metadata, tenant_id, key, metadata,
                             default_kv_lease_ttl_);
    }
    {
        std::unique_lock<std::shared_mutex> lock(group_routing_mutex_);
        groups_needing_lease_refresh_.erase(tenant_id.MakeScopedKey(group_id));
    }
}

void MasterService::ClearInvalidHandles() {
    std::shared_lock<std::shared_mutex> snapshot_lock(snapshot_mutex_);
    ClearInvalidHandlesLocked();
}

void MasterService::ClearInvalidHandlesLocked() {
    ClearStaleHandles([](const Replica& replica) {
        return (replica.has_invalid_mem_handle() ||
                replica.has_invalid_nof_handle()) &&
               replica.is_completed();
    });
}

void MasterService::ClearExpiredClientHandles(
    const std::unordered_set<UUID, boost::hash<UUID>>& expired) {
    ClearStaleHandles([this, &expired](const Replica& replica) {
        if (!replica.is_completed()) {
            return false;
        }
        if (replica.has_invalid_mem_handle() ||
            replica.has_invalid_nof_handle()) {
            return true;
        }
        const auto owner = replica.get_local_disk_client_id();
        // An expired client that is alive mounts its local disk again once
        // it sees it gone (etcd HA, snapshot, CXL: elsewhere the mount waits
        // for the eviction thread's sweep), and its files are still there:
        // what it registers from then on, and what it had, stays.
        return owner.has_value() && expired.contains(*owner) &&
               !HasMountedLocalDiskSegment(*owner);
    });
}

void MasterService::ClearLocalDiskHandlesOwnedBy(const UUID& owner) {
    ClearStaleHandles([&owner](const Replica& replica) {
        return replica.is_local_disk_replica() && replica.is_completed() &&
               replica.get_local_disk_client_id() == owner;
    });
}

int64_t MasterService::ClearStaleHandlesInShard(
    size_t shard_idx, const std::function<bool(const Replica&)>& is_stale,
    StaleHandleSweepCounts* counts) {
    int64_t scanned = 0;
    MetadataShardAccessorRW shard(this, shard_idx);
    for (auto tenant_it = shard->tenants.begin();
         tenant_it != shard->tenants.end();) {
        auto& tenant_state = tenant_it->second;
        scanned += static_cast<int64_t>(tenant_state.metadata.size());
        auto it = tenant_state.metadata.begin();
        while (it != tenant_state.metadata.end()) {
            const auto cleanup_plan =
                BuildStaleHandleCleanupPlan(it->second, is_stale);
            if (!cleanup_plan.removed_ids.empty()) {
                if (enable_ha_) {
                    if (enable_oplog_) {
                        auto persist_result = PersistStaleHandleCleanupForHA(
                            "ClearStaleHandles", tenant_it->first, it->first,
                            it->second, cleanup_plan);
                        if (!persist_result) {
                            ++it;
                            continue;
                        }
                        ++it;
                        continue;
                    }
                }
                if (counts != nullptr) {
                    counts->replicas +=
                        static_cast<int64_t>(cleanup_plan.removed_ids.size());
                }
                if (CleanupStaleHandles(tenant_state, tenant_it->first,
                                        it->first, it->second, is_stale,
                                        &shard)) {
                    it = EraseMetadata(tenant_state, it, tenant_it->first,
                                       QuotaEraseMode::kFull, &shard);
                    if (counts != nullptr) {
                        ++counts->objects;
                    }
                } else {
                    AppendSimpleHAObjectPostImage(tenant_it->first, it->first,
                                                  it->second);
                    ++it;
                }
            } else if (!it->second.IsValid()) {
                if (enable_ha_) {
                    if (enable_oplog_) {
                        auto persist_result = AppendOpLogWithDurableFinalize(
                            OpType::REMOVE, tenant_it->first.value(), it->first,
                            {}, [this](const OpLogEntry& durable_entry) {
                                FinalizeMetadataEraseAfterDurable(
                                    durable_entry, QuotaEraseMode::kFull);
                            });
                        if (!persist_result) {
                            LOG(WARNING)
                                << "ClearStaleHandles(last replica)"
                                << ": REMOVE persist failed for key="
                                << it->first << ", err="
                                << static_cast<int>(persist_result.error());
                            ++it;
                            continue;
                        }
                        ++it;
                        continue;
                    }
                }
                it = EraseMetadata(tenant_state, it, tenant_it->first,
                                   QuotaEraseMode::kFull, &shard);
                if (counts != nullptr) {
                    ++counts->objects;
                }
            } else {
                ++it;
            }
        }
        // The departed client's offload sources go with its replicas.
        PruneDepartedOffloadSources(tenant_state);
        if (tenant_state.Empty()) {
            tenant_it = shard->tenants.erase(tenant_it);
        } else {
            ++tenant_it;
        }
    }
    return scanned;
}

void MasterService::ClearStaleHandles(
    const std::function<bool(const Replica&)>& is_stale) {
    // The sweep scans every object (an unmount, an expiry): its time and the
    // objects scanned show what one costs.
    const ha::simple_ha::StageTimer timer;
    int64_t scanned = 0;
    for (size_t i = 0; i < kNumShards; i++) {
        scanned += ClearStaleHandlesInShard(i, is_stale);
    }
    if (simple_ha_local_checkpoint_) {
        auto& metrics = ha::simple_ha::SimpleHAMetrics::instance();
        metrics.leader_sweeps_total.inc();
        metrics.leader_sweep_us_total.inc(timer.ElapsedUs());
        metrics.leader_sweep_objects_total.inc(scanned);
    }
}

bool MasterService::IsLocalDiskBeingCleanedUp(const UUID& owner) const {
    if (departing_local_disk_count_.load(std::memory_order_acquire) == 0) {
        return false;
    }
    std::shared_lock<std::shared_mutex> lock(departing_local_disk_mutex_);
    return departing_local_disk_owners_.contains(owner);
}

bool MasterService::IsLocalDiskReplicaOfDepartedOwner(
    const Replica& replica) const {
    if (departing_local_disk_count_.load(std::memory_order_acquire) == 0) {
        return false;
    }
    const auto owner = replica.get_local_disk_client_id();
    return owner.has_value() && IsLocalDiskBeingCleanedUp(*owner);
}

bool MasterService::IsValidLocalDiskReplica(const Replica& replica) const {
    return replica.is_local_disk_replica() && replica.is_completed() &&
           !IsLocalDiskReplicaOfDepartedOwner(replica) &&
           !IsUnreadableExpiredReplica(replica);
}

void MasterService::MarkLocalDiskDeparting(const UUID& owner) {
    std::unique_lock<std::shared_mutex> lock(departing_local_disk_mutex_);
    ++departing_local_disk_owners_[owner];
    departing_local_disk_count_.fetch_add(1, std::memory_order_release);
}

void MasterService::UnmarkLocalDiskDeparting(const UUID& owner) {
    std::unique_lock<std::shared_mutex> lock(departing_local_disk_mutex_);
    auto it = departing_local_disk_owners_.find(owner);
    if (it == departing_local_disk_owners_.end()) {
        return;
    }
    if (--it->second == 0) {
        departing_local_disk_owners_.erase(it);
    }
    departing_local_disk_count_.fetch_sub(1, std::memory_order_release);
}

void MasterService::EnqueueUnmountCleanup(UnmountCleanupTarget target) {
    target.start_time = std::chrono::steady_clock::now();
    target.wal = LoadSimpleHAWal();
    unmount_cleanup_in_progress_.fetch_add(1, std::memory_order_acq_rel);
    {
        std::lock_guard<std::mutex> lock(unmount_cleanup_mutex_);
        unmount_cleanup_pending_.push_back(std::move(target));
        MasterMetricManager::instance().set_unmount_cleanup_targets(
            static_cast<int64_t>(
                unmount_cleanup_in_progress_.load(std::memory_order_relaxed)));
    }
    WakeEvictionThread();
}

void MasterService::RunUnmountCleanupStep(size_t max_shards) {
    if (unmount_cleanup_in_progress_.load(std::memory_order_acquire) == 0 ||
        !SimpleHAServeAllowed()) {
        return;
    }
    DropStaleUnmountCleanup();
    {
        std::lock_guard<std::mutex> lock(unmount_cleanup_mutex_);
        for (auto& target : unmount_cleanup_pending_) {
            target.removed_before = unmount_cleanup_removed_;
            unmount_cleanup_active_.push_back(std::move(target));
        }
        unmount_cleanup_pending_.clear();
    }
    if (unmount_cleanup_active_.empty()) {
        PublishUnmountCleanupProgress();
        return;
    }

    // One predicate for every target in progress: a memory segment's
    // replicas lost their allocator, a local disk's are found by owner.
    // A memory segment unmounted for one target sweeps the replicas of every
    // released segment, as ClearInvalidHandles always did.
    // The holders' promotions are cancelled in the same shard pass; a pass
    // with holders only sweeps no replica.
    std::unordered_set<UUID, boost::hash<UUID>> departed_owners;
    std::unordered_set<UUID, boost::hash<UUID>> promotion_holders;
    bool sweep_replicas = false;
    for (const auto& target : unmount_cleanup_active_) {
        if (target.kind == UnmountCleanupTarget::Kind::kHolderPromotions) {
            promotion_holders.insert(target.id);
            continue;
        }
        sweep_replicas = true;
        if (target.kind == UnmountCleanupTarget::Kind::kLocalDisk) {
            departed_owners.insert(target.id);
        }
    }
    const auto is_stale = [&departed_owners](const Replica& replica) {
        if (!replica.is_completed()) {
            return false;
        }
        if (replica.has_invalid_mem_handle() ||
            replica.has_invalid_nof_handle()) {
            return true;
        }
        const auto owner = replica.get_local_disk_client_id();
        return owner.has_value() && departed_owners.contains(*owner);
    };

    const ha::simple_ha::StageTimer timer;
    int64_t scanned = 0;
    size_t shards = 0;
    size_t replica_shards_swept = 0;
    StaleHandleSweepCounts removed;
    {
        // The standby derives this cleanup from the UNMOUNT entries.
        SimpleHAObjectSuppression suppress(this);
        std::shared_lock<std::shared_mutex> snapshot_lock(snapshot_mutex_);
        for (; shards < max_shards; ++shards) {
            if (!SimpleHAServeAllowed()) {
                break;
            }
            if (sweep_replicas) {
                scanned += ClearStaleHandlesInShard(unmount_cleanup_cursor_,
                                                    is_stale, &removed);
                ++replica_shards_swept;
            }
            if (!promotion_holders.empty()) {
                std::unordered_map<UUID, size_t, boost::hash<UUID>> by_holder;
                if (CancelHolderPromotionsInShard(unmount_cleanup_cursor_,
                                                  promotion_holders,
                                                  &by_holder) > 0) {
                    for (auto& target : unmount_cleanup_active_) {
                        auto it = by_holder.find(target.id);
                        if (target.kind ==
                                UnmountCleanupTarget::Kind::kHolderPromotions &&
                            it != by_holder.end()) {
                            target.promotions_cancelled += it->second;
                        }
                    }
                }
            }
            unmount_cleanup_cursor_ =
                (unmount_cleanup_cursor_ + 1) % kNumShards;
            bool all_done = true;
            for (auto& target : unmount_cleanup_active_) {
                if (target.shards_done < kNumShards) {
                    ++target.shards_done;
                }
                all_done &= target.shards_done >= kNumShards;
            }
            if (all_done) {
                ++shards;
                break;
            }
            NotifyScanUnitDone();
            // A waiting request is served before the next shard.
            if (KeyedRequestsWaiting()) {
                ++shards;
                break;
            }
        }
    }
    if (simple_ha_local_checkpoint_ && replica_shards_swept > 0) {
        auto& metrics = ha::simple_ha::SimpleHAMetrics::instance();
        unmount_cleanup_replica_shards_ += replica_shards_swept;
        if (unmount_cleanup_replica_shards_ >= kNumShards) {
            metrics.leader_sweeps_total.inc(static_cast<int64_t>(
                unmount_cleanup_replica_shards_ / kNumShards));
            unmount_cleanup_replica_shards_ %= kNumShards;
        }
        metrics.leader_sweep_us_total.inc(timer.ElapsedUs());
        metrics.leader_sweep_objects_total.inc(scanned);
    }
    unmount_cleanup_removed_.replicas += removed.replicas;
    unmount_cleanup_removed_.objects += removed.objects;
    MasterMetricManager::instance().inc_unmount_cleanup_removed(
        removed.replicas, removed.objects);

    for (auto it = unmount_cleanup_active_.begin();
         it != unmount_cleanup_active_.end();) {
        if (it->shards_done < kNumShards) {
            ++it;
            continue;
        }
        CommitUnmountCleanupTarget(*it);
        it = unmount_cleanup_active_.erase(it);
    }
    PublishUnmountCleanupProgress();
}

void MasterService::PublishUnmountCleanupProgress() {
    size_t left = 0;
    for (const auto& target : unmount_cleanup_active_) {
        const size_t target_left =
            kNumShards - std::min(target.shards_done, kNumShards);
        left = left == 0 ? target_left : std::min(left, target_left);
    }
    MasterMetricManager::instance().set_unmount_cleanup_shards_left(
        static_cast<int64_t>(left));
}

void MasterService::CommitUnmountCleanupTarget(UnmountCleanupTarget& target) {
    {
        // A remount, a mount or an UNMOUNT of the same client is serialized
        // with this commit, as with the synchronous cleanup.
        [[maybe_unused]] const auto local_disk_lock =
            LockSimpleHALocalDisk(target.client_id);
        std::shared_lock<std::shared_mutex> snapshot_lock(snapshot_mutex_);
        const auto wal = LoadSimpleHAWal();
        if (simple_ha_local_checkpoint_ && (!wal || wal != target.wal.lock())) {
            // The term ended after the sweep (a demotion between the sweep
            // and here): as DropStaleUnmountCleanup, leave the segment to
            // the drain and append nothing.
            if (target.kind == UnmountCleanupTarget::Kind::kLocalDisk) {
                UnmarkLocalDiskDeparting(target.id);
            }
            LOG(WARNING) << "client_id=" << target.client_id
                         << ", warn=unmount_cleanup_outlived_its_leader_term";
        } else if (target.kind == UnmountCleanupTarget::Kind::kMemorySegment &&
                   !target.segment_committed) {
            {
                ScopedSegmentAccess segment_access =
                    segment_manager_.getSegmentAccess();
                auto err = segment_access.CommitUnmountSegment(
                    target.id, target.client_id, target.dec_capacity);
                if (err != ErrorCode::OK) {
                    LOG(ERROR)
                        << "segment_id=" << target.id
                        << ", segment_name=" << target.segment_name
                        << ", error=commit_unmount_failed: " << toString(err);
                }
                AppendSimpleHASegmentUnmount(
                    target.id, ha::simple_ha::SegmentKind::kMemory,
                    target.client_id);
            }
            if (target.cleanup_http_metadata) {
                cleanupHttpMetadata(target.segment_name);
            }
            RecomputeTenantEffectiveQuotas();
        } else if (target.kind == UnmountCleanupTarget::Kind::kLocalDisk) {
            // Swept, the UNMOUNT entry not yet appended (tests).
            if (simple_ha_local_disk_unmount_observer_for_testing_) {
                simple_ha_local_disk_unmount_observer_for_testing_();
            }
            AppendSimpleHASegmentUnmount(target.id,
                                         ha::simple_ha::SegmentKind::kLocalDisk,
                                         target.client_id);
            UnmarkLocalDiskDeparting(target.id);
            RecomputeTenantEffectiveQuotas();
        }
        // A memory segment committed when it was unmounted (without Simple
        // HA) only needed its sweep.
    }
    const auto elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - target.start_time)
            .count();
    MasterMetricManager::instance().observe_unmount_cleanup_latency_ms(
        elapsed_ms);
    LOG(INFO) << "client_id=" << target.client_id << ", "
              << (target.kind == UnmountCleanupTarget::Kind::kMemorySegment
                      ? "segment_name=" + target.segment_name
                  : target.kind == UnmountCleanupTarget::Kind::kLocalDisk
                      ? std::string("local_disk")
                      : "promotions_cancelled_during_sweep=" +
                            std::to_string(target.promotions_cancelled))
              << ", action=" << target.action << ", cleanup_ms=" << elapsed_ms
              << ", removed_replicas_during_sweep="
              << unmount_cleanup_removed_.replicas -
                     target.removed_before.replicas
              << ", removed_objects_during_sweep="
              << unmount_cleanup_removed_.objects -
                     target.removed_before.objects;
    unmount_cleanup_in_progress_.fetch_sub(1, std::memory_order_acq_rel);
    MasterMetricManager::instance().set_unmount_cleanup_targets(
        static_cast<int64_t>(
            unmount_cleanup_in_progress_.load(std::memory_order_relaxed)));
    if (target.on_committed) {
        target.on_committed();
    }
}

void MasterService::DropStaleUnmountCleanup() {
    // Without Simple HA there is no leader term for a target to outlive.
    if (!simple_ha_local_checkpoint_ ||
        unmount_cleanup_in_progress_.load(std::memory_order_acquire) == 0) {
        return;
    }
    {
        std::lock_guard<std::mutex> lock(unmount_cleanup_mutex_);
        for (auto& target : unmount_cleanup_pending_) {
            target.removed_before = unmount_cleanup_removed_;
            unmount_cleanup_active_.push_back(std::move(target));
        }
        unmount_cleanup_pending_.clear();
    }
    const auto wal = LoadSimpleHAWal();
    size_t dropped = 0;
    for (auto it = unmount_cleanup_active_.begin();
         it != unmount_cleanup_active_.end();) {
        if (wal && wal == it->wal.lock()) {
            ++it;
            continue;
        }
        // Its UNMOUNT entry would land in no WAL, or in the next leader's.
        // The drain (or the next promotion's) removes a memory segment left
        // unmounting; a new leader expires a departed client again.
        if (it->kind == UnmountCleanupTarget::Kind::kLocalDisk) {
            UnmarkLocalDiskDeparting(it->id);
        }
        it = unmount_cleanup_active_.erase(it);
        ++dropped;
    }
    if (dropped == 0) {
        return;
    }
    unmount_cleanup_in_progress_.fetch_sub(dropped, std::memory_order_acq_rel);
    MasterMetricManager::instance().set_unmount_cleanup_targets(
        static_cast<int64_t>(
            unmount_cleanup_in_progress_.load(std::memory_order_relaxed)));
    PublishUnmountCleanupProgress();
    LOG(WARNING) << "dropped " << dropped
                 << " unmount cleanup target(s) of a previous leader term";
}

bool MasterService::WaitForUnmountCleanupForTesting(
    std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (unmount_cleanup_in_progress_.load(std::memory_order_acquire) > 0) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return true;
}

std::optional<std::vector<std::string>> MasterService::MemoryListKeysForTesting(
    const std::string& key, const TenantId& tenant_id, bool pending) const {
    MetadataAccessorRO accessor(this,
                                MakeObjectIdentityForRequest(key, tenant_id));
    if (!accessor.Exists() || accessor.GetTenantState() == nullptr) {
        return std::nullopt;
    }
    return accessor.GetTenantState()->metadata.MemoryListKeys(pending);
}

bool MasterService::SetReadLeaseForTesting(
    const std::string& key, const TenantId& tenant_id,
    std::chrono::system_clock::time_point lease) {
    MetadataAccessorRW accessor(this,
                                MakeObjectIdentityForRequest(key, tenant_id));
    if (!accessor.Exists()) {
        return false;
    }
    const auto& metadata = accessor.Get();
    SpinLocker locker(&metadata.lock);
    metadata.lease_timeout = lease;
    return true;
}

std::optional<MasterService::MemoryIndexCensus>
MasterService::CheckMemoryIndexesForTesting() const {
    MemoryIndexCensus census;
    for (size_t i = 0; i < kNumShards; ++i) {
        MetadataShardAccessorRO shard(this, i);
        for (const auto& [tenant_id, tenant_state] : shard->tenants) {
            const ObjectMap& objects = tenant_state.metadata;
            if (!objects.MemoryIndexConsistent()) {
                LOG(ERROR) << "memory index of shard " << i << ", tenant "
                           << tenant_id << " does not match its map";
                return std::nullopt;
            }
            census.entries += static_cast<long>(objects.memory_object_count());
            for (const auto& [key, metadata] : objects) {
                census.holders += metadata.HoldsMemoryReplica() ? 1 : 0;
            }
        }
    }
    return census;
}

bool MasterService::PauseMemoryEvictionForTesting(
    std::chrono::milliseconds timeout) {
    memory_eviction_paused_for_testing_.store(true);
    if (!eviction_thread_.joinable()) {
        return true;
    }
    // A loop that begins after this load sees the flag, and begins once the
    // loop in flight has ended.
    const uint64_t loop = eviction_loops_.load();
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (eviction_running_ && eviction_loops_.load() == loop) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return true;
}

void MasterService::TaskCleanupThreadFunc() {
    LOG(INFO) << "Task cleanup thread started";
    while (task_cleanup_running_) {
        // Wait for the next cleanup interval, but allow fast shutdown.
        {
            std::unique_lock<std::mutex> lk(task_cleanup_mutex_);
            task_cleanup_cv_.wait_for(
                lk, std::chrono::milliseconds(kTaskCleanupThreadSleepMs),
                [&] { return !task_cleanup_running_.load(); });
        }

        if (!task_cleanup_running_) {
            break;
        }

        std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
        {
            auto write_access = task_manager_.get_write_access();
            write_access.prune_expired_tasks();
            write_access.prune_finished_tasks();
        }
        CleanupExpiredSoftPins(std::chrono::system_clock::now());
        CleanupExpiredDynamicReplicationState();
    }
    LOG(INFO) << "Task cleanup thread stopped";
}

auto MasterService::UnmountSegment(const UUID& segment_id,
                                   const UUID& client_id)
    -> tl::expected<void, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    size_t metrics_dec_capacity = 0;  // to update the metrics

    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    // 1. Prepare to unmount the segment by deleting its allocator
    {
        ScopedSegmentAccess segment_access =
            segment_manager_.getSegmentAccess();
        ErrorCode err = segment_access.PrepareUnmountSegment(
            segment_id, metrics_dec_capacity);
        if (err == ErrorCode::SEGMENT_NOT_FOUND) {
            // Return OK because this is an idempotent operation
            return {};
        }
        if (err != ErrorCode::OK) {
            return tl::make_unexpected(err);
        }
    }

    // Cache endpoint before commit removes segment from registry.
    std::string segment_name;
    std::string te_endpoint;
    if (!segment_manager_.GetSegmentBasicInfo(segment_id, segment_name,
                                              te_endpoint)) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }

    // Simple HA: the sweep has to come before the UNMOUNT entry, so the
    // eviction thread sweeps and then commits. Memory replicas on the segment
    // became unreadable when PrepareUnmountSegment released its allocator.
    if (simple_ha_local_checkpoint_) {
        UnmountCleanupTarget target;
        target.kind = UnmountCleanupTarget::Kind::kMemorySegment;
        target.id = segment_id;
        target.client_id = client_id;
        target.segment_name = segment_name;
        target.dec_capacity = metrics_dec_capacity;
        target.action = "unmount_segment";
        EnqueueUnmountCleanup(std::move(target));
        return {};
    }

    // 2. Without HA the eviction thread sweeps the segment's replicas, which
    // became unreadable when PrepareUnmountSegment released its allocator,
    // and the segment is committed now. etcd HA, snapshot and CXL sweep here.
    if (background_work_on_eviction_thread_) {
        UnmountCleanupTarget target;
        target.kind = UnmountCleanupTarget::Kind::kMemorySegment;
        target.id = segment_id;
        target.client_id = client_id;
        target.segment_name = segment_name;
        target.segment_committed = true;
        target.action = "unmount_segment";
        EnqueueUnmountCleanup(std::move(target));
    } else {
        SimpleHAObjectSuppression suppress(this);
        ClearInvalidHandlesLocked();
    }

    // 3. Commit the unmount operation
    {
        ScopedSegmentAccess segment_access =
            segment_manager_.getSegmentAccess();
        auto err = segment_access.CommitUnmountSegment(segment_id, client_id,
                                                       metrics_dec_capacity);
        if (err != ErrorCode::OK) {
            return tl::make_unexpected(err);
        }
        AppendSimpleHASegmentUnmount(
            segment_id, ha::simple_ha::SegmentKind::kMemory, client_id);
    }

    if (enable_oplog_ && ordered_oplog_writer_ && !te_endpoint.empty()) {
        SegmentUnmountOp op{te_endpoint};
        auto bytes = struct_pack::serialize(op);
        PersistSegmentOpForHAOrEnqueue("UnmountSegment",
                                       OpType::SEGMENT_UNMOUNT, te_endpoint,
                                       std::string(bytes.begin(), bytes.end()));
    }
    RecomputeTenantEffectiveQuotas();
    return {};
}

auto MasterService::GracefulUnmountSegment(const UUID& segment_id,
                                           const UUID& client_id,
                                           uint64_t grace_period_ms)
    -> tl::expected<void, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto lock = LockSnapshotExclusive("GracefulUnmountSegment");
    ScopedSegmentAccess segment_access = segment_manager_.getSegmentAccess();

    // Verify ownership: the segment must belong to the calling client
    std::vector<Segment> client_segments;
    auto err = segment_access.GetClientSegments(client_id, client_segments);
    if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }
    bool owned = false;
    for (auto& seg : client_segments) {
        if (seg.id == segment_id) {
            owned = true;
            break;
        }
    }
    if (!owned) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    err = segment_access.PrepareGracefulUnmountSegment(segment_id);
    if (err == ErrorCode::SEGMENT_NOT_FOUND) {
        return {};
    }
    if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }

    auto expire_time = std::chrono::steady_clock::now() +
                       std::chrono::milliseconds(grace_period_ms);
    graceful_unmount_scheduler_.Schedule({segment_id, client_id}, expire_time);
    return {};
}

auto MasterService::UnmountNoFSegment(const UUID& segment_id,
                                      const UUID& client_id)
    -> tl::expected<void, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
#ifndef USE_NOF
    LOG(ERROR) << "client_id=" << client_id << ", segment_id=" << segment_id
               << ", error=nof_pool_disabled";
    return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
#else
    size_t metrics_dec_capacity = 0;  // to update the metrics

    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);

    // 1. Prepare to unmount the segment by deleting its allocator
    {
        ScopedNoFSegmentAccess segment_access =
            nof_segment_manager_.getNoFSegmentAccess();
        ErrorCode err = segment_access.PrepareUnmountSegment(
            segment_id, metrics_dec_capacity);
        if (err == ErrorCode::SEGMENT_NOT_FOUND) {
            // Return OK because this is an idempotent operation
            return {};
        }
        if (err != ErrorCode::OK) {
            return tl::make_unexpected(err);
        }
    }  // Release the segment mutex before long-running step 2 and avoid
       // deadlocks

    // 2. Remove the metadata of the related objects
    {
        SimpleHAObjectSuppression suppress(this);
        ClearInvalidHandlesLocked();
    }

    // 3. Commit the unmount operation
    ScopedNoFSegmentAccess segment_access =
        nof_segment_manager_.getNoFSegmentAccess();
    auto err = segment_access.CommitUnmountSegment(segment_id, client_id,
                                                   metrics_dec_capacity);
    if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }
    AppendSimpleHASegmentUnmount(
        segment_id, ha::simple_ha::SegmentKind::kNoF, client_id);
    {
        std::lock_guard<std::mutex> lock(nof_heartbeat_mutex_);
        nof_heartbeat_states_.erase(segment_id);
    }
    return {};
#endif
}

auto MasterService::ExistKey(const std::string& key, const TenantId& tenant_id)
    -> tl::expected<bool, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    MetadataAccessorRO accessor(this, object_id);
    if (!accessor.Exists()) {
        VLOG(1) << "key=" << key << ", info=object_not_found";
        return false;
    }

    const auto& metadata = accessor.Get();
    if (!HasReadableReplica(metadata)) {
        return false;
    }

    // Grant a lease to the object as it may be further used by the client.
    auto* ts = accessor.GetTenantState();
    if (ts) {
        GrantLeaseForGroup(*ts, object_id.tenant_id, key, metadata);
    } else {
        GrantObjectReadLease(nullptr, object_id.tenant_id, key, metadata,
                             default_kv_lease_ttl_);
    }
    return true;
}

tl::expected<MasterService::BatchExistTerm, ErrorCode>
MasterService::CaptureBatchExistTerm() const {
    auto wal = simple_ha_local_checkpoint_ ? LoadSimpleHAWal() : nullptr;
    if ((simple_ha_local_checkpoint_ && !wal) || !SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    return BatchExistTerm{wal};
}

std::vector<tl::expected<bool, ErrorCode>> MasterService::BatchExistKey(
    const std::vector<std::string>& keys, const TenantId& tenant_id) {
    auto term = CaptureBatchExistTerm();
    if (!term) {
        return std::vector<tl::expected<bool, ErrorCode>>(
            keys.size(), tl::make_unexpected(term.error()));
    }
    return BatchExistKey(keys, tenant_id, *term);
}

std::vector<tl::expected<bool, ErrorCode>> MasterService::BatchExistKey(
    const std::vector<std::string>& keys, const TenantId& tenant_id,
    const BatchExistTerm& term, const std::atomic<bool>* stop) {
    const auto stopped = [&] {
        return stop != nullptr && stop->load(std::memory_order_relaxed);
    };
    // The leader WAL `term` was captured under. A demotion takes it off with
    // snapshot_mutex_ held exclusively before it drains the serving state, so
    // checking it under the shared lock of each shard is enough to never read
    // a drained shard; the serve gate, dearer to read, is checked once on
    // entry and once before answering. `stop` aborts a running background
    // lookup at the next shard while RefuseBatchExistRequests waits for it,
    // before StopSimpleHALeader clears the WAL.
    const auto same_wal = [&] {
        if (!simple_ha_local_checkpoint_) return true;
        const auto wal = LoadSimpleHAWal();
        return wal && wal == term.lock();
    };
    const auto current_term = [&] {
        return !stopped() && same_wal() && SimpleHAServeAllowed();
    };
    const auto unavailable = [&] {
        return std::vector<tl::expected<bool, ErrorCode>>(
            keys.size(),
            tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
    };
    if (!current_term()) return unavailable();
    const TenantId& normalized_tenant = ResolveRequestTenantId(tenant_id);
    std::vector<tl::expected<bool, ErrorCode>> results(keys.size());
    if (keys.empty()) {
        return results;
    }

    std::vector<std::vector<size_t>> indices_by_shard(kNumShards);
    {
        std::shared_lock<std::shared_mutex> group_routing_lock(
            group_routing_mutex_);
        for (size_t i = 0; i < keys.size(); ++i) {
            const size_t shard_idx =
                getMetadataShardIndexLocked(normalized_tenant, keys[i]);
            indices_by_shard[shard_idx].push_back(i);
        }
    }

    const size_t start_shard = randomIndex(kNumShards);
    for (size_t scanned = 0; scanned < kNumShards; ++scanned) {
        const size_t shard_idx =
            (start_shard + kNumShards - scanned) % kNumShards;
        const auto& key_indices = indices_by_shard[shard_idx];
        if (key_indices.empty()) {
            continue;
        }

        if (stopped()) return unavailable();
        std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
        if (stopped() || !same_wal()) return unavailable();
        MetadataShardAccessorRO shard(this, shard_idx);
        auto tenant_it = shard->tenants.find(normalized_tenant);
        if (tenant_it == shard->tenants.end()) {
            for (const size_t i : key_indices) {
                VLOG(1) << "key=" << keys[i]
                        << ", tenant_id=" << normalized_tenant
                        << ", info=object_not_found";
                results[i] = false;
            }
            continue;
        }

        const auto& tenant_state = tenant_it->second;
        for (const size_t i : key_indices) {
            const auto& key = keys[i];
            auto it = tenant_state.metadata.find(key);
            if (it == tenant_state.metadata.end() || !it->second.IsValid()) {
                VLOG(1) << "key=" << key << ", tenant_id=" << normalized_tenant
                        << ", info=object_not_found";
                results[i] = false;
                continue;
            }

            const auto& metadata = it->second;
            if (!HasReadableReplica(metadata)) {
                results[i] = false;
                continue;
            }
            GrantLeaseForGroup(tenant_state, normalized_tenant, key, metadata);
            results[i] = true;
        }
    }
    if (!current_term()) return unavailable();
    return results;
}

auto MasterService::GetAllKeys(const TenantId& tenant_id)
    -> tl::expected<std::vector<std::string>, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::vector<std::string> all_keys;
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    const TenantId& normalized_tenant = ResolveRequestTenantId(tenant_id);
    for (size_t i = 0; i < kNumShards; i++) {
        MetadataShardAccessorRO shard(this, i);
        auto tenant_it = shard->tenants.find(normalized_tenant);
        if (tenant_it == shard->tenants.end()) {
            continue;
        }
        for (const auto& item : tenant_it->second.metadata) {
            if (!HasReadableReplica(item.second)) {
                continue;
            }
            all_keys.push_back(item.first);
        }
    }
    return all_keys;
}

auto MasterService::GetAllSegments()
    -> tl::expected<std::vector<std::string>, ErrorCode> {
    ScopedSegmentAccess segment_access = segment_manager_.getSegmentAccess();
    std::vector<std::string> all_segments;
    auto err = segment_access.GetAllSegments(all_segments);
    if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }
    return all_segments;
}

auto MasterService::GetAllNoFSegments()
    -> tl::expected<std::vector<NoFSegment>, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::vector<MountedNoFSegmentSnapshot> mounted_segments;
    nof_segment_manager_.GetMountedSegmentsSnapshot(mounted_segments);

    std::vector<NoFSegment> result;
    for (const auto& segment : mounted_segments) {
        result.push_back(segment.segment);
    }

    return result;
}

auto MasterService::GetNoFSegmentsByName(const std::string& segment_name)
    -> tl::expected<std::vector<NoFSegmentOwnerInfo>, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    return nof_segment_manager_.GetSegmentsByName(segment_name);
}

auto MasterService::GetSegmentsDetail()
    -> tl::expected<std::vector<SegmentDetailInfo>, ErrorCode> {
    ScopedSegmentAccess segment_access = segment_manager_.getSegmentAccess();

    // Get full info of all segments (including Segment and client_id)
    std::vector<std::pair<Segment, UUID>> all_segments;
    auto err = segment_access.GetAllSegments(all_segments);
    if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }

    std::vector<SegmentDetailInfo> result;
    result.reserve(all_segments.size());

    for (const auto& [segment, client_id] : all_segments) {
        SegmentDetailInfo info;
        info.segment_name = segment.name;
        info.segment_id = segment.id;
        info.client_id = client_id;
        info.base_address = segment.base;
        info.size_bytes = segment.size;
        info.te_endpoint = segment.te_endpoint;
        info.protocol = segment.protocol;

        // Query segment status
        segment_access.GetSegmentStatusByName(segment.name, info.status);

        // Query allocator used/capacity
        size_t used = 0, capacity = 0;
        segment_access.QuerySegments(segment.name, used, capacity);
        info.allocator_used_bytes = used;
        info.allocator_capacity_bytes = capacity;

        result.push_back(std::move(info));
    }

    return result;
}

auto MasterService::QuerySegments(const std::string& segment)
    -> tl::expected<std::pair<size_t, size_t>, ErrorCode> {
    ScopedSegmentAccess segment_access = segment_manager_.getSegmentAccess();
    size_t used, capacity;
    auto err = segment_access.QuerySegments(segment, used, capacity);
    if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }
    return std::make_pair(used, capacity);
}

auto MasterService::QuerySegmentStatus(const std::string& segment_name)
    -> tl::expected<SegmentStatus, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    ScopedSegmentAccess segment_access = segment_manager_.getSegmentAccess();
    SegmentStatus status = SegmentStatus::UNDEFINED;
    auto err = segment_access.GetSegmentStatusByName(segment_name, status);
    if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }
    return status;
}

auto MasterService::QuerySegmentStatusById(const UUID& segment_id)
    -> tl::expected<SegmentStatus, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    ScopedSegmentAccess segment_access = segment_manager_.getSegmentAccess();
    SegmentStatus status = SegmentStatus::UNDEFINED;
    auto err = segment_access.GetSegmentStatusById(segment_id, status);
    if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }
    return status;
}

tl::expected<void, ErrorCode> MasterService::RestoreFromStandbySnapshot(
    const std::vector<StandbyObjectEntry>& objects,
    uint64_t initial_oplog_sequence_id,
    const std::vector<StandbySegmentInfo>& segments) {
    if (enable_dfs_) {
        LOG(ERROR) << "RestoreFromStandbySnapshot: DFS allocator state "
                      "restoration is not supported";
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    // Restored records are the base state of the new WAL instance.
    SimpleHAWalSuppression suppress(simple_ha_wal_suppressed_);
    // The ordered writer initializes its sequence from durable_prefix.
    auto snapshot_lock = LockSnapshotExclusive("RestoreFromStandbySnapshot");

    const auto resolve_standby_object = [](const StandbyObjectEntry& entry) {
        auto [scoped_tenant_id, user_key] = TenantId::ParseScopedKey(entry.key);
        TenantId tenant_id(entry.tenant_id);
        if (tenant_id.IsDefault() && !scoped_tenant_id.IsDefault()) {
            tenant_id = std::move(scoped_tenant_id);
        }
        return std::make_pair(std::move(tenant_id), std::move(user_key));
    };

    std::vector<StandbySegmentInfo> restored_memory_segments;
    std::unordered_map<std::string, const StandbySegmentInfo*>
        memory_segments_by_alias;
    std::unordered_map<std::string, std::shared_ptr<BufferAllocatorBase>>
        restored_allocators;
    std::unordered_set<std::string> restored_invalid_endpoints;
    for (const auto& seg : segments) {
        if (!seg.is_memory_segment) {
            continue;
        }
        if (seg.segment_name.empty() || seg.transport_endpoint.empty() ||
            seg.capacity == 0) {
            LOG(ERROR) << "RestoreFromStandbySnapshot: invalid memory segment "
                       << "name=" << seg.segment_name
                       << ", endpoint=" << seg.transport_endpoint
                       << ", capacity=" << seg.capacity;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        const auto add_alias = [&](const std::string& alias) {
            return memory_segments_by_alias.emplace(alias, &seg).second;
        };
        if (!add_alias(seg.transport_endpoint) ||
            (seg.segment_name != seg.transport_endpoint &&
             !add_alias(seg.segment_name))) {
            LOG(ERROR)
                << "RestoreFromStandbySnapshot: ambiguous memory segment "
                << "name=" << seg.segment_name
                << ", endpoint=" << seg.transport_endpoint;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }

        restored_memory_segments.push_back(seg);
        auto allocator = std::make_shared<DummyBufferAllocator>(
            seg.segment_name, seg.transport_endpoint);
        restored_allocators[seg.transport_endpoint] = allocator;
        if (seg.segment_name != seg.transport_endpoint) {
            restored_allocators[seg.segment_name] = allocator;
        }
        if (!segment_manager_.HasSegmentByEndpoint(seg.transport_endpoint)) {
            restored_invalid_endpoints.insert(seg.transport_endpoint);
            if (seg.segment_name != seg.transport_endpoint) {
                restored_invalid_endpoints.insert(seg.segment_name);
            }
        }
    }

    struct PreparedObject {
        const StandbyObjectEntry* entry;
        TenantId tenant_id;
        std::string user_key;
        std::vector<Replica> replicas;
    };
    std::unordered_map<size_t, std::vector<PreparedObject>> objects_by_shard;
    std::unordered_set<std::string> object_ids;
    std::unordered_map<const StandbySegmentInfo*,
                       std::vector<std::pair<uintptr_t, uint64_t>>>
        memory_ranges;
    std::unordered_map<std::string, uint64_t> restored_accounted_memory_bytes;

    for (const auto& entry : objects) {
        auto [tenant_id, user_key] = resolve_standby_object(entry);
        if (!tenant_id.IsValid()) {
            LOG(ERROR) << "RestoreFromStandbySnapshot: invalid tenant_id="
                       << entry.tenant_id << ", key=" << entry.key;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (!object_ids.insert(tenant_id.MakeScopedKey(user_key)).second) {
            LOG(ERROR)
                << "RestoreFromStandbySnapshot: duplicate object, tenant="
                << tenant_id.value() << ", key=" << user_key;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        const size_t existing_shard_idx =
            getMetadataShardIndex(tenant_id, user_key);
        {
            MetadataShardAccessorRO existing_shard(this, existing_shard_idx);
            auto existing_tenant = existing_shard->tenants.find(tenant_id);
            if (existing_tenant != existing_shard->tenants.end() &&
                existing_tenant->second.metadata.contains(user_key)) {
                LOG(ERROR)
                    << "RestoreFromStandbySnapshot: object already exists, "
                    << "tenant=" << tenant_id.value() << ", key=" << user_key;
                return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
            }
        }
        const auto shard_idx = entry.metadata.group_id.empty()
                                   ? getShardIndex(tenant_id, user_key)
                                   : getShardIndex(entry.metadata.group_id);
        const auto& standby_meta = entry.metadata;
        std::vector<Replica> replicas;
        replicas.reserve(standby_meta.replicas.size());

        for (const auto& desc : standby_meta.replicas) {
            if (desc.is_memory_replica()) {
                const auto& buffer =
                    desc.get_memory_descriptor().buffer_descriptor;
                auto segment_it =
                    memory_segments_by_alias.find(buffer.transport_endpoint_);
                if (segment_it == memory_segments_by_alias.end()) {
                    LOG(ERROR) << "RestoreFromStandbySnapshot: unknown memory "
                               << "endpoint=" << buffer.transport_endpoint_
                               << ", tenant=" << tenant_id.value()
                               << ", key=" << user_key;
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                }
                if (buffer.size_ != standby_meta.size || buffer.size_ == 0 ||
                    buffer.buffer_address_ >
                        std::numeric_limits<uintptr_t>::max() - buffer.size_) {
                    LOG(ERROR) << "RestoreFromStandbySnapshot: invalid memory "
                               << "descriptor, tenant=" << tenant_id.value()
                               << ", key=" << user_key;
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                }

                const auto* segment = segment_it->second;
                if (desc.status != ReplicaStatus::REMOVED &&
                    desc.status != ReplicaStatus::FAILED) {
                    auto& bytes =
                        restored_accounted_memory_bytes[segment->segment_name];
                    if (bytes > segment->capacity ||
                        buffer.size_ > segment->capacity - bytes) {
                        LOG(ERROR)
                            << "RestoreFromStandbySnapshot: memory descriptors "
                            << "exceed segment capacity, segment="
                            << segment->segment_name;
                        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                    }
                    bytes += buffer.size_;
                    memory_ranges[segment].emplace_back(buffer.buffer_address_,
                                                        buffer.size_);
                }

                auto alloc = restored_allocators.at(buffer.transport_endpoint_);
                replicas.emplace_back(
                    std::make_unique<AllocatedBuffer>(alloc, buffer),
                    desc.status);
            } else if (desc.is_nof_replica()) {
                const auto& buffer =
                    desc.get_nof_descriptor().buffer_descriptor;
                if (buffer.size_ != standby_meta.size || buffer.size_ == 0) {
                    LOG(ERROR) << "RestoreFromStandbySnapshot: invalid NoF "
                               << "descriptor, tenant=" << tenant_id.value()
                               << ", key=" << user_key;
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                }
                auto& alloc = restored_allocators[buffer.transport_endpoint_];
                if (!alloc) {
                    alloc = std::make_shared<DummyBufferAllocator>(
                        buffer.transport_endpoint_, buffer.transport_endpoint_);
                }
                replicas.emplace_back(
                    std::make_unique<AllocatedBuffer>(alloc, buffer),
                    desc.status, ReplicaType::NOF_SSD);
            } else if (desc.is_disk_replica()) {
                const auto& disk_desc = desc.get_disk_descriptor();
                if (disk_desc.object_size != standby_meta.size) {
                    LOG(ERROR) << "RestoreFromStandbySnapshot: invalid disk "
                               << "descriptor, tenant=" << tenant_id.value()
                               << ", key=" << user_key;
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                }
                replicas.emplace_back(disk_desc.file_path,
                                      disk_desc.object_size, desc.status);
            } else {
                const auto& local_disk_desc = desc.get_local_disk_descriptor();
                if (local_disk_desc.object_size != standby_meta.size) {
                    LOG(ERROR)
                        << "RestoreFromStandbySnapshot: invalid local disk "
                        << "descriptor, tenant=" << tenant_id.value()
                        << ", key=" << user_key;
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                }
                replicas.push_back(Replica::MakeLocalDisk(
                    local_disk_desc.client_id,
                    local_disk_desc.transport_endpoint, desc.status,
                    local_disk_desc.disk_loc));
            }
        }
        objects_by_shard[shard_idx].push_back({&entry, std::move(tenant_id),
                                               std::move(user_key),
                                               std::move(replicas)});
    }

    for (auto& [segment, ranges] : memory_ranges) {
        (void)segment;
        std::sort(ranges.begin(), ranges.end());
        for (size_t i = 1; i < ranges.size(); ++i) {
            if (ranges[i].first < ranges[i - 1].first + ranges[i - 1].second) {
                LOG(ERROR) << "RestoreFromStandbySnapshot: overlapping memory "
                           << "descriptors";
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
        }
    }

    for (const auto& [shard_idx, shard_objects] : objects_by_shard) {
        MetadataShardAccessorRW shard(this, shard_idx);
        for (const auto& object : shard_objects) {
            auto tenant = shard->tenants.find(object.tenant_id);
            if (tenant != shard->tenants.end() &&
                tenant->second.metadata.contains(object.user_key)) {
                return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
            }
        }
    }

    for (const auto& [segment, bytes] : standby_accounted_memory_bytes_) {
        MasterMetricManager::instance().dec_allocated_mem_size(
            segment, static_cast<int64_t>(bytes));
    }
    for (const auto& [segment, bytes] : restored_accounted_memory_bytes) {
        MasterMetricManager::instance().inc_allocated_mem_size(
            segment, static_cast<int64_t>(bytes));
    }
    standby_accounted_memory_bytes_ =
        std::move(restored_accounted_memory_bytes);
    standby_memory_segments_ = std::move(restored_memory_segments);
    standby_allocator_keepalive_ = std::move(restored_allocators);
    invalid_replica_endpoints_ = std::move(restored_invalid_endpoints);

    const auto now = std::chrono::system_clock::now();
    for (auto& [shard_idx, shard_objects] : objects_by_shard) {
        MetadataShardAccessorRW shard(this, shard_idx);
        for (auto& object : shard_objects) {
            const auto& standby_meta = object.entry->metadata;
            auto& tenant_state =
                GetOrCreateTenantState(shard.get(), object.tenant_id);
            PrepareObjectMapInsert(shard.get(), tenant_state);
            tenant_state.metadata.emplace(
                std::piecewise_construct,
                std::forward_as_tuple(object.user_key),
                std::forward_as_tuple(
                    standby_meta.client_id, now, standby_meta.size,
                    std::move(object.replicas), std::nullopt,
                    standby_meta.hard_pinned.value_or(false),
                    standby_meta.data_type, standby_meta.group_id));
            if (!standby_meta.group_id.empty()) {
                RegisterGroupMember(tenant_state, object.tenant_id,
                                    object.user_key, standby_meta.group_id);
            }
            tenant_state.processing_keys.erase(object.user_key);
        }
    }

    if (enable_multi_tenants_) {
        RebuildTenantQuotaUsageFromMetadata();
    }

    LOG(INFO) << "Restored from standby: " << objects.size() << " objects, "
              << segments.size()
              << " segments, initial_seq_id=" << initial_oplog_sequence_id
              << ", invalid_endpoints=" << invalid_replica_endpoints_.size();
    return {};
}

auto MasterService::QueryIp(const UUID& client_id)
    -> tl::expected<std::vector<std::string>, ErrorCode> {
    ScopedSegmentAccess segment_access = segment_manager_.getSegmentAccess();
    std::vector<Segment> segments;
    ErrorCode err = segment_access.GetClientSegments(client_id, segments);
    if (err != ErrorCode::OK) {
        if (err == ErrorCode::SEGMENT_NOT_FOUND) {
            VLOG(1) << "QueryIp: client_id=" << client_id
                    << " not found or has no segments";
            return tl::make_unexpected(ErrorCode::CLIENT_NOT_FOUND);
        }

        LOG(ERROR) << "QueryIp: failed to get segments for client_id="
                   << client_id << ", error=" << toString(err);

        return tl::make_unexpected(err);
    }

    std::unordered_set<std::string> unique_ips;
    unique_ips.reserve(segments.size());
    for (const auto& segment : segments) {
        if (!segment.te_endpoint.empty()) {
            unique_ips.emplace(getHostNameWithoutPort(segment.te_endpoint));
        }
    }

    if (unique_ips.empty()) {
        LOG(WARNING) << "QueryIp: client_id=" << client_id
                     << " has no valid IP addresses";
        return {};
    }
    std::vector<std::string> result(unique_ips.begin(), unique_ips.end());
    return result;
}

auto MasterService::BatchQueryIp(const std::vector<UUID>& client_ids)
    -> tl::expected<
        std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
        ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>
        results;
    results.reserve(client_ids.size());
    for (const auto& client_id : client_ids) {
        auto ip_result = QueryIp(client_id);
        if (ip_result.has_value()) {
            results.emplace(client_id, std::move(ip_result.value()));
        }
    }
    return results;
}

auto MasterService::BatchReplicaClear(
    const std::vector<std::string>& object_keys, const UUID& client_id,
    const std::string& segment_name)
    -> tl::expected<std::vector<std::string>, ErrorCode> {
    return BatchReplicaClear(object_keys, client_id, segment_name, "default");
}

auto MasterService::BatchReplicaClear(
    const std::vector<std::string>& object_keys, const UUID& client_id,
    const std::string& segment_name, const std::string& tenant_id)
    -> tl::expected<std::vector<std::string>, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    std::vector<std::string> cleared_keys;
    cleared_keys.reserve(object_keys.size());
    const bool clear_all_segments = segment_name.empty();
    const TenantId requested_tenant(tenant_id);
    if (!requested_tenant.IsValid()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const TenantId& normalized_tenant =
        ResolveRequestTenantId(requested_tenant);

    for (const auto& key : object_keys) {
        if (key.empty()) {
            LOG(WARNING) << "BatchReplicaClear: tenant=" << normalized_tenant
                         << " empty key, skipping";
            continue;
        }
        MetadataAccessorRW accessor(this,
                                    MakeObjectIdentity(key, normalized_tenant));
        if (!accessor.Exists()) {
            LOG(WARNING) << "BatchReplicaClear: tenant=" << normalized_tenant
                         << " key=" << key << " not found, skipping";
            continue;
        }

        auto& metadata = accessor.Get();

        // Security check: Ensure the requesting client owns the object.
        if (metadata.client_id != client_id) {
            LOG(WARNING) << "BatchReplicaClear: tenant=" << normalized_tenant
                         << " key=" << key << " belongs to different client_id="
                         << metadata.client_id << ", expected=" << client_id
                         << ", skipping";
            continue;
        }

        // Safety check: Do not clear an object that has an active lease.
        if (!IsObjectLeaseExpired(metadata)) {
            LOG(WARNING) << "BatchReplicaClear: tenant=" << normalized_tenant
                         << " key=" << key << " has active lease, skipping";
            continue;
        }

        if (clear_all_segments) {
            // Check if all replicas are complete. Incomplete replicas could
            // indicate an ongoing Put operation, and clearing during this time
            // could lead to an inconsistent state or interfere with the write.
            if (!metadata.AllReplicas(&Replica::fn_is_completed)) {
                LOG(WARNING)
                    << "BatchReplicaClear: tenant=" << normalized_tenant
                    << " key=" << key << " has incomplete replicas, skipping";
                continue;
            }

            if (enable_ha_) {
                if (enable_oplog_) {
                    auto reservation = ReserveBatchOpLogSlot();
                    if (!reservation) {
                        continue;
                    }
                    std::vector<ReplicaID> removed_ids;
                    metadata.VisitReplicas(
                        &Replica::fn_is_completed,
                        [&removed_ids](Replica& replica) {
                            removed_ids.push_back(replica.id());
                            replica.mark_removed();
                        });
                    auto persist_result =
                        AppendReservedOpLogWithDurableFinalize(
                            std::move(reservation.value()), OpType::REMOVE,
                            normalized_tenant.value(), key, {},
                            [this, removed_ids = std::move(removed_ids)](
                                const OpLogEntry& durable_entry) {
                                FinalizeRemovedReplicasAfterDurable(
                                    durable_entry, removed_ids,
                                    QuotaEraseMode::kFull);
                            });
                    if (!persist_result) {
                        continue;
                    }
                    cleared_keys.emplace_back(key);
                    VLOG(1)
                        << "BatchReplicaClear: tenant=" << normalized_tenant
                        << " successfully cleared all replicas for key=" << key
                        << " for client_id=" << client_id;
                    continue;
                }
            }

            // Erase the entire metadata (all replicas will be deallocated)
            // accessor.Erase() internally calls EraseMetadata which already
            // decrements disk_object_count via OnDiskReplicaRemoved.
            accessor.Erase();
            cleared_keys.emplace_back(key);
            VLOG(1) << "BatchReplicaClear: tenant=" << normalized_tenant
                    << " successfully cleared all replicas for key=" << key
                    << " for client_id=" << client_id;
        } else {
            // Clear only replicas on the specified segment_name
            const auto match_replica_on_segment =
                [&](const Replica& replica) -> bool {
                if (!replica.is_completed()) {
                    return false;
                }
                const auto segment_names = replica.get_segment_names();
                for (const auto& seg_name : segment_names) {
                    if (seg_name.has_value() &&
                        seg_name.value() == segment_name) {
                        return true;
                    }
                }
                return false;
            };

            if (!metadata.HasReplica(match_replica_on_segment)) {
                LOG(WARNING)
                    << "BatchReplicaClear: tenant=" << normalized_tenant
                    << " key=" << key
                    << " has no replica on segment_name=" << segment_name
                    << ", skipping";
                continue;
            }

            bool had_completed_disk_on_segment =
                metadata.HasReplica([&segment_name](const Replica& r) {
                    if (!r.is_local_disk_replica() || !r.is_completed())
                        return false;
                    for (const auto& name : r.get_segment_names()) {
                        if (name.has_value() && name.value() == segment_name)
                            return true;
                    }
                    return false;
                });

            if (enable_ha_) {
                if (enable_oplog_) {
                    auto reservation = ReserveBatchOpLogSlot();
                    if (!reservation) {
                        continue;
                    }
                    auto remaining = BuildRemainingReplicaDescriptors(
                        metadata,
                        [&match_replica_on_segment](const Replica& r) {
                            return match_replica_on_segment(r);
                        });
                    std::vector<ReplicaID> removed_ids;
                    metadata.VisitReplicas(
                        match_replica_on_segment,
                        [&removed_ids](Replica& replica) {
                            removed_ids.push_back(replica.id());
                            replica.mark_removed();
                        });

                    tl::expected<OpLogEntry, ErrorCode> persist_result;
                    if (remaining.empty()) {
                        persist_result = AppendReservedOpLogWithDurableFinalize(
                            std::move(reservation.value()), OpType::REMOVE,
                            normalized_tenant.value(), key, {},
                            [this, removed_ids = std::move(removed_ids)](
                                const OpLogEntry& durable_entry) {
                                FinalizeRemovedReplicasAfterDurable(
                                    durable_entry, removed_ids,
                                    QuotaEraseMode::kFull);
                            });
                    } else {
                        persist_result = AppendReservedOpLogWithDurableFinalize(
                            std::move(reservation.value()), OpType::PUT_END,
                            normalized_tenant.value(), key,
                            SerializeMetadataForOpLogFromReplicaDescriptors(
                                metadata, remaining),
                            [this, removed_ids = std::move(removed_ids)](
                                const OpLogEntry& durable_entry) {
                                FinalizeRemovedReplicasAfterDurable(
                                    durable_entry, removed_ids,
                                    QuotaEraseMode::kFull);
                            });
                    }
                    if (!persist_result) {
                        continue;
                    }
                    cleared_keys.emplace_back(key);
                    VLOG(1) << "BatchReplicaClear: tenant=" << normalized_tenant
                            << " successfully cleared replicas on segment_name="
                            << segment_name << " for key=" << key
                            << " for client_id=" << client_id;
                    continue;
                }
            }

            EraseReplicasWithCacheTotalAccounting(key, metadata,
                                                  match_replica_on_segment);

            if (had_completed_disk_on_segment &&
                !metadata.HasReplica([](const Replica& r) {
                    return r.is_local_disk_replica() && r.is_completed();
                })) {
                auto& shard = accessor.GetShard();
                shard.OnDiskReplicaRemoved(had_completed_disk_on_segment,
                                           metadata);
            }

            // If no valid replicas remain, erase the entire metadata
            // accessor.Erase() internally calls EraseMetadata which already
            // decrements disk_object_count via OnDiskReplicaRemoved.
            if (!metadata.IsValid()) {
                accessor.Erase();
            } else {
                AppendSimpleHAObjectPostImage(normalized_tenant, key, metadata);
            }

            cleared_keys.emplace_back(key);
            VLOG(1) << "BatchReplicaClear: tenant=" << normalized_tenant
                    << " successfully cleared replicas on segment_name="
                    << segment_name << " for key=" << key
                    << " for client_id=" << client_id;
        }
    }

    return cleared_keys;
}

bool MasterService::IsReplicaReadable(const Replica& replica,
                                      const EcBucketManager* bm) const {
    if (!replica.is_completed() || replica.has_invalid_mem_handle() ||
        replica.has_invalid_nof_handle() ||
        IsLocalDiskReplicaOfDepartedOwner(replica) ||
        IsUnreadableExpiredReplica(replica, bm)) {
        return false;
    }
    if (invalid_replica_endpoints_.empty()) {
        return true;
    }
    if (replica.is_local_disk_replica()) {
        const auto ep = replica.get_local_disk_endpoint();
        return !invalid_replica_endpoints_.contains(std::string(ep));
    }
    const auto descriptor = replica.get_descriptor();
    std::optional<std::string> endpoint;
    if (descriptor.is_memory_replica()) {
        endpoint = descriptor.get_memory_descriptor()
                       .buffer_descriptor.transport_endpoint_;
    } else if (descriptor.is_nof_replica()) {
        endpoint = descriptor.get_nof_descriptor()
                       .buffer_descriptor.transport_endpoint_;
    }
    return !endpoint || !invalid_replica_endpoints_.contains(*endpoint);
}

bool MasterService::HasReadableReplica(const ObjectMetadata& metadata) const {
    return metadata.HasReplica(
        [this](const Replica& replica) { return IsReplicaReadable(replica); });
}

bool MasterService::IsEvictableMemoryReplica(const Replica& replica) const {
    return replica.is_memory_replica() && IsReplicaReadable(replica) &&
           replica.get_refcnt() == 0;
}

auto MasterService::GetReplicaListByRegex(const std::string& regex_pattern,
                                          const TenantId& tenant_id)
    -> tl::expected<
        std::unordered_map<std::string, std::vector<Replica::Descriptor>>,
        ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::unordered_map<std::string, std::vector<Replica::Descriptor>> results;
    std::regex pattern;

    try {
        pattern = std::regex(regex_pattern, std::regex::ECMAScript);
    } catch (const std::regex_error& e) {
        LOG(ERROR) << "Invalid regex pattern: " << regex_pattern
                   << ", error: " << e.what();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    const TenantId& normalized_tenant = ResolveRequestTenantId(tenant_id);
    for (size_t i = 0; i < kNumShards; ++i) {
        CollectReplicaListByRegexInShard(i, pattern, normalized_tenant,
                                         results);
    }

    return results;
}

void MasterService::CollectReplicaListByRegexInShard(
    size_t shard_index, const std::regex& pattern,
    const TenantId& normalized_tenant,
    std::unordered_map<std::string, std::vector<Replica::Descriptor>>&
        results) {
    MetadataShardAccessorRO shard(this, shard_index);
    auto tenant_it = shard->tenants.find(normalized_tenant);
    if (tenant_it == shard->tenants.end()) {
        return;
    }
    for (const auto& [key, metadata] : tenant_it->second.metadata) {
        if (std::regex_search(key, pattern)) {
            std::vector<Replica::Descriptor> replica_list;
            metadata.VisitReplicas(
                [this](const Replica& replica) {
                    return IsReplicaReadable(replica);
                },
                [&replica_list, &metadata](const Replica& replica) {
                    replica_list.emplace_back(
                        metadata.GetReplicaDescriptor(replica));
                });

            if (replica_list.empty()) {
                LOG(WARNING)
                    << "key=" << key
                    << " matched by regex, but has no complete replicas.";
                continue;
            }

            results.emplace(key, std::move(replica_list));
            GrantLeaseForGroup(tenant_it->second, normalized_tenant, key,
                               metadata);
        }
    }
}

auto MasterService::GetReplicaList(const std::string& key,
                                   const TenantId& tenant_id)
    -> tl::expected<GetReplicaListResponse, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);

    GetReplicaListResponse resp({}, default_kv_lease_ttl_);
    bool promotion_eligible = false;
    bool dynamic_replication_observed = false;
    {
        MetadataAccessorRO accessor(this, object_id);

        MasterMetricManager::instance().inc_total_get_nums();

        if (!accessor.Exists()) {
            VLOG(1) << "key=" << key << ", info=object_not_found";
            return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        }
        const auto& metadata = accessor.Get();

        const auto heartbeat_snapshot = LoadHeartbeatSnapshot();
        const auto heartbeat_now = std::chrono::steady_clock::now();
        std::vector<Replica::Descriptor> replica_list;
        std::vector<ReplicaHeartbeat> heartbeats;
        metadata.VisitReplicas(
            [this](const Replica& replica) {
                return IsReplicaReadable(replica);
            },
            [this, &key, &metadata, &replica_list, &heartbeats,
             &heartbeat_snapshot, heartbeat_now](const Replica& replica) {
                replica_list.emplace_back(
                    metadata.GetReplicaDescriptor(replica));
                heartbeats.push_back(HeartbeatOfReplica(
                    replica, replica_list.back(), heartbeat_snapshot.get(),
                    heartbeat_now, heartbeat_lost_threshold_));
                if (replica.is_dfs_replica() && dfs_allocator_) {
                    const auto& desc = replica.get_dfs_descriptor();
                    dfs_allocator_->UpdateAccess(key, desc.shard_idx,
                                                 desc.offset);
                }
            });

        if (replica_list.empty()) {
            if (metadata.AllReplicas([](const Replica& replica) {
                    return replica.status() == ReplicaStatus::REMOVED;
                })) {
                return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
            }
            VLOG(1) << "key=" << key << ", error=replica_not_ready";
            return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
        }

        // TODO: NoF SSD support (ranhaojia)
        if (replica_list[0].is_memory_replica()) {
            MasterMetricManager::instance().inc_mem_cache_hit_nums();
            MasterMetricManager::instance().inc_mem_cache_hit_bytes(
                static_cast<int64_t>(metadata.size));
        } else if (replica_list[0].is_local_disk_replica() ||
                   replica_list[0].is_disk_replica()) {
            MasterMetricManager::instance().inc_file_cache_hit_nums();
            MasterMetricManager::instance().inc_file_cache_hit_bytes(
                static_cast<int64_t>(metadata.size));
        }
        MasterMetricManager::instance().inc_valid_get_nums();
        // Grant a lease to the object so it will not be removed
        // when the client is reading it.
        auto* ts = accessor.GetTenantState();
        if (ts) {
            GrantLeaseForGroup(*ts, object_id.tenant_id, key, metadata);
        } else {
            GrantObjectReadLease(nullptr, object_id.tenant_id, key, metadata,
                                 default_kv_lease_ttl_);
        }

        // Promotion-on-hit eligibility: only when no MEMORY replica is
        // present but at least one LOCAL_DISK replica is. Decided here while
        // we hold the RO accessor; the actual enqueue happens after we
        // release the accessor below to avoid lock-upgrade complexity.
        if (promotion_on_hit_) {
            const bool any_memory =
                metadata.HasReplica(&Replica::fn_is_memory_replica);
            // A replica whose owner is being cleaned up is no source.
            const bool any_local_disk =
                metadata.HasReplica([this](const Replica& replica) {
                    return IsValidLocalDiskReplica(replica);
                });
            promotion_eligible = !any_memory && any_local_disk;
        }
        if (DynamicReplicationEnabled()) {
            size_t memory_replicas = 0;
            metadata.VisitReplicas(
                [this](const Replica& replica) {
                    return IsReplicaReadable(replica) &&
                           replica.is_memory_replica();
                },
                [&memory_replicas](const Replica&) { ++memory_replicas; });
            dynamic_replication_observed =
                memory_replicas > 0 &&
                memory_replicas < dynamic_replication_max_memory_replicas_;
        }

        if (OrderReplicasByHeartbeat(replica_list, heartbeats)) {
            MasterMetricManager::instance()
                .inc_replica_reordered_by_heartbeat();
        }
        resp = GetReplicaListResponse(std::move(replica_list),
                                      default_kv_lease_ttl_,
                                      metadata.ObjectChecksum());
        resp.replica_heartbeats = std::move(heartbeats);
    }
    // RO accessor released. Safe to take a fresh RW accessor now.
    if (promotion_eligible) {
        TryPushPromotionQueue(object_id);
    }
    if (dynamic_replication_observed) {
        MaybeQueueDynamicReplicaProposal(object_id);
    }
    return resp;
}

auto MasterService::GetReplicaListForAdmin(const std::string& key,
                                           const TenantId& tenant_id)
    -> tl::expected<GetReplicaListResponse, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    assert(tenant_id.IsValid());
    const auto object_id = MakeObjectIdentity(key, tenant_id);

    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    MetadataAccessorRO accessor(this, object_id);

    if (!accessor.Exists()) {
        VLOG(1) << "key=" << key << ", info=object_not_found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }
    const auto& metadata = accessor.Get();

    std::vector<Replica::Descriptor> replica_list;
    metadata.VisitReplicas(
        [](const Replica& replica) {
            return replica.is_completed() &&
                   !replica.has_invalid_mem_handle() &&
                   !replica.has_invalid_nof_handle();
        },
        [&replica_list, &metadata](const Replica& replica) {
            replica_list.emplace_back(metadata.GetReplicaDescriptor(replica));
        });

    if (replica_list.empty()) {
        LOG(WARNING) << "key=" << key << ", error=replica_not_ready";
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }

    return GetReplicaListResponse(std::move(replica_list),
                                  default_kv_lease_ttl_,
                                  metadata.ObjectChecksum());
}

namespace {

// The locations of a key's replicas, in their order (BatchGetReplicaListEc):
// none when no replica has one. In no stripe: ResolveEcStripes sets those of
// the live stripes.
void AppendReplicaLocations(const std::vector<Replica::Descriptor>& replicas,
                            std::vector<ReplicaLocation>& locations) {
    const auto location_of = [](const Replica::Descriptor& replica) {
        const auto* disk =
            std::get_if<LocalDiskDescriptor>(&replica.descriptor_variant);
        return disk != nullptr ? disk->disk_loc : kNoDiskLocation;
    };
    if (std::none_of(replicas.begin(), replicas.end(),
                     [&](const Replica::Descriptor& replica) {
                         return location_of(replica) != kNoDiskLocation;
                     })) {
        return;
    }
    locations.reserve(replicas.size());
    for (const auto& replica : replicas) {
        const uint64_t disk_loc = location_of(replica);
        ReplicaLocation location;
        if (disk_loc != kNoDiskLocation) {
            location.bucket_id = DiskLocationBucketId(disk_loc);
            location.offset = DiskLocationOffset(disk_loc);
        }
        locations.push_back(location);
    }
}

}  // namespace

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
MasterService::BatchGetReplicaList(const std::vector<std::string>& keys,
                                   const TenantId& tenant_id) {
    return BatchGetReplicaListImpl(keys, tenant_id, nullptr);
}

BatchGetReplicaListEcResponse MasterService::BatchGetReplicaListEc(
    const std::vector<std::string>& keys, const TenantId& tenant_id) {
    BatchGetReplicaListEcResponse response;
    response.locations.resize(keys.size());
    // Without EC there are no locations nor stripes to add: the very lookup
    // of BatchGetReplicaList.
    response.replicas = BatchGetReplicaListImpl(
        keys, tenant_id, IsEcMode() ? &response : nullptr);
    return response;
}

tl::expected<EcHeartbeatResponse, ErrorCode> MasterService::EcHeartbeat(
    const EcHeartbeatRequest& request) {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (!IsEcMode()) {
        // EC off: the client takes no part (section 10, 13).
        return EcHeartbeatResponse{};
    }
    const auto bucket_manager = LoadEcBucketManager();
    if (!bucket_manager) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    // Queued as a copy: about 64 B an event, a few hundred KB at most.
    return bucket_manager->Heartbeat(request);
}

tl::expected<std::vector<int64_t>, ErrorCode> MasterService::EcStripeIdle(
    const std::vector<EcStripeId>& stripes) {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const auto bucket_manager = IsEcMode() ? LoadEcBucketManager() : nullptr;
    if (!bucket_manager) {
        return std::vector<int64_t>(stripes.size(), kEcStripeInvalid);
    }
    return bucket_manager->StripeIdle(stripes);
}

EcBucketManager::Options MasterService::EcBucketManagerOptions() {
    EcBucketManager::Options options;
    options.max_stripe_width = ec_max_stripe_width_;
    options.min_stripe_width = ec_min_stripe_width_;
    options.fault_domain = ec_fault_domain_;
    options.rebuild_read_bytes_per_host = ec_rebuild_read_bytes_per_host_;
    // 3.1.3: the host of a client's RPC address as the master derives host
    // ids elsewhere; a loopback address has none (127.0.0.0/8 whole).
    options.host_of = [](const std::string& endpoint) {
        std::string host = ResolveMooncakeHostId(endpoint);
        if (host.rfind("127.", 0) == 0) host.clear();
        return host;
    };
    options.is_mounted = [this](const UUID& client_id) {
        return local_ssd_manager_.GetUsage(client_id).has_value();
    };
    options.mounted_clients = [this] { return local_ssd_manager_.ClientIds(); };
    options.is_fenced = [this](const UUID& client_id) {
        return IsClientFenced(client_id);
    };
    return options;
}

void MasterService::StartEcBucketManager() {
    if (!IsEcMode() || LoadEcBucketManager()) {
        return;
    }
    auto bucket_manager =
        std::make_shared<EcBucketManager>(EcBucketManagerOptions());
    bucket_manager->Start();
    // The clients a promotion or a restore entered as expired
    // (client-state.md 3.4) are degraded, as at their expiry (7.1): their
    // stripes, reported in the resync, are decoded and rebuilt. The bucket
    // manager's thread takes no lock of this service.
    std::vector<UUID> expired;
    {
        std::shared_lock<std::shared_mutex> lock(expired_mutex_);
        for (const auto& [client_id, client] : expired_clients_) {
            if (!client.ending) expired.push_back(client_id);
        }
    }
    for (const UUID& client_id : expired) {
        bucket_manager->DegradeClient(client_id);
    }
    std::atomic_store(&ec_bucket_manager_, std::move(bucket_manager));
}

void MasterService::StopEcBucketManager() {
    auto bucket_manager = std::atomic_exchange(
        &ec_bucket_manager_, std::shared_ptr<EcBucketManager>());
    if (bucket_manager) {
        // A BGRL call may still hold it: it is freed with the last
        // reference, its thread ended here.
        bucket_manager->Stop();
    }
}

void MasterService::ResetEcBucketManager() {
    if (!IsEcMode()) {
        return;
    }
    if (const auto bucket_manager = LoadEcBucketManager()) {
        bucket_manager->Reset();
    }
}

void MasterService::RestartEcBucketManagerForTesting(
    const std::function<void(EcBucketManager::Options&)>& adjust) {
    StopEcBucketManager();
    auto options = EcBucketManagerOptions();
    if (adjust) adjust(options);
    auto bucket_manager = std::make_shared<EcBucketManager>(std::move(options));
    bucket_manager->Start();
    std::atomic_store(&ec_bucket_manager_, std::move(bucket_manager));
}

void MasterService::ResolveEcStripes(
    EcBucketManager& bucket_manager,
    const std::vector<Replica::Descriptor>& replicas, uint32_t now_min,
    EcBucketManager::StripeViews* views,
    std::vector<ReplicaLocation>* locations) {
    for (size_t i = 0; i < replicas.size(); ++i) {
        const auto* disk =
            std::get_if<LocalDiskDescriptor>(&replicas[i].descriptor_variant);
        if (disk == nullptr || disk->disk_loc == kNoDiskLocation) continue;
        const EcBucketManager::DiskReplica replica{
            disk->client_id, disk->transport_endpoint,
            static_cast<uint32_t>(DiskLocationBucketId(disk->disk_loc)),
            DiskLocationOffset(disk->disk_loc), disk->object_size};
        const uint32_t stripe = bucket_manager.Lookup(replica, now_min, views);
        if (locations != nullptr && i < locations->size()) {
            (*locations)[i].stripe_idx = stripe;
        }
    }
}

// ------------- expired clients (client-state.md 3.2-3.4; EC degraded: 7.1)

void MasterService::AddExpiredSlot(const UUID& client_id) {
    const size_t used = expired_slots_used_.load(std::memory_order_relaxed);
    for (size_t i = 0; i < kExpiredSlots; ++i) {
        auto& slot = expired_slots_[i];
        if (slot.first.load(std::memory_order_relaxed) != 0 ||
            slot.second.load(std::memory_order_relaxed) != 0) {
            continue;
        }
        slot.second.store(client_id.second, std::memory_order_relaxed);
        slot.first.store(client_id.first, std::memory_order_relaxed);
        if (i >= used) {
            expired_slots_used_.store(i + 1, std::memory_order_release);
        }
        return;
    }
    expired_overflow_.store(true, std::memory_order_release);
}

void MasterService::RemoveExpiredSlot(const UUID& client_id) {
    const size_t used = expired_slots_used_.load(std::memory_order_relaxed);
    for (size_t i = 0; i < used; ++i) {
        auto& slot = expired_slots_[i];
        if (slot.first.load(std::memory_order_relaxed) == client_id.first &&
            slot.second.load(std::memory_order_relaxed) == client_id.second) {
            slot.first.store(0, std::memory_order_relaxed);
            slot.second.store(0, std::memory_order_relaxed);
        }
    }
    if (expired_clients_.empty()) {
        expired_overflow_.store(false, std::memory_order_release);
        expired_slots_used_.store(0, std::memory_order_release);
    }
}

bool MasterService::IsExpiredOwner(const UUID& owner) const {
    if (expired_count_.load(std::memory_order_acquire) == 0) {
        return false;
    }
    const size_t used = expired_slots_used_.load(std::memory_order_acquire);
    for (size_t i = 0; i < used; ++i) {
        const auto& slot = expired_slots_[i];
        if (slot.first.load(std::memory_order_relaxed) == owner.first &&
            slot.second.load(std::memory_order_relaxed) == owner.second) {
            return true;
        }
    }
    if (!expired_overflow_.load(std::memory_order_acquire)) return false;
    std::shared_lock<std::shared_mutex> lock(expired_mutex_);
    return expired_clients_.contains(owner);
}

bool MasterService::IsExpiredReplica(const Replica& replica) const {
    if (expired_count_.load(std::memory_order_acquire) == 0) {
        return false;
    }
    const auto owner = replica.get_local_disk_client_id();
    return owner.has_value() && IsExpiredOwner(*owner);
}

std::optional<bool> MasterService::ExpiredReplicaDecodable(
    const Replica& replica, const EcBucketManager* bm) const {
    if (expired_count_.load(std::memory_order_acquire) == 0 ||
        !replica.is_local_disk_replica() || !IsExpiredReplica(replica)) {
        return std::nullopt;
    }
    const uint64_t loc = replica.get_local_disk_location();
    if (loc == kNoDiskLocation) return false;
    std::shared_ptr<EcBucketManager> loaded;
    if (bm == nullptr) {
        loaded = LoadEcBucketManager();
        bm = loaded.get();
    }
    return bm != nullptr &&
           bm->IsProtected(*replica.get_local_disk_client_id(),
                           static_cast<uint32_t>(DiskLocationBucketId(loc)));
}

bool MasterService::IsUnreadableExpiredReplica(
    const Replica& replica, const EcBucketManager* bm) const {
    const auto decodable = ExpiredReplicaDecodable(replica, bm);
    return decodable.has_value() && !*decodable;
}

bool MasterService::IsStaleLocalDiskReplica(
    const Replica& replica,
    const std::unordered_set<UUID, boost::hash<UUID>>& alive_clients) const {
    if (!replica.has_stale_local_disk_client(alive_clients)) return false;
    // G3: an expired owner's replica is stale unless a reader decodes it
    // (EC: in a live stripe).
    const auto decodable = ExpiredReplicaDecodable(replica);
    return !decodable.has_value() || !*decodable;
}

void MasterService::MarkClientExpired(
    const UUID& client_id, std::chrono::steady_clock::time_point last_ping,
    bool new_instance) {
    const auto usage = local_ssd_manager_.GetUsage(client_id);
    ExpiredClient expired;
    expired.since = std::chrono::steady_clock::now();
    expired.last_ping = last_ping;
    expired.new_instance = new_instance;
    // Its disk is not in the capacity any more (3.2).
    expired.capacity_excluded = usage ? usage->total_capacity_bytes : 0;
    {
        std::unique_lock<std::shared_mutex> lock(expired_mutex_);
        if (!expired_clients_.emplace(client_id, expired).second) return;
        AddExpiredSlot(client_id);
        expired_count_.fetch_add(1, std::memory_order_release);
    }
    if (expired.capacity_excluded > 0) {
        MasterMetricManager::instance().dec_total_file_capacity(
            expired.capacity_excluded);
    }
    LOG(INFO) << "client_id=" << client_id
              << ", action=local_disk_kept, delist_s=" << client_delist_s_
              << ", new_instance=" << new_instance
              << ": its local disk kept, its replicas unreadable";
}

bool MasterService::UpdateExpiredCapacity(const UUID& client_id,
                                          int64_t capacity_bytes) {
    if (expired_count_.load(std::memory_order_acquire) == 0) {
        return false;
    }
    std::unique_lock<std::shared_mutex> lock(expired_mutex_);
    auto it = expired_clients_.find(client_id);
    // Being delisted: its capacity is back in the metric already, and the
    // unmount takes off what is registered.
    if (it == expired_clients_.end() || it->second.ending) {
        return false;
    }
    it->second.capacity_excluded = std::max<int64_t>(capacity_bytes, 0);
    return true;
}

bool MasterService::RecoverExpiredClient(const UUID& client_id) {
    int64_t capacity = 0;
    {
        std::unique_lock<std::shared_mutex> lock(expired_mutex_);
        auto it = expired_clients_.find(client_id);
        if (it == expired_clients_.end() || it->second.ending) return false;
        capacity = it->second.capacity_excluded;
        expired_clients_.erase(it);
        RemoveExpiredSlot(client_id);
        expired_count_.fetch_sub(1, std::memory_order_release);
    }
    if (capacity > 0) {
        MasterMetricManager::instance().inc_total_file_capacity(capacity);
    }
    if (const auto bucket_manager =
            IsEcMode() ? LoadEcBucketManager() : nullptr) {
        bucket_manager->RecoverClient(client_id);
    }
    LOG(INFO) << "client_id=" << client_id << ", action=client_back";
    return true;
}

void MasterService::CheckExpiredClients(
    std::chrono::steady_clock::time_point now) {
    const auto bucket_manager = IsEcMode() ? LoadEcBucketManager() : nullptr;
    const auto delist_after = std::chrono::seconds(client_delist_s_);
    std::vector<UUID> ending;
    {
        std::unique_lock<std::shared_mutex> lock(expired_mutex_);
        for (auto& [client_id, expired] : expired_clients_) {
            if (expired.ending) continue;
            // 3.3: --client_delist_s after its TTL, or a new instance at its
            // disk endpoint; under EC not while a member of stripes (their
            // rebuilds and decodes need its registrations: 7.1).
            if (now - expired.since >= delist_after ||
                (expired.new_instance &&
                 !(bucket_manager && bucket_manager->OwnsStripes(client_id)))) {
                expired.ending = true;
                ending.push_back(client_id);
            }
        }
    }
    for (const UUID& client_id : ending) {
        DelistClient(client_id);
    }
}

void MasterService::DelistClient(const UUID& client_id) {
    int64_t capacity = 0;
    {
        std::shared_lock<std::shared_mutex> lock(expired_mutex_);
        auto it = expired_clients_.find(client_id);
        if (it == expired_clients_.end()) return;
        capacity = it->second.capacity_excluded;
    }
    // 3.3, G5: as a client gone, through the local disk's unmount (it takes
    // the capacity off again). Departing before it is no longer expired, so
    // none of its replicas reads as valid in between.
    if (capacity > 0) {
        MasterMetricManager::instance().inc_total_file_capacity(capacity);
    }
    auto unmounted = UnmountLocalDiskSegment(client_id);
    if (!unmounted) {
        // Not served now (UNAVAILABLE_IN_CURRENT_STATUS: a closed Simple HA
        // gate): its disk stays registered. Expired as before, its capacity
        // off again; the next round of the client monitor tries again.
        if (capacity > 0) {
            MasterMetricManager::instance().dec_total_file_capacity(capacity);
        }
        {
            std::unique_lock<std::shared_mutex> lock(expired_mutex_);
            auto it = expired_clients_.find(client_id);
            if (it != expired_clients_.end()) it->second.ending = false;
        }
        LOG(WARNING) << "client_id=" << client_id
                     << ", action=client_delisted, error="
                     << toString(unmounted.error()) << ": retried";
        return;
    }
    {
        std::unique_lock<std::shared_mutex> lock(expired_mutex_);
        if (expired_clients_.erase(client_id) != 0) {
            RemoveExpiredSlot(client_id);
            expired_count_.fetch_sub(1, std::memory_order_release);
        }
    }
    if (const auto bucket_manager =
            IsEcMode() ? LoadEcBucketManager() : nullptr) {
        bucket_manager->DepartClient(client_id);
    }
    LOG(INFO) << "client_id=" << client_id << ", action=client_delisted";
}

void MasterService::RecordDiskEndpoint(
    const UUID& client_id,
    const std::vector<StorageObjectMetadata>& metadatas) {
    std::vector<UUID> same_endpoint;
    {
        std::lock_guard<std::mutex> lock(client_disk_endpoint_mutex_);
        if (client_disk_endpoint_.contains(client_id)) {
            return;
        }
        const std::string* endpoint = nullptr;
        for (const auto& metadata : metadatas) {
            if (metadata.data_size >= 0 &&
                !metadata.transport_endpoint.empty()) {
                endpoint = &metadata.transport_endpoint;
                break;
            }
        }
        if (endpoint == nullptr) {
            return;
        }
        client_disk_endpoint_.emplace(client_id, *endpoint);
        if (expired_count_.load(std::memory_order_acquire) == 0) {
            return;
        }
        for (const auto& [other, other_endpoint] : client_disk_endpoint_) {
            if (other != client_id && other_endpoint == *endpoint) {
                same_endpoint.push_back(other);
            }
        }
    }
    // An expired client at this endpoint: this is its new instance (3.3).
    for (const UUID& other : same_endpoint) {
        std::unique_lock<std::shared_mutex> lock(expired_mutex_);
        auto it = expired_clients_.find(other);
        if (it == expired_clients_.end() || it->second.new_instance) {
            continue;
        }
        it->second.new_instance = true;
        LOG(INFO) << "client_id=" << other << ", new_client_id=" << client_id
                  << ", action=client_new_instance: delisted";
    }
}

void MasterService::ForgetDiskEndpoint(const UUID& client_id) {
    std::lock_guard<std::mutex> lock(client_disk_endpoint_mutex_);
    client_disk_endpoint_.erase(client_id);
}

bool MasterService::DiskEndpointHeldByLiveClient(const UUID& client_id) {
    std::vector<UUID> same_endpoint;
    {
        std::lock_guard<std::mutex> lock(client_disk_endpoint_mutex_);
        auto it = client_disk_endpoint_.find(client_id);
        if (it == client_disk_endpoint_.end()) {
            return false;
        }
        for (const auto& [other, endpoint] : client_disk_endpoint_) {
            if (other != client_id && endpoint == it->second) {
                same_endpoint.push_back(other);
            }
        }
    }
    for (const UUID& other : same_endpoint) {
        if (!IsExpiredOwner(other) &&
            local_ssd_manager_.GetUsage(other).has_value()) {
            return true;
        }
    }
    return false;
}

size_t MasterService::CancelHolderPromotionsInShard(
    size_t shard_idx,
    const std::unordered_set<UUID, boost::hash<UUID>>& holders,
    std::unordered_map<UUID, size_t, boost::hash<UUID>>* by_holder) {
    if (holders.empty() ||
        promotion_in_flight_.load(std::memory_order_relaxed) == 0) {
        return 0;
    }
    size_t cancelled = 0;
    MetadataShardAccessorRW shard(this, shard_idx);
    for (auto& [tenant_id, tenant_state] : shard->tenants) {
        for (auto task_it = tenant_state.promotion_tasks.begin();
             task_it != tenant_state.promotion_tasks.end();) {
            auto& task = task_it->second;
            // Back meanwhile (the same instance): its promotions stay.
            if (!holders.contains(task.holder_id) ||
                !IsExpiredOwner(task.holder_id)) {
                ++task_it;
                continue;
            }
            // As the reaper does with a task past its time.
            auto metadata_it = tenant_state.metadata.find(task_it->first);
            if (metadata_it != tenant_state.metadata.end()) {
                if (auto* source =
                        metadata_it->second.GetReplicaByID(task.source_id)) {
                    source->dec_refcnt();
                }
                if (task.alloc_id != 0) {
                    const ReplicaID alloc_id = task.alloc_id;
                    EraseReplicasWithCacheTotalAccounting(
                        task_it->first, metadata_it->second,
                        [alloc_id](const Replica& replica) {
                            return replica.id() == alloc_id;
                        });
                }
            }
            const UUID holder_id = task.holder_id;
            local_ssd_manager_.RemovePromotion(holder_id, tenant_id,
                                               task_it->first);
            ReleaseTenantQuota(
                GetBoundTenantQuotaHandle(tenant_state),
                std::exchange(task.pending_quota_charge_bytes, 0));
            task_it = tenant_state.promotion_tasks.erase(task_it);
            promotion_in_flight_.fetch_sub(1, std::memory_order_relaxed);
            MasterMetricManager::instance().dec_promotion_in_flight();
            MasterMetricManager::instance().inc_promotion_cancelled();
            if (by_holder != nullptr) ++(*by_holder)[holder_id];
            ++cancelled;
        }
    }
    return cancelled;
}

void MasterService::ClearExpiredClients() {
    int64_t capacity = 0;
    {
        std::unique_lock<std::shared_mutex> lock(expired_mutex_);
        for (const auto& [client_id, expired] : expired_clients_) {
            capacity += expired.capacity_excluded;
        }
        expired_clients_.clear();
        // Every slot, whatever the count of used ones says.
        for (auto& slot : expired_slots_) {
            slot.first.store(0, std::memory_order_relaxed);
            slot.second.store(0, std::memory_order_relaxed);
        }
        expired_slots_used_.store(0, std::memory_order_release);
        expired_overflow_.store(false, std::memory_order_release);
        expired_count_.store(0, std::memory_order_release);
    }
    if (capacity > 0) {
        MasterMetricManager::instance().inc_total_file_capacity(capacity);
    }
    // The disk endpoints too: a leader learns them anew (3.4).
    std::lock_guard<std::mutex> lock(client_disk_endpoint_mutex_);
    client_disk_endpoint_.clear();
}

bool MasterService::IsExpiredForTesting(const UUID& client_id) const {
    // Both the readers' view and the map.
    const bool seen = IsExpiredOwner(client_id);
    std::shared_lock<std::shared_mutex> lock(expired_mutex_);
    return seen && expired_clients_.contains(client_id);
}

// ---------------------------------- ReplaceLocalDisk (7.3, 15.5 G7, 15.8)

tl::expected<std::vector<uint8_t>, ErrorCode> MasterService::ReplaceLocalDisk(
    const ReplaceLocalDiskRequest& request, const TenantId& tenant_id) {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (!IsEcMode()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    const auto bucket_manager = LoadEcBucketManager();
    if (!bucket_manager) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (request.items.size() > kEcMaxReplaceItems) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    // A rebuild this bucket manager gave this P, of that member: a call of
    // another (an epoch over, the stripe ended long ago) is refused, never
    // answered "gone" (P would delete values it holds).
    const auto rebuild = bucket_manager->FindRebuild(request);
    if (!rebuild) {
        LOG(WARNING) << "client_id=" << request.client_id
                     << ", stripe=" << request.stripe.epoch << ":"
                     << request.stripe.seq
                     << ", action=replace_local_disk_refused: no such rebuild";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const UUID& p = request.client_id;
    const UUID& x = request.from_client_id;
    // P's registration is checked and the replicas written in one shared
    // lock section, as NotifyOffloadSuccess does: an unmount of P lands
    // entirely before or after.
    [[maybe_unused]] const auto local_disk_lock = LockSimpleHALocalDisk(p);
    std::shared_lock<std::shared_mutex> snapshot_lock(snapshot_mutex_);
    if (!HasMountedLocalDiskSegment(p)) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    std::vector<uint8_t> results(request.items.size(), kReplaceGone);
    uint64_t replaced = 0, already = 0, gone = 0;
    for (size_t i = 0; i < request.items.size(); ++i) {
        const auto& item = request.items[i];
        uint8_t& result = results[i];
        if (item.key.empty()) {
            ++gone;
            continue;
        }
        const auto object_id =
            MakeObjectIdentityForRequest(item.key, tenant_id);
        MetadataAccessorRW accessor(this, object_id);
        if (!accessor.Exists()) {
            ++gone;
            continue;
        }
        auto& metadata = accessor.Get();
        auto& tenant_state = accessor.GetTenantState();
        const std::string scoped = object_id.tenant_id.MakeScopedKey(item.key);
        const uint64_t new_loc =
            PackDiskLocation(item.new_bucket_id, item.new_offset);
        const auto of_x = [&](const Replica& r) {
            return r.is_local_disk_replica() && r.is_completed() &&
                   r.get_local_disk_client_id() == x &&
                   DiskLocationBucketId(r.get_local_disk_location()) ==
                       rebuild->from_bucket &&
                   metadata.size == item.size;
        };
        const auto of_p = [&](const Replica& r) {
            return r.is_local_disk_replica() && r.is_completed() &&
                   r.get_local_disk_client_id() == p;
        };
        Replica* from = metadata.GetFirstReplica(of_x);
        Replica* own = metadata.GetFirstReplica(of_p);
        bool changed = false;
        if (from != nullptr) {
            if (own != nullptr) {
                // P has one of it already (it wrote it there too): X's goes,
                // P's is where the rebuild put the value now.
                const ReplicaID from_id = from->id();
                own->set_local_disk_location(new_loc);
                const ReplicaID own_id = own->id();
                DropLocalDiskReplicas(
                    tenant_state, object_id.tenant_id, item.key, metadata,
                    accessor.GetShard(),
                    [from_id](const Replica& r) { return r.id() == from_id; });
                std::lock_guard<std::mutex> lock(rebuild->mutex);
                rebuild->replaced[scoped] = own_id;
                result = kReplaceAlreadyOnCaller;
                ++already;
            } else {
                // X's replica is P's from now on: the same id, P's endpoint
                // and the new location; the disk usage moves with it.
                from->reassign_local_disk(p, rebuild->parity_endpoint, new_loc);
                if (item.size > 0) {
                    local_ssd_manager_.AdjustUsedBytes(
                        x, -static_cast<int64_t>(item.size));
                    local_ssd_manager_.AdjustUsedBytes(
                        p, static_cast<int64_t>(item.size));
                }
                std::lock_guard<std::mutex> lock(rebuild->mutex);
                rebuild->replaced[scoped] = from->id();
                result = kReplaceReplaced;
                ++replaced;
            }
            changed = true;
        } else {
            ReplicaID mine = 0;
            {
                std::lock_guard<std::mutex> lock(rebuild->mutex);
                auto it = rebuild->replaced.find(scoped);
                if (it != rebuild->replaced.end()) mine = it->second;
            }
            if (own != nullptr && mine != 0 && own->id() == mine &&
                metadata.size == item.size) {
                // This rebuild's, asked again (a retry, a task given
                // again): the value is where the rebuild put it this time.
                if (own->get_local_disk_location() != new_loc) {
                    own->set_local_disk_location(new_loc);
                    changed = true;
                }
                result = kReplaceAlreadyOnCaller;
                ++already;
            } else {
                // Not X's in that bucket any more (deleted, written again).
                // A replica of P's of it is one the rebuild's put overwrote
                // on P (15.8): it goes too, P deletes the key.
                if (own != nullptr) {
                    const ReplicaID own_id = own->id();
                    DropLocalDiskReplicas(tenant_state, object_id.tenant_id,
                                          item.key, metadata,
                                          accessor.GetShard(),
                                          [own_id](const Replica& r) {
                                              return r.id() == own_id;
                                          });
                    changed = true;
                }
                result = kReplaceGone;
                ++gone;
            }
        }
        if (!changed) continue;
        if (!metadata.IsValid()) {
            PublishKvRemoved(item.key, metadata, object_id.tenant_id);
            accessor.Erase();
        } else {
            AppendSimpleHAObjectPostImage(object_id.tenant_id, item.key,
                                          metadata);
        }
    }
    auto& metrics = EcMetrics::instance();
    metrics.replace_keys.inc({"replaced"}, static_cast<int64_t>(replaced));
    metrics.replace_keys.inc({"already"}, static_cast<int64_t>(already));
    metrics.replace_keys.inc({"gone"}, static_cast<int64_t>(gone));
    VLOG(1) << "action=replace_local_disk, client_id=" << p
            << ", from_client_id=" << x
            << ", from_bucket=" << request.from_bucket_id
            << ", keys=" << request.items.size() << ", replaced=" << replaced
            << ", already=" << already << ", gone=" << gone;
    return results;
}

void MasterService::DropLocalDiskReplicas(
    TenantState& tenant_state, const TenantId& tenant_id,
    const std::string& key, ObjectMetadata& metadata,
    MetadataShardAccessorRW& shard,
    const std::function<bool(const Replica&)>& which) {
    const bool had_completed_disk = metadata.HasReplica([](const Replica& r) {
        return r.is_local_disk_replica() && r.is_completed();
    });
    std::vector<ReplicaID> removed_ids;
    EraseReplicasWithCacheTotalAccounting(key, metadata, which, &removed_ids);
    CancelPromotionTaskForRemovedReplicas(tenant_state, tenant_id, key,
                                          metadata, removed_ids);
    // A promotion reading from a replica gone (queued on its owner, not
    // started) goes too, as when a registration replaces one.
    auto task_it = tenant_state.promotion_tasks.find(key);
    if (task_it != tenant_state.promotion_tasks.end() &&
        task_it->second.alloc_id == 0 &&
        std::find(removed_ids.begin(), removed_ids.end(),
                  task_it->second.source_id) != removed_ids.end()) {
        const UUID holder_id = task_it->second.holder_id;
        ErasePromotionTaskIfPresent(tenant_state, key);
        local_ssd_manager_.RemovePromotion(holder_id, tenant_id, key);
    }
    if (had_completed_disk && !metadata.HasReplica([](const Replica& r) {
            return r.is_local_disk_replica() && r.is_completed();
        })) {
        shard.OnDiskReplicaRemoved(had_completed_disk, metadata);
    }
}

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
MasterService::BatchGetReplicaListImpl(const std::vector<std::string>& keys,
                                       const TenantId& tenant_id,
                                       BatchGetReplicaListEcResponse* ec) {
    using GetResult = tl::expected<GetReplicaListResponse, ErrorCode>;

    if (!SimpleHAServeAllowed()) {
        return std::vector<GetResult>(
            keys.size(),
            tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
    }
    assert(tenant_id.IsValid());

    std::vector<GetResult> results(
        keys.size(), tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
    if (keys.empty()) {
        return results;
    }

    const TenantId& normalized_tenant = ResolveRequestTenantId(tenant_id);
    const auto heartbeat_snapshot = LoadHeartbeatSnapshot();
    const auto heartbeat_now = std::chrono::steady_clock::now();
    // R17: under mem1_ssd_ecN a read of a key is a read of the stripe of its
    // LOCAL_DISK replica's bucket. Without EC, none.
    const auto ec_bucket_manager = IsEcMode() ? LoadEcBucketManager() : nullptr;
    const uint32_t ec_now_min =
        ec_bucket_manager ? ec_bucket_manager->NowMinutes() : 0;
    // BatchGetReplicaListEc's stripes (15.4 D0), each once; none while the
    // bucket manager resyncs, the stripes not known for sure yet (4.3).
    std::optional<EcBucketManager::StripeViews> ec_views;
    if (ec != nullptr && ec_bucket_manager && !ec_bucket_manager->Resyncing()) {
        ec_views.emplace(ec->stripes, ec->peers);
    }
    constexpr size_t kInvalidKeyIndex = std::numeric_limits<size_t>::max();
    std::array<size_t, kNumShards> key_list_heads;
    key_list_heads.fill(kInvalidKeyIndex);
    std::vector<size_t> next_key_indexes(keys.size(), kInvalidKeyIndex);
    {
        std::shared_lock<std::shared_mutex> lock(group_routing_mutex_);
        for (size_t i = keys.size(); i > 0; --i) {
            const size_t original_idx = i - 1;
            const auto scoped_key =
                normalized_tenant.MakeScopedKey(keys[original_idx]);
            const auto route_it = object_group_ids_.find(scoped_key);
            const size_t shard_idx =
                route_it == object_group_ids_.end()
                    ? getShardIndex(normalized_tenant, keys[original_idx])
                    : getShardIndex(route_it->second);
            next_key_indexes[original_idx] = key_list_heads[shard_idx];
            key_list_heads[shard_idx] = original_idx;
        }
    }

    const size_t start_shard = randomIndex(kNumShards);
    for (size_t scanned = 0; scanned < kNumShards; ++scanned) {
        const size_t shard_idx =
            (start_shard + kNumShards - scanned) % kNumShards;
        if (key_list_heads[shard_idx] == kInvalidKeyIndex) {
            continue;
        }

        std::vector<ObjectIdentity> promotion_candidates;
        std::vector<ObjectIdentity> dynamic_replication_candidates;
        std::unordered_set<std::string> dynamic_replication_seen;
        std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
        {
            MetadataShardAccessorRO shard(this, shard_idx);
            const auto tenant_it = shard->tenants.find(normalized_tenant);
            for (size_t original_idx = key_list_heads[shard_idx];
                 original_idx != kInvalidKeyIndex;
                 original_idx = next_key_indexes[original_idx]) {
                const std::string& key = keys[original_idx];
                MasterMetricManager::instance().inc_total_get_nums();

                if (tenant_it == shard->tenants.end()) {
                    VLOG(1) << "key=" << key << ", info=object_not_found";
                    results[original_idx] =
                        tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                    continue;
                }

                const auto& tenant_state = tenant_it->second;
                const auto metadata_it = tenant_state.metadata.find(key);
                if (metadata_it == tenant_state.metadata.end() ||
                    !metadata_it->second.IsValid()) {
                    VLOG(1) << "key=" << key << ", info=object_not_found";
                    results[original_idx] =
                        tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                    continue;
                }

                const auto& metadata = metadata_it->second;
                std::vector<Replica::Descriptor> replica_list;
                std::vector<ReplicaHeartbeat> heartbeats;
                metadata.VisitReplicas(
                    [this, &ec_bucket_manager](const Replica& replica) {
                        return IsReplicaReadable(replica,
                                                 ec_bucket_manager.get());
                    },
                    [this, &metadata, &replica_list, &heartbeats,
                     &heartbeat_snapshot,
                     heartbeat_now](const Replica& replica) {
                        replica_list.emplace_back(
                            metadata.GetReplicaDescriptor(replica));
                        heartbeats.push_back(HeartbeatOfReplica(
                            replica, replica_list.back(),
                            heartbeat_snapshot.get(), heartbeat_now,
                            heartbeat_lost_threshold_));
                    });

                if (replica_list.empty()) {
                    if (metadata.AllReplicas([](const Replica& replica) {
                            return replica.status() == ReplicaStatus::REMOVED;
                        })) {
                        results[original_idx] =
                            tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                        continue;
                    }
                    VLOG(1) << "key=" << key << ", error=replica_not_ready";
                    results[original_idx] =
                        tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
                    continue;
                }

                if (replica_list[0].is_memory_replica()) {
                    MasterMetricManager::instance().inc_mem_cache_hit_nums();
                    MasterMetricManager::instance().inc_mem_cache_hit_bytes(
                        static_cast<int64_t>(metadata.size));
                } else if (replica_list[0].is_local_disk_replica() ||
                           replica_list[0].is_disk_replica()) {
                    MasterMetricManager::instance().inc_file_cache_hit_nums();
                    MasterMetricManager::instance().inc_file_cache_hit_bytes(
                        static_cast<int64_t>(metadata.size));
                }
                MasterMetricManager::instance().inc_valid_get_nums();
                GrantLeaseForGroup(tenant_state, normalized_tenant, key,
                                   metadata);

                if (promotion_on_hit_) {
                    const bool any_memory =
                        metadata.HasReplica(&Replica::fn_is_memory_replica);
                    const bool any_local_disk =
                        metadata.HasReplica([this](const Replica& replica) {
                            return IsValidLocalDiskReplica(replica);
                        });
                    if (!any_memory && any_local_disk) {
                        promotion_candidates.push_back(
                            MakeObjectIdentity(key, normalized_tenant));
                    }
                }
                if (DynamicReplicationEnabled()) {
                    size_t memory_replicas = 0;
                    metadata.VisitReplicas(
                        [this](const Replica& replica) {
                            return IsReplicaReadable(replica) &&
                                   replica.is_memory_replica();
                        },
                        [&memory_replicas](const Replica&) {
                            ++memory_replicas;
                        });
                    if (memory_replicas > 0 &&
                        memory_replicas <
                            dynamic_replication_max_memory_replicas_) {
                        auto object_id =
                            MakeObjectIdentity(key, normalized_tenant);
                        if (dynamic_replication_seen
                                .insert(object_id.tenant_id.MakeScopedKey(
                                    object_id.user_key))
                                .second) {
                            dynamic_replication_candidates.push_back(
                                std::move(object_id));
                        }
                    }
                }

                if (OrderReplicasByHeartbeat(replica_list, heartbeats)) {
                    MasterMetricManager::instance()
                        .inc_replica_reordered_by_heartbeat();
                }
                if (ec != nullptr) {
                    AppendReplicaLocations(replica_list,
                                           ec->locations[original_idx]);
                }
                // Where #67 records the read (the memory replica's too),
                // the same in both queries (R17); and the stripes of
                // BatchGetReplicaListEc's locations, in the same lookup.
                if (ec_bucket_manager) {
                    ResolveEcStripes(
                        *ec_bucket_manager, replica_list, ec_now_min,
                        ec_views ? &*ec_views : nullptr,
                        ec != nullptr ? &ec->locations[original_idx] : nullptr);
                }
                GetReplicaListResponse response(std::move(replica_list),
                                                default_kv_lease_ttl_,
                                                metadata.ObjectChecksum());
                response.replica_heartbeats = std::move(heartbeats);
                results[original_idx] = std::move(response);
            }
        }

        for (const auto& object_id : promotion_candidates) {
            TryPushPromotionQueue(object_id);
        }
        for (const auto& object_id : dynamic_replication_candidates) {
            MaybeQueueDynamicReplicaProposal(object_id);
        }
    }

    return results;
}

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
MasterService::BatchGetReplicaListForAdmin(const std::vector<std::string>& keys,
                                           const TenantId& tenant_id) {
    using GetResult = tl::expected<GetReplicaListResponse, ErrorCode>;

    if (!SimpleHAServeAllowed()) {
        return std::vector<GetResult>(
            keys.size(),
            tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
    }
    assert(tenant_id.IsValid());

    std::vector<GetResult> results(
        keys.size(), tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
    if (keys.empty()) {
        return results;
    }

    const TenantId& normalized_tenant = tenant_id;
    constexpr size_t kInvalidKeyIndex = std::numeric_limits<size_t>::max();
    std::array<size_t, kNumShards> key_list_heads;
    key_list_heads.fill(kInvalidKeyIndex);
    std::vector<size_t> next_key_indexes(keys.size(), kInvalidKeyIndex);
    {
        std::shared_lock<std::shared_mutex> lock(group_routing_mutex_);
        for (size_t i = keys.size(); i > 0; --i) {
            const size_t original_idx = i - 1;
            const auto scoped_key =
                normalized_tenant.MakeScopedKey(keys[original_idx]);
            const auto route_it = object_group_ids_.find(scoped_key);
            const size_t shard_idx =
                route_it == object_group_ids_.end()
                    ? getShardIndex(normalized_tenant, keys[original_idx])
                    : getShardIndex(route_it->second);
            next_key_indexes[original_idx] = key_list_heads[shard_idx];
            key_list_heads[shard_idx] = original_idx;
        }
    }

    const size_t start_shard = randomIndex(kNumShards);
    for (size_t scanned = 0; scanned < kNumShards; ++scanned) {
        const size_t shard_idx =
            (start_shard + kNumShards - scanned) % kNumShards;
        if (key_list_heads[shard_idx] == kInvalidKeyIndex) {
            continue;
        }

        std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
        {
            MetadataShardAccessorRO shard(this, shard_idx);
            const auto tenant_it = shard->tenants.find(normalized_tenant);
            for (size_t original_idx = key_list_heads[shard_idx];
                 original_idx != kInvalidKeyIndex;
                 original_idx = next_key_indexes[original_idx]) {
                const std::string& key = keys[original_idx];

                if (tenant_it == shard->tenants.end()) {
                    results[original_idx] =
                        tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                    continue;
                }

                const auto& tenant_state = tenant_it->second;
                const auto metadata_it = tenant_state.metadata.find(key);
                if (metadata_it == tenant_state.metadata.end() ||
                    !metadata_it->second.IsValid()) {
                    results[original_idx] =
                        tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                    continue;
                }

                const auto& metadata = metadata_it->second;
                std::vector<Replica::Descriptor> replica_list;
                metadata.VisitReplicas(
                    [](const Replica& replica) {
                        return replica.is_completed() &&
                               !replica.has_invalid_mem_handle() &&
                               !replica.has_invalid_nof_handle();
                    },
                    [&replica_list, &metadata](const Replica& replica) {
                        replica_list.emplace_back(
                            metadata.GetReplicaDescriptor(replica));
                    });

                if (replica_list.empty()) {
                    results[original_idx] =
                        tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
                    continue;
                }

                results[original_idx] = GetReplicaListResponse(
                    std::move(replica_list), default_kv_lease_ttl_,
                    metadata.ObjectChecksum());
            }
        }
    }

    return results;
}

auto MasterService::AllocateAndInsertMetadata(
    MetadataShardAccessorRW& shard, const UUID& client_id,
    const std::string& key, uint64_t value_length,
    const ReplicateConfig& config, const std::string& writer_host_id,
    const std::string& group_id, const TenantId& tenant_id,
    const std::chrono::system_clock::time_point& now,
    const ResolvedSoftPinRequest& soft_pin_request,
    uint64_t& quota_deficit_bytes,
    std::optional<std::chrono::system_clock::time_point>
        committed_soft_pin_timeout)
    -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode> {
    const auto deadline_to_index = committed_soft_pin_timeout;
    auto& tenant_state = GetOrCreateTenantState(shard.get(), tenant_id);
    if (tenant_state.metadata.contains(key)) {
        VLOG(1) << "key=" << key << ", info=object_already_exists";
        return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
    }
    if (GetGroupRoute(tenant_id, key).has_value()) {
        VLOG(1) << "key=" << key << ", info=object_already_exists";
        return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
    }

    uint64_t pending_quota_charge =
        RequestedMemoryQuotaCharge(value_length, config);
    auto quota_result =
        ChargeTenantQuota(GetBoundTenantQuotaHandle(tenant_state),
                          pending_quota_charge, &quota_deficit_bytes);
    if (!quota_result) {
        return tl::make_unexpected(quota_result.error());
    }
    auto refund_pending_quota = [&] {
        ReleaseTenantQuota(GetBoundTenantQuotaHandle(tenant_state),
                           pending_quota_charge);
    };

    std::vector<Replica> replicas;
    const auto write_mode = DetermineReplicaWriteMode(config);
    size_t allocated_memory_replicas = 0;
    // mem1_ssd2: a cross-host second replica was added (ObjectMetadata::
    // drop_second_memory_replica).
    bool drop_second_memory_replica = false;
    size_t allocated_nof_replicas = 0;
    bool has_enough_memory_segments = false;
    if (config.replica_num > 0) {
        // Sub-healthy clients' segments take no new allocation
        // (client-state.md 3.1).
        const auto fencing = LoadFencingSnapshot();
        static const std::set<std::string> kNoSegments;
        const auto& fenced =
            fencing != nullptr ? fencing->fenced_segments : kNoSegments;
        ScopedAllocatorAccess allocator_access =
            segment_manager_.getAllocatorAccess();
        const auto& allocator_manager = allocator_access.getAllocatorManager();
        has_enough_memory_segments =
            allocator_manager.getNames().size() >= config.replica_num;

        std::vector<std::string> preferred_segments;
        auto append_preferred_segment = [&preferred_segments](
                                            const std::string& segment_name) {
            if (!segment_name.empty() &&
                std::find(preferred_segments.begin(), preferred_segments.end(),
                          segment_name) == preferred_segments.end()) {
                preferred_segments.push_back(segment_name);
            }
        };
        if (!config.preferred_segment.empty()) {
            append_preferred_segment(config.preferred_segment);
        } else {
            for (const auto& preferred_segment : config.preferred_segments) {
                append_preferred_segment(preferred_segment);
            }
        }
        // A put that gets a cross-host second replica. Its first replica is
        // placed by the strategy as without the flag. A skip key gets none
        // under mem1_ssd2: that mode drops the second memory replica once
        // its owner has offloaded it, and nothing ever offloads a skip key,
        // so the copy would only be written across hosts and dropped at
        // PutEnd.
        const bool cross_host =
            IsDualReplicaMode() && config.replica_num == 1 &&
            config.nof_replica_num == 0 && config.dfs_replica_num == 0 &&
            !use_disk_replica_ &&
            !(cross_host_replica_mode_ == CrossHostReplicaMode::MEM1_SSD2 &&
              IsSkipOffloadKey(key));
        if (!writer_host_id.empty()) {
            auto host_ordered_segments =
                allocator_access.GetHostOrderedSegments(writer_host_id, key);
            for (const auto& segment_name : host_ordered_segments) {
                append_preferred_segment(segment_name);
            }
            if (!host_ordered_segments.empty()) {
                VLOG(1) << "key=" << key
                        << ", writer_host_id=" << writer_host_id
                        << ", local_first_preferred_segments="
                        << host_ordered_segments.size();
            }
        }

        auto allocation_result = allocation_strategy_->Allocate(
            allocator_access, value_length, config.replica_num,
            preferred_segments, fenced, ReplicaType::MEMORY);

        if (!allocation_result.has_value()) {
            VLOG(1) << "Failed to allocate replicas for key=" << key
                    << ", error: " << allocation_result.error();
            if (allocation_result.error() == ErrorCode::INVALID_PARAMS) {
                refund_pending_quota();
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            if (write_mode != ReplicaWriteMode::FLEXIBLE_DUAL_REPLICA) {
                MasterMetricManager::instance().inc_put_start_alloc_failures();
                if (has_enough_memory_segments) {
                    need_mem_eviction_ = true;
                }
                refund_pending_quota();
                return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
            }
        } else {
            allocated_memory_replicas = allocation_result->size();
            replicas = std::move(allocation_result.value());
        }

        // A put of one memory replica gets a second one on another host. It
        // is not counted in allocated_memory_replicas, which is checked
        // against the request below; a client sees it as one replica more
        // than it asked for. Memory-only puts; NoF, DFS and DISK are out of
        // scope.
        if (cross_host && allocated_memory_replicas == 1) {
            auto failure = CrossHostAllocFailure::kNone;
            auto second =
                AllocateCrossHostReplica(allocator_access, value_length,
                                         replicas.front(), fenced, failure);
            if (second.has_value()) {
                uint64_t second_deficit_bytes = 0;
                if (ChargeTenantQuota(GetBoundTenantQuotaHandle(tenant_state),
                                      value_length, &second_deficit_bytes)) {
                    pending_quota_charge += value_length;
                    replicas.push_back(std::move(*second));
                    drop_second_memory_replica =
                        cross_host_replica_mode_ ==
                        CrossHostReplicaMode::MEM1_SSD2;
                } else {
                    // Over quota: the put keeps its one replica. Freed here.
                    MasterMetricManager::instance()
                        .inc_second_replica_alloc_fail("no_quota");
                }
            } else if (failure == CrossHostAllocFailure::kNoSpace) {
                MasterMetricManager::instance().inc_second_replica_alloc_fail(
                    "no_space");
                need_mem_eviction_ = true;
            } else {
                MasterMetricManager::instance().inc_second_replica_alloc_fail(
                    "no_eligible_host");
            }
        }
    }

#ifdef USE_NOF
    if (config.nof_replica_num > 0 &&
        nof_segment_manager_.getMountedSegmentCount() > 0) {
        ScopedAllocatorAccess allocator_access =
            nof_segment_manager_.getAllocatorAccess();
        const auto& allocator_manager = allocator_access.getAllocatorManager();

        std::vector<std::string> preferred_segments =
            config.preferred_nof_segments;

        auto allocation_result = allocation_strategy_->Allocate(
            allocator_manager, value_length, config.nof_replica_num,
            preferred_segments, std::set<std::string>(), ReplicaType::NOF_SSD);

        if (!allocation_result.has_value()) {
            VLOG(1) << "Failed to allocate nof replicas for key=" << key
                    << ", error: " << allocation_result.error();
            if (allocation_result.error() == ErrorCode::INVALID_PARAMS) {
                refund_pending_quota();
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            if (write_mode != ReplicaWriteMode::FLEXIBLE_DUAL_REPLICA) {
                MasterMetricManager::instance().inc_put_start_alloc_failures();
                need_nof_eviction_ = true;
                refund_pending_quota();
                return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
            }
        } else {
            allocated_nof_replicas = allocation_result->size();
            for (auto& replica : allocation_result.value()) {
                replicas.push_back(std::move(replica));
            }
        }
    }
#endif

    if (!HasExpectedReplicaAllocation(config, allocated_memory_replicas,
                                      allocated_nof_replicas)) {
        if ((config.replica_num > 0 &&
             allocated_memory_replicas != config.replica_num) ||
            (config.nof_replica_num > 0 &&
             allocated_nof_replicas != config.nof_replica_num)) {
            MasterMetricManager::instance().inc_put_start_alloc_failures();
            if (config.replica_num > 0 &&
                allocated_memory_replicas != config.replica_num &&
                has_enough_memory_segments) {
                need_mem_eviction_ = true;
            }
            if (config.nof_replica_num > 0 &&
                allocated_nof_replicas != config.nof_replica_num) {
                need_nof_eviction_ = true;
            }
        }
        VLOG(1) << "Failed to satisfy replica allocation requirement for key="
                << key << ", requested_memory_replicas=" << config.replica_num
                << ", allocated_memory_replicas=" << allocated_memory_replicas
                << ", requested_nof_replicas=" << config.nof_replica_num
                << ", allocated_nof_replicas=" << allocated_nof_replicas;
        refund_pending_quota();
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }

    // Best-effort / flexible modes may pass the check above with fewer
    // replicas than requested (see HasExpectedReplicaAllocation). Surface
    // the degradation so callers and operators can detect the reduced
    // redundancy instead of failing silently.
    if (allocated_memory_replicas < config.replica_num ||
        allocated_nof_replicas < config.nof_replica_num) {
        MasterMetricManager::instance().inc_put_start_partial_allocations();
        LOG(WARNING) << "key=" << key << ", action=put_start_partial_allocation"
                     << ", requested_memory_replicas=" << config.replica_num
                     << ", allocated_memory_replicas="
                     << allocated_memory_replicas
                     << ", requested_nof_replicas=" << config.nof_replica_num
                     << ", allocated_nof_replicas=" << allocated_nof_replicas;
    }

    if (use_disk_replica_) {
        std::string file_path =
            ResolvePathFromKey(key, root_fs_dir_, cluster_id_);
        replicas.emplace_back(file_path, value_length,
                              ReplicaStatus::PROCESSING);
    }

    if (config.dfs_replica_num > 0) {
        if (!dfs_allocator_ || !dfs_allocator_->IsInitialized()) {
            LOG(ERROR) << "Failed to allocate DFS replica for key=" << key
                       << ", error=dfs_allocator_not_initialized";
            refund_pending_quota();
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        auto alloc = dfs_allocator_->Allocate(key, value_length);
        if (!alloc) {
            LOG(ERROR) << "Failed to allocate DFS replica for key=" << key
                       << ", error=" << alloc.error();
            refund_pending_quota();
            return tl::make_unexpected(alloc.error());
        }
        replicas.emplace_back(std::move(*alloc), ReplicaStatus::PROCESSING);
    }

    std::vector<Replica::Descriptor> replica_list;
    std::vector<ReplicaID> eligible_replica_ids;
    replica_list.reserve(replicas.size());
    eligible_replica_ids.reserve(replicas.size());
    int i = 0;
    VLOG(1) << "PutStart, create replicas: client_id=" << client_id
            << ", key=" << key << ", value_length=" << value_length;
    for (const auto& replica : replicas) {
        const auto desc = replica.get_descriptor();
        replica_list.emplace_back(desc);
        eligible_replica_ids.push_back(replica.id());

        if (replica.is_memory_replica()) {
            const auto& mem_desc = desc.get_memory_descriptor();
            VLOG(1) << "Replica #" << ++i << ": buffer_address="
                    << mem_desc.buffer_descriptor.buffer_address_
                    << ", transport_endpoint="
                    << mem_desc.buffer_descriptor.transport_endpoint_;
        } else if (replica.is_nof_replica()) {
            const auto& nof_desc = desc.get_nof_descriptor();
            VLOG(1) << "Replica #" << ++i << ": buffer_address="
                    << nof_desc.buffer_descriptor.buffer_address_
                    << ", transport_endpoint="
                    << nof_desc.buffer_descriptor.transport_endpoint_;
        } else if (replica.is_dfs_replica()) {
            const auto& dfs_desc = desc.get_dfs_descriptor();
            VLOG(1) << "Replica #" << ++i << ": dfs_file=" << dfs_desc.file_path
                    << ", offset=" << dfs_desc.offset
                    << ", shard_idx=" << dfs_desc.shard_idx;
        }
    }

    PrepareObjectMapInsert(shard.get(), tenant_state);
    auto [it, inserted] = tenant_state.metadata.emplace(
        std::piecewise_construct, std::forward_as_tuple(key),
        std::forward_as_tuple(client_id, now, value_length, std::move(replicas),
                              std::move(committed_soft_pin_timeout),
                              config.with_hard_pin, config.data_type,
                              group_id));
    if (!inserted) {
        FreeDfsReplicas(key, replicas);
        VLOG(1) << "key=" << key << ", info=object_already_exists";
        refund_pending_quota();
        return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
    }
    if (enable_multi_tenants_ && pending_quota_charge > 0) {
        auto adopt_result = it->second.MutableQuotaLedger().AdoptPendingCharge(
            GetBoundTenantQuotaHandle(tenant_state), pending_quota_charge);
        if (!adopt_result) {
            LogTenantQuotaLedgerError(adopt_result, "adopt_pending", tenant_id,
                                      key);
            refund_pending_quota();
            tenant_state.metadata.erase(it);
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }
    it->second.SetDropSecondMemoryReplica(drop_second_memory_replica);
    it->second.BeginSoftPinAction(tenant_state.pending_soft_pin_actions, key,
                                  soft_pin_request,
                                  std::move(eligible_replica_ids));
    if (deadline_to_index) {
        soft_pin_deadline_index_.Upsert(
            tenant_id.MakeScopedKey(key),
            GetMetadataShardIndex(tenant_id, key, it->second),
            *deadline_to_index);
    }
    RegisterGroupMember(tenant_state, tenant_id, key, group_id);
    tenant_state.processing_keys.insert(key);

    return replica_list;
}

auto MasterService::PutStart(const UUID& client_id, const std::string& key,
                             const TenantId& tenant_id,
                             const uint64_t slice_length,
                             const ReplicateConfig& config)
    -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    if ((config.replica_num == 0 && config.nof_replica_num == 0 &&
         config.dfs_replica_num == 0) ||
        key.empty() || slice_length == 0) {
        LOG(ERROR) << "key=" << key << ", replica_num=" << config.replica_num
                   << ", nof_replica_num=" << config.nof_replica_num
                   << ", dfs_replica_num=" << config.dfs_replica_num
                   << ", slice_length=" << slice_length
                   << ", key_size=" << key.size() << ", error=invalid_params";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (config.dfs_replica_num > 1 ||
        (config.dfs_replica_num > 0 && config.replica_num == 0)) {
        LOG(ERROR) << "key=" << key << ", replica_num=" << config.replica_num
                   << ", dfs_replica_num=" << config.dfs_replica_num
                   << ", error=invalid_dfs_replica_config";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (config.dfs_replica_num > 0 && !object_id.tenant_id.IsDefault()) {
        LOG(ERROR) << "key=" << key << ", tenant_id=" << tenant_id
                   << ", error=dfs_currently_requires_default_tenant";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (config.dfs_replica_num > 0 &&
        (!enable_dfs_ || !dfs_allocator_ || !dfs_allocator_->IsInitialized())) {
        LOG(ERROR) << "key=" << key << ", error=dfs_allocator_not_initialized";
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    if (config.prefer_alloc_in_same_node && config.nof_replica_num > 0) {
        LOG(ERROR) << "key=" << key
                   << ", nof_replica_num=" << config.nof_replica_num
                   << ", prefer_alloc_in_same_node="
                   << config.prefer_alloc_in_same_node
                   << ", error=nof_not_supported_with_prefer_same_node";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
#ifndef USE_NOF
    if (config.nof_replica_num > 0) {
        LOG(ERROR) << "key=" << key
                   << ", nof_replica_num=" << config.nof_replica_num
                   << ", error=nof_pool_disabled";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
#endif

    auto soft_pin_request = ResolveSoftPinRequest(config);
    if (!soft_pin_request) {
        return tl::make_unexpected(soft_pin_request.error());
    }

    UpdateClientHostId(client_id, config.host_id);
    std::string writer_host_id;
    if ((allocation_strategy_type_ == AllocationStrategyType::LOCAL_FIRST ||
         config.prefer_alloc_in_same_node) &&
        config.replica_num == 1) {
        writer_host_id = config.host_id.empty() ? GetClientHostId(client_id)
                                                : config.host_id;
    }

    if ((memory_allocator_type_ == BufferAllocatorType::CACHELIB) &&
        (slice_length > kMaxSliceSize)) {
        LOG(ERROR) << "key=" << key << ", slice_length=" << slice_length
                   << ", max_size=" << kMaxSliceSize
                   << ", error=invalid_slice_size";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    VLOG(1) << "key=" << key << ", value_length=" << slice_length
            << ", config=" << config << ", action=put_start_begin";

    auto group_id_result = GetGroupIdForKey(config, 1, 0);
    if (!group_id_result) {
        return tl::make_unexpected(group_id_result.error());
    }
    const std::string group_id = group_id_result.value();

    [[maybe_unused]] auto object_operation_lock =
        AcquireObjectOperationLock(object_id.tenant_id, object_id.user_key);
    uint64_t quota_deficit_bytes = 0;

    auto attempt_once =
        [&]() -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode> {
        quota_deficit_bytes = 0;
        auto now = std::chrono::system_clock::now();
        std::optional<size_t> retry_shard_idx;
        {
            std::shared_lock<std::shared_mutex> client_lock(client_mutex_);
            std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
            auto alive_clients = ok_client_;
            client_lock.unlock();
            const size_t lookup_shard_idx =
                getMetadataShardIndex(object_id.tenant_id, object_id.user_key);
            MetadataShardAccessorRW shard(this, lookup_shard_idx);
            auto& tenant_state =
                GetOrCreateTenantState(shard.get(), object_id.tenant_id);
            auto admission_result =
                ChargeTenantQuota(GetBoundTenantQuotaHandle(tenant_state), 0);
            if (!admission_result) {
                if (tenant_state.Empty()) {
                    shard->tenants.erase(object_id.tenant_id);
                }
                return tl::make_unexpected(admission_result.error());
            }

            auto it = tenant_state.metadata.find(key);
            if (it != tenant_state.metadata.end()) {
                auto cleanup_plan =
                    BuildStaleHandleCleanupPlan(it->second, alive_clients);
                if (!cleanup_plan.removed_ids.empty()) {
                    auto persist_result = PersistStaleHandleCleanupForHA(
                        "PutStart(stale cleanup)", object_id.tenant_id, key,
                        it->second, cleanup_plan);
                    if (!persist_result) {
                        return tl::make_unexpected(persist_result.error());
                    }
                    if (enable_oplog_) {
                        return tl::make_unexpected(
                            ErrorCode::OBJECT_ALREADY_EXISTS);
                    } else if (CleanupStaleHandles(tenant_state,
                                                   object_id.tenant_id, key,
                                                   it->second, alive_clients,
                                                   &shard)) {
                        EraseMetadata(tenant_state, it, object_id.tenant_id,
                                      QuotaEraseMode::kFull, &shard);
                        it = tenant_state.metadata.end();
                    } else {
                        AppendSimpleHAObjectPostImage(object_id.tenant_id, key,
                                                      it->second);
                    }
                }
                if (it != tenant_state.metadata.end()) {
                    auto& metadata = it->second;
                    if (metadata.HasReplica(&Replica::fn_is_completed) ||
                        metadata.put_start_time +
                                put_start_discard_timeout_sec_ >=
                            now) {
                        VLOG(1)
                            << "key=" << key << ", info=object_already_exists";
                        return tl::make_unexpected(
                            ErrorCode::OBJECT_ALREADY_EXISTS);
                    }
                    if (enable_oplog_ && ordered_oplog_writer_) {
                        auto err =
                            PersistRemoveForHA("PutStart(stale cleanup REMOVE)",
                                               object_id.tenant_id, key);
                        if (!err) {
                            return tl::make_unexpected(err.error());
                        }
                    }
                    auto replicas = PopReplicasWithCacheTotalAccounting(
                        metadata, &Replica::fn_is_processing);
                    if (!replicas.empty()) {
                        FreeDfsReplicas(key, replicas);
                        std::lock_guard lock(discarded_replicas_mutex_);
                        discarded_replicas_.emplace_back(
                            std::move(replicas),
                            metadata.put_start_time +
                                put_start_release_timeout_sec_,
                            metadata.size);
                    }
                    EraseMetadata(tenant_state, it, object_id.tenant_id,
                                  QuotaEraseMode::kFull, &shard);
                    it = tenant_state.metadata.end();
                }
            }

            if (it == tenant_state.metadata.end()) {
                const size_t target_shard_idx =
                    group_id.empty()
                        ? getShardIndex(object_id.tenant_id, object_id.user_key)
                        : getShardIndex(group_id);
                if (target_shard_idx != lookup_shard_idx) {
                    retry_shard_idx = target_shard_idx;
                    if (tenant_state.Empty()) {
                        shard->tenants.erase(object_id.tenant_id);
                    }
                } else {
                    return AllocateAndInsertMetadata(
                        shard, client_id, key, slice_length, config,
                        writer_host_id, group_id, object_id.tenant_id, now,
                        *soft_pin_request, quota_deficit_bytes);
                }
            }
        }

        std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
        MetadataShardAccessorRW shard(this, retry_shard_idx.value());
        auto& retry_tenant_state =
            GetOrCreateTenantState(shard.get(), object_id.tenant_id);
        if (GetGroupRoute(object_id.tenant_id, object_id.user_key)
                .has_value() ||
            retry_tenant_state.metadata.contains(key)) {
            VLOG(1) << "key=" << key << ", info=object_already_exists";
            return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
        }
        return AllocateAndInsertMetadata(
            shard, client_id, key, slice_length, config, writer_host_id,
            group_id, object_id.tenant_id, now, *soft_pin_request,
            quota_deficit_bytes);
    };

    for (int attempt = 0; attempt <= kMaxTenantQuotaEvictionRetries;
         ++attempt) {
        auto result = attempt_once();
        if (result.has_value() ||
            result.error() != ErrorCode::TENANT_QUOTA_EXCEEDED) {
            return result;
        }
        if (attempt == kMaxTenantQuotaEvictionRetries) {
            MasterMetricManager::instance().inc_tenant_quota_reject(
                object_id.tenant_id.value(), "quota_exceeded");
            return result;
        }
        EvictTenantMemoryForQuota(object_id.tenant_id, quota_deficit_bytes);
    }
    return tl::make_unexpected(ErrorCode::TENANT_QUOTA_EXCEEDED);
}

// Whether `key` ends in any configured skip-offload suffix: its object
// never offloads to the local disk, in PutEnd's eager queueing and in the
// offload-on-evict paths, and lives only in the memory tier.
bool MasterService::IsSkipOffloadKey(const std::string& key) const {
    for (const auto& suffix : skip_offload_key_suffixes_) {
        if (key.ends_with(suffix)) {
            return true;
        }
    }
    return false;
}

auto MasterService::PutEnd(const UUID& client_id, const ObjectMeta& object_meta,
                           const TenantId& tenant_id, ReplicaType replica_type)
    -> tl::expected<void, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const auto& key = object_meta.key;
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        LOG(ERROR) << "key=" << key << ", error=object_not_found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    auto& metadata = accessor.Get();
    if (client_id != metadata.client_id) {
        LOG(ERROR) << "Illegal client " << client_id << " to PutEnd key " << key
                   << ", was PutStart-ed by " << metadata.client_id;
        return tl::make_unexpected(ErrorCode::ILLEGAL_CLIENT);
    }

    auto is_target_replica = [replica_type](const Replica& replica) {
        if (replica_type == ReplicaType::ALL) {
            return (replica.is_memory_replica() &&
                    !replica.has_invalid_mem_handle()) ||
                   (replica.is_nof_replica() &&
                    !replica.has_invalid_nof_handle()) ||
                   replica.is_dfs_replica();
        }
        if (replica_type == ReplicaType::MEMORY) {
            return replica.is_memory_replica() &&
                   !replica.has_invalid_mem_handle();
        }
        if (replica_type == ReplicaType::NOF_SSD) {
            return replica.is_nof_replica() &&
                   !replica.has_invalid_nof_handle();
        }
        return replica.type() == replica_type;
    };

    // A put that was given more memory replicas than it asked for (a
    // cross-host second replica) reports which of them it wrote. The two ID
    // sets must be exactly the object's PROCESSING memory replicas: replica
    // IDs are unique, so an End of a put that a later PutStart preempted
    // names replicas that no longer exist and is refused without a change.
    if (object_meta.replica_outcome.has_value()) {
        const auto& outcome = *object_meta.replica_outcome;
        const std::unordered_set<ReplicaID> succeeded(outcome.succeeded.begin(),
                                                      outcome.succeeded.end());
        const std::unordered_set<ReplicaID> failed(outcome.failed.begin(),
                                                   outcome.failed.end());
        bool valid = !succeeded.empty() &&
                     succeeded.size() == outcome.succeeded.size() &&
                     failed.size() == outcome.failed.size();
        for (const auto id : failed) {
            valid = valid && !succeeded.contains(id);
        }
        if (!accessor.InProcessing()) {
            // A retry of an End that was applied: its written replicas are
            // COMPLETE and its failed ones are gone.
            bool applied = valid;
            for (const auto id : succeeded) {
                const auto* replica = metadata.GetReplicaByID(id);
                applied = applied && replica != nullptr &&
                          replica->is_memory_replica() &&
                          replica->is_completed();
            }
            for (const auto id : failed) {
                applied = applied && metadata.GetReplicaByID(id) == nullptr;
            }
            if (applied) {
                return {};
            }
            LOG(ERROR) << "key=" << key
                       << ", error=replica_outcome_without_write_in_progress";
            return tl::make_unexpected(ErrorCode::INVALID_WRITE);
        }
        std::unordered_set<ReplicaID> processing;
        metadata.VisitReplicas(
            [](const Replica& replica) {
                return replica.is_memory_replica() && replica.is_processing();
            },
            [&processing](const Replica& replica) {
                processing.insert(replica.id());
            });
        valid = valid && succeeded.size() + failed.size() == processing.size();
        for (const auto id : succeeded) {
            valid = valid && processing.contains(id);
        }
        for (const auto id : failed) {
            valid = valid && processing.contains(id);
        }
        if (!valid) {
            LOG(ERROR) << "key=" << key
                       << ", succeeded=" << outcome.succeeded.size()
                       << ", failed=" << outcome.failed.size()
                       << ", processing=" << processing.size()
                       << ", error=replica_outcome_mismatch";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (!failed.empty()) {
            // The client waited for every transfer to end before reporting,
            // so nothing writes into these buffers any more.
            EraseReplicasWithCacheTotalAccounting(
                key, metadata, [&failed](const Replica& replica) {
                    return failed.contains(replica.id());
                });
            MasterMetricManager::instance().inc_put_replica_write_failed(
                static_cast<int64_t>(failed.size()));
        }
    }

    // A successful End removes the processing marker. Treat a retry as a
    // no-op only when every replica targeted by that End is already COMPLETE.
    // In particular, a promotion-owned PROCESSING replica keeps this check
    // from accepting a MEMORY/ALL End and is never modified here.
    if (!accessor.InProcessing()) {
        bool has_target_replica = false;
        bool all_target_replicas_complete = true;
        for (const auto& replica : metadata.GetAllReplicas()) {
            if (!is_target_replica(replica)) {
                continue;
            }
            has_target_replica = true;
            if (!replica.is_completed()) {
                all_target_replicas_complete = false;
                break;
            }
        }
        if (has_target_replica && all_target_replicas_complete) {
            return {};
        }
        LOG(ERROR) << "key=" << key << ", error=no_primary_write_in_progress";
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }

    const bool had_completed_replica =
        metadata.HasReplica(&Replica::fn_is_completed);
    bool completed_pending_replica = false;
    auto& pending_soft_pin = accessor.GetTenantState().pending_soft_pin_actions;
    metadata.VisitReplicas(
        [&is_target_replica](const Replica& replica) {
            return replica.is_processing() && is_target_replica(replica);
        },
        [this, &key, &metadata, &pending_soft_pin,
         &completed_pending_replica](Replica& replica) {
            if (replica.is_processing() &&
                metadata.PendingSoftPinOwnsReplica(pending_soft_pin, key,
                                                   replica.id())) {
                completed_pending_replica = true;
            }
            replica.mark_complete();
            if (replica.is_dfs_replica() && dfs_allocator_) {
                const auto& desc = replica.get_dfs_descriptor();
                dfs_allocator_->UpdateAccess(key, desc.shard_idx, desc.offset);
            }
        });

    // mem1_ssd2 (cross-host-replica.md 11): of a write given a cross-host
    // second replica, with both replicas written, the second one's memory
    // goes once its owner has offloaded it. The second is allocated after
    // the first, its ID the larger. With one written it is kept, whichever.
    ReplicaID drop_second_id = 0;
    if (metadata.DropSecondMemoryReplica()) {
        metadata.SetDropSecondMemoryReplica(false);
        size_t written = 0;
        metadata.VisitReplicas(
            [](const Replica& replica) {
                return replica.is_completed() && replica.is_memory_replica();
            },
            [&written, &drop_second_id](const Replica& replica) {
                ++written;
                drop_second_id = std::max(drop_second_id, replica.id());
            });
        if (written != 2) {
            drop_second_id = 0;
        }
    }

    if (!had_completed_replica && completed_pending_replica &&
        metadata.HasReplica(&Replica::fn_is_completed)) {
        const auto soft_pin_result = metadata.CommitPendingSoftPin(
            pending_soft_pin, key, std::chrono::system_clock::now());
        ApplySoftPinEvaluation(object_id.tenant_id, key, metadata,
                               soft_pin_result);
    }

    if (object_meta.object_checksum.has_value() ||
        replica_type == ReplicaType::ALL ||
        replica_type == ReplicaType::MEMORY ||
        replica_type == ReplicaType::NOF_SSD) {
        metadata.SetObjectChecksum(object_meta.object_checksum);
    }

    auto settle_result = SettlePrimaryWriteQuotaIfReady(
        accessor.GetTenantState(), object_id.tenant_id, key, metadata);
    if (!settle_result) {
        return tl::make_unexpected(settle_result.error());
    }

    // Whether this put would queue an eager offload: offload is on at
    // PutEnd, and no processing DFS replica takes the put instead.
    const bool eager_offload =
        replica_type != ReplicaType::DFS && enable_offload_ &&
        !offload_on_evict_ &&
        !metadata.HasReplica([](const Replica& replica) {
            return replica.is_dfs_replica() && replica.is_processing();
        });
    if (IsSkipOffloadKey(key)) {
        // A skip key stays in the memory tier only. Counted so that a
        // suffix that stops matching (a key scheme change) shows up: its
        // rate should track the skipped pool's puts.
        if (eager_offload) {
            MasterMetricManager::instance().inc_offload_skipped_keys();
        }
        // Unreachable since PutStart gives a skip key no cross-host second
        // replica under mem1_ssd2; kept as a guard, so that one holding both
        // copies cannot keep them past its PutEnd.
        if (drop_second_id != 0) {
            DropSecondMemoryReplicaLater(object_id, metadata, drop_second_id);
        }
    } else if (eager_offload) {
        auto& tenant_state = accessor.GetTenantState();
        // Every completed MEMORY replica is offloaded by its own owner and
        // pinned until that owner reports, so that each copy reaches its
        // disk even if the other one is evicted first. One task covers them
        // all, so the sources are collected before it is recorded.
        std::vector<OffloadingTask::Source> sources;
        bool second_not_queued = false;
        metadata.VisitReplicas(
            [](const Replica& replica) {
                return replica.is_completed() && replica.is_memory_replica();
            },
            [this, &object_id, &sources, drop_second_id,
             &second_not_queued](Replica& replica) {
                const size_t before = sources.size();
                const bool queued =
                    QueueOffloadSource(object_id, replica, sources);
                if (replica.id() != drop_second_id) {
                    return;
                }
                if (!queued) {
                    second_not_queued = true;
                    return;
                }
                for (size_t i = before; i < sources.size(); ++i) {
                    sources[i].drop_memory_after = true;
                }
            });
        if (!sources.empty()) {
            tenant_state.offloading_tasks.emplace(
                object_id.user_key,
                OffloadingTask{std::move(sources),
                               std::chrono::system_clock::now()});
        }
        if (second_not_queued) {
            // Its owner will not offload it (its queue is full, its disk
            // gone): it goes as one offloaded, the first one kept.
            DropSecondMemoryReplicaLater(object_id, metadata, drop_second_id);
        }
    }

    // If the object is completed, remove it from the processing set and
    // drain any unconsumed pending soft-pin transition (e.g., if a concurrent
    // AddReplica created a COMPLETE replica before PutEnd ran).
    if (metadata.AllReplicas(&Replica::fn_is_completed) &&
        accessor.InProcessing()) {
        metadata.ClearPendingSoftPinIfNoViableReplica(pending_soft_pin, key);
        accessor.EraseFromProcessing();
    }

    SyncCacheTotalAccounting(metadata);
    // TODO: add inc_nof_cache_nums() (ranhaojia)
    GrantObjectReadLease(&accessor.GetTenantState().metadata,
                         object_id.tenant_id, key, metadata, 0);
    PublishKvStored(key, replica_type, metadata, object_id.tenant_id);

    if (enable_oplog_ && ordered_oplog_writer_) {
        std::string payload = SerializeMetadataForOpLog(metadata);
        auto result = AppendOpLogVisibleBeforeDurable(
            OpType::PUT_END, object_id.tenant_id.value(), key, payload);
        if (!result) {
            LOG(WARNING) << "PutEnd: OpLog queue failed for key=" << key
                         << ", err=" << static_cast<int>(result.error());
        }
    }
    AppendSimpleHAObjectPostImage(object_id.tenant_id, key, metadata);
    return {};
}

auto MasterService::AddReplica(const UUID& client_id, const std::string& key,
                               const TenantId& tenant_id, Replica& replica,
                               size_t object_size)
    -> tl::expected<bool, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    assert(tenant_id.IsValid());
    TenantId normalized_tenant;
    std::unique_lock<std::mutex> policy_lock(tenant_quota_policy_mutex_,
                                             std::defer_lock);
    if (enable_multi_tenants_) {
        policy_lock.lock();
        auto normalized_tenant_result =
            ResolveTenantIdForWriteLocked(tenant_id);
        if (!normalized_tenant_result) {
            return tl::make_unexpected(normalized_tenant_result.error());
        }
        normalized_tenant = std::move(normalized_tenant_result.value());
    }
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    // Same admission rule as NotifyOffloadSuccess's existing-object path,
    // checked inside the same shared-lock section as the write below: a disk
    // replica may only be registered for a client whose LOCAL_DISK segment
    // entry still exists, so a registration cannot land after a concurrent
    // UnmountLocalDiskSegment's sweep and survive as a stale owner. Scoped
    // to enable_offload_, where the segment registry exists and a
    // deregistration can race; with the subsystem off both the mount and
    // unmount RPCs refuse, so there is nothing to check against and no race
    // to close.
    if (enable_offload_ && !HasMountedLocalDiskSegment(client_id)) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    const ObjectIdentity object_id{std::move(normalized_tenant), key};
    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        if (replica.is_interned_local_disk() && object_size == 0) {
            LOG(WARNING) << "AddReplica: creating metadata for interned "
                            "LOCAL_DISK replica with object_size=0, key="
                         << key;
        }
        accessor.Create(client_id,
                        replica.get_local_disk_object_size(object_size),
                        std::vector<Replica>{});
    }
    auto& metadata = accessor.Get();
    if (replica.type() != ReplicaType::LOCAL_DISK) {
        LOG(ERROR) << "Invalid replica type: " << replica.type()
                   << ". Expected ReplicaType::LOCAL_DISK.";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    // At most one LOCAL_DISK replica per host: the caller's own replica is
    // kept, one owned by another client on the same host is replaced (see
    // RegisterLocalDiskReplicaLocked).
    const std::string caller_host = LocalDiskHostOf(replica);
    const bool caller_has_replica =
        metadata.HasReplica([&](const Replica& rep) {
            return rep.is_local_disk_replica() &&
                   rep.get_local_disk_client_id() == client_id;
        });

    if (enable_oplog_ && ordered_oplog_writer_) {
        std::vector<Replica::Descriptor> post;
        for (const auto& existing : metadata.GetAllReplicas()) {
            if (existing.status() != ReplicaStatus::COMPLETE) continue;
            if (!caller_has_replica &&
                ReplacedByLocalDiskOf(existing, client_id, caller_host)) {
                // Replaced by the caller's replica below.
                continue;
            }
            post.push_back(metadata.GetReplicaDescriptor(existing));
        }
        if (!caller_has_replica) {
            // The new LOCAL_DISK replica is COMPLETE upon AddReplica.
            post.push_back(metadata.GetReplicaDescriptor(replica));
        }

        auto persist_result = AppendOpLogVisibleBeforeDurable(
            OpType::PUT_END, object_id.tenant_id.value(), key,
            SerializeMetadataForOpLogFromReplicaDescriptors(metadata, post));
        if (!persist_result) {
            return tl::make_unexpected(persist_result.error());
        }
    }

    const bool added = RegisterLocalDiskReplicaLocked(
        accessor.GetTenantState(), object_id.tenant_id, key, metadata,
        accessor.GetShard(), client_id, std::move(replica));
    AppendSimpleHAObjectPostImage(object_id.tenant_id, key, metadata);
    return added;
}

auto MasterService::PutRevoke(const UUID& client_id, const std::string& key,
                              const TenantId& tenant_id,
                              ReplicaType replica_type)
    -> tl::expected<void, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        LOG(INFO) << "key=" << key << ", info=object_not_found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    auto& metadata = accessor.Get();
    if (client_id != metadata.client_id) {
        LOG(ERROR) << "Illegal client " << client_id << " to PutRevoke key "
                   << key << ", was PutStart-ed by " << metadata.client_id;
        return tl::make_unexpected(ErrorCode::ILLEGAL_CLIENT);
    }

    if (!accessor.InProcessing()) {
        LOG(ERROR) << "key=" << key << ", error=no_primary_write_in_progress";
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }

    auto processing_rep =
        metadata.GetFirstReplica([replica_type](const Replica& replica) {
            if (replica_type == ReplicaType::ALL) {
                return (replica.is_memory_replica() ||
                        replica.is_nof_replica() || replica.is_dfs_replica()) &&
                       !replica.is_processing();
            }
            return replica.type() == replica_type && !replica.is_processing();
        });
    if (processing_rep != nullptr) {
        LOG(ERROR) << "key=" << key << ", status=" << processing_rep->status()
                   << ", error=invalid_replica_status";
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }

    auto target_pred = [replica_type](const Replica& r) {
        if (!r.is_processing()) {
            return false;
        }
        if (replica_type == ReplicaType::ALL) {
            return r.is_memory_replica() || r.is_nof_replica() ||
                   r.is_dfs_replica();
        }
        return r.type() == replica_type;
    };

    if (enable_oplog_ && ordered_oplog_writer_) {
        auto remaining =
            BuildRemainingReplicaDescriptors(metadata, target_pred);
        std::vector<ReplicaID> removed_ids;
        auto reservation = ReserveBatchOpLogSlot();
        if (!reservation) {
            return tl::make_unexpected(reservation.error());
        }
        metadata.VisitReplicas(target_pred, [&removed_ids](Replica& r) {
            removed_ids.push_back(r.id());
            r.mark_removed();
        });
        metadata.ClearPendingSoftPinIfNoViableReplica(
            accessor.GetTenantState().pending_soft_pin_actions, key);

        tl::expected<OpLogEntry, ErrorCode> persist_result;
        if (remaining.empty()) {
            persist_result = AppendReservedOpLogWithDurableFinalize(
                std::move(reservation.value()), OpType::REMOVE,
                tenant_id.value(), key, {},
                [this, removed_ids = std::move(removed_ids)](
                    const OpLogEntry& durable_entry) {
                    FinalizeRemovedReplicasAfterDurable(
                        durable_entry, removed_ids, QuotaEraseMode::kFull);
                });
        } else {
            persist_result = AppendReservedOpLogWithDurableFinalize(
                std::move(reservation.value()), OpType::PUT_END,
                tenant_id.value(), key,
                SerializeMetadataForOpLogFromReplicaDescriptors(metadata,
                                                                remaining),
                [this, removed_ids = std::move(removed_ids)](
                    const OpLogEntry& durable_entry) {
                    FinalizeRemovedReplicasAfterDurable(
                        durable_entry, removed_ids, QuotaEraseMode::kFull);
                });
        }
        if (!persist_result) {
            return tl::make_unexpected(persist_result.error());
        }
        return {};
    }

    const uint64_t before_charge = CompletedMemoryQuotaCharge(metadata);
    EraseReplicasWithCacheTotalAccounting(key, metadata, target_pred);
    metadata.ClearPendingSoftPinIfNoViableReplica(
        accessor.GetTenantState().pending_soft_pin_actions, key);
    const uint64_t after_charge = CompletedMemoryQuotaCharge(metadata);
    if (enable_multi_tenants_ && before_charge > after_charge) {
        auto release_result = metadata.MutableQuotaLedger().ReleaseCommitted(
            GetBoundTenantQuotaHandle(accessor.GetTenantState()),
            before_charge - after_charge);
        if (!release_result) {
            LogTenantQuotaLedgerError(release_result, "release_committed",
                                      object_id.tenant_id, key);
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }
    if (!metadata.IsValid()) {
        accessor.Erase();
        return {};
    }

    auto settle_result = SettlePrimaryWriteQuotaIfReady(
        accessor.GetTenantState(), object_id.tenant_id, key, metadata);
    if (!settle_result) {
        return tl::make_unexpected(settle_result.error());
    }

    // If the object is completed, remove it from the processing set.
    if (metadata.AllReplicas(&Replica::fn_is_completed) &&
        accessor.InProcessing()) {
        accessor.EraseFromProcessing();
    }

    AppendSimpleHAObjectPostImage(object_id.tenant_id, key, metadata);
    return {};
}

auto MasterService::PutEnd(const UUID& client_id, const std::string& key,
                           const TenantId& tenant_id, ReplicaType replica_type)
    -> tl::expected<void, ErrorCode> {
    return PutEnd(client_id, ObjectMeta{key, std::nullopt}, tenant_id,
                  replica_type);
}

std::vector<tl::expected<void, ErrorCode>> MasterService::BatchPutEnd(
    const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
    const TenantId& tenant_id, ReplicaType replica_type) {
    assert(tenant_id.IsValid());
    std::vector<tl::expected<void, ErrorCode>> results;
    results.reserve(object_metas.size());
    for (const auto& object_meta : object_metas) {
        results.emplace_back(
            PutEnd(client_id, object_meta, tenant_id, replica_type));
    }
    return results;
}

std::vector<tl::expected<void, ErrorCode>> MasterService::BatchPutRevoke(
    const UUID& client_id, const std::vector<std::string>& keys,
    const TenantId& tenant_id, ReplicaType replica_type) {
    assert(tenant_id.IsValid());
    std::vector<tl::expected<void, ErrorCode>> results;
    results.reserve(keys.size());
    for (const auto& key : keys) {
        results.emplace_back(
            PutRevoke(client_id, key, tenant_id, replica_type));
    }
    return results;
}

// UpsertStart — insert-or-update entry point.
//
// Three-way dispatch depending on key state:
//   Case A: key does not exist  → allocate new buffers (same as PutStart)
//   Case B: key exists, same size → in-place update (reuse existing buffers)
//   Case C: key exists, different size → discard old + allocate new
//
// Before reaching Case B/C the function runs safety checks and may preempt
// an in-progress Put/Upsert on the same key.  Preempted PROCESSING replicas
// are moved to discarded_replicas_ for delayed release (the previous writer
// may still be performing RDMA writes to those buffers).
//
// Note: during Case B the key is temporarily unreadable (all replicas are
// PROCESSING).  Readers will get REPLICA_IS_NOT_READY until UpsertEnd.
auto MasterService::UpsertStart(const UUID& client_id, const std::string& key,
                                const TenantId& tenant_id,
                                const uint64_t slice_length,
                                const ReplicateConfig& config)
    -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    // --- Parameter validation (same as PutStart) ---
    if ((config.replica_num == 0 && config.nof_replica_num == 0 &&
         config.dfs_replica_num == 0) ||
        key.empty() || slice_length == 0) {
        LOG(ERROR) << "key=" << key << ", replica_num=" << config.replica_num
                   << ", nof_replica_num=" << config.nof_replica_num
                   << ", dfs_replica_num=" << config.dfs_replica_num
                   << ", slice_length=" << slice_length
                   << ", key_size=" << key.size() << ", error=invalid_params";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (config.dfs_replica_num > 1 ||
        (config.dfs_replica_num > 0 && config.replica_num == 0)) {
        LOG(ERROR) << "key=" << key << ", replica_num=" << config.replica_num
                   << ", dfs_replica_num=" << config.dfs_replica_num
                   << ", error=invalid_dfs_replica_config";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (config.dfs_replica_num > 0 && !object_id.tenant_id.IsDefault()) {
        LOG(ERROR) << "key=" << key << ", tenant_id=" << tenant_id
                   << ", error=dfs_currently_requires_default_tenant";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (config.dfs_replica_num > 0 &&
        (!enable_dfs_ || dfs_allocator_ == nullptr ||
         !dfs_allocator_->IsInitialized())) {
        LOG(ERROR) << "key=" << key
                   << ", dfs_replica_num=" << config.dfs_replica_num
                   << ", error=dfs_service_unavailable";
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    if (config.prefer_alloc_in_same_node && config.nof_replica_num > 0) {
        LOG(ERROR) << "key=" << key
                   << ", nof_replica_num=" << config.nof_replica_num
                   << ", prefer_alloc_in_same_node="
                   << config.prefer_alloc_in_same_node
                   << ", error=nof_not_supported_with_prefer_same_node";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
#ifndef USE_NOF
    if (config.nof_replica_num > 0) {
        LOG(ERROR) << "key=" << key
                   << ", nof_replica_num=" << config.nof_replica_num
                   << ", error=nof_pool_disabled";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
#endif

    auto soft_pin_request = ResolveSoftPinRequest(config);
    if (!soft_pin_request) {
        return tl::make_unexpected(soft_pin_request.error());
    }

    UpdateClientHostId(client_id, config.host_id);
    std::string writer_host_id;
    if ((allocation_strategy_type_ == AllocationStrategyType::LOCAL_FIRST ||
         config.prefer_alloc_in_same_node) &&
        config.replica_num == 1) {
        writer_host_id = config.host_id.empty() ? GetClientHostId(client_id)
                                                : config.host_id;
    }

    if ((memory_allocator_type_ == BufferAllocatorType::CACHELIB) &&
        (slice_length > kMaxSliceSize)) {
        LOG(ERROR) << "key=" << key << ", slice_length=" << slice_length
                   << ", max_size=" << kMaxSliceSize
                   << ", error=invalid_slice_size";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    VLOG(1) << "key=" << key << ", value_length=" << slice_length
            << ", config=" << config << ", action=upsert_start_begin";

    auto group_id_result = GetGroupIdForKey(config, 1, 0);
    if (!group_id_result) {
        return tl::make_unexpected(group_id_result.error());
    }
    const std::string group_id = group_id_result.value();

    [[maybe_unused]] auto object_operation_lock =
        AcquireObjectOperationLock(object_id.tenant_id, object_id.user_key);
    uint64_t quota_deficit_bytes = 0;

    auto attempt_once =
        [&]() -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode> {
        quota_deficit_bytes = 0;
        auto now = std::chrono::system_clock::now();
        std::optional<size_t> case_a_retry_shard_idx;
        std::optional<std::chrono::system_clock::time_point>
            case_a_committed_soft_pin_timeout;
        {
            // --- Lock acquisition ---
            std::shared_lock<std::shared_mutex> client_lock(client_mutex_);
            std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
            auto alive_clients = ok_client_;
            client_lock.unlock();
            // Use getMetadataShardIndex to find the object at its current shard
            // (handles both grouped and ungrouped routing).
            const size_t lookup_shard_idx =
                getMetadataShardIndex(object_id.tenant_id, object_id.user_key);
            MetadataShardAccessorRW shard(this, lookup_shard_idx);
            auto& tenant_state =
                GetOrCreateTenantState(shard.get(), object_id.tenant_id);
            auto admission_result =
                ChargeTenantQuota(GetBoundTenantQuotaHandle(tenant_state), 0);
            if (!admission_result) {
                if (tenant_state.Empty()) {
                    shard->tenants.erase(object_id.tenant_id);
                }
                return tl::make_unexpected(admission_result.error());
            }

            auto it = tenant_state.metadata.find(key);

            // --- Step 0: stale handle cleanup ---
            if (it != tenant_state.metadata.end()) {
                auto cleanup_plan =
                    BuildStaleHandleCleanupPlan(it->second, alive_clients);
                if (!cleanup_plan.removed_ids.empty()) {
                    auto persist_result = PersistStaleHandleCleanupForHA(
                        "UpsertStart(stale cleanup)", object_id.tenant_id, key,
                        it->second, cleanup_plan);
                    if (!persist_result) {
                        return tl::make_unexpected(persist_result.error());
                    }
                    if (enable_oplog_) {
                        return tl::make_unexpected(
                            ErrorCode::OBJECT_ALREADY_EXISTS);
                    } else if (CleanupStaleHandles(tenant_state,
                                                   object_id.tenant_id, key,
                                                   it->second, alive_clients,
                                                   &shard)) {
                        // EraseMetadata handles processing_keys,
                        // replication_tasks, offloading_tasks (with
                        // dec_refcnt), and promotion task cleanup.
                        EraseMetadata(tenant_state, it, object_id.tenant_id,
                                      QuotaEraseMode::kFull, &shard);
                        it = tenant_state.metadata.end();
                    } else {
                        AppendSimpleHAObjectPostImage(object_id.tenant_id, key,
                                                      it->second);
                    }
                }
            }

            // --- Step 1: safety checks and preemption (only if key exists) ---
            if (it != tenant_state.metadata.end()) {
                auto& metadata = it->second;

                // Reject if the caller tries to change group membership.
                // Group membership is immutable while an object exists.
                if (config.group_ids.has_value() &&
                    metadata.GroupId() != group_id) {
                    LOG(ERROR) << "key=" << key
                               << ", error=group_membership_is_immutable";
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                }

                // Reject if a Copy/Move task is actively reading this key's
                // replicas.
                if (tenant_state.replication_tasks.count(key) > 0) {
                    LOG(INFO) << "key=" << key
                              << ", error=object_has_replication_task";
                    return tl::make_unexpected(
                        ErrorCode::OBJECT_HAS_REPLICATION_TASK);
                }

                if (tenant_state.promotion_tasks.count(key) > 0) {
                    LOG(INFO)
                        << "key=" << key << ", error=object_has_promotion_task";
                    return tl::make_unexpected(
                        ErrorCode::OBJECT_HAS_REPLICATION_TASK);
                }

                // Cancel a still-queued offload so the upsert can take the key
                // over. Once a store worker owns the task it is reading the
                // source buffer for its SSD write, so the upsert waits for
                // NotifyOffloadSuccess to clear the marker instead.
                if (!CancelQueuedOffloadTask(tenant_state, metadata,
                                             object_id)) {
                    LOG(INFO) << "key=" << key
                              << ", error=object_has_offloading_task";
                    return tl::make_unexpected(
                        ErrorCode::OBJECT_HAS_REPLICATION_TASK);
                }

                // Preempt an in-progress Put/Upsert on the same key.  The
                // previous writer's PROCESSING replicas are moved to
                // discarded_replicas_ with a TTL so they are not freed while
                // the old writer may still be doing RDMA writes.  Unlike
                // PutStart (which only preempts after a timeout), UpsertStart
                // preempts immediately.
                if (tenant_state.processing_keys.count(key) > 0) {
                    auto processing_replicas =
                        metadata.PopReplicas(&Replica::fn_is_processing);
                    metadata.ClearPendingSoftPinAction(
                        tenant_state.pending_soft_pin_actions, key);
                    if (!processing_replicas.empty()) {
                        FreeDfsReplicas(key, processing_replicas);
                        std::lock_guard lock(discarded_replicas_mutex_);
                        discarded_replicas_.emplace_back(
                            std::move(processing_replicas),
                            now + put_start_release_timeout_sec_,
                            metadata.size);
                    }
                    tenant_state.processing_keys.erase(key);

                    // If no COMPLETE replicas survive the preemption, this key
                    // effectively does not exist — fall through to Case A.
                    if (!metadata.HasReplica(&Replica::fn_is_completed)) {
                        case_a_committed_soft_pin_timeout =
                            metadata.GetCommittedSoftPinTimeout();
                        if (case_a_committed_soft_pin_timeout &&
                            *case_a_committed_soft_pin_timeout <= now) {
                            case_a_committed_soft_pin_timeout.reset();
                        }
                        EraseMetadata(tenant_state, it, object_id.tenant_id,
                                      QuotaEraseMode::kFull, &shard);
                        it = tenant_state.metadata.end();
                    } else {
                        auto settle_result = SettlePrimaryWriteQuotaIfReady(
                            tenant_state, object_id.tenant_id, key, metadata);
                        if (!settle_result) {
                            return tl::make_unexpected(settle_result.error());
                        }
                        AppendSimpleHAObjectPostImage(object_id.tenant_id, key,
                                                      metadata);
                    }
                }
            }

            // --- Case A: key does not exist (or was erased above) ---
            // Allocate fresh buffers, identical to PutStart.
            if (it == tenant_state.metadata.end()) {
                VLOG(1) << "key=" << key << ", action=upsert_start_case_a";
                const size_t case_a_shard_idx =
                    group_id.empty()
                        ? getShardIndex(object_id.tenant_id, object_id.user_key)
                        : getShardIndex(group_id);
                if (case_a_shard_idx != lookup_shard_idx) {
                    case_a_retry_shard_idx = case_a_shard_idx;
                    if (tenant_state.Empty()) {
                        shard->tenants.erase(object_id.tenant_id);
                    }
                } else {
                    return AllocateAndInsertMetadata(
                        shard, client_id, key, slice_length, config,
                        writer_host_id, group_id, object_id.tenant_id, now,
                        *soft_pin_request, quota_deficit_bytes,
                        std::move(case_a_committed_soft_pin_timeout));
                }
            } else {
                // --- Step 2: key exists with COMPLETE replicas → Case B or C
                // ---
                auto& metadata = it->second;

                // Reject if any reader holds a reference (refcnt > 0).
                // Overwriting a buffer that an RDMA read is streaming from
                // would cause data corruption. The client should retry after
                // readers finish.
                if (metadata.HasReplica(&Replica::fn_is_busy)) {
                    LOG(INFO) << "key=" << key << ", error=object_replica_busy";
                    return tl::make_unexpected(ErrorCode::OBJECT_REPLICA_BUSY);
                }

                if (metadata.size == slice_length) {
                    // --- Case B: same size — in-place update ---
                    // Reuse existing buffer addresses.  No allocation or
                    // deallocation. The client will RDMA-write new data to the
                    // same addresses.
                    //
                    // hard_pinned is const and preserved automatically — upsert
                    // does not change the eviction protection level of an
                    // existing object.
                    const size_t existing_dfs_replicas =
                        metadata.CountReplicas(&Replica::fn_is_dfs_replica);
                    if (config.dfs_replica_num > 0 ||
                        existing_dfs_replicas > 0) {
                        const size_t existing_memory_replicas =
                            metadata.CountReplicas(
                                &Replica::fn_is_memory_replica);
                        const size_t existing_nof_replicas =
                            metadata.CountReplicas(&Replica::fn_is_nof_replica);
                        if (existing_memory_replicas != config.replica_num ||
                            existing_nof_replicas != config.nof_replica_num ||
                            existing_dfs_replicas != config.dfs_replica_num) {
                            LOG(ERROR)
                                << "key=" << key
                                << ", error=dfs_upsert_topology_mismatch"
                                << ", existing_memory="
                                << existing_memory_replicas
                                << ", requested_memory=" << config.replica_num
                                << ", existing_nof=" << existing_nof_replicas
                                << ", requested_nof=" << config.nof_replica_num
                                << ", existing_dfs=" << existing_dfs_replicas
                                << ", requested_dfs=" << config.dfs_replica_num;
                            return tl::make_unexpected(
                                ErrorCode::INVALID_PARAMS);
                        }
                    }

                    metadata.client_id = client_id;
                    metadata.put_start_time = now;

                    // Mark COMPLETE → PROCESSING so readers won't see stale
                    // data mid-transfer.  The key becomes unreadable until
                    // UpsertEnd.
                    std::vector<ReplicaID> eligible_replica_ids;
                    metadata.VisitReplicas(
                        &Replica::fn_is_completed,
                        [&eligible_replica_ids](Replica& replica) {
                            eligible_replica_ids.push_back(replica.id());
                            replica.mark_processing();
                        });
                    metadata.BeginSoftPinAction(
                        tenant_state.pending_soft_pin_actions, key,
                        *soft_pin_request, std::move(eligible_replica_ids));
                    SyncCacheTotalAccounting(metadata);

                    tenant_state.processing_keys.insert(key);

                    // Return the existing descriptors — same buffer addresses
                    // as before.
                    std::vector<Replica::Descriptor> replica_list;
                    const auto all_replicas = metadata.GetAllReplicas();
                    replica_list.reserve(all_replicas.size());
                    for (const auto& replica : all_replicas) {
                        replica_list.emplace_back(
                            metadata.GetReplicaDescriptor(replica));
                    }
                    AppendSimpleHAObjectPostImage(object_id.tenant_id, key,
                                                  metadata);

                    VLOG(1) << "key=" << key
                            << ", action=upsert_start_case_b_inplace";
                    return replica_list;
                }

                // --- Case C: different size — discard old replicas and
                // reallocate
                // --- Old buffers cannot be reused.  Move them to
                // discarded_replicas_ for delayed release (readers may still
                // hold descriptors without refcnt), then allocate fresh buffers
                // at the new size.
                //
                // Preserve hard_pin and soft_pin from the old metadata so that
                // eviction protection survives a size-changing upsert (RFC
                // §2.2.2).
                ReplicateConfig merged_config = config;
                merged_config.with_hard_pin =
                    merged_config.with_hard_pin || metadata.IsHardPinned();
                auto committed_soft_pin_timeout =
                    metadata.GetCommittedSoftPinTimeout();
                if (committed_soft_pin_timeout &&
                    *committed_soft_pin_timeout <= now) {
                    committed_soft_pin_timeout.reset();
                }

                const std::string existing_group_id = metadata.GroupId();
                TenantQuotaLedger replacement_charge;
                auto* quota_account = GetBoundTenantQuotaHandle(tenant_state);
                const bool has_replacement_charge =
                    enable_multi_tenants_ &&
                    metadata.QuotaTotalChargedBytes() != 0;
                if (has_replacement_charge) {
                    auto transfer_result =
                        metadata.MutableQuotaLedger().TransferReplacementCharge(
                            quota_account, replacement_charge);
                    if (!transfer_result) {
                        LogTenantQuotaLedgerError(transfer_result,
                                                  "transfer_replacement_out",
                                                  object_id.tenant_id, key);
                        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
                    }
                }
                auto old_replicas =
                    PopReplicasWithCacheTotalAccounting(metadata);
                if (!old_replicas.empty()) {
                    FreeDfsReplicas(key, old_replicas);
                    std::lock_guard lock(discarded_replicas_mutex_);
                    discarded_replicas_.emplace_back(
                        std::move(old_replicas),
                        now + put_start_release_timeout_sec_, metadata.size);
                }
                EraseMetadata(tenant_state, it, object_id.tenant_id,
                              QuotaEraseMode::kPreserveOld, &shard);

                VLOG(1) << "key=" << key
                        << ", action=upsert_start_case_c_reallocate";
                auto allocate_result = AllocateAndInsertMetadata(
                    shard, client_id, key, slice_length, merged_config,
                    writer_host_id, existing_group_id, object_id.tenant_id, now,
                    *soft_pin_request, quota_deficit_bytes,
                    std::move(committed_soft_pin_timeout));
                if (!allocate_result) {
                    if (has_replacement_charge) {
                        auto rollback_result =
                            replacement_charge.ReleaseReplacement(
                                quota_account);
                        LogTenantQuotaLedgerError(rollback_result,
                                                  "rollback_replacement",
                                                  object_id.tenant_id, key);
                    }
                    return allocate_result;
                }
                auto new_it = tenant_state.metadata.find(key);
                if (has_replacement_charge) {
                    if (new_it == tenant_state.metadata.end()) {
                        auto rollback_result =
                            replacement_charge.ReleaseReplacement(
                                quota_account);
                        LogTenantQuotaLedgerError(rollback_result,
                                                  "rollback_replacement",
                                                  object_id.tenant_id, key);
                        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
                    }
                    auto transfer_result =
                        replacement_charge.TransferReplacementCharge(
                            quota_account, new_it->second.MutableQuotaLedger());
                    if (!transfer_result) {
                        LogTenantQuotaLedgerError(transfer_result,
                                                  "transfer_replacement_in",
                                                  object_id.tenant_id, key);
                        EraseMetadata(tenant_state, new_it, object_id.tenant_id,
                                      QuotaEraseMode::kFull, &shard);
                        if (replacement_charge.ReplacedBytes() != 0) {
                            auto rollback_result =
                                replacement_charge.ReleaseReplacement(
                                    quota_account);
                            LogTenantQuotaLedgerError(rollback_result,
                                                      "rollback_replacement",
                                                      object_id.tenant_id, key);
                        }
                        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
                    }
                }
                return allocate_result;
            }
        }
        std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
        MetadataShardAccessorRW shard(this, case_a_retry_shard_idx.value());
        auto& retry_tenant_state =
            GetOrCreateTenantState(shard.get(), object_id.tenant_id);
        const auto current_route =
            GetGroupRoute(object_id.tenant_id, object_id.user_key);
        if (current_route.has_value() ||
            retry_tenant_state.metadata.contains(key)) {
            VLOG(1) << "key=" << key << ", info=object_already_exists";
            return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
        }
        return AllocateAndInsertMetadata(
            shard, client_id, key, slice_length, config, writer_host_id,
            group_id, object_id.tenant_id, now, *soft_pin_request,
            quota_deficit_bytes, std::move(case_a_committed_soft_pin_timeout));
    };

    for (int attempt = 0; attempt <= kMaxTenantQuotaEvictionRetries;
         ++attempt) {
        auto result = attempt_once();
        if (result.has_value() ||
            result.error() != ErrorCode::TENANT_QUOTA_EXCEEDED) {
            return result;
        }
        if (attempt == kMaxTenantQuotaEvictionRetries) {
            MasterMetricManager::instance().inc_tenant_quota_reject(
                object_id.tenant_id.value(), "quota_exceeded");
            return result;
        }
        EvictTenantMemoryForQuota(object_id.tenant_id, quota_deficit_bytes);
    }
    return tl::make_unexpected(ErrorCode::TENANT_QUOTA_EXCEEDED);
}

auto MasterService::UpsertEnd(const UUID& client_id,
                              const ObjectMeta& object_meta,
                              const TenantId& tenant_id,
                              ReplicaType replica_type)
    -> tl::expected<void, ErrorCode> {
    return PutEnd(client_id, object_meta, tenant_id, replica_type);
}

auto MasterService::UpsertEnd(const UUID& client_id, const std::string& key,
                              const TenantId& tenant_id,
                              ReplicaType replica_type)
    -> tl::expected<void, ErrorCode> {
    return UpsertEnd(client_id, ObjectMeta{key, std::nullopt}, tenant_id,
                     replica_type);
}

auto MasterService::UpsertRevoke(const UUID& client_id, const std::string& key,
                                 const TenantId& tenant_id,
                                 ReplicaType replica_type)
    -> tl::expected<void, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    return PutRevoke(client_id, key, tenant_id, replica_type);
}

std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
MasterService::BatchUpsertStart(const UUID& client_id,
                                const std::vector<std::string>& keys,
                                const TenantId& tenant_id,
                                const std::vector<uint64_t>& slice_lengths,
                                const ReplicateConfig& config) {
    assert(tenant_id.IsValid());
    if (keys.size() != slice_lengths.size()) {
        LOG(ERROR) << "BatchUpsertStart: keys.size()=" << keys.size()
                   << " != slice_lengths.size()=" << slice_lengths.size();
        return std::vector<
            tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>(
            keys.size(), tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    }
    if (config.group_ids.has_value() &&
        config.group_ids->size() != keys.size()) {
        LOG(ERROR) << "BatchUpsertStart: group_ids.size()="
                   << config.group_ids->size()
                   << " != keys.size()=" << keys.size();
        return std::vector<
            tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>(
            keys.size(), tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    }
    std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
        results;
    results.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        auto key_config = config.ForSingleKey(i);
        results.emplace_back(UpsertStart(client_id, keys[i], tenant_id,
                                         slice_lengths[i], key_config));
    }
    return results;
}

std::vector<tl::expected<void, ErrorCode>> MasterService::BatchUpsertEnd(
    const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
    const TenantId& tenant_id) {
    return BatchPutEnd(client_id, object_metas, tenant_id, ReplicaType::ALL);
}

std::vector<tl::expected<void, ErrorCode>> MasterService::BatchUpsertRevoke(
    const UUID& client_id, const std::vector<std::string>& keys,
    const TenantId& tenant_id) {
    return BatchPutRevoke(client_id, keys, tenant_id);
}

auto MasterService::EvictDiskReplica(const UUID& client_id,
                                     const std::string& key,
                                     const TenantId& tenant_id,
                                     ReplicaType replica_type)
    -> tl::expected<void, ErrorCode> {
    std::optional<uint32_t> idle_s;
    auto result = EvictDiskReplicaImpl(client_id, key, tenant_id, replica_type,
                                       nullptr, &idle_s);
    if (result) {
        MasterMetricManager::instance().observe_disk_evicted_key_idle(
            idle_s ? std::vector<uint32_t>{*idle_s} : std::vector<uint32_t>{},
            idle_s ? 0 : 1);
    }
    return result;
}

auto MasterService::EvictDiskReplicaImpl(
    const UUID& client_id, const std::string& key, const TenantId& tenant_id,
    ReplicaType replica_type, bool* not_owned, std::optional<uint32_t>* idle_s)
    -> tl::expected<void, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        // Routine: a watermark eviction of files the master no longer knows
        // reports every one of its keys here. The batch logs one summary.
        VLOG(1) << "key=" << key
                << ", tenant_id=" << object_id.tenant_id.value()
                << ", info=object_not_found_for_eviction";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    auto& metadata = accessor.Get();

    if (replica_type != ReplicaType::DISK &&
        replica_type != ReplicaType::LOCAL_DISK) {
        LOG(ERROR) << "key=" << key
                   << ", error=invalid_replica_type_for_eviction";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto target_pred = [replica_type, &client_id](const Replica& r) {
        if (replica_type == ReplicaType::DISK) {
            return r.is_disk_replica();
        } else if (replica_type == ReplicaType::LOCAL_DISK) {
            return r.is_local_disk_replica() &&
                   r.get_local_disk_client_id() == client_id;
        }
        return false;
    };

    // Nothing of the caller's to remove: its replica was replaced by another
    // client's registration (or already removed). Write nothing; before, an
    // unchanged post-image went to the WAL for every such key.
    if (!metadata.HasReplica(target_pred)) {
        if (not_owned != nullptr) {
            *not_owned = true;
        }
        VLOG(1) << "key=" << key << ", client_id=" << client_id
                << ", info=no_disk_replica_of_caller";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }
    if (idle_s != nullptr) {
        *idle_s = MemoryEvictionIdle(
            metadata.ReadLeaseTimeout(), metadata.put_start_time,
            std::chrono::milliseconds(default_kv_lease_ttl_),
            std::chrono::system_clock::now());
    }

    if (enable_oplog_ && ordered_oplog_writer_) {
        auto remaining =
            BuildRemainingReplicaDescriptors(metadata, target_pred);
        if (enable_oplog_) {
            auto reservation = ReserveBatchOpLogSlot();
            if (!reservation) {
                return tl::make_unexpected(reservation.error());
            }
            std::vector<ReplicaID> removed_ids;
            metadata.VisitReplicas(target_pred,
                                   [&removed_ids](Replica& replica) {
                                       removed_ids.push_back(replica.id());
                                       replica.mark_removed();
                                   });

            tl::expected<OpLogEntry, ErrorCode> persist_result;
            if (remaining.empty()) {
                persist_result = AppendReservedOpLogWithDurableFinalize(
                    std::move(reservation.value()), OpType::REMOVE,
                    object_id.tenant_id.value(), key, {},
                    [this, removed_ids = std::move(removed_ids)](
                        const OpLogEntry& durable_entry) {
                        FinalizeRemovedReplicasAfterDurable(
                            durable_entry, removed_ids, QuotaEraseMode::kFull);
                    });
            } else {
                persist_result = AppendReservedOpLogWithDurableFinalize(
                    std::move(reservation.value()), OpType::PUT_END,
                    object_id.tenant_id.value(), key,
                    SerializeMetadataForOpLogFromReplicaDescriptors(metadata,
                                                                    remaining),
                    [this, removed_ids = std::move(removed_ids)](
                        const OpLogEntry& durable_entry) {
                        FinalizeRemovedReplicasAfterDurable(
                            durable_entry, removed_ids, QuotaEraseMode::kFull);
                    });
            }
            if (!persist_result) {
                return tl::make_unexpected(persist_result.error());
            }
            return {};
        }

        tl::expected<OpLogEntry, ErrorCode> persist_result;
        if (remaining.empty()) {
            persist_result = AppendOpLogWithDurableFinalize(
                OpType::REMOVE, object_id.tenant_id.value(), key, {}, nullptr);
        } else {
            persist_result = AppendOpLogWithDurableFinalize(
                OpType::PUT_END, object_id.tenant_id.value(), key,
                SerializeMetadataForOpLogFromReplicaDescriptors(metadata,
                                                                remaining),
                nullptr);
        }
        if (!persist_result) {
            return tl::make_unexpected(persist_result.error());
        }
    }

    if (replica_type == ReplicaType::DISK) {
        EraseReplicasWithCacheTotalAccounting(key, metadata, target_pred);
    } else if (replica_type == ReplicaType::LOCAL_DISK) {
        bool had_completed_disk = metadata.HasReplica([](const Replica& r) {
            return r.is_local_disk_replica() && r.is_completed();
        });
        EraseReplicasWithCacheTotalAccounting(key, metadata, target_pred);
        if (had_completed_disk) {
            auto& shard = accessor.GetShard();
            shard.OnDiskReplicaRemoved(had_completed_disk, metadata);
        }
    }

    if (!metadata.IsValid()) {
        PublishKvRemoved(key, metadata, object_id.tenant_id);
        accessor.Erase();
    } else {
        AppendSimpleHAObjectPostImage(object_id.tenant_id, key, metadata);
    }
    return {};
}

void MasterService::BatchEvictDiskReplicaAsync(const UUID& client_id,
                                               std::vector<std::string> keys,
                                               const TenantId& tenant_id,
                                               ReplicaType replica_type,
                                               DiskEvictReply reply) {
    assert(tenant_id.IsValid());
    const auto all = [&](tl::expected<void, ErrorCode> result) {
        return std::vector<tl::expected<void, ErrorCode>>(keys.size(), result);
    };
    if (!SimpleHAServeAllowed()) {
        reply(
            all(tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS)));
        return;
    }
    if (replica_type != ReplicaType::DISK &&
        replica_type != ReplicaType::LOCAL_DISK) {
        LOG(ERROR) << "client_id=" << client_id
                   << ", error=invalid_replica_type_for_eviction";
        reply(all(tl::make_unexpected(ErrorCode::INVALID_PARAMS)));
        return;
    }
    if (keys.empty()) {
        reply({});
        return;
    }
    auto request = std::make_unique<KeyedRequest>();
    request->kind = KeyedRequest::Kind::kDiskEvict;
    request->client_id = client_id;
    request->tenant_id = tenant_id;
    request->replica_type = replica_type;
    request->evict_results.resize(keys.size());
    request->keys = std::move(keys);
    request->evict_reply = std::move(reply);
    SubmitKeyedRequest(std::move(request));
}

void MasterService::BatchEvictDiskReplicaIfIdleAsync(
    const UUID& client_id, std::vector<std::string> keys,
    std::vector<uint32_t> group_sizes, uint64_t min_idle_ms,
    const TenantId& tenant_id, ReplicaType replica_type,
    DiskEvictIfIdleReply reply) {
    assert(tenant_id.IsValid());
    BatchEvictIfIdleResponse response;
    response.kept_idle_ms.assign(group_sizes.size(), -1);
    const auto fail = [&](ErrorCode code) {
        response.results.assign(keys.size(), code);
        reply(std::move(response));
    };
    if (keys.empty() && group_sizes.empty()) {
        reply(std::move(response));  // a probe
        return;
    }
    uint64_t grouped = 0;
    for (const uint32_t n : group_sizes) grouped += n;
    if (grouped != keys.size() || replica_type != ReplicaType::LOCAL_DISK) {
        LOG(ERROR) << "client_id=" << client_id << ", keys=" << keys.size()
                   << ", grouped=" << grouped
                   << ", error=invalid_evict_if_idle_request";
        fail(ErrorCode::INVALID_PARAMS);
        return;
    }
    if (!SimpleHAServeAllowed()) {
        fail(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        return;
    }
    // How long each key has been idle, read-only (no lease granted).
    constexpr int64_t kForever = std::numeric_limits<int64_t>::max();
    const auto now = std::chrono::system_clock::now();
    const std::chrono::milliseconds lease_ttl(default_kv_lease_ttl_);
    const auto owned = [&client_id](const Replica& r) {
        return r.is_local_disk_replica() &&
               r.get_local_disk_client_id() == client_id;
    };
    // mem1_ssd_ecN (R3, 7.4): a group of a member of a degraded stripe to
    // be rebuilt is kept (its rebuild made urgent), as far as the client
    // keeps any (min_idle_ms > 0). The bucket of each key's replica here.
    const auto ec_bucket_manager =
        IsEcMode() && min_idle_ms > 0 ? LoadEcBucketManager() : nullptr;
    // How long a key has been idle, and its bytes on the caller's disk;
    // with EC, the bucket of its replica there (0: none known).
    auto look_up = [&](const std::string& key, uint64_t& bytes,
                       uint32_t& bucket) -> int64_t {
        std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
        MetadataAccessorRO accessor(
            this, MakeObjectIdentityForRequest(key, tenant_id));
        if (!accessor.Exists()) return kForever;
        const auto& metadata = accessor.Get();
        if (!metadata.HasReplica(owned)) return kForever;
        bytes += metadata.size;
        if (ec_bucket_manager) {
            for (const auto& replica : metadata.GetAllReplicas()) {
                if (owned(replica)) {
                    bucket = static_cast<uint32_t>(DiskLocationBucketId(
                        replica.get_local_disk_location()));
                    break;
                }
            }
        }
        const auto last = LastAccessOfLease(metadata.ReadLeaseTimeout(),
                                            metadata.put_start_time, lease_ttl);
        if (!last) return kForever;
        return std::max<int64_t>(
            0,
            std::chrono::duration_cast<std::chrono::milliseconds>(now - *last)
                .count());
    };
    // The groups evicted: their keys, and where each one's result goes.
    std::vector<std::string> evicted;
    std::vector<size_t> evicted_at;
    const int64_t threshold = static_cast<int64_t>(
        std::min<uint64_t>(min_idle_ms, std::numeric_limits<int64_t>::max()));
    int64_t evicted_groups = 0, evicted_bytes = 0;
    int64_t recent_groups = 0, recent_bytes = 0;
    int64_t rebuild_groups = 0;
    std::vector<uint32_t> recent_idle_s;
    size_t first = 0;
    for (size_t g = 0; g < group_sizes.size(); ++g) {
        const size_t end = first + group_sizes[g];
        int64_t least = kForever;
        uint64_t bytes = 0;
        bool for_rebuild = false;
        uint32_t asked_bucket = 0;
        // Every key is looked up, for the group's bytes.
        for (size_t i = first; i < end; ++i) {
            uint32_t bucket = 0;
            least = std::min(least, look_up(keys[i], bytes, bucket));
            if (ec_bucket_manager && !for_rebuild && bucket != 0 &&
                bucket != asked_bucket) {
                asked_bucket = bucket;
                for_rebuild =
                    ec_bucket_manager->KeepForRebuild(client_id, bucket);
            }
        }
        if (for_rebuild) {
            // Kept as read now: its stripe is rebuilt first (R3).
            ++rebuild_groups;
            response.kept_idle_ms[g] = 0;
            first = end;
            continue;
        }
        const bool recent = threshold > 0 && least < threshold;
        if (recent) {
            ++recent_groups;
            recent_bytes += static_cast<int64_t>(bytes);
            recent_idle_s.push_back(static_cast<uint32_t>(least / 1000));
        }
        if (recent && evict_disk_if_idle_) {
            response.kept_idle_ms[g] = least;
        } else {
            ++evicted_groups;
            evicted_bytes += static_cast<int64_t>(bytes);
            for (size_t i = first; i < end; ++i) {
                evicted.push_back(std::move(keys[i]));
                evicted_at.push_back(i);
            }
        }
        first = end;
    }
    auto& metrics = MasterMetricManager::instance();
    metrics.inc_disk_evict_if_idle_groups(
        "evicted", evicted_groups - (evict_disk_if_idle_ ? 0 : recent_groups),
        evicted_bytes - (evict_disk_if_idle_ ? 0 : recent_bytes));
    metrics.inc_disk_evict_if_idle_groups(
        evict_disk_if_idle_ ? "kept" : "would_keep", recent_groups,
        recent_bytes);
    metrics.observe_disk_evict_if_idle_least_idle(recent_idle_s);
    if (rebuild_groups > 0) {
        EcMetrics::instance().kept_for_rebuild.inc(rebuild_groups);
    }
    VLOG(1) << "action=batch_evict_disk_replica_if_idle, client_id="
            << client_id << ", groups=" << group_sizes.size()
            << ", recent_groups=" << recent_groups
            << ", kept=" << evict_disk_if_idle_
            << ", min_idle_ms=" << min_idle_ms;
    response.results.assign(keys.size(), ErrorCode::OK);
    if (evicted.empty()) {
        reply(std::move(response));
        return;
    }
    BatchEvictDiskReplicaAsync(
        client_id, std::move(evicted), tenant_id, replica_type,
        [response = std::move(response), evicted_at = std::move(evicted_at),
         reply = std::move(reply)](
            std::vector<tl::expected<void, ErrorCode>> results) mutable {
            for (size_t j = 0; j < results.size() && j < evicted_at.size();
                 ++j) {
                response.results[evicted_at[j]] =
                    results[j] ? ErrorCode::OK : results[j].error();
            }
            reply(std::move(response));
        });
}

BatchEvictIfIdleResponse MasterService::BatchEvictDiskReplicaIfIdle(
    const UUID& client_id, const std::vector<std::string>& keys,
    const std::vector<uint32_t>& group_sizes, uint64_t min_idle_ms,
    const TenantId& tenant_id, ReplicaType replica_type) {
    std::promise<BatchEvictIfIdleResponse> answered;
    auto future = answered.get_future();
    BatchEvictDiskReplicaIfIdleAsync(
        client_id, keys, group_sizes, min_idle_ms, tenant_id, replica_type,
        [&answered](BatchEvictIfIdleResponse response) {
            answered.set_value(std::move(response));
        });
    return future.get();
}

std::vector<tl::expected<void, ErrorCode>> MasterService::BatchEvictDiskReplica(
    const UUID& client_id, const std::vector<std::string>& keys,
    const TenantId& tenant_id, ReplicaType replica_type) {
    if (std::this_thread::get_id() == eviction_thread_id_.load()) {
        // The eviction thread cannot wait for itself (a test observer runs
        // there): it processes the request.
        std::vector<tl::expected<void, ErrorCode>> results;
        results.reserve(keys.size());
        for (const auto& key : keys) {
            results.push_back(EvictDiskReplicaImpl(client_id, key, tenant_id,
                                                   replica_type, nullptr));
        }
        return results;
    }
    std::promise<std::vector<tl::expected<void, ErrorCode>>> promise;
    auto future = promise.get_future();
    BatchEvictDiskReplicaAsync(
        client_id, keys, tenant_id, replica_type,
        [&promise](std::vector<tl::expected<void, ErrorCode>> results) {
            promise.set_value(std::move(results));
        });
    return future.get();
}

// -- requests that carry their keys ------------------------------------------

void MasterService::SubmitKeyedRequest(KeyedRequestPtr request) {
    request->enqueue_time = std::chrono::steady_clock::now();
    if (!SimpleHAServeAllowed()) {
        RefuseKeyedRequest(*request);
        return;
    }
    if (!background_work_on_eviction_thread_) {
        // etcd HA, snapshot, CXL: the caller processes it.
        request->started = true;
        while (!ProcessKeyedRequestSlice(*request)) {
        }
        ReplyKeyedRequest(*request);
        return;
    }
    request->wal = LoadSimpleHAWal();
    const int64_t evict_keys = request->kind == KeyedRequest::Kind::kDiskEvict
                                   ? static_cast<int64_t>(request->keys.size())
                                   : 0;
    {
        std::lock_guard<std::mutex> lock(keyed_queue_mutex_);
        if (keyed_accepting_) {
            keyed_requests_in_progress_.fetch_add(1, std::memory_order_acq_rel);
            keyed_evict_keys_pending_.fetch_add(evict_keys,
                                                std::memory_order_relaxed);
            if (request->urgent) {
                keyed_urgent_queue_.push_back(std::move(request));
                keyed_urgent_waiting_.fetch_add(1, std::memory_order_release);
            } else {
                keyed_queue_.push_back(std::move(request));
            }
        }
    }
    if (request) {
        // Refused until the next promotion.
        RefuseKeyedRequest(*request);
        return;
    }
    PublishKeyedRequestMetrics();
    WakeEvictionThread();
}

void MasterService::SubmitCall(std::function<void()> call,
                               std::function<void(ErrorCode)> refuse,
                               bool urgent) {
    auto request = std::make_unique<KeyedRequest>();
    request->kind = KeyedRequest::Kind::kCall;
    request->call = std::move(call);
    request->refuse = std::move(refuse);
    request->urgent = urgent;
    SubmitKeyedRequest(std::move(request));
}

void MasterService::SubmitShardScan(
    std::function<void(size_t shard_index)> scan_shard,
    std::function<void()> scan_done, std::function<void(ErrorCode)> refuse) {
    auto request = std::make_unique<KeyedRequest>();
    request->kind = KeyedRequest::Kind::kShardScan;
    request->scan_shard = std::move(scan_shard);
    request->scan_done = std::move(scan_done);
    request->refuse = std::move(refuse);
    SubmitKeyedRequest(std::move(request));
}

void MasterService::ReMountSegmentAsync(std::vector<Segment> segments,
                                        const UUID& client_id,
                                        VoidReply reply) {
    auto shared_reply = std::make_shared<VoidReply>(std::move(reply));
    SubmitCall(
        [this, segments = std::move(segments), client_id, shared_reply] {
            (*shared_reply)(ReMountSegment(segments, client_id));
        },
        [shared_reply](ErrorCode error) {
            (*shared_reply)(tl::make_unexpected(error));
        },
        /*urgent=*/true);
}

void MasterService::GracefulUnmountSegmentAsync(const UUID& segment_id,
                                                const UUID& client_id,
                                                uint64_t grace_period_ms,
                                                VoidReply reply) {
    auto shared_reply = std::make_shared<VoidReply>(std::move(reply));
    SubmitCall(
        [this, segment_id, client_id, grace_period_ms, shared_reply] {
            (*shared_reply)(
                GracefulUnmountSegment(segment_id, client_id, grace_period_ms));
        },
        [shared_reply](ErrorCode error) {
            (*shared_reply)(tl::make_unexpected(error));
        });
}

void MasterService::UnmountLocalDiskSegmentAsync(const UUID& client_id,
                                                 VoidReply reply) {
    auto shared_reply = std::make_shared<VoidReply>(std::move(reply));
    SubmitCall(
        [this, client_id, shared_reply] {
            (*shared_reply)(UnmountLocalDiskSegment(client_id));
        },
        [shared_reply](ErrorCode error) {
            (*shared_reply)(tl::make_unexpected(error));
        });
}

namespace {
// The pattern of GetReplicaListByRegex and RemoveByRegex, or INVALID_PARAMS.
tl::expected<std::regex, ErrorCode> CompileKeyPattern(
    const std::string& regex_pattern) {
    try {
        return std::regex(regex_pattern, std::regex::ECMAScript);
    } catch (const std::regex_error& e) {
        LOG(ERROR) << "Invalid regex pattern: " << regex_pattern
                   << ", error: " << e.what();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
}
}  // namespace

void MasterService::GetReplicaListByRegexAsync(const std::string& regex_pattern,
                                               const TenantId& tenant_id,
                                               ReplicaListByRegexReply reply) {
    if (!SimpleHAServeAllowed()) {
        reply(tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return;
    }
    auto pattern = CompileKeyPattern(regex_pattern);
    if (!pattern) {
        reply(tl::make_unexpected(pattern.error()));
        return;
    }
    struct Scan {
        std::regex pattern;
        TenantId tenant;
        std::unordered_map<std::string, std::vector<Replica::Descriptor>>
            results;
        ReplicaListByRegexReply reply;
    };
    auto scan = std::make_shared<Scan>();
    scan->pattern = std::move(pattern.value());
    scan->tenant = ResolveRequestTenantId(tenant_id);
    scan->reply = std::move(reply);
    SubmitShardScan(
        [this, scan](size_t shard_index) {
            CollectReplicaListByRegexInShard(shard_index, scan->pattern,
                                             scan->tenant, scan->results);
        },
        [scan] { scan->reply(std::move(scan->results)); },
        [scan](ErrorCode error) { scan->reply(tl::make_unexpected(error)); });
}

void MasterService::RemoveByRegexAsync(const std::string& regex_pattern,
                                       const TenantId& tenant_id, bool force,
                                       CountReply reply) {
    if (!SimpleHAServeAllowed()) {
        reply(tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return;
    }
    assert(tenant_id.IsValid());
    auto pattern = CompileKeyPattern(regex_pattern);
    if (!pattern) {
        reply(tl::make_unexpected(pattern.error()));
        return;
    }
    struct Scan {
        std::string pattern_text;
        std::regex pattern;
        TenantId tenant;
        bool force{false};
        long removed_count{0};
        CountReply reply;
    };
    auto scan = std::make_shared<Scan>();
    scan->pattern_text = regex_pattern;
    scan->pattern = std::move(pattern.value());
    scan->tenant = ResolveRequestTenantId(tenant_id);
    scan->force = force;
    scan->reply = std::move(reply);
    SubmitShardScan(
        [this, scan](size_t shard_index) {
            scan->removed_count += RemoveByRegexInShard(
                shard_index, scan->pattern, scan->tenant, scan->force);
        },
        [scan] {
            VLOG(1) << "action=remove_by_regex, pattern=" << scan->pattern_text
                    << ", removed_count=" << scan->removed_count;
            scan->reply(scan->removed_count);
        },
        [scan](ErrorCode error) { scan->reply(tl::make_unexpected(error)); });
}

void MasterService::RemoveAllAsync(bool force, CountReply reply) {
    struct Scan {
        bool force{false};
        bool started{false};
        std::chrono::system_clock::time_point now;
        long removed_count{0};
        int64_t total_freed_size{0};
        CountReply reply;
    };
    auto scan = std::make_shared<Scan>();
    scan->force = force;
    scan->reply = std::move(reply);
    SubmitShardScan(
        [this, scan](size_t shard_index) {
            if (!scan->started) {
                // As RemoveAll: the clients clear their SSDs while the
                // metadata goes, once the removal has started.
                scan->started = true;
                scan->now = std::chrono::system_clock::now();
                local_ssd_manager_.RequestRemoveAll();
                ResetEcBucketManager();
            }
            RemoveAllInShard(shard_index, scan->force, scan->now,
                             scan->removed_count, scan->total_freed_size);
        },
        [scan] {
            VLOG(1) << "action=remove_all_objects"
                    << ", removed_count=" << scan->removed_count
                    << ", total_freed_size=" << scan->total_freed_size;
            scan->reply(scan->removed_count);
        },
        [scan](ErrorCode error) { scan->reply(tl::make_unexpected(error)); });
}

void MasterService::RemoveAllAsync(const TenantId& tenant_id, bool force,
                                   CountReply reply) {
    struct Scan {
        TenantId tenant;
        bool force{false};
        bool started{false};
        std::chrono::system_clock::time_point now;
        long removed_count{0};
        int64_t total_freed_size{0};
        std::unordered_set<UUID, boost::hash<UUID>> clients_with_disk_replicas;
        CountReply reply;
    };
    auto scan = std::make_shared<Scan>();
    scan->tenant = ResolveRequestTenantId(tenant_id);
    scan->force = force;
    scan->reply = std::move(reply);
    SubmitShardScan(
        [this, scan](size_t shard_index) {
            if (!scan->started) {
                scan->started = true;
                scan->now = std::chrono::system_clock::now();
            }
            RemoveTenantInShard(shard_index, scan->tenant, scan->force,
                                scan->now, scan->removed_count,
                                scan->total_freed_size,
                                scan->clients_with_disk_replicas);
        },
        [this, scan] {
            // As RemoveAll(tenant_id): only the clients holding this tenant's
            // disk replicas clear their SSDs.
            local_ssd_manager_.RequestRemoveAll(
                std::vector<UUID>(scan->clients_with_disk_replicas.begin(),
                                  scan->clients_with_disk_replicas.end()));
            if (!scan->clients_with_disk_replicas.empty()) {
                ResetEcBucketManager();
            }
            VLOG(1) << "action=remove_all_objects"
                    << ", tenant_id=" << scan->tenant.value()
                    << ", removed_count=" << scan->removed_count
                    << ", total_freed_size=" << scan->total_freed_size
                    << ", signaled_clients="
                    << scan->clients_with_disk_replicas.size();
            scan->reply(scan->removed_count);
        },
        [scan](ErrorCode error) { scan->reply(tl::make_unexpected(error)); });
}

bool MasterService::ProcessKeyedRequestSlice(KeyedRequest& request) {
    if (request.kind == KeyedRequest::Kind::kOffloadNotify) {
        request.notify_result = ProcessOffloadNotification(
            request.client_id, request.tasks, request.metadatas);
        return true;
    }
    if (request.kind == KeyedRequest::Kind::kCall) {
        request.call();
        return true;
    }
    if (request.kind == KeyedRequest::Kind::kShardScan) {
        // One shard per slice: about 0.1-0.5 s at 1.7e8 keys, as a shard of
        // an unmount cleanup. The snapshot lock is let go between slices, so
        // a remount waiting for it exclusively gets it.
        if (request.next_shard < kNumShards) {
            std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
            request.scan_shard(request.next_shard);
            ++request.next_shard;
        }
        return request.next_shard >= kNumShards;
    }
    const size_t begin = request.next_key;
    const size_t end =
        std::min(request.keys.size(), request.next_key + kKeyedEvictSlice);
    for (; request.next_key < end; ++request.next_key) {
        const std::string& key = request.keys[request.next_key];
        bool not_owned = false;
        std::optional<uint32_t> idle_s;
        auto result =
            EvictDiskReplicaImpl(request.client_id, key, request.tenant_id,
                                 request.replica_type, &not_owned, &idle_s);
        if (result) {
            ++request.removed;
            if (idle_s) {
                request.removed_idle_s.push_back(*idle_s);
            } else {
                ++request.removed_no_access_record;
            }
        } else if (result.error() == ErrorCode::OBJECT_NOT_FOUND) {
            ++(not_owned ? request.not_owned : request.not_found);
        } else if (request.failed++ == 0) {
            request.first_failure = result.error();
            request.first_failed_key = key;
        }
        request.evict_results[request.next_key] = std::move(result);
    }
    if (background_work_on_eviction_thread_) {
        keyed_evict_keys_pending_.fetch_sub(static_cast<int64_t>(end - begin),
                                            std::memory_order_relaxed);
    }
    return request.next_key == request.keys.size();
}

void MasterService::ReplyKeyedRequest(KeyedRequest& request) {
    const auto elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - request.enqueue_time)
            .count();
    auto& metrics = MasterMetricManager::instance();
    if (request.kind == KeyedRequest::Kind::kCall) {
        // The call answered.
        return;
    }
    if (request.kind == KeyedRequest::Kind::kShardScan) {
        request.scan_done();
        return;
    }
    if (request.kind == KeyedRequest::Kind::kOffloadNotify) {
        metrics.observe_offload_notify_request_latency_ms(elapsed_ms);
        if (request.notify_reply) {
            request.notify_reply(std::move(request.notify_result));
        }
        return;
    }
    metrics.inc_disk_evict_removed_keys(static_cast<int64_t>(request.removed));
    metrics.observe_disk_evicted_key_idle(
        request.removed_idle_s,
        static_cast<int64_t>(request.removed_no_access_record));
    metrics.inc_disk_evict_not_found_keys(
        static_cast<int64_t>(request.not_found));
    metrics.inc_disk_evict_not_owned_keys(
        static_cast<int64_t>(request.not_owned));
    metrics.inc_disk_evict_failed_keys(static_cast<int64_t>(request.failed));
    metrics.observe_disk_evict_request_latency_ms(elapsed_ms);
    // One line per request, instead of one or two per key.
    if (request.failed > 0) {
        LOG(WARNING) << "BatchEvictDiskReplica done, client_id="
                     << request.client_id << ", keys=" << request.keys.size()
                     << ", removed=" << request.removed
                     << ", not_found=" << request.not_found
                     << ", not_owned=" << request.not_owned
                     << ", failed=" << request.failed
                     << ", first_failure=" << toString(request.first_failure)
                     << " (key '" << request.first_failed_key
                     << "'), elapsed_ms=" << elapsed_ms;
    } else {
        LOG(INFO) << "BatchEvictDiskReplica done, client_id="
                  << request.client_id << ", keys=" << request.keys.size()
                  << ", removed=" << request.removed
                  << ", not_found=" << request.not_found
                  << ", not_owned=" << request.not_owned
                  << ", elapsed_ms=" << elapsed_ms;
    }
    if (request.evict_reply) {
        request.evict_reply(std::move(request.evict_results));
    }
}

void MasterService::RefuseKeyedRequest(KeyedRequest& request) {
    MasterMetricManager::instance().inc_keyed_requests_refused();
    const tl::expected<void, ErrorCode> unavailable =
        tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    if (request.kind == KeyedRequest::Kind::kCall ||
        request.kind == KeyedRequest::Kind::kShardScan) {
        if (request.refuse) {
            request.refuse(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        return;
    }
    if (request.kind == KeyedRequest::Kind::kOffloadNotify) {
        if (request.notify_reply) {
            request.notify_reply(unavailable);
        }
        return;
    }
    if (request.evict_reply) {
        request.evict_reply(std::vector<tl::expected<void, ErrorCode>>(
            request.keys.size(), unavailable));
    }
}

bool MasterService::KeyedRequestOutlivedItsTerm(
    const KeyedRequest& request) const {
    if (!simple_ha_local_checkpoint_) {
        return false;
    }
    const auto wal = LoadSimpleHAWal();
    return !wal || wal != request.wal.lock();
}

void MasterService::RunKeyedRequests(
    std::chrono::steady_clock::duration budget) {
    if (!HasKeyedRequests() ||
        keyed_refusing_.load(std::memory_order_acquire)) {
        return;
    }
    std::lock_guard<std::mutex> process_lock(keyed_process_mutex_);
    const auto start = std::chrono::steady_clock::now();
    const auto in_budget = [&] {
        return std::chrono::steady_clock::now() - start < budget &&
               SimpleHAServeAllowed() &&
               !keyed_refusing_.load(std::memory_order_relaxed);
    };
    size_t finished = 0;
    size_t refused = 0;
    size_t refused_late = 0;
    while (in_budget()) {
        if (keyed_turn_ >= keyed_active_.size()) {
            // A round is over. Requests queued meanwhile join the next one
            // at once, rather than after the next scan step.
            keyed_turn_ = 0;
            TakeQueuedKeyedRequestsLocked();
            refused_late += RefuseLateLargeEvictionsLocked();
        } else if (keyed_urgent_waiting_.load(std::memory_order_acquire) > 0) {
            TakeQueuedKeyedRequestsLocked(/*urgent_only=*/true);
        }
        if (keyed_active_.empty()) {
            break;
        }
        auto& request = *keyed_active_[keyed_turn_];
        const bool too_late =
            !request.started &&
            std::chrono::steady_clock::now() - request.enqueue_time >
                keyed_request_start_deadline_;
        // Out of the queue (and its count) before the answer: whoever waits
        // for the answer sees it gone.
        const auto take = [this] {
            KeyedRequestPtr taken = std::move(keyed_active_[keyed_turn_]);
            keyed_active_.erase(keyed_active_.begin() + keyed_turn_);
            keyed_requests_in_progress_.fetch_sub(1, std::memory_order_acq_rel);
            return taken;
        };
        if (too_late || KeyedRequestOutlivedItsTerm(request)) {
            if (request.kind == KeyedRequest::Kind::kDiskEvict) {
                keyed_evict_keys_pending_.fetch_sub(
                    static_cast<int64_t>(request.keys.size() -
                                         request.next_key),
                    std::memory_order_relaxed);
            }
            RefuseKeyedRequest(*take());
            ++refused;
            continue;
        }
        if (!IsSlicedRequest(request)) {
            // A registration, an eviction of one slice or a call: whole. The
            // time it takes is owed to the sliced request in progress.
            request.started = true;
            const auto slice_start = std::chrono::steady_clock::now();
            const size_t keys_before = request.next_key;
            ProcessKeyedRequestSlice(request);
            const auto spent = std::chrono::steady_clock::now() - slice_start;
            if (request.kind == KeyedRequest::Kind::kDiskEvict) {
                RecordEvictionCostLocked(request.next_key - keys_before, spent);
            }
            keyed_large_credit_ += spent;
            ReplyKeyedRequest(*take());
            ++finished;
            continue;
        }
        if (!IsFirstLargeEvictionLocked(keyed_turn_)) {
            // Waits for the sliced requests before it.
            ++keyed_turn_;
            continue;
        }
        if (!request.started) {
            // Checked again: the round may have gone on for a while since
            // RefuseLateLargeEvictionsLocked looked at it.
            const auto now = std::chrono::steady_clock::now();
            if (request.kind == KeyedRequest::Kind::kDiskEvict &&
                LargeEvictionWouldBeLate(request, now)) {
                RefuseLateLargeEviction(*take(), now);
                ++refused_late;
                continue;
            }
            request.started = true;
            keyed_large_credit_ = {};
        }
        // A slice, then more while the time the others took is not used up.
        bool done = false;
        do {
            const auto slice_start = std::chrono::steady_clock::now();
            const size_t keys_before = request.next_key;
            done = ProcessKeyedRequestSlice(request);
            const auto spent = std::chrono::steady_clock::now() - slice_start;
            if (request.kind == KeyedRequest::Kind::kDiskEvict) {
                RecordEvictionCostLocked(request.next_key - keys_before, spent);
            }
            keyed_large_credit_ -= spent;
        } while (!done &&
                 keyed_large_credit_ > std::chrono::steady_clock::duration{} &&
                 in_budget());
        if (done) {
            ReplyKeyedRequest(*take());
            ++finished;
            continue;
        }
        if (keyed_large_credit_ <= std::chrono::steady_clock::duration{}) {
            // Its share is used up: the others' turn. Nothing carries over.
            keyed_large_credit_ = {};
            ++keyed_turn_;
        }
        // Otherwise out of budget with time left: its turn goes on in the
        // next call.
    }
    if (finished + refused + refused_late > 0) {
        PublishKeyedRequestMetrics();
    }
    if (refused > 0) {
        LOG(WARNING) << "refused " << refused
                     << " request(s) of the eviction thread: not started "
                        "within their deadline, or their leader term ended";
    }
}

bool MasterService::IsFirstLargeEvictionLocked(size_t index) const {
    for (size_t i = 0; i < index; ++i) {
        if (IsSlicedRequest(*keyed_active_[i])) {
            return false;
        }
    }
    return true;
}

bool MasterService::LargeEvictionWouldBeLate(
    const KeyedRequest& request,
    std::chrono::steady_clock::time_point now) const {
    const auto waited = now - request.enqueue_time;
    const auto best =
        keyed_evict_cost_per_key_ * static_cast<int64_t>(request.keys.size());
    const auto worst = best * kKeyedLargeEvictWorstSlowdown;
    if (worst <= keyed_client_wait_) {
        return waited + worst > keyed_client_wait_;
    }
    if (best <= keyed_client_wait_) {
        return waited + best > keyed_client_wait_;
    }
    return false;
}

size_t MasterService::RefuseLateLargeEvictionsLocked() {
    const auto now = std::chrono::steady_clock::now();
    size_t refused = 0;
    for (auto it = keyed_active_.begin(); it != keyed_active_.end();) {
        auto& request = **it;
        if (request.started || !IsLargeEviction(request) ||
            !LargeEvictionWouldBeLate(request, now)) {
            ++it;
            continue;
        }
        KeyedRequestPtr taken = std::move(*it);
        it = keyed_active_.erase(it);
        keyed_requests_in_progress_.fetch_sub(1, std::memory_order_acq_rel);
        RefuseLateLargeEviction(*taken, now);
        ++refused;
    }
    return refused;
}

void MasterService::RefuseLateLargeEviction(
    KeyedRequest& request, std::chrono::steady_clock::time_point now) {
    const auto waited_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            now - request.enqueue_time)
            .count();
    LOG(WARNING) << "BatchEvictDiskReplica refused unstarted, client_id="
                 << request.client_id << ", keys=" << request.keys.size()
                 << ", waited_ms=" << waited_ms << ", estimated_us_per_key="
                 << std::chrono::duration_cast<std::chrono::microseconds>(
                        keyed_evict_cost_per_key_)
                        .count()
                 << ": it would not finish before the client gives up after "
                 << keyed_client_wait_.count()
                 << " ms; the client keeps its files and evicts again";
    keyed_evict_keys_pending_.fetch_sub(
        static_cast<int64_t>(request.keys.size()), std::memory_order_relaxed);
    RefuseKeyedRequest(request);
}

void MasterService::RecordEvictionCostLocked(
    size_t keys, std::chrono::steady_clock::duration spent) {
    // A few keys say more about the request's fixed costs than about a key.
    if (keys < kKeyedEvictCostMinKeys || keyed_evict_cost_fixed_for_testing_) {
        return;
    }
    const auto per_key =
        std::chrono::duration_cast<std::chrono::nanoseconds>(spent) /
        static_cast<int64_t>(keys);
    // A moving average over about the last eight slices.
    keyed_evict_cost_per_key_ += (per_key - keyed_evict_cost_per_key_) / 8;
}

void MasterService::RefuseStaleKeyedRequests() {
    if (!HasKeyedRequests()) {
        return;
    }
    std::lock_guard<std::mutex> process_lock(keyed_process_mutex_);
    TakeQueuedKeyedRequestsLocked();
    const auto now = std::chrono::steady_clock::now();
    size_t refused = 0;
    for (auto it = keyed_active_.begin(); it != keyed_active_.end();) {
        auto& request = **it;
        const bool too_late =
            !request.started &&
            now - request.enqueue_time > keyed_request_start_deadline_;
        if (!too_late && !KeyedRequestOutlivedItsTerm(request)) {
            ++it;
            continue;
        }
        if (request.kind == KeyedRequest::Kind::kDiskEvict) {
            keyed_evict_keys_pending_.fetch_sub(
                static_cast<int64_t>(request.keys.size() - request.next_key),
                std::memory_order_relaxed);
        }
        KeyedRequestPtr taken = std::move(*it);
        it = keyed_active_.erase(it);
        keyed_requests_in_progress_.fetch_sub(1, std::memory_order_acq_rel);
        RefuseKeyedRequest(*taken);
        ++refused;
    }
    keyed_turn_ = 0;
    if (refused == 0) {
        return;
    }
    PublishKeyedRequestMetrics();
    LOG(WARNING) << "refused " << refused
                 << " request(s) that carry their keys while not serving: "
                    "not started within their deadline, or their leader term "
                    "ended";
}

void MasterService::RefuseKeyedRequests() {
    {
        std::lock_guard<std::mutex> lock(keyed_queue_mutex_);
        keyed_accepting_ = false;
    }
    // Waits for the eviction thread to finish the slice it is processing;
    // it leaves the requests alone meanwhile, rather than taking the lock
    // again and again.
    keyed_refusing_.store(true, std::memory_order_release);
    size_t refused = 0;
    {
        std::lock_guard<std::mutex> process_lock(keyed_process_mutex_);
        TakeQueuedKeyedRequestsLocked();
        std::vector<KeyedRequestPtr> refused_requests;
        refused_requests.swap(keyed_active_);
        keyed_turn_ = 0;
        keyed_large_credit_ = {};
        keyed_evict_keys_pending_.store(0, std::memory_order_relaxed);
        refused = refused_requests.size();
        keyed_requests_in_progress_.fetch_sub(refused,
                                              std::memory_order_acq_rel);
        for (auto& request : refused_requests) {
            RefuseKeyedRequest(*request);
        }
    }
    keyed_refusing_.store(false, std::memory_order_release);
    if (refused == 0) {
        return;
    }
    PublishKeyedRequestMetrics();
    LOG(WARNING) << "refused " << refused
                 << " queued request(s) that carry their keys: the client "
                    "RPC listener stops";
}

void MasterService::PublishKeyedRequestMetrics() {
    auto& metrics = MasterMetricManager::instance();
    metrics.set_keyed_requests_pending(static_cast<int64_t>(
        keyed_requests_in_progress_.load(std::memory_order_relaxed)));
    metrics.set_disk_evict_queued_keys(
        keyed_evict_keys_pending_.load(std::memory_order_relaxed));
}

void MasterService::TakeQueuedKeyedRequestsLocked(bool urgent_only) {
    std::lock_guard<std::mutex> lock(keyed_queue_mutex_);
    if (!keyed_urgent_queue_.empty()) {
        const size_t at = std::min(keyed_turn_, keyed_active_.size());
        keyed_active_.insert(
            keyed_active_.begin() + static_cast<std::ptrdiff_t>(at),
            std::make_move_iterator(keyed_urgent_queue_.begin()),
            std::make_move_iterator(keyed_urgent_queue_.end()));
        keyed_urgent_queue_.clear();
        keyed_urgent_waiting_.store(0, std::memory_order_release);
    }
    if (urgent_only) {
        return;
    }
    for (auto& request : keyed_queue_) {
        keyed_active_.push_back(std::move(request));
    }
    keyed_queue_.clear();
}

void MasterService::SetScanUnitObserverForTesting(
    std::function<void()> observer) {
    std::lock_guard<std::mutex> lock(scan_unit_observer_mutex_);
    scan_unit_observer_ = std::move(observer);
    scan_unit_observer_set_.store(static_cast<bool>(scan_unit_observer_),
                                  std::memory_order_release);
}

void MasterService::NotifyScanUnitDone() {
    if (!scan_unit_observer_set_.load(std::memory_order_acquire)) {
        return;
    }
    std::function<void()> observer;
    {
        std::lock_guard<std::mutex> lock(scan_unit_observer_mutex_);
        observer = scan_unit_observer_;
    }
    if (observer) {
        observer();
    }
}

void MasterService::WakeEvictionThread() {
    {
        std::lock_guard<std::mutex> lock(eviction_wake_mutex_);
        eviction_wake_ = true;
    }
    eviction_wake_cv_.notify_one();
}

bool MasterService::EvictionThreadHasWork() const {
    if (HasKeyedRequests() &&
        !keyed_requests_paused_for_testing_.load(std::memory_order_relaxed)) {
        return true;
    }
    if (mem_evict_task_.active) {
        return true;
    }
    return unmount_cleanup_in_progress_.load(std::memory_order_acquire) > 0 &&
           !unmount_cleanup_paused_for_testing_.load(std::memory_order_relaxed);
}

tl::expected<CopyStartResponse, ErrorCode> MasterService::CopyStart(
    const UUID& client_id, const std::string& key, const TenantId& tenant_id,
    const std::string& src_segment,
    const std::vector<std::string>& tgt_segments,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto normalized_tenant_result = ResolveTenantIdForWrite(tenant_id);
    if (!normalized_tenant_result) {
        return tl::make_unexpected(normalized_tenant_result.error());
    }
    const ObjectIdentity object_id{std::move(normalized_tenant_result.value()),
                                   key};
    const bool dynamic_copy = dynamic_replication_lease_id != UUID{};
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    if (!dynamic_copy) {
        ScopedSegmentAccess segment_access =
            segment_manager_.getSegmentAccess();
        for (const auto& tgt_segment : tgt_segments) {
            if (!segment_access.ExistsSegmentName(tgt_segment)) {
                LOG(ERROR) << "key=" << key << ", tgt_segment=" << tgt_segment
                           << ", error=target_segment_not_found";
                return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
            }
            if (!segment_access.IsSegmentAllocatable(tgt_segment)) {
                LOG(ERROR) << "key=" << key << ", tgt_segment=" << tgt_segment
                           << ", error=target_segment_not_allocatable";
                return tl::make_unexpected(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            }
        }
    }
    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        LOG(ERROR) << "key=" << key << ", object not found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    if (accessor.HasReplicationTask()) {
        LOG(ERROR) << "key=" << key
                   << " already has an ongoing replication task";
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_REPLICATION_TASK);
    }

    auto& metadata = accessor.Get();
    auto& tenant_state = accessor.GetTenantState();

    size_t new_replica_count = 0;
    for (const auto& tgt_segment : tgt_segments) {
        if (metadata.GetReplicaBySegmentName(tgt_segment) == nullptr) {
            ++new_replica_count;
        }
    }

    auto pending_validation = ValidateDynamicReplicaPendingForCopyStart(
        tenant_state, key, dynamic_replication_lease_id, client_id, src_segment,
        DynamicReplicationVersionEpoch(metadata),
        dynamic_replication_version_epoch, tgt_segments);
    if (new_replica_count == 0 && dynamic_copy) {
        if (!pending_validation) {
            return tl::make_unexpected(pending_validation.error());
        }
        ClearDynamicReplicationStateForKey(tenant_state, key);
        return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
    }
    if (!pending_validation) {
        return tl::make_unexpected(pending_validation.error());
    }
    if (dynamic_copy) {
        ScopedSegmentAccess segment_access =
            segment_manager_.getSegmentAccess();
        for (const auto& tgt_segment : tgt_segments) {
            if (!segment_access.ExistsSegmentName(tgt_segment)) {
                ClearDynamicReplicationStateForKey(tenant_state, key);
                LOG(ERROR) << "key=" << key << ", tgt_segment=" << tgt_segment
                           << ", error=target_segment_not_found";
                return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
            }
            if (!segment_access.IsSegmentAllocatable(tgt_segment)) {
                ClearDynamicReplicationStateForKey(tenant_state, key);
                LOG(ERROR) << "key=" << key << ", tgt_segment=" << tgt_segment
                           << ", error=target_segment_not_allocatable";
                return tl::make_unexpected(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            }
        }
    }

    auto source = metadata.GetReplicaBySegmentName(src_segment);
    if (source == nullptr || !source->is_completed() ||
        source->has_invalid_mem_handle()) {
        LOG(ERROR) << "key=" << key << ", src_segment=" << src_segment
                   << ", replica not found or not valid";
        if (dynamic_copy) {
            ClearDynamicReplicationStateForKey(tenant_state, key);
        }
        return tl::make_unexpected(ErrorCode::REPLICA_NOT_FOUND);
    }

    const uint64_t pending_quota_charge =
        SaturatingMultiply(static_cast<uint64_t>(metadata.size),
                           static_cast<uint64_t>(new_replica_count));
    auto quota_result = ChargeTenantQuota(
        GetBoundTenantQuotaHandle(tenant_state), pending_quota_charge);
    if (!quota_result) {
        if (quota_result.error() == ErrorCode::TENANT_QUOTA_EXCEEDED) {
            MasterMetricManager::instance().inc_tenant_quota_reject(
                object_id.tenant_id.value(), "quota_exceeded");
        }
        if (dynamic_copy) {
            ClearDynamicReplicationStateForKey(tenant_state, key);
        }
        return tl::make_unexpected(quota_result.error());
    }
    auto refund_pending_quota = [&] {
        ReleaseTenantQuota(GetBoundTenantQuotaHandle(tenant_state),
                           pending_quota_charge);
    };

    std::vector<Replica> replicas;
    replicas.reserve(new_replica_count);
    std::vector<std::string> new_target_segments;
    new_target_segments.reserve(new_replica_count);
    {
        ScopedAllocatorAccess allocator_access =
            segment_manager_.getAllocatorAccess();
        const auto& allocator_manager = allocator_access.getAllocatorManager();

        for (auto& tgt_segment : tgt_segments) {
            if (metadata.GetReplicaBySegmentName(tgt_segment) != nullptr) {
                // Skip used segments.
                continue;
            }

            auto replica = allocation_strategy_->AllocateFrom(
                allocator_manager, metadata.size, tgt_segment);
            if (!replica.has_value()) {
                LOG(ERROR) << "key=" << key << ", tgt_segment=" << tgt_segment
                           << ", failed to allocate replica";
                refund_pending_quota();
                if (dynamic_copy) {
                    ClearDynamicReplicationStateForKey(tenant_state, key);
                }
                return tl::make_unexpected(replica.error());
            }
            replicas.push_back(std::move(*replica));
            new_target_segments.push_back(tgt_segment);
        }
    }

    CopyStartResponse response;
    response.targets.reserve(replicas.size());
    std::vector<ReplicaID> replica_ids;
    replica_ids.reserve(replicas.size());

    response.source = metadata.GetReplicaDescriptor(*source);
    for (const auto& replica : replicas) {
        replica_ids.push_back(replica.id());
        response.targets.emplace_back(replica.get_descriptor());
    }

    // Create replication task for tracking.
    auto task_insert = tenant_state.replication_tasks.emplace(
        std::piecewise_construct, std::forward_as_tuple(key),
        std::forward_as_tuple(client_id, std::chrono::system_clock::now(),
                              ReplicationTask::Type::COPY, source->id(),
                              std::move(replica_ids), pending_quota_charge,
                              dynamic_replication_lease_id,
                              dynamic_replication_version_epoch));
    if (!task_insert.second) {
        refund_pending_quota();
        if (dynamic_copy) {
            ClearDynamicReplicationStateForKey(tenant_state, key);
        }
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_REPLICATION_TASK);
    }

    RegisterDynamicReplicaStart(tenant_state, metadata, key, src_segment,
                                DynamicReplicationVersionEpoch(metadata),
                                new_target_segments,
                                task_insert.first->second.replica_ids);

    // Increase source refcnt to protect it from eviction.
    source->inc_refcnt();

    // Add replicas to the object.
    // DO NOT ACCESS source AFTER THIS !!!
    accessor.AddReplicas(std::move(replicas));

    return response;
}

tl::expected<void, ErrorCode> MasterService::CopyEnd(
    const UUID& client_id, const std::string& key, const TenantId& tenant_id,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        LOG(ERROR) << "key=" << key << ", error=object_not_found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    if (!accessor.HasReplicationTask()) {
        LOG(ERROR) << "key=" << key
                   << ", error=object has no ongoing replication task";
        return tl::make_unexpected(ErrorCode::OBJECT_NO_REPLICATION_TASK);
    }

    auto& task = accessor.GetReplicationTask();
    if (task.client_id != client_id) {
        LOG(ERROR) << "Illegal client " << client_id << " to CopyEnd key "
                   << key << ", was CopyStart-ed by " << task.client_id;
        return tl::make_unexpected(ErrorCode::ILLEGAL_CLIENT);
    }

    if (task.type != ReplicationTask::Type::COPY) {
        LOG(ERROR) << "Ongoing replication task type is MOVE instead of COPY";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (task.durable_cleanup_pending) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (task.dynamic_replication_lease_id != dynamic_replication_lease_id ||
        task.dynamic_replication_version_epoch !=
            dynamic_replication_version_epoch) {
        LOG(ERROR) << "key=" << key
                   << ", error=dynamic_replication_token_mismatch";
        return tl::make_unexpected(ErrorCode::INVALID_VERSION);
    }

    auto& metadata = accessor.Get();
    auto source_id = task.source_id;
    auto source = metadata.GetReplicaByID(source_id);
    if (source == nullptr || !source->is_completed() ||
        source->has_invalid_mem_handle()) {
        LOG(ERROR) << "key=" << key << ", source_id=" << source_id
                   << ", status=" << (source == nullptr ? "nullptr" : "invalid")
                   << ", copy source becomes invalid during data transfer";
        // Release the refcnt taken in CopyStart. The success path below does
        // this once the copy completes; this error path must do it too, or the
        // source replica stays pinned and can never be evicted.
        if (source != nullptr) {
            source->dec_refcnt();
        }
        // Discard target replicas and clear the replication task.
        EraseReplicasWithCacheTotalAccounting(
            key, metadata, [&task](const Replica& replica) {
                return std::find(task.replica_ids.begin(),
                                 task.replica_ids.end(),
                                 replica.id()) != task.replica_ids.end();
            });
        ReleaseTenantQuota(GetBoundTenantQuotaHandle(accessor.GetTenantState()),
                           task.pending_quota_charge_bytes);
        accessor.EraseReplicationTask();
        ClearDynamicReplicationStateForKey(accessor.GetTenantState(), key);
        if (!metadata.IsValid()) {
            // Remove the object if it does not have any replicas.
            accessor.Erase();
        }
        return tl::make_unexpected(ErrorCode::REPLICA_IS_GONE);
    }

    // First validate that all target replicas are still healthy. If any
    // replica is invalid we won't be able to mark it complete; this affects
    // the post-mutation descriptor list.
    bool all_complete = true;
    uint64_t completed_quota_charge = 0;
    std::vector<ReplicaID> commit_target_ids;
    std::vector<ReplicaID> failed_target_ids;
    commit_target_ids.reserve(task.replica_ids.size());
    for (const auto& replica_id : task.replica_ids) {
        auto replica = metadata.GetReplicaByID(replica_id);
        if (replica == nullptr || replica->has_invalid_mem_handle()) {
            LOG(WARNING)
                << "key=" << key << ", replica_id=" << replica_id
                << ", copy target becomes invalid during data transfer";
            all_complete = false;
            failed_target_ids.push_back(replica_id);
        } else {
            commit_target_ids.push_back(replica_id);
        }
    }

    std::optional<OrderedOpLogWriter::Reservation> batch_reservation;
    if (enable_ha_ && enable_oplog_) {
        auto reservation = ReserveBatchOpLogSlot();
        if (!reservation) {
            return tl::make_unexpected(reservation.error());
        }
        batch_reservation = std::move(reservation.value());
    }

    source->dec_refcnt();
    for (const auto& replica_id : commit_target_ids) {
        auto replica = metadata.GetReplicaByID(replica_id);
        if (replica != nullptr) {
            replica->mark_complete();
            completed_quota_charge = SaturatingAdd(
                completed_quota_charge, static_cast<uint64_t>(metadata.size));
        }
    }

    metadata.MarkDynamicReplicasComplete(commit_target_ids);
    metadata.ForgetDynamicReplicas(failed_target_ids);
    if (!failed_target_ids.empty()) {
        std::unordered_set<ReplicaID> failed_ids(failed_target_ids.begin(),
                                                 failed_target_ids.end());
        EraseReplicasWithCacheTotalAccounting(
            key, metadata, [&failed_ids](const Replica& replica) {
                return failed_ids.contains(replica.id());
            });
    }

    ClearDynamicReplicationStateForKey(accessor.GetTenantState(), key);

    if (enable_oplog_ && ordered_oplog_writer_) {
        std::vector<Replica::Descriptor> post;
        metadata.VisitReplicas(&Replica::fn_is_completed,
                               [&post, &metadata](const Replica& replica) {
                                   post.push_back(
                                       metadata.GetReplicaDescriptor(replica));
                               });
        auto payload =
            SerializeMetadataForOpLogFromReplicaDescriptors(metadata, post);
        if (batch_reservation) {
            auto persist_result = AppendReservedOpLogWithDurableFinalize(
                std::move(*batch_reservation), OpType::PUT_END,
                tenant_id.value(), key, payload, nullptr);
            if (!persist_result) {
                LOG(WARNING)
                    << "CopyEnd: PUT_END persist failed for key=" << key
                    << ", err=" << static_cast<int>(persist_result.error());
            }
        } else {
            auto persist_result = AppendOpLogVisibleBeforeDurable(
                OpType::PUT_END, tenant_id.value(), key, payload);
            if (!persist_result) {
                LOG(WARNING)
                    << "CopyEnd: PUT_END persist failed for key=" << key
                    << ", err=" << static_cast<int>(persist_result.error());
            }
        }
    }

    SyncCacheTotalAccounting(metadata);

    if (enable_multi_tenants_ &&
        (task.pending_quota_charge_bytes > 0 || completed_quota_charge > 0 ||
         metadata.QuotaLedgerIfPresent())) {
        auto settle_result = metadata.MutableQuotaLedger().SettleAdditional(
            GetBoundTenantQuotaHandle(accessor.GetTenantState()),
            task.pending_quota_charge_bytes, completed_quota_charge);
        if (!settle_result) {
            LogTenantQuotaLedgerError(settle_result, "settle_additional",
                                      object_id.tenant_id, key);
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }

    accessor.EraseReplicationTask();
    AppendSimpleHAObjectPostImage(tenant_id, key, metadata);

    return all_complete ? tl::expected<void, ErrorCode>()
                        : tl::make_unexpected(ErrorCode::REPLICA_IS_GONE);
}

tl::expected<void, ErrorCode> MasterService::CopyRevoke(
    const UUID& client_id, const std::string& key, const TenantId& tenant_id,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    MetadataAccessorRW accessor(this,
                                MakeObjectIdentityForRequest(key, tenant_id));
    if (!accessor.Exists()) {
        LOG(ERROR) << "key=" << key << ", error=object_not_found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    if (!accessor.HasReplicationTask()) {
        LOG(ERROR) << "key=" << key
                   << ", error=object has no ongoing replication task";
        return tl::make_unexpected(ErrorCode::OBJECT_NO_REPLICATION_TASK);
    }

    auto& task = accessor.GetReplicationTask();
    if (task.client_id != client_id) {
        LOG(ERROR) << "Illegal client " << client_id << " to CopyRevoke key "
                   << key << ", was CopyStart-ed by " << task.client_id;
        return tl::make_unexpected(ErrorCode::ILLEGAL_CLIENT);
    }

    if (task.type != ReplicationTask::Type::COPY) {
        LOG(ERROR) << "Ongoing replication task type is MOVE instead of COPY";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (task.durable_cleanup_pending) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (task.dynamic_replication_lease_id != dynamic_replication_lease_id ||
        task.dynamic_replication_version_epoch !=
            dynamic_replication_version_epoch) {
        LOG(ERROR) << "key=" << key
                   << ", error=dynamic_replication_token_mismatch";
        return tl::make_unexpected(ErrorCode::INVALID_VERSION);
    }

    auto& metadata = accessor.Get();
    const auto source_id = task.source_id;
    const auto replica_ids = task.replica_ids;
    auto source = metadata.GetReplicaByID(source_id);
    if (source == nullptr) {
        LOG(WARNING) << "key=" << key << ", source_id=" << source_id
                     << ", copy source not found during revoke";
    } else {
        // Decrement source reference count
        source->dec_refcnt();
    }

    // Erase all replica_ids
    for (const auto& replica_id : replica_ids) {
        EraseReplicasWithCacheTotalAccounting(
            key, metadata, [&replica_id](const Replica& replica) {
                return replica.id() == replica_id;
            });
    }

    ReleaseTenantQuota(GetBoundTenantQuotaHandle(accessor.GetTenantState()),
                       task.pending_quota_charge_bytes);
    accessor.EraseReplicationTask();
    ClearDynamicReplicationStateForKey(accessor.GetTenantState(), key);

    if (!metadata.IsValid()) {
        // Remove the object if it does not have any replicas.
        accessor.Erase();
    } else {
        AppendSimpleHAObjectPostImage(tenant_id, key, metadata);
    }

    return {};
}

tl::expected<MoveStartResponse, ErrorCode> MasterService::MoveStart(
    const UUID& client_id, const std::string& key, const TenantId& tenant_id,
    const std::string& src_segment, const std::string& tgt_segment) {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    if (src_segment == tgt_segment) {
        LOG(ERROR) << "key=" << key << ", move_tgt=" << tgt_segment
                   << " cannot be the same as move_src=" << src_segment;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    {
        ScopedSegmentAccess segment_access =
            segment_manager_.getSegmentAccess();
        if (!segment_access.ExistsSegmentName(tgt_segment)) {
            LOG(ERROR) << "key=" << key << ", tgt_segment=" << tgt_segment
                       << ", error=target_segment_not_found";
            return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
        }
        if (!segment_access.IsSegmentAllocatable(tgt_segment)) {
            LOG(ERROR) << "key=" << key << ", tgt_segment=" << tgt_segment
                       << ", error=target_segment_not_allocatable";
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
    }

    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        LOG(ERROR) << "key=" << key << ", object not found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    if (accessor.HasReplicationTask()) {
        LOG(ERROR) << "key=" << key
                   << " already has an ongoing replication task";
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_REPLICATION_TASK);
    }

    auto& metadata = accessor.Get();
    auto& tenant_state = accessor.GetTenantState();
    auto source = metadata.GetReplicaBySegmentName(src_segment);
    if (source == nullptr || !source->is_completed() ||
        source->has_invalid_mem_handle()) {
        LOG(ERROR) << "key=" << key << ", src_segment=" << src_segment
                   << ", replica not found or not completed";
        return tl::make_unexpected(ErrorCode::REPLICA_NOT_FOUND);
    }

    std::vector<Replica> replicas;
    if (metadata.GetReplicaBySegmentName(tgt_segment) == nullptr) {
        const uint64_t pending_quota_charge =
            SaturatingMultiply(static_cast<uint64_t>(metadata.size), 1);
        auto quota_result = ChargeTenantQuota(
            GetBoundTenantQuotaHandle(tenant_state), pending_quota_charge);
        if (!quota_result) {
            if (quota_result.error() == ErrorCode::TENANT_QUOTA_EXCEEDED) {
                MasterMetricManager::instance().inc_tenant_quota_reject(
                    object_id.tenant_id.value(), "quota_exceeded");
            }
            return tl::make_unexpected(quota_result.error());
        }
        auto refund_pending_quota = [&] {
            ReleaseTenantQuota(GetBoundTenantQuotaHandle(tenant_state),
                               pending_quota_charge);
        };

        ScopedAllocatorAccess allocator_access =
            segment_manager_.getAllocatorAccess();
        const auto& allocator_manager = allocator_access.getAllocatorManager();

        auto replica = allocation_strategy_->AllocateFrom(
            allocator_manager, metadata.size, tgt_segment);
        if (!replica.has_value()) {
            LOG(ERROR) << "key=" << key << ", tgt_segment=" << tgt_segment
                       << ", failed to allocate replica";
            refund_pending_quota();
            return tl::make_unexpected(replica.error());
        }
        replicas.push_back(std::move(*replica));
    } else {
        auto quota_result =
            ChargeTenantQuota(GetBoundTenantQuotaHandle(tenant_state), 0);
        if (!quota_result) {
            return tl::make_unexpected(quota_result.error());
        }
    }

    const uint64_t pending_quota_charge =
        replicas.empty()
            ? 0
            : SaturatingMultiply(static_cast<uint64_t>(metadata.size), 1);

    MoveStartResponse response;
    std::vector<ReplicaID> replica_ids;

    response.source = metadata.GetReplicaDescriptor(*source);
    if (!replicas.empty()) {
        replica_ids.push_back(replicas[0].id());
        response.target = replicas[0].get_descriptor();
    } else {
        response.target = std::nullopt;
    }

    // Create replication task for tracking.
    auto task_insert = tenant_state.replication_tasks.emplace(
        std::piecewise_construct, std::forward_as_tuple(key),
        std::forward_as_tuple(client_id, std::chrono::system_clock::now(),
                              ReplicationTask::Type::MOVE, source->id(),
                              std::move(replica_ids), pending_quota_charge,
                              UUID{}, 0));
    if (!task_insert.second) {
        ReleaseTenantQuota(GetBoundTenantQuotaHandle(tenant_state),
                           pending_quota_charge);
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_REPLICATION_TASK);
    }

    // Increase source refcnt to protect it from eviction.
    source->inc_refcnt();

    // Add replicas to the object.
    // DO NOT ACCESS source AFTER THIS !!!
    accessor.AddReplicas(std::move(replicas));

    return response;
}

tl::expected<void, ErrorCode> MasterService::MoveEnd(
    const UUID& client_id, const std::string& key, const TenantId& tenant_id) {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        LOG(ERROR) << "key=" << key << ", error=object_not_found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    if (!accessor.HasReplicationTask()) {
        LOG(ERROR) << "key=" << key
                   << ", error=object has no ongoing replication task";
        return tl::make_unexpected(ErrorCode::OBJECT_NO_REPLICATION_TASK);
    }

    auto& task = accessor.GetReplicationTask();
    if (task.client_id != client_id) {
        LOG(ERROR) << "Illegal client " << client_id << " to MoveEnd key "
                   << key << ", was MoveStart-ed by " << task.client_id;
        return tl::make_unexpected(ErrorCode::ILLEGAL_CLIENT);
    }

    if (task.type != ReplicationTask::Type::MOVE) {
        LOG(ERROR) << "Ongoing replication task type is COPY instead of MOVE";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto& metadata = accessor.Get();
    auto source_id = task.source_id;
    auto source = metadata.GetReplicaByID(source_id);
    if (source == nullptr || !source->is_completed() ||
        source->has_invalid_mem_handle()) {
        LOG(ERROR) << "key=" << key << ", source_id=" << source_id
                   << ", status=" << (source == nullptr ? "nullptr" : "invalid")
                   << ", move source becomes invalid during data transfer";
        // Release the refcnt taken in MoveStart. The success path below does
        // this once the move completes; this error path must do it too, or the
        // source replica stays pinned and can never be evicted.
        if (source != nullptr) {
            source->dec_refcnt();
        }
        // Discard target replica and clear the replication task.
        EraseReplicasWithCacheTotalAccounting(
            key, metadata, [&task](const Replica& replica) {
                return std::find(task.replica_ids.begin(),
                                 task.replica_ids.end(),
                                 replica.id()) != task.replica_ids.end();
            });
        ReleaseTenantQuota(GetBoundTenantQuotaHandle(accessor.GetTenantState()),
                           task.pending_quota_charge_bytes);
        accessor.EraseReplicationTask();
        if (!metadata.IsValid()) {
            // Remove the object if it does not have any replicas.
            accessor.Erase();
        } else {
            AppendSimpleHAObjectPostImage(tenant_id, key, metadata);
        }
        return tl::make_unexpected(ErrorCode::REPLICA_IS_GONE);
    }

    // Validate the target replica before any mutation. Source dec_refcnt
    // and target mark_complete are deferred until after persist.
    bool has_target = !task.replica_ids.empty();
    ReplicaID target_id = has_target ? task.replica_ids[0] : ReplicaID{};
    if (has_target) {
        auto replica = metadata.GetReplicaByID(target_id);
        if (replica == nullptr || replica->has_invalid_mem_handle()) {
            LOG(WARNING)
                << "key=" << key << ", replica_id=" << target_id
                << ", move target becomes invalid during data transfer";
            // Release the refcnt taken in MoveStart. The success path below
            // does this once the move completes; this error path must do it
            // too, or the source replica stays pinned.
            source->dec_refcnt();
            // Discard target replica and clear the replication task.
            EraseReplicasWithCacheTotalAccounting(
                key, metadata, [&task](const Replica& replica) {
                    return std::find(task.replica_ids.begin(),
                                     task.replica_ids.end(),
                                     replica.id()) != task.replica_ids.end();
                });
            ReleaseTenantQuota(
                GetBoundTenantQuotaHandle(accessor.GetTenantState()),
                task.pending_quota_charge_bytes);
            accessor.EraseReplicationTask();
            if (!metadata.IsValid()) {
                accessor.Erase();
            } else {
                AppendSimpleHAObjectPostImage(tenant_id, key, metadata);
            }
            return tl::make_unexpected(ErrorCode::REPLICA_IS_GONE);
        }
    }

    if (enable_oplog_ && ordered_oplog_writer_) {
        // Build post-mutation descriptors:
        //   - existing COMPLETE replicas, except the source (about to be
        //   popped)
        //   - target (if any) flipped to COMPLETE
        std::vector<Replica::Descriptor> post;
        for (const auto& rep : metadata.GetAllReplicas()) {
            if (rep.id() == source_id) continue;
            if (rep.status() == ReplicaStatus::COMPLETE) {
                post.push_back(metadata.GetReplicaDescriptor(rep));
                continue;
            }
            if (has_target && rep.id() == target_id) {
                Replica::Descriptor desc = metadata.GetReplicaDescriptor(rep);
                desc.status = ReplicaStatus::COMPLETE;
                post.push_back(std::move(desc));
            }
        }

        tl::expected<OpLogEntry, ErrorCode> persist_result;
        if (enable_oplog_) {
            auto reservation = ReserveBatchOpLogSlot();
            if (!reservation) {
                return tl::make_unexpected(reservation.error());
            }
            source->mark_removed();
            persist_result = AppendReservedOpLogWithDurableFinalize(
                std::move(reservation.value()), OpType::PUT_END,
                object_id.tenant_id.value(), key,
                SerializeMetadataForOpLogFromReplicaDescriptors(metadata, post),
                [this, removed_ids = std::vector<ReplicaID>{source_id}](
                    const OpLogEntry& durable_entry) {
                    FinalizeRemovedReplicasAfterDurable(
                        durable_entry, removed_ids, QuotaEraseMode::kFull);
                });
        } else {
            persist_result = AppendOpLogWithDurableFinalize(
                OpType::PUT_END, object_id.tenant_id.value(), key,
                SerializeMetadataForOpLogFromReplicaDescriptors(metadata, post),
                nullptr);
        }
        if (!persist_result) {
            return tl::make_unexpected(persist_result.error());
        }
    }

    // Persist OK — apply local commit.
    source->dec_refcnt();
    if (has_target) {
        auto replica = metadata.GetReplicaByID(target_id);
        if (replica != nullptr) {
            replica->mark_complete();
        }
    }
    const uint64_t move_actual_bytes =
        has_target ? static_cast<uint64_t>(metadata.size) : 0;
    if (enable_multi_tenants_ &&
        (task.pending_quota_charge_bytes > 0 || move_actual_bytes > 0 ||
         metadata.QuotaLedgerIfPresent())) {
        auto settle_result = metadata.MutableQuotaLedger().SettleAdditional(
            GetBoundTenantQuotaHandle(accessor.GetTenantState()),
            task.pending_quota_charge_bytes, move_actual_bytes);
        if (!settle_result) {
            LogTenantQuotaLedgerError(settle_result, "settle_additional",
                                      object_id.tenant_id, key);
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }

    if (!(enable_ha_ && enable_oplog_)) {
        // Remove the source replica and release its space later.
        auto source_replica = PopReplicasWithCacheTotalAccounting(
            metadata, [&source_id](const Replica& replica) {
                return replica.id() == source_id;
            });
        if (!source_replica.empty()) {
            FreeDfsReplicas(key, source_replica);
            if (enable_multi_tenants_) {
                auto release_result =
                    metadata.MutableQuotaLedger().ReleaseCommitted(
                        GetBoundTenantQuotaHandle(accessor.GetTenantState()),
                        static_cast<uint64_t>(metadata.size));
                if (!release_result) {
                    LogTenantQuotaLedgerError(release_result,
                                              "release_committed",
                                              object_id.tenant_id, key);
                    return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
                }
            }
            std::lock_guard lock(discarded_replicas_mutex_);
            discarded_replicas_.emplace_back(
                std::move(source_replica),
                std::chrono::system_clock::now() +
                    put_start_release_timeout_sec_,
                metadata.size);
        }
    }

    accessor.EraseReplicationTask();
    AppendSimpleHAObjectPostImage(tenant_id, key, metadata);

    return {};
}

tl::expected<void, ErrorCode> MasterService::MoveRevoke(
    const UUID& client_id, const std::string& key, const TenantId& tenant_id) {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    MetadataAccessorRW accessor(this,
                                MakeObjectIdentityForRequest(key, tenant_id));
    if (!accessor.Exists()) {
        LOG(ERROR) << "key=" << key << ", error=object_not_found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    if (!accessor.HasReplicationTask()) {
        LOG(ERROR) << "key=" << key
                   << ", error=object has no ongoing replication task";
        return tl::make_unexpected(ErrorCode::OBJECT_NO_REPLICATION_TASK);
    }

    auto& task = accessor.GetReplicationTask();
    if (task.client_id != client_id) {
        LOG(ERROR) << "Illegal client " << client_id << " to MoveRevoke key "
                   << key << ", was MoveStart-ed by " << task.client_id;
        return tl::make_unexpected(ErrorCode::ILLEGAL_CLIENT);
    }

    if (task.type != ReplicationTask::Type::MOVE) {
        LOG(ERROR) << "Ongoing replication task type is COPY instead of MOVE";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto& metadata = accessor.Get();
    auto source_id = task.source_id;
    auto source = metadata.GetReplicaByID(source_id);
    if (source == nullptr) {
        LOG(WARNING) << "key=" << key << ", source_id=" << source_id
                     << ", move source not found during revoke";
    } else {
        // Decrement source reference count
        source->dec_refcnt();
    }

    // Erase all replica_ids (in MOVE operation, there should be at most one)
    for (const auto& replica_id : task.replica_ids) {
        EraseReplicasWithCacheTotalAccounting(
            key, metadata, [&replica_id](const Replica& replica) {
                return replica.id() == replica_id;
            });
    }

    ReleaseTenantQuota(GetBoundTenantQuotaHandle(accessor.GetTenantState()),
                       task.pending_quota_charge_bytes);
    accessor.EraseReplicationTask();

    if (!metadata.IsValid()) {
        // Remove the object if it does not have any replicas.
        accessor.Erase();
    } else {
        AppendSimpleHAObjectPostImage(tenant_id, key, metadata);
    }

    return {};
}

auto MasterService::Remove(const std::string& key, const TenantId& tenant_id,
                           bool force) -> tl::expected<void, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        VLOG(1) << "key=" << key << ", error=object_not_found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    auto& metadata = accessor.Get();

    if (!force && !IsObjectLeaseExpired(metadata)) {
        VLOG(1) << "key=" << key << ", error=object_has_lease";
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_LEASE);
    }

    /**
     * The reason the force operation here does not bypass the replica
     * check is that put operations (which could also be copy or move)
     * and remove operations might be happening concurrently, making it
     * extremely dangerous to perform a direct removal at this point.
     */
    if (!metadata.AllReplicas(&Replica::fn_is_completed)) {
        LOG(ERROR) << "key=" << key << ", error=replica_not_ready";
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }

    if (accessor.HasReplicationTask()) {
        LOG(ERROR) << "key=" << key << ", error=object_has_replication_task";
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_REPLICATION_TASK);
    }

    if (enable_ha_) {
        if (enable_oplog_) {
            auto reservation = ReserveBatchOpLogSlot();
            if (!reservation) {
                return tl::make_unexpected(reservation.error());
            }
            std::vector<ReplicaID> removed_ids;
            metadata.VisitReplicas(&Replica::fn_is_completed,
                                   [&removed_ids](Replica& replica) {
                                       removed_ids.push_back(replica.id());
                                       replica.mark_removed();
                                   });
            auto persist_result = AppendReservedOpLogWithDurableFinalize(
                std::move(reservation.value()), OpType::REMOVE,
                object_id.tenant_id.value(), key, {},
                [this, removed_ids = std::move(removed_ids)](
                    const OpLogEntry& durable_entry) {
                    FinalizeRemovedReplicasAfterDurable(
                        durable_entry, removed_ids, QuotaEraseMode::kFull);
                });
            if (!persist_result) {
                return tl::make_unexpected(persist_result.error());
            }
            return {};
        }
    }
    PublishKvRemoved(key, metadata, object_id.tenant_id);
    accessor.Erase();
    return {};
}

auto MasterService::RemoveByRegex(const std::string& regex_pattern,
                                  const TenantId& tenant_id, bool force)
    -> tl::expected<long, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    assert(tenant_id.IsValid());
    std::regex pattern;

    try {
        pattern = std::regex(regex_pattern, std::regex::ECMAScript);
    } catch (const std::regex_error& e) {
        LOG(ERROR) << "Invalid regex pattern: " << regex_pattern
                   << ", error: " << e.what();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    const TenantId& normalized_tenant = ResolveRequestTenantId(tenant_id);
    long removed_count = 0;
    for (size_t i = 0; i < kNumShards; ++i) {
        removed_count +=
            RemoveByRegexInShard(i, pattern, normalized_tenant, force);
    }

    VLOG(1) << "action=remove_by_regex, pattern=" << regex_pattern
            << ", removed_count=" << removed_count;
    return removed_count;
}

long MasterService::RemoveByRegexInShard(size_t shard_index,
                                         const std::regex& pattern,
                                         const TenantId& normalized_tenant,
                                         bool force) {
    long removed_count = 0;
    MetadataShardAccessorRW shard(this, shard_index);
    auto tenant_it = shard->tenants.find(normalized_tenant);
    if (tenant_it == shard->tenants.end()) {
        return 0;
    }
    auto& tenant_state = tenant_it->second;

    for (auto it = tenant_state.metadata.begin();
         it != tenant_state.metadata.end();) {
        if (std::regex_search(it->first, pattern)) {
            if (!force && !IsObjectLeaseExpired(it->second)) {
                VLOG(1) << "key=" << it->first
                        << " matched by regex, but has lease. Skipping "
                        << "removal.";
                ++it;
                continue;
            }
            /**
             * The reason the force operation here does not bypass the
             * replica check is that put operations (which could also be
             * copy or move) and remove operations might be happening
             * concurrently, making it extremely dangerous to perform a
             * direct removal at this point.
             */
            if (!it->second.AllReplicas(&Replica::fn_is_completed)) {
                LOG(WARNING) << "key=" << it->first
                             << " matched by regex, but not all replicas "
                                "are complete. Skipping removal.";
                ++it;
                continue;
            }
            if (tenant_state.replication_tasks.contains(it->first)) {
                LOG(WARNING) << "key=" << it->first
                             << ", matched by regex, but has replication "
                                "task. Skipping removal.";
                ++it;
                continue;
            }

            VLOG(1) << "key=" << it->first << " matched by regex. Removing.";
            if (enable_ha_) {
                if (enable_oplog_) {
                    auto reservation = ReserveBatchOpLogSlot();
                    if (!reservation) {
                        ++it;
                        continue;
                    }
                    std::vector<ReplicaID> removed_ids;
                    it->second.VisitReplicas(
                        &Replica::fn_is_completed,
                        [&removed_ids](Replica& replica) {
                            removed_ids.push_back(replica.id());
                            replica.mark_removed();
                        });
                    auto persist_result =
                        AppendReservedOpLogWithDurableFinalize(
                            std::move(reservation.value()), OpType::REMOVE,
                            normalized_tenant.value(), it->first, {},
                            [this, removed_ids = std::move(removed_ids)](
                                const OpLogEntry& durable_entry) {
                                FinalizeRemovedReplicasAfterDurable(
                                    durable_entry, removed_ids,
                                    QuotaEraseMode::kFull);
                            });
                    if (!persist_result) {
                        ++it;
                        continue;
                    }
                    ++it;
                    removed_count++;
                    continue;
                }
            }
            it = EraseMetadata(tenant_state, it, normalized_tenant,
                               QuotaEraseMode::kFull, &shard);
            removed_count++;
        } else {
            ++it;
        }
    }
    if (tenant_state.Empty()) {
        shard->tenants.erase(tenant_it);
    }
    return removed_count;
}

long MasterService::RemoveAll(bool force) {
    if (!SimpleHAServeAllowed()) {
        LOG(WARNING) << "simple_ha: rejecting write in non-serving state";
        return 0;
    }
    long removed_count = 0;
    int64_t total_freed_size = 0;
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    auto now = std::chrono::system_clock::now();

    // Since RemoveAll clears everything, signal ALL clients with a
    // LocalSSD clients to physically clear their SSD immediately.
    // This lets client cleanup overlap with master metadata deletion.
    local_ssd_manager_.RequestRemoveAll();
    ResetEcBucketManager();

    // Delete metadata — runs concurrently with client SSD cleanup.
    for (size_t i = 0; i < kNumShards; i++) {
        RemoveAllInShard(i, force, now, removed_count, total_freed_size);
    }

    VLOG(1) << "action=remove_all_objects"
            << ", removed_count=" << removed_count
            << ", total_freed_size=" << total_freed_size;
    return removed_count;
}

void MasterService::RemoveAllInShard(size_t shard_index, bool force,
                                     std::chrono::system_clock::time_point now,
                                     long& removed_count,
                                     int64_t& total_freed_size) {
    MetadataShardAccessorRW shard(this, shard_index);
    for (auto tenant_it = shard->tenants.begin();
         tenant_it != shard->tenants.end();) {
        auto& tenant_state = tenant_it->second;
        auto it = tenant_state.metadata.begin();
        while (it != tenant_state.metadata.end()) {
            if ((force || IsObjectLeaseExpired(it->second, now)) &&
                it->second.AllReplicas(&Replica::fn_is_completed) &&
                !tenant_state.replication_tasks.contains(it->first)) {
                auto mem_rep_count =
                    it->second.CountReplicas(&Replica::fn_is_memory_replica);

                if (enable_ha_) {
                    if (enable_oplog_) {
                        auto reservation = ReserveBatchOpLogSlot();
                        if (!reservation) {
                            ++it;
                            continue;
                        }
                        std::vector<ReplicaID> removed_ids;
                        it->second.VisitReplicas(
                            &Replica::fn_is_completed,
                            [&removed_ids](Replica& replica) {
                                removed_ids.push_back(replica.id());
                                replica.mark_removed();
                            });
                        auto persist_result =
                            AppendReservedOpLogWithDurableFinalize(
                                std::move(reservation.value()), OpType::REMOVE,
                                tenant_it->first.value(), it->first, {},
                                [this, removed_ids = std::move(removed_ids)](
                                    const OpLogEntry& durable_entry) {
                                    FinalizeRemovedReplicasAfterDurable(
                                        durable_entry, removed_ids,
                                        QuotaEraseMode::kFull);
                                });
                        if (!persist_result) {
                            ++it;
                            continue;
                        }
                        total_freed_size += it->second.size * mem_rep_count;
                        ++it;
                        removed_count++;
                        continue;
                    }
                }

                total_freed_size += it->second.size * mem_rep_count;
                ErasePromotionTaskIfPresent(tenant_state, it->first);
                it = EraseMetadata(tenant_state, it, tenant_it->first,
                                   QuotaEraseMode::kFull, &shard);
                removed_count++;
            } else {
                ++it;
            }
        }
        if (tenant_state.Empty()) {
            tenant_it = shard->tenants.erase(tenant_it);
        } else {
            ++tenant_it;
        }
    }
}

long MasterService::RemoveAll(const TenantId& tenant_id, bool force) {
    if (!SimpleHAServeAllowed()) {
        LOG(WARNING) << "simple_ha: rejecting write in non-serving state";
        return 0;
    }
    long removed_count = 0;
    int64_t total_freed_size = 0;
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    auto now = std::chrono::system_clock::now();
    const TenantId& normalized_tenant = ResolveRequestTenantId(tenant_id);

    // For the tenant-scoped overload, only signal clients that own LOCAL_DISK
    // replicas of THIS tenant — clearing all clients would cross-delete other
    // tenants' SSD data.
    std::unordered_set<UUID, boost::hash<UUID>> clients_with_disk_replicas;

    for (size_t i = 0; i < kNumShards; i++) {
        RemoveTenantInShard(i, normalized_tenant, force, now, removed_count,
                            total_freed_size, clients_with_disk_replicas);
    }

    local_ssd_manager_.RequestRemoveAll(std::vector<UUID>(
        clients_with_disk_replicas.begin(), clients_with_disk_replicas.end()));
    if (!clients_with_disk_replicas.empty()) {
        // Those clients clear their whole disks.
        ResetEcBucketManager();
    }

    VLOG(1) << "action=remove_all_objects"
            << ", tenant_id=" << normalized_tenant.value()
            << ", removed_count=" << removed_count
            << ", total_freed_size=" << total_freed_size
            << ", signaled_clients=" << clients_with_disk_replicas.size();
    return removed_count;
}

void MasterService::RemoveTenantInShard(
    size_t shard_index, const TenantId& normalized_tenant, bool force,
    std::chrono::system_clock::time_point now, long& removed_count,
    int64_t& total_freed_size,
    std::unordered_set<UUID, boost::hash<UUID>>& clients_with_disk_replicas) {
    MetadataShardAccessorRW shard(this, shard_index);
    auto tenant_it = shard->tenants.find(normalized_tenant);
    if (tenant_it == shard->tenants.end()) {
        return;
    }
    auto& tenant_state = tenant_it->second;
    auto it = tenant_state.metadata.begin();
    while (it != tenant_state.metadata.end()) {
        if ((force || IsObjectLeaseExpired(it->second, now)) &&
            it->second.AllReplicas(&Replica::fn_is_completed) &&
            !tenant_state.replication_tasks.contains(it->first)) {
            it->second.VisitReplicas(
                &Replica::fn_is_local_disk_replica,
                [&clients_with_disk_replicas](const Replica& replica) {
                    auto cid = replica.get_local_disk_client_id();
                    if (cid) {
                        clients_with_disk_replicas.insert(*cid);
                    }
                });
            auto mem_rep_count =
                it->second.CountReplicas(&Replica::fn_is_memory_replica);
            if (enable_ha_) {
                if (enable_oplog_) {
                    auto reservation = ReserveBatchOpLogSlot();
                    if (!reservation) {
                        ++it;
                        continue;
                    }
                    std::vector<ReplicaID> removed_ids;
                    it->second.VisitReplicas(
                        &Replica::fn_is_completed,
                        [&removed_ids](Replica& replica) {
                            removed_ids.push_back(replica.id());
                            replica.mark_removed();
                        });
                    auto persist_result =
                        AppendReservedOpLogWithDurableFinalize(
                            std::move(reservation.value()), OpType::REMOVE,
                            normalized_tenant.value(), it->first, {},
                            [this, removed_ids = std::move(removed_ids)](
                                const OpLogEntry& durable_entry) {
                                FinalizeRemovedReplicasAfterDurable(
                                    durable_entry, removed_ids,
                                    QuotaEraseMode::kFull);
                            });
                    if (!persist_result) {
                        ++it;
                        continue;
                    }
                    total_freed_size += it->second.size * mem_rep_count;
                    ++it;
                    removed_count++;
                    continue;
                }
            }
            total_freed_size += it->second.size * mem_rep_count;
            ErasePromotionTaskIfPresent(tenant_state, it->first);
            it = EraseMetadata(tenant_state, it, normalized_tenant,
                               QuotaEraseMode::kFull, &shard);
            removed_count++;
        } else {
            ++it;
        }
    }
    if (tenant_state.Empty()) {
        shard->tenants.erase(tenant_it);
    }
}

auto MasterService::BatchRemove(const std::vector<std::string>& keys,
                                const TenantId& tenant_id, bool force)
    -> std::vector<tl::expected<void, ErrorCode>> {
    if (!SimpleHAServeAllowed()) {
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(),
            tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
    }
    std::vector<tl::expected<void, ErrorCode>> results(keys.size());
    const TenantId& normalized_tenant = ResolveRequestTenantId(tenant_id);

    // Group keys by shard to reduce lock contention
    std::unordered_map<size_t,
                       std::vector<std::pair<size_t, const std::string*>>>
        keys_by_shard;
    keys_by_shard.reserve(
        std::min(keys.size(), static_cast<size_t>(kNumShards)));

    for (size_t i = 0; i < keys.size(); ++i) {
        size_t shard_idx = getMetadataShardIndex(normalized_tenant, keys[i]);
        keys_by_shard[shard_idx].emplace_back(i, &keys[i]);
    }

    std::shared_lock<std::shared_mutex> client_lock(client_mutex_);
    std::shared_lock<std::shared_mutex> snapshot_lock(snapshot_mutex_);
    auto alive_clients = ok_client_;
    client_lock.unlock();

    // Process each shard once, acquiring lock per shard
    for (auto& [shard_idx, key_group] : keys_by_shard) {
        MetadataShardAccessorRW shard(this, shard_idx);
        auto now = std::chrono::system_clock::now();

        for (const auto& [original_idx, key_ptr] : key_group) {
            const std::string& key = *key_ptr;
            auto tenant_it = shard->tenants.find(normalized_tenant);
            if (tenant_it == shard->tenants.end()) {
                VLOG(1) << "key=" << key << ", error=object_not_found";
                results[original_idx] =
                    tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                continue;
            }
            auto& tenant_state = tenant_it->second;
            auto it = tenant_state.metadata.find(key);

            if (it == tenant_state.metadata.end()) {
                VLOG(1) << "key=" << key << ", error=object_not_found";
                results[original_idx] =
                    tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                continue;
            }

            // Clean up stale replica handles (consistent with single Remove).
            auto cleanup_plan =
                BuildStaleHandleCleanupPlan(it->second, alive_clients);
            if (!cleanup_plan.removed_ids.empty()) {
                auto persist_result = PersistStaleHandleCleanupForHA(
                    "BatchRemove(stale cleanup)", normalized_tenant, key,
                    it->second, cleanup_plan);
                if (!persist_result) {
                    results[original_idx] =
                        tl::make_unexpected(persist_result.error());
                    continue;
                }
                if (enable_oplog_) {
                    results[original_idx] = tl::make_unexpected(
                        cleanup_plan.would_invalidate
                            ? ErrorCode::OBJECT_NOT_FOUND
                            : ErrorCode::OBJECT_ALREADY_EXISTS);
                    continue;
                } else if (CleanupStaleHandles(tenant_state, normalized_tenant,
                                               key, it->second, alive_clients,
                                               &shard)) {
                    EraseMetadata(tenant_state, it, normalized_tenant,
                                  QuotaEraseMode::kFull, &shard);
                    if (tenant_state.Empty()) {
                        shard->tenants.erase(tenant_it);
                    }
                    results[original_idx] =
                        tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                    continue;
                } else {
                    AppendSimpleHAObjectPostImage(normalized_tenant, key,
                                                  it->second);
                }
            }
            if (!it->second.IsValid()) {
                results[original_idx] =
                    tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                continue;
            }

            auto& metadata = it->second;

            if (!force && !IsObjectLeaseExpired(metadata, now)) {
                VLOG(1) << "key=" << key << ", error=object_has_lease";
                results[original_idx] =
                    tl::make_unexpected(ErrorCode::OBJECT_HAS_LEASE);
                continue;
            }

            if (!metadata.AllReplicas(&Replica::fn_is_completed)) {
                LOG(ERROR) << "key=" << key << ", error=replica_not_ready";
                results[original_idx] =
                    tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
                continue;
            }

            if (tenant_state.replication_tasks.contains(key)) {
                LOG(ERROR) << "key=" << key
                           << ", error=object_has_replication_task";
                results[original_idx] =
                    tl::make_unexpected(ErrorCode::OBJECT_HAS_REPLICATION_TASK);
                continue;
            }

            // Remove object metadata
            if (enable_ha_) {
                if (enable_oplog_) {
                    auto reservation = ReserveBatchOpLogSlot();
                    if (!reservation) {
                        results[original_idx] =
                            tl::make_unexpected(reservation.error());
                        continue;
                    }
                    std::vector<ReplicaID> removed_ids;
                    metadata.VisitReplicas(
                        &Replica::fn_is_completed,
                        [&removed_ids](Replica& replica) {
                            removed_ids.push_back(replica.id());
                            replica.mark_removed();
                        });
                    auto persist_result =
                        AppendReservedOpLogWithDurableFinalize(
                            std::move(reservation.value()), OpType::REMOVE,
                            normalized_tenant.value(), key, {},
                            [this, removed_ids = std::move(removed_ids)](
                                const OpLogEntry& durable_entry) {
                                FinalizeRemovedReplicasAfterDurable(
                                    durable_entry, removed_ids,
                                    QuotaEraseMode::kFull);
                            });
                    if (!persist_result) {
                        results[original_idx] =
                            tl::make_unexpected(persist_result.error());
                        continue;
                    }
                    results[original_idx] = {};
                    continue;
                }
            }
            EraseMetadata(tenant_state, it, normalized_tenant,
                          QuotaEraseMode::kFull, &shard);
            if (tenant_state.Empty()) {
                shard->tenants.erase(tenant_it);
            }
            results[original_idx] = {};  // Success
        }
    }

    return results;
}

void MasterService::CancelPromotionTaskForRemovedReplicas(
    TenantState& tenant_state, const TenantId& tenant_id,
    const std::string& key, ObjectMetadata& metadata,
    const std::vector<ReplicaID>& removed_replica_ids) {
    if (removed_replica_ids.empty()) {
        return;
    }

    auto task_it = tenant_state.promotion_tasks.find(key);
    if (task_it == tenant_state.promotion_tasks.end() ||
        task_it->second.alloc_id == 0 ||
        std::find(removed_replica_ids.begin(), removed_replica_ids.end(),
                  task_it->second.alloc_id) == removed_replica_ids.end()) {
        return;
    }

    if (auto* source = metadata.GetReplicaByID(task_it->second.source_id);
        source != nullptr) {
        source->dec_refcnt();
    }
    const UUID holder_id = task_it->second.holder_id;
    ErasePromotionTaskIfPresent(tenant_state, key);

    // Best-effort cleanup of a task that may still be queued on the holder.
    local_ssd_manager_.RemovePromotion(holder_id, tenant_id, key);
}

bool MasterService::RegisterLocalDiskReplicaLocked(
    TenantState& tenant_state, const TenantId& tenant_id,
    const std::string& key, ObjectMetadata& metadata,
    MetadataShardAccessorRW& shard, const UUID& client_id, Replica&& replica) {
    const auto owned_by_caller = [&](const Replica& rep) {
        return rep.is_local_disk_replica() &&
               rep.get_local_disk_client_id() == client_id;
    };
    const std::string caller_host = LocalDiskHostOf(replica);
    const auto replaced_by_caller = [&](const Replica& rep) {
        return ReplacedByLocalDiskOf(rep, client_id, caller_host);
    };

    // Registered again by its owner (a rescan that runs twice, an offload
    // that completes twice): the replica stays as it is. Its endpoint is the
    // owner's own address. The old code meant to update the endpoint and the
    // size but wrote them into a copy of the descriptor, so the replica never
    // changed; keeping it is that behavior. Under mem1_ssd_ecN the value's
    // location is the one reported last: the owner may have written the
    // value again elsewhere.
    if (Replica* own = metadata.GetFirstReplica(owned_by_caller)) {
        if (IsEcMode()) {
            own->set_local_disk_location(replica.get_local_disk_location());
        }
        return false;
    }

    if (metadata.HasReplica(replaced_by_caller)) {
        // The same accounting as an owner sweep: usage of the old owner,
        // dynamic replica bookkeeping, disk object count. A promotion task
        // reading from the replaced replica is queued on its old owner, which
        // will not run it once it has left; drop it so the key can be
        // promoted from the new replica instead of waiting for the reaper.
        const bool had_completed_disk =
            metadata.HasReplica([](const Replica& r) {
                return r.is_local_disk_replica() && r.is_completed();
            });
        std::vector<ReplicaID> removed_ids;
        EraseReplicasWithCacheTotalAccounting(key, metadata, replaced_by_caller,
                                              &removed_ids);
        CancelPromotionTaskForRemovedReplicas(tenant_state, tenant_id, key,
                                              metadata, removed_ids);
        auto task_it = tenant_state.promotion_tasks.find(key);
        if (task_it != tenant_state.promotion_tasks.end() &&
            task_it->second.alloc_id == 0 &&
            std::find(removed_ids.begin(), removed_ids.end(),
                      task_it->second.source_id) != removed_ids.end()) {
            const UUID holder_id = task_it->second.holder_id;
            ErasePromotionTaskIfPresent(tenant_state, key);
            local_ssd_manager_.RemovePromotion(holder_id, tenant_id, key);
        }
        if (had_completed_disk && !metadata.HasReplica([](const Replica& r) {
                return r.is_local_disk_replica() && r.is_completed();
            })) {
            shard.OnDiskReplicaRemoved(had_completed_disk, metadata);
        }
        VLOG(1) << "key=" << key << ", client_id=" << client_id
                << ", action=replace_local_disk_replica";
    }

    ObjectMap::AddNonMemoryReplica(metadata, std::move(replica));
    shard.OnDiskReplicaAdded(metadata);
    SyncCacheTotalAccounting(metadata);
    return true;
}

bool MasterService::CleanupStaleHandles(
    TenantState& tenant_state, const TenantId& tenant_id,
    const std::string& key, ObjectMetadata& metadata,
    const std::unordered_set<UUID, boost::hash<UUID>>& alive_clients,
    MetadataShardAccessorRW* shard) {
    // Removes replicas with invalid allocators (memory replicas on unmounted
    // segments) and local_disk replicas whose owner client is no longer alive.
    // Kept as a thin wrapper over the predicate form so the owner-targeted
    // LOCAL_DISK sweep (ClearLocalDiskHandlesOwnedBy) shares this accounting
    // rather than duplicating it.
    return CleanupStaleHandles(
        tenant_state, tenant_id, key, metadata,
        [this, &alive_clients](const Replica& replica) {
            return (replica.has_invalid_mem_handle() ||
                    replica.has_invalid_nof_handle() ||
                    IsStaleLocalDiskReplica(replica, alive_clients)) &&
                   replica.is_completed();
        },
        shard);
}

bool MasterService::CleanupStaleHandles(
    TenantState& tenant_state, const TenantId& tenant_id,
    const std::string& key, ObjectMetadata& metadata,
    const std::function<bool(const Replica&)>& is_stale,
    MetadataShardAccessorRW* shard) {
    bool had_completed_disk = metadata.HasReplica([](const Replica& r) {
        return r.is_local_disk_replica() && r.is_completed();
    });
    const uint64_t before_charge = CompletedMemoryQuotaCharge(metadata);
    std::vector<ReplicaID> removed_replica_ids;
    EraseReplicasWithCacheTotalAccounting(key, metadata, is_stale,
                                          &removed_replica_ids);
    CancelPromotionTaskForRemovedReplicas(tenant_state, tenant_id, key,
                                          metadata, removed_replica_ids);
    const uint64_t after_charge = CompletedMemoryQuotaCharge(metadata);
    if (enable_multi_tenants_ && before_charge > after_charge) {
        auto release_result = metadata.MutableQuotaLedger().ReleaseCommitted(
            GetBoundTenantQuotaHandle(tenant_state),
            before_charge - after_charge);
        LogTenantQuotaLedgerError(release_result, "release_committed",
                                  tenant_id, key);
    }
    if (had_completed_disk && shard &&
        !metadata.HasReplica([](const Replica& r) {
            return r.is_local_disk_replica() && r.is_completed();
        })) {
        shard->OnDiskReplicaRemoved(had_completed_disk, metadata);
    }

    // Return true if no valid replicas remain after cleanup
    return !metadata.IsValid();
}

void MasterService::FreeDfsReplicas(const std::string& key,
                                    std::span<const Replica> replicas) {
    if (!dfs_allocator_) return;
    for (const auto& replica : replicas) {
        if (!replica.is_dfs_replica()) continue;
        const auto& desc = replica.get_dfs_descriptor();
        dfs_allocator_->Free(desc.offset, desc.aligned_size, desc.shard_idx,
                             key);
    }
}

void MasterService::RunDfsEviction() {
    if (!dfs_allocator_) return;

    const TenantId tenant_id = TenantId::Default();
    using CandidateIdentity = std::tuple<std::string, int, uint64_t>;
    std::set<CandidateIdentity> attempted;

    while (true) {
        auto pending = dfs_allocator_->PrepareEviction();
        if (pending.Empty()) return;

        const auto candidates = pending.Candidates();
        std::vector<bool> accepted(candidates.size(), false);
        std::vector<bool> considered(candidates.size(), false);
        bool saw_repeated_candidate = false;

        // Group prepared candidates by metadata shard, then validate and
        // remove each group while holding only that shard. Prepared allocator
        // extents remain unavailable until ResolvePreparedEviction(), so
        // different metadata shards do not need one cross-shard transaction.
        std::array<std::vector<size_t>, kNumShards> indexes_by_shard;
        for (size_t i = 0; i < candidates.size(); ++i) {
            const auto& candidate = candidates[i];
            if (!attempted
                     .emplace(candidate.key, candidate.shard_idx,
                              candidate.offset)
                     .second) {
                saw_repeated_candidate = true;
                continue;
            }
            considered[i] = true;
            indexes_by_shard[getMetadataShardIndex(tenant_id, candidate.key)]
                .push_back(i);
        }

        auto matches_candidate = [](const Replica& replica,
                                    const auto& candidate) {
            return replica.is_dfs_replica() &&
                   replica.get_dfs_descriptor().shard_idx ==
                       candidate.shard_idx &&
                   replica.get_dfs_descriptor().offset == candidate.offset;
        };

        auto now = std::chrono::system_clock::now();
        for (size_t shard_idx = 0; shard_idx < kNumShards; ++shard_idx) {
            if (indexes_by_shard[shard_idx].empty()) continue;

            std::shared_lock<std::shared_mutex> snapshot_lock(snapshot_mutex_);
            SharedMutexLocker shard_lock(&metadata_shards_[shard_idx].mutex);

            // Validate and remove candidates under the same shard lock. Once a
            // candidate has been seen in this cycle, it is excluded above;
            // encountering it again means the LRU scan has wrapped.
            for (const size_t i : indexes_by_shard[shard_idx]) {
                const auto& candidate = candidates[i];
                auto tenant_it =
                    metadata_shards_[shard_idx].tenants.find(tenant_id);
                if (tenant_it == metadata_shards_[shard_idx].tenants.end()) {
                    accepted[i] = true;
                    continue;
                }
                auto& tenant_state = tenant_it->second;
                auto metadata_it = tenant_state.metadata.find(candidate.key);
                if (metadata_it == tenant_state.metadata.end()) {
                    accepted[i] = true;
                    continue;
                }

                auto& metadata = metadata_it->second;
                const bool has_candidate =
                    metadata.HasReplica([&](const Replica& replica) {
                        return matches_candidate(replica, candidate);
                    });
                if (!has_candidate) {
                    accepted[i] = true;
                    continue;
                }

                const bool candidate_is_processing =
                    metadata.HasReplica([&](const Replica& replica) {
                        return matches_candidate(replica, candidate) &&
                               replica.is_processing();
                    });
                accepted[i] =
                    !candidate_is_processing &&
                    !tenant_state.processing_keys.contains(candidate.key) &&
                    !metadata.IsHardPinned() &&
                    IsObjectLeaseExpired(metadata, now) &&
                    (!IsSoftPinActive(tenant_id, candidate.key, metadata,
                                      now) ||
                     allow_evict_soft_pinned_objects_);
                if (!accepted[i]) continue;

                // A missing descriptor was accepted above and is already
                // evicted from the master's point of view. Otherwise remove
                // the accepted descriptor before its allocator extent can be
                // committed and reused.
                const size_t erased =
                    metadata.EraseReplicas([&](const Replica& replica) {
                        return matches_candidate(replica, candidate) &&
                               !replica.is_processing();
                    });
                if (erased > 0 && !metadata.IsValid()) {
                    PublishKvRemovedAfterEvict(candidate.key,
                                               metadata.size * erased, "disk",
                                               metadata, tenant_id);
                    EraseMetadata(tenant_state, metadata_it, tenant_id,
                                  QuotaEraseMode::kFull);
                } else if (erased > 0) {
                    AppendSimpleHAObjectPostImage(tenant_id, candidate.key,
                                                  metadata);
                }
            }

            auto tenant_it =
                metadata_shards_[shard_idx].tenants.find(tenant_id);
            if (tenant_it != metadata_shards_[shard_idx].tenants.end() &&
                tenant_it->second.Empty()) {
                metadata_shards_[shard_idx].tenants.erase(tenant_it);
            }
        }

        dfs_allocator_->ResolvePreparedEviction(std::move(pending), accepted);

        // A protected allocation stays live, but moving it to the MRU side
        // lets this cycle inspect colder candidates behind it. The attempted
        // set bounds the scan when every remaining allocation is protected.
        for (size_t i = 0; i < candidates.size(); ++i) {
            if (considered[i] && !accepted[i]) {
                dfs_allocator_->UpdateAccess(candidates[i].key,
                                             candidates[i].shard_idx,
                                             candidates[i].offset);
            }
        }

        if (saw_repeated_candidate) {
            return;
        }
    }
}

size_t MasterService::GetKeyCount() const {
    size_t total = 0;
    for (size_t i = 0; i < kNumShards; i++) {
        MetadataShardAccessorRO shard(this, i);
        for (const auto& [tenant_id, tenant_state] : shard->tenants) {
            total += tenant_state.metadata.size();
        }
    }
    return total;
}

auto MasterService::Ping(const UUID& client_id)
    -> tl::expected<PingResponse, ErrorCode> {
    // A Simple HA node that is not serving has no client state to report. Say
    // so with UNAVAILABLE rather than NEED_REMOUNT, which would make the
    // client remount against a standby; the client's ping-failure path then
    // reconnects through the leader view.
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    ClientStatus client_status = ClientStatus::OK;
    {
        // Never wait for client_mutex_ here: the TTL refresh below is what
        // keeps this client alive, and a ping parked behind a writer cannot
        // deliver it. A writer holds client_mutex_ only briefly, so a ping
        // that cannot read the client state answers OK and a later ping
        // reports NEED_REMOUNT if the state calls for it.
        std::shared_lock<std::shared_mutex> lock(client_mutex_,
                                                 std::try_to_lock);
        if (lock.owns_lock()) {
            auto it = ok_client_.find(client_id);
            if (it == ok_client_.end() ||
                simple_ha_pending_remount_clients_.contains(client_id)) {
                client_status = ClientStatus::NEED_REMOUNT;
            }
        }
    }
    // An expired client pings again, the same instance: its replicas are
    // readable again, without a rescan (client-state.md 3.2; EC: 7.1, G6).
    if (expired_count_.load(std::memory_order_acquire) > 0) {
        RecoverExpiredClient(client_id);
    }
    PodUUID pod_client_id = {client_id.first, client_id.second};
    if (!client_ping_queue_.push(pod_client_id)) {
        client_ping_queue_overflowed_.store(true, std::memory_order_relaxed);
        // Queue is full
        LOG(ERROR) << "client_id=" << client_id
                   << ", error=client_ping_queue_full";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return PingResponse(view_version_, client_status);
}

// Not gated by Simple HA: this is static configuration, identical on both
// nodes, and a client that fails to read it at startup keeps persistence
// disabled for its lifetime. GetStorageConfig follows the same rule.
tl::expected<std::string, ErrorCode> MasterService::GetFsdir() const {
    if (root_fs_dir_.empty() || cluster_id_.empty()) {
        LOG(INFO)
            << "Storage root directory or cluster ID is not set. persisting "
               "data is disabled.";
        return std::string();
    }
    return root_fs_dir_ + "/" + cluster_id_;
}

tl::expected<GetStorageConfigResponse, ErrorCode>
MasterService::GetStorageConfig() const {
    if (root_fs_dir_.empty() || cluster_id_.empty()) {
        LOG(INFO)
            << "Storage root directory or cluster ID is not set. persisting "
               "data is disabled.";
        return GetStorageConfigResponse("", enable_disk_eviction_,
                                        quota_bytes_);
    }
    std::string fsdir = root_fs_dir_ + "/" + cluster_id_;
    return GetStorageConfigResponse(fsdir, enable_disk_eviction_, quota_bytes_);
}

auto MasterService::MountLocalDiskSegment(const UUID& client_id,
                                          bool enable_offloading)
    -> tl::expected<void, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (!enable_offload_) {
        LOG(ERROR) << "	The offload functionality is not enabled";
        return tl::make_unexpected(ErrorCode::UNABLE_OFFLOAD);
    }
    [[maybe_unused]] const auto local_disk_lock =
        LockSimpleHALocalDisk(client_id);
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    // The client's previous registration is still being swept: the sweep
    // would take what it registers now, and with Simple HA its MOUNT would
    // precede its UNMOUNT in the WAL. The client retries. Checked under
    // snapshot_mutex_, which an unmount holds exclusively to deregister the
    // disk and mark it: without Simple HA no local disk lock orders them.
    if (IsLocalDiskBeingCleanedUp(client_id)) {
        VLOG(1) << "client_id=" << client_id
                << ", info=local_disk_cleanup_in_progress";
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto err = local_ssd_manager_.RegisterClient(client_id, enable_offloading);
    if (err == ErrorCode::SEGMENT_ALREADY_EXISTS) {
        // Return OK because this is an idempotent operation
        return {};
    } else if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }
    AppendSimpleHASegmentMount(
        MakeSimpleHALocalDiskRecord(client_id, 0, enable_offloading));

    // Notify the client monitor thread to start tracking this client's TTL.
    // Without this, a client that only registers LocalSSD (and
    // doesn't ping) would be considered expired by ClientMonitorFunc, which
    // would then clear all its LOCAL_DISK replicas.
    PodUUID pod_client_id;
    pod_client_id.first = client_id.first;
    pod_client_id.second = client_id.second;
    if (!client_ping_queue_.push(pod_client_id)) {
        client_ping_queue_overflowed_.store(true, std::memory_order_relaxed);
        LOG(ERROR) << "client_id=" << client_id
                   << ", error=client_ping_queue_full";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    return {};
}

auto MasterService::UnmountLocalDiskSegment(const UUID& client_id)
    -> tl::expected<void, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (!enable_offload_) {
        LOG(ERROR) << "The offload functionality is not enabled";
        return tl::make_unexpected(ErrorCode::UNABLE_OFFLOAD);
    }

    // Drop the client's LOCAL_DISK registration first: from here on
    // OffloadObjectHeartbeat answers SEGMENT_NOT_FOUND, so the master hands
    // this client no further offload work. Then sweep the replicas it still
    // owns, so no reader can be given a replica whose owner is about to stop
    // serving. The sweep walks every metadata shard, so it must run without
    // the registry lock held -- the same order and the same reason as the
    // expiry branch of ClientMonitorFunc.
    //
    // The deregistration takes snapshot_mutex_ exclusively.
    // NotifyOffloadSuccess admits a disk-replica registration by checking
    // this client's registration inside one shared-lock section together with
    // the metadata write, so that section lands entirely before this
    // deregistration (the sweep below erases the replica) or entirely after
    // (the check refuses it). Without the exclusive lock a registration
    // admitted against the old one could land in a shard the sweep had
    // already passed and survive as a stale owner.
    //
    // With Simple HA the client's local disk lock is held until the UNMOUNT
    // entry is appended: a remount of this client in between would otherwise
    // append its MOUNT first, and the standby would replay MOUNT, UNMOUNT.
    [[maybe_unused]] const auto local_disk_lock =
        LockSimpleHALocalDisk(client_id);
    std::optional<int64_t> reported_capacity;
    {
        const auto snapshot_lock =
            LockSnapshotExclusive("UnmountLocalDiskSegment");
        reported_capacity = local_ssd_manager_.UnregisterClient(client_id);
        if (reported_capacity && background_work_on_eviction_thread_) {
            MarkLocalDiskDeparting(client_id);
        }
    }
    ForgetDiskEndpoint(client_id);
    if (!reported_capacity) {
        // Idempotent, the same way MountLocalDiskSegment treats an
        // already-mounted segment as success.
        return {};
    }
    if (*reported_capacity > 0) {
        MasterMetricManager::instance().dec_total_file_capacity(
            *reported_capacity);
    }

    // The eviction thread sweeps this owner's replicas and then (Simple HA)
    // appends the UNMOUNT entry. Until then the replicas are not readable,
    // and MountLocalDiskSegment refuses this client.
    if (background_work_on_eviction_thread_) {
        UnmountCleanupTarget target;
        target.kind = UnmountCleanupTarget::Kind::kLocalDisk;
        target.id = client_id;
        target.client_id = client_id;
        target.action = "unmount_local_disk_segment_by_request";
        EnqueueUnmountCleanup(std::move(target));
        return {};
    }

    // Sweep exactly this owner's replicas. Deliberately not a
    // liveness-complement sweep (ClearInvalidHandles with a staying set):
    // that classifies by absence from a point-in-time snapshot, so an owner
    // that mounts and registers after the snapshot but before the sweep
    // reaches its shard would have its replicas classified stale and
    // erased -- and when that disk replica was the key's only one, the key
    // itself. An owner-id predicate cannot misclassify a concurrent mount,
    // whatever the interleaving.
    {
        SimpleHAObjectSuppression suppress(this);
        ClearLocalDiskHandlesOwnedBy(client_id);
    }
    if (simple_ha_local_disk_unmount_observer_for_testing_) {
        simple_ha_local_disk_unmount_observer_for_testing_();
    }
    AppendSimpleHASegmentUnmount(
        client_id, ha::simple_ha::SegmentKind::kLocalDisk, client_id);

    LOG(INFO) << "client_id=" << client_id
              << ", action=unmount_local_disk_segment_by_request";
    return {};
}

bool MasterService::HasMountedLocalDiskSegment(const UUID& client_id) {
    return local_ssd_manager_.GetUsage(client_id).has_value();
}

auto MasterService::OffloadObjectHeartbeat(const UUID& client_id,
                                           bool enable_offloading)
    -> tl::expected<std::vector<OffloadTaskItem>, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    [[maybe_unused]] const auto local_disk_lock =
        LockSimpleHALocalDisk(client_id);
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    std::optional<bool> was_offloading;
    if (simple_ha_local_checkpoint_) {
        was_offloading = local_ssd_manager_.IsOffloadingEnabled(client_id);
    }
    auto pending = local_ssd_manager_.SetOffloadingAndTakePending(
        client_id, enable_offloading);
    if (!pending) {
        LOG(ERROR) << "Local disk segment not found with client id = "
                   << client_id;
        return tl::make_unexpected(pending.error());
    }
    if (was_offloading.has_value() && *was_offloading != enable_offloading) {
        AppendSimpleHALocalDiskUpdate(client_id);
    }
    if (enable_offloading) {
        return std::move(*pending);
    }
    // Offloading is disabled: clear the pending queue to prevent unbounded
    // growth that would trigger KEYS_ULTRA_LIMIT in PushOffloadingQueue. We
    // must also clean up corresponding offloading_tasks and decrement source
    // replica refcounts to avoid resource leaks and blocked writes
    // (OBJECT_HAS_REPLICATION_TASK).
    // Only this client's mailbox was drained: release its own source and
    // leave the sources of the other owners of the key, whose workers may be
    // reading their replicas right now.
    for (auto& task : *pending) {
        const auto object_id =
            MakeObjectIdentity(task.key, TenantId(task.tenant_id));
        MetadataAccessorRW accessor(this, object_id);
        if (accessor.Exists()) {
            ReleaseOffloadSourceOf(accessor.GetTenantState(), &accessor.Get(),
                                   object_id.user_key, client_id, object_id);
        }
    }
    return std::vector<OffloadTaskItem>{};
}

auto MasterService::PollRemoveAll(const UUID& client_id)
    -> tl::expected<bool, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    return local_ssd_manager_.ConsumeRemoveAll(client_id);
}

auto MasterService::ReportSsdCapacity(const UUID& client_id,
                                      int64_t ssd_total_capacity_bytes)
    -> tl::expected<void, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    [[maybe_unused]] const auto local_disk_lock =
        LockSimpleHALocalDisk(client_id);
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    auto capacity =
        local_ssd_manager_.ReportCapacity(client_id, ssd_total_capacity_bytes);
    if (!capacity) {
        if (capacity.error() == ErrorCode::SEGMENT_NOT_FOUND) {
            LOG(ERROR) << "Local disk segment not found with client id = "
                       << client_id;
        }
        return tl::make_unexpected(capacity.error());
    }
    int64_t old_capacity = capacity->previous_bytes;
    if (ssd_total_capacity_bytes != old_capacity) {
        // An expired client's disk is out of the capacity metric
        // (client-state.md 3.2): the new size comes back with it.
        if (!UpdateExpiredCapacity(client_id, ssd_total_capacity_bytes)) {
            if (old_capacity > 0) {
                MasterMetricManager::instance().dec_total_file_capacity(
                    old_capacity);
            }
            if (ssd_total_capacity_bytes > 0) {
                MasterMetricManager::instance().inc_total_file_capacity(
                    ssd_total_capacity_bytes);
            }
        }
        AppendSimpleHALocalDiskUpdate(client_id);
    }
    return {};
}

void MasterService::NotifyOffloadSuccessAsync(
    const UUID& client_id, std::vector<OffloadTaskItem> tasks,
    std::vector<StorageObjectMetadata> metadatas, OffloadNotifyReply reply) {
    if (tasks.size() != metadatas.size()) {
        reply(tl::make_unexpected(ErrorCode::INVALID_PARAMS));
        return;
    }
    auto request = std::make_unique<KeyedRequest>();
    request->kind = KeyedRequest::Kind::kOffloadNotify;
    request->client_id = client_id;
    request->tasks = std::move(tasks);
    request->metadatas = std::move(metadatas);
    request->notify_reply = std::move(reply);
    SubmitKeyedRequest(std::move(request));
}

auto MasterService::NotifyOffloadSuccess(
    const UUID& client_id, const std::vector<OffloadTaskItem>& tasks,
    const std::vector<StorageObjectMetadata>& metadatas)
    -> tl::expected<void, ErrorCode> {
    if (std::this_thread::get_id() == eviction_thread_id_.load()) {
        // The eviction thread cannot wait for itself (a test observer runs
        // there): it processes the request.
        if (!SimpleHAServeAllowed()) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        return ProcessOffloadNotification(client_id, tasks, metadatas);
    }
    std::promise<tl::expected<void, ErrorCode>> promise;
    auto future = promise.get_future();
    NotifyOffloadSuccessAsync(client_id, tasks, metadatas,
                              [&promise](tl::expected<void, ErrorCode> result) {
                                  promise.set_value(std::move(result));
                              });
    return future.get();
}

uint64_t MasterService::DiskLocationOfOffload(
    const StorageObjectMetadata& metadata, const UUID& client_id) const {
    // Without EC the reported bucket and offset are not taken: the replicas,
    // and the Simple HA records of them, stay as they were. With it, from any
    // client: a location is only used for a bucket in a stripe, and only the
    // buckets a client reports over EcHeartbeat get into one
    // (erasure-coding.md 4.2, 15.2 M5).
    if (!IsEcMode() || metadata.bucket_id == 0) {
        return kNoDiskLocation;
    }
    const uint64_t disk_loc =
        metadata.bucket_id < 0 || metadata.offset < 0
            ? kNoDiskLocation
            : PackDiskLocation(static_cast<uint64_t>(metadata.bucket_id),
                               static_cast<uint64_t>(metadata.offset));
    if (disk_loc == kNoDiskLocation) {
        LOG_EVERY_N(WARNING, 100000)
            << "client_id=" << client_id
            << ", action=offload_location_not_kept, bucket_id="
            << metadata.bucket_id << ", offset=" << metadata.offset
            << ": not a 32-bit bucket and offset, the value is not "
               "protected by EC ("
            << google::COUNTER << " so far)";
    }
    return disk_loc;
}

auto MasterService::ProcessOffloadNotification(
    const UUID& client_id, const std::vector<OffloadTaskItem>& tasks,
    const std::vector<StorageObjectMetadata>& metadatas)
    -> tl::expected<void, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (tasks.size() != metadatas.size()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    // Set when an entry's replica registration is refused because the client
    // no longer has a LOCAL_DISK segment entry (see the per-entry checks
    // below). NACK cleanups still run for the rest of the batch; the caller
    // gets SEGMENT_NOT_FOUND so a rescan stops re-registering.
    bool refused_unmounted = false;
    // client-state.md 3.3: the client's disk endpoint, once a client; at
    // an expired client's, it is that one's new instance.
    RecordDiskEndpoint(client_id, metadatas);

    for (size_t i = 0; i < tasks.size(); ++i) {
        const auto& task = tasks[i];
        const auto& metadata = metadatas[i];
        const TenantId task_tenant = enable_multi_tenants_
                                         ? TenantId(task.tenant_id)
                                         : TenantId::Default();
        const auto request_object_id =
            MakeObjectIdentityForRequest(task.key, task_tenant);

        // NACK sentinel: offload failed on worker. Clean up the
        // offloading_task + dec_refcnt but skip AddReplica.
        if (metadata.data_size < 0) {
            std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
            MetadataAccessorRW accessor(this, request_object_id);
            if (accessor.Exists()) {
                // Only this client's offload failed; another owner may still
                // be writing its own copy.
                ReleaseOffloadSourceOf(
                    accessor.GetTenantState(), &accessor.Get(),
                    request_object_id.user_key, client_id, request_object_id);
            }
            continue;
        }

        Replica replica = Replica::MakeLocalDisk(
            client_id, metadata.transport_endpoint, ReplicaStatus::COMPLETE,
            DiskLocationOfOffload(metadata, client_id));
        bool handled_existing_object = false;
        bool added_new_local_disk_replica = false;
        {
            std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
            // A disk replica may only be registered for a client whose
            // LOCAL_DISK segment entry still exists. Checked inside this
            // shared-lock section, before the shard lock, so the check and
            // the write below cannot straddle UnmountLocalDiskSegment's
            // removal (which holds snapshot_mutex_ exclusively): either the
            // replica lands first and its sweep erases it, or the check here
            // sees the segment gone and refuses. Without this, a
            // registration racing a deregistration -- an in-flight rescan
            // batch, or an offload completion from a heartbeat that was past
            // its own drain check -- could land after the sweep and leave
            // the master advertising a departed owner. Scoped to
            // enable_offload_, where the segment registry exists and a
            // deregistration can race; with the subsystem off both the mount
            // and unmount RPCs refuse, so there is nothing to check against
            // and no race to close.
            const bool segment_mounted =
                !enable_offload_ || HasMountedLocalDiskSegment(client_id);
            MetadataAccessorRW accessor(this, request_object_id);
            if (accessor.Exists()) {
                auto& obj_metadata = accessor.Get();
                auto& tenant_state = accessor.GetTenantState();
                auto task_it = tenant_state.offloading_tasks.find(
                    request_object_id.user_key);
                if (task_it != tenant_state.offloading_tasks.end() &&
                    replica.type() != ReplicaType::LOCAL_DISK) {
                    LOG(ERROR) << "Invalid replica type: " << replica.type()
                               << ". Expected ReplicaType::LOCAL_DISK.";
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                }

                // Existing orphan objects can only bypass tenant registration
                // for a master-admitted offload completion. Without this task
                // marker, fall through to the regular registration check.
                if (task_it != tenant_state.offloading_tasks.end()) {
                    // Releases this client's source only; the task stays for
                    // the other owners still writing their copies.
                    ReleaseOffloadSourceOf(tenant_state, &obj_metadata,
                                           request_object_id.user_key,
                                           client_id, request_object_id);

                    if (!segment_mounted) {
                        // The offload bookkeeping above still ran; only the
                        // registration is refused.
                        refused_unmounted = true;
                    } else {
                        added_new_local_disk_replica =
                            RegisterLocalDiskReplicaLocked(
                                tenant_state, request_object_id.tenant_id,
                                request_object_id.user_key, obj_metadata,
                                accessor.GetShard(), client_id,
                                std::move(replica));
                    }
                    if (segment_mounted) {
                        AppendSimpleHAObjectPostImage(
                            request_object_id.tenant_id,
                            request_object_id.user_key, obj_metadata);
                    }
                    handled_existing_object = true;
                }
            }
        }

        if (!handled_existing_object) {
            auto normalized_tenant_result =
                ResolveTenantIdForWrite(request_object_id.tenant_id);
            if (!normalized_tenant_result) {
                return tl::make_unexpected(normalized_tenant_result.error());
            }
            const ObjectIdentity object_id{
                std::move(normalized_tenant_result.value()),
                request_object_id.user_key};

            auto res =
                AddReplica(client_id, object_id.user_key, object_id.tenant_id,
                           replica, static_cast<size_t>(metadata.data_size));
            if (!res) {
                if (res.error() == ErrorCode::OBJECT_NOT_FOUND) {
                    continue;
                }
                if (res.error() == ErrorCode::SEGMENT_NOT_FOUND) {
                    // AddReplica's own mounted-segment check refused it (the
                    // segment entry vanished under a deregistration). Finish
                    // the batch so remaining NACK cleanups still run.
                    refused_unmounted = true;
                    continue;
                }
                LOG(ERROR) << "Failed to add replica: error=" << res.error()
                           << ", client_id=" << client_id
                           << ", tenant_id=" << object_id.tenant_id.value()
                           << ", key=" << object_id.user_key;
                return tl::make_unexpected(res.error());
            }
            added_new_local_disk_replica = res.value();
        }
        if (metadata.data_size > 0 && added_new_local_disk_replica) {
            local_ssd_manager_.AdjustUsedBytes(client_id, metadata.data_size);
        }
    }

    if (refused_unmounted) {
        LOG(WARNING) << "client_id=" << client_id
                     << ", action=notify_offload_success_refused"
                     << ", error=no_local_disk_segment";
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    return {};
}

tl::expected<void, ErrorCode> MasterService::PushOffloadingQueue(
    const ObjectIdentity& object_id, Replica& replica,
    std::vector<UUID>* mirror_clients) {
    const auto& segment_names = replica.get_segment_names();
    if (segment_names.empty()) {
        return {};
    }
    for (const auto& segment_name_it : segment_names) {
        if (!segment_name_it.has_value()) {
            continue;
        }
        auto allocator_access = segment_manager_.getAllocatorAccess();
        auto client_id =
            allocator_access.GetOwnerClientId(segment_name_it.value());
        if (!client_id) {
            return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
        }
        const int64_t size = replica.get_descriptor()
                                 .get_memory_descriptor()
                                 .buffer_descriptor.size_;
        auto err = local_ssd_manager_.EnqueueOffload(
            *client_id,
            OffloadTaskItem{.tenant_id = object_id.tenant_id.value(),
                            .key = object_id.user_key,
                            .size = size},
            offloading_queue_limit_);
        if (err == ErrorCode::SEGMENT_NOT_FOUND) {
            return tl::make_unexpected(ErrorCode::UNABLE_OFFLOADING);
        }
        if (err != ErrorCode::OK) {
            return tl::make_unexpected(err);
        }
        if (mirror_clients != nullptr) {
            mirror_clients->push_back(*client_id);
        }
    }
    return {};
}

bool MasterService::CancelQueuedOffloadTask(TenantState& tenant_state,
                                            ObjectMetadata& metadata,
                                            const ObjectIdentity& object_id) {
    auto task_it = tenant_state.offloading_tasks.find(object_id.user_key);
    if (task_it == tenant_state.offloading_tasks.end()) {
        return true;
    }
    const auto& sources = task_it->second.sources;
    if (sources.empty()) {
        return false;
    }
    std::vector<UUID> clients;
    clients.reserve(sources.size());
    for (const auto& source : sources) {
        clients.push_back(source.client_id);
    }

    if (!local_ssd_manager_.CancelOffloadsIfAllPending(
            clients, object_id.tenant_id, object_id.user_key)) {
        return false;
    }

    ReleaseAllOffloadSources(&metadata, task_it->second);
    tenant_state.offloading_tasks.erase(task_it);
    return true;
}

void MasterService::DropSecondMemoryReplicaLater(
    const ObjectIdentity& object_id, const ObjectMetadata& metadata,
    ReplicaID replica_id) {
    uint64_t pending = 0;
    size_t queued = 0;
    bool full = false;
    {
        std::lock_guard<std::mutex> lock(second_memory_drops_mutex_);
        full = second_memory_drops_.size() >= second_memory_drop_queue_limit_;
        if (!full) {
            // One read lease from now: every lease is granted for
            // default_kv_lease_ttl_, so the object's lease of now (its
            // owner's own lookup before the offload renewed it) has ended
            // by then. Checked again when due. Taken under the lock: the
            // queue is in the order of these times.
            const auto due = std::chrono::steady_clock::now() +
                             std::chrono::milliseconds(default_kv_lease_ttl_);
            second_memory_drops_.push_back(
                SecondMemoryDrop{due, object_id, replica_id, metadata.size});
            second_memory_drop_bytes_ += metadata.size;
        }
        queued = second_memory_drops_.size();
        pending = second_memory_drop_bytes_;
    }
    if (full) {
        // The drops do not keep up with the puts, or too many of those
        // waiting are read again and again: this one stays in memory, the
        // object keeping both memory replicas until evicted.
        MasterMetricManager::instance().inc_mem1_ssd2_skipped_replicas();
        LOG_EVERY_N(WARNING, 100000)
            << "mem1_ssd2: " << queued
            << " second memory replicas wait to be dropped "
               "(mem1_ssd2_drop_queue_limit); more are left in memory until "
               "evicted";
        return;
    }
    MasterMetricManager::instance().set_mem1_ssd2_drop_pending(
        static_cast<int64_t>(queued), static_cast<int64_t>(pending));
}

size_t MasterService::RunSecondMemoryDrops(
    std::chrono::steady_clock::time_point now,
    std::chrono::system_clock::time_point wall_now) {
    std::vector<SecondMemoryDrop> due;
    {
        // The front only: those behind it arrived later, and are due later.
        std::lock_guard<std::mutex> lock(second_memory_drops_mutex_);
        while (!second_memory_drops_.empty() &&
               second_memory_drops_.front().due <= now &&
               due.size() < kSecondMemoryDropBatch) {
            due.push_back(std::move(second_memory_drops_.front()));
            second_memory_drops_.pop_front();
        }
    }
    if (due.empty()) {
        return 0;
    }
    std::vector<SecondMemoryDrop> again;
    // Freed outside the shard locks, as the eviction's.
    std::vector<std::vector<Replica>> freed;
    uint64_t done_bytes = 0;
    int64_t dropped = 0;
    int64_t kept = 0;
    {
        std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
        for (auto& drop : due) {
            MetadataAccessorRW accessor(this, drop.object_id);
            if (!accessor.Exists()) {
                done_bytes += drop.size;
                continue;
            }
            auto& metadata = accessor.Get();
            Replica* replica = metadata.GetReplicaByID(drop.replica_id);
            if (replica == nullptr || !replica->is_memory_replica()) {
                // Evicted, or the object removed and put again.
                done_bytes += drop.size;
                continue;
            }
            if (metadata.ReadLeaseTimeout() > wall_now ||
                !replica->is_completed() || replica->get_refcnt() > 0) {
                // Read meanwhile (the other owner's lookup before its
                // offload counts), or pinned by another task: to the back,
                // for another lease.
                again.push_back(std::move(drop));
                continue;
            }
            done_bytes += drop.size;
            const ReplicaID id = drop.replica_id;
            if (!metadata.HasReplica([this, id](const Replica& other) {
                    return other.id() != id && IsReplicaReadable(other);
                })) {
                ++kept;
                continue;
            }
            auto& tenant_state = accessor.GetTenantState();
            const uint64_t before_charge = CompletedMemoryQuotaCharge(metadata);
            auto removed = PopReplicasWithCacheTotalAccounting(
                metadata,
                [id](const Replica& other) { return other.id() == id; });
            RecordDynamicReplicaRemoval(metadata, {id});
            const uint64_t after_charge = CompletedMemoryQuotaCharge(metadata);
            if (enable_multi_tenants_ && before_charge > after_charge) {
                auto release_result =
                    metadata.MutableQuotaLedger().ReleaseCommitted(
                        GetBoundTenantQuotaHandle(tenant_state),
                        before_charge - after_charge);
                LogTenantQuotaLedgerError(release_result, "release_committed",
                                          drop.object_id.tenant_id,
                                          drop.object_id.user_key);
            }
            AppendSimpleHAObjectPostImage(drop.object_id.tenant_id,
                                          drop.object_id.user_key, metadata);
            freed.push_back(std::move(removed));
            ++dropped;
        }
    }
    freed.clear();

    const int64_t requeued = static_cast<int64_t>(again.size());
    uint64_t pending = 0;
    size_t queued = 0;
    {
        std::lock_guard<std::mutex> lock(second_memory_drops_mutex_);
        second_memory_drop_bytes_ -=
            std::min(done_bytes, second_memory_drop_bytes_);
        // To the back, whatever the queue's length: they were in it. Due
        // a lease from now, after all those there.
        const auto again_due = std::max(now, std::chrono::steady_clock::now()) +
                               std::chrono::milliseconds(default_kv_lease_ttl_);
        for (auto& drop : again) {
            drop.due = again_due;
            second_memory_drops_.push_back(std::move(drop));
        }
        pending = second_memory_drop_bytes_;
        queued = second_memory_drops_.size();
    }
    auto& metrics = MasterMetricManager::instance();
    metrics.set_mem1_ssd2_drop_pending(static_cast<int64_t>(queued),
                                       static_cast<int64_t>(pending));
    if (dropped > 0) metrics.inc_mem1_ssd2_dropped_replicas(dropped);
    if (kept > 0) metrics.inc_mem1_ssd2_kept_replicas(kept);
    if (requeued > 0) metrics.inc_mem1_ssd2_requeued(requeued);
    return due.size();
}

void MasterService::ClearSecondMemoryDrops() {
    {
        std::lock_guard<std::mutex> lock(second_memory_drops_mutex_);
        if (second_memory_drops_.empty()) {
            return;
        }
        second_memory_drops_.clear();
        second_memory_drops_.shrink_to_fit();
        second_memory_drop_bytes_ = 0;
    }
    MasterMetricManager::instance().set_mem1_ssd2_drop_pending(0, 0);
}

std::optional<Replica> MasterService::AllocateCrossHostReplica(
    const ScopedAllocatorAccess& allocator_access, uint64_t value_length,
    const Replica& first, const std::set<std::string>& fenced,
    CrossHostAllocFailure& failure) {
    failure = CrossHostAllocFailure::kNoEligibleHost;
    const HostSegmentIndex* segments_by_host =
        allocator_access.GetSegmentsByHost();
    const auto first_names = first.get_segment_names();
    if (segments_by_host == nullptr || first_names.empty() ||
        !first_names[0].has_value()) {
        return std::nullopt;
    }
    // The host of the first replica, which may not be the writer's: random
    // places it anywhere, and local_first falls over to other hosts when
    // the writer's host is full. A segment without a host_id gives none.
    const std::string* first_host = nullptr;
    for (const auto& [host_id, segments] : *segments_by_host) {
        if (segments.contains(*first_names[0])) {
            first_host = &host_id;
            break;
        }
    }
    if (first_host == nullptr) {
        return std::nullopt;
    }

    // Eligible segments, grouped by host. Whether a client offloads can
    // change at runtime (KEYS_ULTRA_LIMIT turns it off), so it is asked each
    // time, once per client.
    const auto& allocator_manager = allocator_access.getAllocatorManager();
    std::unordered_map<UUID, bool, boost::hash<UUID>> offloads;
    std::vector<std::vector<std::string>> hosts;
    for (const auto& [host_id, segments] : *segments_by_host) {
        if (host_id == *first_host) {
            continue;
        }
        std::vector<std::string> eligible;
        for (const auto& [name, segment_ids] : segments) {
            if (segment_ids.empty() || fenced.contains(name) ||
                allocator_manager.getAllocators(name) == nullptr) {
                continue;
            }
            const auto owner = allocator_access.GetOwnerClientId(name);
            if (!owner.has_value()) {
                continue;
            }
            auto offload_it = offloads.find(*owner);
            if (offload_it == offloads.end()) {
                offload_it =
                    offloads
                        .emplace(*owner,
                                 local_ssd_manager_.IsOffloadingEnabled(*owner)
                                     .value_or(false))
                        .first;
            }
            if (offload_it->second) {
                eligible.push_back(name);
            }
        }
        if (!eligible.empty()) {
            hosts.push_back(std::move(eligible));
        }
    }
    if (hosts.empty()) {
        return std::nullopt;
    }
    failure = CrossHostAllocFailure::kNoSpace;

    if (allocation_strategy_type_ == AllocationStrategyType::FREE_RATIO_FIRST ||
        allocation_strategy_type_ ==
            AllocationStrategyType::SSD_FREE_RATIO_FIRST) {
        std::unordered_set<std::string> eligible;
        for (const auto& segments : hosts) {
            eligible.insert(segments.begin(), segments.end());
        }
        std::set<std::string> excluded;
        for (const auto& name : allocator_manager.getNames()) {
            if (!eligible.contains(name)) {
                excluded.insert(name);
            }
        }
        auto result = allocation_strategy_->Allocate(
            allocator_access, value_length, 1, std::vector<std::string>(),
            excluded, ReplicaType::MEMORY);
        if (result.has_value() && !result->empty()) {
            failure = CrossHostAllocFailure::kNone;
            return std::move(result->front());
        }
        return std::nullopt;
    }

    // random and local_first: a host at random, weighted by its memory free
    // ratio. The writer hosts already hold every first replica; favoring the
    // hosts with more room evens out the usage, and weighting rather than
    // taking the freest keeps one suddenly freed host from receiving every
    // second replica. By host, not by segment, so a host with two clients is
    // not picked twice as often, and not in mount or host_id order, which
    // would load a fixed neighbor.
    auto replica =
        AllocateByFreeRatio(allocator_manager, value_length, std::move(hosts));
    if (replica.has_value()) {
        failure = CrossHostAllocFailure::kNone;
    }
    return replica;
}

namespace {

// Free and total bytes of the allocators of segment `name`.
std::pair<uint64_t, uint64_t> SegmentFreeAndCapacity(
    const AllocatorManager& allocator_manager, const std::string& name) {
    const auto* allocators = allocator_manager.getAllocators(name);
    uint64_t free_bytes = 0;
    uint64_t capacity = 0;
    if (allocators == nullptr) {
        return {0, 0};
    }
    for (const auto& allocator : *allocators) {
        if (!allocator) {
            continue;
        }
        const auto total = static_cast<uint64_t>(allocator->capacity());
        const auto used = static_cast<uint64_t>(allocator->size());
        capacity += total;
        free_bytes += total > used ? total - used : 0;
    }
    return {free_bytes, capacity};
}

double FreeRatio(const std::pair<uint64_t, uint64_t>& free_and_capacity) {
    return free_and_capacity.second == 0
               ? 0.0
               : static_cast<double>(free_and_capacity.first) /
                     static_cast<double>(free_and_capacity.second);
}

}  // namespace

std::optional<Replica> MasterService::AllocateByFreeRatio(
    const AllocatorManager& allocator_manager, uint64_t value_length,
    std::vector<std::vector<std::string>> hosts) {
    hosts.erase(
        std::remove_if(hosts.begin(), hosts.end(),
                       [](const auto& segments) { return segments.empty(); }),
        hosts.end());
    while (!hosts.empty()) {
        std::vector<double> host_ratios;
        host_ratios.reserve(hosts.size());
        for (const auto& segments : hosts) {
            uint64_t free_bytes = 0;
            uint64_t capacity = 0;
            for (const auto& name : segments) {
                const auto [segment_free, segment_capacity] =
                    SegmentFreeAndCapacity(allocator_manager, name);
                free_bytes += segment_free;
                capacity += segment_capacity;
            }
            host_ratios.push_back(FreeRatio({free_bytes, capacity}));
        }
        const size_t host = randomWeightedIndex(host_ratios);
        auto& segments = hosts[host];
        while (!segments.empty()) {
            std::vector<double> segment_ratios;
            segment_ratios.reserve(segments.size());
            for (const auto& name : segments) {
                segment_ratios.push_back(
                    FreeRatio(SegmentFreeAndCapacity(allocator_manager, name)));
            }
            const size_t pick = randomWeightedIndex(segment_ratios);
            auto replica = allocation_strategy_->AllocateFrom(
                allocator_manager, value_length, segments[pick]);
            if (replica.has_value()) {
                return std::move(replica.value());
            }
            segments.erase(segments.begin() + static_cast<long>(pick));
        }
        hosts.erase(hosts.begin() + static_cast<long>(host));
    }
    return std::nullopt;
}

void MasterService::RunProtectionStatsStep(
    std::chrono::steady_clock::time_point now) {
    if (!IsDualReplicaMode() || now < protection_stats_next_) {
        return;
    }
    protection_stats_next_ = now + kProtectionStatsShardInterval;
    const auto heartbeat_snapshot = LoadHeartbeatSnapshot();
    const auto wall_now = std::chrono::system_clock::now();
    const auto age_bucket = [&wall_now](const ObjectMetadata& metadata) {
        const auto age = wall_now - metadata.put_start_time;
        if (age < std::chrono::minutes(1)) return 0;
        if (age < std::chrono::minutes(10)) return 1;
        if (age < std::chrono::hours(1)) return 2;
        return 3;
    };
    const auto host_of = [&heartbeat_snapshot](const Replica& replica) {
        if (replica.is_memory_replica()) {
            const auto names = replica.get_segment_names();
            if (heartbeat_snapshot && !names.empty() && names[0].has_value()) {
                auto it = heartbeat_snapshot->host_by_segment.find(*names[0]);
                if (it != heartbeat_snapshot->host_by_segment.end()) {
                    return it->second;
                }
            }
            return ResolveMooncakeHostId(
                replica.get_descriptor()
                    .get_memory_descriptor()
                    .buffer_descriptor.transport_endpoint_);
        }
        if (heartbeat_snapshot) {
            if (auto owner = replica.get_local_disk_client_id();
                owner.has_value()) {
                auto it = heartbeat_snapshot->host_by_client.find(*owner);
                if (it != heartbeat_snapshot->host_by_client.end()) {
                    return it->second;
                }
            }
        }
        return ResolveMooncakeHostId(
            std::string(replica.get_local_disk_endpoint()));
    };
    {
        std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
        MetadataShardAccessorRO shard(this, protection_stats_cursor_);
        for (const auto& [tenant_id, tenant_state] : shard->tenants) {
            const size_t total = tenant_state.metadata.size();
            if (total == 0) {
                continue;
            }
            const size_t sampled =
                std::min(total, kProtectionStatsSamplesPerShard);
            const double weight =
                static_cast<double>(total) / static_cast<double>(sampled);
            size_t visited = 0;
            for (const auto& [key, metadata] : tenant_state.metadata) {
                if (visited++ == sampled) {
                    break;
                }
                std::unordered_set<std::string> hosts;
                std::unordered_set<std::string> disk_hosts;
                bool writing = false;
                for (const auto& replica : metadata.GetAllReplicas()) {
                    if (replica.is_memory_replica() &&
                        replica.is_processing()) {
                        writing = true;
                        break;
                    }
                    if (!IsReplicaReadable(replica) ||
                        !(replica.is_memory_replica() ||
                          replica.is_local_disk_replica())) {
                        continue;
                    }
                    const std::string host = host_of(replica);
                    hosts.insert(host);
                    if (replica.is_local_disk_replica()) {
                        disk_hosts.insert(host);
                    }
                }
                if (writing || hosts.empty()) {
                    continue;
                }
                const int state = disk_hosts.size() >= 2 ? 1
                                  : hosts.size() >= 2    ? 0
                                                         : 2;
                const int age = age_bucket(metadata);
                protection_objects_[state][age] += weight;
                protection_bytes_[state][age] +=
                    weight * static_cast<double>(metadata.size);
            }
        }
    }
    if (++protection_stats_cursor_ < kNumShards) {
        return;
    }
    protection_stats_cursor_ = 0;
    static const std::array<std::string, 3> kStates{"pending", "established",
                                                    "degraded"};
    static const std::array<std::string, 4> kAges{"lt_1m", "1m_10m", "10m_1h",
                                                  "ge_1h"};
    for (size_t state = 0; state < kStates.size(); ++state) {
        for (size_t age = 0; age < kAges.size(); ++age) {
            MasterMetricManager::instance().set_object_protection(
                kStates[state], kAges[age],
                static_cast<int64_t>(protection_objects_[state][age]),
                static_cast<int64_t>(protection_bytes_[state][age]));
        }
    }
    protection_objects_ = {};
    protection_bytes_ = {};
}

bool MasterService::QueueOffloadSource(
    const ObjectIdentity& object_id, Replica& replica,
    std::vector<OffloadingTask::Source>& sources) {
    std::vector<UUID> clients;
    if (!PushOffloadingQueue(object_id, replica, &clients)) {
        return false;
    }
    for (const auto& client_id : clients) {
        replica.inc_refcnt();
        sources.push_back(OffloadingTask::Source{client_id, replica.id()});
    }
    return !clients.empty();
}

bool MasterService::ReleaseOffloadSourceOf(TenantState& tenant_state,
                                           ObjectMetadata* metadata,
                                           const std::string& key,
                                           const UUID& client_id,
                                           const ObjectIdentity& object_id) {
    auto task_it = tenant_state.offloading_tasks.find(key);
    if (task_it == tenant_state.offloading_tasks.end()) {
        return false;
    }
    auto& sources = task_it->second.sources;
    for (auto it = sources.begin(); it != sources.end();) {
        if (it->client_id != client_id) {
            ++it;
            continue;
        }
        if (metadata != nullptr) {
            auto* source = metadata->GetReplicaByID(it->source_id);
            if (source != nullptr) {
                source->dec_refcnt();
                if (it->drop_memory_after) {
                    // Its owner is done with it, written or not: the
                    // object keeps the first replica in memory.
                    DropSecondMemoryReplicaLater(object_id, *metadata,
                                                 it->source_id);
                }
            }
        }
        it = sources.erase(it);
    }
    if (sources.empty()) {
        tenant_state.offloading_tasks.erase(task_it);
    }
    // The offload held its memory replica: a pending object may go back.
    if (metadata != nullptr) {
        ReturnFromPendingIfEvictable(tenant_state.metadata, object_id.tenant_id,
                                     key, *metadata);
    }
    return true;
}

void MasterService::ReleaseAllOffloadSources(ObjectMetadata* metadata,
                                             const OffloadingTask& task) {
    if (metadata == nullptr) {
        return;
    }
    for (const auto& source : task.sources) {
        auto* replica = metadata->GetReplicaByID(source.source_id);
        if (replica != nullptr) {
            replica->dec_refcnt();
        }
    }
}

void MasterService::PruneDepartedOffloadSources(TenantState& tenant_state) {
    for (auto task_it = tenant_state.offloading_tasks.begin();
         task_it != tenant_state.offloading_tasks.end();) {
        auto metadata_it = tenant_state.metadata.find(task_it->first);
        ObjectMetadata* metadata = metadata_it == tenant_state.metadata.end()
                                       ? nullptr
                                       : &metadata_it->second;
        auto& sources = task_it->second.sources;
        for (auto it = sources.begin(); it != sources.end();) {
            Replica* replica = metadata == nullptr
                                   ? nullptr
                                   : metadata->GetReplicaByID(it->source_id);
            if (replica == nullptr) {
                // Removed with its segment; its pin went with it.
                it = sources.erase(it);
                continue;
            }
            if (!local_ssd_manager_.IsOffloadingEnabled(it->client_id)
                     .has_value()) {
                // The client's disk is gone, and its mailbox with it: it will
                // never report.
                replica->dec_refcnt();
                it = sources.erase(it);
                continue;
            }
            ++it;
        }
        if (sources.empty()) {
            task_it = tenant_state.offloading_tasks.erase(task_it);
        } else {
            ++task_it;
        }
    }
}

// Promotion-on-hit

// Push a key into the holder client's promotion mailbox. Resolve the holder
// via the LOCAL_DISK replica's embedded client_id rather than via the
// segment-name reverse lookup.
tl::expected<void, ErrorCode> MasterService::PushPromotionQueue(
    const ObjectIdentity& object_id, Replica& source_replica,
    uint64_t object_size) {
    auto holder_id = source_replica.get_local_disk_client_id();
    if (!holder_id.has_value()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto err = local_ssd_manager_.EnqueuePromotion(
        *holder_id,
        PromotionTaskItem{.tenant_id = object_id.tenant_id.value(),
                          .key = object_id.user_key,
                          .size = static_cast<int64_t>(object_size)});
    if (err == ErrorCode::SEGMENT_NOT_FOUND) {
        // Holder client expired or never registered LocalSSD;
        // the LOCAL_DISK replica will be cleaned up by ClientMonitorFunc on
        // its own schedule.
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }
    return {};
}

// --- Promotion retry candidate helpers ---

void MasterService::DecrementCandidateCount() {
    uint64_t count = promotion_candidate_count_.load(std::memory_order_relaxed);
    while (count > 0) {
        if (promotion_candidate_count_.compare_exchange_weak(
                count, count - 1, std::memory_order_relaxed)) {
            return;
        }
    }
}

void MasterService::EraseCandidate(TenantState& tenant_state,
                                   const std::string& key) {
    if (tenant_state.promotion_candidates.erase(key) > 0) {
        DecrementCandidateCount();
    }
}

void MasterService::EraseCandidate(const ObjectIdentity& object_id) {
    MetadataShardAccessorRW shard(
        this, getMetadataShardIndex(object_id.tenant_id, object_id.user_key));
    auto tenant_it = shard->tenants.find(object_id.tenant_id);
    if (tenant_it == shard->tenants.end()) return;
    EraseCandidate(tenant_it->second, object_id.user_key);
    if (tenant_it->second.Empty()) {
        shard->tenants.erase(tenant_it);
    }
}

void MasterService::RecordOrUpdateCandidate(TenantState& tenant_state,
                                            const std::string& key,
                                            uint8_t sketch_score,
                                            PromotionCandidateReason reason,
                                            ErrorCode last_error,
                                            uint32_t execution_failures) {
    const auto now = std::chrono::steady_clock::now();
    auto it = tenant_state.promotion_candidates.find(key);
    if (it != tenant_state.promotion_candidates.end()) {
        // Update existing entry: refresh last_seen, reset
        // retry_after/retry_count. execution_failures is intentionally NOT
        // updated here: a read refresh is new demand signal and may extend
        // the budget, but it must not erase the failure history of this
        // admission chain.
        it->second.last_seen = now;
        it->second.last_reason = reason;
        it->second.last_error = last_error;
        if (sketch_score > it->second.sketch_score) {
            it->second.sketch_score = sketch_score;
        }
        it->second.retry_after = now;
        it->second.retry_count = 0;
        return;
    }

    // Reserve a slot in the global candidate limit.
    uint64_t count = promotion_candidate_count_.load(std::memory_order_relaxed);
    while (count < kPromotionCandidateLimit) {
        if (promotion_candidate_count_.compare_exchange_weak(
                count, count + 1, std::memory_order_relaxed)) {
            break;
        }
    }
    if (count >= kPromotionCandidateLimit) {
        VLOG(1) << "promotion_candidate_dropped key=" << key
                << " reason=global_limit";
        MasterMetricManager::instance().inc_promotion_candidate_dropped_limit();
        return;
    }

    auto [emplace_it, inserted] = tenant_state.promotion_candidates.emplace(
        key, PromotionCandidate{.sketch_score = sketch_score,
                                .first_seen = now,
                                .last_seen = now,
                                .retry_after = now,
                                .last_reason = reason,
                                .last_error = last_error,
                                .retry_count = 0,
                                .execution_failures = execution_failures});
    if (inserted) {
        MasterMetricManager::instance().inc_promotion_candidate_recorded();
        VLOG(1) << "promotion_candidate_recorded key=" << key;
    } else {
        DecrementCandidateCount();
    }
}

std::chrono::milliseconds MasterService::CandidateBackoff(
    uint32_t retry_count) const {
    uint64_t backoff_ms =
        static_cast<uint64_t>(kPromotionCandidateInitialBackoff.count());
    for (uint32_t i = 1; i < retry_count; ++i) {
        backoff_ms = std::min<uint64_t>(
            backoff_ms * 2,
            static_cast<uint64_t>(kPromotionCandidateMaxBackoff.count()));
    }
    return std::chrono::milliseconds(backoff_ms);
}

bool MasterService::IsTransientResult(PromotionQueueResult result) const {
    return result == PromotionQueueResult::kWatermarkRejected ||
           result == PromotionQueueResult::kQueueCapRejected ||
           result == PromotionQueueResult::kPushFailed;
}

void MasterService::BackoffCandidate(const ObjectIdentity& object_id,
                                     PromotionQueueResult result) {
    const auto now = std::chrono::steady_clock::now();
    MetadataShardAccessorRW shard(
        this, getMetadataShardIndex(object_id.tenant_id, object_id.user_key));
    auto tenant_it = shard->tenants.find(object_id.tenant_id);
    if (tenant_it == shard->tenants.end()) return;
    auto& tenant_state = tenant_it->second;
    auto candidate_it =
        tenant_state.promotion_candidates.find(object_id.user_key);
    if (candidate_it == tenant_state.promotion_candidates.end()) return;

    auto& c = candidate_it->second;
    c.retry_count++;
    if (result == PromotionQueueResult::kWatermarkRejected) {
        c.last_reason = PromotionCandidateReason::kWatermark;
        c.last_error = ErrorCode::OK;
    } else if (result == PromotionQueueResult::kQueueCapRejected) {
        c.last_reason = PromotionCandidateReason::kQueueCap;
        c.last_error = ErrorCode::OK;
    } else {
        c.last_reason = PromotionCandidateReason::kPushFailed;
    }

    const bool ttl_expired = now - c.last_seen >= kPromotionCandidateTtl;
    if (ttl_expired || c.retry_count >= kPromotionCandidateMaxRetries) {
        VLOG(1) << "promotion_candidate_gave_up key=" << object_id.user_key
                << " retries=" << c.retry_count;
        EraseCandidate(tenant_state, object_id.user_key);
        MasterMetricManager::instance()
            .inc_promotion_candidate_expired_evaluated();
    } else {
        c.retry_after = now + CandidateBackoff(c.retry_count);
    }

    if (tenant_state.Empty()) {
        shard->tenants.erase(tenant_it);
    }
}

void MasterService::ClearCandidatesForReload() {
    for (size_t i = 0; i < kNumShards; ++i) {
        MetadataShardAccessorRW shard(this, i);
        for (auto& [tenant_id, tenant_state] : shard->tenants) {
            (void)tenant_id;
            tenant_state.promotion_candidates.clear();
        }
    }
    promotion_candidate_count_.store(0, std::memory_order_relaxed);
    promotion_retry_cursor_.store(0, std::memory_order_relaxed);
    promotion_in_flight_.store(0, std::memory_order_relaxed);
}

size_t MasterService::RunPromotionCandidateRetry() {
    return RunPromotionCandidateRetry(kPromotionRetryShardBatch);
}

size_t MasterService::RunPromotionCandidateRetryForTesting() {
    return RunPromotionCandidateRetry(kNumShards);
}

size_t MasterService::CountCandidatesForTesting(const TenantId& tenant_id) {
    size_t count = 0;
    std::shared_lock<std::shared_mutex> lock(snapshot_mutex_);
    for (size_t i = 0; i < kNumShards; i++) {
        MetadataShardAccessorRO shard(this, i);
        auto it = shard->tenants.find(tenant_id);
        if (it != shard->tenants.end()) {
            count += it->second.promotion_candidates.size();
        }
    }
    return count;
}

void MasterService::ResetCandidateBackoffsForTesting() {
    const auto epoch = std::chrono::steady_clock::time_point{};
    for (size_t i = 0; i < kNumShards; i++) {
        MetadataShardAccessorRW shard(this, i);
        for (auto& [tenant_id, tenant_state] : shard->tenants) {
            (void)tenant_id;
            for (auto& [key, candidate] : tenant_state.promotion_candidates) {
                (void)key;
                candidate.retry_after = epoch;
            }
        }
    }
}

size_t MasterService::RunPromotionCandidateRetry(size_t max_shards_to_scan) {
    if (!promotion_on_hit_ ||
        promotion_candidate_count_.load(std::memory_order_relaxed) == 0) {
        return 0;
    }

    const auto now = std::chrono::steady_clock::now();
    std::vector<ObjectIdentity> due_candidates;
    due_candidates.reserve(kPromotionRetryBatchSize);

    const size_t shards_to_scan = std::min(max_shards_to_scan, kNumShards);
    if (shards_to_scan == 0) return 0;
    const size_t start_shard = promotion_retry_cursor_.fetch_add(
                                   shards_to_scan, std::memory_order_relaxed) %
                               kNumShards;

    {
        std::shared_lock<std::shared_mutex> snap_lock(snapshot_mutex_);
        for (size_t scanned = 0;
             scanned < shards_to_scan &&
             due_candidates.size() < kPromotionRetryBatchSize;
             ++scanned) {
            const size_t i = (start_shard + scanned) % kNumShards;
            MetadataShardAccessorRW shard(this, i);
            for (auto tenant_it = shard->tenants.begin();
                 tenant_it != shard->tenants.end() &&
                 due_candidates.size() < kPromotionRetryBatchSize;) {
                auto& tenant_state = tenant_it->second;
                for (auto cit = tenant_state.promotion_candidates.begin();
                     cit != tenant_state.promotion_candidates.end() &&
                     due_candidates.size() < kPromotionRetryBatchSize;) {
                    const auto& key = cit->first;
                    auto& c = cit->second;

                    const bool ttl_expired =
                        now - c.last_seen >= kPromotionCandidateTtl;
                    if (ttl_expired ||
                        c.retry_count >= kPromotionCandidateMaxRetries) {
                        VLOG(1) << "promotion_candidate_expired key=" << key
                                << " retry_count=" << c.retry_count;
                        const uint32_t saved_retry_count = c.retry_count;
                        cit = tenant_state.promotion_candidates.erase(cit);
                        DecrementCandidateCount();
                        // retry_count == 0: scheduler never reached this
                        // candidate before TTL elapsed — scan budget was
                        // too small. retry_count > 0: scheduler evaluated
                        // it but gave up after retries or TTL.
                        if (saved_retry_count == 0) {
                            MasterMetricManager::instance()
                                .inc_promotion_candidate_expired_unevaluated();
                        } else {
                            MasterMetricManager::instance()
                                .inc_promotion_candidate_expired_evaluated();
                        }
                        continue;
                    }
                    if (c.retry_after > now) {
                        ++cit;
                        continue;
                    }

                    // Quick pre-filter under shard lock to avoid adding
                    // candidates that are obviously ineligible.
                    auto meta_it = tenant_state.metadata.find(key);
                    if (meta_it == tenant_state.metadata.end() ||
                        !meta_it->second.IsValid() ||
                        tenant_state.processing_keys.count(key) > 0 ||
                        tenant_state.promotion_tasks.count(key) > 0 ||
                        meta_it->second.HasReplica(
                            &Replica::fn_is_memory_replica) ||
                        !meta_it->second.HasReplica(
                            [this](const Replica& replica) {
                                return IsValidLocalDiskReplica(replica);
                            })) {
                        cit = tenant_state.promotion_candidates.erase(cit);
                        DecrementCandidateCount();
                        continue;
                    }

                    due_candidates.push_back(ObjectIdentity{
                        .tenant_id = tenant_it->first, .user_key = key});
                    ++cit;
                }

                if (tenant_state.Empty()) {
                    tenant_it = shard->tenants.erase(tenant_it);
                } else {
                    ++tenant_it;
                }
            }
        }
    }

    size_t queued = 0;
    {
        std::shared_lock<std::shared_mutex> snap_lock(snapshot_mutex_);
        for (const auto& object_id : due_candidates) {
            const auto result =
                TryPushPromotionQueue(object_id, /*record_candidate=*/false);
            if (result == PromotionQueueResult::kQueued) {
                queued++;
                MasterMetricManager::instance()
                    .inc_promotion_candidate_admitted();
            } else if (IsTransientResult(result)) {
                MasterMetricManager::instance()
                    .inc_promotion_candidate_admission_rejected();
                BackoffCandidate(object_id, result);
            } else {
                EraseCandidate(object_id);
            }
        }
    }

    return queued;
}

bool MasterService::DynamicReplicationEnabled() const {
    return dynamic_replication_mode_ != DynamicReplicationMode::kOff;
}

uint64_t MasterService::DynamicReplicationStableScore(
    const std::string& key, const std::string& segment) {
    uint64_t hash = 1469598103934665603ULL;
    auto mix = [&hash](std::string_view value) {
        for (const unsigned char c : value) {
            hash ^= c;
            hash *= 1099511628211ULL;
        }
        hash ^= 0xff;
        hash *= 1099511628211ULL;
    };
    mix(key);
    mix(segment);
    return hash;
}

bool MasterService::DynamicReplicationEnforce() const {
    return dynamic_replication_mode_ == DynamicReplicationMode::kEnforce;
}

uint32_t MasterService::DynamicReplicationAdmissionMinHits() const {
    const double hits = std::ceil(dynamic_replication_admission_qps_threshold_ *
                                  dynamic_replication_heat_window_seconds_);
    return std::max<uint32_t>(1, static_cast<uint32_t>(hits));
}

void MasterService::CleanupDynamicReplicationWindowsLocked(
    std::chrono::steady_clock::time_point now, std::chrono::seconds window) {
    size_t scanned = 0;
    while (scanned < kDynamicReplicationWindowCleanupBudget &&
           !dynamic_replication_window_order_.empty()) {
        auto key = std::move(dynamic_replication_window_order_.front());
        dynamic_replication_window_order_.pop_front();
        auto it = dynamic_replication_windows_.find(key);
        if (it != dynamic_replication_windows_.end()) {
            if (now - it->second.window_start > window * 2) {
                dynamic_replication_windows_.erase(it);
            } else {
                dynamic_replication_window_order_.push_back(std::move(key));
            }
        }
        scanned++;
    }
}

bool MasterService::ObserveDynamicReplicationAccess(
    const ObjectIdentity& object_id) {
    if (!DynamicReplicationEnabled()) {
        return false;
    }
    const auto now = std::chrono::steady_clock::now();
    const auto window =
        std::chrono::seconds(dynamic_replication_heat_window_seconds_);
    const auto admission_key =
        object_id.tenant_id.MakeScopedKey(object_id.user_key);

    std::lock_guard<std::mutex> lock(dynamic_replication_mutex_);
    if (dynamic_replication_windows_.size() >=
            kDynamicReplicationWindowEntryLimit &&
        now >= dynamic_replication_next_window_cleanup_) {
        dynamic_replication_next_window_cleanup_ =
            now + kDynamicReplicationWindowCleanupInterval;
        CleanupDynamicReplicationWindowsLocked(now, window);
    }

    auto counter_it = dynamic_replication_windows_.find(admission_key);
    if (counter_it == dynamic_replication_windows_.end()) {
        if (dynamic_replication_windows_.size() >=
            kDynamicReplicationWindowEntryLimit) {
            return false;
        }
        counter_it = dynamic_replication_windows_
                         .emplace(admission_key, DynamicReplicationWindow{})
                         .first;
        dynamic_replication_window_order_.push_back(admission_key);
    }

    auto& counter = counter_it->second;
    if (counter.window_start.time_since_epoch().count() == 0 ||
        now - counter.window_start >= window) {
        counter.window_start = now;
        counter.hits = 0;
    }
    counter.hits++;
    return counter.hits == DynamicReplicationAdmissionMinHits();
}

bool MasterService::DynamicReplicationHeatAdmitted(
    const ObjectIdentity& object_id) {
    if (!DynamicReplicationEnabled()) {
        return false;
    }
    const auto now = std::chrono::steady_clock::now();
    const auto window =
        std::chrono::seconds(dynamic_replication_heat_window_seconds_);
    const auto admission_key =
        object_id.tenant_id.MakeScopedKey(object_id.user_key);

    std::lock_guard<std::mutex> lock(dynamic_replication_mutex_);
    auto counter_it = dynamic_replication_windows_.find(admission_key);
    if (counter_it == dynamic_replication_windows_.end()) {
        return false;
    }
    const auto& counter = counter_it->second;
    if (counter.window_start.time_since_epoch().count() == 0 ||
        now - counter.window_start >= window) {
        return false;
    }
    return counter.hits >= DynamicReplicationAdmissionMinHits();
}

void MasterService::MaybeQueueDynamicReplicaProposal(
    const ObjectIdentity& object_id) {
    if (!ObserveDynamicReplicationAccess(object_id)) {
        return;
    }
    if (dynamic_replication_mode_ == DynamicReplicationMode::kObserve) {
        VLOG(1) << "dynamic_replication_observe_would_propose key="
                << object_id.user_key;
        return;
    }
    if (!DynamicReplicationEnforce()) {
        return;
    }
    EnqueueDynamicReplicaProposal(object_id);
}

void MasterService::EnqueueDynamicReplicaProposal(
    const ObjectIdentity& object_id) {
    const auto scoped_key =
        object_id.tenant_id.MakeScopedKey(object_id.user_key);
    std::lock_guard<std::mutex> lock(dynamic_replication_admission_mutex_);
    if (dynamic_replication_admission_queued_.contains(scoped_key) ||
        dynamic_replication_admission_queue_.size() >=
            kDynamicReplicationAdmissionQueueLimit) {
        return;
    }
    dynamic_replication_admission_queue_.push(object_id);
    dynamic_replication_admission_queued_.insert(scoped_key);
    dynamic_replication_admission_cv_.notify_one();
}

void MasterService::TrySubmitDynamicReplicaProposal(
    const ObjectIdentity& object_id) {
    if (!DynamicReplicationEnforce() ||
        !DynamicReplicationHeatAdmitted(object_id)) {
        return;
    }

    ReplicaActionProposal proposal;
    proposal.action = ReplicaActionType::ADD;
    proposal.proposal_id = generate_uuid();
    proposal.tenant_id = object_id.tenant_id.value();
    proposal.key = object_id.user_key;
    proposal.expire_at_ms_epoch =
        DynamicReplicationNowMs() + kDynamicReplicationLeaseTtl.count();

    auto lease = SubmitReplicaActionProposalLocked(proposal);
    if (!lease.has_value()) {
        VLOG(1) << "dynamic_replication_auto_proposal_rejected key="
                << object_id.user_key << ", error_code=" << lease.error();
    }
}

void MasterService::DynamicReplicationAdmissionThreadFunc() {
    VLOG(1) << "action=dynamic_replication_admission_thread_started";
    while (dynamic_replication_admission_running_) {
        std::vector<ObjectIdentity> batch;
        {
            std::unique_lock<std::mutex> lock(
                dynamic_replication_admission_mutex_);
            dynamic_replication_admission_cv_.wait_for(
                lock,
                std::chrono::milliseconds(
                    kDynamicReplicationAdmissionThreadSleepMs),
                [&] {
                    return !dynamic_replication_admission_running_.load() ||
                           !dynamic_replication_admission_queue_.empty();
                });
            if (!dynamic_replication_admission_running_) {
                break;
            }
            while (!dynamic_replication_admission_queue_.empty() &&
                   batch.size() < kDynamicReplicationAdmissionBatchSize) {
                auto object_id =
                    std::move(dynamic_replication_admission_queue_.front());
                dynamic_replication_admission_queue_.pop();
                dynamic_replication_admission_queued_.erase(
                    object_id.tenant_id.MakeScopedKey(object_id.user_key));
                batch.push_back(std::move(object_id));
            }
        }
        for (const auto& object_id : batch) {
            std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
            TrySubmitDynamicReplicaProposal(object_id);
        }
    }
    VLOG(1) << "action=dynamic_replication_admission_thread_stopped";
}

uint64_t MasterService::DynamicReplicationVersionEpoch(
    const ObjectMetadata& metadata) const {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            metadata.put_start_time.time_since_epoch())
            .count());
}

int64_t MasterService::DynamicReplicationNowMs() {
    return static_cast<int64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
}

void MasterService::ClearDynamicReplicationStateForKey(
    TenantState& tenant_state, const std::string& key) {
    tenant_state.dynamic_replication_pending.erase(key);
    tenant_state.dynamic_replication_cooldowns.erase(key);
    for (auto it = tenant_state.dynamic_replication_leases.begin();
         it != tenant_state.dynamic_replication_leases.end();) {
        if (it->second.key == key) {
            it = tenant_state.dynamic_replication_leases.erase(it);
        } else {
            ++it;
        }
    }
}

void MasterService::CleanupExpiredDynamicReplicationState() {
    if (!DynamicReplicationEnabled()) {
        return;
    }
    const int64_t now_ms = DynamicReplicationNowMs();
    for (size_t i = 0; i < kNumShards; i++) {
        MetadataShardAccessorRW shard(this, i);
        for (auto tenant_it = shard->tenants.begin();
             tenant_it != shard->tenants.end();) {
            auto& tenant_state = tenant_it->second;
            std::vector<std::string> expired_pending_keys;
            for (const auto& [key, pending] :
                 tenant_state.dynamic_replication_pending) {
                if (pending.expire_at_ms_epoch < now_ms) {
                    expired_pending_keys.push_back(key);
                }
            }
            for (const auto& key : expired_pending_keys) {
                auto pending_it =
                    tenant_state.dynamic_replication_pending.find(key);
                if (pending_it !=
                    tenant_state.dynamic_replication_pending.end()) {
                    task_manager_.get_write_access().fail_task_if_pending(
                        pending_it->second.task_id,
                        "dynamic replica lease expired");
                }
                ClearDynamicReplicationStateForKey(tenant_state, key);
            }
            for (auto lease_it =
                     tenant_state.dynamic_replication_leases.begin();
                 lease_it != tenant_state.dynamic_replication_leases.end();) {
                if (lease_it->second.expire_at_ms_epoch < now_ms) {
                    lease_it =
                        tenant_state.dynamic_replication_leases.erase(lease_it);
                } else {
                    ++lease_it;
                }
            }
            if (tenant_state.Empty()) {
                tenant_it = shard->tenants.erase(tenant_it);
            } else {
                ++tenant_it;
            }
        }
    }
}

bool MasterService::HasDynamicReplicationPending(TenantState& tenant_state,
                                                 const std::string& key) {
    auto it = tenant_state.dynamic_replication_pending.find(key);
    if (it == tenant_state.dynamic_replication_pending.end()) {
        return false;
    }
    if (it->second.expire_at_ms_epoch >= DynamicReplicationNowMs()) {
        return true;
    }
    ClearDynamicReplicationStateForKey(tenant_state, key);
    return false;
}

std::optional<MasterService::DynamicReplicaPlan>
MasterService::SelectDynamicReplicaPlan(
    const std::string& object_key, const ObjectMetadata& metadata,
    const std::optional<std::string>& preferred_target_segment,
    std::string target_domain) {
    std::unordered_set<std::string> existing_segments;
    std::unordered_set<std::string> existing_hosts;
    std::vector<std::string> source_segments;
    size_t memory_replicas = 0;

    ScopedSegmentAccess segment_access = segment_manager_.getSegmentAccess();
    std::vector<std::pair<Segment, UUID>> segments;
    if (segment_access.GetAllSegments(segments) != ErrorCode::OK) {
        return std::nullopt;
    }
    std::unordered_map<std::string, Segment> segments_by_name;
    for (const auto& [segment, client_id] : segments) {
        (void)client_id;
        segments_by_name.emplace(segment.name, segment);
    }

    metadata.VisitReplicas(
        [this](const Replica& replica) {
            return IsReplicaReadable(replica) && replica.is_memory_replica();
        },
        [&](const Replica& replica) {
            memory_replicas++;
            for (const auto& segment_name : replica.get_segment_names()) {
                if (!segment_name.has_value()) {
                    continue;
                }
                existing_segments.insert(*segment_name);
                source_segments.push_back(*segment_name);
                auto segment_it = segments_by_name.find(*segment_name);
                if (segment_it != segments_by_name.end() &&
                    !segment_it->second.host_id.empty()) {
                    existing_hosts.insert(segment_it->second.host_id);
                }
            }
        });

    if (source_segments.empty() || memory_replicas == 0 ||
        memory_replicas >= dynamic_replication_max_memory_replicas_) {
        return std::nullopt;
    }

    std::sort(source_segments.begin(), source_segments.end());
    source_segments.erase(
        std::unique(source_segments.begin(), source_segments.end()),
        source_segments.end());
    const std::string source_segment = *std::min_element(
        source_segments.begin(), source_segments.end(),
        [&](const auto& lhs, const auto& rhs) {
            return DynamicReplicationStableScore(object_key, lhs) <
                   DynamicReplicationStableScore(object_key, rhs);
        });

    // Not on a sub-healthy client's segment (client-state.md 3.1), the
    // proposal's preferred one neither: the master picks the target.
    const auto fencing = LoadFencingSnapshot();
    auto is_valid_target = [&](const Segment& segment) {
        if (existing_segments.contains(segment.name) ||
            !segment_access.IsSegmentAllocatable(segment.name) ||
            (fencing != nullptr &&
             fencing->fenced_segments.contains(segment.name))) {
            return false;
        }
        size_t used = 0;
        size_t capacity = 0;
        if (segment_access.QuerySegments(segment.name, used, capacity) !=
                ErrorCode::OK ||
            capacity == 0 || used >= capacity ||
            capacity - used < metadata.size) {
            return false;
        }
        const double util_after = static_cast<double>(used + metadata.size) /
                                  static_cast<double>(capacity);
        return util_after < kDynamicReplicationTargetHighWatermark;
    };

    auto target_score = [&](const Segment& segment) {
        size_t used = 0;
        size_t capacity = 0;
        if (segment_access.QuerySegments(segment.name, used, capacity) !=
                ErrorCode::OK ||
            capacity == 0) {
            return std::tuple<bool, double, uint64_t>(
                false, std::numeric_limits<double>::max(),
                std::numeric_limits<uint64_t>::max());
        }
        const bool different_host = segment.host_id.empty() ||
                                    existing_hosts.empty() ||
                                    !existing_hosts.contains(segment.host_id);
        const double util =
            static_cast<double>(used) / static_cast<double>(capacity);
        return std::tuple<bool, double, uint64_t>(
            different_host, util,
            DynamicReplicationStableScore(object_key, segment.name));
    };

    std::optional<std::string> target_segment;
    if (preferred_target_segment.has_value()) {
        const auto preferred = std::find_if(
            segments.begin(), segments.end(), [&](const auto& entry) {
                return entry.first.name == *preferred_target_segment;
            });
        if (preferred != segments.end() && is_valid_target(preferred->first)) {
            target_segment = preferred->first.name;
        }
    }
    if (!target_segment.has_value()) {
        std::optional<std::tuple<bool, double, uint64_t>> best_score;
        for (const auto& [segment, client_id] : segments) {
            (void)client_id;
            if (!is_valid_target(segment)) {
                continue;
            }
            const auto score = target_score(segment);
            if (!best_score.has_value() ||
                std::get<0>(score) > std::get<0>(*best_score) ||
                (std::get<0>(score) == std::get<0>(*best_score) &&
                 std::get<1>(score) < std::get<1>(*best_score)) ||
                (std::get<0>(score) == std::get<0>(*best_score) &&
                 std::get<1>(score) == std::get<1>(*best_score) &&
                 std::get<2>(score) < std::get<2>(*best_score))) {
                best_score = score;
                target_segment = segment.name;
            }
        }
    }

    if (!target_segment.has_value()) {
        return std::nullopt;
    }
    return DynamicReplicaPlan{.source_segment = source_segment,
                              .target_segment = *target_segment,
                              .target_domain = std::move(target_domain)};
}

tl::expected<ReplicaActionLease, ErrorCode>
MasterService::SubmitReplicaActionProposal(
    const ReplicaActionProposal& proposal) {
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    return SubmitReplicaActionProposalLocked(proposal);
}

tl::expected<ReplicaActionLease, ErrorCode>
MasterService::SubmitReplicaActionProposalLocked(
    const ReplicaActionProposal& proposal) {
    if (!DynamicReplicationEnforce()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (proposal.action != ReplicaActionType::ADD || proposal.key.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (proposal.proposal_id == UUID{0, 0}) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!proposal.requester_domain.empty() || !proposal.target_domain.empty()) {
        // Domain-aware admission and placement are reserved for the next stage.
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const int64_t now_ms = DynamicReplicationNowMs();
    if (proposal.expire_at_ms_epoch > 0 &&
        proposal.expire_at_ms_epoch < now_ms) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto normalized_tenant_result =
        ResolveTenantIdForWrite(TenantId(proposal.tenant_id));
    if (!normalized_tenant_result) {
        return tl::make_unexpected(normalized_tenant_result.error());
    }
    ObjectIdentity object_id{std::move(normalized_tenant_result.value()),
                             proposal.key};
    const UUID proposal_id = proposal.proposal_id;

    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    auto& tenant_state = accessor.GetTenantState();
    auto lease_it = tenant_state.dynamic_replication_leases.find(proposal_id);
    if (lease_it != tenant_state.dynamic_replication_leases.end()) {
        if (lease_it->second.expire_at_ms_epoch >= now_ms) {
            const auto& lease = lease_it->second;
            const bool same_request =
                lease.action == proposal.action &&
                lease.tenant_id == object_id.tenant_id.value() &&
                lease.key == object_id.user_key &&
                (proposal.observed_version_epoch == 0 ||
                 lease.version_epoch == proposal.observed_version_epoch) &&
                (!proposal.preferred_target_segment.has_value() ||
                 lease.target_segment == *proposal.preferred_target_segment) &&
                (proposal.target_domain.empty() ||
                 lease.target_domain == proposal.target_domain);
            if (!same_request) {
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            return lease_it->second;
        }
        tenant_state.dynamic_replication_leases.erase(lease_it);
    }

    if (!DynamicReplicationHeatAdmitted(object_id)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto cooldown_it =
        tenant_state.dynamic_replication_cooldowns.find(object_id.user_key);
    if (cooldown_it != tenant_state.dynamic_replication_cooldowns.end()) {
        const auto now = std::chrono::steady_clock::now();
        if (cooldown_it->second > now) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        tenant_state.dynamic_replication_cooldowns.erase(cooldown_it);
    }

    if (accessor.InProcessing() || accessor.HasReplicationTask() ||
        HasDynamicReplicationPending(tenant_state, object_id.user_key)) {
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_REPLICATION_TASK);
    }

    auto& metadata = accessor.Get();
    if (proposal.observed_version_epoch != 0 &&
        proposal.observed_version_epoch !=
            DynamicReplicationVersionEpoch(metadata)) {
        return tl::make_unexpected(ErrorCode::INVALID_VERSION);
    }
    if (proposal.object_size_bytes != 0 &&
        proposal.object_size_bytes != metadata.size) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (metadata.DynamicReplicationRecreateBlocked(
            std::chrono::steady_clock::now())) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    auto plan = SelectDynamicReplicaPlan(
        object_id.user_key, metadata, proposal.preferred_target_segment,
        proposal.target_domain);
    if (!plan.has_value()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    const UUID lease_id = generate_uuid();
    const uint64_t version_epoch = DynamicReplicationVersionEpoch(metadata);
    const int64_t server_deadline_ms =
        now_ms + kDynamicReplicationLeaseTtl.count();
    const int64_t lease_expire_at_ms_epoch =
        proposal.expire_at_ms_epoch > 0
            ? std::min(proposal.expire_at_ms_epoch, server_deadline_ms)
            : server_deadline_ms;

    ReplicaActionLease lease;
    lease.proposal_id = proposal_id;
    lease.lease_id = lease_id;
    lease.action = ReplicaActionType::ADD;
    lease.tenant_id = object_id.tenant_id.value();
    lease.key = object_id.user_key;
    lease.source_segment = plan->source_segment;
    lease.target_segment = plan->target_segment;
    lease.target_domain = plan->target_domain;
    lease.version_epoch = version_epoch;
    lease.expire_at_ms_epoch = lease_expire_at_ms_epoch;

    tenant_state.dynamic_replication_pending[object_id.user_key] =
        DynamicReplicaPending{.proposal_id = proposal_id,
                              .lease_id = lease.lease_id,
                              .source_segment = lease.source_segment,
                              .target_segment = lease.target_segment,
                              .target_domain = lease.target_domain,
                              .version_epoch = lease.version_epoch,
                              .expire_at_ms_epoch = lease.expire_at_ms_epoch,
                              .task_id = UUID{}};

    auto task =
        SubmitDynamicReplicaCopyTask(object_id, *plan, lease_id, version_epoch);
    if (!task.has_value()) {
        ClearDynamicReplicationStateForKey(tenant_state, object_id.user_key);
        return tl::make_unexpected(task.error());
    }

    lease.task_id = task.value();
    tenant_state.dynamic_replication_pending[object_id.user_key].task_id =
        lease.task_id;
    tenant_state.dynamic_replication_leases[proposal_id] = lease;
    tenant_state.dynamic_replication_cooldowns[object_id.user_key] =
        std::chrono::steady_clock::now() + kDynamicReplicationActionCooldown;
    return lease;
}

tl::expected<UUID, ErrorCode> MasterService::SubmitDynamicReplicaCopyTask(
    const ObjectIdentity& object_id, const DynamicReplicaPlan& plan,
    const UUID& lease_id, uint64_t version_epoch) {
    ScopedSegmentAccess segment_access = segment_manager_.getSegmentAccess();
    UUID source_client;
    ErrorCode error = segment_access.GetClientIdBySegmentName(
        plan.source_segment, source_client);
    if (error != ErrorCode::OK) {
        return tl::make_unexpected(error);
    }
    return task_manager_.get_write_access()
        .submit_task_typed<TaskType::REPLICA_COPY>(
            source_client,
            {.tenant_id = object_id.tenant_id.value(),
             .key = object_id.user_key,
             .source = plan.source_segment,
             .targets = {plan.target_segment},
             .dynamic_replication_lease_id_high = lease_id.first,
             .dynamic_replication_lease_id_low = lease_id.second,
             .dynamic_replication_version_epoch = version_epoch});
}

MasterService::PromotionQueueResult MasterService::TryPushPromotionQueue(
    const ObjectIdentity& object_id, bool record_candidate) {
    if (!promotion_on_hit_ || !promotion_sketch_) {
        return PromotionQueueResult::kDisabled;
    }
    const auto& key = object_id.user_key;
    const auto admission_key = object_id.tenant_id.MakeScopedKey(key);

    // Frequency gate: bump and compare against the threshold. The sketch
    // returns uint8_t (saturating at 255); promotion_admission_threshold_
    // is clamped into [1, 255] at config parse time (see master.cpp), so
    // direct comparison is well-defined and threshold=0 (which would
    // bypass the gate entirely since freq is uint8_t) cannot reach here.
    const uint8_t freq = promotion_sketch_->increment(admission_key);
    if (freq < promotion_admission_threshold_) {
        MasterMetricManager::instance().inc_promotion_rejected_frequency();
        return PromotionQueueResult::kFrequencyRejected;
    }

    // Watermark gate: don't promote if DRAM is already under eviction
    // pressure. The check is best-effort (state can change between this
    // sample and the actual allocation in PromotionAllocStart).
    const double used_ratio = segment_manager_.GetMemoryUsage().used_ratio();
    if (used_ratio >= eviction_high_watermark_ratio_) {
        MasterMetricManager::instance().inc_promotion_rejected_watermark();
        if (record_candidate) {
            MetadataAccessorRW accessor(this, object_id);
            if (accessor.Exists()) {
                RecordOrUpdateCandidate(accessor.GetTenantState(), key, freq,
                                        PromotionCandidateReason::kWatermark,
                                        ErrorCode::OK);
            }
        }
        return PromotionQueueResult::kWatermarkRejected;
    }

    // Acquire a fresh RW shard accessor for dedup, refcnt-pin, and task
    // record. Safe to call here because GetReplicaList has already released
    // its RO accessor.
    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        return PromotionQueueResult::kNotFound;
    }
    auto& metadata = accessor.Get();
    auto& tenant_state = accessor.GetTenantState();

    // A primary Put/Upsert owns all PROCESSING replicas while the key is in
    // processing_keys. Promotion must not establish a second owner.
    if (accessor.InProcessing()) {
        EraseCandidate(tenant_state, key);
        return PromotionQueueResult::kAlreadyInFlight;
    }

    // Dedup: don't queue twice if a promotion is already in flight or if a
    // MEMORY replica has appeared since GetReplicaList observed only-disk.
    if (tenant_state.promotion_tasks.count(key) > 0) {
        // A read hit an already in-flight promotion: re-mark the queued
        // entry's recency so the next heartbeat delivers it ahead of stale
        // admissions. No-op if the heartbeat already took the entry (the
        // promotion is executing) or the holder's mailbox is gone.
        local_ssd_manager_.TouchPromotion(
            tenant_state.promotion_tasks.at(key).holder_id, object_id.tenant_id,
            key);
        EraseCandidate(tenant_state, key);
        return PromotionQueueResult::kAlreadyInFlight;
    }
    if (metadata.HasReplica(&Replica::fn_is_memory_replica)) {
        EraseCandidate(tenant_state, key);
        return PromotionQueueResult::kMemoryReplicaPresent;
    }

    // Find the LOCAL_DISK source replica; one whose owner is being cleaned
    // up would queue the task on a client that has left.
    // Nor one of a degraded EC owner (7.1): it is gone, only decoded.
    Replica* source = nullptr;
    metadata.VisitReplicas(
        [this](const Replica& r) {
            return IsValidLocalDiskReplica(r) && !IsExpiredReplica(r);
        },
        [&source](Replica& r) {
            if (source == nullptr) source = &r;
        });
    if (source == nullptr) {
        EraseCandidate(tenant_state, key);
        return PromotionQueueResult::kNoLocalDiskSource;
    }

    // Cap gate: read the cluster-wide in-flight count. Soft cap — a
    // benign TOCTOU race between this load and the emplace below can let
    // a few extra tasks slip in, but the per-shard mutex already
    // serializes inserts within a shard and the dedup gate above prevents
    // duplicate work, so the worst case is N concurrent inserters across
    // distinct shards each admitting one extra task. Atomic load is
    // relaxed because the value is purely advisory.
    if (promotion_in_flight_.load(std::memory_order_relaxed) >=
        promotion_queue_limit_) {
        MasterMetricManager::instance().inc_promotion_rejected_cap();
        if (record_candidate) {
            RecordOrUpdateCandidate(tenant_state, key, freq,
                                    PromotionCandidateReason::kQueueCap,
                                    ErrorCode::OK);
        }
        return PromotionQueueResult::kQueueCapRejected;
    }

    // Pin the source replica.
    source->inc_refcnt();
    const uint64_t object_size =
        source->get_local_disk_object_size(metadata.size);

    // Try to enqueue on the holder client. On failure, drop the refcnt back.
    auto push_result = PushPromotionQueue(object_id, *source, object_size);
    if (!push_result) {
        source->dec_refcnt();
        VLOG(1) << "promotion_push_failed key=" << key
                << " error=" << push_result.error();
        if (push_result.error() == ErrorCode::OBJECT_ALREADY_EXISTS) {
            EraseCandidate(tenant_state, key);
            return PromotionQueueResult::kAlreadyInFlight;
        }
        if (push_result.error() == ErrorCode::SEGMENT_NOT_FOUND ||
            push_result.error() == ErrorCode::INVALID_PARAMS) {
            EraseCandidate(tenant_state, key);
            return PromotionQueueResult::kNoLocalDiskSource;
        }
        if (record_candidate) {
            RecordOrUpdateCandidate(tenant_state, key, freq,
                                    PromotionCandidateReason::kPushFailed,
                                    push_result.error());
        }
        return PromotionQueueResult::kPushFailed;
    }

    // Capture the holder client_id so NotifyPromotionSuccess can reject
    // calls from other clients. PushPromotionQueue already validated
    // get_local_disk_client_id() returns a value, so .value() is safe.
    const UUID holder_id = source->get_local_disk_client_id().value();

    // Record the in-flight task. alloc_id is filled in by
    // PromotionAllocStart once the new MEMORY replica is staged.
    // Propagate the execution-failure count across the candidate's
    // consumption so NotifyPromotionFailure can bound self-sustaining
    // execution-failure cycles; an absent candidate means a fresh chain (0).
    uint32_t execution_failures = 0;
    if (auto cit = tenant_state.promotion_candidates.find(key);
        cit != tenant_state.promotion_candidates.end()) {
        execution_failures = cit->second.execution_failures;
    }
    EraseCandidate(tenant_state, key);
    tenant_state.promotion_tasks.emplace(
        key, PromotionTask{.source_id = source->id(),
                           .alloc_id = 0,
                           .object_size = object_size,
                           .start_time = std::chrono::system_clock::now(),
                           .holder_id = holder_id,
                           .execution_failures = execution_failures});
    promotion_in_flight_.fetch_add(1, std::memory_order_relaxed);
    MasterMetricManager::instance().inc_promotion_in_flight();
    MasterMetricManager::instance().inc_promotion_admitted();
    VLOG(1) << "promotion_queued key=" << key << " size=" << object_size;
    return PromotionQueueResult::kQueued;
}

auto MasterService::PromotionObjectHeartbeat(const UUID& client_id)
    -> tl::expected<std::vector<PromotionTaskItem>, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    // Return at most promotion_max_per_heartbeat_ tasks. Each task does
    // a synchronous SSD read + RDMA write on the client side; allowing
    // more than one per heartbeat risks blocking past the client-
    // liveness window and the master marking the client dead. The rest
    // stay queued in the mailbox for subsequent heartbeats. The
    // cap must live here (server side) rather than on the client so
    // leftover work isn't silently dropped.
    return local_ssd_manager_.TakePromotions(client_id,
                                             promotion_max_per_heartbeat_);
}

auto MasterService::PromotionAllocStart(
    const UUID& client_id, const std::string& key, const TenantId& tenant_id,
    uint64_t size, const std::vector<std::string>& preferred_segments)
    -> tl::expected<PromotionAllocStartResponse, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }
    auto& metadata = accessor.Get();

    if (accessor.InProcessing()) {
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }

    // Verify the in-flight task still exists before allocating. The
    // reaper can sweep it between the holder's heartbeat and this
    // AllocStart call (a hung client, GC pause, or HA failover can
    // stall AllocStart past put_start_release_timeout_sec_). If we
    // allocated and AddReplicas'd anyway, the staged PROCESSING MEMORY
    // replica would have no PromotionTask pointing at it: the generic
    // PROCESSING reaper iterates tenant_state.processing_keys (never
    // populated by promotion) and the promotion-task reaper would have
    // nothing left to iterate, leaking the buffer until the object is
    // removed or evicted. The shard mutex is held for the rest of this
    // function, so the iterator stays valid across the allocation step.
    auto& tenant_state = accessor.GetTenantState();
    auto task_it = tenant_state.promotion_tasks.find(object_id.user_key);
    if (task_it == tenant_state.promotion_tasks.end()) {
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }

    // Holder-only gate (see PromotionTask::holder_id doc).
    if (task_it->second.holder_id != client_id) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Defensive size check: must match the source LOCAL_DISK
    // descriptor's object_size captured at admission. A mismatch would
    // let a buggy caller request a wrong-sized allocation — smaller
    // risks RDMA overflow, larger wastes DRAM pinned until reaper TTL.
    if (task_it->second.object_size != size) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (metadata.HasReplica(&Replica::fn_is_memory_replica)) {
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }
    if (task_it->second.alloc_id != 0 ||
        task_it->second.pending_quota_charge_bytes != 0) {
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }

    const uint64_t pending_quota_charge = size;
    auto quota_result = ChargeTenantQuota(
        GetBoundTenantQuotaHandle(tenant_state), pending_quota_charge);
    if (!quota_result) {
        return tl::make_unexpected(quota_result.error());
    }
    auto refund_pending_quota = [&] {
        ReleaseTenantQuota(GetBoundTenantQuotaHandle(tenant_state),
                           pending_quota_charge);
    };

    // Allocate a single MEMORY replica via the existing strategy, biased to
    // the holder's mem segment when possible.
    ReplicateConfig config;
    config.replica_num = 1;
    if (!preferred_segments.empty()) {
        config.preferred_segments = preferred_segments;
    }

    std::vector<Replica> staged_replicas;
    {
        // Not on a sub-healthy client's segment (client-state.md 3.1).
        const auto fencing = LoadFencingSnapshot();
        static const std::set<std::string> kNoSegments;
        const auto& fenced =
            fencing != nullptr ? fencing->fenced_segments : kNoSegments;
        ScopedAllocatorAccess allocator_access =
            segment_manager_.getAllocatorAccess();
        const auto& allocator_manager = allocator_access.getAllocatorManager();
        auto allocation_result = allocation_strategy_->Allocate(
            allocator_manager, size, config.replica_num, preferred_segments,
            fenced);
        if (!allocation_result) {
            refund_pending_quota();
            return tl::make_unexpected(allocation_result.error());
        }
        staged_replicas = std::move(allocation_result.value());
    }
    if (staged_replicas.empty()) {
        refund_pending_quota();
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }

    // Append the new PROCESSING MEMORY replica to the existing object's
    // metadata. Visible only after NotifyPromotionSuccess flips it COMPLETE.
    Replica::Descriptor desc = staged_replicas[0].get_descriptor();
    const ReplicaID new_id = staged_replicas[0].id();
    std::vector<Replica> to_add;
    to_add.push_back(std::move(staged_replicas[0]));
    accessor.AddReplicas(std::move(to_add));

    // Record the new replica's ID on the in-flight PromotionTask so
    // NotifyPromotionSuccess knows exactly which replica to commit. A
    // concurrent Put on this key may stage other PROCESSING MEMORY
    // replicas; using alloc_id avoids the "first PROCESSING memory"
    // ambiguity.
    //
    // Also reset start_time so the reaper TTL covers the active-
    // transfer phase (AllocStart -> SSD read -> RDMA write -> Notify)
    // measured from when a master-allocated buffer becomes vulnerable,
    // rather than being consumed by queue-waiting. Without the reset,
    // a backlogged task could enter active transfer with little TTL
    // remaining and the reaper could free the staged replica via
    // EraseReplicaByID mid-RDMA-write. The queue-waiting phase
    // (alloc_id == 0) is bounded by its own original start_time window
    // during which the reaper's EraseReplicaByID branch is a no-op.
    task_it->second.alloc_id = new_id;
    task_it->second.pending_quota_charge_bytes = pending_quota_charge;
    task_it->second.start_time = std::chrono::system_clock::now();
    return PromotionAllocStartResponse{std::move(desc)};
}

auto MasterService::NotifyPromotionSuccess(const UUID& client_id,
                                           const std::string& key,
                                           const TenantId& tenant_id)
    -> tl::expected<void, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }
    auto& metadata = accessor.Get();
    auto& tenant_state = accessor.GetTenantState();

    // Look up the in-flight task to find the exact replica we staged. A
    // concurrent Put on this key may have created other PROCESSING MEMORY
    // replicas, so we must not just "mark first PROCESSING memory
    // complete" — that would risk committing someone else's half-written
    // replica.
    auto task_it = tenant_state.promotion_tasks.find(object_id.user_key);
    if (task_it == tenant_state.promotion_tasks.end() ||
        task_it->second.alloc_id == 0) {
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }

    // Holder-only gate (see PromotionTask::holder_id doc).
    if (task_it->second.holder_id != client_id) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    bool committed = false;
    Replica* staged = metadata.GetReplicaByID(task_it->second.alloc_id);
    if (staged != nullptr && staged->is_memory_replica() &&
        staged->is_processing()) {
        std::optional<OrderedOpLogWriter::Reservation> batch_reservation;
        if (enable_ha_ && enable_oplog_) {
            auto reservation = ReserveBatchOpLogSlot();
            if (!reservation) {
                return tl::make_unexpected(reservation.error());
            }
            batch_reservation = std::move(reservation.value());
        }
        staged->mark_complete();
        committed = true;
        if (enable_oplog_ && ordered_oplog_writer_) {
            std::vector<Replica::Descriptor> post;
            metadata.VisitReplicas(
                &Replica::fn_is_completed,
                [&post, &metadata](const Replica& replica) {
                    post.push_back(metadata.GetReplicaDescriptor(replica));
                });

            const auto payload =
                SerializeMetadataForOpLogFromReplicaDescriptors(metadata, post);
            if (batch_reservation) {
                auto persist_result = AppendReservedOpLogWithDurableFinalize(
                    std::move(*batch_reservation), OpType::PUT_END,
                    tenant_id.value(), key, payload, nullptr);
                if (!persist_result) {
                    LOG(WARNING)
                        << "NotifyPromotionSuccess: PUT_END persist failed "
                        << "for key=" << key
                        << ", err=" << static_cast<int>(persist_result.error());
                }
            } else {
                auto persist_result = AppendOpLogVisibleBeforeDurable(
                    OpType::PUT_END, tenant_id.value(), key, payload);
                if (!persist_result) {
                    LOG(WARNING)
                        << "NotifyPromotionSuccess: PUT_END persist failed "
                        << "for key=" << key
                        << ", err=" << static_cast<int>(persist_result.error());
                }
            }
        }
    }

    // Drop the source LOCAL_DISK replica's refcnt and erase the task.
    auto* source = metadata.GetReplicaByID(task_it->second.source_id);
    if (source != nullptr) {
        source->dec_refcnt();
    }
    const uint64_t completed_bytes = task_it->second.object_size;
    if (committed) {
        if (enable_multi_tenants_) {
            auto settle_result = metadata.MutableQuotaLedger().SettleAdditional(
                GetBoundTenantQuotaHandle(tenant_state),
                task_it->second.pending_quota_charge_bytes, completed_bytes);
            if (!settle_result) {
                LogTenantQuotaLedgerError(settle_result, "settle_additional",
                                          object_id.tenant_id,
                                          object_id.user_key);
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
        }
    } else {
        ReleaseTenantQuota(
            GetBoundTenantQuotaHandle(tenant_state),
            std::exchange(task_it->second.pending_quota_charge_bytes, 0));
    }
    tenant_state.promotion_tasks.erase(task_it);
    promotion_in_flight_.fetch_sub(1, std::memory_order_relaxed);
    MasterMetricManager::instance().dec_promotion_in_flight();
    if (committed) {
        SyncCacheTotalAccounting(metadata);
        // Protect freshly promoted DRAM replicas with a short read lease so
        // aggressive eviction cannot reclaim them before the requester reads.
        GrantLeaseForGroup(tenant_state, object_id.tenant_id,
                           object_id.user_key, metadata);
        MasterMetricManager::instance().inc_promotion_completed();
        MasterMetricManager::instance().inc_promotion_completed_bytes(
            static_cast<int64_t>(completed_bytes));
        AppendSimpleHAObjectPostImage(object_id.tenant_id, object_id.user_key,
                                      metadata);
    } else {
        MasterMetricManager::instance().inc_promotion_cancelled();
    }

    // Erase the per-client promotion mailbox entry (best-effort; the
    // heartbeat may have already drained it).
    local_ssd_manager_.RemovePromotion(client_id, object_id.tenant_id,
                                       object_id.user_key);

    if (!committed) {
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }
    return {};
}

auto MasterService::NotifyPromotionFailure(const UUID& client_id,
                                           const std::string& key,
                                           const TenantId& tenant_id)
    -> tl::expected<void, ErrorCode> {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }
    auto& metadata = accessor.Get();
    auto& tenant_state = accessor.GetTenantState();

    auto task_it = tenant_state.promotion_tasks.find(object_id.user_key);
    if (task_it == tenant_state.promotion_tasks.end()) {
        // No task to release. Either the reaper already swept it, or the
        // client never had a task here. Return OK to keep this RPC
        // idempotent — repeated failure notifications on the same key
        // should be safe.
        return {};
    }

    // Holder-only gate (see PromotionTask::holder_id doc).
    if (task_it->second.holder_id != client_id) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Mirror the reaper's expiry path; see DiscardExpiredProcessingReplicas
    // Part 4 for the full rationale on each step.
    auto* source = metadata.GetReplicaByID(task_it->second.source_id);
    if (source != nullptr) {
        source->dec_refcnt();
    }
    if (task_it->second.alloc_id != 0) {
        const ReplicaID alloc_id = task_it->second.alloc_id;
        EraseReplicasWithCacheTotalAccounting(
            object_id.user_key, metadata, [alloc_id](const Replica& replica) {
                return replica.id() == alloc_id;
            });
    }
    ReleaseTenantQuota(
        GetBoundTenantQuotaHandle(tenant_state),
        std::exchange(task_it->second.pending_quota_charge_bytes, 0));
    // Capture the chain's execution-failure count BEFORE erasing the task
    // (the iterator is invalidated by the erase).
    const uint32_t prior_failures = task_it->second.execution_failures;
    tenant_state.promotion_tasks.erase(task_it);
    promotion_in_flight_.fetch_sub(1, std::memory_order_relaxed);
    MasterMetricManager::instance().dec_promotion_in_flight();
    MasterMetricManager::instance().inc_promotion_failed();

    // A transient execution failure (DRAM pressure at AllocStart, a TE write
    // flake, SSD throttling) must not silently kill the promotion: re-record
    // a retry candidate so the eviction-thread retry loop re-queues it with
    // backoff. Bounded by kPromotionCandidateMaxRetries /
    // kPromotionCandidateTtl, and the retry path erases the candidate on
    // permanent conditions (not-found, memory-present, no-local-disk-source),
    // so this cannot spin. Record the current estimate via count()
    // (read-only), NOT increment(): an executor-side failure is not demand
    // signal, and bumping the sketch here would pollute the frequency signal
    // the admission gate relies on.
    //
    // The self-sustaining cycle is additionally bounded by
    // kMaxPromotionExecutionFailures: without it, a persistently-failing key
    // (e.g. a broken SSD file that still has a LOCAL_DISK replica) would
    // re-record -> re-admit -> fail -> re-record forever, monopolizing
    // delivery slots with no read demand. Once the bound is hit we stop
    // re-recording — a genuine read can still re-admit the key (fresh chain).
    if (!metadata.HasReplica(&Replica::fn_is_memory_replica) &&
        metadata.HasReplica([this](const Replica& replica) {
            return IsValidLocalDiskReplica(replica);
        })) {
        if (prior_failures >= kMaxPromotionExecutionFailures) {
            LOG(WARNING) << "promotion_execution_gave_up key="
                         << object_id.user_key
                         << " failures=" << prior_failures;
            MasterMetricManager::instance().inc_promotion_execution_gave_up();
        } else {
            const auto admission_key =
                object_id.tenant_id.MakeScopedKey(object_id.user_key);
            const uint8_t freq =
                promotion_sketch_ ? promotion_sketch_->count(admission_key) : 0;
            RecordOrUpdateCandidate(tenant_state, object_id.user_key, freq,
                                    PromotionCandidateReason::kExecutionFailed,
                                    ErrorCode::OK, prior_failures + 1);
        }
    }

    // Clear the holder's per-client promotion mailbox entry. Same
    // best-effort cleanup pattern as NotifyPromotionSuccess — the
    // heartbeat may have already drained it.
    local_ssd_manager_.RemovePromotion(client_id, object_id.tenant_id,
                                       object_id.user_key);

    return {};
}

auto MasterService::BatchPromotionAllocStart(
    const UUID& client_id, const std::vector<PromotionTaskItem>& tasks,
    const std::vector<std::string>& preferred_segments)
    -> std::vector<tl::expected<PromotionAllocStartResponse, ErrorCode>> {
    std::vector<tl::expected<PromotionAllocStartResponse, ErrorCode>> results;
    results.reserve(tasks.size());
    if (!SimpleHAServeAllowed()) {
        results.assign(
            tasks.size(),
            tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return results;
    }
    for (const auto& task : tasks) {
        if (task.size <= 0) {
            results.push_back(tl::make_unexpected(ErrorCode::INVALID_PARAMS));
            continue;
        }
        TenantId resolved_tenant = TenantId::Default();
        if (enable_multi_tenants_) {
            if (task.tenant_id.empty()) {
                results.push_back(
                    tl::make_unexpected(ErrorCode::TENANT_NOT_REGISTERED));
                continue;
            }
            TenantId parsed{task.tenant_id};
            if (!parsed.IsValid()) {
                results.push_back(
                    tl::make_unexpected(ErrorCode::TENANT_NOT_REGISTERED));
                continue;
            }
            resolved_tenant = std::move(parsed);
        }
        results.push_back(PromotionAllocStart(
            client_id, task.key, resolved_tenant,
            static_cast<uint64_t>(task.size), preferred_segments));
    }
    return results;
}

auto MasterService::BatchNotifyPromotionSuccess(
    const UUID& client_id, const std::vector<std::string>& keys,
    const std::vector<TenantId>& tenant_ids)
    -> std::vector<tl::expected<void, ErrorCode>> {
    std::vector<tl::expected<void, ErrorCode>> results;
    if (keys.size() != tenant_ids.size()) {
        results.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
        return results;
    }
    if (!SimpleHAServeAllowed()) {
        results.assign(
            keys.size(),
            tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return results;
    }
    results.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        results.push_back(
            NotifyPromotionSuccess(client_id, keys[i], tenant_ids[i]));
    }
    return results;
}

auto MasterService::BatchNotifyPromotionFailure(
    const UUID& client_id, const std::vector<std::string>& keys,
    const std::vector<TenantId>& tenant_ids)
    -> std::vector<tl::expected<void, ErrorCode>> {
    std::vector<tl::expected<void, ErrorCode>> results;
    if (keys.size() != tenant_ids.size()) {
        results.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
        return results;
    }
    if (!SimpleHAServeAllowed()) {
        results.assign(
            keys.size(),
            tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return results;
    }
    results.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        results.push_back(
            NotifyPromotionFailure(client_id, keys[i], tenant_ids[i]));
    }
    return results;
}

void MasterService::EvictionThreadFunc() {
    VLOG(1) << "action=eviction_thread_started";
    eviction_thread_id_.store(std::this_thread::get_id());

    auto last_discard_time = std::chrono::system_clock::now();
    auto next_dfs_eviction_time = std::chrono::steady_clock::now();
    std::chrono::steady_clock::time_point next_periodic_time{};
    // Idle: wait for new work, or for the next periodic check.
    const auto wait_for_work = [this] {
        std::unique_lock<std::mutex> lock(eviction_wake_mutex_);
        eviction_wake_cv_.wait_for(
            lock, std::chrono::milliseconds(kEvictionThreadSleepMs),
            [this] { return eviction_wake_ || !eviction_running_; });
        eviction_wake_ = false;
    };
    while (eviction_running_) {
        eviction_loops_.fetch_add(1);
        if (!SimpleHAServeAllowed()) {
            // A Simple HA standby serves nothing to evict; the memory usage
            // it sees includes the allocators of its hot standby store. A
            // task left from serving does not carry over to a promotion.
            mem_evict_task_.active = false;
            // A leader whose gate is closed for a while keeps its queued
            // work and resumes it once it serves again; a node that stopped
            // leading drops it. A request not started within its deadline
            // is refused meanwhile: its client may give up on it.
            RefuseStaleKeyedRequests();
            DropStaleUnmountCleanup();
            // mem1_ssd2: a node that stopped leading (its WAL is gone)
            // drops the queue, those objects keeping both memory replicas
            // until evicted; a leader whose gate is closed for a while
            // keeps it.
            if (!LoadSimpleHAWal()) {
                ClearSecondMemoryDrops();
            }
            wait_for_work();
            continue;
        }
        // Each scan runs a step, cut short at its next shard (or batch of
        // shards) when a request waits; waiting requests are then served
        // for at least as long as the step took. A request waits for one
        // shard or batch, and with both sides busy each gets about half the
        // thread. With no scan running the requests get the thread.
        const auto serve_waiting_requests =
            [this](std::chrono::steady_clock::duration scan_time) {
                if (keyed_requests_paused_for_testing_.load(
                        std::memory_order_relaxed)) {
                    return;
                }
                RunKeyedRequests(std::max<std::chrono::steady_clock::duration>(
                    kKeyedMinSlice, scan_time));
            };
        bool scanned = false;
        auto step_start = std::chrono::steady_clock::now();
        if (!memory_eviction_paused_for_testing_.load() &&
            RunMemoryEvictionStep()) {
            scanned = true;
            serve_waiting_requests(std::chrono::steady_clock::now() -
                                   step_start);
        }
        if (!unmount_cleanup_paused_for_testing_.load(
                std::memory_order_relaxed) &&
            unmount_cleanup_in_progress_.load(std::memory_order_acquire) > 0) {
            scanned = true;
            step_start = std::chrono::steady_clock::now();
            RunUnmountCleanupStep(unmount_cleanup_shards_per_round_);
            serve_waiting_requests(std::chrono::steady_clock::now() -
                                   step_start);
        }
        if (!scanned) {
            serve_waiting_requests({});
        }

        const auto steady_now = std::chrono::steady_clock::now();
        if (steady_now >= next_periodic_time) {
            next_periodic_time =
                steady_now + std::chrono::milliseconds(kEvictionThreadSleepMs);
            const auto now = std::chrono::system_clock::now();
            // Discard expired processing keys once in a while (a memory
            // eviction task also does it in the shards it visits), and
            // release discarded staging as soon as it expires: the memory it
            // holds can be what an allocation is waiting for.
            {
                std::shared_lock<std::shared_mutex> shared_lock(
                    snapshot_mutex_);
                if (now - last_discard_time > put_start_release_timeout_sec_) {
                    for (size_t i = 0; i < kNumShards; i++) {
                        MetadataShardAccessorRW shard(this, i);
                        DiscardExpiredProcessingReplicas(shard, now);
                    }
                    last_discard_time = now;
                }
                ReleaseExpiredDiscardedReplicas(now);
            }
            RunSecondMemoryDrops(steady_now, now);

#ifdef USE_NOF
            double nof_used_ratio =
                nof_segment_manager_.GetUsage().used_ratio();
            if (nof_used_ratio > nof_eviction_high_watermark_ratio_ ||
                (need_nof_eviction_ && nof_eviction_ratio_ > 0.0)) {
                double nof_evict_ratio_target = std::max(
                    nof_eviction_ratio_,
                    nof_used_ratio - nof_eviction_high_watermark_ratio_ +
                        nof_eviction_ratio_);
                double nof_evict_ratio_lowerbound = std::max(
                    nof_evict_ratio_target * 0.5,
                    nof_used_ratio - nof_eviction_high_watermark_ratio_);
                NoFBatchEvict(nof_evict_ratio_target,
                              nof_evict_ratio_lowerbound);
            }
#endif

            if (dfs_allocator_ && dfs_allocator_->IsEvictionEnabled()) {
                if (steady_now >= next_dfs_eviction_time) {
                    RunDfsEviction();
                    next_dfs_eviction_time =
                        std::chrono::steady_clock::now() +
                        dfs_allocator_->GetEvictionCheckInterval();
                }
            }

            if (promotion_candidate_count_.load(std::memory_order_relaxed) >
                0) {
                RunPromotionCandidateRetry();
            }
            RunProtectionStatsStep(steady_now);
        }

        // With work pending the thread goes on at once; otherwise it waits
        // for new work or the next periodic check.
        if (!EvictionThreadHasWork()) {
            wait_for_work();
        }
    }

    VLOG(1) << "action=eviction_thread_stopped";
}

void MasterService::DiscardExpiredProcessingReplicas(
    MetadataShardAccessorRW& shard,
    const std::chrono::system_clock::time_point& now) {
    std::list<DiscardedReplicas> discarded_replicas;

    for (auto tenant_it = shard->tenants.begin();
         tenant_it != shard->tenants.end();) {
        auto& tenant_state = tenant_it->second;

        for (auto key_it = tenant_state.processing_keys.begin();
             key_it != tenant_state.processing_keys.end();) {
            auto it = tenant_state.metadata.find(*key_it);
            if (it == tenant_state.metadata.end()) {
                LOG(ERROR) << "Key " << *key_it
                           << " was removed while in processing";
                key_it = tenant_state.processing_keys.erase(key_it);
                continue;
            }

            auto& metadata = it->second;
            if (!metadata.IsValid() ||
                metadata.AllReplicas(&Replica::fn_is_completed)) {
                metadata.ClearPendingSoftPinIfNoViableReplica(
                    tenant_state.pending_soft_pin_actions, *key_it);
                if (!metadata.IsValid()) {
                    auto next_key_it = std::next(key_it);
                    EraseMetadata(tenant_state, it, tenant_it->first,
                                  QuotaEraseMode::kFull, &shard);
                    key_it = next_key_it;
                } else {
                    auto settle_result = SettlePrimaryWriteQuotaIfReady(
                        tenant_state, tenant_it->first, *key_it, metadata);
                    if (!settle_result) {
                        ++key_it;
                    } else {
                        key_it = tenant_state.processing_keys.erase(key_it);
                    }
                }
                continue;
            }

            const auto ttl =
                metadata.put_start_time + put_start_release_timeout_sec_;
            if (ttl < now) {
                const bool had_complete_replica =
                    metadata.HasReplica(&Replica::fn_is_completed);
                // Predict post-discard descriptors WITHOUT mutating: drop
                // PROCESSING replicas; keep COMPLETE replicas.
                auto post_descriptors = BuildRemainingReplicaDescriptors(
                    metadata, &Replica::fn_is_processing);
                const bool would_invalidate = post_descriptors.empty();

                if (had_complete_replica && enable_oplog_ &&
                    ordered_oplog_writer_) {
                    tl::expected<OpLogEntry, ErrorCode> persist_result;
                    if (would_invalidate) {
                        persist_result = AppendOpLogWithDurableFinalize(
                            OpType::REMOVE, tenant_it->first.value(), *key_it,
                            {},
                            enable_oplog_
                                ? [this, ttl](const OpLogEntry& durable_entry) {
                                      FinalizeExpiredProcessingReplicasAfterDurable(
                                          durable_entry, ttl);
                                  }
                                : DurableFinalizeCallback{});
                    } else {
                        persist_result = AppendOpLogWithDurableFinalize(
                            OpType::PUT_END, tenant_it->first.value(), *key_it,
                            SerializeMetadataForOpLogFromReplicaDescriptors(
                                metadata, post_descriptors),
                            enable_oplog_
                                ? [this, ttl](const OpLogEntry& durable_entry) {
                                      FinalizeExpiredProcessingReplicasAfterDurable(
                                          durable_entry, ttl);
                                  }
                                : DurableFinalizeCallback{});
                    }
                    if (!persist_result) {
                        LOG(WARNING) << "DiscardExpiredProcessingReplicas: "
                                        "OpLog persist failed for key="
                                     << *key_it << ", err="
                                     << static_cast<int>(persist_result.error())
                                     << ", deferring discard";
                        ++key_it;
                        continue;
                    }
                    if (enable_oplog_) {
                        ++key_it;
                        continue;
                    }
                }

                // Persist OK (or HA disabled / never published) — apply.
                auto replicas =
                    metadata.PopReplicas(&Replica::fn_is_processing);
                metadata.ClearPendingSoftPinIfNoViableReplica(
                    tenant_state.pending_soft_pin_actions, *key_it);
                if (!replicas.empty()) {
                    FreeDfsReplicas(*key_it, replicas);
                    discarded_replicas.emplace_back(std::move(replicas), ttl,
                                                    metadata.size);
                }
                if (!metadata.IsValid()) {
                    auto next_key_it = std::next(key_it);
                    EraseMetadata(tenant_state, it, tenant_it->first,
                                  QuotaEraseMode::kFull, &shard);
                    key_it = next_key_it;
                } else {
                    AppendSimpleHAObjectPostImage(tenant_it->first, *key_it,
                                                  metadata);
                    auto settle_result = SettlePrimaryWriteQuotaIfReady(
                        tenant_state, tenant_it->first, *key_it, metadata);
                    if (!settle_result) {
                        ++key_it;
                    } else {
                        key_it = tenant_state.processing_keys.erase(key_it);
                    }
                }
                continue;
            }
            key_it++;
        }

        for (auto task_it = tenant_state.replication_tasks.begin();
             task_it != tenant_state.replication_tasks.end();) {
            auto metadata_it = tenant_state.metadata.find(task_it->first);
            if (metadata_it == tenant_state.metadata.end()) {
                LOG(ERROR) << "Key " << task_it->first
                           << " was removed with ongoing replication task";
                ReleaseTenantQuota(GetBoundTenantQuotaHandle(tenant_state),
                                   task_it->second.pending_quota_charge_bytes);
                task_it = tenant_state.replication_tasks.erase(task_it);
                continue;
            }

            const auto ttl =
                task_it->second.start_time + put_start_release_timeout_sec_;
            if (ttl > now || task_it->second.durable_cleanup_pending) {
                task_it++;
                continue;
            }

            auto& metadata = metadata_it->second;

            const bool had_complete_replica =
                metadata.HasReplica(&Replica::fn_is_completed);
            auto& replica_ids = task_it->second.replica_ids;

            const auto target_pred = [&replica_ids](const Replica& r) {
                return std::find(replica_ids.begin(), replica_ids.end(),
                                 r.id()) != replica_ids.end();
            };
            // Predict post-discard descriptor list WITHOUT mutating: drop
            // task target replicas; keep the rest of the COMPLETE replicas.
            auto post_descriptors =
                BuildRemainingReplicaDescriptors(metadata, target_pred);
            const bool would_invalidate = post_descriptors.empty();

            if (had_complete_replica && enable_oplog_ &&
                ordered_oplog_writer_) {
                task_it->second.durable_cleanup_pending = true;
                tl::expected<OpLogEntry, ErrorCode> persist_result;
                auto source_id = task_it->second.source_id;
                auto target_ids = replica_ids;
                auto dynamic_lease_id =
                    task_it->second.dynamic_replication_lease_id;
                auto dynamic_version_epoch =
                    task_it->second.dynamic_replication_version_epoch;
                if (would_invalidate) {
                    persist_result = AppendOpLogWithDurableFinalize(
                        OpType::REMOVE, tenant_it->first.value(),
                        task_it->first, {},
                        enable_oplog_
                            ? [this, source_id,
                               target_ids = std::move(target_ids),
                               dynamic_lease_id, dynamic_version_epoch,
                               ttl](const OpLogEntry& durable_entry) {
                                  FinalizeExpiredReplicationTaskAfterDurable(
                                      durable_entry, source_id, target_ids,
                                      dynamic_lease_id, dynamic_version_epoch,
                                      ttl);
                              }
                            : DurableFinalizeCallback{});
                } else {
                    persist_result = AppendOpLogWithDurableFinalize(
                        OpType::PUT_END, tenant_it->first.value(),
                        task_it->first,
                        SerializeMetadataForOpLogFromReplicaDescriptors(
                            metadata, post_descriptors),
                        enable_oplog_
                            ? [this, source_id,
                               target_ids = std::move(target_ids),
                               dynamic_lease_id, dynamic_version_epoch,
                               ttl](const OpLogEntry& durable_entry) {
                                  FinalizeExpiredReplicationTaskAfterDurable(
                                      durable_entry, source_id, target_ids,
                                      dynamic_lease_id, dynamic_version_epoch,
                                      ttl);
                              }
                            : DurableFinalizeCallback{});
                }
                if (!persist_result) {
                    LOG(WARNING)
                        << "DiscardExpiredProcessingReplicas: OpLog persist "
                           "failed for replication task key="
                        << task_it->first
                        << ", err=" << static_cast<int>(persist_result.error())
                        << ", deferring discard";
                    task_it->second.durable_cleanup_pending = false;
                    ++task_it;
                    continue;
                }
                if (enable_oplog_) {
                    ++task_it;
                    continue;
                }
            }

            auto source = metadata.GetReplicaByID(task_it->second.source_id);
            if (source != nullptr) {
                source->dec_refcnt();
            }

            auto replicas =
                PopReplicasWithCacheTotalAccounting(metadata, target_pred);
            std::vector<ReplicaID> erased_replica_ids;
            erased_replica_ids.reserve(replicas.size());
            for (const auto& replica : replicas) {
                erased_replica_ids.push_back(replica.id());
            }
            const bool dynamic_task =
                task_it->second.dynamic_replication_lease_id != UUID{} ||
                task_it->second.dynamic_replication_version_epoch != 0;
            RecordDynamicReplicaRemoval(metadata, erased_replica_ids);
            if (!replicas.empty()) {
                FreeDfsReplicas(task_it->first, replicas);
                discarded_replicas.emplace_back(std::move(replicas), ttl,
                                                metadata.size);
            }
            if (dynamic_task) {
                ClearDynamicReplicationStateForKey(tenant_state,
                                                   task_it->first);
            }
            if (!metadata.IsValid()) {
                auto next_task_it = std::next(task_it);
                EraseMetadata(tenant_state, metadata_it, tenant_it->first,
                              QuotaEraseMode::kFull, &shard);
                task_it = next_task_it;
            } else {
                AppendSimpleHAObjectPostImage(tenant_it->first, task_it->first,
                                              metadata);
                ReleaseTenantQuota(GetBoundTenantQuotaHandle(tenant_state),
                                   task_it->second.pending_quota_charge_bytes);
                task_it = tenant_state.replication_tasks.erase(task_it);
            }
        }

        for (auto task_it = tenant_state.offloading_tasks.begin();
             task_it != tenant_state.offloading_tasks.end();) {
            const auto ttl =
                task_it->second.start_time + put_start_release_timeout_sec_;
            if (ttl > now) {
                task_it++;
                continue;
            }
            auto metadata_it = tenant_state.metadata.find(task_it->first);
            if (metadata_it != tenant_state.metadata.end()) {
                ReleaseAllOffloadSources(&metadata_it->second, task_it->second);
            }
            LOG(WARNING) << "Offloading task expired for key: "
                         << task_it->first << " tenant=" << tenant_it->first;
            task_it = tenant_state.offloading_tasks.erase(task_it);
        }

        for (auto task_it = tenant_state.promotion_tasks.begin();
             task_it != tenant_state.promotion_tasks.end();) {
            const auto ttl =
                task_it->second.start_time + put_start_release_timeout_sec_;
            if (ttl > now) {
                task_it++;
                continue;
            }
            auto metadata_it = tenant_state.metadata.find(task_it->first);
            if (metadata_it != tenant_state.metadata.end()) {
                auto source = metadata_it->second.GetReplicaByID(
                    task_it->second.source_id);
                if (source != nullptr) {
                    source->dec_refcnt();
                }
                if (task_it->second.alloc_id != 0) {
                    const ReplicaID alloc_id = task_it->second.alloc_id;
                    EraseReplicasWithCacheTotalAccounting(
                        task_it->first, metadata_it->second,
                        [alloc_id](const Replica& replica) {
                            return replica.id() == alloc_id;
                        });
                }
            }
            ReleaseTenantQuota(
                GetBoundTenantQuotaHandle(tenant_state),
                std::exchange(task_it->second.pending_quota_charge_bytes, 0));
            LOG(WARNING) << "Promotion task expired for key: "
                         << task_it->first;
            task_it = tenant_state.promotion_tasks.erase(task_it);
            promotion_in_flight_.fetch_sub(1, std::memory_order_relaxed);
            MasterMetricManager::instance().dec_promotion_in_flight();
            MasterMetricManager::instance().inc_promotion_expired();
        }

        if (tenant_state.Empty()) {
            tenant_it = shard->tenants.erase(tenant_it);
        } else {
            ++tenant_it;
        }
    }

    if (!discarded_replicas.empty()) {
        std::lock_guard lock(discarded_replicas_mutex_);
        discarded_replicas_.splice(discarded_replicas_.end(),
                                   std::move(discarded_replicas));
    }
}

uint64_t MasterService::ReleaseExpiredDiscardedReplicas(
    const std::chrono::system_clock::time_point& now) {
    uint64_t released_cnt = 0;
    std::lock_guard lock(discarded_replicas_mutex_);
    discarded_replicas_.remove_if(
        [&now, &released_cnt](const DiscardedReplicas& item) {
            const bool expired = item.isExpired(now);
            if (expired && item.memSize() > 0) {
                released_cnt++;
            }
            return expired;
        });
    return released_cnt;
}

/**
 * @brief Restore master state from snapshot using three-phase architecture.
 *
 * Phase 1 (Repository): Load candidate snapshots from catalog
 * Phase 2 (Repository + Codec): Download payloads and decode to memory
 * Phase 3 (Service): Apply decoded state and rebuild metrics
 *
 * Attempts restore from candidates in chronological order until one succeeds.
 * If all candidates fail, starts with a fresh state.
 */
void MasterService::RestoreState() {
    // The restored metadata is not what the eviction records describe.
    NoteServingStateReplaced();
    auto* snapshot_catalog_store = snapshot_catalog_store_.get();
    if (!snapshot_catalog_store) {
        LOG(ERROR) << "[Restore] Snapshot catalog store is not initialized, "
                      "starting fresh";
        return;
    }

    LOG(INFO) << "[Restore] Backend info: "
              << snapshot_object_store_->GetConnectionInfo();

    // Phase 1: Find snapshot candidates (repository responsibility)
    auto latest_result = snapshot_repository_->LoadLatestSnapshot();
    std::optional<ha::SnapshotDescriptor> latest_snapshot;
    if (!latest_result) {
        LOG(WARNING) << "[Restore] Failed to load latest snapshot marker: "
                     << toString(latest_result.error())
                     << ", falling back to published snapshot listing";
    } else {
        latest_snapshot = latest_result.value();
    }

    auto candidates_result =
        snapshot_repository_->LoadRestoreCandidates(latest_snapshot);
    if (!candidates_result || candidates_result->empty()) {
        LOG(ERROR) << "[Restore] No previous snapshot found, starting fresh";
        return;
    }

    // Phase 2 & 3: Try each candidate
    const auto now = std::chrono::system_clock::now();
    for (const auto& snapshot : candidates_result.value()) {
        ResetStateAfterFailedRestoreAttempt();

        try {
            // Phase 2a: Download payloads (repository responsibility)
            auto payloads_result =
                snapshot_repository_->DownloadSnapshotPayloads(snapshot);
            if (!payloads_result) {
                LOG(WARNING)
                    << "[Restore] Snapshot candidate " << snapshot.snapshot_id
                    << " is unusable: failed to download payloads: "
                    << payloads_result.error().message;
                continue;
            }

            // Phase 2b: Decode payloads (codec responsibility)
            auto decode_result =
                snapshot_codec_->Decode(this, payloads_result.value());
            if (!decode_result) {
                LOG(WARNING)
                    << "[Restore] Snapshot candidate " << snapshot.snapshot_id
                    << " is unusable: " << decode_result.error().message;
                continue;
            }

            // Phase 3: Apply state (master service responsibility)
            auto apply_result = ApplySnapshotState(now);
            if (!apply_result) {
                LOG(WARNING)
                    << "[Restore] Snapshot candidate " << snapshot.snapshot_id
                    << " is unusable: failed to apply state: "
                    << apply_result.error().message;
                continue;
            }

            LOG(INFO) << "[Restore] Successfully restored state from snapshot: "
                      << snapshot.snapshot_id;
            return;
        } catch (const std::exception& e) {
            LOG(WARNING) << "[Restore] Snapshot candidate "
                         << snapshot.snapshot_id
                         << " is unusable: exception during restore: "
                         << e.what();
            // State reset already happened at loop start; continue to next
            continue;
        } catch (...) {
            LOG(WARNING) << "[Restore] Snapshot candidate "
                         << snapshot.snapshot_id
                         << " is unusable: unknown exception during restore";
            continue;
        }
    }

    ResetStateAfterFailedRestoreAttempt();
    LOG(ERROR) << "[Restore] Failed to restore from all candidate snapshots "
               << "(count=" << candidates_result->size() << "), starting fresh";
}

void MasterService::ResetStateAfterFailedRestoreAttempt() {
    SegmentSerializer segment_serializer(&segment_manager_);
    MetadataSerializer metadata_serializer(this);
    TaskManagerSerializer task_manager_serializer(&task_manager_);

    task_manager_serializer.Reset();
    metadata_serializer.Reset();
    segment_serializer.Reset();
    local_ssd_manager_.Clear();

    {
        std::unique_lock<std::shared_mutex> lock(client_mutex_);
        ok_client_.clear();
    }
    PodUUID pod_uuid;
    while (client_ping_queue_.pop(pod_uuid)) {
    }

    MasterMetricManager::instance().reset_allocated_mem_size();
    MasterMetricManager::instance().reset_total_mem_capacity();
    MasterMetricManager::instance().reset_cache_total_nums();
}

tl::expected<void, SerializationError> MasterService::ApplySnapshotState(
    const std::chrono::system_clock::time_point& now) {
    SimpleHAWalSuppression suppress(simple_ha_wal_suppressed_);
    // Note: Codec has already called Deserialize() on all payloads,
    // so the internal state is already restored. This method handles
    // post-restore cleanup and metrics rebuilding.

    std::vector<std::string> segment_names;
    {
        ScopedSegmentAccess segment_access =
            segment_manager_.getSegmentAccess();
        segment_access.GetAllSegmentNames(segment_names);
    }

    // Cleanup expired metadata (unless test environment disables it)
    {
        const bool skip_cleanup =
            std::getenv("MOONCAKE_MASTER_SERVICE_SNAPSHOT_TEST_SKIP_CLEANUP");
        if (!skip_cleanup) {
            auto cleanup_now = now;
            for (auto& shard : metadata_shards_) {
                for (auto tenant_it = shard.tenants.begin();
                     tenant_it != shard.tenants.end();) {
                    auto& tenant_state = tenant_it->second;
                    for (auto it = tenant_state.metadata.begin();
                         it != tenant_state.metadata.end();) {
                        if (it->second.HasDiffRepStatus(
                                ReplicaStatus::COMPLETE) ||
                            IsObjectLeaseExpired(it->second, cleanup_now)) {
                            VLOG(1) << "clear metadata key=" << it->first;
                            it = EraseMetadata(tenant_state, it,
                                               tenant_it->first);
                        } else {
                            ++it;
                        }
                    }
                    if (tenant_state.Empty()) {
                        tenant_it = shard.tenants.erase(tenant_it);
                    } else {
                        ++tenant_it;
                    }
                }
            }
        }

        // Rebuild allocated memory metrics
        MasterMetricManager::instance().reset_allocated_mem_size();
        RebuildCacheTotalAccounting();
        for (auto& segment_name : segment_names) {
            MasterMetricManager::instance().reset_segment_allocated_mem_size(
                segment_name);
        }

        for (auto& shard : metadata_shards_) {
            for (auto& [tenant_id, tenant_state] : shard.tenants) {
                for (auto it = tenant_state.metadata.begin();
                     it != tenant_state.metadata.end();) {
                    for (const auto& replica : it->second.GetAllReplicas()) {
                        if (!replica.is_memory_replica()) {
                            continue;
                        }
                        auto temp_segment_names = replica.get_segment_names();
                        if (temp_segment_names.empty()) {
                            continue;
                        }
                        if (!temp_segment_names[0].has_value()) {
                            continue;
                        }
                        auto buffer_descriptor = replica.get_descriptor()
                                                     .get_memory_descriptor()
                                                     .buffer_descriptor;
                        MasterMetricManager::instance().inc_allocated_mem_size(
                            temp_segment_names[0].value(),
                            static_cast<int64_t>(buffer_descriptor.size_));
                    }
                    ++it;
                }
            }
        }

        LOG(INFO) << "[Restore] Total allocated size after restore: "
                  << segment_manager_.GetMemoryUsage().used_bytes;
    }

    // Soft pin is runtime-only and is never restored from a snapshot.
    soft_pin_deadline_index_.Clear();

    // Rebuild total capacity metrics
    {
        MasterMetricManager::instance().reset_total_mem_capacity();
        for (auto& segment_name : segment_names) {
            MasterMetricManager::instance().reset_segment_total_mem_capacity(
                segment_name);
        }

        ScopedSegmentAccess segment_access =
            segment_manager_.getSegmentAccess();
        std::vector<std::pair<Segment, UUID>> unready_segments;
        if (segment_access.GetUnreadySegments(unready_segments) ==
            ErrorCode::OK) {
            for (const auto& [segment, client_id] : unready_segments) {
                UnmountSegment(segment.id, client_id);
            }
        }

        std::vector<std::pair<Segment, UUID>> all_segments;
        auto err = segment_access.GetAllSegments(all_segments);

        std::unordered_set<UUID, boost::hash<UUID>> memory_owners;
        if (err == ErrorCode::OK) {
            int64_t total_size = 0;
            for (const auto& [segment, client_id] : all_segments) {
                Ping(client_id);
                memory_owners.insert(client_id);
                total_size += static_cast<int64_t>(segment.size);
                MasterMetricManager::instance().inc_total_mem_capacity(
                    segment.name, segment.size);
            }
            LOG(INFO) << "[Restore] Total capacity size after restore: "
                      << total_size;
        } else {
            LOG(ERROR) << "[Restore] Failed to get all segments, error: "
                       << err;
        }
        // LOCAL_DISK replicas leave only with their owner's expiry or
        // delisting (by owner id), so start the TTL of every restored owner
        // of a memory segment. One without (client-state.md 3.4) was, but in
        // tests, an expired client, its disk kept: expired again, its
        // delisting timed anew, its replicas not read meanwhile; a live one
        // pings, back at once. With --client_delist_s=0 no expired client
        // keeps its disk: its TTL starts as the others'.
        const auto last_ping = std::chrono::steady_clock::now() -
                               std::chrono::seconds(client_live_ttl_sec_);
        for (const auto& [client_id, persisted] :
             local_ssd_manager_.ExportPersistedState()) {
            if (client_delist_s_ > 0 && !memory_owners.contains(client_id)) {
                MarkClientExpired(client_id, last_ping,
                                  /*new_instance=*/false);
                continue;
            }
            Ping(client_id);
        }
    }

    return {};
}

MasterService::TenantQuotaEvictionResult
MasterService::EvictTenantMemoryForQuota(const TenantId& tenant_id,
                                         uint64_t target_bytes) {
    TenantQuotaEvictionResult total;
    if (!enable_multi_tenants_ || target_bytes == 0) {
        return total;
    }

    const TenantId normalized_tenant(tenant_id);
    auto now = std::chrono::system_clock::now();
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);

    auto is_evictable_memory_replica = [this](const Replica& replica) {
        return IsEvictableMemoryReplica(replica);
    };
    auto can_evict_replicas = [&](const ObjectMetadata& metadata) {
        return metadata.HasReplica(is_evictable_memory_replica);
    };
    // Only a LOCAL_DISK replica that stays keeps the object once its memory
    // copy goes: one whose owner is being cleaned up is about to be swept.
    auto has_local_disk_replica = [this](const ObjectMetadata& metadata) {
        return metadata.HasReplica([this](const Replica& replica) {
            return IsValidLocalDiskReplica(replica);
        });
    };
    auto evict_replicas =
        [&, this](const std::string& key, TenantState& tenant_state,
                  ObjectMetadata& metadata,
                  std::vector<std::vector<Replica>>& deferred_replicas) {
            const uint64_t before_charge = CompletedMemoryQuotaCharge(metadata);
            auto replicas = PopReplicasWithCacheTotalAccounting(
                metadata, is_evictable_memory_replica);
            std::vector<ReplicaID> erased_ids;
            erased_ids.reserve(replicas.size());
            for (const auto& replica : replicas) {
                erased_ids.push_back(replica.id());
            }
            RecordDynamicReplicaRemoval(metadata, erased_ids);
            const uint64_t replica_count = replicas.size();
            if (!replicas.empty()) {
                deferred_replicas.emplace_back(std::move(replicas));
            }
            const uint64_t after_charge = CompletedMemoryQuotaCharge(metadata);
            if (before_charge > after_charge) {
                auto release_result =
                    metadata.MutableQuotaLedger().ReleaseCommitted(
                        GetBoundTenantQuotaHandle(tenant_state),
                        before_charge - after_charge);
                LogTenantQuotaLedgerError(release_result, "release_committed",
                                          normalized_tenant, key);
            }
            return metadata.size * replica_count;
        };
    long offload_queued_this_call = 0;
    long offload_deferred_count = 0;
    long offload_cap_forced_count = 0;
    long offload_push_failed_forced = 0;
    const long offload_cap =
        offload_on_evict_
            ? static_cast<long>(offloading_queue_limit_ * offload_cap_ratio_)
            : 0;

    auto try_evict_or_offload = [&, this](const std::string& key,
                                          ObjectMetadata& metadata,
                                          TenantState& tenant_state,
                                          std::vector<std::vector<Replica>>&
                                              deferred_replicas) {
        // Not offload-on-evict, or a skip key (it never offloads): evict
        // the memory replicas without queueing an offload.
        if (!offload_on_evict_ || IsSkipOffloadKey(key)) {
            return evict_replicas(key, tenant_state, metadata,
                                  deferred_replicas);
        }

        if (has_local_disk_replica(metadata)) {
            return evict_replicas(key, tenant_state, metadata,
                                  deferred_replicas);
        }

        if (offload_force_evict_ && offload_queued_this_call >= offload_cap) {
            ++offload_cap_forced_count;
            return evict_replicas(key, tenant_state, metadata,
                                  deferred_replicas);
        }

        bool queued = false;
        metadata.VisitReplicas(
            is_evictable_memory_replica,
            [this, &key, &normalized_tenant, &tenant_state, &queued,
             &now](Replica& replica) {
                if (queued) {
                    return;
                }
                std::vector<OffloadingTask::Source> sources;
                if (QueueOffloadSource(
                        MakeObjectIdentity(key, normalized_tenant), replica,
                        sources)) {
                    tenant_state.offloading_tasks.emplace(
                        key, OffloadingTask{std::move(sources), now});
                    queued = true;
                }
            });

        if (queued) {
            ++offload_queued_this_call;
            ++offload_deferred_count;
            return evict_replicas(key, tenant_state, metadata,
                                  deferred_replicas);
        }

        if (offload_force_evict_) {
            ++offload_push_failed_forced;
            return evict_replicas(key, tenant_state, metadata,
                                  deferred_replicas);
        }
        return uint64_t{0};
    };

    auto try_evict_group_or_object =
        [&, this](const std::string& key, ObjectMetadata& metadata,
                  TenantState& tenant_state,
                  std::vector<std::vector<Replica>>& deferred_replicas,
                  bool allow_soft_pinned) -> TenantQuotaEvictionResult {
        if (!metadata.IsGrouped()) {
            uint64_t freed = try_evict_or_offload(key, metadata, tenant_state,
                                                  deferred_replicas);
            return {.freed_bytes = freed,
                    .evicted_objects = freed > 0 ? 1U : 0U};
        }

        auto group_it = tenant_state.group_members.find(metadata.GroupId());
        if (group_it == tenant_state.group_members.end()) {
            uint64_t freed = try_evict_or_offload(key, metadata, tenant_state,
                                                  deferred_replicas);
            return {.freed_bytes = freed,
                    .evicted_objects = freed > 0 ? 1U : 0U};
        }

        for (const auto& member_key : group_it->second) {
            auto member_it = tenant_state.metadata.find(member_key);
            if (member_it != tenant_state.metadata.end() &&
                !IsObjectLeaseExpired(member_it->second, now)) {
                return {};
            }
        }

        TenantQuotaEvictionResult result;
        std::vector<std::string> member_keys(group_it->second.begin(),
                                             group_it->second.end());
        for (const auto& member_key : member_keys) {
            auto member_it = tenant_state.metadata.find(member_key);
            if (member_it == tenant_state.metadata.end()) {
                continue;
            }
            auto& member_metadata = member_it->second;
            if (member_metadata.IsHardPinned() ||
                !IsObjectLeaseExpired(member_metadata, now) ||
                (!allow_soft_pinned &&
                 IsSoftPinActive(normalized_tenant, member_key, member_metadata,
                                 now)) ||
                !can_evict_replicas(member_metadata)) {
                continue;
            }

            const uint64_t freed = try_evict_or_offload(
                member_key, member_metadata, tenant_state, deferred_replicas);
            result.freed_bytes += freed;
            if (freed > 0) {
                ++result.evicted_objects;
            }
            if (member_key != key && !member_metadata.IsValid()) {
                EraseMetadata(tenant_state, member_it, normalized_tenant);
            } else if (member_key != key && freed > 0) {
                AppendSimpleHAObjectPostImage(normalized_tenant, member_key,
                                              member_metadata);
            }
        }
        return result;
    };

    auto pass = [&](bool allow_soft_pinned) {
        const size_t start_shard = randomIndex(kNumShards);
        for (size_t scanned = 0;
             scanned < kNumShards && total.freed_bytes < target_bytes;
             ++scanned) {
            const size_t shard_idx = (start_shard + scanned) % kNumShards;
            std::vector<std::vector<Replica>> deferred_replicas;
            {
                MetadataShardAccessorRW shard(this, shard_idx);
                auto tenant_it = shard->tenants.find(normalized_tenant);
                if (tenant_it == shard->tenants.end()) {
                    continue;
                }
                auto& tenant_state = tenant_it->second;
                for (auto it = tenant_state.metadata.begin();
                     it != tenant_state.metadata.end() &&
                     total.freed_bytes < target_bytes;) {
                    auto& metadata = it->second;
                    if (metadata.IsHardPinned() ||
                        !IsObjectLeaseExpired(metadata, now) ||
                        (!allow_soft_pinned &&
                         IsSoftPinActive(normalized_tenant, it->first, metadata,
                                         now)) ||
                        !can_evict_replicas(metadata)) {
                        ++it;
                        continue;
                    }

                    auto evict_result = try_evict_group_or_object(
                        it->first, metadata, tenant_state, deferred_replicas,
                        allow_soft_pinned);
                    total.freed_bytes += evict_result.freed_bytes;
                    total.evicted_objects += evict_result.evicted_objects;
                    if (!metadata.IsValid()) {
                        it = EraseMetadata(tenant_state, it, normalized_tenant);
                    } else {
                        if (evict_result.freed_bytes > 0) {
                            AppendSimpleHAObjectPostImage(
                                normalized_tenant, it->first, metadata);
                        }
                        ++it;
                    }
                }
                if (tenant_state.Empty()) {
                    shard->tenants.erase(tenant_it);
                }
            }
        }
    };

    pass(/*allow_soft_pinned=*/false);
    if (allow_evict_soft_pinned_objects_ && total.freed_bytes < target_bytes) {
        pass(/*allow_soft_pinned=*/true);
    }

    if (total.freed_bytes > 0) {
        MasterMetricManager::instance().inc_tenant_evict_bytes(
            normalized_tenant.value(),
            static_cast<int64_t>(std::min<uint64_t>(
                total.freed_bytes,
                static_cast<uint64_t>(std::numeric_limits<int64_t>::max()))));
    }
    if (offload_on_evict_ && total.freed_bytes == 0 &&
        offload_deferred_count > 0) {
        LOG(WARNING) << "[TENANT-EVICT] No memory freed for tenant "
                     << normalized_tenant << "; " << offload_deferred_count
                     << " object(s) deferred for disk offload.";
    }
    if (offload_cap_forced_count > 0) {
        LOG(WARNING) << "[TENANT-EVICT] Offload cap (" << offload_cap
                     << ") reached for tenant " << normalized_tenant
                     << "; force-evicted " << offload_cap_forced_count
                     << " object(s) without disk offload.";
    }
    if (offload_push_failed_forced > 0) {
        LOG(WARNING) << "[TENANT-EVICT] PushOffloadingQueue failed for tenant "
                     << normalized_tenant << " on "
                     << offload_push_failed_forced
                     << " object(s); force-evicted without disk offload "
                        "(offload_force_evict=true).";
    }
    return total;
}

std::optional<std::chrono::system_clock::time_point> LastAccessOfLease(
    std::chrono::system_clock::time_point lease_timeout,
    std::chrono::system_clock::time_point put_start_time,
    std::chrono::milliseconds lease_ttl) {
    if (lease_timeout == std::chrono::system_clock::time_point{}) {
        return std::nullopt;
    }
    const bool set_by_write = lease_timeout - put_start_time < lease_ttl;
    return set_by_write ? lease_timeout : lease_timeout - lease_ttl;
}

std::optional<uint32_t> MemoryEvictionIdle(
    std::chrono::system_clock::time_point lease_timeout,
    std::chrono::system_clock::time_point put_start_time,
    std::chrono::milliseconds lease_ttl,
    std::chrono::system_clock::time_point now) {
    const auto last_access =
        LastAccessOfLease(lease_timeout, put_start_time, lease_ttl);
    if (!last_access) {
        return std::nullopt;
    }
    const int64_t seconds =
        std::chrono::duration_cast<std::chrono::seconds>(now - *last_access)
            .count();
    return static_cast<uint32_t>(
        std::clamp<int64_t>(seconds, 0, std::numeric_limits<uint32_t>::max()));
}

namespace {

// Minutes since the epoch, rounded down, as the local engine's MinuteOf.
int64_t LeaseMinute(std::chrono::system_clock::time_point t) {
    return std::chrono::floor<std::chrono::minutes>(t.time_since_epoch())
        .count();
}

// The cell of a lease as the memory lists keep them in order
// (ObjectMap::kLeaseCellSeconds, checked in GrantObjectReadLease).
constexpr int64_t kLeaseCellSeconds = 10;
int64_t LeaseCell(std::chrono::system_clock::time_point t) {
    using Cell = std::chrono::duration<int64_t, std::ratio<kLeaseCellSeconds>>;
    return std::chrono::floor<Cell>(t.time_since_epoch()).count();
}

}  // namespace

void MasterService::NoteServingStateReplaced() {
    mem_evict_state_generation_.fetch_add(1, std::memory_order_acq_rel);
}

void MasterService::GrantObjectReadLease(const ObjectMap* objects,
                                         const TenantId& tenant_id,
                                         const std::string& key,
                                         const ObjectMetadata& metadata,
                                         uint64_t ttl) const {
    static_assert(ObjectMap::kLeaseCellSeconds == kLeaseCellSeconds);
    const auto [before, after] = metadata.GrantReadLease(ttl);
    if (!enable_global_lru_eviction_ || objects == nullptr) {
        return;
    }
    bool waited = false;
    if (objects->TouchOnLeaseGrant(metadata, before, after, waited)) {
        mem_lru_touches_.fetch_add(1, std::memory_order_relaxed);
        MasterMetricManager::instance().inc_mem_lru_touch(waited);
        if (waited) {
            mem_lru_touch_waits_.fetch_add(1, std::memory_order_relaxed);
        }
    } else {
        // A pending object that is read: PutEnd completing a write, or a
        // read after a reference was released. Back to the memory list if it
        // could be evicted now.
        ReturnFromPendingIfEvictable(*objects, tenant_id, key, metadata);
    }
}

bool MasterService::EvictableButForLease(
    const TenantId& tenant_id, const std::string& key,
    const ObjectMetadata& metadata, bool allow_soft_pinned,
    const std::chrono::system_clock::time_point& now) const {
    if (metadata.IsHardPinned()) {
        return false;
    }
    if (!metadata.HasReplica([this](const Replica& replica) {
            return IsEvictableMemoryReplica(replica);
        })) {
        return false;
    }
    return allow_soft_pinned || !IsSoftPinActive(tenant_id, key, metadata, now);
}

void MasterService::ReturnFromPendingIfEvictable(
    const ObjectMap& objects, const TenantId& tenant_id,
    const std::string& key, const ObjectMetadata& metadata) const {
    if (!enable_global_lru_eviction_ || !objects.IsPending(metadata)) {
        return;
    }
    if (EvictableButForLease(tenant_id, key, metadata,
                             /*allow_soft_pinned=*/false,
                             std::chrono::system_clock::now()) &&
        objects.ReturnFromPending(metadata)) {
        MasterMetricManager::instance().inc_mem_evict_pending_returned();
    }
}

uint64_t MasterService::EvictMemoryFromShard(
    size_t shard_idx, double fraction, MemoryEvictionLruWalk* walk,
    bool allow_soft_pinned, const std::chrono::system_clock::time_point& now,
    std::atomic<int64_t>& budget, std::atomic<long>& offload_queued,
    MemoryEvictionStats& stats) {
    // The replicas on the segments of sub-healthy clients (client-state.md
    // 3.1) are kept: those segments are out of the watermark the task (its
    // `fraction` or its threshold) was planned against, and freeing them
    // frees nothing a put can take. One set lookup a memory replica, only
    // while some are fenced.
    const auto fencing = LoadFencingSnapshot();
    const std::set<std::string>* fenced =
        fencing != nullptr && !fencing->fenced_segments.empty()
            ? &fencing->fenced_segments
            : nullptr;
    auto on_fenced_segment = [fenced](const Replica& replica) {
        if (fenced == nullptr || !replica.is_memory_replica()) {
            return false;
        }
        for (const auto& name : replica.get_segment_names()) {
            if (name.has_value() && fenced->contains(*name)) {
                return true;
            }
        }
        return false;
    };
    auto is_evictable_memory_replica = [this, &on_fenced_segment](
                                           const Replica& replica) {
        return IsEvictableMemoryReplica(replica) && !on_fenced_segment(replica);
    };
    auto can_evict_replicas = [&](const ObjectMetadata& metadata) {
        return metadata.HasReplica(is_evictable_memory_replica);
    };

    auto evict_replicas =
        [&, this](const TenantId& tenant_id, const std::string& key,
                  TenantState& tenant_state, ObjectMetadata& metadata,
                  std::vector<std::vector<Replica>>& deferred_replicas) {
            if (enable_oplog_) {
                return metadata.size *
                       metadata.CountReplicas([](const Replica& replica) {
                           return replica.is_memory_replica() &&
                                  replica.status() == ReplicaStatus::REMOVED;
                       });
            }
            const uint64_t before_charge = CompletedMemoryQuotaCharge(metadata);
            auto replicas = PopReplicasWithCacheTotalAccounting(
                metadata, is_evictable_memory_replica);
            std::vector<ReplicaID> erased_ids;
            erased_ids.reserve(replicas.size());
            for (const auto& replica : replicas) {
                erased_ids.push_back(replica.id());
            }
            RecordDynamicReplicaRemoval(metadata, erased_ids);
            const size_t replica_count = replicas.size();
            if (!replicas.empty()) {
                deferred_replicas.emplace_back(std::move(replicas));
            }
            const uint64_t after_charge = CompletedMemoryQuotaCharge(metadata);
            if (enable_multi_tenants_ && before_charge > after_charge) {
                auto release_result =
                    metadata.MutableQuotaLedger().ReleaseCommitted(
                        GetBoundTenantQuotaHandle(tenant_state),
                        before_charge - after_charge);
                LogTenantQuotaLedgerError(release_result, "release_committed",
                                          tenant_id, key);
            }
            return metadata.size * replica_count;
        };

    // --- Offload-on-evict support ---
    const long offload_cap =
        offload_on_evict_
            ? static_cast<long>(offloading_queue_limit_ * offload_cap_ratio_)
            : 0;

    // Only a LOCAL_DISK replica that stays keeps the object once its memory
    // copy goes: one whose owner is being cleaned up is about to be swept.
    auto has_local_disk_replica = [this](const ObjectMetadata& metadata) {
        return metadata.HasReplica([this](const Replica& replica) {
            return IsValidLocalDiskReplica(replica);
        });
    };

    // Returns freed bytes. Returns 0 if offload-queued and no additional
    // replicas were evicted (all MEMORY replicas of the key are now pinned).
    auto try_evict_or_offload =
        [&, this](
            const TenantId& tenant_id, const std::string& key,
            ObjectMetadata& metadata, TenantState& tenant_state,
            std::vector<std::vector<Replica>>& deferred_replicas) -> uint64_t {
        if (enable_oplog_) {
            return evict_replicas(tenant_id, key, tenant_state, metadata,
                                  deferred_replicas);
        }
        if (!offload_on_evict_ || IsSkipOffloadKey(key)) {
            // Original behavior; a skip key never offloads either
            return evict_replicas(tenant_id, key, tenant_state, metadata,
                                  deferred_replicas);
        }

        // LOCAL_DISK replica already exists — safe to delete MEMORY immediately
        if (has_local_disk_replica(metadata)) {
            return evict_replicas(tenant_id, key, tenant_state, metadata,
                                  deferred_replicas);
        }

        // Force-evict cap: if force_evict enabled and cap reached, force
        // delete. Warning is aggregated at the end of the task to avoid log
        // flooding.
        if (offload_force_evict_ &&
            offload_queued.load(std::memory_order_relaxed) >= offload_cap) {
            stats.offload_cap_forced++;
            return evict_replicas(tenant_id, key, tenant_state, metadata,
                                  deferred_replicas);
        }

        // Queue one MEMORY replica for offload; others will be evicted below.
        bool queued = false;
        metadata.VisitReplicas(
            is_evictable_memory_replica, [this, &tenant_id, &key, &tenant_state,
                                          &queued, &now](Replica& replica) {
                if (queued) return;  // only need to pin one replica for offload
                std::vector<OffloadingTask::Source> sources;
                if (QueueOffloadSource(MakeObjectIdentity(key, tenant_id),
                                       replica, sources)) {
                    tenant_state.offloading_tasks.emplace(
                        key, OffloadingTask{std::move(sources), now});
                    queued = true;
                }
            });

        if (queued) {
            offload_queued.fetch_add(1, std::memory_order_relaxed);
            stats.offload_queued++;
            stats.offload_deferred++;
            // Any remaining MEMORY replicas with refcnt==0 are redundant copies
            // (data survives via the pinned replica → disk). Evict them now to
            // reclaim memory immediately rather than waiting another cycle.
            return evict_replicas(tenant_id, key, tenant_state, metadata,
                                  deferred_replicas);
        }

        // PushOffloadingQueue failed. Default (data-preserving) behavior is to
        // skip this cycle — the outer eviction loop will retry after the
        // offload queue drains. Only force-evict when explicitly opted in, to
        // prevent silent data loss when the queue is unavailable.
        if (offload_force_evict_) {
            stats.offload_push_failed_forced++;
            return evict_replicas(tenant_id, key, tenant_state, metadata,
                                  deferred_replicas);
        }
        return 0;
    };

    // How long the evicted keys had been idle: the idle seconds of those
    // with a known last access, observed once the shard lock is released.
    // A key that kept a memory replica (trimmed, not taken out of memory: its
    // other copy was pinned by an offload) is counted apart; counting it with
    // the others would count it again when its last copy goes.
    std::vector<uint32_t> idle_seconds;
    long no_access_record = 0;
    std::vector<uint32_t> trimmed_idle_seconds;
    long trimmed_no_access_record = 0;
    const std::chrono::milliseconds lease_ttl(default_kv_lease_ttl_);
    auto evict_and_note_idle =
        [&](const TenantId& tenant_id, const std::string& key,
            ObjectMetadata& metadata, TenantState& tenant_state,
            std::vector<std::vector<Replica>>& deferred_replicas) -> uint64_t {
        const uint64_t freed = try_evict_or_offload(
            tenant_id, key, metadata, tenant_state, deferred_replicas);
        if (freed == 0) {
            return 0;
        }
        const auto lease = metadata.ReadLeaseTimeout();
        // Into the task's measure of how far the eviction order reached.
        if (lease != std::chrono::system_clock::time_point{}) {
            stats.evicted_newest_lease =
                std::max(stats.evicted_newest_lease, lease);
        }
        stats.evicted_bytes_by_minute[std::clamp<int64_t>(
            stats.base_minute - LeaseMinute(lease), 0,
            static_cast<int64_t>(kLeaseMinuteBins))] += freed;
        const auto idle =
            MemoryEvictionIdle(lease, metadata.put_start_time, lease_ttl, now);
        // With the oplog, evicted replicas stay as REMOVED until durable.
        const bool kept_memory =
            metadata.HasReplica([](const Replica& replica) {
                return replica.is_memory_replica() &&
                       replica.status() != ReplicaStatus::REMOVED;
            });
        if (kept_memory) {
            if (idle) {
                trimmed_idle_seconds.push_back(*idle);
            } else {
                ++trimmed_no_access_record;
            }
        } else if (idle) {
            idle_seconds.push_back(*idle);
        } else {
            ++no_access_record;
        }
        return freed;
    };

    // HA strong-consistency: persist the post-eviction state before the
    // helper mutates metadata. Keep the removed IDs local until submission
    // succeeds so a consumed reservation cannot strand REMOVED replicas.
    auto persist_evict_oplog_or_skip =
        [&, this](const TenantId& tenant_id, const std::string& key,
                  ObjectMetadata& metadata) -> tl::expected<void, ErrorCode> {
        if (!enable_oplog_) {
            return {};
        }

        // Predict the descriptor list after evict_replicas() runs:
        // drop COMPLETE memory replicas with refcnt==0; keep everything else
        // that is COMPLETE.
        auto remaining = BuildRemainingReplicaDescriptors(
            metadata, is_evictable_memory_replica);

        auto reservation = ReserveBatchOpLogSlot();
        if (!reservation) {
            LOG(WARNING) << "BatchEvict: OpLog reservation failed for key="
                         << key
                         << ", err=" << static_cast<int>(reservation.error())
                         << ", stopping eviction scan";
            return tl::make_unexpected(reservation.error());
        }
        std::vector<ReplicaID> removed_ids;
        metadata.VisitReplicas(is_evictable_memory_replica,
                               [&removed_ids](Replica& replica) {
                                   removed_ids.push_back(replica.id());
                                   replica.mark_removed();
                               });
        tl::expected<OpLogEntry, ErrorCode> persist_result;
        if (remaining.empty()) {
            persist_result = AppendReservedOpLogWithDurableFinalize(
                std::move(reservation.value()), OpType::REMOVE,
                tenant_id.value(), key, {},
                [this, removed_ids](const OpLogEntry& durable_entry) {
                    FinalizeRemovedReplicasAfterDurable(
                        durable_entry, removed_ids, QuotaEraseMode::kFull);
                });
        } else {
            persist_result = AppendReservedOpLogWithDurableFinalize(
                std::move(reservation.value()), OpType::PUT_END,
                tenant_id.value(), key,
                SerializeMetadataForOpLogFromReplicaDescriptors(metadata,
                                                                remaining),
                [this, removed_ids](const OpLogEntry& durable_entry) {
                    FinalizeRemovedReplicasAfterDurable(
                        durable_entry, removed_ids, QuotaEraseMode::kFull);
                });
        }
        if (!persist_result) {
            const ErrorCode error = persist_result.error();
            for (const auto& id : removed_ids) {
                if (auto* replica = metadata.GetReplicaByID(id);
                    replica != nullptr) {
                    replica->cancel_remove();
                }
            }
            LOG(WARNING) << "BatchEvict: OpLog persist failed for key=" << key
                         << ", err=" << static_cast<int>(error)
                         << ", stopping eviction scan";
            return tl::make_unexpected(error);
        }
        return {};
    };

    struct EvictionResult {
        uint64_t freed_bytes{0};
        long evicted_objects{0};
        bool stop_scan{false};
        ErrorCode error{ErrorCode::OK};
    };

    auto try_evict_group_or_object =
        [&, this](const TenantId& tenant_id, const std::string& key,
                  ObjectMetadata& metadata, MetadataShardAccessorRW& shard,
                  TenantState& tenant_state,
                  std::vector<std::vector<Replica>>& deferred_replicas,
                  bool allow_soft_pinned) -> EvictionResult {
        if (!metadata.IsGrouped()) {
            auto submission =
                persist_evict_oplog_or_skip(tenant_id, key, metadata);
            if (!submission) {
                return {.stop_scan = true, .error = submission.error()};
            }
            uint64_t freed = evict_and_note_idle(
                tenant_id, key, metadata, tenant_state, deferred_replicas);
            return {.freed_bytes = freed, .evicted_objects = freed > 0 ? 1 : 0};
        }

        auto group_it = tenant_state.group_members.find(metadata.GroupId());
        if (group_it == tenant_state.group_members.end()) {
            auto submission =
                persist_evict_oplog_or_skip(tenant_id, key, metadata);
            if (!submission) {
                return {.stop_scan = true, .error = submission.error()};
            }
            uint64_t freed = evict_and_note_idle(
                tenant_id, key, metadata, tenant_state, deferred_replicas);
            return {.freed_bytes = freed, .evicted_objects = freed > 0 ? 1 : 0};
        }

        for (const auto& member_key : group_it->second) {
            auto member_it = tenant_state.metadata.find(member_key);
            if (member_it != tenant_state.metadata.end() &&
                !IsObjectLeaseExpired(member_it->second, now)) {
                return {};
            }
        }

        EvictionResult result;
        std::vector<std::string> member_keys(group_it->second.begin(),
                                             group_it->second.end());
        for (const auto& member_key : member_keys) {
            auto member_it = tenant_state.metadata.find(member_key);
            if (member_it == tenant_state.metadata.end()) {
                continue;
            }
            auto& member_metadata = member_it->second;
            if (member_metadata.IsHardPinned() ||
                !IsObjectLeaseExpired(member_metadata, now) ||
                (!allow_soft_pinned &&
                 IsSoftPinActive(tenant_id, member_key, member_metadata,
                                 now)) ||
                !can_evict_replicas(member_metadata)) {
                continue;
            }

            auto submission = persist_evict_oplog_or_skip(tenant_id, member_key,
                                                          member_metadata);
            if (!submission) {
                result.stop_scan = true;
                result.error = submission.error();
                return result;
            }
            uint64_t freed =
                evict_and_note_idle(tenant_id, member_key, member_metadata,
                                    tenant_state, deferred_replicas);
            result.freed_bytes += freed;
            if (freed > 0) {
                result.evicted_objects++;
                if (!enable_oplog_) {
                    PublishKvRemovedAfterEvict(member_key, freed, "cpu",
                                               member_metadata, tenant_id);
                }
            }
            if (member_key != key && !enable_oplog_ &&
                !member_metadata.IsValid()) {
                EraseMetadata(tenant_state, member_it, tenant_id,
                              QuotaEraseMode::kFull, &shard);
            } else {
                if (!enable_oplog_) {
                    AppendSimpleHAObjectPostImage(tenant_id, member_key,
                                                  member_metadata);
                }
                tenant_state.metadata.SyncMemoryIndex(*member_it);
            }
        }
        return result;
    };

    // Candidates are held by their map node: within this shard lock an
    // object is erased only by its own eviction, or by the eviction of a
    // group it belongs to, after which its group's other candidates are
    // skipped. Tenants are erased, and buckets shrunk, only once the shard is
    // done.
    struct Candidate {
        std::chrono::system_clock::time_point lease_timeout;
        // The memory its eviction frees.
        uint64_t bytes;
        TenantState* tenant_state;
        const TenantId* tenant_id;
        ObjectMap::value_type* node;
        // Only set for a grouped object.
        std::string group_id;
    };

    uint64_t freed_bytes = 0;
    long evicted_objects = 0;
    uint64_t quota_bytes = 0;
    std::vector<std::vector<Replica>> deferred_replicas;
    {
        MetadataShardAccessorRW shard(this, shard_idx);
        const auto lock_start = std::chrono::steady_clock::now();
        // Discard expired processing keys first so that they won't be
        // counted as candidates. By lease, once a task per shard.
        if (walk == nullptr || walk->first_visit) {
            DiscardExpiredProcessingReplicas(shard, now);
        }
        // Read under the shard lock, after the serving state it scans: a
        // promotion replaces that state with snapshot_mutex_ held
        // exclusively, which a scan holds shared.
        MemoryEvictionShardRecord& record = mem_evict_shard_records_[shard_idx];
        if (walk == nullptr) {
            record.generation =
                mem_evict_state_generation_.load(std::memory_order_acquire);
        }

        std::vector<Candidate> candidates;
        uint64_t candidate_bytes = 0;
        // The memory the shard holds, evictable or not: its quota is
        // `fraction` of it.
        uint64_t memory_bytes = 0;
        // Why a visited object is not a candidate (counted), and the bytes
        // of one that waits for an offload.
        const auto skip_reason = [&](const TenantId& tenant_id,
                                     const ObjectMap::value_type& node,
                                     TenantState& tenant_state,
                                     size_t memory_replicas) {
            const auto& metadata = node.second;
            if (!can_evict_replicas(metadata)) {
                stats.skipped_busy++;
                if (offload_on_evict_ &&
                    tenant_state.offloading_tasks.contains(node.first)) {
                    stats.offload_wait_bytes += metadata.size * memory_replicas;
                }
                return true;
            }
            if (!allow_soft_pinned &&
                IsSoftPinActive(tenant_id, node.first, metadata, now)) {
                stats.skipped_soft_pinned++;
                return true;
            }
            return false;
        };
        const auto add_candidate = [&](ObjectMap::value_type& node,
                                       TenantState& tenant_state,
                                       const TenantId& tenant_id) {
            const auto& metadata = node.second;
            const uint64_t evictable_bytes =
                metadata.size *
                metadata.CountReplicas(is_evictable_memory_replica);
            candidates.push_back(
                {metadata.lease_timeout, evictable_bytes, &tenant_state,
                 &tenant_id, &node,
                 metadata.IsGrouped() ? metadata.GroupId() : std::string{}});
            candidate_bytes += metadata.size;
            stats.candidate_evictable_bytes += evictable_bytes;
            return evictable_bytes;
        };
        const auto memory_replicas_of = [](const ObjectMetadata& metadata) {
            return metadata.CountReplicas(&Replica::fn_is_memory_replica);
        };
        // Only the memory on live segments: those of sub-healthy clients are
        // out of the watermark the task was planned against
        // (client-state.md 3.1) and their replicas are kept.
        const auto live_replicas_of = [&](const ObjectMetadata& metadata,
                                          size_t memory_replicas) {
            return fenced == nullptr
                       ? memory_replicas
                       : memory_replicas -
                             metadata.CountReplicas(on_fenced_segment);
        };

        ObjectMap* walked = nullptr;
        if (walk != nullptr) {
            auto tenant_it = shard->tenants.find(*walk->tenant_id);
            if (tenant_it == shard->tenants.end()) {
                walk->tenant_gone = true;
            } else {
                const TenantId& tenant_id = tenant_it->first;
                TenantState& tenant_state = tenant_it->second;
                ObjectMap& objects = tenant_state.metadata;
                walked = &objects;
                // Pending objects that could be evicted now go back, at the
                // head of the list when they are old (a few each lock: the
                // events that free them return most of them first).
                size_t rechecks = walk->recheck_all
                                      ? objects.pending_size()
                                      : std::min(walk->pending_recheck,
                                                 objects.pending_size());
                for (; rechecks > 0; --rechecks) {
                    ObjectMap::value_type* pending = objects.PendingHead();
                    if (pending == nullptr) {
                        break;
                    }
                    if (memory_replicas_of(pending->second) == 0) {
                        objects.SyncMemoryIndex(*pending);
                        ++stats.index_dropped;
                    } else if (live_replicas_of(
                                   pending->second,
                                   memory_replicas_of(pending->second)) > 0 &&
                               EvictableButForLease(tenant_id, pending->first,
                                                    pending->second,
                                                    allow_soft_pinned, now)) {
                        objects.ReturnFromPending(pending->second);
                        ++stats.from_pending;
                        ++stats.pending_recheck_returned;
                    } else {
                        objects.RotatePending();
                    }
                }
                ObjectMap::value_type* head = objects.LruHead();
                while (head != nullptr &&
                       memory_replicas_of(head->second) == 0) {
                    objects.SyncMemoryIndex(*head);
                    ++stats.index_dropped;
                    head = objects.LruHead();
                }
                if (head != nullptr &&
                    LeaseCell(head->second.ReadLeaseTimeout()) >
                        LeaseCell(walk->heap_lease)) {
                    // A read moved the head the heap had on: the map goes
                    // back by its new head, nothing evicted.
                    walk->stale = true;
                } else {
                    // In list order, which is lease order within a cell: no
                    // sort. Enough to reach what is left of the target.
                    const int64_t want = budget.load(std::memory_order_relaxed);
                    uint64_t collected = 0;
                    size_t visited = 0;
                    for (ObjectMap::value_type* node = head; node != nullptr;) {
                        // A burst of writes shares one window: the rest of
                        // it is the next lock's, so no lock runs long.
                        if (walk->max_objects > 0 &&
                            visited >= walk->max_objects) {
                            walk->capped = true;
                            break;
                        }
                        ++visited;
                        ObjectMap::value_type* next = objects.NextInList(*node);
                        const auto& metadata = node->second;
                        ++stats.scanned;
                        const size_t memory_replicas =
                            memory_replicas_of(metadata);
                        if (memory_replicas == 0) {
                            objects.SyncMemoryIndex(*node);
                            ++stats.index_dropped;
                            node = next;
                            continue;
                        }
                        const size_t live_replicas =
                            live_replicas_of(metadata, memory_replicas);
                        memory_bytes += metadata.size * live_replicas;
                        if (metadata.ReadLeaseTimeout() > walk->bound ||
                            !IsObjectLeaseExpired(metadata, now)) {
                            break;
                        }
                        if (live_replicas == 0) {
                            stats.skipped_fenced++;
                            objects.MoveToPending(*node);
                            ++stats.to_pending;
                            node = next;
                            continue;
                        }
                        if (skip_reason(tenant_id, *node, tenant_state,
                                        live_replicas)) {
                            objects.MoveToPending(*node);
                            ++stats.to_pending;
                            node = next;
                            continue;
                        }
                        collected +=
                            add_candidate(*node, tenant_state, tenant_id);
                        if (want > 0 &&
                            collected >= static_cast<uint64_t>(want)) {
                            break;
                        }
                        node = next;
                    }
                }
            }
        } else {
            for (auto& tenant_entry : shard->tenants) {
                const TenantId& tenant_id = tenant_entry.first;
                TenantState& tenant_state = tenant_entry.second;
                // Only the objects holding memory: most hold only disk
                // replicas. Dropping the object visited from the list leaves
                // the walk on the next one.
                ObjectMap& objects = tenant_state.metadata;
                objects.ForEachMemoryObject([&](ObjectMap::value_type& node) {
                    const auto& metadata = node.second;
                    ++stats.scanned;
                    const size_t memory_replicas = memory_replicas_of(metadata);
                    if (memory_replicas == 0) {
                        // Its memory replicas went since it was indexed.
                        objects.SyncMemoryIndex(node);
                        ++stats.index_dropped;
                        return;
                    }
                    const size_t live_replicas =
                        live_replicas_of(metadata, memory_replicas);
                    memory_bytes += metadata.size * live_replicas;
                    if (live_replicas == 0) {
                        stats.skipped_fenced++;
                        return;
                    }
                    if (metadata.IsHardPinned()) {
                        stats.skipped_hard_pinned++;
                        return;
                    }
                    if (!IsObjectLeaseExpired(metadata, now)) {
                        stats.skipped_leased++;
                        return;
                    }
                    if (skip_reason(tenant_id, node, tenant_state,
                                    live_replicas)) {
                        return;
                    }
                    add_candidate(node, tenant_state, tenant_id);
                });
            }
        }
        stats.candidates += static_cast<long>(candidates.size());
        // By lease the walk took what is left of the target; by fraction,
        // rounded up: a shard holding memory frees at least one object.
        quota_bytes = walk != nullptr || fraction >= 1.0
                          ? std::numeric_limits<uint64_t>::max()
                          : static_cast<uint64_t>(std::ceil(
                                fraction * static_cast<double>(memory_bytes)));

        // Oldest lease first.
        const auto older = [](const Candidate& a, const Candidate& b) {
            return a.lease_timeout < b.lease_timeout;
        };
        // Order only as many candidates as the quota is likely to take, and
        // the rest only if those fall short. By lease they are in order.
        size_t ordered = walk != nullptr ? candidates.size() : 0;
        if (walk == nullptr && !candidates.empty()) {
            const uint64_t average_bytes =
                std::max<uint64_t>(1, candidate_bytes / candidates.size());
            const uint64_t estimate = quota_bytes / average_bytes;
            ordered = static_cast<size_t>(std::min<uint64_t>(
                candidates.size(), estimate + estimate / 4 + 16));
            std::nth_element(candidates.begin(), candidates.begin() + ordered,
                             candidates.end(), older);
            std::sort(candidates.begin(), candidates.begin() + ordered, older);
        }

        std::set<std::pair<const TenantId*, std::string>> evicted_groups;
        // The candidates from `next` on are kept, and so are those skipped
        // on re-validation: the oldest known lease among them. A lease never
        // set has no known age; it is counted apart, not taken as the epoch.
        auto kept_oldest = std::chrono::system_clock::time_point::max();
        const auto note_kept =
            [&kept_oldest,
             &stats](std::chrono::system_clock::time_point lease) {
                if (lease == std::chrono::system_clock::time_point{}) {
                    ++stats.kept_unknown_age;
                } else {
                    kept_oldest = std::min(kept_oldest, lease);
                }
            };
        // By lease, an object of the walked list that is still there and
        // cannot be evicted (or freed nothing: a blocked group, an offload
        // queued) goes to the pending list rather than stay at the head.
        const auto park = [&](ObjectMap::value_type& node, bool freed_none) {
            if (walk == nullptr || walked == nullptr ||
                !walked->InLru(node.second)) {
                return;
            }
            if (freed_none || !can_evict_replicas(node.second)) {
                walked->MoveToPending(node);
                ++stats.to_pending;
            }
        };
        size_t next = 0;
        for (; next < candidates.size() && freed_bytes < quota_bytes &&
               budget.load(std::memory_order_relaxed) > 0;
             ++next) {
            const size_t i = next;
            if (i == ordered) {
                std::sort(candidates.begin() + i, candidates.end(), older);
                ordered = candidates.size();
            }
            auto& c = candidates[i];
            if (!c.group_id.empty() &&
                evicted_groups.contains({c.tenant_id, c.group_id})) {
                continue;  // erased or already handled with its group
            }
            auto& metadata = c.node->second;
            // Re-validate: an earlier eviction in this shard may have changed
            // it (a group member).
            if (!IsObjectLeaseExpired(metadata, now) ||
                (!allow_soft_pinned &&
                 IsSoftPinActive(*c.tenant_id, c.node->first, metadata, now)) ||
                !can_evict_replicas(metadata)) {
                note_kept(c.lease_timeout);
                park(*c.node, /*freed_none=*/true);
                continue;
            }
            // Draw the object from the batch budget first: another shard of
            // the batch may have used it up meanwhile.
            const auto reserved = static_cast<int64_t>(metadata.size);
            if (budget.fetch_sub(reserved, std::memory_order_relaxed) <= 0) {
                budget.fetch_add(reserved, std::memory_order_relaxed);
                break;
            }
            if (!c.group_id.empty()) {
                evicted_groups.insert({c.tenant_id, c.group_id});
            }
            const std::string& key = c.node->first;
            auto evict_result = try_evict_group_or_object(
                *c.tenant_id, key, metadata, shard, *c.tenant_state,
                deferred_replicas, allow_soft_pinned);
            // Settle the reservation against what was actually freed (none
            // for a blocked group, more for a group or several replicas).
            budget.fetch_sub(
                static_cast<int64_t>(evict_result.freed_bytes) - reserved,
                std::memory_order_relaxed);
            freed_bytes += evict_result.freed_bytes;
            evicted_objects += evict_result.evicted_objects;
            if (!enable_oplog_ && !metadata.IsGrouped()) {
                PublishKvRemovedAfterEvict(key, evict_result.freed_bytes, "cpu",
                                           metadata, *c.tenant_id);
            }
            ObjectMap& objects = c.tenant_state->metadata;
            if (!enable_oplog_ && !metadata.IsValid()) {
                EraseMetadata(*c.tenant_state, objects.find(key), *c.tenant_id,
                              QuotaEraseMode::kFull, &shard);
            } else {
                if (!enable_oplog_) {
                    AppendSimpleHAObjectPostImage(*c.tenant_id, key, metadata);
                }
                // Out of the memory index if it kept only disk replicas.
                objects.SyncMemoryIndex(*c.node);
                park(*c.node, evict_result.freed_bytes == 0);
            }
            if (evict_result.stop_scan) {
                stats.stop_scan = true;
                stats.oplog_failure = evict_result.error;
                ++next;
                break;
            }
        }
        for (size_t i = next; i < candidates.size(); ++i) {
            note_kept(candidates[i].lease_timeout);
        }
        if (walk == nullptr) {
            // This scan's, replacing what an earlier pass of the task kept.
            record.kept_oldest_lease = kept_oldest;
            record.valid = true;
        } else if (walked != nullptr) {
            ObjectMap::value_type* head = walked->LruHead();
            while (head != nullptr && memory_replicas_of(head->second) == 0) {
                walked->SyncMemoryIndex(*head);
                ++stats.index_dropped;
                head = walked->LruHead();
            }
            if (head != nullptr) {
                walk->head_lease = head->second.ReadLeaseTimeout();
            }
        }
        if (walk != nullptr) {
            const uint64_t us = static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - lock_start)
                    .count());
            ++stats.locks;
            stats.lock_us_sum += us;
            stats.lock_us_max = std::max(stats.lock_us_max, us);
        }

        for (auto tenant_it = shard->tenants.begin();
             tenant_it != shard->tenants.end();) {
            if (tenant_it->second.Empty()) {
                tenant_it = shard->tenants.erase(tenant_it);
                continue;
            }
            // erase() never returns bucket memory; shrink a shard that
            // evicted so it does not keep its high-water bucket array.
            if (evicted_objects > 0) {
                ShrinkObjectMapIfSparse(shard.get(), tenant_it->second);
            }
            ++tenant_it;
        }
    }
    // Free the evicted buffers outside the shard lock.
    deferred_replicas.clear();

    auto& metrics = MasterMetricManager::instance();
    metrics.observe_mem_evicted_key_idle(idle_seconds);
    metrics.inc_mem_evicted_keys_no_access_record(no_access_record);
    metrics.observe_mem_trimmed_key_idle(trimmed_idle_seconds,
                                         trimmed_no_access_record);
    stats.trimmed_keys += static_cast<long>(trimmed_idle_seconds.size()) +
                          trimmed_no_access_record;
    for (const uint32_t seconds : idle_seconds) {
        stats.idle_sum_seconds += seconds;
        stats.idle_min_seconds = std::min(stats.idle_min_seconds, seconds);
        stats.idle_max_seconds = std::max(stats.idle_max_seconds, seconds);
    }
    stats.idle_keys += static_cast<long>(idle_seconds.size());
    stats.no_access_record += no_access_record;

    stats.freed_bytes += freed_bytes;
    stats.evicted_objects += evicted_objects;
    // Short of its quota with the task's target not yet freed: what it could
    // not free is left to the next task.
    if (walk == nullptr && freed_bytes < quota_bytes && !stats.stop_scan &&
        budget.load(std::memory_order_relaxed) > 0) {
        ++stats.short_shards;
    }
    return freed_bytes;
}

void MasterService::PlanMemoryEvictionTask(MemoryEvictionTask& task) {
    // Released discarded PutStart staging frees memory too; count it before
    // sizing the task.
    {
        std::shared_lock<std::shared_mutex> snapshot_lock(snapshot_mutex_);
        ReleaseExpiredDiscardedReplicas(std::chrono::system_clock::now());
    }
    const auto usage = WatermarkMemoryUsage();
    uint64_t target_bytes = 0;
    if (task.target_ratio >= 0.0) {
        const auto keep = static_cast<uint64_t>(
            task.target_ratio * static_cast<double>(usage.capacity_bytes));
        if (usage.used_bytes > keep) {
            target_bytes = usage.used_bytes - keep;
        }
    }
    task.target_bytes = std::max(target_bytes, task.min_free_bytes);
    // Every shard frees the same share of the memory it holds: a shard that
    // holds more frees more, which keeps the shards even as writes spread
    // over them unevenly. (The same bytes from every shard would not: the
    // shards would drift apart with the writes, some drained, some holding
    // ever older objects.)
    task.evict_fraction = usage.used_bytes == 0
                              ? 0.0
                              : static_cast<double>(task.target_bytes) /
                                    static_cast<double>(usage.used_bytes);
    task.used_ratio_at_start = usage.used_ratio();
    task.start_time = std::chrono::steady_clock::now();
    task.shards_done = 0;
    task.start_cursor = task.cursor;
    const auto now = std::chrono::system_clock::now();
    task.base_minute = LeaseMinute(now);
    task.by_lease = enable_global_lru_eviction_;
    task.heap_built = false;
    task.heap.clear();
    task.round_bound = std::chrono::system_clock::time_point::min();
    task.shard_visited.assign(task.by_lease ? kNumShards : 0, false);
    task.shard_evicted_newest.assign(
        kNumShards, std::chrono::system_clock::time_point::min());
    task.active = true;
}

void MasterService::BuildMemoryEvictionHeap(MemoryEvictionTask& task) {
    task.heap.clear();
    task.heap_generation =
        mem_evict_state_generation_.load(std::memory_order_acquire);
    const auto now = std::chrono::system_clock::now();
    uint64_t pending = 0;
    for (size_t shard_idx = 0; shard_idx < kNumShards; ++shard_idx) {
        MetadataShardAccessorRW shard(this, shard_idx);
        for (auto& [tenant_id, tenant_state] : shard->tenants) {
            ObjectMap& objects = tenant_state.metadata;
            // A task that ignores soft pins takes the soft-pinned objects
            // back from the pending lists; any task a few of the others (the
            // events that free them return most of them first).
            size_t rechecks = task.allow_soft_pinned
                                  ? objects.pending_size()
                                  : std::min<size_t>(kPendingRecheckAtTaskStart,
                                                     objects.pending_size());
            for (; rechecks > 0; --rechecks) {
                ObjectMap::value_type* node = objects.PendingHead();
                if (node == nullptr) {
                    break;
                }
                if (node->second.CountReplicas(
                        &Replica::fn_is_memory_replica) == 0) {
                    objects.SyncMemoryIndex(*node);
                    ++task.stats.index_dropped;
                } else if (EvictableButForLease(tenant_id, node->first,
                                                node->second,
                                                task.allow_soft_pinned, now)) {
                    objects.ReturnFromPending(node->second);
                    ++task.stats.from_pending;
                    ++task.stats.pending_recheck_returned;
                } else {
                    objects.RotatePending();
                }
            }
            pending += objects.pending_size();
            ObjectMap::value_type* head = objects.LruHead();
            while (head != nullptr &&
                   head->second.CountReplicas(&Replica::fn_is_memory_replica) ==
                       0) {
                objects.SyncMemoryIndex(*head);
                ++task.stats.index_dropped;
                head = objects.LruHead();
            }
            if (head != nullptr) {
                task.heap.push_back({head->second.ReadLeaseTimeout(),
                                     static_cast<uint32_t>(shard_idx),
                                     tenant_id});
            }
        }
    }
    std::make_heap(task.heap.begin(), task.heap.end());
    task.heap_built = true;
    MasterMetricManager::instance().set_mem_evict_pending_objects(
        static_cast<int64_t>(pending));
}

bool MasterService::StepMemoryEvictionByLease(MemoryEvictionTask& task,
                                              size_t max_pops) {
    const auto now = std::chrono::system_clock::now();
    const auto window = memory_eviction_batch_window_;
    // With the OpLog (etcd HA) the maps go one at a time: the first
    // reservation failure has to stop the task before another map reserves.
    const size_t threads = enable_oplog_ ? 1 : memory_eviction_threads_;
    bool exhausted = false;
    size_t pops = 0;
    std::atomic<long> offload_queued{task.stats.offload_queued};

    // One map's walk in a round, run on one of the workers.
    struct Job {
        MemoryEvictionHeapEntry entry;
        bool first_visit{false};
        MemoryEvictionLruWalk walk;
        MemoryEvictionStats stats;
        long stale{0};
    };
    const auto run_job = [&](Job& job, std::atomic<int64_t>& budget) {
        job.stats.base_minute = task.base_minute;
        // A head a read moved on, still within the round: walked again from
        // it (a stale walk evicts nothing).
        for (int attempt = 0; attempt < 4; ++attempt) {
            job.walk = MemoryEvictionLruWalk{};
            job.walk.tenant_id = &job.entry.tenant_id;
            job.walk.heap_lease = job.entry.lease;
            job.walk.bound = task.round_bound;
            job.walk.pending_recheck = kPendingRecheckPerLock;
            job.walk.first_visit = job.first_visit && attempt == 0;
            job.walk.max_objects = memory_eviction_max_objects_per_lock_;
            EvictMemoryFromShard(job.entry.shard_idx, 0.0, &job.walk,
                                 task.allow_soft_pinned, now, budget,
                                 offload_queued, job.stats);
            if (job.walk.capped) {
                ++job.stats.capped_locks;
            }
            if (!job.walk.stale) {
                break;
            }
            ++job.stale;
            if (!job.walk.head_lease ||
                *job.walk.head_lease > task.round_bound) {
                break;
            }
            job.entry.lease = *job.walk.head_lease;
        }
    };

    while (task.stats.freed_bytes < task.target_bytes &&
           !task.stats.stop_scan && pops < max_pops) {
        if (!SimpleHAServeAllowed()) {
            task.stats.stop_scan = true;
            break;
        }
        // Held for a part of a round, so an operation that needs it
        // exclusively waits for that rather than for the task.
        std::shared_lock<std::shared_mutex> snapshot_lock(snapshot_mutex_);
        // Built at the first step, and again if the serving state was
        // replaced since (a promotion, a demotion, a restore).
        if (!task.heap_built ||
            task.heap_generation !=
                mem_evict_state_generation_.load(std::memory_order_acquire)) {
            BuildMemoryEvictionHeap(task);
            task.round_bound = std::chrono::system_clock::time_point::min();
        }
        if (task.heap.empty()) {
            exhausted = true;
            break;
        }
        // A round: every map whose head is at most its bound, the oldest head
        // plus the window, evicts up to the bound. All the maps of a round
        // stop at the same lease, so the order across them holds within the
        // window wherever the workers are when the target is reached.
        if (task.heap.front().lease > task.round_bound) {
            // The oldest head is still leased: nothing more can go.
            if (task.heap.front().lease > now) {
                exhausted = true;
                break;
            }
            task.round_bound = std::min(now, task.heap.front().lease + window);
            ++task.stats.rounds;
        }
        // A part of the round, cut so that a waiting request is served soon.
        const size_t take =
            std::min(threads * kMemEvictMapsPerWorker, max_pops - pops);
        std::vector<Job> jobs;
        jobs.reserve(take);
        while (jobs.size() < take && !task.heap.empty() &&
               task.heap.front().lease <= task.round_bound) {
            std::pop_heap(task.heap.begin(), task.heap.end());
            Job job;
            job.entry = std::move(task.heap.back());
            task.heap.pop_back();
            job.first_visit = !task.shard_visited[job.entry.shard_idx];
            if (job.first_visit) {
                task.shard_visited[job.entry.shard_idx] = true;
                ++task.shards_done;
            }
            jobs.push_back(std::move(job));
        }
        pops += jobs.size();
        task.stats.popped += static_cast<long>(jobs.size());

        const uint64_t limit = task.target_bytes;
        std::atomic<int64_t> budget{static_cast<int64_t>(std::min<uint64_t>(
            limit - std::min(limit, task.stats.freed_bytes),
            static_cast<uint64_t>(std::numeric_limits<int64_t>::max())))};
        // The maps of a shard on one worker, in heap order: a shard is locked
        // by one worker at a time, and its first visit runs before its other
        // maps.
        const size_t workers = std::min(threads, jobs.size());
        if (workers <= 1) {
            for (auto& job : jobs) {
                if (budget.load(std::memory_order_relaxed) <= 0) {
                    break;
                }
                run_job(job, budget);
                if (job.stats.stop_scan) {
                    break;
                }
            }
        } else {
            std::vector<std::vector<Job*>> lanes(workers);
            for (auto& job : jobs) {
                lanes[job.entry.shard_idx % workers].push_back(&job);
            }
            std::atomic<bool> stop{false};
            std::vector<std::thread> pool;
            pool.reserve(workers);
            for (auto& lane : lanes) {
                if (lane.empty()) {
                    continue;
                }
                pool.emplace_back([&run_job, &budget, &stop, &lane] {
                    for (Job* job : lane) {
                        if (stop.load(std::memory_order_relaxed) ||
                            budget.load(std::memory_order_relaxed) <= 0) {
                            break;
                        }
                        run_job(*job, budget);
                        if (job->stats.stop_scan) {
                            stop.store(true, std::memory_order_relaxed);
                        }
                    }
                });
            }
            for (auto& worker : pool) {
                worker.join();
            }
        }
        // Every map goes back by its head, walked or not (a worker stopped
        // by the budget leaves its maps where they were).
        for (auto& job : jobs) {
            MergeMemoryEvictionStats(task.stats, job.stats);
            task.stats.stale_heads += job.stale;
            auto& boundary = task.shard_evicted_newest[job.entry.shard_idx];
            boundary = std::max(boundary, job.stats.evicted_newest_lease);
            const bool walked = job.walk.tenant_id != nullptr;
            if (walked && job.walk.tenant_gone) {
                continue;
            }
            if (walked && !job.walk.head_lease) {
                continue;  // its list is empty
            }
            if (walked) {
                job.entry.lease = *job.walk.head_lease;
            }
            task.heap.push_back(std::move(job.entry));
            std::push_heap(task.heap.begin(), task.heap.end());
        }
        if (task.from_eviction_thread) {
            NotifyScanUnitDone();
            // A waiting request is served before the rest of the round; the
            // task goes on from here in the next step.
            if (KeyedRequestsWaiting()) {
                break;
            }
        }
    }
    task.kept_oldest_head = task.heap.empty()
                                ? std::chrono::system_clock::time_point::max()
                                : task.heap.front().lease;
    if (task.stats.stop_scan) {
        FinishMemoryEvictionTask(task, /*reached=*/false);
        return true;
    }
    if (!exhausted && task.stats.freed_bytes < task.target_bytes) {
        return false;
    }
    const bool reached =
        task.stats.freed_bytes >= task.min_free_bytes &&
        (task.target_ratio < 0.0 ||
         segment_manager_.GetMemoryUsage().used_ratio() <=
             std::max(eviction_high_watermark_ratio_, task.target_ratio));
    FinishMemoryEvictionTask(task, reached);
    return true;
}

void MasterService::MergeMemoryEvictionStats(MemoryEvictionStats& into,
                                             const MemoryEvictionStats& from) {
    into.freed_bytes += from.freed_bytes;
    into.evicted_objects += from.evicted_objects;
    into.scanned += from.scanned;
    into.index_dropped += from.index_dropped;
    into.candidates += from.candidates;
    into.skipped_hard_pinned += from.skipped_hard_pinned;
    into.skipped_leased += from.skipped_leased;
    into.skipped_soft_pinned += from.skipped_soft_pinned;
    into.skipped_busy += from.skipped_busy;
    into.skipped_fenced += from.skipped_fenced;
    into.short_shards += from.short_shards;
    into.offload_queued += from.offload_queued;
    into.offload_deferred += from.offload_deferred;
    into.offload_cap_forced += from.offload_cap_forced;
    into.offload_push_failed_forced += from.offload_push_failed_forced;
    into.idle_keys += from.idle_keys;
    into.idle_sum_seconds += from.idle_sum_seconds;
    into.idle_min_seconds =
        std::min(into.idle_min_seconds, from.idle_min_seconds);
    into.idle_max_seconds =
        std::max(into.idle_max_seconds, from.idle_max_seconds);
    into.no_access_record += from.no_access_record;
    into.trimmed_keys += from.trimmed_keys;
    into.evicted_newest_lease =
        std::max(into.evicted_newest_lease, from.evicted_newest_lease);
    into.kept_unknown_age += from.kept_unknown_age;
    into.popped += from.popped;
    into.rounds += from.rounds;
    into.capped_locks += from.capped_locks;
    into.stale_heads += from.stale_heads;
    into.locks += from.locks;
    into.to_pending += from.to_pending;
    into.from_pending += from.from_pending;
    into.pending_recheck_returned += from.pending_recheck_returned;
    into.lock_us_sum += from.lock_us_sum;
    into.lock_us_max = std::max(into.lock_us_max, from.lock_us_max);
    into.offload_wait_bytes += from.offload_wait_bytes;
    into.candidate_evictable_bytes += from.candidate_evictable_bytes;
    for (size_t i = 0; i < into.evicted_bytes_by_minute.size(); ++i) {
        into.evicted_bytes_by_minute[i] += from.evicted_bytes_by_minute[i];
    }
    if (from.stop_scan && !into.stop_scan) {
        into.stop_scan = true;
        into.oplog_failure = from.oplog_failure;
    }
}

bool MasterService::StepMemoryEvictionTask(MemoryEvictionTask& task,
                                           size_t max_shards) {
    if (task.by_lease) {
        return StepMemoryEvictionByLease(task, max_shards);
    }
    const auto now = std::chrono::system_clock::now();
    const auto pass_done = [&task] {
        return task.stats.freed_bytes >= task.target_bytes;
    };

    size_t processed = 0;
    std::atomic<long> offload_queued{task.stats.offload_queued};
    while (!pass_done() && processed < max_shards &&
           task.shards_done < kNumShards && !task.stats.stop_scan) {
        if (!SimpleHAServeAllowed()) {
            task.stats.stop_scan = true;
            break;
        }
        const size_t batch =
            std::min({kMemEvictShardsPerBatch, max_shards - processed,
                      kNumShards - task.shards_done});
        // What is left of the target. Every shard evicts up to its quota;
        // this only stops the task within one object of its target, which
        // the shards' overshoot (up to one object each) reaches before the
        // end of the pass. The shards it holds back are wherever the pass
        // ends, and a task starts at a random shard: no shard is held back
        // task after task.
        const uint64_t limit = task.target_bytes;
        std::atomic<int64_t> budget{static_cast<int64_t>(std::min<uint64_t>(
            limit - std::min(limit, task.stats.freed_bytes),
            static_cast<uint64_t>(std::numeric_limits<int64_t>::max())))};
        std::vector<MemoryEvictionStats> batch_stats(batch);
        for (auto& stats : batch_stats) {
            stats.base_minute = task.base_minute;
        }
        {
            // Held for one batch, so an operation that needs it exclusively
            // waits for those shards rather than for the task.
            std::shared_lock<std::shared_mutex> snapshot_lock(snapshot_mutex_);
            const auto run = [&](size_t i) {
                EvictMemoryFromShard((task.cursor + i) % kNumShards,
                                     task.evict_fraction, nullptr,
                                     task.allow_soft_pinned, now, budget,
                                     offload_queued, batch_stats[i]);
            };
            // With the OpLog (etcd HA) the shards run one at a time: the
            // first reservation failure has to stop the pass before another
            // shard reserves.
            if (batch == 1 || enable_oplog_) {
                for (size_t i = 0; i < batch; ++i) {
                    run(i);
                    if (batch_stats[i].stop_scan) {
                        break;
                    }
                }
            } else {
                std::vector<std::thread> workers;
                workers.reserve(batch);
                for (size_t i = 0; i < batch; ++i) {
                    workers.emplace_back(run, i);
                }
                for (auto& worker : workers) {
                    worker.join();
                }
            }
        }
        for (size_t i = 0; i < batch; ++i) {
            MergeMemoryEvictionStats(task.stats, batch_stats[i]);
            auto& boundary =
                task.shard_evicted_newest[(task.cursor + i) % kNumShards];
            boundary = std::max(boundary, batch_stats[i].evicted_newest_lease);
        }
        task.cursor = (task.cursor + batch) % kNumShards;
        task.shards_done += batch;
        processed += batch;
        if (task.from_eviction_thread) {
            NotifyScanUnitDone();
            // A waiting request is served before the next batch; the task
            // goes on from here in the next step.
            if (KeyedRequestsWaiting()) {
                break;
            }
        }
    }

    if (task.stats.stop_scan) {
        FinishMemoryEvictionTask(task, /*reached=*/false);
        return true;
    }
    if (!pass_done() && task.shards_done < kNumShards) {
        return false;
    }
    // One pass, and no more: the low watermark only sizes the task. It is
    // done when it freed what an allocation failure asked for and memory is
    // back under the high watermark, so that no new task starts; what the
    // pass could not free is the next task's once memory is over the high
    // watermark again.
    const bool reached =
        task.stats.freed_bytes >= task.min_free_bytes &&
        (task.target_ratio < 0.0 ||
         WatermarkMemoryUsage().used_ratio() <=
             std::max(eviction_high_watermark_ratio_, task.target_ratio));
    FinishMemoryEvictionTask(task, reached);
    return true;
}

bool MasterService::NextMemoryEvictionAllowsSoftPinned(
    const MemoryEvictionTask& task) const {
    return allow_evict_soft_pinned_objects_ && !task.reached;
}

MasterService::MemoryEvictionOrder MasterService::MemoryEvictionOrderOf(
    const MemoryEvictionTask& task,
    const std::chrono::system_clock::time_point& now) const {
    MemoryEvictionOrder order;
    const auto& stats = task.stats;
    // The oldest candidate kept: each shard as its last scan left it (the
    // task's last pass that reached it, or an earlier task for the shards
    // the task did not reach).
    // By lease: the oldest head the task left in its heap (objects that
    // cannot be evicted are in the pending lists, not candidates).
    auto kept_oldest = std::chrono::system_clock::time_point::max();
    if (task.by_lease) {
        kept_oldest = task.kept_oldest_head;
    } else {
        const uint64_t generation =
            mem_evict_state_generation_.load(std::memory_order_acquire);
        for (const auto& record : mem_evict_shard_records_) {
            if (record.valid && record.generation == generation) {
                kept_oldest = std::min(kept_oldest, record.kept_oldest_lease);
            }
        }
    }
    const auto none_kept = std::chrono::system_clock::time_point::max();
    if (stats.evicted_newest_lease !=
            std::chrono::system_clock::time_point::min() &&
        kept_oldest != none_kept) {
        order.inversion_seconds = std::chrono::duration<double>(
                                      stats.evicted_newest_lease - kept_oldest)
                                      .count();
        // Evicted in a minute after the kept candidate's: the bins newer
        // than its own.
        const int64_t kept_bin =
            std::clamp<int64_t>(task.base_minute - LeaseMinute(kept_oldest), 0,
                                static_cast<int64_t>(kLeaseMinuteBins));
        for (int64_t bin = 0; bin < kept_bin; ++bin) {
            order.inverted_bytes += stats.evicted_bytes_by_minute[bin];
        }
    }
    std::vector<int64_t> ages;
    for (const auto& boundary : task.shard_evicted_newest) {
        if (boundary != std::chrono::system_clock::time_point::min()) {
            ages.push_back(
                std::chrono::duration_cast<std::chrono::seconds>(now - boundary)
                    .count());
        }
    }
    order.boundary_shards = ages.size();
    if (!ages.empty()) {
        std::sort(ages.begin(), ages.end());
        const auto at = [&ages](double q) {
            return ages[static_cast<size_t>(
                q * static_cast<double>(ages.size() - 1))];
        };
        order.boundary_age_p1_s = at(0.01);
        order.boundary_age_p50_s = at(0.5);
        order.boundary_age_p99_s = at(0.99);
    }
    return order;
}

void MasterService::FinishMemoryEvictionTask(MemoryEvictionTask& task,
                                             bool reached) {
    const auto& stats = task.stats;
    task.active = false;
    task.reached = reached;
    const bool made_progress = stats.evicted_objects > 0;
    const bool success = made_progress || stats.offload_deferred > 0;
    // A task an allocation failure started took the request over
    // (RunMemoryEvictionStep cleared need_mem_eviction_), and a failure
    // during the task asks the next one. The request stands again if the
    // OpLog had no room, or if nothing was freed while some objects could
    // be evicted (offloads not queued).
    if (stats.stop_scan) {
        if (stats.oplog_failure == ErrorCode::TASK_PENDING_LIMIT_EXCEEDED) {
            need_mem_eviction_ = true;
        }
    } else if (task.triggered_by_allocation_failure && !success &&
               stats.candidates > 0) {
        need_mem_eviction_ = true;
    }
    if (task.from_eviction_thread) {
        mem_evict_soft_pinned_next_ = NextMemoryEvictionAllowsSoftPinned(task);
        // A task that is to ignore soft pins, where this one kept them, starts
        // at once: it can evict what this one could not. Otherwise the next
        // task would find the same objects it cannot evict.
        const bool ignores_soft_pins_next =
            mem_evict_soft_pinned_next_ && !task.allow_soft_pinned;
        if (!reached && !ignores_soft_pins_next) {
            mem_evict_backoff_until_ =
                std::chrono::steady_clock::now() + kMemEvictBackoff;
        }
    }

    if (success) {
        MasterMetricManager::instance().inc_eviction_success(
            stats.evicted_objects, stats.freed_bytes);
        MasterMetricManager::instance().inc_mem_eviction_success(
            stats.evicted_objects, stats.freed_bytes);
    } else {
        MasterMetricManager::instance().inc_eviction_fail();
        MasterMetricManager::instance().inc_mem_eviction_fail();
    }

    const auto elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - task.start_time)
            .count();
    const double end_ratio = WatermarkMemoryUsage().used_ratio();
    const auto now = std::chrono::system_clock::now();
    const auto outcome = MemoryEvictionOrderOf(task, now);
    if (task.from_eviction_thread) {
        auto& metrics = MasterMetricManager::instance();
        metrics.inc_mem_evict_tasks(reached);
        metrics.observe_mem_evict_task_duration_ms(elapsed_ms);
        metrics.set_mem_evict_last_task_ratios(task.used_ratio_at_start,
                                               end_ratio, task.target_ratio);
        if (stats.idle_keys > 0) {
            metrics.set_mem_evict_round_idle(stats.idle_min_seconds,
                                             stats.idle_max_seconds);
        }
        if (outcome.inversion_seconds) {
            metrics.set_mem_evict_round_inversion(*outcome.inversion_seconds,
                                                  outcome.inverted_bytes);
        }
    }
    const double offload_wait_ratio =
        stats.offload_wait_bytes + stats.candidate_evictable_bytes == 0
            ? 0.0
            : static_cast<double>(stats.offload_wait_bytes) /
                  static_cast<double>(stats.offload_wait_bytes +
                                      stats.candidate_evictable_bytes);
    LOG(INFO)
        << "[EVICT-RESULT] evicted_count=" << stats.evicted_objects
        << ", freed_bytes=" << stats.freed_bytes << ", reached=" << reached
        << ", trigger="
        << (task.triggered_by_allocation_failure ? "allocation_failure"
                                                 : "high_watermark")
        << ", soft_pinned_allowed=" << task.allow_soft_pinned
        << ", memory_ratio_start=" << task.used_ratio_at_start
        << ", memory_ratio_end=" << end_ratio
        << ", target_ratio=" << task.target_ratio
        << ", target_bytes=" << task.target_bytes
        << ", evict_fraction=" << task.evict_fraction
        << ", shards=" << task.shards_done
        << ", short_shards=" << stats.short_shards << ", shortfall_bytes="
        << (task.target_bytes > stats.freed_bytes
                ? task.target_bytes - stats.freed_bytes
                : 0)
        << ", min_free_bytes=" << task.min_free_bytes
        << ", scanned=" << stats.scanned
        << ", index_dropped=" << stats.index_dropped
        << ", candidates=" << stats.candidates << ", elapsed_ms=" << elapsed_ms
        << ", idle_avg_s="
        << (stats.idle_keys > 0 ? stats.idle_sum_seconds /
                                      static_cast<uint64_t>(stats.idle_keys)
                                : 0)
        << ", idle_min_s=" << (stats.idle_keys > 0 ? stats.idle_min_seconds : 0)
        << ", idle_max_s=" << stats.idle_max_seconds
        << ", no_access_record=" << stats.no_access_record
        << ", trimmed_keys=" << stats.trimmed_keys
        << ", mode=" << (task.by_lease ? "by_lease" : "by_fraction")
        << ", popped=" << stats.popped << ", rounds=" << stats.rounds
        << ", capped_locks=" << stats.capped_locks << ", evict_threads="
        << (task.by_lease ? (enable_oplog_ ? 1 : memory_eviction_threads_) : 0)
        << ", stale_heads=" << stats.stale_heads << ", locks=" << stats.locks
        << ", lock_us_avg="
        << (stats.locks > 0
                ? stats.lock_us_sum / static_cast<uint64_t>(stats.locks)
                : 0)
        << ", lock_us_max=" << stats.lock_us_max
        << ", to_pending=" << stats.to_pending
        << ", from_pending=" << stats.from_pending
        << ", pending_recheck_returned=" << stats.pending_recheck_returned
        << ", offload_wait_ratio=" << offload_wait_ratio << ", inversion_s="
        << (outcome.inversion_seconds
                ? std::to_string(*outcome.inversion_seconds)
                : std::string("na"))
        << ", inverted_bytes=" << outcome.inverted_bytes
        << ", kept_unknown_age=" << stats.kept_unknown_age
        << ", boundary_shards=" << outcome.boundary_shards
        << ", boundary_age_p1_s=" << outcome.boundary_age_p1_s
        << ", boundary_age_p50_s=" << outcome.boundary_age_p50_s
        << ", boundary_age_p99_s=" << outcome.boundary_age_p99_s;
    if (!reached && !stats.stop_scan && task.from_eviction_thread) {
        // Why the memory could not be freed, and what holds the next task
        // off: without this, an over-watermark table of objects that cannot
        // be evicted rescanned every shard every loop.
        LOG(WARNING) << "[EVICT] Still over the high watermark after a pass; "
                        "skipped hard_pinned="
                     << stats.skipped_hard_pinned
                     << ", leased=" << stats.skipped_leased
                     << ", soft_pinned=" << stats.skipped_soft_pinned
                     << ", busy=" << stats.skipped_busy
                     << ", fenced=" << stats.skipped_fenced
                     << ", offload_deferred=" << stats.offload_deferred
                     << (mem_evict_soft_pinned_next_ && !task.allow_soft_pinned
                             ? "; next task at once, ignoring soft pins"
                             : "; next task in " +
                                   std::to_string(kMemEvictBackoff.count()) +
                                   "ms");
    }
    if (offload_on_evict_ && stats.evicted_objects == 0 &&
        stats.offload_deferred > 0) {
        LOG(WARNING) << "[EVICT] No memory freed this cycle; "
                     << stats.offload_deferred
                     << " objects deferred for disk offload. "
                        "Consider lowering eviction_high_watermark_ratio.";
    }
    if (stats.offload_cap_forced > 0) {
        LOG(WARNING) << "[EVICT] Offload cap ("
                     << static_cast<long>(offloading_queue_limit_ *
                                          offload_cap_ratio_)
                     << ") reached; force-evicted " << stats.offload_cap_forced
                     << " object(s) without disk offload this cycle.";
    }
    if (stats.offload_push_failed_forced > 0) {
        LOG(WARNING) << "[EVICT] PushOffloadingQueue failed for "
                     << stats.offload_push_failed_forced
                     << " object(s); force-evicted without disk offload "
                        "(offload_force_evict=true).";
    }
}

bool MasterService::RunMemoryEvictionStep() {
    if (!mem_evict_task_.active) {
        const auto steady_now = std::chrono::steady_clock::now();
        if (steady_now < mem_evict_backoff_until_) {
            return false;
        }
        // Right after a Simple HA promotion every object counts as leased
        // until the lease floor (invariant 11): a task would scan every shard
        // and evict nothing.
        if (std::chrono::system_clock::now().time_since_epoch().count() <
            simple_ha_lease_floor_.load(std::memory_order_relaxed)) {
            return false;
        }
        // Without the segments of sub-healthy clients (client-state.md
        // 3.1): their free space takes no write, so with the others full
        // the ratio would stay below the watermark and nothing be evicted.
        const auto usage = WatermarkMemoryUsage();
        const double used_ratio = usage.used_ratio();
        const bool over_watermark = used_ratio > eviction_high_watermark_ratio_;
        const bool allocation_failed =
            need_mem_eviction_ && eviction_ratio_ > 0.0;
        if (!over_watermark && !allocation_failed) {
            return false;
        }
        LOG(INFO) << "[EVICT-TRIGGER] memory_ratio=" << used_ratio
                  << " high_watermark=" << eviction_high_watermark_ratio_
                  << " low_watermark=" << eviction_low_watermark_ratio_
                  << " need_mem_eviction=" << need_mem_eviction_
                  << " eviction_ratio=" << eviction_ratio_;
        mem_evict_task_ = MemoryEvictionTask{};
        mem_evict_task_.target_ratio = eviction_low_watermark_ratio_;
        mem_evict_task_.triggered_by_allocation_failure = allocation_failed;
        // An allocation can fail below the low watermark (fragmentation, a
        // large object): free a batch anyway. This task answers the failure;
        // one during the task asks the next task.
        if (allocation_failed) {
            need_mem_eviction_ = false;
            mem_evict_task_.min_free_bytes = static_cast<uint64_t>(
                eviction_ratio_ * static_cast<double>(usage.capacity_bytes));
        }
        mem_evict_task_.allow_soft_pinned = mem_evict_soft_pinned_next_;
        // Where a pass ends, the shards' overshoot has used up the target and
        // the last shards free less than their quota: a random start keeps
        // that from being the same shards every task.
        mem_evict_task_.cursor = randomIndex(kNumShards);
        PlanMemoryEvictionTask(mem_evict_task_);
    }
    // By lease a step is up to a round's worth of maps, in parts of
    // kMemEvictMapsPerWorker a worker, between which a waiting request goes
    // first; by fraction, mem_evict_shards_per_round_ shards.
    StepMemoryEvictionTask(
        mem_evict_task_,
        mem_evict_task_.by_lease
            ? std::max<size_t>(mem_evict_shards_per_round_, kNumShards)
            : mem_evict_shards_per_round_);
    return true;
}

void MasterService::BatchEvict(double evict_ratio_target,
                               double /*evict_ratio_lowerbound*/) {
    const auto usage = segment_manager_.GetMemoryUsage();
    uint64_t left =
        evict_ratio_target >= 1.0
            ? std::numeric_limits<uint64_t>::max()
            : static_cast<uint64_t>(std::ceil(
                  evict_ratio_target * static_cast<double>(usage.used_bytes)));
    bool allow_soft_pinned = false;
    bool triggered_by_allocation_failure = need_mem_eviction_.exchange(false);
    // Bounds the call when writers keep filling memory meanwhile.
    constexpr int kMaxPasses = 16;
    for (int pass = 0; pass < kMaxPasses; ++pass) {
        MemoryEvictionTask task;
        task.target_ratio = -1.0;
        task.min_free_bytes = left;
        task.allow_soft_pinned = allow_soft_pinned;
        task.triggered_by_allocation_failure = triggered_by_allocation_failure;
        task.cursor = randomIndex(kNumShards);
        task.from_eviction_thread = false;
        PlanMemoryEvictionTask(task);
        while (!StepMemoryEvictionTask(task, kNumShards)) {
        }
        if (task.reached || task.stats.stop_scan) {
            return;
        }
        if (left != std::numeric_limits<uint64_t>::max()) {
            left -= std::min(left, task.stats.freed_bytes);
        }
        const bool soft_pinned_next = NextMemoryEvictionAllowsSoftPinned(task);
        // A pass that freed nothing ends the call, unless the next one may
        // take the soft-pinned objects this one left alone.
        if (task.stats.freed_bytes == 0 &&
            (allow_soft_pinned || !soft_pinned_next)) {
            return;
        }
        allow_soft_pinned = soft_pinned_next;
        triggered_by_allocation_failure = false;
    }
}

void MasterService::NoFBatchEvict(double evict_ratio_target,
                                  double evict_ratio_lowerbound) {
    if (evict_ratio_target < evict_ratio_lowerbound) {
        LOG(ERROR) << "nof_evict_ratio_target=" << evict_ratio_target
                   << ", nof_evict_ratio_lowerbound=" << evict_ratio_lowerbound
                   << ", error=invalid_params";
        evict_ratio_lowerbound = evict_ratio_target;
    }

    auto now = std::chrono::system_clock::now();
    long evicted_count = 0;
    long object_count = 0;
    uint64_t total_freed_size = 0;
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);

    auto is_evictable_nof_replica = [](const Replica& replica) {
        return replica.is_nof_replica() && replica.is_completed() &&
               replica.get_refcnt() == 0;
    };

    size_t start_idx = randomIndex(metadata_shards_.size());
    for (size_t i = 0; i < metadata_shards_.size(); i++) {
        MetadataShardAccessorRW shard(
            this, (start_idx + i) % metadata_shards_.size());
        DiscardExpiredProcessingReplicas(shard, now);
        for (const auto& [tenant_id, tenant_state] : shard->tenants) {
            object_count += tenant_state.metadata.size();
        }

        const long ideal_evict_num =
            std::ceil(object_count * evict_ratio_target) - evicted_count;
        if (ideal_evict_num <= 0) {
            continue;
        }

        long shard_evicted_count = 0;
        for (auto tenant_it = shard->tenants.begin();
             tenant_it != shard->tenants.end() &&
             shard_evicted_count < ideal_evict_num;) {
            auto& tenant_state = tenant_it->second;
            for (auto it = tenant_state.metadata.begin();
                 it != tenant_state.metadata.end() &&
                 shard_evicted_count < ideal_evict_num;) {
                auto& metadata = it->second;
                if (metadata.IsHardPinned() ||
                    !IsObjectLeaseExpired(metadata, now) ||
                    IsSoftPinActive(tenant_it->first, it->first, metadata,
                                    now)) {
                    ++it;
                    continue;
                }

                // Probe: any NoF replicas eligible for eviction?
                const bool has_evictable_nof =
                    metadata.HasReplica(is_evictable_nof_replica);
                if (!has_evictable_nof) {
                    ++it;
                    continue;
                }

                // HA strong consistency: persist BEFORE erasing NoF replicas.
                // Skip the key on persist failure.
                if (enable_oplog_ && ordered_oplog_writer_) {
                    auto remaining = BuildRemainingReplicaDescriptors(
                        metadata, is_evictable_nof_replica);
                    if (enable_oplog_) {
                        auto reservation = ReserveBatchOpLogSlot();
                        if (!reservation) {
                            LOG(WARNING)
                                << "NoFBatchEvict: OpLog reservation failed "
                                   "for key="
                                << it->first << ", err="
                                << static_cast<int>(reservation.error())
                                << ", skipping eviction";
                            ++it;
                            continue;
                        }
                        std::vector<ReplicaID> removed_ids;
                        metadata.VisitReplicas(
                            is_evictable_nof_replica,
                            [&removed_ids](Replica& replica) {
                                removed_ids.push_back(replica.id());
                                replica.mark_removed();
                            });
                        const size_t removed_count = removed_ids.size();
                        tl::expected<OpLogEntry, ErrorCode> persist_result;
                        if (remaining.empty()) {
                            persist_result =
                                AppendReservedOpLogWithDurableFinalize(
                                    std::move(reservation.value()),
                                    OpType::REMOVE, tenant_it->first.value(),
                                    it->first, {},
                                    [this,
                                     removed_ids = std::move(removed_ids)](
                                        const OpLogEntry& durable_entry) {
                                        FinalizeRemovedReplicasAfterDurable(
                                            durable_entry, removed_ids,
                                            QuotaEraseMode::kFull);
                                    });
                        } else {
                            persist_result = AppendReservedOpLogWithDurableFinalize(
                                std::move(reservation.value()), OpType::PUT_END,
                                tenant_it->first.value(), it->first,
                                SerializeMetadataForOpLogFromReplicaDescriptors(
                                    metadata, remaining),
                                [this, removed_ids = std::move(removed_ids)](
                                    const OpLogEntry& durable_entry) {
                                    FinalizeRemovedReplicasAfterDurable(
                                        durable_entry, removed_ids,
                                        QuotaEraseMode::kFull);
                                });
                        }
                        if (!persist_result) {
                            LOG(WARNING)
                                << "NoFBatchEvict: OpLog persist failed for "
                                   "key="
                                << it->first << ", err="
                                << static_cast<int>(persist_result.error())
                                << ", skipping eviction";
                            ++it;
                            continue;
                        }
                        total_freed_size += metadata.size * removed_count;
                        shard_evicted_count++;
                        ++it;
                        continue;
                    }

                    tl::expected<OpLogEntry, ErrorCode> persist_result;
                    if (remaining.empty()) {
                        persist_result = AppendOpLogWithDurableFinalize(
                            OpType::REMOVE, tenant_it->first.value(), it->first,
                            {}, nullptr);
                    } else {
                        persist_result = AppendOpLogWithDurableFinalize(
                            OpType::PUT_END, tenant_it->first.value(),
                            it->first,
                            SerializeMetadataForOpLogFromReplicaDescriptors(
                                metadata, remaining),
                            nullptr);
                    }
                    if (!persist_result) {
                        LOG(WARNING)
                            << "NoFBatchEvict: OpLog persist failed for key="
                            << it->first << ", err="
                            << static_cast<int>(persist_result.error())
                            << ", skipping eviction";
                        ++it;
                        continue;
                    }
                }

                const size_t erased =
                    metadata.EraseReplicas(is_evictable_nof_replica);
                if (erased == 0) {
                    ++it;
                    continue;
                }

                total_freed_size += metadata.size * erased;
                shard_evicted_count++;
                PublishKvRemovedAfterEvict(it->first, metadata.size * erased,
                                           "disk", metadata, tenant_it->first);
                if (!metadata.IsValid()) {
                    it = EraseMetadata(tenant_state, it, tenant_it->first,
                                       QuotaEraseMode::kFull, &shard);
                } else {
                    AppendSimpleHAObjectPostImage(tenant_it->first, it->first,
                                                  metadata);
                    ++it;
                }
            }
            if (tenant_state.Empty()) {
                tenant_it = shard->tenants.erase(tenant_it);
            } else {
                ++tenant_it;
            }
        }
        evicted_count += shard_evicted_count;
    }

    if (evicted_count > 0) {
        need_nof_eviction_ = false;
        MasterMetricManager::instance().inc_eviction_success(evicted_count,
                                                             total_freed_size);
        MasterMetricManager::instance().inc_nof_eviction_success(
            evicted_count, total_freed_size);
    } else {
        if (object_count == 0) {
            need_nof_eviction_ = false;
        }
        MasterMetricManager::instance().inc_eviction_fail();
        MasterMetricManager::instance().inc_nof_eviction_fail();
    }

    VLOG(1) << "action=evict_nof_replicas"
            << ", evicted_count=" << evicted_count
            << ", total_freed_size=" << total_freed_size;
}

void MasterService::PublishHeartbeatSnapshot(
    const std::unordered_map<UUID, std::chrono::steady_clock::time_point,
                             boost::hash<UUID>>& client_ttl,
    std::chrono::steady_clock::time_point now, bool trusted) {
    auto snapshot = std::make_shared<HeartbeatSnapshot>();
    snapshot->taken_at = now;
    snapshot->trusted = trusted;
    const auto ttl = std::chrono::seconds(client_live_ttl_sec_);
    int64_t lost_clients = 0;
    snapshot->last_ping.reserve(client_ttl.size());
    for (const auto& [client_id, deadline] : client_ttl) {
        // The TTL deadline is set to the processing time of the last ping
        // plus the TTL.
        const auto last_ping = deadline - ttl;
        snapshot->last_ping.emplace(client_id, last_ping);
        if (trusted && now - last_ping > heartbeat_lost_threshold_) {
            ++lost_clients;
        }
    }
    // Expired clients (client-state.md 3.2): under EC their replicas in a
    // live stripe are still given; their heartbeats say lost, so readers
    // decode them at once. Not counted in master_heartbeat_lost_clients
    // (not yet expired), but in master_client_state{state="expired"}.
    if (expired_count_.load(std::memory_order_acquire) > 0) {
        std::shared_lock<std::shared_mutex> lock(expired_mutex_);
        for (const auto& [client_id, expired] : expired_clients_) {
            snapshot->last_ping.emplace(client_id, expired.last_ping);
        }
    }
    {
        auto allocator_access = segment_manager_.getAllocatorAccess();
        snapshot->owner_by_segment = allocator_access.GetSegmentOwners();
        snapshot->host_by_segment = allocator_access.GetSegmentHosts();
    }
    for (const auto& [name, owner] : snapshot->owner_by_segment) {
        auto host_it = snapshot->host_by_segment.find(name);
        if (host_it != snapshot->host_by_segment.end()) {
            snapshot->host_by_client.emplace(owner, host_it->second);
        }
    }

    // Sub-healthy clients (client-state.md 3.1): heartbeat lost, not expired
    // (those have left client_ttl). Not judged on an untrusted snapshot, nor
    // one restored by a promotion and not heard from yet (its heartbeat may
    // still wait on the old leader: 3.4). Their memory segments take no new
    // allocation, unless they are on kFenceSuspendHosts hosts or more, or
    // hold every memory segment (no healthy one left: a two-host cluster
    // whose pings both lag): a group event, the master more likely stalled
    // than they all failed.
    std::unordered_set<UUID, boost::hash<UUID>> sub_healthy;
    std::unordered_set<std::string> sub_healthy_hosts;
    if (trusted) {
        const std::chrono::steady_clock::time_point grace_end{
            std::chrono::steady_clock::duration{
                simple_ha_restored_client_grace_until_.load(
                    std::memory_order_relaxed)}};
        std::shared_lock<std::shared_mutex> client_lock(client_mutex_,
                                                        std::defer_lock);
        if (now < grace_end) {
            client_lock.lock();
        }
        for (const auto& [client_id, deadline] : client_ttl) {
            if (now - (deadline - ttl) <= heartbeat_lost_threshold_) {
                continue;
            }
            if (client_lock.owns_lock() &&
                simple_ha_pending_remount_clients_.contains(client_id)) {
                continue;
            }
            sub_healthy.insert(client_id);
            // A client without a memory segment has nothing fenced, and
            // does not count as a host.
            auto host_it = snapshot->host_by_client.find(client_id);
            if (host_it != snapshot->host_by_client.end()) {
                sub_healthy_hosts.insert(host_it->second);
            }
        }
    }
    for (const auto& [name, owner] : snapshot->owner_by_segment) {
        if (sub_healthy.contains(owner) &&
            !snapshot->host_by_client.contains(owner)) {
            // Segments without a host id: their client counts as one.
            std::ostringstream host;
            host << "client:" << owner;
            sub_healthy_hosts.insert(host.str());
        }
    }
    const bool many_hosts = sub_healthy_hosts.size() >= kFenceSuspendHosts;
    bool every_segment =
        !sub_healthy.empty() && !snapshot->owner_by_segment.empty();
    for (const auto& [name, owner] : snapshot->owner_by_segment) {
        if (!every_segment) break;
        every_segment = sub_healthy.contains(owner);
    }
    const bool group_event = many_hosts || every_segment;
    if (group_event) {
        MasterMetricManager::instance().inc_allocation_fence_suspended();
        if (!fence_suspended_) {
            LOG(WARNING) << "action=allocation_fence_suspended, hosts="
                         << sub_healthy_hosts.size()
                         << ", clients=" << sub_healthy.size() << ", reason="
                         << (many_hosts ? "hosts" : "no_healthy_segment")
                         << ": too many hosts lost their heartbeat at once, "
                            "the master itself may have stalled; their "
                            "segments still take allocations";
        }
    } else {
        if (fence_suspended_) {
            LOG(INFO) << "action=allocation_fence_resumed, hosts="
                      << sub_healthy_hosts.size();
        }
        snapshot->fenced_clients = sub_healthy;
        for (const auto& [name, owner] : snapshot->owner_by_segment) {
            if (sub_healthy.contains(owner)) {
                snapshot->fenced_segments.insert(name);
            }
        }
    }
    fence_suspended_ = group_event;
    const size_t fenced_segments = snapshot->fenced_segments.size();
    const bool any_fenced = !snapshot->fenced_clients.empty();
    std::atomic_store(
        &heartbeat_snapshot_,
        std::shared_ptr<const HeartbeatSnapshot>(std::move(snapshot)));
    any_fenced_.store(any_fenced, std::memory_order_release);
    auto& metrics = MasterMetricManager::instance();
    metrics.set_heartbeat_lost_clients(lost_clients);
    metrics.set_fenced_segments(static_cast<int64_t>(fenced_segments));
    const auto expired =
        static_cast<int64_t>(expired_count_.load(std::memory_order_relaxed));
    metrics.set_client_states(
        static_cast<int64_t>(client_ttl.size() - sub_healthy.size()),
        static_cast<int64_t>(sub_healthy.size()), expired);
}

std::shared_ptr<const MasterService::HeartbeatSnapshot>
MasterService::LoadFencingSnapshot() const {
    if (!any_fenced_.load(std::memory_order_acquire)) {
        return nullptr;
    }
    auto snapshot = LoadHeartbeatSnapshot();
    if (snapshot == nullptr || snapshot->fenced_clients.empty()) {
        return nullptr;
    }
    return snapshot;
}

bool MasterService::IsClientFenced(const UUID& client_id) const {
    const auto snapshot = LoadFencingSnapshot();
    return snapshot != nullptr && snapshot->fenced_clients.contains(client_id);
}

StorageUsage MasterService::WatermarkMemoryUsage() const {
    const auto snapshot = LoadFencingSnapshot();
    if (snapshot == nullptr || snapshot->fenced_segments.empty()) {
        return segment_manager_.GetMemoryUsage();
    }
    return segment_manager_.GetMemoryUsageWithout(snapshot->fenced_segments);
}

std::shared_ptr<const MasterService::HeartbeatSnapshot>
MasterService::LoadHeartbeatSnapshot() const {
    return std::atomic_load(&heartbeat_snapshot_);
}

ReplicaHeartbeat MasterService::HeartbeatOfReplica(
    const Replica& replica, const Replica::Descriptor& descriptor,
    const HeartbeatSnapshot* snapshot,
    std::chrono::steady_clock::time_point now,
    std::chrono::milliseconds heartbeat_lost_threshold) {
    ReplicaHeartbeat heartbeat;
    std::optional<UUID> owner;
    if (replica.is_memory_replica() || replica.is_nof_replica()) {
        const auto names = replica.get_segment_names();
        if (snapshot != nullptr && !names.empty() && names[0].has_value()) {
            const auto owner_it = snapshot->owner_by_segment.find(*names[0]);
            if (owner_it != snapshot->owner_by_segment.end()) {
                owner = owner_it->second;
            }
            const auto host_it = snapshot->host_by_segment.find(*names[0]);
            if (host_it != snapshot->host_by_segment.end()) {
                heartbeat.host_id = host_it->second;
            }
        }
        if (heartbeat.host_id.empty()) {
            const auto& buffer =
                replica.is_memory_replica()
                    ? std::get<MemoryDescriptor>(descriptor.descriptor_variant)
                          .buffer_descriptor
                    : std::get<NoFDescriptor>(descriptor.descriptor_variant)
                          .buffer_descriptor;
            heartbeat.host_id =
                ResolveMooncakeHostId(buffer.transport_endpoint_);
        }
    } else if (replica.is_local_disk_replica()) {
        const auto& disk =
            std::get<LocalDiskDescriptor>(descriptor.descriptor_variant);
        owner = disk.client_id;
        if (snapshot != nullptr) {
            const auto host_it = snapshot->host_by_client.find(disk.client_id);
            if (host_it != snapshot->host_by_client.end()) {
                heartbeat.host_id = host_it->second;
            }
        }
        if (heartbeat.host_id.empty()) {
            heartbeat.host_id = ResolveMooncakeHostId(disk.transport_endpoint);
        }
    }

    // A snapshot older than two monitor rounds means the monitor itself is
    // stalled: its ping times say nothing about the clients.
    if (snapshot == nullptr || !snapshot->trusted || !owner.has_value() ||
        now - snapshot->taken_at >
            2 * std::chrono::milliseconds(kClientMonitorSleepMs)) {
        return heartbeat;
    }
    const auto ping_it = snapshot->last_ping.find(*owner);
    if (ping_it == snapshot->last_ping.end()) {
        return heartbeat;
    }
    const auto lost = now - ping_it->second;
    if (lost > heartbeat_lost_threshold) {
        heartbeat.heartbeat_lost_ms = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::seconds>(lost).count() *
            1000);
    }
    return heartbeat;
}

bool MasterService::OrderReplicasByHeartbeat(
    std::vector<Replica::Descriptor>& replicas,
    std::vector<ReplicaHeartbeat>& heartbeats) {
    if (replicas.size() < 2 || heartbeats.size() != replicas.size()) {
        return false;
    }
    bool changed = false;
    const auto order_type = [&](auto holds_type, bool ascending) {
        std::vector<size_t> positions;
        for (size_t i = 0; i < replicas.size(); ++i) {
            if (holds_type(replicas[i])) {
                positions.push_back(i);
            }
        }
        if (positions.size() < 2) {
            return;
        }
        std::vector<size_t> order = positions;
        std::stable_sort(order.begin(), order.end(), [&](size_t a, size_t b) {
            return ascending ? heartbeats[a].heartbeat_lost_ms <
                                   heartbeats[b].heartbeat_lost_ms
                             : heartbeats[a].heartbeat_lost_ms >
                                   heartbeats[b].heartbeat_lost_ms;
        });
        if (order == positions) {
            return;
        }
        changed = true;
        std::vector<Replica::Descriptor> sorted_replicas;
        std::vector<ReplicaHeartbeat> sorted_heartbeats;
        sorted_replicas.reserve(order.size());
        sorted_heartbeats.reserve(order.size());
        for (const size_t from : order) {
            sorted_replicas.push_back(std::move(replicas[from]));
            sorted_heartbeats.push_back(std::move(heartbeats[from]));
        }
        for (size_t i = 0; i < positions.size(); ++i) {
            replicas[positions[i]] = std::move(sorted_replicas[i]);
            heartbeats[positions[i]] = std::move(sorted_heartbeats[i]);
        }
    };
    order_type(
        [](const Replica::Descriptor& d) {
            return std::holds_alternative<MemoryDescriptor>(
                d.descriptor_variant);
        },
        true);
    order_type(
        [](const Replica::Descriptor& d) {
            return std::holds_alternative<NoFDescriptor>(d.descriptor_variant);
        },
        true);
    order_type(
        [](const Replica::Descriptor& d) {
            return std::holds_alternative<LocalDiskDescriptor>(
                d.descriptor_variant);
        },
        false);
    return changed;
}

void MasterService::ClientMonitorFunc() {
    std::unordered_map<UUID, std::chrono::steady_clock::time_point,
                       boost::hash<UUID>>
        client_ttl;
    std::optional<std::chrono::steady_clock::time_point> last_round;
    while (client_monitor_running_) {
        auto now = std::chrono::steady_clock::now();

        // Update the client ttl
        PodUUID pod_client_id;
        while (client_ping_queue_.pop(pod_client_id)) {
            UUID client_id = {pod_client_id.first, pod_client_id.second};
            client_ttl[client_id] =
                now + std::chrono::seconds(client_live_ttl_sec_);
        }

        // A round long after the previous one, or a dropped ping, means the
        // ping times above may be stale through no fault of the clients.
        const bool overflowed = client_ping_queue_overflowed_.exchange(
            false, std::memory_order_relaxed);
        const bool on_time =
            last_round.has_value() &&
            now - *last_round <=
                2 * std::chrono::milliseconds(kClientMonitorSleepMs);
        last_round = now;
        PublishHeartbeatSnapshot(client_ttl, now, on_time && !overflowed);

        // A Simple HA node that does not serve expires no client. A leader
        // whose gate is closed (it lost its lease, resumed after hanging, or
        // is promoting) keeps the clients' TTLs: it either moves its serving
        // state, with the clients' records, into the local checkpoint, or
        // serves again. A standby has no serving state and forgets them; a
        // promotion restarts the TTL of every client it restores.
        const bool may_expire = SimpleHAServeAllowed();
        const bool forget_expired = !may_expire && !LoadSimpleHAWal();

        // Find out expired clients
        std::vector<UUID> expired_clients;
        // When each expired client last pinged (an EC degraded client's
        // heartbeats keep saying how long ago: 7.1).
        std::vector<std::chrono::steady_clock::time_point> expired_last_ping;
        for (auto it = client_ttl.begin(); it != client_ttl.end();) {
            if (it->second < now) {
                if (!may_expire) {
                    it = forget_expired ? client_ttl.erase(it) : std::next(it);
                    continue;
                }
                if (const auto grace_end =
                        SimpleHARestoredClientGraceEnd(it->first, now)) {
                    // Restored by a Simple HA promotion and not heard from
                    // yet; its heartbeat may still be waiting on the old
                    // leader.
                    it->second = *grace_end;
                    ++it;
                    continue;
                }
                LOG(INFO) << "client_id=" << it->first
                          << ", action=client_expired";
                expired_clients.push_back(it->first);
                expired_last_ping.push_back(
                    it->second - std::chrono::seconds(client_live_ttl_sec_));
                it = client_ttl.erase(it);
            } else {
                ++it;
            }
        }

        // Update the client status to NEED_REMOUNT
        if (!expired_clients.empty()) {
            // Held until the expired clients' UNMOUNT entries are appended,
            // so a remount of one of them cannot append its MOUNT in between.
            [[maybe_unused]] const auto local_disk_locks =
                LockSimpleHALocalDisks(expired_clients);
            // Notify graceful unmount scheduler to drop pending records
            // for expired clients. The actual unmount is handled below.
            for (auto& cid : expired_clients) {
                graceful_unmount_scheduler_.RemoveIf(
                    [&cid](const GracefulUnmountDeadlineRecord& record) {
                        return record.client_id == cid;
                    });
            }

            // Record which segments are unmounted, will be used in the commit
            // phase.
            std::vector<UUID> unmount_segments;
            std::vector<size_t> dec_capacities;
            std::vector<UUID> client_ids;
            std::vector<std::string> segment_names;
            const std::unordered_set<UUID, boost::hash<UUID>> expired(
                expired_clients.begin(), expired_clients.end());

            // Deregister their local disks before the sweep, under the
            // exclusive snapshot lock, as UnmountLocalDiskSegment does:
            // NotifyOffloadSuccess checks the registration and writes the
            // replica in one shared-lock section, so a registration of an
            // expired client (one whose pings stalled, or a batch still in
            // flight) lands entirely before this, and the sweep erases it,
            // or is refused. Deregistered after the sweep, a registration
            // could land in a shard the sweep had passed and stay, owned by
            // a client the master no longer knows. client_mutex_ is not held
            // while this waits, so pings go on.
            std::vector<std::optional<int64_t>> disk_capacities;
            disk_capacities.reserve(expired_clients.size());
            // client-state.md 3.2: one with a local disk keeps it, expired:
            // its replicas unreadable (under EC decoded from their stripes,
            // then rebuilt elsewhere: 7.1) and stale for puts, until it
            // pings again or is delisted. One whose disk endpoint a live
            // client holds is its new instance (3.3): delisted at once, but
            // under EC while a member of stripes (their rebuilds need its
            // registrations). With --client_delist_s=0 every one is delisted
            // at once, under EC too (no degraded state, no rebuild).
            const auto ec_bucket_manager =
                IsEcMode() ? LoadEcBucketManager() : nullptr;
            std::vector<UUID> kept_disks;
            {
                const auto exclusive =
                    LockSnapshotExclusive("ClientMonitorFunc");
                for (size_t i = 0; i < expired_clients.size(); ++i) {
                    const UUID& client_id = expired_clients[i];
                    if (local_ssd_manager_.GetUsage(client_id).has_value()) {
                        const bool new_instance =
                            DiskEndpointHeldByLiveClient(client_id);
                        if (client_delist_s_ > 0 &&
                            (!new_instance ||
                             (ec_bucket_manager &&
                              ec_bucket_manager->OwnsStripes(client_id)))) {
                            MarkClientExpired(client_id, expired_last_ping[i],
                                              new_instance);
                            kept_disks.push_back(client_id);
                            disk_capacities.push_back(std::nullopt);
                            continue;
                        }
                        if (new_instance) {
                            LOG(INFO) << "client_id=" << client_id
                                      << ", action=client_new_instance: "
                                         "delisted at its expiry";
                        }
                    }
                    disk_capacities.push_back(
                        local_ssd_manager_.UnregisterClient(client_id));
                    ForgetDiskEndpoint(client_id);
                    if (disk_capacities.back() &&
                        background_work_on_eviction_thread_) {
                        MarkLocalDiskDeparting(client_id);
                    }
                }
            }
            for (const auto& capacity : disk_capacities) {
                if (capacity && *capacity > 0) {
                    MasterMetricManager::instance().dec_total_file_capacity(
                        *capacity);
                }
            }
            if (client_expiry_observer_for_testing_) {
                client_expiry_observer_for_testing_(
                    ClientExpiryStep::kDeregistered);
            }

            std::shared_lock<std::shared_mutex> snapshot_lock;
            {
                std::unique_lock<std::shared_mutex> client_lock(client_mutex_);
                snapshot_lock =
                    std::shared_lock<std::shared_mutex>(snapshot_mutex_);
                for (auto& client_id : expired_clients) {
                    auto it = ok_client_.find(client_id);
                    if (it != ok_client_.end()) {
                        ok_client_.erase(it);
                    }
                    simple_ha_pending_remount_clients_.erase(client_id);
                    client_host_id_.erase(client_id);
                }
                MasterMetricManager::instance().set_active_clients(
                    static_cast<int64_t>(ok_client_.size()));

                ScopedSegmentAccess segment_access =
                    segment_manager_.getSegmentAccess();
                for (auto& client_id : expired_clients) {
                    // mounted mem segemtns of this expired client
                    std::vector<Segment> segments;
                    segment_access.GetClientSegments(client_id, segments);
                    for (auto& seg : segments) {
                        size_t metrics_dec_capacity = 0;
                        if (segment_access.PrepareUnmountSegment(
                                seg.id, metrics_dec_capacity) ==
                            ErrorCode::OK) {
                            unmount_segments.push_back(seg.id);
                            dec_capacities.push_back(metrics_dec_capacity);
                            client_ids.push_back(client_id);
                            segment_names.push_back(seg.name);
                        } else {
                            LOG(ERROR) << "client_id=" << client_id
                                       << ", segment_name=" << seg.name
                                       << ", "
                                          "error=prepare_unmount_expired_"
                                          "mem_segment_failed";
                        }
                    }
                }
            }  // Release the mutex before long-running ClearInvalidHandles and
               // avoid deadlocks

            // The eviction thread sweeps. With Simple HA it then commits each
            // segment and appends its UNMOUNT entry; without HA the memory
            // segments are committed here first. The client monitor thread
            // goes back to its TTLs. The local disks were marked as being
            // cleaned up when they were deregistered, so no reader is handed
            // one of their replicas meanwhile.
            if (background_work_on_eviction_thread_) {
                const bool commit_now = !simple_ha_local_checkpoint_;
                if (commit_now) {
                    ScopedSegmentAccess segment_access =
                        segment_manager_.getSegmentAccess();
                    for (size_t i = 0; i < unmount_segments.size(); i++) {
                        segment_access.CommitUnmountSegment(unmount_segments[i],
                                                            client_ids[i],
                                                            dec_capacities[i]);
                        cleanupHttpMetadata(segment_names[i]);
                    }
                }
                std::vector<UnmountCleanupTarget> targets;
                for (size_t i = 0; i < unmount_segments.size(); i++) {
                    UnmountCleanupTarget target;
                    target.kind = UnmountCleanupTarget::Kind::kMemorySegment;
                    target.id = unmount_segments[i];
                    target.client_id = client_ids[i];
                    target.segment_name = segment_names[i];
                    target.dec_capacity = dec_capacities[i];
                    target.cleanup_http_metadata = true;
                    target.segment_committed = commit_now;
                    target.action = "unmount_expired_mem_segment";
                    targets.push_back(std::move(target));
                }
                for (size_t i = 0; i < expired_clients.size(); ++i) {
                    if (!disk_capacities[i]) {
                        continue;
                    }
                    UnmountCleanupTarget target;
                    target.kind = UnmountCleanupTarget::Kind::kLocalDisk;
                    target.id = expired_clients[i];
                    target.client_id = expired_clients[i];
                    target.action = "unmount_expired_local_disk";
                    targets.push_back(std::move(target));
                }
                // client-state.md 3.2: the promotions read from the disks
                // kept are cancelled (promotion skips those disks from now
                // on), by the same shard passes. None to look for while no
                // promotion is in flight.
                if (promotion_in_flight_.load(std::memory_order_relaxed) > 0) {
                    for (const UUID& client_id : kept_disks) {
                        UnmountCleanupTarget target;
                        target.kind =
                            UnmountCleanupTarget::Kind::kHolderPromotions;
                        target.id = client_id;
                        target.client_id = client_id;
                        target.action = "cancel_expired_holder_promotions";
                        targets.push_back(std::move(target));
                    }
                }
                // The targets of one expiry join the cleanup together and are
                // committed in order, so the last one marks the whole expiry.
                if (!targets.empty() && client_expiry_observer_for_testing_) {
                    targets.back().on_committed = [this] {
                        client_expiry_observer_for_testing_(
                            ClientExpiryStep::kSwept);
                    };
                }
                for (auto& target : targets) {
                    EnqueueUnmountCleanup(std::move(target));
                }
                snapshot_lock.unlock();
                if (client_expiry_observer_for_testing_) {
                    client_expiry_observer_for_testing_(
                        ClientExpiryStep::kQueued);
                }
                RecomputeTenantEffectiveQuotas();
            } else {
                // Always sweep when clients expired, even if no memory segment
                // was unmounted: their local_disk replicas go too. By owner id,
                // not by absence from the alive set: a live client that has not
                // remounted yet (a restarted client re-registering its disk
                // under a new id) is not in ok_client_ either, and its replicas
                // must stay. The standby derives the same cleanup from the
                // memory and local disk UNMOUNT entries appended below.
                {
                    SimpleHAObjectSuppression suppress(this);
                    ClearExpiredClientHandles(expired);
                }
                // client-state.md 3.2: the promotions read from the disks
                // kept are cancelled, under the snapshot lock alone as the
                // sweep above.
                if (!kept_disks.empty() &&
                    promotion_in_flight_.load(std::memory_order_relaxed) > 0) {
                    const std::unordered_set<UUID, boost::hash<UUID>> holders(
                        kept_disks.begin(), kept_disks.end());
                    size_t cancelled = 0;
                    for (size_t i = 0; i < kNumShards; ++i) {
                        cancelled += CancelHolderPromotionsInShard(i, holders);
                    }
                    LOG(INFO) << "holders=" << holders.size()
                              << ", action=cancel_expired_holder_promotions, "
                                 "promotions_cancelled="
                              << cancelled;
                }
                if (client_expiry_observer_for_testing_) {
                    client_expiry_observer_for_testing_(
                        ClientExpiryStep::kSwept);
                }

                // Commit unmount of memory segments and clean up local_disk
                // segments for expired clients. Both require the exclusive
                // segment lock.
                {
                    ScopedSegmentAccess segment_access =
                        segment_manager_.getSegmentAccess();
                    for (size_t i = 0; i < unmount_segments.size(); i++) {
                        segment_access.CommitUnmountSegment(unmount_segments[i],
                                                            client_ids[i],
                                                            dec_capacities[i]);
                        AppendSimpleHASegmentUnmount(
                            unmount_segments[i],
                            ha::simple_ha::SegmentKind::kMemory, client_ids[i]);
                        LOG(INFO) << "client_id=" << client_ids[i]
                                  << ", segment_name=" << segment_names[i]
                                  << ", action=unmount_expired_mem_segment";
                        // Clean up HTTP metadata if enabled
                        cleanupHttpMetadata(segment_names[i]);
                    }
                }
                // The local disks were deregistered before the sweep; their
                // UNMOUNT entries follow the sweep, as the memory segments' do.
                for (size_t i = 0; i < expired_clients.size(); ++i) {
                    if (disk_capacities[i]) {
                        AppendSimpleHASegmentUnmount(
                            expired_clients[i],
                            ha::simple_ha::SegmentKind::kLocalDisk,
                            expired_clients[i]);
                    }
                }
                RecomputeTenantEffectiveQuotas();
            }

            // Under EC, the expired clients' stripes are degraded and queued
            // for rebuilding (7.1, R1); those they are the parity of end.
            // Their replicas in no live stripe stay, unreadable and stale
            // (G2, G3): back as the same instance, the client has them all
            // again without a rescan; once delisted, the local disk's
            // unmount cleanup removes them.
            if (ec_bucket_manager) {
                for (const UUID& client_id : kept_disks) {
                    ec_bucket_manager->DegradeClient(client_id);
                }
            }
        }

        // The expired clients' delisting (client-state.md 3.3).
        if (may_expire && expired_count_.load(std::memory_order_acquire) > 0) {
            CheckExpiredClients(now);
        }

        std::this_thread::sleep_for(
            std::chrono::milliseconds(kClientMonitorSleepMs));
    }
}

bool MasterService::ProbeNoFSegment(const std::string& te_endpoint,
                                    std::string* error_reason) {
#ifndef USE_NOF
    if (error_reason) {
        *error_reason = "nof_pool_disabled";
    }
    return false;
#else
    NoFProbeFn probe_fn;
    {
        std::lock_guard<std::mutex> lock(nof_probe_fn_mutex_);
        probe_fn = nof_probe_fn_;
    }
    if (!probe_fn) {
        if (error_reason) {
            *error_reason = "probe_not_configured";
        }
        return false;
    }
    return probe_fn(
        te_endpoint,
        static_cast<uint32_t>(nof_heartbeat_probe_timeout_ms_.count()),
        error_reason);
#endif
}

bool MasterService::TryUnmountNoFSegmentByHeartbeat(
    const MountedNoFSegmentSnapshot& snapshot,
    const std::string& error_reason) {
    size_t metrics_dec_capacity = 0;
    std::shared_lock<std::shared_mutex> snapshot_lock(snapshot_mutex_);
    {
        auto nof_segment_access = nof_segment_manager_.getNoFSegmentAccess();
        ErrorCode err = nof_segment_access.PrepareUnmountSegment(
            snapshot.segment_id, metrics_dec_capacity);
        if (err == ErrorCode::SEGMENT_NOT_FOUND ||
            err == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS) {
            std::lock_guard<std::mutex> lock(nof_heartbeat_mutex_);
            nof_heartbeat_states_.erase(snapshot.segment_id);
            VLOG(1) << "segment_id=" << snapshot.segment_id
                    << ", action=skip_nof_heartbeat_unmount"
                    << ", reason=" << toString(err);
            return false;
        }
        if (err != ErrorCode::OK) {
            LOG(ERROR) << "segment_id=" << snapshot.segment_id
                       << ", segment_name=" << snapshot.segment.name
                       << ", error=prepare_unmount_nof_segment_by_"
                          "heartbeat_failed"
                       << ", reason=" << err;
            return false;
        }
    }

    {
        SimpleHAObjectSuppression suppress(this);
        ClearInvalidHandlesLocked();
    }

    {
        auto nof_segment_access = nof_segment_manager_.getNoFSegmentAccess();
        ErrorCode err = nof_segment_access.CommitUnmountSegment(
            snapshot.segment_id, snapshot.client_id, metrics_dec_capacity);
        if (err != ErrorCode::OK && err != ErrorCode::SEGMENT_NOT_FOUND) {
            LOG(ERROR) << "segment_id=" << snapshot.segment_id
                       << ", segment_name=" << snapshot.segment.name
                       << ", error=commit_unmount_nof_segment_by_"
                          "heartbeat_failed"
                       << ", reason=" << err;
            return false;
        }
        AppendSimpleHASegmentUnmount(
            snapshot.segment_id, ha::simple_ha::SegmentKind::kNoF,
            snapshot.client_id);
    }

    {
        std::lock_guard<std::mutex> lock(nof_heartbeat_mutex_);
        nof_heartbeat_states_.erase(snapshot.segment_id);
    }
    MasterMetricManager::instance()
        .inc_nof_segments_unmounted_by_heartbeat_total();
    LOG(INFO) << "segment_id=" << snapshot.segment_id
              << ", client_id=" << snapshot.client_id
              << ", segment_name=" << snapshot.segment.name
              << ", endpoint=" << snapshot.segment.te_endpoint
              << ", action=unmount_nof_segment_by_heartbeat"
              << ", last_error_reason=" << error_reason;
    return true;
}

void MasterService::NofHeartbeatThreadFunc() {
    size_t next_probe_index = 0;
    while (nof_heartbeat_running_) {
        auto now = std::chrono::steady_clock::now();
        std::vector<MountedNoFSegmentSnapshot> mounted_segments;
        nof_segment_manager_.GetMountedSegmentsSnapshot(mounted_segments);

        std::vector<MountedNoFSegmentSnapshot> ok_segments;
        ok_segments.reserve(mounted_segments.size());
        for (const auto& snapshot : mounted_segments) {
            if (snapshot.status == SegmentStatus::OK) {
                ok_segments.push_back(snapshot);
            }
        }

        std::optional<MountedNoFSegmentSnapshot> probe_target;
        {
            std::lock_guard<std::mutex> lock(nof_heartbeat_mutex_);
            std::unordered_set<UUID, boost::hash<UUID>> live_segment_ids;
            live_segment_ids.reserve(ok_segments.size());

            const auto interval_ms =
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    nof_heartbeat_interval_sec_);
            for (size_t i = 0; i < ok_segments.size(); ++i) {
                const auto& snapshot = ok_segments[i];
                live_segment_ids.insert(snapshot.segment_id);
                auto [it, inserted] =
                    nof_heartbeat_states_.try_emplace(snapshot.segment_id);
                auto& state = it->second;
                state.owner_client_id = snapshot.client_id;
                state.segment_name = snapshot.segment.name;
                state.te_endpoint = snapshot.segment.te_endpoint;
                if (inserted) {
                    int64_t spread_ms = 0;
                    if (!ok_segments.empty()) {
                        spread_ms = static_cast<int64_t>(
                            (interval_ms.count() * i) / ok_segments.size());
                    }
                    state.last_success_at = now;
                    state.next_probe_at = now + nof_heartbeat_interval_sec_ +
                                          std::chrono::milliseconds(spread_ms);
                }
            }

            for (auto it = nof_heartbeat_states_.begin();
                 it != nof_heartbeat_states_.end();) {
                if (!live_segment_ids.contains(it->first)) {
                    it = nof_heartbeat_states_.erase(it);
                } else {
                    ++it;
                }
            }

            if (!ok_segments.empty()) {
                next_probe_index %= ok_segments.size();
                for (size_t offset = 0; offset < ok_segments.size(); ++offset) {
                    const auto& candidate =
                        ok_segments[(next_probe_index + offset) %
                                    ok_segments.size()];
                    auto state_it =
                        nof_heartbeat_states_.find(candidate.segment_id);
                    if (state_it == nof_heartbeat_states_.end()) {
                        continue;
                    }
                    if (state_it->second.next_probe_at <= now) {
                        probe_target = candidate;
                        next_probe_index = (next_probe_index + offset + 1) %
                                           ok_segments.size();
                        break;
                    }
                }
            }
        }

        if (!probe_target.has_value()) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(kNoFHeartbeatThreadSleepMs));
            continue;
        }

        auto probe_start = std::chrono::steady_clock::now();
        std::string error_reason;
        bool probe_success =
            ProbeNoFSegment(probe_target->segment.te_endpoint, &error_reason);
        auto latency_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                              std::chrono::steady_clock::now() - probe_start)
                              .count();
        MasterMetricManager::instance().observe_nof_heartbeat_probe_latency_ms(
            latency_ms);

        if (probe_success) {
            MasterMetricManager::instance().inc_nof_heartbeat_success_total();
            auto success_time = std::chrono::steady_clock::now();
            {
                std::lock_guard<std::mutex> lock(nof_heartbeat_mutex_);
                auto it = nof_heartbeat_states_.find(probe_target->segment_id);
                if (it != nof_heartbeat_states_.end()) {
                    it->second.consecutive_failures = 0;
                    it->second.last_success_at = success_time;
                    it->second.last_error_reason.clear();
                    it->second.next_probe_at =
                        success_time + nof_heartbeat_interval_sec_;
                }
            }
            VLOG(1) << "segment_id=" << probe_target->segment_id
                    << ", segment_name=" << probe_target->segment.name
                    << ", endpoint=" << probe_target->segment.te_endpoint
                    << ", action=nof_heartbeat_success"
                    << ", latency_ms=" << latency_ms;
            continue;
        }

        MasterMetricManager::instance().inc_nof_heartbeat_failure_total();
        if (error_reason == "completion_timeout") {
            MasterMetricManager::instance().inc_nof_heartbeat_timeout_total();
        }

        bool should_unmount = false;
        uint32_t failure_count = 0;
        auto failure_time = std::chrono::steady_clock::now();
        auto alive_timeout =
            nof_heartbeat_interval_sec_ *
            static_cast<int64_t>(nof_heartbeat_failures_threshold_);
        {
            std::lock_guard<std::mutex> lock(nof_heartbeat_mutex_);
            auto it = nof_heartbeat_states_.find(probe_target->segment_id);
            if (it != nof_heartbeat_states_.end()) {
                it->second.consecutive_failures++;
                failure_count = it->second.consecutive_failures;
                it->second.last_error_reason = error_reason;
                it->second.next_probe_at =
                    failure_time + nof_heartbeat_interval_sec_;
                should_unmount =
                    failure_time - it->second.last_success_at >= alive_timeout;
            }
        }

        LOG(WARNING) << "segment_id=" << probe_target->segment_id
                     << ", segment_name=" << probe_target->segment.name
                     << ", endpoint=" << probe_target->segment.te_endpoint
                     << ", action=nof_heartbeat_failure"
                     << ", failure_count=" << failure_count
                     << ", latency_ms=" << latency_ms
                     << ", reason=" << error_reason;

        if (should_unmount) {
            TryUnmountNoFSegmentByHeartbeat(*probe_target, error_reason);
        }
    }
}

tl::expected<std::vector<uint8_t>, SerializationError>
MasterService::MetadataSerializer::Serialize() {
    msgpack::sbuffer sbuf;
    msgpack::packer<msgpack::sbuffer> packer(&sbuf);

    // Create top-level map with 3 fields: "shards", "discarded_replicas",
    // "replica_next_id"
    packer.pack_map(3);

    // 1. Serialize metadata shards
    packer.pack("shards");

    // First count shards that have actual metadata entries.
    // A shard may have empty tenants left after eviction erased all
    // metadata but didn't clean up the tenant map; using metadata_count
    // (not tenants.empty()) ensures the count matches the skip logic below.
    size_t valid_shards = 0;
    for (size_t i = 0; i < kNumShards; ++i) {
        size_t metadata_count = 0;
        for (const auto& [tid, ts] : service_->metadata_shards_[i].tenants) {
            metadata_count += ts.metadata.size();
        }
        if (metadata_count > 0) {
            valid_shards++;
        }
    }

    // Create shards map
    packer.pack_map(valid_shards);

    // Iterate through all shards, serialize each shard independently
    for (size_t shard_idx = 0; shard_idx < kNumShards; ++shard_idx) {
        const auto& shard = service_->metadata_shards_[shard_idx];

        // Skip shards with no actual metadata entries.
        // A shard may have empty tenants left after eviction erased all
        // metadata but didn't clean up the tenant map; serializing those
        // would produce an entry that deserialization never recreates,
        // breaking the snapshot round-trip comparison.
        size_t metadata_count = 0;
        for (const auto& [tid, ts] : shard.tenants) {
            metadata_count += ts.metadata.size();
        }
        if (metadata_count == 0) {
            continue;
        }

        // Use shard index as key
        packer.pack(shard_idx);

        // Create independent serialization buffer for current shard
        msgpack::sbuffer shard_buffer;
        msgpack::packer<msgpack::sbuffer> shard_packer(&shard_buffer);

        // Serialize shard using SerializeShard
        auto result = SerializeShard(shard, shard_packer);
        if (!result) {
            return tl::make_unexpected(SerializationError(
                result.error().code,
                fmt::format("Failed to serialize shard {}: {}", shard_idx,
                            result.error().message)));
        }

        // Compress data
        std::vector<uint8_t> compressed_data =
            zstd_compress(reinterpret_cast<const uint8_t*>(shard_buffer.data()),
                          shard_buffer.size(), 3);
        // Write entire shard serialized data as binary to main buffer
        packer.pack_bin(compressed_data.size());
        packer.pack_bin_body(
            reinterpret_cast<const char*>(compressed_data.data()),
            compressed_data.size());
    }

    // 2. Serialize discarded_replicas
    packer.pack("discarded_replicas");
    auto dr_result = SerializeDiscardedReplicas(packer);
    if (!dr_result) {
        return tl::make_unexpected(SerializationError(
            dr_result.error().code, "Failed to serialize discarded_replicas: " +
                                        dr_result.error().message));
    }

    // 3. Serialize replica_next_id (static variable for generating unique
    // replica IDs)
    packer.pack("replica_next_id");
    packer.pack(static_cast<uint64_t>(Replica::next_id_.load()));

    return std::vector<uint8_t>(
        reinterpret_cast<const uint8_t*>(sbuf.data()),
        reinterpret_cast<const uint8_t*>(sbuf.data()) + sbuf.size());
}

tl::expected<void, SerializationError>
MasterService::MetadataSerializer::Deserialize(
    const std::vector<uint8_t>& data) {
    SimpleHAWalSuppression suppress(service_->simple_ha_wal_suppressed_);
    // Parse MessagePack data directly
    msgpack::object_handle oh;
    try {
        oh = msgpack::unpack(reinterpret_cast<const char*>(data.data()),
                             data.size());
    } catch (const std::exception& e) {
        return tl::make_unexpected(SerializationError(
            ErrorCode::DESERIALIZE_FAIL,
            "Failed to unpack MessagePack data: " + std::string(e.what())));
    }

    const msgpack::object& obj = oh.get();

    // Check if it's a map
    if (obj.type != msgpack::type::MAP) {
        return tl::make_unexpected(
            SerializationError(ErrorCode::DESERIALIZE_FAIL,
                               "Invalid MessagePack format: expected map"));
    }

    // Expected format: top-level map with "shards", "discarded_replicas",
    // and "replica_next_id"
    const msgpack::object* shards_obj = nullptr;
    const msgpack::object* discarded_replicas_obj = nullptr;
    const msgpack::object* replica_next_id_obj = nullptr;

    // Extract fields from top-level map
    for (uint32_t i = 0; i < obj.via.map.size; ++i) {
        const auto& key_obj = obj.via.map.ptr[i].key;
        if (key_obj.type == msgpack::type::STR) {
            std::string key = key_obj.as<std::string>();
            if (key == "shards") {
                shards_obj = &obj.via.map.ptr[i].val;
            } else if (key == "discarded_replicas") {
                discarded_replicas_obj = &obj.via.map.ptr[i].val;
            } else if (key == "replica_next_id") {
                replica_next_id_obj = &obj.via.map.ptr[i].val;
            }
        }
    }

    // Check required "shards" field
    if (shards_obj == nullptr) {
        return tl::make_unexpected(SerializationError(
            ErrorCode::DESERIALIZE_FAIL, "Missing 'shards' field"));
    }

    // Iterate and deserialize each shard
    for (uint32_t i = 0; i < shards_obj->via.map.size; ++i) {
        // Get shard index
        uint32_t shard_idx = shards_obj->via.map.ptr[i].key.as<uint32_t>();

        // Check shard index validity
        if (shard_idx >= kNumShards) {
            return tl::make_unexpected(SerializationError(
                ErrorCode::DESERIALIZE_FAIL,
                fmt::format("Invalid shard index: {}", shard_idx)));
        }

        // Get shard binary data
        const msgpack::object& shard_data_obj = shards_obj->via.map.ptr[i].val;
        if (shard_data_obj.type != msgpack::type::BIN) {
            return tl::make_unexpected(SerializationError(
                ErrorCode::DESERIALIZE_FAIL,
                "Invalid MessagePack format: expected binary data for shard"));
        }

        // Parse shard binary data directly, avoiding copy
        msgpack::object_handle shard_oh;
        try {
            auto decompressed_data = zstd_decompress(
                reinterpret_cast<const uint8_t*>(shard_data_obj.via.bin.ptr),
                shard_data_obj.via.bin.size);
            shard_oh = msgpack::unpack(
                reinterpret_cast<const char*>(decompressed_data.data()),
                decompressed_data.size());
        } catch (const std::exception& e) {
            return tl::make_unexpected(SerializationError(
                ErrorCode::DESERIALIZE_FAIL,
                "Failed to unpack shard data: " + std::string(e.what())));
        }

        const msgpack::object& shard_obj = shard_oh.get();

        // Get shard reference and deserialize
        auto& shard = service_->metadata_shards_[shard_idx];
        auto result = DeserializeShard(shard_obj, shard);
        if (!result) {
            return tl::make_unexpected(SerializationError(
                result.error().code,
                fmt::format("Failed to deserialize shard {}: {}", shard_idx,
                            result.error().message)));
        }
    }

    // Deserialize discarded_replicas
    if (discarded_replicas_obj == nullptr) {
        return tl::make_unexpected(SerializationError(
            ErrorCode::DESERIALIZE_FAIL,
            "Missing required field 'discarded_replicas' in snapshot data"));
    }
    auto dr_result = DeserializeDiscardedReplicas(*discarded_replicas_obj);
    if (!dr_result) {
        return tl::make_unexpected(
            SerializationError(dr_result.error().code,
                               "Failed to deserialize discarded_replicas: " +
                                   dr_result.error().message));
    }

    // Restore replica_next_id
    if (replica_next_id_obj == nullptr) {
        return tl::make_unexpected(SerializationError(
            ErrorCode::DESERIALIZE_FAIL,
            "Missing required field 'replica_next_id' in snapshot data"));
    }
    auto next_id = replica_next_id_obj->as<uint64_t>();
    Replica::next_id_.store(next_id);
    LOG(INFO) << "Restored Replica::next_id_ to " << next_id;
    service_->RebuildGroupRoutingIndex();
    service_->ClearCandidatesForReload();
    return {};
}

void MasterService::MetadataSerializer::Reset() {
    service_->soft_pin_deadline_index_.Clear();
    for (auto& shard : service_->metadata_shards_) {
        shard.tenants.clear();
    }
    {
        std::unique_lock<std::shared_mutex> lock(
            service_->group_routing_mutex_);
        service_->object_group_ids_.clear();
        service_->groups_needing_lease_refresh_.clear();
    }
    {
        std::lock_guard lock(service_->discarded_replicas_mutex_);
        service_->discarded_replicas_.clear();
    }
    Replica::next_id_.store(1);
    service_->ClearCandidatesForReload();
}

tl::expected<void, SerializationError>
MasterService::MetadataSerializer::SerializeShard(const MetadataShard& shard,
                                                  MsgpackPacker& packer) const {
    // MetadataShard format: map with "metadata" field
    packer.pack_map(1);

    // Serialize metadata
    packer.pack("metadata");
    size_t metadata_count = 0;
    for (const auto& [tenant_id, tenant_state] : shard.tenants) {
        metadata_count += tenant_state.metadata.size();
    }
    packer.pack_array(metadata_count);

    // Sort tenant/key pairs to ensure consistent serialization order.
    // NOTE: sort may be slow for large shards.
    struct SortedEntry {
        std::string tenant_id;
        std::string key;
        const ObjectMetadata* metadata;
    };
    std::vector<SortedEntry> sorted_entries;
    sorted_entries.reserve(metadata_count);
    for (const auto& [tenant_id, tenant_state] : shard.tenants) {
        for (const auto& [key, metadata] : tenant_state.metadata) {
            sorted_entries.push_back({tenant_id.value(), key, &metadata});
        }
    }
    std::sort(sorted_entries.begin(), sorted_entries.end(),
              [](const SortedEntry& lhs, const SortedEntry& rhs) {
                  if (lhs.tenant_id != rhs.tenant_id) {
                      return lhs.tenant_id < rhs.tenant_id;
                  }
                  return lhs.key < rhs.key;
              });

    for (const auto& entry : sorted_entries) {
        // Each metadata item format: [tenant_id, key, metadata_object].
        packer.pack_array(3);
        packer.pack(entry.tenant_id);
        packer.pack(entry.key);

        auto result = SerializeMetadata(*entry.metadata, packer);
        if (!result) {
            return tl::make_unexpected(SerializationError(
                result.error().code,
                fmt::format("Failed to serialize metadata for key '{}': {}",
                            entry.key, result.error().message)));
        }
    }

    return {};
}

tl::expected<void, SerializationError>
MasterService::MetadataSerializer::DeserializeShard(const msgpack::object& obj,
                                                    MetadataShard& shard) {
    if (obj.type != msgpack::type::MAP) {
        return tl::make_unexpected(SerializationError(
            ErrorCode::DESERIALIZE_FAIL, "Invalid shard format: expected map"));
    }

    const msgpack::object* metadata_array = nullptr;

    // Extract fields from shard map
    for (uint32_t i = 0; i < obj.via.map.size; ++i) {
        const auto& key_obj = obj.via.map.ptr[i].key;
        if (key_obj.type == msgpack::type::STR) {
            std::string field_key(key_obj.via.str.ptr, key_obj.via.str.size);
            if (field_key == "metadata") {
                metadata_array = &obj.via.map.ptr[i].val;
            }
        }
    }

    // Clear existing data
    shard.tenants.clear();

    // Deserialize metadata
    if (metadata_array == nullptr ||
        metadata_array->type != msgpack::type::ARRAY) {
        return tl::make_unexpected(
            SerializationError(ErrorCode::DESERIALIZE_FAIL,
                               "Missing or invalid 'metadata' field in shard"));
    }

    shard.tenants.reserve(metadata_array->via.array.size);

    for (uint32_t j = 0; j < metadata_array->via.array.size; ++j) {
        const msgpack::object& item = metadata_array->via.array.ptr[j];

        if (item.type != msgpack::type::ARRAY ||
            (item.via.array.size != 2 && item.via.array.size != 3)) {
            return tl::make_unexpected(SerializationError(
                ErrorCode::DESERIALIZE_FAIL,
                "Invalid metadata item format: expected [key, metadata] or "
                "[tenant_id, key, metadata]"));
        }

        TenantId tenant_id;
        std::string key;
        const msgpack::object* value_obj = nullptr;
        if (item.via.array.size == 2) {
            key = item.via.array.ptr[0].as<std::string>();
            value_obj = &item.via.array.ptr[1];
        } else {
            tenant_id = TenantId(item.via.array.ptr[0].as<std::string>());
            key = item.via.array.ptr[1].as<std::string>();
            value_obj = &item.via.array.ptr[2];
        }

        auto metadata_result = DeserializeMetadata(*value_obj);
        if (!metadata_result) {
            LOG(ERROR) << "Failed to deserialize metadata for key: " << key
                       << ": " << metadata_result.error().message;
            continue;
        }

        auto metadata_ptr = std::move(metadata_result.value());
        auto& tenant_state = service_->GetOrCreateTenantState(shard, tenant_id);
        PrepareObjectMapInsert(shard, tenant_state);
        auto [it, inserted] = tenant_state.metadata.emplace(
            std::piecewise_construct, std::forward_as_tuple(std::move(key)),
            std::forward_as_tuple(
                metadata_ptr->client_id, metadata_ptr->put_start_time,
                metadata_ptr->size, metadata_ptr->PopReplicas(), std::nullopt,
                metadata_ptr->IsHardPinned(), metadata_ptr->data_type,
                metadata_ptr->GroupId()));

        it->second.lease_timeout = metadata_ptr->lease_timeout;
        it->second.SetObjectChecksum(metadata_ptr->ObjectChecksum());

        // Recompute disk_object_count for restored metadata
        if (it->second.HasReplica([](const Replica& r) {
                return r.is_local_disk_replica() && r.is_completed();
            })) {
            shard.disk_object_count++;
        }
    }

    return {};
}

tl::expected<void, SerializationError>
MasterService::MetadataSerializer::SerializeMetadata(
    const MasterService::ObjectMetadata& metadata,
    MsgpackPacker& packer) const {
    // Pack ObjectMetadata using array structure for efficiency
    // Format: [client_id, put_start_time, size, lease_timeout,
    // has_soft_pin_timeout, soft_pin_timeout, replicas_count, data_type,
    // replicas..., hard_pinned, group_id, object_checksum?]

    size_t array_size = 10;  // client_id, put_start_time, size, lease_timeout,
                             // has_soft_pin_timeout, soft_pin_timeout,
                             // replicas_count, data_type, hard_pinned, group_id
    array_size += metadata.CountReplicas();  // One element per replica
    if (metadata.ObjectChecksum().has_value()) {
        ++array_size;
    }
    packer.pack_array(array_size);

    // Serialize client_id
    std::string client_id = UuidToString(metadata.client_id);
    packer.pack(client_id);

    // Serialize put_start_time (convert to timestamp)
    auto put_start_time = std::chrono::duration_cast<std::chrono::milliseconds>(
                              metadata.put_start_time.time_since_epoch())
                              .count();
    packer.pack(put_start_time);

    // Serialize size
    packer.pack(static_cast<uint64_t>(metadata.size));

    // Serialize lease_timeout (convert to timestamp)
    auto lease_timestamp =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            metadata.lease_timeout.time_since_epoch())
            .count();
    packer.pack(lease_timestamp);

    // Keep the legacy snapshot slots for format compatibility, but soft pin is
    // runtime-only state and is intentionally not persisted.
    packer.pack(false);
    packer.pack(uint64_t(0));

    // Serialize replicas count
    packer.pack(static_cast<uint32_t>(metadata.CountReplicas()));

    // Serialize data_type
    packer.pack(static_cast<uint8_t>(metadata.data_type));

    // Serialize replicas
    for (const auto& replica : metadata.GetAllReplicas()) {
        auto result = Serializer<Replica>::serialize(
            replica, service_->segment_manager_.getView(), packer,
            metadata.size);
        if (!result) {
            return tl::unexpected(result.error());
        }
    }

    packer.pack(metadata.IsHardPinned());
    packer.pack(metadata.GroupId());
    if (metadata.ObjectChecksum().has_value()) {
        packer.pack(*metadata.ObjectChecksum());
    }

    return {};
}

tl::expected<std::unique_ptr<MasterService::ObjectMetadata>, SerializationError>
MasterService::MetadataSerializer::DeserializeMetadata(
    const msgpack::object& obj) const {
    // Check if input is a valid array
    if (obj.type != msgpack::type::ARRAY) {
        return tl::unexpected(SerializationError(
            ErrorCode::DESERIALIZE_FAIL,
            "deserialize ObjectMetadata state is not an array"));
    }

    // Need at least 7 elements: client_id, put_start_time, size, lease_timeout,
    // has_soft_pin_timeout, soft_pin_timeout, replicas_count
    if (obj.via.array.size < 7) {
        return tl::unexpected(SerializationError(
            ErrorCode::DESERIALIZE_FAIL,
            "deserialize ObjectMetadata array size is too small"));
    }

    msgpack::object* array = obj.via.array.ptr;
    uint32_t index = 0;

    // Deserialize client_id string
    std::string client_id_str = array[index++].as<std::string>();
    UUID client_id;
    if (!StringToUuid(client_id_str, client_id)) {
        return tl::unexpected(SerializationError(
            ErrorCode::DESERIALIZE_FAIL,
            fmt::format("deserialize ObjectMetadata invalid client_id UUID: {}",
                        client_id_str)));
    }

    // Deserialize put_start_time
    uint64_t put_start_time_timestamp = array[index++].as<uint64_t>();

    // Deserialize size
    auto size = static_cast<size_t>(array[index++].as<uint64_t>());

    // Deserialize lease_timeout
    uint64_t lease_timestamp = array[index++].as<uint64_t>();

    // Parse and discard the legacy soft-pin fields. Recovered objects always
    // become ordinary cache.
    (void)array[index++].as<bool>();
    (void)array[index++].as<uint64_t>();

    const auto max_timestamp =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::time_point::max().time_since_epoch())
            .count();
    if (max_timestamp < 0 ||
        put_start_time_timestamp > static_cast<uint64_t>(max_timestamp) ||
        lease_timestamp > static_cast<uint64_t>(max_timestamp)) {
        return tl::unexpected(SerializationError(
            ErrorCode::DESERIALIZE_FAIL,
            "ObjectMetadata timestamp exceeds system_clock range"));
    }

    // Deserialize replicas count
    uint32_t replicas_count = array[index++].as<uint32_t>();

    // Format detection (decode optional fields by type for back-compat):
    //   v1: 7 + replicas_count, no optional fields
    //   v2: 8 + replicas_count, either data_type or hard_pinned
    //   v3: 9 + replicas_count, data_type + hard_pinned or hard_pinned +
    //   group_id v4: 10 + replicas_count, data_type + hard_pinned + group_id
    //   v5: 11 + replicas_count, v4 + object_checksum
    // 64-bit arithmetic keeps an attacker-controlled near-UINT32_MAX
    // replicas_count from wrapping the bounds and slipping an out-of-bounds
    // index past the size check.
    constexpr uint64_t kBaseFieldCount = 7;
    constexpr uint64_t kMaxOptionalFieldCount = 4;
    const uint64_t total_elements = obj.via.array.size;
    const uint64_t min_elements = kBaseFieldCount + replicas_count;
    if (total_elements < min_elements ||
        total_elements > min_elements + kMaxOptionalFieldCount) {
        return tl::unexpected(SerializationError(
            ErrorCode::DESERIALIZE_FAIL,
            "deserialize ObjectMetadata array size mismatch"));
    }

    ObjectDataType data_type = ObjectDataType::UNKNOWN;
    if (index < total_elements &&
        array[index].type == msgpack::type::POSITIVE_INTEGER) {
        data_type = static_cast<ObjectDataType>(array[index++].as<uint8_t>());
    }

    // Deserialize replicas
    std::vector<Replica> replicas;
    replicas.reserve(replicas_count);

    for (uint32_t i = 0; i < replicas_count; i++) {
        // Defensive bound: the data_type skip above can consume a slot the
        // size check counted on, so a crafted entry whose first post-count
        // field looks like a data_type could otherwise read past the array.
        // Mirrors the standby reader in catalog_backed_snapshot_provider.cpp.
        if (index >= total_elements) {
            return tl::unexpected(
                SerializationError(ErrorCode::DESERIALIZE_FAIL,
                                   "deserialize ObjectMetadata truncated"));
        }
        auto result = Serializer<Replica>::deserialize(
            array[index++], service_->segment_manager_.getView());
        if (!result) {
            return tl::unexpected(result.error());
        }
        replicas.emplace_back(std::move(*result.value()));
    }

    // Deserialize hard_pinned (if present, otherwise default to false)
    bool is_hard_pinned = false;
    if (index < obj.via.array.size &&
        array[index].type == msgpack::type::BOOLEAN) {
        is_hard_pinned = array[index++].as<bool>();
    }

    std::string group_id;
    if (index < obj.via.array.size && array[index].type == msgpack::type::STR) {
        group_id = array[index++].as<std::string>();
    }

    std::optional<uint64_t> object_checksum;
    if (index < total_elements &&
        array[index].type == msgpack::type::POSITIVE_INTEGER) {
        object_checksum = array[index++].as<uint64_t>();
    }
    if (index != total_elements) {
        return tl::unexpected(SerializationError(
            ErrorCode::DESERIALIZE_FAIL,
            "deserialize ObjectMetadata optional field type mismatch"));
    }

    // Create ObjectMetadata instance. Soft pin is not restored.
    auto metadata = std::make_unique<ObjectMetadata>(
        client_id,
        std::chrono::system_clock::time_point(
            std::chrono::milliseconds(put_start_time_timestamp)),
        size, std::move(replicas), std::nullopt, is_hard_pinned, data_type,
        group_id);
    metadata->SetObjectChecksum(object_checksum);
    metadata->lease_timeout = std::chrono::system_clock::time_point(
        std::chrono::milliseconds(lease_timestamp));

    return metadata;
}

tl::expected<void, ErrorCode>
MasterService::ValidateDynamicReplicaPendingForCopyStart(
    TenantState& tenant_state, const std::string& key,
    const UUID& dynamic_replication_lease_id, const UUID& client_id,
    const std::string& source_segment, uint64_t current_version_epoch,
    uint64_t dynamic_replication_version_epoch,
    const std::vector<std::string>& target_segments) {
    auto pending_it = tenant_state.dynamic_replication_pending.find(key);
    const bool dynamic_copy = dynamic_replication_lease_id != UUID{};
    if (pending_it == tenant_state.dynamic_replication_pending.end()) {
        if (dynamic_copy) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        return {};
    }
    auto& pending = pending_it->second;
    if (pending.expire_at_ms_epoch < DynamicReplicationNowMs()) {
        ClearDynamicReplicationStateForKey(tenant_state, key);
        if (dynamic_copy) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        return {};
    }
    if (!dynamic_copy) {
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_REPLICATION_TASK);
    }
    if (pending.version_epoch != current_version_epoch) {
        ClearDynamicReplicationStateForKey(tenant_state, key);
        return tl::make_unexpected(ErrorCode::INVALID_VERSION);
    }
    if (pending.lease_id != dynamic_replication_lease_id ||
        pending.version_epoch != dynamic_replication_version_epoch) {
        return tl::make_unexpected(ErrorCode::INVALID_VERSION);
    }
    if (pending.source_segment != source_segment ||
        target_segments.size() != 1 ||
        target_segments.front() != pending.target_segment) {
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_REPLICATION_TASK);
    }
    ScopedSegmentAccess segment_access = segment_manager_.getSegmentAccess();
    UUID source_client;
    auto err = segment_access.GetClientIdBySegmentName(pending.source_segment,
                                                       source_client);
    if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }
    if (source_client != client_id) {
        return tl::make_unexpected(ErrorCode::ILLEGAL_CLIENT);
    }
    return {};
}

void MasterService::RegisterDynamicReplicaStart(
    TenantState& tenant_state, ObjectMetadata& metadata, const std::string& key,
    const std::string& source_segment, uint64_t version_epoch,
    const std::vector<std::string>& target_segments,
    const std::vector<ReplicaID>& replica_ids) {
    auto pending_it = tenant_state.dynamic_replication_pending.find(key);
    if (pending_it == tenant_state.dynamic_replication_pending.end()) {
        return;
    }
    auto pending = pending_it->second;
    tenant_state.dynamic_replication_pending.erase(pending_it);
    if (pending.source_segment != source_segment ||
        pending.expire_at_ms_epoch < DynamicReplicationNowMs() ||
        pending.version_epoch != version_epoch) {
        return;
    }
    for (size_t i = 0; i < target_segments.size() && i < replica_ids.size();
         ++i) {
        if (target_segments[i] != pending.target_segment) {
            continue;
        }
        metadata.MarkDynamicReplica(
            replica_ids[i], ObjectMetadata::DynamicReplicaRecord{
                                .created_at = std::chrono::system_clock::now(),
                                .source_segment = pending.source_segment,
                                .target_segment = pending.target_segment,
                                .target_domain = pending.target_domain,
                                .complete = false});
        return;
    }
}

tl::expected<UUID, ErrorCode> MasterService::CreateCopyTask(
    const std::string& key, const TenantId& tenant_id,
    const std::vector<std::string>& targets) {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto normalized_tenant_result = ResolveTenantIdForWrite(tenant_id);
    if (!normalized_tenant_result) {
        return tl::make_unexpected(normalized_tenant_result.error());
    }
    const ObjectIdentity object_id{std::move(normalized_tenant_result.value()),
                                   key};
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    if (targets.empty()) {
        LOG(ERROR) << "key=" << key << ", error=empty_targets";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    MetadataAccessorRO accessor(this, object_id);
    if (!accessor.Exists()) {
        VLOG(1) << "key=" << key << ", info=object_not_found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    ScopedSegmentAccess segment_accessor = segment_manager_.getSegmentAccess();
    for (const auto& target : targets) {
        if (!segment_accessor.ExistsSegmentName(target)) {
            LOG(ERROR) << "key=" << key << ", target_segment=" << target
                       << ", error=target_segment_not_mounted";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (!segment_accessor.IsSegmentAllocatable(target)) {
            LOG(ERROR) << "key=" << key << ", target_segment=" << target
                       << ", error=target_segment_not_allocatable";
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
    }

    const auto& metadata = accessor.Get();
    const auto& segment_names = metadata.GetReplicaSegmentNames();
    if (segment_names.empty()) {
        LOG(ERROR) << "key=" << key << ", error=no_valid_source_replicas";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    // Randomly pick a segment from the source replicas
    std::string selected_source_segment =
        segment_names[randomIndex(segment_names.size())];
    UUID select_client;
    ErrorCode error = segment_accessor.GetClientIdBySegmentName(
        selected_source_segment, select_client);
    if (error != ErrorCode::OK) {
        LOG(ERROR) << "key=" << key
                   << ", segment_name=" << selected_source_segment
                   << ", error=client_id_not_found";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return task_manager_.get_write_access()
        .submit_task_typed<TaskType::REPLICA_COPY>(
            select_client, {.tenant_id = object_id.tenant_id.value(),
                            .key = object_id.user_key,
                            .source = selected_source_segment,
                            .targets = targets});
}

tl::expected<UUID, ErrorCode> MasterService::CreateMoveTask(
    const std::string& key, const TenantId& tenant_id,
    const std::string& source, const std::string& target) {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto normalized_tenant_result = ResolveTenantIdForWrite(tenant_id);
    if (!normalized_tenant_result) {
        return tl::make_unexpected(normalized_tenant_result.error());
    }
    const ObjectIdentity object_id{std::move(normalized_tenant_result.value()),
                                   key};
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    MetadataAccessorRO accessor(this, object_id);
    if (!accessor.Exists()) {
        VLOG(1) << "key=" << key << ", info=object_not_found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    if (source == target) {
        LOG(ERROR) << "key=" << key << ", source_segment=" << source
                   << ", target_segment=" << target
                   << ", error=source_target_segments_are_same";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    ScopedSegmentAccess segment_accessor = segment_manager_.getSegmentAccess();
    if (!segment_accessor.ExistsSegmentName(target)) {
        LOG(ERROR) << "key=" << key << ", target_segment=" << target
                   << ", error=target_segment_not_mounted";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!segment_accessor.IsSegmentAllocatable(target)) {
        LOG(ERROR) << "key=" << key << ", target_segment=" << target
                   << ", error=target_segment_not_allocatable";
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    const auto& metadata = accessor.Get();
    const auto& segment_names = metadata.GetReplicaSegmentNames();
    if (std::find(segment_names.begin(), segment_names.end(), source) ==
        segment_names.end()) {
        LOG(ERROR) << "key=" << key << ", source_segment=" << source
                   << ", error=source_segment_not_found";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    UUID select_client;
    ErrorCode error =
        segment_accessor.GetClientIdBySegmentName(source, select_client);

    if (error != ErrorCode::OK) {
        LOG(ERROR) << "key=" << key << ", segment_name=" << source
                   << ", error=client_id_not_found";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    return task_manager_.get_write_access()
        .submit_task_typed<TaskType::REPLICA_MOVE>(
            select_client, {.tenant_id = object_id.tenant_id.value(),
                            .key = object_id.user_key,
                            .source = source,
                            .target = target});
}

tl::expected<QueryTaskResponse, ErrorCode> MasterService::QueryTask(
    const UUID& task_id) {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const auto& task_option =
        task_manager_.get_read_access().find_task_by_id(task_id);
    if (!task_option.has_value()) {
        LOG(ERROR) << "task_id=" << task_id << ", error=task_not_found";
        return tl::make_unexpected(ErrorCode::TASK_NOT_FOUND);
    }
    return QueryTaskResponse(task_option.value());
}

tl::expected<std::vector<TaskAssignment>, ErrorCode> MasterService::FetchTasks(
    const UUID& client_id, size_t batch_size) {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    const auto& tasks =
        task_manager_.get_write_access().pop_tasks(client_id, batch_size);
    std::vector<TaskAssignment> assignments;
    for (const auto& task : tasks) {
        assignments.emplace_back(task);
    }
    return assignments;
}

tl::expected<void, ErrorCode> MasterService::MarkTaskToComplete(
    const UUID& client_id, const TaskCompleteRequest& request) {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
    auto write_access = task_manager_.get_write_access();
    ErrorCode err = write_access.complete_task(client_id, request.id,
                                               request.status, request.message);
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "task_id=" << request.id
                   << ", error=complete_task_failed";
        return tl::make_unexpected(err);
    }
    return {};
}

tl::expected<void, ErrorCode> MasterService::ValidateDrainRequest(
    const CreateDrainJobRequest& request) {
    ScopedSegmentAccess segment_access = segment_manager_.getSegmentAccess();
    return ValidateDrainRequestLocked(segment_access, request);
}

tl::expected<void, ErrorCode> MasterService::ValidateDrainRequestLocked(
    ScopedSegmentAccess& segment_access, const CreateDrainJobRequest& request) {
    if (request.segments.empty() || request.max_concurrency == 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::unordered_set<std::string> unique_segments(request.segments.begin(),
                                                    request.segments.end());
    if (unique_segments.size() != request.segments.size()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    for (const auto& segment_name : request.segments) {
        if (!segment_access.ExistsSegmentName(segment_name)) {
            return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
        }
        SegmentStatus status = SegmentStatus::UNDEFINED;
        auto err = segment_access.GetSegmentStatusByName(segment_name, status);
        if (err != ErrorCode::OK) {
            return tl::make_unexpected(err);
        }
        if (status != SegmentStatus::OK) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
    }

    for (const auto& target_segment : request.target_segments) {
        if (unique_segments.contains(target_segment)) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (!segment_access.ExistsSegmentName(target_segment)) {
            return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
        }
        if (!segment_access.IsSegmentAllocatable(target_segment)) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
    }
    return {};
}

tl::expected<UUID, ErrorCode> MasterService::CreateDrainJob(
    const CreateDrainJobRequest& request) {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::vector<std::string> draining_segments;
    {
        ScopedSegmentAccess segment_access =
            segment_manager_.getSegmentAccess();
        auto valid = ValidateDrainRequestLocked(segment_access, request);
        if (!valid.has_value()) {
            return tl::make_unexpected(valid.error());
        }

        draining_segments.reserve(request.segments.size());
        for (const auto& segment_name : request.segments) {
            auto err = segment_access.SetSegmentStatusByName(
                segment_name, SegmentStatus::DRAINING);
            if (err != ErrorCode::OK) {
                for (const auto& updated_segment : draining_segments) {
                    (void)segment_access.SetSegmentStatusByName(
                        updated_segment, SegmentStatus::OK);
                }
                return tl::make_unexpected(err);
            }
            draining_segments.push_back(segment_name);
        }
    }

    auto job = std::make_shared<DrainJob>();
    job->id = generate_uuid();
    job->request = request;
    job->created_at = std::chrono::system_clock::now();
    job->last_updated_at = job->created_at;
    job->status = JobStatus::CREATED;
    job->message = "Drain job created";

    {
        std::lock_guard<std::mutex> lock(job_mutex_);
        drain_jobs_.emplace(job->id, job);
    }

    return job->id;
}

tl::expected<QueryJobResponse, ErrorCode> MasterService::QueryDrainJob(
    const UUID& job_id) {
    std::shared_ptr<DrainJob> job;
    {
        std::lock_guard<std::mutex> lock(job_mutex_);
        auto it = drain_jobs_.find(job_id);
        if (it == drain_jobs_.end()) {
            return tl::make_unexpected(ErrorCode::JOB_NOT_FOUND);
        }
        job = it->second;
    }

    std::lock_guard<std::mutex> job_lock(job->mutex);
    QueryJobResponse response;
    response.id = job->id;
    response.type = job->type;
    response.status = job->status;
    response.created_at_ms_epoch = static_cast<int64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            job->created_at.time_since_epoch())
            .count());
    response.last_updated_at_ms_epoch = static_cast<int64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            job->last_updated_at.time_since_epoch())
            .count());
    response.segments = job->request.segments;
    response.succeeded_units = job->succeeded_units;
    response.failed_units = job->failed_units;
    response.blocked_units = job->blocked_units;
    response.active_units = static_cast<uint64_t>(job->active_tasks.size());
    response.migrated_bytes = job->migrated_bytes;
    response.message = job->message;
    return response;
}

tl::expected<void, ErrorCode> MasterService::CancelDrainJob(
    const UUID& job_id) {
    if (!SimpleHAServeAllowed()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_ptr<DrainJob> job;
    {
        std::lock_guard<std::mutex> lock(job_mutex_);
        auto it = drain_jobs_.find(job_id);
        if (it == drain_jobs_.end()) {
            return tl::make_unexpected(ErrorCode::JOB_NOT_FOUND);
        }
        job = it->second;
    }

    std::vector<std::string> segments_to_restore;
    {
        std::lock_guard<std::mutex> job_lock(job->mutex);
        if (job->status == JobStatus::SUCCEEDED ||
            job->status == JobStatus::FAILED ||
            job->status == JobStatus::CANCELED || !job->active_tasks.empty()) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }

        job->status = JobStatus::CANCELED;
        job->last_updated_at = std::chrono::system_clock::now();
        job->message = "Drain job canceled";
        segments_to_restore = job->request.segments;
    }

    ScopedSegmentAccess segment_access = segment_manager_.getSegmentAccess();
    for (const auto& segment_name : segments_to_restore) {
        SegmentStatus status = SegmentStatus::UNDEFINED;
        if (segment_access.GetSegmentStatusByName(segment_name, status) ==
                ErrorCode::OK &&
            status != SegmentStatus::UNMOUNTING) {
            (void)segment_access.SetSegmentStatusByName(segment_name,
                                                        SegmentStatus::OK);
        }
    }
    return {};
}

std::string MasterService::MakeDrainUnitKey(
    const TenantId& tenant_id, const std::string& key,
    const std::string& source_segment) const {
    return std::to_string(tenant_id.value().size()) + ":" + tenant_id.value() +
           ":" + std::to_string(key.size()) + ":" + key + ":" + source_segment;
}

std::optional<std::string> MasterService::SelectDrainTargetForKey(
    const ObjectMetadata& metadata, const std::string& source_segment,
    const std::vector<std::string>& requested_targets) {
    ScopedSegmentAccess segment_access = segment_manager_.getSegmentAccess();
    std::vector<std::string> candidate_segments = requested_targets;
    if (candidate_segments.empty()) {
        auto err = segment_access.GetAllSegments(candidate_segments);
        if (err != ErrorCode::OK) {
            return std::nullopt;
        }
    }

    const auto existing_segments = metadata.GetReplicaSegmentNames();
    double best_util = std::numeric_limits<double>::max();
    std::optional<std::string> best_target;
    for (const auto& candidate : candidate_segments) {
        if (candidate == source_segment) {
            continue;
        }
        if (std::find(existing_segments.begin(), existing_segments.end(),
                      candidate) != existing_segments.end()) {
            continue;
        }
        if (!segment_access.IsSegmentAllocatable(candidate)) {
            continue;
        }
        size_t used = 0, capacity = 0;
        if (segment_access.QuerySegments(candidate, used, capacity) !=
                ErrorCode::OK ||
            capacity == 0) {
            continue;
        }
        const double util =
            static_cast<double>(used) / static_cast<double>(capacity);
        if (util < best_util) {
            best_util = util;
            best_target = candidate;
        }
    }
    return best_target;
}

void MasterService::RefreshDrainJobTasks(DrainJob& job) {
    auto read_access = task_manager_.get_read_access();
    std::vector<UUID> finished_task_ids;
    finished_task_ids.reserve(job.active_tasks.size());

    for (const auto& [task_id, active_task] : job.active_tasks) {
        auto task_opt = read_access.find_task_by_id(task_id);
        if (!task_opt.has_value()) {
            finished_task_ids.push_back(task_id);
            job.failed_units++;
            job.terminal_failed_unit_keys.insert(active_task.unit_key);
            continue;
        }
        if (!task_opt->is_finished()) {
            continue;
        }

        finished_task_ids.push_back(task_id);
        if (task_opt->status == TaskStatus::SUCCESS) {
            job.succeeded_units++;
            job.migrated_bytes += active_task.bytes;
            job.completed_unit_keys.insert(active_task.unit_key);
        } else {
            job.failed_units++;
            auto& retry_count = job.retry_counts[active_task.unit_key];
            retry_count++;
            if (retry_count >= kMaxDrainUnitRetries) {
                job.terminal_failed_unit_keys.insert(active_task.unit_key);
            }
        }
    }

    for (const auto& task_id : finished_task_ids) {
        job.active_tasks.erase(task_id);
    }
}

void MasterService::ScheduleDrainJobTasks(DrainJob& job) {
    if (job.status == JobStatus::CREATED) {
        job.status = JobStatus::PLANNING;
    }

    const uint32_t max_concurrency =
        std::max<uint32_t>(1, job.request.max_concurrency);
    if (job.active_tasks.size() >= max_concurrency) {
        job.status = JobStatus::RUNNING;
        return;
    }

    struct DrainPlan {
        TenantId tenant_id;
        std::string key;
        std::string source_segment;
        std::string target_segment;
        size_t bytes;
        std::string unit_key;
    };

    const size_t slots = max_concurrency - job.active_tasks.size();
    std::vector<DrainPlan> plans;
    plans.reserve(slots);
    std::unordered_set<std::string> active_unit_keys;
    for (const auto& [_, task] : job.active_tasks) {
        active_unit_keys.insert(task.unit_key);
    }

    std::unordered_set<std::string> blocked_unit_keys;
    {
        std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
        for (size_t i = 0; i < kNumShards; ++i) {
            MetadataShardAccessorRO shard(this, i);
            for (const auto& [tenant_id, tenant_state] : shard->tenants) {
                for (const auto& [key, metadata] : tenant_state.metadata) {
                    for (const auto& source_segment : job.request.segments) {
                        const auto unit_key =
                            MakeDrainUnitKey(tenant_id, key, source_segment);
                        if (job.completed_unit_keys.contains(unit_key) ||
                            active_unit_keys.contains(unit_key) ||
                            job.terminal_failed_unit_keys.contains(unit_key)) {
                            continue;
                        }

                        const auto replica_segments =
                            metadata.GetReplicaSegmentNames();
                        if (std::find(replica_segments.begin(),
                                      replica_segments.end(), source_segment) ==
                            replica_segments.end()) {
                            continue;
                        }

                        if (metadata.IsHardPinned() ||
                            !IsObjectLeaseExpired(metadata) ||
                            !metadata.AllReplicas(&Replica::fn_is_completed) ||
                            tenant_state.replication_tasks.contains(key)) {
                            blocked_unit_keys.insert(unit_key);
                            continue;
                        }

                        auto target = SelectDrainTargetForKey(
                            metadata, source_segment,
                            job.request.target_segments);
                        if (!target.has_value()) {
                            blocked_unit_keys.insert(unit_key);
                            continue;
                        }

                        if (plans.size() < slots) {
                            plans.push_back({tenant_id, key, source_segment,
                                             *target, metadata.size, unit_key});
                        }
                    }
                }
            }
        }
    }

    job.blocked_units = blocked_unit_keys.size();

    for (const auto& plan : plans) {
        auto task_id = CreateMoveTask(plan.key, plan.tenant_id,
                                      plan.source_segment, plan.target_segment);
        if (task_id.has_value()) {
            ActiveDrainTask active_task;
            active_task.task_id = task_id.value();
            active_task.tenant_id = plan.tenant_id;
            active_task.key = plan.key;
            active_task.source_segment = plan.source_segment;
            active_task.target_segment = plan.target_segment;
            active_task.bytes = plan.bytes;
            active_task.unit_key = plan.unit_key;
            job.active_tasks.emplace(task_id.value(), std::move(active_task));
        } else if (task_id.error() == ErrorCode::NO_AVAILABLE_HANDLE ||
                   task_id.error() ==
                       ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS ||
                   task_id.error() == ErrorCode::OBJECT_HAS_REPLICATION_TASK) {
            job.blocked_units++;
        } else {
            job.failed_units++;
            auto& retry_count = job.retry_counts[plan.unit_key];
            retry_count++;
            if (retry_count >= kMaxDrainUnitRetries) {
                job.terminal_failed_unit_keys.insert(plan.unit_key);
            }
        }
    }

    job.status = JobStatus::RUNNING;
    job.last_updated_at = std::chrono::system_clock::now();
    job.message = "Drain job running";
}

bool MasterService::MaybeCompleteDrainJob(DrainJob& job) {
    if (!job.active_tasks.empty()) {
        return false;
    }

    std::unordered_set<std::string> remaining_segments;
    std::unordered_set<std::string> remaining_unit_keys;
    {
        std::shared_lock<std::shared_mutex> shared_lock(snapshot_mutex_);
        for (size_t i = 0; i < kNumShards; ++i) {
            MetadataShardAccessorRO shard(this, i);
            for (const auto& [tenant_id, tenant_state] : shard->tenants) {
                for (const auto& [key, metadata] : tenant_state.metadata) {
                    const auto replica_segments =
                        metadata.GetReplicaSegmentNames();
                    for (const auto& source_segment : job.request.segments) {
                        if (std::find(replica_segments.begin(),
                                      replica_segments.end(), source_segment) !=
                            replica_segments.end()) {
                            remaining_segments.insert(source_segment);
                            remaining_unit_keys.insert(MakeDrainUnitKey(
                                tenant_id, key, source_segment));
                        }
                    }
                }
            }
        }
    }

    {
        ScopedSegmentAccess segment_access =
            segment_manager_.getSegmentAccess();
        for (const auto& segment_name : job.request.segments) {
            if (!remaining_segments.contains(segment_name)) {
                (void)segment_access.SetSegmentStatusByName(
                    segment_name, SegmentStatus::DRAINED);
            }
        }
    }

    if (remaining_segments.empty()) {
        job.status = JobStatus::SUCCEEDED;
        job.last_updated_at = std::chrono::system_clock::now();
        job.message = "Drain job finished successfully";
        return true;
    }

    bool all_remaining_terminal_failed = !remaining_unit_keys.empty();
    for (const auto& unit_key : remaining_unit_keys) {
        if (!job.terminal_failed_unit_keys.contains(unit_key)) {
            all_remaining_terminal_failed = false;
            break;
        }
    }
    if (!all_remaining_terminal_failed) {
        return false;
    }

    {
        ScopedSegmentAccess segment_access =
            segment_manager_.getSegmentAccess();
        for (const auto& segment_name : job.request.segments) {
            SegmentStatus status = SegmentStatus::UNDEFINED;
            if (segment_access.GetSegmentStatusByName(segment_name, status) ==
                    ErrorCode::OK &&
                status != SegmentStatus::UNMOUNTING) {
                (void)segment_access.SetSegmentStatusByName(segment_name,
                                                            SegmentStatus::OK);
            }
        }
    }

    job.status = JobStatus::FAILED;
    job.last_updated_at = std::chrono::system_clock::now();
    job.message = "Drain job failed: unrecoverable units remain";
    return true;
}

void MasterService::ProcessDrainJobs() {
    std::vector<std::shared_ptr<DrainJob>> jobs;
    {
        std::lock_guard<std::mutex> lock(job_mutex_);
        jobs.reserve(drain_jobs_.size());
        for (const auto& [_, job] : drain_jobs_) {
            jobs.push_back(job);
        }
    }

    for (const auto& job : jobs) {
        if (!job) {
            continue;
        }
        std::lock_guard<std::mutex> job_lock(job->mutex);
        if (job->status == JobStatus::SUCCEEDED ||
            job->status == JobStatus::FAILED ||
            job->status == JobStatus::CANCELED) {
            continue;
        }
        RefreshDrainJobTasks(*job);
        if (MaybeCompleteDrainJob(*job)) {
            continue;
        }
        ScheduleDrainJobTasks(*job);
    }
}

void MasterService::JobDispatchThreadFunc() {
    while (job_dispatch_running_) {
        ProcessDrainJobs();
        std::this_thread::sleep_for(
            std::chrono::milliseconds(kJobDispatchThreadSleepMs));
    }
}

tl::expected<void, SerializationError>
MasterService::MetadataSerializer::SerializeDiscardedReplicas(
    MsgpackPacker& packer) const {
    std::lock_guard lock(service_->discarded_replicas_mutex_);

    // Serialize as array: [count, item1, item2, ...]
    packer.pack_array(service_->discarded_replicas_.size());

    for (const auto& item : service_->discarded_replicas_) {
        // Each item: [ttl_timestamp, mem_size, replica_count, replica1,
        // replica2, ...]
        auto ttl_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                          item.ttl_.time_since_epoch())
                          .count();

        packer.pack_array(3 + item.replicas_.size());
        packer.pack(ttl_ms);          // ttl timestamp
        packer.pack(item.mem_size_);  // mem_size
        packer.pack(
            static_cast<uint32_t>(item.replicas_.size()));  // replica count

        // Serialize each replica
        for (const auto& replica : item.replicas_) {
            auto result = Serializer<Replica>::serialize(
                replica, service_->segment_manager_.getView(), packer,
                item.object_size_);
            if (!result) {
                return tl::unexpected(result.error());
            }
        }
    }

    return {};
}

tl::expected<void, SerializationError>
MasterService::MetadataSerializer::DeserializeDiscardedReplicas(
    const msgpack::object& obj) {
    if (obj.type != msgpack::type::ARRAY) {
        return tl::make_unexpected(SerializationError(
            ErrorCode::DESERIALIZE_FAIL, "discarded_replicas: expected array"));
    }

    std::list<DiscardedReplicas> temp_list;

    for (uint32_t i = 0; i < obj.via.array.size; ++i) {
        const msgpack::object& item_obj = obj.via.array.ptr[i];

        if (item_obj.type != msgpack::type::ARRAY ||
            item_obj.via.array.size < 3) {
            return tl::make_unexpected(SerializationError(
                ErrorCode::DESERIALIZE_FAIL,
                fmt::format("Invalid discarded_replicas item at index {}: "
                            "expected array with at least 3 elements",
                            i)));
        }

        const msgpack::object* item_array = item_obj.via.array.ptr;

        // Deserialize ttl
        uint64_t ttl_ms = item_array[0].as<uint64_t>();
        auto ttl = std::chrono::system_clock::time_point(
            std::chrono::milliseconds(ttl_ms));

        // Deserialize mem_size
        uint64_t mem_size = item_array[1].as<uint64_t>();

        // Deserialize replica count
        uint32_t replica_count = item_array[2].as<uint32_t>();

        if (item_obj.via.array.size != 3 + replica_count) {
            return tl::make_unexpected(SerializationError(
                ErrorCode::DESERIALIZE_FAIL,
                fmt::format(
                    "Discarded replicas item size mismatch at index {}: "
                    "expected {} elements, got {}",
                    i, 3 + replica_count, item_obj.via.array.size)));
        }

        // Deserialize replicas
        std::vector<Replica> replicas;
        replicas.reserve(replica_count);

        for (uint32_t j = 0; j < replica_count; ++j) {
            auto replica_result = Serializer<Replica>::deserialize(
                item_array[3 + j], service_->segment_manager_.getView());
            if (!replica_result) {
                return tl::make_unexpected(SerializationError(
                    ErrorCode::DESERIALIZE_FAIL,
                    fmt::format("Failed to deserialize replica {} in "
                                "discarded_replicas item {}: {}",
                                j, i, replica_result.error().message)));
            }
            replicas.emplace_back(std::move(*replica_result.value()));
        }

        // Deserialized LOCAL_DISK replicas are non-interned and carry their own
        // object_size, so object_size=0 here does not lose any size metadata.
        temp_list.emplace_back(std::move(replicas), ttl, /*object_size=*/0);
        // Set the deserialized mem_size
        temp_list.back().mem_size_ = mem_size;
    }

    // Move deserialized items to service's discarded_replicas_
    if (!temp_list.empty()) {
        std::lock_guard lock(service_->discarded_replicas_mutex_);
        service_->discarded_replicas_ = std::move(temp_list);
    }

    return {};
}

KvEventConfig MasterService::BuildKvEventConfig(
    const MasterServiceConfig& config) {
    KvEventConfig kv_config;
    kv_config.enabled = config.enable_kv_events;
    kv_config.bind_endpoint = config.kv_events_bind_endpoint;
    kv_config.model_name = config.kv_events_model_name;
    kv_config.backend_id = config.kv_events_backend_id;
    kv_config.tenant_id = config.kv_events_tenant_id;
    kv_config.additional_salt = config.kv_events_additional_salt;
    kv_config.lora_name = config.kv_events_lora_name;
    kv_config.block_size = config.kv_events_block_size;
    kv_config.dp_rank = config.kv_events_dp_rank;
    kv_config.emit_legacy_compat_fields = config.kv_events_emit_legacy_compat;
    kv_config.emit_object_key = config.kv_events_emit_object_key;
    kv_config.queue_capacity = config.kv_events_queue_capacity;
    return kv_config;
}

std::string MasterService::MediumForReplicaType(ReplicaType replica_type) {
    switch (replica_type) {
        case ReplicaType::MEMORY:
            return "cpu";
        case ReplicaType::DISK:
        case ReplicaType::LOCAL_DISK:
        case ReplicaType::NOF_SSD:
            return "disk";
        case ReplicaType::ALL:
        default:
            return "cpu";
    }
}

std::string MasterService::MediumForMetadata(const ObjectMetadata& metadata) {
    if (metadata.HasMemReplica()) {
        return "cpu";
    }
    if (metadata.HasReplica(&Replica::fn_is_nof_replica) ||
        metadata.HasReplica(&Replica::fn_is_disk_replica) ||
        metadata.HasReplica(&Replica::fn_is_local_disk_replica)) {
        return "disk";
    }
    return "cpu";
}

void MasterService::PublishKvStored(const std::string& key,
                                    ReplicaType replica_type,
                                    const ObjectMetadata& metadata,
                                    const TenantId& tenant_id) {
    if (!kv_event_publisher_ || !kv_event_publisher_->enabled()) {
        return;
    }
    std::string medium = MediumForReplicaType(replica_type);
    if (replica_type == ReplicaType::ALL) {
        medium = MediumForMetadata(metadata);
    }
    kv_event_publisher_->PublishStored(key, medium, tenant_id,
                                       metadata.GroupId());
}

void MasterService::PublishKvRemoved(const std::string& key,
                                     const std::string& medium,
                                     const TenantId& tenant_id,
                                     const std::string& group_id) {
    if (!kv_event_publisher_ || !kv_event_publisher_->enabled()) {
        return;
    }
    kv_event_publisher_->PublishRemoved(key, medium, tenant_id, group_id);
}

void MasterService::PublishKvRemoved(const std::string& key,
                                     const ObjectMetadata& metadata,
                                     const TenantId& tenant_id) {
    PublishKvRemoved(key, MediumForMetadata(metadata), tenant_id,
                     metadata.GroupId());
}

void MasterService::PublishKvRemovedAfterEvict(const std::string& key,
                                               uint64_t freed_bytes,
                                               const std::string& medium,
                                               const ObjectMetadata& metadata,
                                               const TenantId& tenant_id) {
    (void)freed_bytes;
    (void)medium;
    if (!kv_event_publisher_ || !kv_event_publisher_->enabled()) {
        return;
    }
    if (!metadata.IsValid()) {
        PublishKvRemoved(key, metadata, tenant_id);
    }
}

bool MasterService::KvEventsEnabled() const {
    return kv_event_publisher_ && kv_event_publisher_->enabled();
}

KvEventPublisher::Stats MasterService::GetKvEventStats() const {
    if (!kv_event_publisher_) {
        return {};
    }
    return kv_event_publisher_->GetStats();
}

void MasterService::setHttpMetadataServer(HttpMetadataServer* server) {
    http_metadata_server_ = server;
    if (server) {
        LOG(INFO) << "HTTP metadata cleanup on client timeout: enabled "
                     "(co-located metadata server)";
    }
}

void MasterService::setHttpMetadataRemoteUrl(
    const std::string& metadata_connstring) {
#ifdef USE_HTTP
    // Only http(s) is supported; guard the scheme to avoid
    // MetadataStoragePlugin::Create()'s LOG(FATAL) on other backends.
    if (metadata_connstring.rfind("http://", 0) == 0 ||
        metadata_connstring.rfind("https://", 0) == 0) {
        try {
            http_metadata_remote_ =
                MetadataStoragePlugin::Create(metadata_connstring);
            LOG(INFO) << "HTTP metadata cleanup on client timeout: enabled "
                         "(remote metadata server "
                      << metadata_connstring << ")";
            // Start async cleanup worker now that http_metadata_remote_ is
            // ready
            http_metadata_cleanup_running_ = true;
            http_metadata_cleanup_thread_ = std::thread(
                &MasterService::HttpMetadataCleanupThreadFunc, this);
            LOG(INFO) << "HTTP metadata cleanup worker thread started";
        } catch (const std::exception& e) {
            LOG(WARNING) << "Failed to initialize remote HTTP metadata client "
                            "for "
                         << metadata_connstring << ": " << e.what()
                         << ". Metadata cleanup on timeout disabled.";
            http_metadata_remote_.reset();
        }
        return;
    }
    LOG(WARNING) << "enable_metadata_cleanup_on_timeout is set but the "
                    "configured metadata server '"
                 << metadata_connstring
                 << "' is not an HTTP endpoint; remote cleanup currently "
                    "supports only http(s). Metadata cleanup on timeout "
                    "disabled.";
#else
    (void)metadata_connstring;
    LOG(WARNING) << "enable_metadata_cleanup_on_timeout is set but this build "
                    "has no HTTP metadata support (USE_HTTP=OFF); metadata "
                    "cleanup on timeout disabled.";
#endif
}

void MasterService::cleanupHttpMetadata(const std::string& segment_name) {
    // Co-located: remove in-process, safe to run inline (no network I/O).
    if (http_metadata_server_) {
        const std::string ram_key =
            http_metadata_prefix_ + "ram/" + segment_name;
        const std::string rpc_key =
            http_metadata_prefix_ + "rpc_meta/" + segment_name;
        bool ram_removed = http_metadata_server_->removeKey(ram_key);
        bool rpc_removed = http_metadata_server_->removeKey(rpc_key);
        LOG(INFO) << "Cleaned up HTTP metadata for segment: " << segment_name
                  << ", ram_key_removed=" << ram_removed
                  << ", rpc_key_removed=" << rpc_removed;
        return;
    }

    // Separately-deployed: enqueue for async cleanup so a slow/unreachable
    // server never blocks the client monitor thread.
    if (http_metadata_remote_) {
        {
            std::lock_guard<std::mutex> lk(http_metadata_cleanup_mutex_);
            http_metadata_cleanup_queue_.push_back(segment_name);
        }
        http_metadata_cleanup_cv_.notify_one();
        return;
    }

    // Neither configured: cleanup is disabled, nothing to do.
}

void MasterService::HttpMetadataCleanupThreadFunc() {
    LOG(INFO) << "HTTP metadata cleanup worker started";
    while (http_metadata_cleanup_running_) {
        std::vector<std::string> batch;
        {
            std::unique_lock<std::mutex> lk(http_metadata_cleanup_mutex_);
            http_metadata_cleanup_cv_.wait(lk, [&] {
                return !http_metadata_cleanup_queue_.empty() ||
                       !http_metadata_cleanup_running_.load();
            });
            if (!http_metadata_cleanup_running_ &&
                http_metadata_cleanup_queue_.empty()) {
                break;
            }
            batch.swap(http_metadata_cleanup_queue_);
        }

        for (const auto& segment_name : batch) {
            const std::string ram_key =
                http_metadata_prefix_ + "ram/" + segment_name;
            const std::string rpc_key =
                http_metadata_prefix_ + "rpc_meta/" + segment_name;

            // Each key attempted independently so one failure does not
            // prevent cleanup of the other.
            bool ram_removed = false;
            bool rpc_removed = false;
            try {
                ram_removed = http_metadata_remote_->remove(ram_key);
            } catch (const std::exception& e) {
                LOG(WARNING)
                    << "Remote HTTP metadata cleanup failed for ram_key: "
                    << ram_key << ": " << e.what();
            }
            try {
                rpc_removed = http_metadata_remote_->remove(rpc_key);
            } catch (const std::exception& e) {
                LOG(WARNING)
                    << "Remote HTTP metadata cleanup failed for rpc_key: "
                    << rpc_key << ": " << e.what();
            }
            LOG(INFO) << "Cleaned up remote HTTP metadata for segment: "
                      << segment_name << ", ram_key_removed=" << ram_removed
                      << ", rpc_key_removed=" << rpc_removed;
        }
    }
    LOG(INFO) << "HTTP metadata cleanup worker stopped";
}

std::string MasterService::SerializeMetadataForOpLog(
    const ObjectMetadata& metadata) const {
    MetadataPayload payload;
    payload.client_id = metadata.client_id;
    payload.size = metadata.size;
    payload.group_id = metadata.GroupId();
    payload.data_type = metadata.data_type;
    payload.hard_pinned = metadata.IsHardPinned();

    // Extract replica descriptors - get them all at once
    const auto replicas = metadata.GetAllReplicas();
    payload.replicas.reserve(replicas.size());
    for (const auto& replica : replicas) {
        payload.replicas.push_back(metadata.GetReplicaDescriptor(replica));
    }

    // NOTE: Lease information is NOT serialized because:
    // 1. Standby does not perform eviction, so lease info is not used
    // 2. After promotion, new Primary should grant fresh leases, not restore
    // old ones

    // Serialize using struct_pack (msgpack binary format)
    auto result = struct_pack::serialize(payload);
    return std::string(result.begin(), result.end());
}

std::string MasterService::SerializeMetadataForOpLogWithoutMemReplicas(
    const ObjectMetadata& metadata) const {
    MetadataPayload payload;
    payload.client_id = metadata.client_id;
    payload.size = metadata.size;
    payload.group_id = metadata.GroupId();
    payload.data_type = metadata.data_type;
    payload.hard_pinned = metadata.IsHardPinned();

    const auto replicas = metadata.GetAllReplicas();
    payload.replicas.reserve(replicas.size());
    for (const auto& replica : replicas) {
        if (replica.type() == ReplicaType::MEMORY) {
            continue;
        }
        payload.replicas.push_back(metadata.GetReplicaDescriptor(replica));
    }

    auto result = struct_pack::serialize(payload);
    return std::string(result.begin(), result.end());
}

std::string MasterService::SerializeMetadataForOpLogFromReplicaDescriptors(
    const ObjectMetadata& metadata,
    const std::vector<Replica::Descriptor>& replicas) const {
    MetadataPayload payload;
    payload.client_id = metadata.client_id;
    payload.size = metadata.size;
    payload.replicas = replicas;
    payload.group_id = metadata.GroupId();
    payload.data_type = metadata.data_type;
    payload.hard_pinned = metadata.IsHardPinned();
    auto result = struct_pack::serialize(payload);
    return std::string(result.begin(), result.end());
}

ErrorCode MasterService::InitializeBatchOpLogWriter(
    std::shared_ptr<HaKvBackend> backend) {
    if (!backend || !backend->SupportsTxn()) {
        return ErrorCode::INVALID_PARAMS;
    }

    auto storage = std::make_unique<OpLogBatchStorage>(cluster_id_, *backend);
    DurablePrefix durable_prefix;
    ErrorCode err = storage->InitDurablePrefix(durable_prefix);
    if (err != ErrorCode::OK) {
        return err;
    }

    OrderedOpLogWriterConfig writer_config;
    writer_config.max_entries_per_batch = oplog_batch_max_entries_;
    writer_config.initial_durable_prefix = durable_prefix;
    OpLogBatchStorage* storage_ptr = storage.get();
    OrderedOpLogWriter::WriteBatchFn write_batch =
        [storage_ptr](const OpLogBatchRecord& batch,
                      const DurablePrefix& expected_prefix) {
            return storage_ptr->WriteBatchAndAdvancePrefix(batch,
                                                           expected_prefix);
        };
    auto writer =
        batch_oplog_writer_factory_(writer_config, std::move(write_batch));
    if (!writer) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (!writer->IsAccepting()) {
        return writer->LastError();
    }
    writer->Start();

    if (ordered_oplog_writer_) {
        ordered_oplog_writer_->Stop();
    }
    batch_oplog_kv_backend_ = std::move(backend);
    batch_oplog_storage_ = std::move(storage);
    ordered_oplog_writer_ = std::move(writer);
    return ErrorCode::OK;
}

tl::expected<uint64_t, ErrorCode>
MasterService::AppendOpLogVisibleBeforeDurable(OpType type,
                                               const std::string& tenant_id,
                                               const std::string& key,
                                               const std::string& payload) {
    if (!enable_oplog_) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!ordered_oplog_writer_) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }

    const TenantId resolved_tenant(enable_multi_tenants_
                                       ? tenant_id
                                       : std::string(TenantId::kDefaultValue));
    if (!resolved_tenant.IsValid()) {
        return tl::unexpected(ErrorCode::TENANT_NOT_REGISTERED);
    }

    auto reservation = ordered_oplog_writer_->Reserve();
    if (!reservation) {
        return tl::unexpected(reservation.error());
    }
    OpLogEntry entry;
    entry.op_type = type;
    entry.tenant_id = resolved_tenant.value();
    entry.object_key = key;
    entry.payload = payload;
    auto pending = ordered_oplog_writer_->Commit(std::move(reservation.value()),
                                                 std::move(entry), nullptr);
    if (!pending) {
        return tl::unexpected(pending.error());
    }
    return pending.value().sequence_id();
}

tl::expected<OpLogEntry, ErrorCode>
MasterService::AppendOpLogWithDurableFinalize(
    OpType type, const std::string& tenant_id, const std::string& key,
    const std::string& payload, DurableFinalizeCallback callback) {
    if (!enable_oplog_) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto reservation = ReserveBatchOpLogSlot();
    if (!reservation) {
        return tl::unexpected(reservation.error());
    }
    return AppendReservedOpLogWithDurableFinalize(
        std::move(reservation.value()), type, tenant_id, key, payload,
        std::move(callback));
}

tl::expected<OrderedOpLogWriter::Reservation, ErrorCode>
MasterService::ReserveBatchOpLogSlot() {
    if (!enable_oplog_) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!ordered_oplog_writer_) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return ordered_oplog_writer_->Reserve();
}

tl::expected<OpLogEntry, ErrorCode>
MasterService::AppendReservedOpLogWithDurableFinalize(
    OrderedOpLogWriter::Reservation&& reservation, OpType type,
    const std::string& tenant_id, const std::string& key,
    const std::string& payload, DurableFinalizeCallback callback) {
    if (!enable_oplog_) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    const TenantId resolved_tenant(enable_multi_tenants_
                                       ? tenant_id
                                       : std::string(TenantId::kDefaultValue));
    if (!resolved_tenant.IsValid()) {
        return tl::unexpected(ErrorCode::TENANT_NOT_REGISTERED);
    }
    OpLogEntry entry;
    entry.op_type = type;
    entry.tenant_id = resolved_tenant.value();
    entry.object_key = key;
    entry.payload = payload;
    auto pending = ordered_oplog_writer_->Commit(std::move(reservation), entry,
                                                 std::move(callback));
    if (!pending) {
        return tl::unexpected(pending.error());
    }
    entry.sequence_id = pending.value().sequence_id();
    return entry;
}

tl::expected<void, ErrorCode> MasterService::PersistRemoveForHA(
    const char* why, const std::string& key) {
    return PersistRemoveForHA(why, TenantId::Default(), key);
}

tl::expected<void, ErrorCode> MasterService::PersistRemoveForHA(
    const char* why, const TenantId& tenant_id, const std::string& key) {
    auto result = AppendOpLogWithDurableFinalize(
        OpType::REMOVE, tenant_id.value(), key, {}, nullptr);
    if (!result) {
        LOG(WARNING) << why << ": REMOVE persist failed for key=" << key
                     << ", err=" << static_cast<int>(result.error());
        return tl::unexpected(result.error());
    }
    return {};
}

void MasterService::PersistSegmentOpForHAOrEnqueue(const char* why, OpType type,
                                                   const std::string& key,
                                                   const std::string& payload) {
    PersistSegmentOpForHAOrEnqueue(why, type, TenantId::Default(), key,
                                   payload);
}

void MasterService::PersistSegmentOpForHAOrEnqueue(const char* why, OpType type,
                                                   const TenantId& tenant_id,
                                                   const std::string& key,
                                                   const std::string& payload) {
    auto result =
        AppendOpLogVisibleBeforeDurable(type, tenant_id.value(), key, payload);
    if (!result) {
        LOG(WARNING) << why << ": segment OpLog queue failed for key=" << key
                     << ", type=" << static_cast<int>(type)
                     << ", err=" << static_cast<int>(result.error());
    }
}

std::vector<Replica::Descriptor>
MasterService::BuildRemainingReplicaDescriptors(
    const ObjectMetadata& metadata,
    const std::function<bool(const Replica&)>& should_remove) const {
    std::vector<Replica::Descriptor> remaining;
    for (const auto& replica : metadata.GetAllReplicas()) {
        if (!should_remove(replica) &&
            replica.status() == ReplicaStatus::COMPLETE) {
            remaining.push_back(metadata.GetReplicaDescriptor(replica));
        }
    }
    return remaining;
}

ha::simple_ha::ObjectRecord MasterService::BuildSimpleHAObjectRecord(
    const TenantId& tenant_id, const std::string& key,
    const ObjectMetadata& metadata) const {
    ha::simple_ha::ObjectRecord record;
    record.tenant_id = tenant_id;
    record.key = key;
    record.client_id = metadata.client_id;
    record.put_start_time = metadata.put_start_time;
    record.size = metadata.size;
    record.object_checksum = metadata.ObjectChecksum();
    record.data_type = metadata.data_type;
    record.group_id = metadata.GroupId();
    record.hard_pinned = metadata.IsHardPinned();
    record.replicas.reserve(metadata.CountReplicas());
    for (const auto& replica : metadata.GetAllReplicas()) {
        record.replicas.push_back(metadata.GetReplicaDescriptor(replica));
    }
    return record;
}

void MasterService::AppendSimpleHAObjectPostImage(
    const TenantId& tenant_id, const std::string& key,
    const ObjectMetadata& metadata) {
    // The local checkpoint exists iff Simple HA is enabled; checking it first
    // keeps the disabled write path free of the atomic WAL load.
    if (!simple_ha_local_checkpoint_ ||
        simple_ha_wal_suppressed_.load(std::memory_order_relaxed) ||
        simple_ha_object_suppressed_service == this) {
        return;
    }
    const auto wal = LoadSimpleHAWal();
    if (!wal) {
        return;
    }
    wal->AppendSet(BuildSimpleHAObjectRecord(tenant_id, key, metadata));
}

void MasterService::AppendSimpleHAObjectDelete(const TenantId& tenant_id,
                                               const std::string& key) {
    if (!simple_ha_local_checkpoint_ ||
        simple_ha_wal_suppressed_.load(std::memory_order_relaxed) ||
        simple_ha_object_suppressed_service == this) {
        return;
    }
    const auto wal = LoadSimpleHAWal();
    if (!wal) {
        return;
    }
    wal->AppendDel(tenant_id, key);
}

ha::simple_ha::SegmentRecord MasterService::MakeSimpleHASegmentRecord(
    const Segment& segment, const UUID& client_id,
    ha::simple_ha::SegmentKind kind) const {
    ha::simple_ha::SegmentRecord record;
    record.kind = kind;
    record.id = segment.id;
    record.client_id = client_id;
    record.name = segment.name;
    record.base = segment.base;
    record.size = segment.size;
    record.te_endpoint = segment.te_endpoint;
    record.protocol = segment.protocol;
    record.host_id = segment.host_id;
    return record;
}

ha::simple_ha::SegmentRecord MasterService::MakeSimpleHASegmentRecord(
    const NoFSegment& segment, const UUID& client_id) const {
    ha::simple_ha::SegmentRecord record;
    record.kind = ha::simple_ha::SegmentKind::kNoF;
    record.id = segment.id;
    record.client_id = client_id;
    record.name = segment.name;
    record.base = segment.base;
    record.size = segment.size;
    record.te_endpoint = segment.te_endpoint;
    return record;
}

void MasterService::AppendSimpleHASegmentMount(
    ha::simple_ha::SegmentRecord record) {
    if (!simple_ha_local_checkpoint_ ||
        simple_ha_wal_suppressed_.load(std::memory_order_relaxed)) {
        return;
    }
    const auto wal = LoadSimpleHAWal();
    if (!wal) {
        return;
    }
    wal->AppendMount(std::move(record));
}

ha::simple_ha::SegmentRecord MasterService::MakeSimpleHALocalDiskRecord(
    const UUID& client_id, int64_t capacity_bytes, bool enable_offloading) {
    ha::simple_ha::SegmentRecord record;
    record.kind = ha::simple_ha::SegmentKind::kLocalDisk;
    record.id = client_id;
    record.client_id = client_id;
    record.name = "local_disk";
    record.size = static_cast<size_t>(std::max<int64_t>(capacity_bytes, 0));
    record.enable_offloading = enable_offloading;
    return record;
}

std::unique_lock<std::mutex> MasterService::LockSimpleHALocalDisk(
    const UUID& client_id) {
    if (!simple_ha_local_checkpoint_) {
        return {};
    }
    return std::unique_lock<std::mutex>(
        simple_ha_local_disk_locks_[boost::hash<UUID>{}(client_id) %
                                    kSimpleHALocalDiskLockStripes]);
}

std::vector<std::unique_lock<std::mutex>> MasterService::LockSimpleHALocalDisks(
    const std::vector<UUID>& client_ids) {
    std::vector<std::unique_lock<std::mutex>> locks;
    if (!simple_ha_local_checkpoint_) {
        return locks;
    }
    // Fixed stripe order, so two holders of several stripes cannot deadlock.
    std::vector<size_t> stripes;
    stripes.reserve(client_ids.size());
    for (const auto& client_id : client_ids) {
        stripes.push_back(boost::hash<UUID>{}(client_id) %
                          kSimpleHALocalDiskLockStripes);
    }
    std::sort(stripes.begin(), stripes.end());
    stripes.erase(std::unique(stripes.begin(), stripes.end()), stripes.end());
    locks.reserve(stripes.size());
    for (const size_t stripe : stripes) {
        locks.emplace_back(simple_ha_local_disk_locks_[stripe]);
    }
    return locks;
}

void MasterService::AppendSimpleHALocalDiskUpdate(const UUID& client_id) {
    if (!simple_ha_local_checkpoint_ ||
        simple_ha_wal_suppressed_.load(std::memory_order_relaxed)) {
        return;
    }
    const auto wal = LoadSimpleHAWal();
    if (!wal) {
        return;
    }
    // The caller holds the client's local disk lock, so both reads see the
    // same state.
    const auto usage = local_ssd_manager_.GetUsage(client_id);
    const auto offloading = local_ssd_manager_.IsOffloadingEnabled(client_id);
    if (!usage || !offloading) {
        return;
    }
    wal->AppendUpdate(MakeSimpleHALocalDiskRecord(
        client_id, usage->total_capacity_bytes, *offloading));
}

void MasterService::AppendSimpleHASegmentUnmount(
    const UUID& segment_id, ha::simple_ha::SegmentKind kind,
    const UUID& client_id) {
    if (!simple_ha_local_checkpoint_ ||
        simple_ha_wal_suppressed_.load(std::memory_order_relaxed)) {
        return;
    }
    const auto wal = LoadSimpleHAWal();
    if (!wal) {
        return;
    }
    const UUID id =
        kind == ha::simple_ha::SegmentKind::kLocalDisk ? client_id
                                                       : segment_id;
    wal->AppendUnmount(id);
}

void MasterService::SetSimpleHAServeGate(SimpleHAServeGate gate) {
    std::lock_guard<std::mutex> lock(simple_ha_gate_mutex_);
    simple_ha_serve_gate_ = std::move(gate);
}

bool MasterService::IsObjectLeaseExpired(const ObjectMetadata& metadata) const {
    return IsObjectLeaseExpired(metadata, std::chrono::system_clock::now());
}

bool MasterService::IsObjectLeaseExpired(
    const ObjectMetadata& metadata,
    const std::chrono::system_clock::time_point& now) const {
    auto lease_now = now;
    return metadata.IsLeaseExpired(lease_now) &&
           now.time_since_epoch().count() >=
               simple_ha_lease_floor_.load(std::memory_order_relaxed);
}

std::optional<std::chrono::steady_clock::time_point>
MasterService::SimpleHARestoredClientGraceEnd(
    const UUID& client_id, std::chrono::steady_clock::time_point now) const {
    const std::chrono::steady_clock::time_point grace_end{
        std::chrono::steady_clock::duration{
            simple_ha_restored_client_grace_until_.load(
                std::memory_order_relaxed)}};
    if (now >= grace_end) {
        return std::nullopt;
    }
    std::shared_lock<std::shared_mutex> lock(client_mutex_);
    if (!simple_ha_pending_remount_clients_.contains(client_id)) {
        return std::nullopt;
    }
    return grace_end;
}

bool MasterService::SimpleHAServeAllowed() const {
    SimpleHAServeGate gate;
    {
        std::lock_guard<std::mutex> lock(simple_ha_gate_mutex_);
        gate = simple_ha_serve_gate_;
    }
    return !gate || gate();
}

bool MasterService::StartSimpleHALeaderLocked(
    ha::simple_ha::IncarnationId incarnation) {
    if (LoadSimpleHAWal() || incarnation.empty()) {
        return false;
    }
    auto wal = std::make_shared<ha::simple_ha::SimpleHAWal>(
        std::move(incarnation), simple_ha_wal_slots_, simple_ha_wal_max_bytes_);
    LOG(INFO) << "Simple HA WAL initialized: incarnation=" << wal->incarnation()
              << ", slots=" << wal->capacity()
              << ", max_bytes=" << wal->max_bytes();

    ha::simple_ha::SimpleHAConfig checkpoint_config;
    checkpoint_config.checkpoint_session_timeout_ms =
        simple_ha_checkpoint_timeout_ms_;
    simple_ha_checkpoint_ =
        std::make_shared<ha::simple_ha::SimpleHACheckpointSession>(
            checkpoint_config,
            [wal] {
                auto base = wal->SnapshotForCheckpoint();
                return tl::expected<
                    std::pair<ha::simple_ha::IncarnationId,
                              ha::simple_ha::WalSeq>,
                    std::string>(
                    std::make_pair(base.incarnation, base.last_seq));
            },
            [this] { return ListSimpleHATenantsForCheckpoint(); },
            [this] { return SnapshotSimpleHASegmentsForCheckpoint(); },
            [this](const std::string& tenant, uint32_t shard_index) {
                return SerializeSimpleHATenantShard(tenant, shard_index);
            });
    {
        // Refused since the client RPC listener stopped (a demotion).
        std::lock_guard<std::mutex> lock(keyed_queue_mutex_);
        keyed_accepting_ = true;
    }
    std::atomic_store(&simple_ha_wal_, std::move(wal));
    // A new term: a new bucket manager, a new epoch; the clients report in
    // full (erasure-coding.md 4.3). In the constructor the mode is not set
    // yet; the constructor starts it.
    if (IsEcMode()) {
        StartEcBucketManager();
    }
    return true;
}

bool MasterService::StartSimpleHALeader(std::string incarnation) {
    if (incarnation.empty()) {
        return false;
    }
    std::unique_lock<std::shared_mutex> state_lock(simple_ha_state_mutex_);
    // A shutdown stop is final. Its serving records were not drained, and its
    // ring is freed only with the service, so a promotion after it would run
    // on top of both. The role controller joins its loop before that stop, so
    // no promotion follows it; this check keeps that from depending on order.
    if (LoadSimpleHAWal() || simple_ha_shutdown_wal_) {
        return false;
    }
    std::unique_lock<std::shared_mutex> client_lock(client_mutex_,
                                                    std::defer_lock);
    std::unique_lock<std::shared_mutex> snapshot_lock(snapshot_mutex_,
                                                      std::defer_lock);
    {
        SnapshotExclusiveWait wait(this, "StartSimpleHALeader");
        LockClientThenSnapshotExclusive(client_lock, snapshot_lock);
    }
    if (simple_ha_local_checkpoint_) {
        // While not serving, the local checkpoint is this node's only record
        // store. Serving state found now was written by a request that passed
        // the serve gate just before a demotion closed it; it was never
        // replicated, so drop it instead of restoring over it.
        ha::simple_ha::LocalCheckpoint residue;
        const auto discarded = DrainSimpleHAServingStateLocked(residue);
        if (discarded.objects != 0 || discarded.memory_segments != 0 ||
            discarded.nof_segments != 0 || discarded.local_disk_segments != 0) {
            LOG(ERROR) << "simple_ha: discarded serving state left on a "
                          "standby, objects="
                       << discarded.objects
                       << ", memory_segments=" << discarded.memory_segments
                       << ", nof_segments=" << discarded.nof_segments
                       << ", local_disk_segments="
                       << discarded.local_disk_segments;
        }
        // Every object counts as leased for one default lease after the
        // promotion (invariant 11): the predecessor may have leased any of
        // them to a reader. Set before the objects become visible.
        simple_ha_lease_floor_.store(
            (std::chrono::system_clock::now() +
             std::chrono::milliseconds(default_kv_lease_ttl_))
                .time_since_epoch()
                .count(),
            std::memory_order_relaxed);
        // Restored records are the base state of the new WAL instance, so the
        // WAL is created only after the restore. The hot store already holds
        // them in serving form: they move into the serving state.
        const auto& stats = simple_ha_last_restore_stats_ =
            MoveSimpleHAHotStoreIntoServing();
        LOG(INFO) << "simple_ha: promotion restore completed, objects="
                  << stats.objects << ", replicas=" << stats.replicas
                  << ", memory_segments=" << stats.memory_segments
                  << ", local_disk_segments=" << stats.local_disk_segments
                  << ", clients=" << stats.clients
                  << ", expired_clients=" << stats.expired_clients;
        auto& metrics = ha::simple_ha::SimpleHAMetrics::instance();
        metrics.restore_dropped_objects_total.inc(
            static_cast<int64_t>(stats.dropped_objects));
        metrics.restore_dropped_replicas_total.inc(
            static_cast<int64_t>(stats.dropped_replicas));
        metrics.restore_dropped_segments_total.inc(
            static_cast<int64_t>(stats.dropped_segments));
        if (stats.dropped_objects != 0 || stats.dropped_replicas != 0 ||
            stats.dropped_segments != 0) {
            LOG(ERROR) << "simple_ha: promotion restore dropped records that "
                          "cannot be served, objects="
                       << stats.dropped_objects
                       << ", replicas=" << stats.dropped_replicas
                       << ", segments=" << stats.dropped_segments;
        }
    }
    return StartSimpleHALeaderLocked(std::move(incarnation));
}

void MasterService::StopSimpleHALeader(
    bool move_drain, const std::function<void()>& release_leadership) {
    const auto start = std::chrono::steady_clock::now();
    std::unique_lock<std::shared_mutex> state_lock(simple_ha_state_mutex_);
    auto wal = LoadSimpleHAWal();
    if (!wal) {
        return;
    }
    // The serve gate is closed: no EcHeartbeat gets to it any more. Its
    // state is soft; the next leader starts its own (4.3), and expires the
    // degraded clients again (7.1).
    StopEcBucketManager();
    ClearExpiredClients();
    // Close the checkpoint session first so no standby merges a checkpoint
    // truncated by the drain. Holding the state mutex already waited for the
    // in-flight BeginCheckpoint / CheckpointChunk handlers.
    if (simple_ha_checkpoint_) {
        simple_ha_checkpoint_->Invalidate();
        simple_ha_checkpoint_.reset();
    }
    std::unique_lock<std::shared_mutex> client_lock(client_mutex_,
                                                    std::defer_lock);
    // Mutating paths hold snapshot_mutex_ shared: taking it exclusively stops
    // the writer and waits for the mutations already in flight.
    std::unique_lock<std::shared_mutex> snapshot_lock(snapshot_mutex_,
                                                      std::defer_lock);
    {
        SnapshotExclusiveWait wait(this, "StopSimpleHALeader");
        LockClientThenSnapshotExclusive(client_lock, snapshot_lock);
    }
    std::atomic_store(&simple_ha_wal_,
                      std::shared_ptr<ha::simple_ha::SimpleHAWal>());
    // Parked pulls redo the pull against the swapped-out WAL pointer and are
    // answered UNAVAILABLE, so the standby re-syncs instead of waiting for
    // an append that will not come. Their answers take no MasterService
    // lock, so they can run under the locks held here.
    wal->ClosePullWaiters();
    if (!move_drain) {
        // Shutdown: the role controller releases leadership once this
        // returns, and `wal` would free the ring here, under the state mutex.
        simple_ha_shutdown_wal_ = wal;
        return;
    }
    if (!simple_ha_local_checkpoint_) {
        return;
    }

    // From here this node accepts no write: the WAL is gone, and the locks
    // held until the drain is published keep every mutating path out, so
    // the serving state is final. Record what the drain leaves in the local
    // checkpoint, then let the peer campaign while the drain runs. The key
    // count is the serving one; the drain drops only objects no standby
    // keeps (NoF / DFS / CXL-only, departed disks), so it is an upper bound.
    {
        SimpleHAGetStateResponse drained;
        drained.incarnation = wal->incarnation();
        drained.applied_seq = wal->last_seq();
        drained.key_count = CountSimpleHAObjectsUnderSnapshotLock();
        drained.has_data = drained.key_count != 0;
        std::lock_guard<std::mutex> lock(simple_ha_demotion_mutex_);
        simple_ha_demotion_state_ = std::move(drained);
    }
    const auto fenced = std::chrono::steady_clock::now();
    if (release_leadership) {
        release_leadership();
    }
    const auto released = std::chrono::steady_clock::now();
    if (simple_ha_before_move_drain_for_testing_) {
        simple_ha_before_move_drain_for_testing_();
    }
    const auto drain_start = std::chrono::steady_clock::now();

    // A copy: the log line below runs after the state mutex is released.
    const auto stats = simple_ha_last_drain_stats_ =
        MoveServingIntoSimpleHAHotStore();
    simple_ha_local_checkpoint_->PublishDrainedState(wal->incarnation(),
                                                     wal->last_seq());
    const auto drained = std::chrono::steady_clock::now();
    snapshot_lock.unlock();
    client_lock.unlock();
    state_lock.unlock();
    // The local checkpoint answers the probe from now on, with the same
    // state.
    {
        std::lock_guard<std::mutex> lock(simple_ha_demotion_mutex_);
        simple_ha_demotion_state_.reset();
    }
    // Free the ring (31.5M entries took 8.3 s) outside the state mutex, so
    // the probe and the sync handlers do not wait for it. A pull in flight
    // may still hold it; it is freed with the last reference.
    wal.reset();
    const auto done = std::chrono::steady_clock::now();
    const auto ms = [](auto from, auto to) {
        return std::chrono::duration_cast<std::chrono::milliseconds>(to - from)
            .count();
    };
    LOG(INFO) << "simple_ha: move-drain completed, objects=" << stats.objects
              << ", memory_segments=" << stats.memory_segments
              << ", nof_segments=" << stats.nof_segments
              << ", local_disk_segments=" << stats.local_disk_segments
              << ", departed_local_disk_replicas="
              << stats.departed_local_disk_replicas
              << ", fence_ms=" << ms(start, fenced)
              << ", release_ms=" << ms(fenced, released)
              << ", drain_ms=" << ms(drain_start, drained)
              << ", wal_free_ms=" << ms(drained, done)
              << ", leadership_released_before_drain="
              << (release_leadership ? "true" : "false");
}

uint64_t MasterService::CountSimpleHAObjects() const {
    std::shared_lock<std::shared_mutex> snapshot_lock(snapshot_mutex_);
    return CountSimpleHAObjectsUnderSnapshotLock();
}

uint64_t MasterService::CountSimpleHAObjectsUnderSnapshotLock() const {
    uint64_t total = 0;
    for (auto& shard : metadata_shards_) {
        SharedMutexLocker shard_lock(&shard.mutex, shared_lock);
        for (const auto& [tenant_id, tenant_state] : shard.tenants) {
            total += tenant_state.metadata.size();
        }
    }
    return total;
}

void MasterService::PublishSimpleHAWalMetrics() const {
    auto& metrics = ha::simple_ha::SimpleHAMetrics::instance();
    const auto wal = LoadSimpleHAWal();
    if (!wal) {
        metrics.wal_first_seq.update(0);
        metrics.wal_last_seq.update(0);
        metrics.wal_bytes.update(0);
        metrics.peer_applied_seq.update(0);
        return;
    }
    const auto last = static_cast<int64_t>(wal->last_seq());
    metrics.wal_first_seq.update(static_cast<int64_t>(wal->first_seq()));
    metrics.wal_last_seq.update(last);
    metrics.wal_bytes.update(static_cast<int64_t>(wal->bytes_used()));
    // A leader's state is its own WAL.
    metrics.applied_seq.update(last);
}

bool MasterService::SimpleHAPeerCaughtUp() const {
    const auto wal = LoadSimpleHAWal();
    return wal != nullptr && wal->peer_caught_up();
}

tl::expected<SimpleHAGetStateResponse, ErrorCode>
MasterService::GetSimpleHAState() const {
    // A move-drain holds the state mutex exclusively for as long as it runs
    // (60 s for 54.7M objects); the peer probing after the released leader
    // key gets the drained state at once instead of timing out.
    {
        std::lock_guard<std::mutex> lock(simple_ha_demotion_mutex_);
        if (simple_ha_demotion_state_) {
            return *simple_ha_demotion_state_;
        }
    }
    SimpleHAGetStateResponse state;
    std::shared_lock<std::shared_mutex> lock(simple_ha_state_mutex_);
    if (const auto wal = LoadSimpleHAWal()) {
        state.incarnation = wal->incarnation();
        state.applied_seq = wal->last_seq();
        state.key_count = CountSimpleHAObjects();
        state.has_data = state.key_count != 0;
        return state;
    }
    if (simple_ha_local_checkpoint_) {
        state.incarnation = simple_ha_local_checkpoint_->incarnation();
        state.applied_seq = simple_ha_local_checkpoint_->applied_seq();
        state.key_count = simple_ha_local_checkpoint_->ObjectCount();
        state.has_data = state.key_count != 0;
        return state;
    }
    return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
}

tl::expected<SimpleHAPullWalResponse, ErrorCode> MasterService::PullWal(
    const std::string& session_id, uint64_t from_seq, uint32_t max_entries) {
    // The shared_ptr keeps the WAL alive if a demotion swaps it out meanwhile.
    const auto wal = LoadSimpleHAWal();
    if (!wal) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    // max_entries is the standby's simple_ha_pull_max_entries; an older
    // standby always asks for kMaxPullWalBatchEntries, and 0 means "not
    // said", which falls back to it too.
    const size_t limit =
        max_entries == 0
            ? ha::simple_ha::kMaxPullWalBatchEntries
            : std::min<size_t>(max_entries,
                               ha::simple_ha::kPullWalBatchEntriesLimit);
    ha::simple_ha::SimpleHAPullEncodedResult pull;
    try {
        pull = wal->PullWalEncoded(session_id, from_seq, limit);
    } catch (const std::exception& e) {
        LOG(ERROR) << "Simple HA PullWal encode failed: " << e.what();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (pull.status == ha::simple_ha::SimpleHAPullStatus::kSessionMismatch) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    // The peer asks for from_seq once it has pulled everything before it.
    // Its puller pulls the next batch while it applies the last one, so this
    // runs up to one pull batch (simple_ha_pull_max_entries) ahead of what it
    // has applied; the standby's simple_ha_replication_lag_entries counts
    // from what it applied.
    if (from_seq > 0) {
        ha::simple_ha::SimpleHAMetrics::instance().peer_applied_seq.update(
            static_cast<int64_t>(from_seq - 1));
    }

    SimpleHAPullWalResponse response;
    response.status = static_cast<uint8_t>(pull.status);
    response.next_seq = pull.next_seq;
    response.last_seq = pull.last_seq;
    response.incarnation = std::move(pull.incarnation);
    response.entries = std::move(pull.entries);
    return response;
}

void MasterService::PullWalAsync(const std::string& session_id,
                                 uint64_t from_seq, uint32_t max_entries,
                                 uint32_t wait_ms, SimpleHAPullWalReply reply) {
    auto result = PullWal(session_id, from_seq, max_entries);
    const auto caught_up =
        static_cast<uint8_t>(ha::simple_ha::SimpleHAPullStatus::kCaughtUp);
    // BaseStillAvailable probes pull 1 entry with wait_ms == 0 while a
    // checkpoint merge is still in progress; ignore them when tracking whether
    // a peer standby has completed checkpoint sync and caught up on WAL.
    const bool is_base_probe = wait_ms == 0 && max_entries == 1;
    if (!is_base_probe && result) {
        if (const auto wal = LoadSimpleHAWal();
            wal && wal->incarnation() == session_id) {
            wal->NotePeerPull(
                static_cast<ha::simple_ha::SimpleHAPullStatus>(result->status),
                from_seq, result->next_seq, result->last_seq);
        }
    }
    if (wait_ms == 0 || !result || result->status != caught_up) {
        reply(std::move(result));
        return;
    }
    // A WAL swapped out by a demotion since the pull is closed: the waiter
    // is refused and the caught-up answer goes out at once.
    const auto wal = LoadSimpleHAWal();
    if (!wal) {
        reply(std::move(result));
        return;
    }
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(wait_ms);
    // The waiter holds what it needs to redo the pull: by the time it wakes
    // the RPC handler has returned. It must not outlive the master service,
    // which closes the WAL's waiters before the replication listener stops.
    auto shared_reply =
        std::make_shared<SimpleHAPullWalReply>(std::move(reply));
    auto wake = [this, session_id, from_seq, max_entries,
                 shared_reply](ha::simple_ha::SimpleHAWal::WakeReason reason) {
        auto& metrics = ha::simple_ha::SimpleHAMetrics::instance();
        if (reason == ha::simple_ha::SimpleHAWal::WakeReason::kAppended) {
            metrics.pull_waits_woken_total.inc();
        } else if (reason == ha::simple_ha::SimpleHAWal::WakeReason::kExpired) {
            metrics.pull_waits_expired_total.inc();
        }
        (*shared_reply)(PullWal(session_id, from_seq, max_entries));
    };
    if (!wal->AddPullWaiter(result->last_seq, deadline, std::move(wake))) {
        // Something was appended meanwhile, the queue is full or the WAL
        // closed: answer now, with whatever a fresh pull finds.
        (*shared_reply)(PullWal(session_id, from_seq, max_entries));
        return;
    }
    ha::simple_ha::SimpleHAMetrics::instance().pull_waits_total.inc();
}

void MasterService::ExpireSimpleHAPullWaiters() {
    if (const auto wal = LoadSimpleHAWal()) {
        wal->ExpirePullWaiters(std::chrono::steady_clock::now());
    }
}

std::vector<std::string> MasterService::ListSimpleHATenantsForCheckpoint() {
    std::unordered_set<std::string> tenants;
    YieldToSnapshotWriters();
    std::shared_lock<std::shared_mutex> snapshot_lock(snapshot_mutex_);
    for (auto& shard : metadata_shards_) {
        SharedMutexLocker shard_lock(&shard.mutex, shared_lock);
        for (const auto& [tenant_id, tenant_state] : shard.tenants) {
            tenants.insert(tenant_id.value());
        }
    }
    std::vector<std::string> sorted(tenants.begin(), tenants.end());
    std::sort(sorted.begin(), sorted.end());
    return sorted;
}

tl::expected<std::vector<ha::simple_ha::SegmentRecord>, std::string>
MasterService::SnapshotSimpleHASegmentsForCheckpoint() {
    std::vector<ha::simple_ha::SegmentRecord> records;
    YieldToSnapshotWriters();
    std::shared_lock<std::shared_mutex> snapshot_lock(snapshot_mutex_);

    {
        auto segment_access = segment_manager_.getSegmentAccess();
        std::vector<std::pair<Segment, UUID>> segments;
        if (segment_access.GetAllSegments(segments) != ErrorCode::OK) {
            return tl::make_unexpected(
                "failed to snapshot mounted memory segments");
        }
        records.reserve(segments.size());
        for (const auto& [segment, client_id] : segments) {
            records.push_back(MakeSimpleHASegmentRecord(
                segment, client_id,
                ha::simple_ha::SegmentKind::kMemory));
        }
    }

    {
        std::vector<MountedNoFSegmentSnapshot> segments;
        nof_segment_manager_.GetMountedSegmentsSnapshot(segments);
        for (const auto& segment : segments) {
            records.push_back(
                MakeSimpleHASegmentRecord(segment.segment, segment.client_id));
        }
    }

    {
        const auto state = local_ssd_manager_.ExportPersistedState();
        for (const auto& [client_id, client] : state) {
            records.push_back(MakeSimpleHALocalDiskRecord(
                client_id, client.total_capacity_bytes,
                client.enable_offloading));
        }
    }

    return records;
}

tl::expected<std::vector<uint8_t>, std::string>
MasterService::SerializeSimpleHATenantShard(const std::string& tenant_name,
                                            uint32_t shard_index) {
    if (shard_index >= kNumShards) {
        return tl::make_unexpected("checkpoint shard index out of range");
    }
    const TenantId tenant_id(tenant_name);
    // Copy the records under the shard lock and encode them after it: the
    // shard's writers wait only for the copy. Several checkpoint threads
    // serialize different shards at once (design note 03).
    ha::simple_ha::StageTimer timer;
    std::vector<ha::simple_ha::ObjectRecord> records;
    {
        // 32 of these at once keep snapshot_mutex_ held almost without a gap:
        // let a waiting writer in first.
        YieldToSnapshotWriters();
        std::shared_lock<std::shared_mutex> snapshot_lock(snapshot_mutex_);
        MetadataShard& shard = metadata_shards_[shard_index];
        SharedMutexLocker shard_lock(&shard.mutex, shared_lock);

        const auto tenant_it = shard.tenants.find(tenant_id);
        if (tenant_it != shard.tenants.end()) {
            records.reserve(tenant_it->second.metadata.size());
            for (const auto& [key, metadata] : tenant_it->second.metadata) {
                if (!metadata.HasReplica(&Replica::fn_is_completed)) {
                    continue;
                }
                records.push_back(
                    BuildSimpleHAObjectRecord(tenant_id, key, metadata));
            }
        }
    }
    try {
        auto encoded = ha::simple_ha::EncodeObjectRecords(records);
        auto& metrics = ha::simple_ha::SimpleHAMetrics::instance();
        timer.AddTo(metrics.checkpoint_serialize_us_total);
        metrics.checkpoint_serialized_objects_total.inc(
            static_cast<int64_t>(records.size()));
        return encoded;
    } catch (const std::exception& e) {
        return tl::make_unexpected(e.what());
    }
}

tl::expected<SimpleHABeginCheckpointResponse, ErrorCode>
MasterService::BeginCheckpoint() {
    std::shared_lock<std::shared_mutex> lock(simple_ha_state_mutex_);
    if (!simple_ha_checkpoint_) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto begin = simple_ha_checkpoint_->Begin();
    if (begin.status == ha::simple_ha::CheckpointStatus::kError) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    SimpleHABeginCheckpointResponse response;
    response.status = static_cast<uint8_t>(begin.status);
    response.checkpoint_id = std::move(begin.checkpoint_id);
    response.incarnation = std::move(begin.incarnation);
    response.base_seq = begin.base_seq;
    response.tenants = std::move(begin.tenants);
    response.shard_count = begin.shard_count;
    if (begin.status == ha::simple_ha::CheckpointStatus::kOk) {
        try {
            response.segments =
                ha::simple_ha::EncodeSegmentRecords(begin.segments);
        } catch (const std::exception& e) {
            LOG(ERROR) << "Simple HA BeginCheckpoint encode failed: "
                       << e.what();
            simple_ha_checkpoint_->Invalidate();
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }
    return response;
}

namespace {

tl::expected<SimpleHACheckpointChunkResponse, ErrorCode> ToChunkResponse(
    ha::simple_ha::CheckpointChunkResult chunk) {
    if (chunk.status == ha::simple_ha::CheckpointStatus::kInvalidSession ||
        chunk.status == ha::simple_ha::CheckpointStatus::kTimeout) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    SimpleHACheckpointChunkResponse response;
    response.status = static_cast<uint8_t>(chunk.status);
    response.checkpoint_id = std::move(chunk.checkpoint_id);
    response.incarnation = std::move(chunk.incarnation);
    response.data = std::move(chunk.data);
    response.next_offset = chunk.next_offset;
    response.total_size = chunk.total_size;
    response.done = chunk.done;
    return response;
}

tl::expected<SimpleHACheckpointChunkResponse, ErrorCode> ServeChunk(
    ha::simple_ha::SimpleHACheckpointSession& session,
    const SimpleHACheckpointChunkRequest& request) {
    return ToChunkResponse(session.Chunk(
        request.session_id, request.checkpoint_id, request.tenant_index,
        request.shard_index, request.offset, request.max_bytes));
}

}  // namespace

tl::expected<SimpleHACheckpointChunkResponse, ErrorCode>
MasterService::CheckpointChunk(const SimpleHACheckpointChunkRequest& request) {
    std::shared_ptr<ha::simple_ha::SimpleHACheckpointSession> session;
    {
        std::shared_lock<std::shared_mutex> lock(simple_ha_state_mutex_);
        session = simple_ha_checkpoint_;
    }
    if (!session) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    return ServeChunk(*session, request);
}

void MasterService::CheckpointChunkAsync(SimpleHACheckpointChunkRequest request,
                                         SimpleHACheckpointChunkReply reply) {
    std::shared_ptr<ha::simple_ha::SimpleHACheckpointSession> session;
    {
        std::shared_lock<std::shared_mutex> lock(simple_ha_state_mutex_);
        session = simple_ha_checkpoint_;
    }
    if (!session) {
        reply(tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return;
    }
    if (!simple_ha_checkpoint_serve_pool_) {
        reply(ServeChunk(*session, request));
        return;
    }
    // The task holds the session, not the state mutex: a demotion does not
    // wait for the serialization, and its Invalidate() makes the answer an
    // invalid checkpoint.
    auto shared_reply =
        std::make_shared<SimpleHACheckpointChunkReply>(std::move(reply));
    const bool queued = simple_ha_checkpoint_serve_pool_->Submit(
        [session, request = std::move(request), shared_reply] {
            (*shared_reply)(ServeChunk(*session, request));
        });
    if (!queued) {
        (*shared_reply)(
            tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
    }
}

}  // namespace mooncake
