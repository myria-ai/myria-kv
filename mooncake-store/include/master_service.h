#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <boost/functional/hash.hpp>
#include <boost/lockfree/queue.hpp>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <list>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <regex>
#include <set>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <span>
#include <vector>
#include <ylt/util/expected.hpp>
#include <ylt/util/tl/expected.hpp>

#include "allocation_strategy.h"
#include "count_min_sketch.h"
#include "deadline_scheduler.h"
#include "ec_bucket_manager.h"
#include "master_metric_manager.h"
#include "mutex.h"
#include "segment.h"
#include "local_ssd/manager.h"
#include "tenant_quota_ledger.h"
#include "tenant_quota_sharded.h"
#include "tenant_quota_policy_store.h"
#include "types.h"
#include "master_config.h"
#include "rpc_types.h"
#include "replica.h"
#include "ha/ha_types.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "task_manager.h"
#include "kv_event/kv_event_publisher.h"
#include "ha/oplog/oplog_types.h"
#include "ha/oplog/ordered_oplog_writer.h"
#include "ha/simple_ha/local_checkpoint.h"
#include "ha/simple_ha/simple_ha_checkpoint_serve_pool.h"
#include "ha/simple_ha/simple_ha_checkpoint_session.h"
#include "ha/simple_ha/simple_ha_serving_state.h"
#include "ha/simple_ha/simple_ha_wal.h"
#include "allocator.h"
#include "metadata_store.h"

#include <gflags/gflags.h>

// Defined in master_service.cpp: the keys the object maps are sized for
// (MasterService::ConfigureShardObjectMaps).
DECLARE_uint64(metadata_expected_keys);

namespace mooncake {

// Forward declaration for MasterSnapshotManager
class MasterSnapshotManager;
class MasterSnapshotRepository;

namespace ha {
class SnapshotCatalogStore;
class MasterSnapshotCodec;
struct MasterSnapshotPayloads;
class MasterSnapshotCodecTest;  // test fixture, needs private state access
}  // namespace ha

class EtcdOpLogStore;
class DfsGlobalAllocator;

// Forward declarations
class AllocationStrategy;
class EvictionStrategy;
class HaKvBackend;
class HttpMetadataServer;
class OpLogBatchStorage;
class OrderedOpLogWriter;
struct MetadataStoragePlugin;

// Forward declarations for test classes
namespace test {
class MasterServiceTest;
class MasterServiceSnapshotTestBase;
class SnapshotChildProcessTest;
// Friended so the promotion-on-hit tests can drive a serialize/reset/
// deserialize cycle directly via the otherwise-private
// MetadataSerializer, and inspect private clamp fields. This avoids
// standing up a full snapshot catalog + child-process harness, and
// exposing test-only accessors on MasterService itself.
class PromotionOnHitTest;
class DynamicReplicationTest;
class MasterServiceTenantQuotaTest;
class MasterScenario;
class MasterServiceHATest;
class MasterServiceSimpleHATest;
// Friended so the processing_keys double-erase reproduction test can
// invalidate a segment allocator via PrepareUnmountSegment WITHOUT the
// ClearInvalidHandles sweep that MasterService::UnmountSegment performs.
class MasterServiceProcessingKeyDoubleEraseTest;
// Friended so the LOCAL_DISK deregistration interleaving tests can run the
// two halves of UnmountLocalDiskSegment (deregistration, replica sweep)
// with a competing mount + register serialized between them, pinning the
// interleaving instead of hoping a thread scheduler produces it.
class LocalDiskUnmountInterleavingTest;
// Friended so the LOCAL_DISK ownership sweep tests can read a client's
// local disk registration.
class LocalDiskOwnershipSweepTest;
// Friended so the cross-host replica tests can drive the replica ordering
// and inspect offload tasks and replica marks.
class CrossHostReplicaTest;
// Friended so the mem1_ssd_ecN tests can publish heartbeat snapshots and
// read the EC settings.
class MasterServiceEcTest;
class EcBucketManagerTest;
class ClientStateTest;
}  // namespace test
namespace benchmarks {
class BatchEvictBench;
}  // namespace benchmarks

// std::unordered_map/set never shrink their bucket array on erase, so a
// container that once held millions of entries keeps its high-water bucket
// memory (8 bytes per bucket) forever. ShrinkBucketsIfSparse rehashes a
// container down to roughly twice its live size once the bucket array is
// both large enough to matter and less than a quarter full. The bucket
// floor avoids rehash churn on small containers; the 2x headroom keeps a
// freshly shrunk container from growing again right away.
// Rehashing invalidates iterators: callers must hold the lock guarding the
// container and must not be iterating it.
//
// With the growth at max_load_factor (0.75-1.5 for the object maps) this is
// a Schmitt trigger: a container grows once fuller than its load factor,
// to half that, and shrinks once less than a quarter full, to half full. A
// shrunk container grows again only once its size grew by half or more,
// and a grown one shrinks only once its size more than halved; between the
// two it keeps its buckets. A container is never shrunk below
// `floor_buckets` (the reserved buckets of an object map, 0 for none), nor
// once it has at most kShrinkMinBucketCount or 2 * floor_buckets: shrunk
// to the floor, it stays there however few entries it holds.
inline constexpr size_t kShrinkMinBucketCount = 1024;

template <typename UnorderedContainer>
void ShrinkBucketsIfSparse(UnorderedContainer& container,
                           size_t floor_buckets = 0) {
    if (container.bucket_count() >
            std::max(kShrinkMinBucketCount, 2 * floor_buckets) &&
        container.size() < container.bucket_count() / 4) {
        container.rehash(std::max(container.size() * 2, floor_buckets));
    }
}

// How long a key evicted at `now` had been idle, in whole seconds since its
// last access, from its read lease. A read grants the lease until lease_ttl
// from then, and the end of a write (PutEnd) sets it to that time: a lease
// that ends within lease_ttl of the start of the write was set by the write,
// a later one by a read lease_ttl earlier. A read is any query that grants
// the lease (Get, Exist), the replica query of an eager offload included:
// what memory eviction orders the keys by. nullopt for a lease never set,
// with no known last access: an object restored from HA state or a snapshot
// (neither carries leases), not read since.
std::optional<uint32_t> MemoryEvictionIdle(
    std::chrono::system_clock::time_point lease_timeout,
    std::chrono::system_clock::time_point put_start_time,
    std::chrono::milliseconds lease_ttl,
    std::chrono::system_clock::time_point now);

// The last access MemoryEvictionIdle counts from: the end of the write, or
// the read lease_ttl before the lease ends. nullopt for a lease never set.
std::optional<std::chrono::system_clock::time_point> LastAccessOfLease(
    std::chrono::system_clock::time_point lease_timeout,
    std::chrono::system_clock::time_point put_start_time,
    std::chrono::milliseconds lease_ttl);

/*
 * @brief MasterService is the main class for the master server.
 * Lock order: To avoid deadlocks, the following lock order should be followed:
 * 1. client_mutex_
 * 2. tenant_quota_policy_mutex_
 * 3. snapshot_mutex_
 * 4. metadata_shards_[shard_idx_].mutex
 * 5. tenant_quota_recompute_mutex_
 * 6. ShardedTenantQuotaTable internal mutex or segment_mutex_
 * 7. soft_pin_deadline_index_ mutex
 *
 * Strict tenant admission and policy mutation paths that need both
 * tenant_quota_policy_mutex_ and snapshot_mutex_ must acquire the tenant
 * policy mutex first, then snapshot_mutex_.
 * tenant_quota_recompute_mutex_ serializes the capacity snapshot and the
 * corresponding quota-table update. The segment mutex is released before
 * entering ShardedTenantQuotaTable, so these two locks are never nested.
 */
class MasterService {
    // Test friend class for snapshot/restore testing
    friend class test::MasterServiceSnapshotTestBase;
    friend class test::MasterServiceTest;
    friend class test::SnapshotChildProcessTest;
    friend class test::PromotionOnHitTest;
    friend class test::DynamicReplicationTest;
    friend class benchmarks::BatchEvictBench;
    friend class test::MasterServiceTenantQuotaTest;
    // The scenario DSL controls lease timestamps so eviction tests do not
    // depend on sleeps or the background eviction thread.
    friend class test::MasterScenario;
    // double-erase processing_keys UAF repro (2026-08-03 prod segfault)
    friend class test::MasterServiceProcessingKeyDoubleEraseTest;
    friend class test::LocalDiskUnmountInterleavingTest;
    friend class test::LocalDiskOwnershipSweepTest;
    friend class test::CrossHostReplicaTest;
    friend class test::MasterServiceEcTest;
    friend class test::EcBucketManagerTest;
    friend class test::ClientStateTest;
    friend class MasterSnapshotManager;    // Allow access to internal state for
                                           // snapshot
    friend class ha::MasterSnapshotCodec;  // Allow codec to access private
                                           // members
    friend class ha::MasterSnapshotCodecTest;  // codec round-trip unit test
    friend class test::MasterServiceHATest;
    friend class test::MasterServiceSimpleHATest;

   public:
    using NoFProbeFn =
        std::function<bool(const std::string&, uint32_t, std::string*)>;
    using DurableFinalizeCallback =
        std::function<void(const OpLogEntry& durable_entry)>;
    using BatchOpLogWriterFactory =
        std::function<std::unique_ptr<OrderedOpLogWriter>(
            OrderedOpLogWriterConfig, OrderedOpLogWriter::WriteBatchFn)>;

    MasterService();
    MasterService(const MasterServiceConfig& config);
    ~MasterService();

    void SetNoFProbeFnForTesting(NoFProbeFn fn);
    size_t GetMountedNoFSegmentCountForTesting();
    bool IsNoFSegmentMountedForTesting(const UUID& segment_id);
    std::optional<uint32_t> GetNoFHeartbeatFailureCountForTesting(
        const UUID& segment_id);
    [[nodiscard]] TieredStorageUsageSnapshot GetStorageUsageSnapshot() const;

    /**
     * @brief Simple HA WAL pull (leader side).
     *
     * Returns UNAVAILABLE_IN_CURRENT_STATUS when Simple HA is disabled or the
     * request carries a session id that does not belong to this WAL instance.
     * Gap / invalid-sequence / corrupt-slot conditions are reported in the
     * response status so the standby can re-checkpoint.
     */
    tl::expected<SimpleHAPullWalResponse, ErrorCode> PullWal(
        const std::string& session_id, uint64_t from_seq,
        uint32_t max_entries);

    /**
     * @brief Long-polling PullWal (design note 03, WAL pull).
     *
     * Answers through `reply`, exactly once. A pull that finds the standby
     * caught up with `wait_ms` > 0 is parked on the WAL and answered from
     * the next append (on the appending thread), from the leader tick once
     * `wait_ms` passed, or when the WAL stops serving; each answer redoes
     * the pull against the current WAL. Every other pull is answered before
     * this returns.
     */
    using SimpleHAPullWalReply =
        std::function<void(tl::expected<SimpleHAPullWalResponse, ErrorCode>)>;
    void PullWalAsync(const std::string& session_id, uint64_t from_seq,
                      uint32_t max_entries, uint32_t wait_ms,
                      SimpleHAPullWalReply reply);
    // Answers the parked pulls whose wait passed. Called by the leader tick.
    void ExpireSimpleHAPullWaiters();

    /**
     * @brief Simple HA checkpoint entry (leader side).
     *
     * base_seq is captured under the WAL ring lock; the segment snapshot is
     * taken afterwards. Only one checkpoint session is active at a time; a
     * busy response carries the current incarnation / checkpoint_id.
     */
    tl::expected<SimpleHABeginCheckpointResponse, ErrorCode> BeginCheckpoint();

    /**
     * @brief Simple HA checkpoint page.
     *
     * Invalid session / timeout maps to UNAVAILABLE_IN_CURRENT_STATUS so the
     * standby invalidates the session and re-Begins. Cursor errors are
     * reported in the response status.
     */
    tl::expected<SimpleHACheckpointChunkResponse, ErrorCode> CheckpointChunk(
        const SimpleHACheckpointChunkRequest& request);

    /**
     * @brief CheckpointChunk on a checkpoint serialize thread (design note
     * 03, checkpoint fetched concurrently).
     *
     * Queues the request and returns; `reply` is called exactly once, from a
     * serialize thread (or here when the service is shutting down). Requests
     * for different shards are serialized at the same time.
     */
    using SimpleHACheckpointChunkReply = std::function<void(
        tl::expected<SimpleHACheckpointChunkResponse, ErrorCode>)>;
    void CheckpointChunkAsync(SimpleHACheckpointChunkRequest request,
                              SimpleHACheckpointChunkReply reply);

    // -- Simple HA role wiring ------------------------------------------------
    // Promotion: restores the local checkpoint into serving metadata (with a
    // default read lease on every object) and creates the leader-side WAL and
    // checkpoint session. The serve gate must stay closed until this returns.
    bool StartSimpleHALeader(std::string incarnation);
    // Demotion (move-drain): closes the checkpoint session, stops the WAL
    // writer and moves the serving metadata into the local checkpoint. The
    // serve gate must already be closed. No-op when not serving. Process
    // shutdown passes move_drain=false: the records die with the process, and
    // draining would only delay releasing leadership to the peer. For the
    // same reason a shutdown leaves the WAL to be freed with the service
    // (simple_ha_shutdown_wal_).
    //
    // `release_leadership` (move-drain only) runs once this node can no
    // longer write: the WAL is gone and the serving state is frozen under the
    // locks the drain keeps. It releases the leader key there, so the peer
    // campaigns while this node drains (54.7M objects took 60 s on 11-22)
    // instead of after. Meanwhile GetSimpleHAState answers the drained state
    // without waiting for the drain (simple_ha_demotion_state_), so the
    // peer's probe decides as if the drain were done. The WAL ring is freed
    // after the locks, before this returns.
    void StopSimpleHALeader(
        bool move_drain = true,
        const std::function<void()>& release_leadership = {});

    // Probe response. On a leader this reports the serving WAL/metadata; on a
    // standby it reports the local checkpoint; during a move-drain it reports
    // what the drain will leave in the local checkpoint.
    tl::expected<SimpleHAGetStateResponse, ErrorCode> GetSimpleHAState() const;
    // Runs `hook` during the next move-drain demotions, after the leader key
    // was released and before the serving state is drained, on the demoting
    // thread with the drain's locks held. Set it before the demotion.
    void SetSimpleHABeforeMoveDrainForTesting(std::function<void()> hook) {
        simple_ha_before_move_drain_for_testing_ = std::move(hook);
    }

    // Standby local checkpoint used by the sync controller.
    std::shared_ptr<ha::simple_ha::LocalCheckpoint>
    GetSimpleHALocalCheckpoint() const { return simple_ha_local_checkpoint_; }

    // The standby's resident worker pool (null without Simple HA): the sync
    // controller's checkpoint pulls, merges and cleanup run on it.
    ha::simple_ha::SimpleHACheckpointServePool* GetSimpleHAStandbyPool() const {
        return simple_ha_standby_pool_.get();
    }
    ha::simple_ha::SimpleHACheckpointServePool* GetSimpleHASegmentPool() const {
        return simple_ha_segment_pool_.get();
    }

    // Write/read gate used by the M4 role controller. When Simple HA is
    // enabled, all serving RPCs are rejected unless the gate returns true
    // (leader && ready && before serve_until).
    using SimpleHAServeGate = std::function<bool()>;
    void SetSimpleHAServeGate(SimpleHAServeGate gate);
    // True when no gate is set (Simple HA disabled) or the gate allows
    // serving.
    bool SimpleHAServeAllowed() const;
    // Publishes the leader's WAL window to SimpleHAMetrics (zero when this
    // node has no leader WAL).
    void PublishSimpleHAWalMetrics() const;
    // True once a peer standby has completed checkpoint sync and caught up on
    // this leader incarnation's WAL (excluding BaseStillAvailable probes).
    bool SimpleHAPeerCaughtUp() const;
    bool IsTenantQuotaEnabled() const;
    std::vector<TenantQuotaSnapshot> ListTenantQuotaSnapshots() const;
    std::optional<TenantQuotaSnapshot> GetTenantQuotaSnapshot(
        const TenantId& tenant_id) const;
    tl::expected<TenantQuotaSnapshot, ErrorCode> UpsertTenantQuotaPolicy(
        const TenantId& tenant_id, uint64_t requested_quota_bytes);
    tl::expected<std::optional<TenantQuotaSnapshot>, ErrorCode>
    DeleteTenantQuotaPolicy(const TenantId& tenant_id);
    uint64_t GetTenantQuotaAllocatableCapacityBytes();

    ErrorCode SetBatchOpLogBackendForTesting(
        std::shared_ptr<HaKvBackend> backend);
    void SetBatchOpLogWriterFactoryForTesting(BatchOpLogWriterFactory factory);

    /**
     * @brief Test-only wrapper around BatchEvict / NoFBatchEvict so that
     *        unit tests can drive a single eviction cycle synchronously
     *        without standing up the periodic eviction thread.
     */
    // Drops the mem1_ssd2 second memory replicas due by now, as the
    // eviction thread does every kEvictionThreadSleepMs; those taken from
    // the queue. With `ahead`, as if it were that much later: only for a
    // queue none of whose replicas is leased or pinned (one waiting again
    // would be due after those queued next).
    size_t RunSecondMemoryDropsForTesting(
        std::chrono::milliseconds ahead = std::chrono::milliseconds(0)) {
        return RunSecondMemoryDrops(std::chrono::steady_clock::now() + ahead,
                                    std::chrono::system_clock::now() + ahead);
    }
    size_t SecondMemoryDropsQueuedForTesting() {
        std::lock_guard<std::mutex> lock(second_memory_drops_mutex_);
        return second_memory_drops_.size();
    }

    void RunBatchEvictForTesting(double evict_ratio_target,
                                 double evict_ratio_lowerbound);
    // Keeps the eviction thread off memory eviction. False if its loop in
    // flight does not end within `timeout`.
    bool PauseMemoryEvictionAndRingForTesting(
        std::chrono::milliseconds timeout) {
        return PauseMemoryEvictionForTesting(timeout);
    }
    void RunNoFBatchEvictForTesting(double evict_ratio_target,
                                    double evict_ratio_lowerbound);
    void RunDfsEvictionForTesting();
    // Holds snapshot_mutex_ shared for as long as the returned lock lives, as
    // a checkpoint being served keeps it held (tests).
    std::shared_lock<std::shared_mutex> HoldSnapshotSharedForTesting() const {
        return std::shared_lock<std::shared_mutex>(snapshot_mutex_);
    }

    // The memory indexes of the tenants' object maps (ObjectMap), checked
    // against the maps shard by shard under the shard locks (tests):
    // entries in the indexes, and objects holding a memory replica.
    struct MemoryIndexCensus {
        long entries{0};
        long holders{0};
    };
    // nullopt if an index is not what its map says (ObjectMap::
    // MemoryIndexConsistent).
    std::optional<MemoryIndexCensus> CheckMemoryIndexesForTesting() const;
    // The keys of the memory list (or the pending list) of the ObjectMap
    // holding `key`, head first; nullopt if there is no such key.
    std::optional<std::vector<std::string>> MemoryListKeysForTesting(
        const std::string& key, const TenantId& tenant_id,
        bool pending = false) const;
    // Sets `key`'s read lease, as a read at another time would have left
    // it. False if there is no such key.
    bool SetReadLeaseForTesting(const std::string& key,
                                const TenantId& tenant_id,
                                std::chrono::system_clock::time_point lease);
    struct MemoryLruTouches {
        uint64_t touches{0};
        uint64_t waits{0};
    };
    MemoryLruTouches MemoryLruTouchesForTesting() const {
        return {mem_lru_touches_.load(std::memory_order_relaxed),
                mem_lru_touch_waits_.load(std::memory_order_relaxed)};
    }

    /**
     * @brief Mount a memory segment for buffer allocation. This function is
     * idempotent.
     * @return ErrorCode::OK on success,
     *         ErrorCode::INVALID_PARAMS on invalid parameters,
     *         ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS if the segment cannot
     *         be mounted temporarily,
     *         ErrorCode::INTERNAL_ERROR on internal errors.
     */
    auto MountSegment(const Segment& segment, const UUID& client_id)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Mount a NoF SSD segment for buffer allocation. This function is
     * idempotent.
     * @return ErrorCode::OK on success,
     *         ErrorCode::INVALID_PARAMS on invalid parameters,
     *         ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS if the segment cannot
     *         be mounted temporarily,
     *         ErrorCode::INTERNAL_ERROR on internal errors.
     */
    auto MountNoFSegment(const NoFSegment& segment, const UUID& client_id)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Re-mount segments, invoked when the client is the first time to
     * connect to the master or the client Ping TTL is expired and need
     * to remount. This function is idempotent. Client should retry if the
     * return code is not ErrorCode::OK.
     * @return ErrorCode::OK means either all segments are remounted
     * successfully or the fail is not solvable by a new remount request.
     *         ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS if the segment cannot
     *         be mounted temporarily.
     *         ErrorCode::INTERNAL_ERROR if something temporary error happens.
     */
    auto ReMountSegment(const std::vector<Segment>& segments,
                        const UUID& client_id) -> tl::expected<void, ErrorCode>;

    /**
     * @brief Re-mount NoF SSD segments, invoked when the client is the first
     * time to connect to the master or the client Ping TTL is expired and need
     * to remount. This function is idempotent. Client should retry if the
     * return code is not ErrorCode::OK.
     * @return ErrorCode::OK means either all segments are remounted
     * successfully or the fail is not solvable by a new remount request.
     *         ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS if the segment cannot
     *         be mounted temporarily.
     *         ErrorCode::INTERNAL_ERROR if something temporary error happens.
     */
    auto ReMountNoFSegment(const std::vector<NoFSegment>& segments,
                           const UUID& client_id)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Unmount a memory segment. This function is idempotent.
     * @return ErrorCode::OK on success,
     *         ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS if the segment is
     *         currently unmounting.
     */
    auto UnmountSegment(const UUID& segment_id, const UUID& client_id)
        -> tl::expected<void, ErrorCode>;

    auto GracefulUnmountSegment(const UUID& segment_id, const UUID& client_id,
                                uint64_t grace_period_ms)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Unmount a NoF ssd segment. This function is idempotent.
     * @return ErrorCode::OK on success,
     *         ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS if the segment is
     *         currently unmounting.
     */
    auto UnmountNoFSegment(const UUID& segment_id, const UUID& client_id)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Check if an object exists
     * @return ErrorCode::OK if exists, otherwise return other ErrorCode
     */
    auto ExistKey(const std::string& key, const TenantId& tenant_id)
        -> tl::expected<bool, ErrorCode>;

    std::vector<tl::expected<bool, ErrorCode>> BatchExistKey(
        const std::vector<std::string>& keys, const TenantId& tenant_id);

    // The leader term a queued BatchExistKey is accepted under: the Simple HA
    // leader WAL, empty without Simple HA. CaptureBatchExistTerm returns
    // UNAVAILABLE_IN_CURRENT_STATUS while not serving. The overload taking a
    // term answers every key UNAVAILABLE_IN_CURRENT_STATUS once that term
    // has ended, or if `stop` becomes true, before or during the lookup.
    using BatchExistTerm = std::weak_ptr<ha::simple_ha::SimpleHAWal>;
    tl::expected<BatchExistTerm, ErrorCode> CaptureBatchExistTerm() const;
    std::vector<tl::expected<bool, ErrorCode>> BatchExistKey(
        const std::vector<std::string>& keys, const TenantId& tenant_id,
        const BatchExistTerm& term, const std::atomic<bool>* stop = nullptr);

    /**
     * @brief Fetch all keys for a single tenant.
     * @return ErrorCode::OK if exists
     */
    auto GetAllKeys(const TenantId& tenant_id)
        -> tl::expected<std::vector<std::string>, ErrorCode>;

    /**
     * @brief Fetch all segments, each node has a unique real client with fixed
     * segment name : segment name, preferred format : {ip}:{port}, bad format :
     * localhost:{port}
     * @return ErrorCode::OK if exists
     */
    auto GetAllSegments() -> tl::expected<std::vector<std::string>, ErrorCode>;

    /**
     * @brief Fetch all mounted NoF segments.
     * @return std::vector<MountedNoFSegmentSnapshot> on success, error code
     * otherwise.
     */
    auto GetAllNoFSegments()
        -> tl::expected<std::vector<NoFSegment>, ErrorCode>;

    /**
     * @brief Query mounted NoF segments by segment name and return their
     * segment ids together with owner client ids.
     * @param segment_name Mounted NoF segment name.
     * @return Matching segment owner info list on success, error code
     * otherwise.
     */
    auto GetNoFSegmentsByName(const std::string& segment_name)
        -> tl::expected<std::vector<NoFSegmentOwnerInfo>, ErrorCode>;

    /**
     * @brief Detailed information about a single segment.
     * Keeps original types so callers can use values directly without
     * needing to parse strings back to uuid/address/enum.
     */
    struct SegmentDetailInfo {
        std::string segment_name;
        UUID segment_id{0, 0};
        UUID client_id{0, 0};
        uintptr_t base_address{0};
        uint64_t size_bytes{0};
        std::string te_endpoint;
        std::string protocol;
        SegmentStatus status{SegmentStatus::UNDEFINED};
        uint64_t allocator_used_bytes{0};
        uint64_t allocator_capacity_bytes{0};
    };

    /**
     * @brief Get detailed information of all segments, including the
     * relationships between segment_id, client_id, segment_name, status,
     * allocator used/capacity, etc.
     * @return A vector of SegmentDetailInfo on success, error code otherwise.
     */
    auto GetSegmentsDetail()
        -> tl::expected<std::vector<SegmentDetailInfo>, ErrorCode>;

    /**
     * @brief Query a segment's capacity and used size in bytes.
     * Conductor should use these information to schedule new requests.
     * @return ErrorCode::OK if exists
     */
    auto QuerySegments(const std::string& segment)
        -> tl::expected<std::pair<size_t, size_t>, ErrorCode>;

    /**
     * @brief Query IP addresses for a given client ID.
     * @param client_id The UUID of the client to query.
     * @return An expected object containing a vector of IP addresses on success
     * (empty vector if client has no IPs), or ErrorCode::CLIENT_NOT_FOUND if
     * the client doesn't exist, or another ErrorCode on other failures.
     */
    auto QueryIp(const UUID& client_id)
        -> tl::expected<std::vector<std::string>, ErrorCode>;

    /**
     * @brief Batch query IP addresses for multiple client IDs.
     * @param client_ids Vector of client UUIDs to query.
     * @return An expected object containing a map from client_id to their IP
     * address lists on success, or an ErrorCode on failure. Non-existent
     * clients are omitted from the result map. Clients that exist but have no
     * IPs are included with empty vectors.
     */
    auto BatchQueryIp(const std::vector<UUID>& client_ids) -> tl::expected<
        std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
        ErrorCode>;

    bool KvEventsEnabled() const;
    KvEventPublisher::Stats GetKvEventStats() const;

    /**
     * @brief Batch clear KV cache replicas for specified object keys.
     * @param object_keys Vector of object key strings to clear.
     * @param client_id The UUID of the client that owns the object keys.
     * @param segment_name The name of the segment (storage device) to clear
     * from. If empty, clears replicas from all segments for the given
     * client_id.
     * @return An expected object containing a vector of successfully cleared
     * keys on success, or an ErrorCode on failure. Only successfully
     * cleared keys are included in the result.
     */
    // Existing key-only overload (signature unchanged): kept for legacy
    // callers; delegates with "default".
    auto BatchReplicaClear(const std::vector<std::string>& object_keys,
                           const UUID& client_id,
                           const std::string& segment_name)
        -> tl::expected<std::vector<std::string>, ErrorCode>;

    // New: tenant-aware overload
    auto BatchReplicaClear(const std::vector<std::string>& object_keys,
                           const UUID& client_id,
                           const std::string& segment_name,
                           const std::string& tenant_id)
        -> tl::expected<std::vector<std::string>, ErrorCode>;

    /**
     * @brief Retrieves replica lists for object keys that match a regex
     * pattern.
     * @param str The regular expression string to match against object keys.
     * @return An expected object containing a map from object keys to their
     * replica descriptors on success, or an ErrorCode on failure.
     */
    auto GetReplicaListByRegex(const std::string& regex_pattern,
                               const TenantId& tenant_id)
        -> tl::expected<
            std::unordered_map<std::string, std::vector<Replica::Descriptor>>,
            ErrorCode>;

    /**
     * @brief Get list of replicas for an object
     * @param[out] replica_list Vector to store replica information
     * @return ErrorCode::OK on success, ErrorCode::REPLICA_IS_NOT_READY if not
     * ready
     */
    auto GetReplicaList(const std::string& key, const TenantId& tenant_id)
        -> tl::expected<GetReplicaListResponse, ErrorCode>;

    /**
     * @brief Read-only single-key replica list query for admin use.
     * Unlike GetReplicaList, this does not grant leases, trigger
     * promotion, or update cache-hit metrics.
     */
    auto GetReplicaListForAdmin(const std::string& key,
                                const TenantId& tenant_id)
        -> tl::expected<GetReplicaListResponse, ErrorCode>;

    /**
     * @brief Get replica lists for a batch of objects.
     */
    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
    BatchGetReplicaList(const std::vector<std::string>& keys,
                        const TenantId& tenant_id);

    /**
     * @brief BatchGetReplicaList with the locations of the LOCAL_DISK
     * replicas' values (docs/source/design/store/mooncake-2.0/
     * erasure-coding.md 5.1).
     *
     * `replicas` is what BatchGetReplicaList answers, through the same
     * lookup with all of its effects (read leases, promotion, metrics,
     * order by heartbeat; R5). Under mem1_ssd_ecN, `locations` holds for
     * each key one location per replica, in the order of its replicas; a
     * key none of whose replicas has a known location gets none. A
     * location whose bucket is in a live stripe has its index in
     * `stripes`: the k data members in their order, then the parity, each
     * with its real client's RPC address in `peers` (15.4 D0); each stripe
     * and peer once a call. None while the bucket manager resyncs (4.3).
     * In the other modes all three are empty.
     */
    BatchGetReplicaListEcResponse BatchGetReplicaListEc(
        const std::vector<std::string>& keys, const TenantId& tenant_id);

    // cross_host_replica_mode is mem1_ssd_ecN, and was not turned off at
    // construction (cxl, no offload, offload_on_evict, enable_oplog).
    bool IsEcMode() const {
        return cross_host_replica_mode_ == CrossHostReplicaMode::MEM1_SSD_EC;
    }

    // Puts of one memory replica get a second one on another host:
    // mem2_ssd2 or mem1_ssd2 (mem1_ssd2 may run as mem2_ssd2).
    bool IsDualReplicaMode() const {
        return cross_host_replica_mode_ == CrossHostReplicaMode::MEM2_SSD2 ||
               cross_host_replica_mode_ == CrossHostReplicaMode::MEM1_SSD2;
    }

    /**
     * @brief EcHeartbeat (erasure-coding.md 3.1.1, 15.7): a client's bucket
     * events, task results and, paged, full reports for the EC bucket
     * manager; answered with its tasks.
     *
     * Not mem1_ssd_ecN: enabled=false, nothing else (section 13). Under it,
     * the bucket manager's answer (EcBucketManager::Heartbeat):
     * UNAVAILABLE_IN_CURRENT_STATUS when its queue cannot take the call
     * whole. A Simple HA node that does not serve answers
     * UNAVAILABLE_IN_CURRENT_STATUS, as to any call.
     */
    tl::expected<EcHeartbeatResponse, ErrorCode> EcHeartbeat(
        const EcHeartbeatRequest& request);

    /**
     * @brief EcStripeIdle (R17): how long ago (ms) a member of each stripe
     * was last read, at minute resolution; kEcStripeInvalid for no stripe
     * (ended, never formed, or not encoded yet), and for every stripe
     * without mem1_ssd_ecN. A stripe reported after a start and still being
     * checked (4.3) answers too: its parity may still be needed.
     */
    tl::expected<std::vector<int64_t>, ErrorCode> EcStripeIdle(
        const std::vector<EcStripeId>& stripes);

    /**
     * @brief ReplaceLocalDisk (erasure-coding.md 7.3, 15.5 G7, 15.8): a
     * rebuild's P makes the keys of the rebuilt member's bucket its
     * LOCAL_DISK replicas, where it wrote them; one result per item.
     *
     * kReplaceReplaced: the key's replica in that bucket of from_client_id
     * is P's now (owner, endpoint, location; the disk usage moves);
     * kReplaceAlreadyOnCaller: P had one of the key, or this rebuild made it
     * P's before (a call again), its location the new one; kReplaceGone:
     * neither (deleted, written again), and a replica of P's of the key goes
     * too: the rebuild's put overwrote it on P, which deletes the key. Each
     * change has its Simple HA post-image. INVALID_PARAMS for a call of no
     * rebuild the bucket manager gave (another epoch, P or member);
     * UNAVAILABLE_IN_CURRENT_MODE without mem1_ssd_ecN. O(1) a key.
     */
    tl::expected<std::vector<uint8_t>, ErrorCode> ReplaceLocalDisk(
        const ReplaceLocalDiskRequest& request, const TenantId& tenant_id);

    // Expired clients (tests): whether `client_id` is one.
    bool IsExpiredForTesting(const UUID& client_id) const;

    // The running EC bucket manager (null without one: not mem1_ssd_ecN, or
    // a Simple HA standby). Tests.
    std::shared_ptr<EcBucketManager> EcBucketManagerForTesting() const {
        return LoadEcBucketManager();
    }
    // Replaces the running bucket manager (if any) by one with the options
    // MasterService gives, changed by `adjust` (clocks, timeouts). Tests.
    void RestartEcBucketManagerForTesting(
        const std::function<void(EcBucketManager::Options&)>& adjust);

    /**
     * @brief Read-only batch replica list query for admin use.
     * Unlike BatchGetReplicaList, this does not grant leases, trigger
     * promotion, or update cache-hit metrics.
     */
    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
    BatchGetReplicaListForAdmin(const std::vector<std::string>& keys,
                                const TenantId& tenant_id);

    /**
     * @brief Start a put operation for an object
     * @param[out] replica_list Vector to store replica information for the
     * slice
     * @return ErrorCode::OK on success, ErrorCode::OBJECT_NOT_FOUND if exists,
     *         ErrorCode::NO_AVAILABLE_HANDLE if allocation fails,
     *         ErrorCode::INVALID_PARAMS if slice size is invalid
     */
    auto PutStart(const UUID& client_id, const std::string& key,
                  const TenantId& tenant_id, const uint64_t slice_length,
                  const ReplicateConfig& config)
        -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode>;

    /**
     * @brief Complete a put operation, replica_type indicates the type of
     * replica to complete (memory or disk)
     * @return ErrorCode::OK on success, ErrorCode::OBJECT_NOT_FOUND if not
     * found, ErrorCode::INVALID_WRITE if replica status is invalid
     */
    auto PutEnd(const UUID& client_id, const ObjectMeta& object_meta,
                const TenantId& tenant_id, ReplicaType replica_type)
        -> tl::expected<void, ErrorCode>;

    auto PutEnd(const UUID& client_id, const std::string& key,
                const TenantId& tenant_id, ReplicaType replica_type)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Adds a replica instance associated with the given client and key.
     */
    auto AddReplica(const UUID& client_id, const std::string& key,
                    const TenantId& tenant_id, Replica& replica,
                    size_t object_size = 0) -> tl::expected<bool, ErrorCode>;

    /**
     * @brief Revoke a put operation, replica_type indicates the type of
     * replica to revoke (memory or disk)
     * @return ErrorCode::OK on success, ErrorCode::OBJECT_NOT_FOUND if not
     * found, ErrorCode::INVALID_WRITE if replica status is invalid
     */
    auto PutRevoke(const UUID& client_id, const std::string& key,
                   const TenantId& tenant_id, ReplicaType replica_type)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Complete a batch of put operations
     * @return ErrorCode::OK on success, ErrorCode::OBJECT_NOT_FOUND if not
     * found, ErrorCode::INVALID_WRITE if replica status is invalid
     */
    std::vector<tl::expected<void, ErrorCode>> BatchPutEnd(
        const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
        const TenantId& tenant_id, ReplicaType replica_type = ReplicaType::ALL);

    /**
     * @brief Revoke a batch of put operations
     * @return ErrorCode::OK on success, ErrorCode::OBJECT_NOT_FOUND if not
     * found, ErrorCode::INVALID_WRITE if replica status is invalid
     */
    std::vector<tl::expected<void, ErrorCode>> BatchPutRevoke(
        const UUID& client_id, const std::vector<std::string>& keys,
        const TenantId& tenant_id, ReplicaType replica_type = ReplicaType::ALL);

    /**
     * @brief Start an upsert operation. If the key does not exist, behaves
     * like PutStart. If the key exists with the same size, performs in-place
     * update (reuses existing buffers). If the key exists with a different
     * size, deletes old replicas and allocates new ones.
     * @return Replica descriptors on success, or error code on failure.
     * Possible errors: OBJECT_HAS_REPLICATION_TASK (Copy/Move/Offload in
     * progress), OBJECT_REPLICA_BUSY (replicas have non-zero refcnt).
     */
    auto UpsertStart(const UUID& client_id, const std::string& key,
                     const TenantId& tenant_id, const uint64_t slice_length,
                     const ReplicateConfig& config)
        -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode>;

    /**
     * @brief Complete an upsert operation. Delegates to PutEnd.
     */
    auto UpsertEnd(const UUID& client_id, const ObjectMeta& object_meta,
                   const TenantId& tenant_id, ReplicaType replica_type)
        -> tl::expected<void, ErrorCode>;

    auto UpsertEnd(const UUID& client_id, const std::string& key,
                   const TenantId& tenant_id, ReplicaType replica_type)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Revoke an upsert operation. Delegates to PutRevoke.
     */
    auto UpsertRevoke(const UUID& client_id, const std::string& key,
                      const TenantId& tenant_id, ReplicaType replica_type)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Start a batch of upsert operations.
     */
    std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
    BatchUpsertStart(const UUID& client_id,
                     const std::vector<std::string>& keys,
                     const TenantId& tenant_id,
                     const std::vector<uint64_t>& slice_lengths,
                     const ReplicateConfig& config);

    /**
     * @brief Complete a batch of upsert operations. Delegates to BatchPutEnd.
     */
    std::vector<tl::expected<void, ErrorCode>> BatchUpsertEnd(
        const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
        const TenantId& tenant_id);

    /**
     * @brief Revoke a batch of upsert operations. Delegates to BatchPutRevoke.
     */
    std::vector<tl::expected<void, ErrorCode>> BatchUpsertRevoke(
        const UUID& client_id, const std::vector<std::string>& keys,
        const TenantId& tenant_id);

    /**
     * @brief Evict a disk replica for a key (triggered by client-side disk
     * eviction).
     * @param client_id The client performing the eviction
     * @param key The object key whose disk replica was evicted
     * @param replica_type DISK or LOCAL_DISK
     * @return ErrorCode::OK on success, OBJECT_NOT_FOUND if key missing
     */
    auto EvictDiskReplica(const UUID& client_id, const std::string& key,
                          const TenantId& tenant_id, ReplicaType replica_type)
        -> tl::expected<void, ErrorCode>;

    using DiskEvictReply =
        std::function<void(std::vector<tl::expected<void, ErrorCode>>)>;
    using OffloadNotifyReply =
        std::function<void(tl::expected<void, ErrorCode>)>;

    /**
     * @brief Batch evict disk replicas for multiple keys.
     *
     * A request that carries its keys (see KeyedRequest): processed on the
     * eviction thread and answered once processed, so the RPC I/O thread
     * only deserializes and queues it. A watermark eviction sends up to
     * about 500 K keys; removing them in the RPC handler held a master I/O
     * thread for seconds to tens of seconds. `reply` gets one result per
     * key: OK once removed, OBJECT_NOT_FOUND for a key the master does not
     * hold or that holds no replica of the caller, the error otherwise;
     * every key gets UNAVAILABLE_IN_CURRENT_STATUS when the request is not
     * processed (not serving, not started within its deadline, its leader
     * term ended) and INVALID_PARAMS for a replica type other than DISK or
     * LOCAL_DISK. `reply` may run on the calling thread.
     * @param client_id The client performing the eviction
     * @param keys The object keys whose disk replicas were evicted
     * @param replica_type DISK or LOCAL_DISK
     */
    void BatchEvictDiskReplicaAsync(const UUID& client_id,
                                    std::vector<std::string> keys,
                                    const TenantId& tenant_id,
                                    ReplicaType replica_type,
                                    DiskEvictReply reply);
    // BatchEvictDiskReplicaAsync, waiting for the reply (tests, in-process
    // callers). On the eviction thread it processes the request itself.
    std::vector<tl::expected<void, ErrorCode>> BatchEvictDiskReplica(
        const UUID& client_id, const std::vector<std::string>& keys,
        const TenantId& tenant_id, ReplicaType replica_type);

    using DiskEvictIfIdleReply = std::function<void(BatchEvictIfIdleResponse)>;
    /**
     * @brief BatchEvictDiskReplicaAsync of the groups none of whose keys
     * was accessed within `min_idle_ms`; the other groups are kept whole.
     *
     * `keys` come in groups of `group_sizes` (in order): a client's unit of
     * eviction, such as a bucket file, which it removes whole or keeps
     * whole. A key's idle time is from its last access, as
     * MemoryEvictionIdle counts it (a read of any tier renews the lease):
     * looked up read-only, here, without renewing it. A key the master does
     * not have, one holding no LOCAL_DISK replica of `client_id`, or one
     * whose lease is not known (restored from HA state) is taken as idle
     * for ever: it keeps no group. A group whose least idle key has been
     * idle less than `min_idle_ms` (0: none) was accessed more recently
     * than the client could see; with evict_disk_if_idle it is kept: none
     * of its replicas removed, nothing written, and the reply says how long
     * that key had been idle (times on the master's clock only, so the
     * client never compares clocks). Without it such a group is evicted all
     * the same, and counted (master_disk_evict_if_idle_groups_total,
     * would_keep). The groups evicted go to BatchEvictDiskReplicaAsync, and
     * their keys' results are its. Only LOCAL_DISK; group sizes that do not add
     * up to the keys: INVALID_PARAMS for every key. No keys: an empty reply,
     * whatever the state (a client probes the call with it).
     */
    void BatchEvictDiskReplicaIfIdleAsync(const UUID& client_id,
                                          std::vector<std::string> keys,
                                          std::vector<uint32_t> group_sizes,
                                          uint64_t min_idle_ms,
                                          const TenantId& tenant_id,
                                          ReplicaType replica_type,
                                          DiskEvictIfIdleReply reply);
    // The same, waiting for the reply (tests).
    BatchEvictIfIdleResponse BatchEvictDiskReplicaIfIdle(
        const UUID& client_id, const std::vector<std::string>& keys,
        const std::vector<uint32_t>& group_sizes, uint64_t min_idle_ms,
        const TenantId& tenant_id, ReplicaType replica_type);

    /**
     * @brief Start a copy operation
     *
     * This will allocate replica buffers to copy to.
     *
     * @param client_id the client that submit the CopyStart request
     * @param key key of the object
     * @param src_segment source segment name of the replica to copy from
     * @param tgt_segments target segment names of the replicas to copy to
     *
     * @return allocated replicas on success, or ErrorCode indicating the
     * failure reason
     */
    tl::expected<CopyStartResponse, ErrorCode> CopyStart(
        const UUID& client_id, const std::string& key,
        const TenantId& tenant_id, const std::string& src_segment,
        const std::vector<std::string>& tgt_segments,
        const UUID& dynamic_replication_lease_id = UUID{},
        uint64_t dynamic_replication_version_epoch = 0);

    tl::expected<void, ErrorCode> CopyEnd(
        const UUID& client_id, const std::string& key,
        const TenantId& tenant_id,
        const UUID& dynamic_replication_lease_id = UUID{},
        uint64_t dynamic_replication_version_epoch = 0);

    tl::expected<void, ErrorCode> CopyRevoke(
        const UUID& client_id, const std::string& key,
        const TenantId& tenant_id,
        const UUID& dynamic_replication_lease_id = UUID{},
        uint64_t dynamic_replication_version_epoch = 0);

    /**
     * @brief Start a move operation
     *
     * This will allocate replica buffer to move to
     *
     * @param client_id the client that submit the MoveStart request
     * @param key key of the object
     * @param src_segment source segment name of the replica to move from
     * @param tgt_segment target segment name of the replica to move to
     *
     * @return allocated replica on success, or ErrorCode indicating the
     * failure reason
     */
    tl::expected<MoveStartResponse, ErrorCode> MoveStart(
        const UUID& client_id, const std::string& key,
        const TenantId& tenant_id, const std::string& src_segment,
        const std::string& tgt_segment);

    tl::expected<void, ErrorCode> MoveEnd(const UUID& client_id,
                                          const std::string& key,
                                          const TenantId& tenant_id);

    tl::expected<void, ErrorCode> MoveRevoke(const UUID& client_id,
                                             const std::string& key,
                                             const TenantId& tenant_id);

    /**
     * @brief Remove an object and its replicas
     * @param key The key to remove.
     * @param force If true, skip lease and replication task checks.
     * @return ErrorCode::OK on success, ErrorCode::OBJECT_NOT_FOUND if not
     * found
     */
    auto Remove(const std::string& key, const TenantId& tenant_id,
                bool force = false) -> tl::expected<void, ErrorCode>;

    /**
     * @brief Removes objects from the master whose keys match a regex pattern.
     * @param str The regular expression string to match against object keys.
     * @param force If true, skip lease and replication task checks.
     * @return An expected object containing the number of removed objects on
     * success, or an ErrorCode on failure.
     */
    auto RemoveByRegex(const std::string& str, const TenantId& tenant_id,
                       bool force = false) -> tl::expected<long, ErrorCode>;

    /**
     * @brief Remove all objects and their replicas across all tenants.
     * @param force If true, skip lease and replication task checks.
     * @return return the number of objects removed
     */
    long RemoveAll(bool force = false);

    /**
     * @brief Remove all objects and their replicas for a single tenant.
     * @param tenant_id The tenant whose objects should be removed.
     * @param force If true, skip lease and replication task checks.
     * @return return the number of objects removed
     */
    long RemoveAll(const TenantId& tenant_id, bool force = false);

    /**
     * @brief Batch remove objects and their replicas
     * @param keys The list of keys to remove.
     * @param force If true, skip lease and replication task checks.
     * @return Vector of expected results for each key.
     */
    auto BatchRemove(const std::vector<std::string>& keys,
                     const TenantId& tenant_id, bool force = false)
        -> std::vector<tl::expected<void, ErrorCode>>;

    /**
     * @brief Get the count of keys
     * @return The count of keys
     */
    size_t GetKeyCount() const;

    /**
     * @brief Heartbeat from client
     * @param client_id The uuid of the client
     * @return PingResponse containing view version and client status
     * @return ErrorCode::OK on success, ErrorCode::INTERNAL_ERROR if the client
     *         ping queue is full
     */
    auto Ping(const UUID& client_id) -> tl::expected<PingResponse, ErrorCode>;

    /**
     * @brief Get the master service cluster ID to use as subdirectory name
     * @return ErrorCode::OK on success, ErrorCode::INTERNAL_ERROR if cluster ID
     * is not set
     */
    tl::expected<std::string, ErrorCode> GetFsdir() const;

    /**
     * @brief Get storage backend configuration including eviction settings
     * @return GetStorageConfigResponse containing fsdir, enable_disk_eviction,
     * and quota_bytes
     */
    tl::expected<GetStorageConfigResponse, ErrorCode> GetStorageConfig() const;

    /**
     * @brief Mounts a file storage segment into the master.
     * @param enable_offloading If true, enables offloading (write-to-file).
     */
    auto MountLocalDiskSegment(const UUID& client_id, bool enable_offloading)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Deregisters a client's file storage segment from the master. This
     * function is idempotent.
     *
     * Drops the client's LOCAL_DISK registration and then its LOCAL_DISK
     * replicas -- the outcome the client-expiry branch of ClientMonitorFunc
     * reaches after one client_ttl. Exposing it as an operation lets a store
     * that is shutting down deregister while it can still serve, instead of
     * leaving the master advertising it as an owner until the TTL elapses.
     * Object metadata whose last replica was on that disk is erased, exactly
     * as on expiry; a store that comes back re-adopts its files through the
     * MountLocalDiskSegment/NotifyOffloadSuccess path, which recreates them.
     *
     * The replica sweep targets exactly this owner (see
     * ClearLocalDiskHandlesOwnedBy), and the deregistration runs under the
     * exclusive snapshot_mutex_ so no registration admitted against the old
     * one can land after the sweep: NotifyOffloadSuccess checks the
     * registration and writes the replica inside one shared-lock section,
     * which therefore falls entirely before the deregistration (registered,
     * then swept) or entirely after (refused with SEGMENT_NOT_FOUND).
     */
    auto UnmountLocalDiskSegment(const UUID& client_id)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Heartbeat call to collect object-level statistics and retrieve the
     * set of non-offloaded objects.
     * @param enable_offloading Indicates whether offloading is enabled for this
     * segment.
     */
    auto OffloadObjectHeartbeat(const UUID& client_id, bool enable_offloading)
        -> tl::expected<std::vector<OffloadTaskItem>, ErrorCode>;

    /**
     * @brief Client polls whether master has requested a full SSD clear
     * (triggered by RemoveAll). Atomically checks and clears the flag.
     * @param client_id The client polling for the remove-all signal
     * @return true if client should clear all SSD files, false otherwise
     */
    auto PollRemoveAll(const UUID& client_id) -> tl::expected<bool, ErrorCode>;

    auto ReportSsdCapacity(const UUID& client_id,
                           int64_t ssd_total_capacity_bytes)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Notifies the master that offloading of specified objects has
     * succeeded, or registers the objects a rescan found on the client's
     * disk.
     *
     * A request that carries its keys (see KeyedRequest): processed on the
     * eviction thread and answered once processed. A rescan registers 20 K
     * keys per call; registering them in the RPC handler held a master I/O
     * thread for the whole batch. `reply` gets UNAVAILABLE_IN_CURRENT_STATUS
     * when the request is not processed (not serving, not started within
     * its deadline, its leader term ended); the client rolls back and
     * retries. `reply` may run on the calling thread.
     * @param tasks        A list of tenant-scoped objects that were
     * successfully offloaded.
     * @param metadatas    The corresponding metadata for each offloaded object,
     * including size, storage location, etc.
     */
    void NotifyOffloadSuccessAsync(const UUID& client_id,
                                   std::vector<OffloadTaskItem> tasks,
                                   std::vector<StorageObjectMetadata> metadatas,
                                   OffloadNotifyReply reply);
    // NotifyOffloadSuccessAsync, waiting for the reply (tests, in-process
    // callers). On the eviction thread it processes the request itself.
    auto NotifyOffloadSuccess(
        const UUID& client_id, const std::vector<OffloadTaskItem>& tasks,
        const std::vector<StorageObjectMetadata>& metadatas)
        -> tl::expected<void, ErrorCode>;

    // Answers every queued request of the eviction thread
    // (NotifyOffloadSuccess, BatchEvictDiskReplica and the *Async calls below)
    // with UNAVAILABLE_IN_CURRENT_STATUS and refuses new ones until the next
    // promotion. A request holds its RPC connection: call it before the
    // client RPC listener stops (a Simple HA demotion).
    void RefuseKeyedRequests();

    // -- RPCs that would hold a master I/O thread, run on the eviction thread
    //
    // coro_rpc runs a synchronous handler on the I/O thread its connection is
    // bound to, and every other connection bound to that thread (pings
    // included) waits for it. These calls either wait for snapshot_mutex_
    // exclusively (ReMountSegment, GracefulUnmountSegment,
    // UnmountLocalDiskSegment: seconds while a checkpoint is served, as the
    // shared holders keep it busy) or walk the whole metadata table
    // (RemoveAll, RemoveByRegex, GetReplicaListByRegex: tens of seconds at
    // 1e8 keys). With background work on the eviction thread they are queued
    // there and answered once done; the I/O thread only receives them. The
    // table walks run one metadata shard per turn, as a large disk eviction
    // does, beside the other requests and the scans. Without background work
    // (etcd HA, snapshot, CXL) they run in the calling thread, as the
    // synchronous calls do.
    //
    // `reply` gets the result of the synchronous call, or
    // UNAVAILABLE_IN_CURRENT_STATUS when the request is not processed (not
    // serving, not started within its deadline, its leader term ended). It
    // may run on the calling thread.
    using VoidReply = std::function<void(tl::expected<void, ErrorCode>)>;
    using CountReply = std::function<void(tl::expected<long, ErrorCode>)>;
    using ReplicaListByRegexReply = std::function<void(
        tl::expected<
            std::unordered_map<std::string, std::vector<Replica::Descriptor>>,
            ErrorCode>)>;
    void ReMountSegmentAsync(std::vector<Segment> segments,
                             const UUID& client_id, VoidReply reply);
    void GracefulUnmountSegmentAsync(const UUID& segment_id,
                                     const UUID& client_id,
                                     uint64_t grace_period_ms, VoidReply reply);
    void UnmountLocalDiskSegmentAsync(const UUID& client_id, VoidReply reply);
    // INVALID_PARAMS for a pattern that does not compile, at once.
    void GetReplicaListByRegexAsync(const std::string& regex_pattern,
                                    const TenantId& tenant_id,
                                    ReplicaListByRegexReply reply);
    void RemoveByRegexAsync(const std::string& regex_pattern,
                            const TenantId& tenant_id, bool force,
                            CountReply reply);
    // RemoveAll across all tenants, or of `tenant_id` only. Unlike RemoveAll
    // it answers UNAVAILABLE_IN_CURRENT_STATUS rather than 0 when the node
    // is not serving.
    void RemoveAllAsync(bool force, CountReply reply);
    void RemoveAllAsync(const TenantId& tenant_id, bool force,
                        CountReply reply);

    /**
     * @brief Heartbeat-driven pull of pending promotion work for a client.
     * Returns tenant-scoped promotion tasks for the holder client and clears
     * its per-client promotion_objects queue. The per-shard promotion_tasks
     * map remains populated as the source of truth until NotifyPromotionSuccess
     * commits the new MEMORY replica.
     */
    auto PromotionObjectHeartbeat(const UUID& client_id)
        -> tl::expected<std::vector<PromotionTaskItem>, ErrorCode>;

    /**
     * @brief Stage a PROCESSING MEMORY replica for an existing key. Allocates
     * DRAM via the existing AllocationStrategy, optionally biased toward the
     * caller's local memory segment via preferred_segments. The new replica is
     * invisible to readers until NotifyPromotionSuccess flips it to COMPLETE.
     *
     * Only the holder client (the one owning the source LOCAL_DISK replica)
     * is authorized to call this. Other clients receive INVALID_PARAMS.
     * `size` must match the source replica's object_size captured at task
     * admission; mismatch returns INVALID_PARAMS to avoid allocating an
     * arbitrary buffer size from a buggy or malicious caller.
     */
    auto PromotionAllocStart(const UUID& client_id, const std::string& key,
                             const TenantId& tenant_id, uint64_t size,
                             const std::vector<std::string>& preferred_segments)
        -> tl::expected<PromotionAllocStartResponse, ErrorCode>;

    /**
     * @brief Commit a staged MEMORY replica to COMPLETE; decrement source
     * refcnt; erase per-shard and per-client task entries. Mirror of
     * NotifyOffloadSuccess.
     */
    auto NotifyPromotionSuccess(const UUID& client_id, const std::string& key,
                                const TenantId& tenant_id)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Holder-side failure notification: the client got past
     * PromotionAllocStart but a downstream step (local SSD read, RDMA
     * write, etc.) failed and it will not be calling
     * NotifyPromotionSuccess. Releases the master-side task state
     * immediately rather than waiting put_start_release_timeout_sec_
     * for the reaper to do it. Without this call every transient
     * client-side error (SSD throttling, RDMA flake, etc.) pins a
     * task slot and a staged DRAM buffer for the full reaper TTL,
     * which can saturate promotion_queue_limit_ on busy clusters.
     *
     * Authorization is the same as NotifyPromotionSuccess: only the
     * holder client may release a task. Effects mirror the reaper's
     * expiry path: drop source LOCAL_DISK refcnt, pop the staged
     * PROCESSING MEMORY replica if alloc_id was recorded, erase the
     * task, decrement the global in-flight counter, and clear the
     * holder's promotion_objects entry.
     */
    auto NotifyPromotionFailure(const UUID& client_id, const std::string& key,
                                const TenantId& tenant_id)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Batched variant of PromotionAllocStart: allocates staged
     * PROCESSING MEMORY replicas for each task in one RPC round trip.
     */
    auto BatchPromotionAllocStart(
        const UUID& client_id, const std::vector<PromotionTaskItem>& tasks,
        const std::vector<std::string>& preferred_segments)
        -> std::vector<tl::expected<PromotionAllocStartResponse, ErrorCode>>;

    /**
     * @brief Batched variant of NotifyPromotionSuccess.
     */
    auto BatchNotifyPromotionSuccess(const UUID& client_id,
                                     const std::vector<std::string>& keys,
                                     const std::vector<TenantId>& tenant_ids)
        -> std::vector<tl::expected<void, ErrorCode>>;

    /**
     * @brief Batched variant of NotifyPromotionFailure.
     */
    auto BatchNotifyPromotionFailure(const UUID& client_id,
                                     const std::vector<std::string>& keys,
                                     const std::vector<TenantId>& tenant_ids)
        -> std::vector<tl::expected<void, ErrorCode>>;

    /**
     * @brief Create a copy task to copy an object's replicas to target segments
     * @return Copy task ID on success, ErrorCode on failure
     */
    tl::expected<UUID, ErrorCode> CreateCopyTask(
        const std::string& key, const TenantId& tenant_id,
        const std::vector<std::string>& targets);

    /**
     * @brief Submit a dynamic replica action proposal after Master-side
     * hotness admission.
     */
    tl::expected<ReplicaActionLease, ErrorCode> SubmitReplicaActionProposal(
        const ReplicaActionProposal& proposal);

    /**
     * @brief Create a move task to move an object's replica from source segment
     * to target segment
     * @return Move task ID on success, ErrorCode on failure
     */
    tl::expected<UUID, ErrorCode> CreateMoveTask(const std::string& key,
                                                 const TenantId& tenant_id,
                                                 const std::string& source,
                                                 const std::string& target);

    /**
     * @brief Create a drain job to gracefully evacuate one or more segments.
     */
    tl::expected<UUID, ErrorCode> CreateDrainJob(
        const CreateDrainJobRequest& request);

    /**
     * @brief Query the status of a drain job.
     */
    tl::expected<QueryJobResponse, ErrorCode> QueryDrainJob(const UUID& job_id);

    /**
     * @brief Cancel an in-flight drain job and restore draining segments to OK.
     */
    tl::expected<void, ErrorCode> CancelDrainJob(const UUID& job_id);

    /**
     * @brief Query current segment lifecycle state by segment name.
     */
    tl::expected<SegmentStatus, ErrorCode> QuerySegmentStatus(
        const std::string& segment_name);

    /**
     * @brief Query current segment lifecycle state by segment id.
     */
    tl::expected<SegmentStatus, ErrorCode> QuerySegmentStatusById(
        const UUID& segment_id);

    /**
     * @brief Restore primary state from standby promotion context.
     * Called once at promotion time before serving requests.
     */
    tl::expected<void, ErrorCode> RestoreFromStandbySnapshot(
        const std::vector<StandbyObjectEntry>& objects,
        uint64_t initial_oplog_sequence_id,
        const std::vector<StandbySegmentInfo>& segments);

    /**
     * @brief Query the status of a task
     * @return Task basic info
     */
    tl::expected<QueryTaskResponse, ErrorCode> QueryTask(const UUID& task_id);

    /**
     * @brief fetch tasks assigned to a client
     * @return list of tasks
     */
    tl::expected<std::vector<TaskAssignment>, ErrorCode> FetchTasks(
        const UUID& client_id, size_t batch_size);

    /**
     * @brief Mark the task as complete
     * @param client_id Client ID
     * @param request Task complete request
     * @return ErrorCode::OK on success, ErrorCode on failure
     */
    tl::expected<void, ErrorCode> MarkTaskToComplete(
        const UUID& client_id, const TaskCompleteRequest& request);

    /**
     * @brief Set the HttpMetadataServer pointer for cleanup on client timeout.
     * @param server Pointer to HttpMetadataServer. If nullptr, cleanup is
     * disabled.
     */
    void setHttpMetadataServer(HttpMetadataServer* server);

    /**
     * @brief Configure cleanup against a separately-deployed HTTP metadata
     * server (not co-located in the master process). The master sends HTTP
     * DELETE requests to this endpoint when a client times out. Only http://
     * and https:// connection strings are supported; other schemes (etcd /
     * redis / P2PHANDSHAKE) are ignored with a warning and leave cleanup
     * disabled.
     * @param metadata_connstring e.g. "http://host:8080/metadata".
     */
    void setHttpMetadataRemoteUrl(const std::string& metadata_connstring);

   private:
    std::unique_ptr<ha::SnapshotCatalogStore> CreateSnapshotCatalogStore(
        const MasterServiceConfig& config);

    // Restore master state
    void RestoreState();
    void ResetStateAfterFailedRestoreAttempt();

    /**
     * @brief Apply decoded snapshot state to running master service
     * @param payloads Decoded snapshot payloads
     * @param now Current time for cleanup logic
     * @return void on success, SerializationError on failure
     */
    tl::expected<void, SerializationError> ApplySnapshotState(
        const std::chrono::system_clock::time_point& now);

    // Memory eviction works shard by shard against a byte target. A task is
    // sized once, when it starts: it frees what takes the memory usage down
    // to the low watermark (and at least `min_free_bytes`), as a share of
    // the memory in use, and every shard frees that share of the memory it
    // holds, its quota. Each step processes up to mem_evict_shards_per_round_
    // shards from a random start; each shard evicts up to its quota, oldest
    // lease first, then stops. The task ends once it has freed its target or
    // every shard has had its turn: what a shard could not free is not passed
    // on to the shards after it, so no shard pays for another, and whatever
    // the pass left is the next task's, which starts once memory is over the
    // high watermark again.
    // A task leaves soft-pinned objects alone, unless the task before it left
    // memory over the high watermark (and allow_evict_soft_pinned_objects_):
    // then it starts at once and ignores soft pins, and soft-pinned objects go
    // by their lease like any other. A task that leaves memory over the high
    // watermark otherwise holds off the next one for kMemEvictBackoff. The
    // count of objects that can be evicted is never needed, so nothing scans
    // the whole table to find it; objects held only on disk hold no memory and
    // are not part of the target.
    //
    // With enable_global_lru_eviction_ a task goes by lease over all the
    // shards instead (master-memory-eviction-lease-lru.md): a min-heap holds
    // each object map by the lease of the head of its memory list (lru_);
    // the task goes in rounds: a round's bound is the oldest head plus the
    // batch window, and every map whose head is at most the bound, spread
    // over memory_eviction_threads_ workers by shard, locks its shard and
    // evicts from its list up to the bound, moves what it cannot evict yet
    // to the map's pending list, and goes back in the heap by its new head. The
    // task ends once it has freed its target, the heap is empty, or the oldest
    // head's lease has not run out. Minutes of lease a task's
    // evicted-bytes-by-minute count covers (the inverted bytes measure); older
    // leases share one count.
    static constexpr size_t kLeaseMinuteBins = 64;
    // An object map in the heap of a task by lease, keyed by the lease of
    // its lru_ head when it was pushed.
    struct MemoryEvictionHeapEntry {
        std::chrono::system_clock::time_point lease;
        uint32_t shard_idx{0};
        TenantId tenant_id;
        // Min-heap order for std::push_heap / pop_heap.
        bool operator<(const MemoryEvictionHeapEntry& other) const {
            return lease > other.lease;
        }
    };
    // What one lock of a shard by a task by lease is to do and found.
    struct MemoryEvictionLruWalk {
        const TenantId* tenant_id{nullptr};
        // Evicts from the list's head while the lease is at most this.
        std::chrono::system_clock::time_point bound;
        // The lease the heap had for the map; a head now in a later cell is
        // stale: nothing is evicted, the map goes back by its head.
        std::chrono::system_clock::time_point heap_lease;
        // Pending objects to recheck; all of them with `recheck_all`.
        size_t pending_recheck{0};
        bool recheck_all{false};
        // The first lock of the shard in the task: the per-shard work.
        bool first_visit{false};
        // Objects of the list the walk visits at most under this lock (0: no
        // limit); the rest of the round's share is the next lock's.
        size_t max_objects{0};
        // Out: the lease of the list's head after the walk, if any.
        std::optional<std::chrono::system_clock::time_point> head_lease;
        bool stale{false};
        bool tenant_gone{false};
        // Out: the walk stopped at max_objects, with the bound not reached.
        bool capped{false};
    };
    struct MemoryEvictionStats {
        uint64_t freed_bytes{0};
        long evicted_objects{0};
        // Entries of the memory indexes visited (ObjectMap), of which those
        // that no longer held a memory replica and were dropped.
        long scanned{0};
        long index_dropped{0};
        // Candidates found, and objects skipped by reason, over the task.
        long candidates{0};
        long skipped_hard_pinned{0};
        long skipped_leased{0};
        long skipped_soft_pinned{0};
        long skipped_busy{0};
        // Objects whose memory replicas are all on the segments of
        // sub-healthy clients (client-state.md 3.1): kept.
        long skipped_fenced{0};
        // Shards that freed less than their quota.
        long short_shards{0};
        // Offload-on-evict accounting, per task.
        long offload_queued{0};
        long offload_deferred{0};
        long offload_cap_forced{0};
        long offload_push_failed_forced{0};
        // Evicted keys by how long they had been idle (MemoryEvictionIdle):
        // those with a known last access, and the sum, the smallest and the
        // largest of their idle seconds; those with no known last access.
        long idle_keys{0};
        uint64_t idle_sum_seconds{0};
        uint32_t idle_min_seconds{std::numeric_limits<uint32_t>::max()};
        uint32_t idle_max_seconds{0};
        long no_access_record{0};
        // Keys that kept a memory replica (not in the idle counts above).
        long trimmed_keys{0};
        // How far the eviction order reached, by lease: the newest lease of
        // the objects that left memory (the shards keep the oldest lease
        // they kept in their histograms). A kept candidate leased before an
        // evicted object is an inversion. Leases never set (an object
        // restored and not accessed since) have no known age and are left
        // out; kept_unknown_age counts the candidates kept with one.
        std::chrono::system_clock::time_point evicted_newest_lease{
            std::chrono::system_clock::time_point::min()};
        long kept_unknown_age{0};
        // By lease: heap pops, of them stale heads pushed back, shard
        // locks, objects moved to and back from pending lists (by a
        // recheck), and how long the shard locks were held.
        long popped{0};
        long rounds{0};
        // Shard locks that stopped at the per-lock object cap.
        long capped_locks{0};
        long stale_heads{0};
        long locks{0};
        long to_pending{0};
        long from_pending{0};
        long pending_recheck_returned{0};
        uint64_t lock_us_sum{0};
        uint64_t lock_us_max{0};
        // Memory waiting for an offload (offload-on-evict), and the
        // candidates' evictable memory.
        uint64_t offload_wait_bytes{0};
        uint64_t candidate_evictable_bytes{0};
        // Bytes that left memory by the minute of their lease: bin i is
        // minute base_minute - i (set by the task before a shard runs), the
        // last bin anything older.
        int64_t base_minute{0};
        std::array<uint64_t, kLeaseMinuteBins + 1> evicted_bytes_by_minute{};
        bool stop_scan{false};
        ErrorCode oplog_failure{ErrorCode::OK};
    };
    struct MemoryEvictionTask {
        bool active{false};
        // Whether the task ignores soft pins: soft-pinned objects go by their
        // lease like any other.
        bool allow_soft_pinned{false};
        // Shards processed, up to kNumShards.
        size_t shards_done{0};
        // Next shard to process.
        size_t cursor{0};
        // Off for BatchEvict: no back-off or warning when short of target.
        bool from_eviction_thread{true};
        // Set once the task is over: whether it freed min_free_bytes and left
        // memory at or under the high watermark (BatchEvict: whether it freed
        // min_free_bytes).
        bool reached{false};
        // Usage ratio to reach; a negative value ignores the live usage and
        // only counts min_free_bytes (BatchEvict).
        double target_ratio{0.0};
        uint64_t min_free_bytes{0};
        // Set by PlanMemoryEvictionTask: the bytes the task frees, and the
        // share of its memory each shard frees (1 or more: all of it).
        uint64_t target_bytes{0};
        double evict_fraction{0.0};
        bool triggered_by_allocation_failure{false};
        double used_ratio_at_start{0.0};
        std::chrono::steady_clock::time_point start_time;
        MemoryEvictionStats stats;
        // By lease over all the shards (enable_global_lru_eviction_): the
        // heap of object maps, built at the first step, and the serving
        // state generation it was built from (a promotion meanwhile builds
        // it again). shards_done counts the shards locked at least once.
        bool by_lease{false};
        bool heap_built{false};
        uint64_t heap_generation{0};
        std::vector<MemoryEvictionHeapEntry> heap;
        std::vector<bool> shard_visited;
        // The bound of the round in progress: the maps whose head is at most
        // it evict up to it; min() before the first round.
        std::chrono::system_clock::time_point round_bound{
            std::chrono::system_clock::time_point::min()};
        // The oldest lease of an lru_ head the task left (the inversion
        // measure by lease); max() if none.
        std::chrono::system_clock::time_point kept_oldest_head{
            std::chrono::system_clock::time_point::max()};
        // Minute of the task's start (stats.base_minute) and first shard.
        int64_t base_minute{0};
        size_t start_cursor{0};
        // The eviction boundary of each shard: the newest lease it evicted
        // (min() if none).
        std::vector<std::chrono::system_clock::time_point> shard_evicted_newest;
    };

    // Starts a memory eviction task when memory is over the high watermark or
    // an allocation failed, and runs one step of the task in progress. Called
    // once per eviction loop. Returns true if a task ran.
    bool RunMemoryEvictionStep();
    // Sizes `task` from the memory usage now, its target_ratio and its
    // min_free_bytes, and starts it.
    void PlanMemoryEvictionTask(MemoryEvictionTask& task);
    // Runs up to `max_shards` shards of `task`, kMemEvictShardsPerBatch at a
    // time (by lease: up to `max_shards` heap pops); on the eviction thread
    // it stops after a batch when a request waits (KeyedRequestsWaiting).
    // Returns true once the task is over (target freed, every shard
    // processed or nothing left to evict by lease, or an OpLog failure).
    bool StepMemoryEvictionTask(MemoryEvictionTask& task, size_t max_shards);
    // StepMemoryEvictionTask for a task by lease.
    bool StepMemoryEvictionByLease(MemoryEvictionTask& task, size_t max_pops);
    static void MergeMemoryEvictionStats(MemoryEvictionStats& into,
                                         const MemoryEvictionStats& from);
    // Pending objects rechecked per object map when a task by lease starts,
    // and each time it locks a map's shard: a safety net for the events
    // that return them (a reference released, a soft pin's expiry, a
    // completed write).
    static constexpr size_t kPendingRecheckAtTaskStart = 64;
    static constexpr size_t kPendingRecheckPerLock = 16;
    // A part of a round by lease: this many maps a worker, between which a
    // waiting request is served.
    static constexpr size_t kMemEvictMapsPerWorker = 16;
    static constexpr size_t kMaxMemoryEvictionThreads = 64;
    // Builds task.heap: every object map with an lru_ head, by its lease.
    // Rechecks a few pending objects of each map (all of them when the task
    // ignores soft pins: the soft-pinned ones go back to lru_).
    void BuildMemoryEvictionHeap(MemoryEvictionTask& task);
    // Logs, counts and settles need_mem_eviction_ for a task that is over.
    void FinishMemoryEvictionTask(MemoryEvictionTask& task, bool reached);
    // How far a task's eviction order reached, by lease: by how many seconds
    // the newest lease evicted is later than the oldest lease of a candidate
    // kept, each shard as its last scan left it (> 0: an inversion; unset
    // without either; leases of no known age left out), the bytes evicted in
    // a minute later than that candidate's, and the shards' eviction
    // boundaries over the task's passes, as ages (P1, P50, P99).
    struct MemoryEvictionOrder {
        std::optional<double> inversion_seconds;
        uint64_t inverted_bytes{0};
        int64_t boundary_age_p1_s{0};
        int64_t boundary_age_p50_s{0};
        int64_t boundary_age_p99_s{0};
        // Shards that evicted something over the task's passes.
        size_t boundary_shards{0};
    };
    MemoryEvictionOrder MemoryEvictionOrderOf(
        const MemoryEvictionTask& task,
        const std::chrono::system_clock::time_point& now) const;
    // Whether the task after `task` (over) ignores soft pins: `task` left
    // memory over the high watermark, and soft-pinned objects may be evicted.
    bool NextMemoryEvictionAllowsSoftPinned(
        const MemoryEvictionTask& task) const;
    // Evicts `fraction` of the memory of shard `shard_idx` (all of it when
    // 1 or more), its quota, rounded up to whole objects, oldest lease first,
    // and no more than `budget`, what is left of the task's target, which the
    // shards of a batch share and draw down as they evict (so the task stops
    // within one object of its target). Counts the shard in
    // stats.short_shards if it freed less than its quota with budget left.
    // `offload_queued` counts the offloads the task queued, against the
    // offload cap. Returns the bytes freed.
    // Records the oldest lease the shard kept (the inversion measure).
    // With `walk` (a task by lease) it takes one object map of the shard,
    // `walk->tenant_id`'s, and evicts from the head of its lru_ while the
    // lease is at most `walk->bound`, in list order, up to `budget`: an
    // object it cannot evict yet goes to the map's pending list. `fraction`
    // is not used then.
    uint64_t EvictMemoryFromShard(
        size_t shard_idx, double fraction, MemoryEvictionLruWalk* walk,
        bool allow_soft_pinned,
        const std::chrono::system_clock::time_point& now,
        std::atomic<int64_t>& budget, std::atomic<long>& offload_queued,
        MemoryEvictionStats& stats);

    // -- requests that carry their keys, on the eviction thread --
    //
    // NotifyOffloadSuccess and BatchEvictDiskReplica name the keys they
    // touch; nothing has to be scanned. With background work on the
    // eviction thread they are queued there and answered once processed:
    // a client acts on the answer (evicts what it registered, deletes what
    // the master evicted), so an answer given before the work would let it
    // run ahead of the master. Each key is handled as the synchronous call
    // handled it, looked up in its own shard. The eviction thread takes the
    // requests in turn, a registration or a small eviction whole (at most
    // 20 K and kKeyedEvictSlice keys). A large eviction (more than one
    // slice) is processed a slice at a time, one large eviction at a time in
    // arrival order, with about as much time as the other requests get
    // beside it, so it neither holds them up nor starves behind them; one
    // that by its estimate could no longer finish before its client gives
    // up is refused unstarted (LargeEvictionWouldBeLate). A client sends a
    // request that depends on another only once that one is answered, so
    // the requests need no global order.
    //
    // The calls that would hold an I/O thread (ReMountSegmentAsync and the
    // others above) use the same queue: a kCall runs whole, as a
    // registration does; a kShardScan visits one metadata shard per slice
    // and is scheduled as a large eviction (one at a time, in arrival order
    // with them, sharing the thread with the other requests). A remount is
    // urgent: it goes ahead of the requests queued before it, as it did on
    // its I/O thread. Behind them it waited 1-3 s while clients registered
    // their disks in the 11-09 scale run, and up to 9.6 s during a
    // checkpoint.
    struct KeyedRequest {
        enum class Kind { kOffloadNotify, kDiskEvict, kCall, kShardScan };
        Kind kind{Kind::kOffloadNotify};
        UUID client_id;
        // kOffloadNotify
        std::vector<OffloadTaskItem> tasks;
        std::vector<StorageObjectMetadata> metadatas;
        OffloadNotifyReply notify_reply;
        tl::expected<void, ErrorCode> notify_result;
        // kDiskEvict
        std::vector<std::string> keys;
        TenantId tenant_id;
        ReplicaType replica_type{ReplicaType::LOCAL_DISK};
        std::vector<tl::expected<void, ErrorCode>> evict_results;
        DiskEvictReply evict_reply;
        size_t next_key{0};
        size_t removed{0};
        size_t not_found{0};
        // The key exists but holds no replica of the caller: replaced by
        // another client's registration.
        size_t not_owned{0};
        size_t failed{0};
        // Of those removed: seconds each had been idle on any tier, and how
        // many had no known access (master_disk_evicted_key_idle_seconds).
        std::vector<uint32_t> removed_idle_s;
        size_t removed_no_access_record{0};
        ErrorCode first_failure{ErrorCode::OK};
        std::string first_failed_key;
        // kCall: does the work and answers.
        std::function<void()> call;
        // kShardScan: scan_shard(i) visits metadata shard i with
        // snapshot_mutex_ held shared; scan_done answers once every shard
        // has been visited.
        std::function<void(size_t shard_index)> scan_shard;
        std::function<void()> scan_done;
        size_t next_shard{0};
        // kCall, kShardScan: answers a request that is not processed.
        std::function<void(ErrorCode)> refuse;
        // kCall: processed before the requests queued before it.
        bool urgent{false};
        // A request not started by enqueue_time + its deadline is refused:
        // its client may have given up and rolled back meanwhile.
        std::chrono::steady_clock::time_point enqueue_time;
        bool started{false};
        // The WAL it was queued under (Simple HA): a request outliving its
        // leader incarnation is refused.
        std::weak_ptr<ha::simple_ha::SimpleHAWal> wal;
    };
    using KeyedRequestPtr = std::unique_ptr<KeyedRequest>;
    // Queues `request`, or processes it in the calling thread without
    // background work on the eviction thread.
    void SubmitKeyedRequest(KeyedRequestPtr request);
    // Processes queued requests for about `budget` (the eviction thread).
    void RunKeyedRequests(std::chrono::steady_clock::duration budget);
    // Processes a registration whole, or the next slice of an eviction;
    // true once the request is done.
    bool ProcessKeyedRequestSlice(KeyedRequest& request);
    void ReplyKeyedRequest(KeyedRequest& request);
    void RefuseKeyedRequest(KeyedRequest& request);
    // Refuses the queued requests of another leader term than the current
    // one, and those not started within their deadline.
    void RefuseStaleKeyedRequests();
    bool KeyedRequestOutlivedItsTerm(const KeyedRequest& request) const;
    bool HasKeyedRequests() const {
        return keyed_requests_in_progress_.load(std::memory_order_acquire) > 0;
    }
    // A request waits for the eviction thread: a scan stops after the shard,
    // or batch of shards, it is on, and the request is served before the
    // scan goes on.
    bool KeyedRequestsWaiting() const {
        return HasKeyedRequests() && !keyed_requests_paused_for_testing_.load(
                                         std::memory_order_relaxed);
    }
    // Moves the queued requests to keyed_active_: the urgent ones to
    // keyed_turn_, ahead of the request whose turn it is, then (unless
    // `urgent_only`) the others after those there.
    void TakeQueuedKeyedRequestsLocked(bool urgent_only = false)
        REQUIRES(keyed_process_mutex_);
    // An eviction of more than one slice.
    static bool IsLargeEviction(const KeyedRequest& request) {
        return request.kind == KeyedRequest::Kind::kDiskEvict &&
               request.keys.size() > kKeyedEvictSlice;
    }
    // A request processed a slice at a time: a large eviction or a shard
    // scan. These run one at a time, in arrival order.
    static bool IsSlicedRequest(const KeyedRequest& request) {
        return IsLargeEviction(request) ||
               request.kind == KeyedRequest::Kind::kShardScan;
    }
    // Queues `call` (KeyedRequest::Kind::kCall), or runs it in the calling
    // thread without background work on the eviction thread; `refuse` gets
    // UNAVAILABLE_IN_CURRENT_STATUS when it is not run.
    void SubmitCall(std::function<void()> call,
                    std::function<void(ErrorCode)> refuse, bool urgent = false);
    // Queues a shard scan (KeyedRequest::Kind::kShardScan), or runs it in
    // the calling thread without background work on the eviction thread.
    void SubmitShardScan(std::function<void(size_t shard_index)> scan_shard,
                         std::function<void()> scan_done,
                         std::function<void(ErrorCode)> refuse);
    // One shard of RemoveByRegex, RemoveAll and GetReplicaListByRegex: the
    // caller holds snapshot_mutex_ shared.
    long RemoveByRegexInShard(size_t shard_index, const std::regex& pattern,
                              const TenantId& normalized_tenant, bool force);
    void RemoveAllInShard(size_t shard_index, bool force,
                          std::chrono::system_clock::time_point now,
                          long& removed_count, int64_t& total_freed_size);
    void RemoveTenantInShard(size_t shard_index,
                             const TenantId& normalized_tenant, bool force,
                             std::chrono::system_clock::time_point now,
                             long& removed_count, int64_t& total_freed_size,
                             std::unordered_set<UUID, boost::hash<UUID>>&
                                 clients_with_disk_replicas);
    void CollectReplicaListByRegexInShard(
        size_t shard_index, const std::regex& pattern,
        const TenantId& normalized_tenant,
        std::unordered_map<std::string, std::vector<Replica::Descriptor>>&
            results);
    // Whether keyed_active_[index] is the first sliced request there: the
    // only one processed (they run one at a time, in arrival order).
    bool IsFirstLargeEvictionLocked(size_t index) const
        REQUIRES(keyed_process_mutex_);
    // Whether a large eviction not started yet could no longer finish before
    // its client gives up, estimated from the measured time per key: at the
    // worst rate it gets (a quarter of the thread, beside scans and other
    // requests) if it fits at that rate, else at the best rate (the whole
    // thread). One that fits at neither is never late: refusing it would
    // refuse its retries too, while once processed its retry finds the keys
    // gone and is answered at once.
    bool LargeEvictionWouldBeLate(const KeyedRequest& request,
                                  std::chrono::steady_clock::time_point now)
        const REQUIRES(keyed_process_mutex_);
    // Refuses the large evictions not started that would be late (at the
    // start of a round; they only get later). Returns how many.
    size_t RefuseLateLargeEvictionsLocked() REQUIRES(keyed_process_mutex_);
    // Logs and refuses a large eviction that would be late, taken out of
    // keyed_active_ already.
    void RefuseLateLargeEviction(KeyedRequest& request,
                                 std::chrono::steady_clock::time_point now)
        REQUIRES(keyed_process_mutex_);
    // Folds the time an eviction took for `keys` keys into the estimate.
    void RecordEvictionCostLocked(size_t keys,
                                  std::chrono::steady_clock::duration spent)
        REQUIRES(keyed_process_mutex_);
    void PublishKeyedRequestMetrics();
    // BatchGetReplicaList and BatchGetReplicaListEc: one lookup with all
    // of its effects (erasure-coding.md 5.3, R5). With `ec` (its locations
    // one per key, empty), under mem1_ssd_ecN: each key's locations, and
    // the stripes and peers they refer to (see BatchGetReplicaListEc).
    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
    BatchGetReplicaListImpl(const std::vector<std::string>& keys,
                            const TenantId& tenant_id,
                            BatchGetReplicaListEcResponse* ec);
    // The location an offload reports for its value, kept under
    // mem1_ssd_ecN (PackDiskLocation of its bucket and offset);
    // kNoDiskLocation in the other modes, and for one that does not fit 32
    // bits (logged).
    uint64_t DiskLocationOfOffload(const StorageObjectMetadata& metadata,
                                   const UUID& client_id) const;
    // The synchronous body of NotifyOffloadSuccess.
    auto ProcessOffloadNotification(
        const UUID& client_id, const std::vector<OffloadTaskItem>& tasks,
        const std::vector<StorageObjectMetadata>& metadatas)
        -> tl::expected<void, ErrorCode>;
    // Wakes the eviction thread from its idle wait (new work).
    void WakeEvictionThread();
    // Whether the eviction thread has work to run without waiting.
    bool EvictionThreadHasWork() const;
    // EvictDiskReplica, telling a key that holds no replica of the caller
    // (OBJECT_NOT_FOUND, *not_owned set) from one that does not exist. When
    // it removes a replica, *idle_s (if given) is how long the key had been
    // idle on any tier, by its lease; nullopt if no access is known.
    auto EvictDiskReplicaImpl(const UUID& client_id, const std::string& key,
                              const TenantId& tenant_id,
                              ReplicaType replica_type, bool* not_owned,
                              std::optional<uint32_t>* idle_s = nullptr)
        -> tl::expected<void, ErrorCode>;

    // Synchronous eviction of `evict_ratio_target` of the memory in use (all
    // that can be evicted when >= 1.0), through the same shard passes, one
    // after another as the eviction thread's tasks follow each other, until
    // the target is freed or a pass frees nothing. Used by tests and
    // benchmarks; the eviction thread runs RunMemoryEvictionStep.
    // `evict_ratio_lowerbound` is accepted for compatibility and ignored.
    void BatchEvict(double evict_ratio_target, double evict_ratio_lowerbound);
    void NoFBatchEvict(double evict_ratio_target,
                       double evict_ratio_lowerbound);
    struct TenantQuotaEvictionResult {
        uint64_t freed_bytes{0};
        uint64_t evicted_objects{0};
    };
    TenantQuotaEvictionResult EvictTenantMemoryForQuota(
        const TenantId& tenant_id, uint64_t target_bytes);

    void UpdateClientHostId(const UUID& client_id, const std::string& host_id);
    std::string GetClientHostId(const UUID& client_id) const;

    // Clears the completed memory and NoF replicas whose segment is gone
    // (its allocator was released). LOCAL_DISK replicas are not touched:
    // they leave with their owner (ClearExpiredClientHandles,
    // ClearLocalDiskHandlesOwnedBy), never by an unmount of another segment.
    // Takes snapshot_mutex_ (shared).
    void ClearInvalidHandles();
    // ClearInvalidHandles() for a caller that holds snapshot_mutex_ (shared).
    void ClearInvalidHandlesLocked();
    // The sweep after clients expired: ClearInvalidHandlesLocked() plus the
    // completed LOCAL_DISK replicas owned by `expired`, whose local disks the
    // caller deregistered first. An owner that mounted its local disk again
    // since then keeps its replicas. Caller holds snapshot_mutex_ (shared).
    void ClearExpiredClientHandles(
        const std::unordered_set<UUID, boost::hash<UUID>>& expired);
    // Clear completed LOCAL_DISK replicas owned by exactly this client, in
    // all shards. Owner-targeted on purpose, as ClearExpiredClientHandles():
    // a liveness-complement sweep classifies by absence from a point-in-time
    // set, so an owner that mounts and registers between taking that set and
    // the sweep reaching its shard (a restarted client, under a new id,
    // re-registering its disk while its old id expires) would be swept as
    // stale. A predicate on the owner id cannot misclassify a concurrent
    // mount, whatever the interleaving.
    void ClearLocalDiskHandlesOwnedBy(const UUID& owner);
    // Shard walk shared by the sweeps above; removes completed replicas
    // matching is_stale, erasing a key when no valid replica remains.
    void ClearStaleHandles(const std::function<bool(const Replica&)>& is_stale);
    // Replicas a sweep removed, and objects it erased (their last replica
    // went).
    struct StaleHandleSweepCounts {
        int64_t replicas{0};
        int64_t objects{0};
    };
    // ClearStaleHandles for one shard; returns the objects it scanned, and
    // adds what it removed to `counts` (if given). The caller holds
    // snapshot_mutex_ (shared).
    int64_t ClearStaleHandlesInShard(
        size_t shard_idx, const std::function<bool(const Replica&)>& is_stale,
        StaleHandleSweepCounts* counts = nullptr);

    // -- unmount cleanup, on the eviction thread --
    //
    // An unmount (a client expiry, UnmountSegment, UnmountLocalDiskSegment, a
    // graceful unmount coming due) used to sweep every object in the calling
    // thread under snapshot_mutex_: 2-3 minutes at 170 M keys, on the client
    // monitor thread or on an RPC I/O thread. Now the caller only prepares
    // it: a memory segment's allocator is released (its replicas are no
    // longer readable nor allocatable), a local disk is deregistered and its
    // owner marked as being cleaned up. The eviction thread then sweeps
    // unmount_cleanup_shards_per_round_ shards per loop and, once a target
    // has seen every shard, commits it and appends its UNMOUNT entry. Simple
    // HA keeps its order: the standby derives the replica cleanup from the
    // UNMOUNT entry, so the entry follows the leader's cleanup. Without HA a
    // memory segment is still committed when it is unmounted (no standby
    // waits for its entry, and its client can mount it again at once): only
    // its sweep is left to the eviction thread. etcd HA, snapshot and CXL
    // sweep in the call (background_work_on_eviction_thread_).
    struct UnmountCleanupTarget {
        // kHolderPromotions (client-state.md 3.2): an expired client whose
        // local disk is kept; the promotions read from its disk are
        // cancelled shard by shard. No replica is swept for it, nothing is
        // committed.
        enum class Kind { kMemorySegment, kLocalDisk, kHolderPromotions };
        Kind kind{Kind::kMemorySegment};
        // The segment (memory) or the owner client (local disk, holder).
        UUID id;
        UUID client_id;
        std::string segment_name;
        size_t dec_capacity{0};
        // A client expiry also removes the segment's HTTP metadata entries.
        bool cleanup_http_metadata{false};
        // The memory segment was committed when it was unmounted (without
        // Simple HA): the target only sweeps its replicas.
        bool segment_committed{false};
        // Logged when committed, e.g. "unmount_expired_mem_segment" (the
        // line the synchronous cleanup logged).
        std::string action;
        // Shards swept since it joined; it is committed at kNumShards.
        size_t shards_done{0};
        // unmount_cleanup_removed_ when it joined: what the sweep removed
        // meanwhile is logged when it is committed (shared with the targets
        // swept at the same time).
        StaleHandleSweepCounts removed_before;
        // kHolderPromotions: its holder's promotions cancelled since it
        // joined.
        size_t promotions_cancelled{0};
        std::chrono::steady_clock::time_point start_time;
        // The WAL it was prepared under (Simple HA): a target outliving its
        // leader incarnation is dropped, not committed into the next one.
        std::weak_ptr<ha::simple_ha::SimpleHAWal> wal;
        // Called once it is committed (tests).
        std::function<void()> on_committed;
    };
    // Marks `owner`'s local disk as being cleaned up. Called in the same
    // exclusive snapshot_mutex_ section that deregisters it, so no reader or
    // eviction ever takes one of its replicas for a valid one in between.
    void MarkLocalDiskDeparting(const UUID& owner);
    void UnmarkLocalDiskDeparting(const UUID& owner);
    // Queues a prepared target (a local disk target's owner is already
    // marked departing); callers hold no shard lock.
    void EnqueueUnmountCleanup(UnmountCleanupTarget target);
    // Sweeps up to `max_shards` shards for every target in progress, then
    // commits the targets that have seen every shard. Stops after a shard
    // when a request waits (KeyedRequestsWaiting).
    void RunUnmountCleanupStep(size_t max_shards);
    void CommitUnmountCleanupTarget(UnmountCleanupTarget& target);
    // Publishes the shards the next target to commit has yet to sweep.
    void PublishUnmountCleanupProgress();
    // Simple HA: drops the targets prepared under another WAL incarnation
    // than the current one (the node stopped leading, or leads again under a
    // new incarnation), uncommitted. A node whose gate is only closed for a
    // while keeps them and goes on once it serves again.
    void DropStaleUnmountCleanup();
    // Whether `owner`'s local disk is deregistered and its replicas not yet
    // swept: they are not readable, and the owner cannot mount it again.
    bool IsLocalDiskBeingCleanedUp(const UUID& owner) const;
    // A completed LOCAL_DISK replica whose owner is not being cleaned up.
    bool IsValidLocalDiskReplica(const Replica& replica) const;
    // Owner of `replica` if it is a LOCAL_DISK replica being cleaned up.
    bool IsLocalDiskReplicaOfDepartedOwner(const Replica& replica) const;
    // Waits until no unmount cleanup is in progress (tests).
    bool WaitForUnmountCleanupForTesting(std::chrono::milliseconds timeout);
    // Holds off the eviction thread's unmount cleanup steps (tests).
    std::atomic<bool> unmount_cleanup_paused_for_testing_{false};
    // Holds off the eviction thread's memory eviction steps (tests).
    std::atomic<bool> memory_eviction_paused_for_testing_{false};
    // Pauses memory eviction and waits for the eviction thread to end the
    // loop in flight, which may be running a step (tests). False if the loop
    // does not end within `timeout`.
    bool PauseMemoryEvictionForTesting(std::chrono::milliseconds timeout);
    // Loops the eviction thread has begun.
    std::atomic<uint64_t> eviction_loops_{0};
    // Test hook run on the eviction thread after each batch of shards of a
    // memory eviction task and each shard of an unmount cleanup, before the
    // scan checks for waiting requests. In an unmount cleanup it runs with
    // snapshot_mutex_ held (shared): it may queue requests (the *Async
    // calls) but not make synchronous master calls.
    void SetScanUnitObserverForTesting(std::function<void()> observer);
    void NotifyScanUnitDone();
    std::atomic<bool> scan_unit_observer_set_{false};
    std::mutex scan_unit_observer_mutex_;
    std::function<void()> scan_unit_observer_
        GUARDED_BY(scan_unit_observer_mutex_);

    std::string FormatTimestamp(
        const std::chrono::system_clock::time_point& tp);
    // We need to clean up finished tasks periodically to avoid memory leak
    // And also we can add some task ttl mechanism in the future
    void TaskCleanupThreadFunc();
    void JobDispatchThreadFunc();
    void DynamicReplicationAdmissionThreadFunc();

    // Internal data structures
    struct ObjectIdentity {
        TenantId tenant_id;
        std::string user_key;
    };

    struct ResolvedSoftPinRequest {
        SoftPinAction action{SoftPinAction::PRESERVE};
        uint64_t ttl_ms{0};
    };

    class ObjectMap;

    struct ObjectMetadata {
        // memory_index_slot_ of an object not in ObjectMap's memory index.
        static constexpr uint32_t kNotIndexed =
            std::numeric_limits<uint32_t>::max();

        struct SoftPinEvaluation {
            bool active{false};
            int metric_delta{0};
            std::optional<std::chrono::system_clock::time_point>
                removed_deadline;
            std::optional<std::chrono::system_clock::time_point>
                deadline_to_index;
        };

        struct PendingSoftPinAction {
            SoftPinAction action{SoftPinAction::PRESERVE};
            uint64_t ttl_ms{0};
            std::vector<ReplicaID> eligible_replica_ids;
        };

        using PendingSoftPinMap =
            std::unordered_map<std::string, PendingSoftPinAction>;

        struct DynamicReplicaRecord {
            std::chrono::system_clock::time_point created_at;
            std::string source_segment;
            std::string target_segment;
            std::string target_domain;
            bool complete{false};
        };

        // Cold / optional fields lazily allocated on demand so steady-state
        // ungrouped objects without soft-pin, checksum, dynamic replication,
        // or multi-tenant quota pay only a single 8-byte null pointer.
        // `rare_` itself is only allocated or freed under the shard's exclusive
        // lock; shared readers may inspect `rare_ != nullptr` without locking
        // and then take `lock` to access `soft_pin_timeout`.
        struct RareFields {
            std::string group_id;
            std::optional<uint64_t> object_checksum;
            mutable std::optional<std::chrono::system_clock::time_point>
                soft_pin_timeout;  // guarded by ObjectMetadata::lock
            TenantQuotaLedger quota_ledger;
            std::unordered_map<ReplicaID, DynamicReplicaRecord>
                dynamic_replicas;
            std::chrono::steady_clock::time_point
                dynamic_replication_recreate_after{};
        };

        // Packed 1-byte flags mask.
        static constexpr uint8_t kFlagHardPinned = 1u << 0;
        static constexpr uint8_t kFlagMemoryCacheTotalAccounted = 1u << 1;
        static constexpr uint8_t kFlagDiskCacheTotalAccounted = 1u << 2;
        // mem1_ssd2: this write was given a cross-host second replica, whose
        // memory copy goes once its owner has offloaded it. Set at PutStart,
        // taken at PutEnd. A skip-offload key is given no second replica in
        // this mode, so it never sets this.
        static constexpr uint8_t kFlagDropSecondMemoryReplica = 1u << 3;
        // True while TenantState::pending_soft_pin_actions holds an entry for
        // this object, allowing PutEnd/PutRevoke/Erase to skip the map lookup
        // in the common case without a pending soft-pin transition.
        static constexpr uint8_t kFlagHasPendingSoftPin = 1u << 4;

        // RAII-style metric management
        ~ObjectMetadata() {
            AccountFileReplicasRemoved(GetAllReplicas());
            DestroyReplicas();
            MasterMetricManager::instance().dec_key_count(1);
            if (rare_ && rare_->soft_pin_timeout) {
                MasterMetricManager::instance().dec_soft_pin_key_count(1);
            }
        }

        ObjectMetadata() = delete;

        ObjectMetadata(
            const UUID& client_id_,
            const std::chrono::system_clock::time_point put_start_time_,
            size_t value_length, std::vector<Replica>&& reps,
            std::optional<std::chrono::system_clock::time_point>
                committed_soft_pin_timeout = std::nullopt,
            bool enable_hard_pin = false,
            ObjectDataType data_type_ = ObjectDataType::UNKNOWN,
            std::string group_id_ = "")
            : client_id(client_id_),
              put_start_time(put_start_time_),
              size(value_length),
              lease_timeout(),
              data_type(data_type_),
              flags_(enable_hard_pin ? kFlagHardPinned : 0),
              replica_mode_(kReplicaModeEmpty) {
            if (!group_id_.empty() || committed_soft_pin_timeout.has_value()) {
                auto& rare = EnsureRareFields();
                rare.group_id = std::move(group_id_);
                rare.soft_pin_timeout = std::move(committed_soft_pin_timeout);
            }
            AddReplicas(std::move(reps));
            MasterMetricManager::instance().inc_key_count(1);
            if (rare_ && rare_->soft_pin_timeout) {
                MasterMetricManager::instance().inc_soft_pin_key_count(1);
            }
            MasterMetricManager::instance().observe_value_size(value_length);
        }

        ObjectMetadata(const ObjectMetadata&) = delete;
        ObjectMetadata& operator=(const ObjectMetadata&) = delete;
        ObjectMetadata(ObjectMetadata&&) = delete;
        ObjectMetadata& operator=(ObjectMetadata&&) = delete;

        // Updated by UpsertStart (Case B) to reflect the new writer.
        UUID client_id;
        // Updated by UpsertStart (Case B) to reset the discard timeout.
        std::chrono::system_clock::time_point put_start_time;
        const size_t size;
        // Default constructor creates a time_point representing the Clock's
        // epoch (i.e., time_since_epoch() is zero).
        mutable std::chrono::system_clock::time_point lease_timeout
            GUARDED_BY(lock);  // hard lease

       private:
        std::unique_ptr<RareFields> rare_;

       public:
        const ObjectDataType data_type{ObjectDataType::UNKNOWN};
        mutable SpinLock lock;

       private:
        static constexpr uint8_t kReplicaModeEmpty = 0;
        static constexpr uint8_t kReplicaModeInline = 1;
        static constexpr uint8_t kReplicaModeHeap = 2;

        uint8_t flags_{0};
        // Stored in the 1-byte alignment gap before memory_index_slot_, so the
        // inline-1 replica union adds zero bytes to ObjectMetadata.
        uint8_t replica_mode_{kReplicaModeEmpty};
        friend class ObjectMap;
        // The list and pool node of the ObjectMap holding this object that
        // it is filed at, or kNotIndexed; kept by ObjectMap.
        uint32_t memory_index_slot_{kNotIndexed};

        RareFields& EnsureRareFields() {
            if (!rare_) {
                rare_ = std::make_unique<RareFields>();
            }
            return *rare_;
        }

        static const std::string& EmptyString() noexcept {
            static const std::string kEmpty;
            return kEmpty;
        }

        static const std::optional<uint64_t>& NullChecksum() noexcept {
            static const std::optional<uint64_t> kNull = std::nullopt;
            return kNull;
        }

        static const std::unordered_map<ReplicaID, DynamicReplicaRecord>&
        EmptyDynamicReplicas() noexcept {
            static const std::unordered_map<ReplicaID, DynamicReplicaRecord>
                kEmpty;
            return kEmpty;
        }

       public:
        const std::string& GroupId() const noexcept {
            return rare_ ? rare_->group_id : EmptyString();
        }

        bool IsGrouped() const noexcept {
            return rare_ && !rare_->group_id.empty();
        }

        const std::optional<uint64_t>& ObjectChecksum() const noexcept {
            return rare_ ? rare_->object_checksum : NullChecksum();
        }

        void SetObjectChecksum(std::optional<uint64_t> checksum) {
            if (!checksum.has_value()) {
                if (rare_) {
                    rare_->object_checksum.reset();
                }
                return;
            }
            EnsureRareFields().object_checksum = checksum;
        }

        bool IsHardPinned() const noexcept {
            return (flags_ & kFlagHardPinned) != 0;
        }

        bool IsMemoryCacheTotalAccounted() const noexcept {
            return (flags_ & kFlagMemoryCacheTotalAccounted) != 0;
        }

        void SetMemoryCacheTotalAccounted(bool accounted) noexcept {
            if (accounted) {
                flags_ |= kFlagMemoryCacheTotalAccounted;
            } else {
                flags_ &= static_cast<uint8_t>(~kFlagMemoryCacheTotalAccounted);
            }
        }

        bool IsDiskCacheTotalAccounted() const noexcept {
            return (flags_ & kFlagDiskCacheTotalAccounted) != 0;
        }

        void SetDiskCacheTotalAccounted(bool accounted) noexcept {
            if (accounted) {
                flags_ |= kFlagDiskCacheTotalAccounted;
            } else {
                flags_ &= static_cast<uint8_t>(~kFlagDiskCacheTotalAccounted);
            }
        }

        bool DropSecondMemoryReplica() const noexcept {
            return (flags_ & kFlagDropSecondMemoryReplica) != 0;
        }

        void SetDropSecondMemoryReplica(bool drop) noexcept {
            if (drop) {
                flags_ |= kFlagDropSecondMemoryReplica;
            } else {
                flags_ &= static_cast<uint8_t>(~kFlagDropSecondMemoryReplica);
            }
        }

        bool HasPendingSoftPin() const noexcept {
            return (flags_ & kFlagHasPendingSoftPin) != 0;
        }

        void SetHasPendingSoftPin(bool pending) noexcept {
            if (pending) {
                flags_ |= kFlagHasPendingSoftPin;
            } else {
                flags_ &= static_cast<uint8_t>(~kFlagHasPendingSoftPin);
            }
        }

        const TenantQuotaLedger* QuotaLedgerIfPresent() const noexcept {
            return rare_ ? &rare_->quota_ledger : nullptr;
        }

        TenantQuotaLedger& MutableQuotaLedger() {
            return EnsureRareFields().quota_ledger;
        }

        uint64_t QuotaPendingBytes() const noexcept {
            return rare_ ? rare_->quota_ledger.PendingBytes() : 0;
        }

        uint64_t QuotaCommittedBytes() const noexcept {
            return rare_ ? rare_->quota_ledger.CommittedBytes() : 0;
        }

        uint64_t QuotaTotalChargedBytes() const noexcept {
            return rare_ ? rare_->quota_ledger.TotalChargedBytes() : 0;
        }

        const std::unordered_map<ReplicaID, DynamicReplicaRecord>&
        DynamicReplicas() const noexcept {
            return rare_ ? rare_->dynamic_replicas : EmptyDynamicReplicas();
        }

        void MarkDynamicReplica(ReplicaID replica_id,
                                DynamicReplicaRecord record) {
            EnsureRareFields().dynamic_replicas[replica_id] = std::move(record);
        }

        void MarkDynamicReplicasComplete(
            const std::vector<ReplicaID>& replica_ids) {
            if (!rare_) {
                return;
            }
            for (const auto& replica_id : replica_ids) {
                auto it = rare_->dynamic_replicas.find(replica_id);
                if (it != rare_->dynamic_replicas.end()) {
                    it->second.complete = true;
                }
            }
        }

        size_t ForgetDynamicReplicas(
            const std::vector<ReplicaID>& replica_ids) {
            if (!rare_) {
                return 0;
            }
            size_t forgotten = 0;
            for (const auto& replica_id : replica_ids) {
                forgotten += rare_->dynamic_replicas.erase(replica_id);
            }
            return forgotten;
        }

        size_t DynamicReplicaCount() const noexcept {
            return rare_ ? rare_->dynamic_replicas.size() : 0;
        }

        bool DynamicReplicationRecreateBlocked(
            std::chrono::steady_clock::time_point now) const noexcept {
            return rare_ && now < rare_->dynamic_replication_recreate_after;
        }

        void SetDynamicReplicationRecreateAfter(
            std::chrono::steady_clock::time_point deadline) {
            auto& rare = EnsureRareFields();
            rare.dynamic_replication_recreate_after =
                std::max(rare.dynamic_replication_recreate_after, deadline);
        }

        // Clears transient serving-only state when draining a leader into a
        // Simple HA hot standby (under exclusive shard/state lock). Returns
        // true if an active soft-pin timeout was cleared so caller can update
        // the soft-pin metric.
        bool ClearTransientStateForDrain() {
            SetHasPendingSoftPin(false);
            if (!rare_) {
                return false;
            }
            bool had_soft_pin = false;
            {
                SpinLocker locker(&lock);
                if (rare_->soft_pin_timeout) {
                    rare_->soft_pin_timeout.reset();
                    had_soft_pin = true;
                }
            }
            rare_->dynamic_replicas.clear();
            rare_->dynamic_replication_recreate_after = {};
            if (rare_->group_id.empty() && !rare_->object_checksum.has_value() &&
                rare_->quota_ledger.TotalChargedBytes() == 0) {
                rare_.reset();
            }
            return had_soft_pin;
        }

        // Whether some replica is a memory replica, whatever its status:
        // what puts the object in its ObjectMap's memory index.
        bool HoldsMemoryReplica() const {
            for (const auto& replica : GetAllReplicas()) {
                if (replica.is_memory_replica()) {
                    return true;
                }
            }
            return false;
        }

        Replica::Descriptor GetReplicaDescriptor(const Replica& replica) const {
            return replica.get_descriptor(size);
        }

        bool HasHeapReplicasForTest() const noexcept {
            return replica_mode_ == kReplicaModeHeap;
        }

        std::vector<Replica> PopReplicas(
            const std::function<bool(const Replica&)>& pred_fn) {
            std::vector<Replica> popped_replicas;
            if (replica_mode_ == kReplicaModeEmpty) {
                return popped_replicas;
            }
            if (replica_mode_ == kReplicaModeInline) {
                if (!pred_fn(replicas_.inline_)) {
                    return popped_replicas;
                }
                popped_replicas.reserve(1);
                // No-throw from this point on.
                AccountFileReplicasRemoved({&replicas_.inline_, 1});
                popped_replicas.push_back(std::move(replicas_.inline_));
                std::destroy_at(&replicas_.inline_);
                replica_mode_ = kReplicaModeEmpty;
                return popped_replicas;
            }

            Replica* data = replicas_.heap_.data;
            const uint32_t old_size = replicas_.heap_.size;
            // Pass 1: evaluate pred_fn without mutating state so any exception
            // from pred_fn or vector allocation leaves ObjectMetadata and
            // allocated_file_size untouched.
            uint8_t stack_flags[16];
            std::vector<uint8_t> heap_flags;
            uint8_t* flags = stack_flags;
            if (old_size > sizeof(stack_flags)) {
                heap_flags.resize(old_size);
                flags = heap_flags.data();
            }
            uint32_t pop_count = 0;
            for (uint32_t i = 0; i < old_size; ++i) {
                const bool match = pred_fn(data[i]);
                flags[i] = match ? 1u : 0u;
                pop_count += match ? 1u : 0u;
            }
            if (pop_count == 0) {
                return popped_replicas;
            }
            popped_replicas.reserve(pop_count);

            // Pass 2: 100% noexcept move, compaction, metric accounting, and
            // heap->inline shrink.
            uint32_t kept = 0;
            for (uint32_t i = 0; i < old_size; ++i) {
                if (flags[i] != 0) {
                    popped_replicas.push_back(std::move(data[i]));
                } else {
                    if (kept != i) {
                        data[kept] = std::move(data[i]);
                    }
                    ++kept;
                }
            }
            AccountFileReplicasRemoved(popped_replicas);
            std::destroy_n(data + kept, old_size - kept);
            if (kept == 0) {
                ::operator delete(data);
                replica_mode_ = kReplicaModeEmpty;
            } else if (kept == 1) {
                Replica survivor(std::move(data[0]));
                std::destroy_at(&data[0]);
                ::operator delete(data);
                std::construct_at(&replicas_.inline_, std::move(survivor));
                replica_mode_ = kReplicaModeInline;
            } else {
                replicas_.heap_.size = kept;
            }
            return popped_replicas;
        }

        std::vector<Replica> PopReplicas() {
            std::vector<Replica> popped_replicas;
            if (replica_mode_ == kReplicaModeEmpty) {
                return popped_replicas;
            }
            if (replica_mode_ == kReplicaModeInline) {
                popped_replicas.reserve(1);
                // No-throw from this point on.
                AccountFileReplicasRemoved({&replicas_.inline_, 1});
                popped_replicas.push_back(std::move(replicas_.inline_));
                std::destroy_at(&replicas_.inline_);
                replica_mode_ = kReplicaModeEmpty;
                return popped_replicas;
            }
            Replica* data = replicas_.heap_.data;
            const uint32_t count = replicas_.heap_.size;
            popped_replicas.reserve(count);
            // No-throw from this point on.
            AccountFileReplicasRemoved({data, count});
            for (uint32_t i = 0; i < count; ++i) {
                popped_replicas.push_back(std::move(data[i]));
            }
            std::destroy_n(data, count);
            ::operator delete(data);
            replica_mode_ = kReplicaModeEmpty;
            return popped_replicas;
        }

        size_t EraseReplicas(
            const std::function<bool(const Replica&)>& pred_fn) {
            if (replica_mode_ == kReplicaModeEmpty) {
                return 0;
            }
            if (replica_mode_ == kReplicaModeInline) {
                if (!pred_fn(replicas_.inline_)) {
                    return 0;
                }
                AccountFileReplicasRemoved({&replicas_.inline_, 1});
                std::destroy_at(&replicas_.inline_);
                replica_mode_ = kReplicaModeEmpty;
                return 1;
            }

            Replica* data = replicas_.heap_.data;
            const uint32_t old_size = replicas_.heap_.size;
            // Pass 1: evaluate pred_fn without mutating state (strong
            // exception safety, zero heap allocation for <= 16 replicas).
            uint8_t stack_flags[16];
            std::vector<uint8_t> heap_flags;
            uint8_t* flags = stack_flags;
            if (old_size > sizeof(stack_flags)) {
                heap_flags.resize(old_size);
                flags = heap_flags.data();
            }
            uint32_t erase_count = 0;
            for (uint32_t i = 0; i < old_size; ++i) {
                const bool match = pred_fn(data[i]);
                flags[i] = match ? 1u : 0u;
                erase_count += match ? 1u : 0u;
            }
            if (erase_count == 0) {
                return 0;
            }

            // Pass 2: 100% noexcept in-place accounting, compaction,
            // destruction, and heap->inline shrink (no temp vector allocation).
            int64_t file_delta = 0;
            uint32_t kept = 0;
            for (uint32_t i = 0; i < old_size; ++i) {
                if (flags[i] != 0) {
                    if (data[i].status() != ReplicaStatus::UNDEFINED) {
                        if (data[i].is_disk_replica()) {
                            file_delta += static_cast<int64_t>(
                                data[i].get_disk_object_size());
                        } else if (data[i].is_local_disk_replica()) {
                            file_delta += static_cast<int64_t>(size);
                        }
                    }
                } else {
                    if (kept != i) {
                        data[kept] = std::move(data[i]);
                    }
                    ++kept;
                }
            }
            if (file_delta > 0) {
                MasterMetricManager::instance().dec_allocated_file_size(
                    file_delta);
            }
            std::destroy_n(data + kept, old_size - kept);
            if (kept == 0) {
                ::operator delete(data);
                replica_mode_ = kReplicaModeEmpty;
            } else if (kept == 1) {
                Replica survivor(std::move(data[0]));
                std::destroy_at(&data[0]);
                ::operator delete(data);
                std::construct_at(&replicas_.inline_, std::move(survivor));
                replica_mode_ = kReplicaModeInline;
            } else {
                replicas_.heap_.size = kept;
            }
            return erase_count;
        }

        size_t EraseReplicas() noexcept {
            const size_t count = CountReplicas();
            if (count == 0) {
                return 0;
            }
            AccountFileReplicasRemoved(GetAllReplicas());
            DestroyReplicas();
            return count;
        }

        size_t VisitReplicas(const std::function<bool(const Replica&)>& pred_fn,
                             const std::function<void(Replica&)>& visit_fn) {
            size_t num_visited = 0;

            for (auto& replica : MutableReplicas()) {
                if (pred_fn(replica)) {
                    visit_fn(replica);
                    num_visited++;
                }
            }

            return num_visited;
        }

        size_t VisitReplicas(
            const std::function<bool(const Replica&)>& pred_fn,
            const std::function<void(const Replica&)>& visit_fn) const {
            size_t num_visited = 0;

            for (const auto& replica : GetAllReplicas()) {
                if (pred_fn(replica)) {
                    visit_fn(replica);
                    num_visited++;
                }
            }

            return num_visited;
        }

        bool HasReplica(
            const std::function<bool(const Replica&)>& pred_fn) const {
            const auto reps = GetAllReplicas();
            return std::any_of(reps.begin(), reps.end(), pred_fn);
        }

        bool AllReplicas(
            const std::function<bool(const Replica&)>& pred_fn) const {
            const auto reps = GetAllReplicas();
            return std::all_of(reps.begin(), reps.end(), pred_fn);
        }

        size_t CountReplicas(
            const std::function<bool(const Replica&)>& pred_fn) const {
            const auto reps = GetAllReplicas();
            return std::count_if(reps.begin(), reps.end(), pred_fn);
        }

        size_t CountReplicas() const noexcept {
            if (replica_mode_ == kReplicaModeEmpty) {
                return 0;
            }
            if (replica_mode_ == kReplicaModeInline) {
                return 1;
            }
            return replicas_.heap_.size;
        }

        std::span<const Replica> GetAllReplicas() const noexcept {
            if (replica_mode_ == kReplicaModeEmpty) {
                return {};
            }
            if (replica_mode_ == kReplicaModeInline) {
                return {&replicas_.inline_, 1};
            }
            return {replicas_.heap_.data, replicas_.heap_.size};
        }

        std::optional<ReplicaStatus> HasDiffRepStatus(
            ReplicaStatus status) const {
            for (const auto& replica : GetAllReplicas()) {
                if (replica.status() != status) {
                    return replica.status();
                }
            }
            return {};
        }

        Replica* GetFirstReplica(
            const std::function<bool(const Replica&)>& pred_fn) {
            auto reps = MutableReplicas();
            const auto it = std::find_if(reps.begin(), reps.end(), pred_fn);
            return it != reps.end() ? &(*it) : nullptr;
        }

        Replica* GetReplicaByID(const ReplicaID& id) {
            return GetFirstReplica(
                [&id](const Replica& replica) { return replica.id() == id; });
        }

        bool EraseReplicaByID(const ReplicaID& id) {
            auto num_erased = EraseReplicas(
                [&id](const Replica& replica) { return replica.id() == id; });
            return num_erased > 0;
        }

        size_t EraseReplica(ReplicaType replica_type) {
            return EraseReplicas([replica_type](const Replica& replica) {
                if (replica_type == ReplicaType::ALL) {
                    return replica.is_memory_replica() ||
                           replica.is_nof_replica() || replica.is_dfs_replica();
                }
                return replica.type() == replica_type;
            });
        }

        bool HasMemReplica() const {
            return HasReplica(&Replica::fn_is_memory_replica);
        }

        bool HasNoFReplica() const {
            return HasReplica(&Replica::fn_is_nof_replica);
        }

        size_t GetMemReplicaCount() const {
            return CountReplicas(&Replica::fn_is_memory_replica);
        }

        size_t GetNoFReplicaCount() const {
            return CountReplicas(&Replica::fn_is_nof_replica);
        }

        Replica* GetReplicaBySegmentName(const std::string& segment_name) {
            return GetFirstReplica([&segment_name](const Replica& replica) {
                auto names = replica.get_segment_names();
                for (auto& name_opt : names) {
                    if (name_opt == segment_name) {
                        return true;
                    }
                }
                return false;
            });
        }

        // Grant an ordinary read lease with timeout as now() + ttl. Soft-pin
        // lifetime is intentionally independent from reads.
        // Returns the lease before and after (a lease into a later cell
        // moves the object in its memory list: ObjectMap::TouchOnLeaseGrant).
        std::pair<std::chrono::system_clock::time_point,
                  std::chrono::system_clock::time_point>
        GrantReadLease(const uint64_t ttl) const {
            SpinLocker locker(&lock);
            std::chrono::system_clock::time_point now =
                std::chrono::system_clock::now();
            const auto before = lease_timeout;
            lease_timeout =
                std::max(lease_timeout, now + std::chrono::milliseconds(ttl));
            return {before, lease_timeout};
        }

        bool NeedsReadLeaseRefresh(const uint64_t ttl) const {
            SpinLocker locker(&lock);
            const auto now = std::chrono::system_clock::now();
            return lease_timeout <= now + std::chrono::milliseconds(ttl / 2);
        }

        // Check if the lease has expired
        bool IsLeaseExpired() const {
            SpinLocker locker(&lock);
            return std::chrono::system_clock::now() >= lease_timeout;
        }

        // Check if the lease has expired
        bool IsLeaseExpired(std::chrono::system_clock::time_point& now) const {
            SpinLocker locker(&lock);
            return now >= lease_timeout;
        }

        std::chrono::system_clock::time_point ReadLeaseTimeout() const {
            SpinLocker locker(&lock);
            return lease_timeout;
        }

        SoftPinEvaluation EvaluateSoftPin(
            const std::chrono::system_clock::time_point& now) const {
            if (!rare_) {
                return {};
            }
            SpinLocker locker(&lock);
            auto& soft_pin_timeout = rare_->soft_pin_timeout;
            if (soft_pin_timeout && now >= *soft_pin_timeout) {
                const auto removed_deadline = *soft_pin_timeout;
                soft_pin_timeout.reset();
                return {.active = false,
                        .metric_delta = -1,
                        .removed_deadline = removed_deadline,
                        .deadline_to_index = std::nullopt};
            }
            return {.active = soft_pin_timeout.has_value(),
                    .metric_delta = 0,
                    .removed_deadline = std::nullopt,
                    .deadline_to_index = std::nullopt};
        }

        bool ExpireSoftPinIfDeadlineMatches(
            const std::chrono::system_clock::time_point& expected_deadline,
            const std::chrono::system_clock::time_point& now) const {
            if (!rare_) {
                return false;
            }
            SpinLocker locker(&lock);
            auto& soft_pin_timeout = rare_->soft_pin_timeout;
            if (!soft_pin_timeout || *soft_pin_timeout != expected_deadline ||
                now < expected_deadline) {
                return false;
            }
            soft_pin_timeout.reset();
            return true;
        }

        static std::chrono::system_clock::time_point ComputeSoftPinDeadline(
            const std::chrono::system_clock::time_point& now, uint64_t ttl_ms) {
            using Milliseconds = std::chrono::milliseconds;
            using MillisecondsRep = Milliseconds::rep;
            const auto max_time = std::chrono::system_clock::time_point::max();
            if (ttl_ms > static_cast<uint64_t>(
                             std::numeric_limits<MillisecondsRep>::max())) {
                return max_time;
            }
            const auto remaining_ms =
                std::chrono::duration_cast<Milliseconds>(max_time - now)
                    .count();
            if (remaining_ms < 0 ||
                ttl_ms > static_cast<uint64_t>(remaining_ms)) {
                return max_time;
            }
            const auto ttl = Milliseconds(static_cast<MillisecondsRep>(ttl_ms));
            return now + ttl;
        }

        std::optional<std::chrono::system_clock::time_point>
        GetCommittedSoftPinTimeout() const {
            if (!rare_) {
                return std::nullopt;
            }
            SpinLocker locker(&lock);
            return rare_->soft_pin_timeout;
        }

        void SetSoftPinTimeoutForTest(
            std::optional<std::chrono::system_clock::time_point> deadline) {
            if (!deadline.has_value()) {
                if (!rare_) {
                    return;
                }
                SpinLocker locker(&lock);
                rare_->soft_pin_timeout.reset();
                return;
            }
            auto& rare = EnsureRareFields();
            SpinLocker locker(&lock);
            rare.soft_pin_timeout = deadline;
        }

        bool HasRareFieldsForTest() const noexcept { return rare_ != nullptr; }

        void BeginSoftPinAction(PendingSoftPinMap& pending_map,
                                const std::string& key,
                                const ResolvedSoftPinRequest& request,
                                std::vector<ReplicaID> eligible_replica_ids) {
            if (request.action == SoftPinAction::PRESERVE &&
                !GetCommittedSoftPinTimeout().has_value()) {
                if (HasPendingSoftPin()) {
                    pending_map.erase(key);
                    SetHasPendingSoftPin(false);
                }
                return;
            }
            pending_map[key] = PendingSoftPinAction{
                request.action, request.ttl_ms, std::move(eligible_replica_ids)};
            SetHasPendingSoftPin(true);
        }

        bool PendingSoftPinOwnsReplica(const PendingSoftPinMap& pending_map,
                                       const std::string& key,
                                       ReplicaID replica_id) const {
            if (!HasPendingSoftPin()) {
                return false;
            }
            auto it = pending_map.find(key);
            if (it == pending_map.end()) {
                return false;
            }
            const auto& eligible = it->second.eligible_replica_ids;
            return std::find(eligible.begin(), eligible.end(), replica_id) !=
                   eligible.end();
        }

        void ClearPendingSoftPinAction(PendingSoftPinMap& pending_map,
                                       const std::string& key) {
            if (!HasPendingSoftPin()) {
                return;
            }
            pending_map.erase(key);
            SetHasPendingSoftPin(false);
        }

        SoftPinEvaluation CommitPendingSoftPin(
            PendingSoftPinMap& pending_map, const std::string& key,
            const std::chrono::system_clock::time_point& now) {
            if (!HasPendingSoftPin()) {
                return EvaluateSoftPin(now);
            }
            auto it = pending_map.find(key);
            SetHasPendingSoftPin(false);
            if (it == pending_map.end()) {
                return EvaluateSoftPin(now);
            }

            const PendingSoftPinAction pending = std::move(it->second);
            pending_map.erase(it);

            if (pending.action == SoftPinAction::ENABLE &&
                pending.ttl_ms > 0) {
                EnsureRareFields();
            }
            if (!rare_) {
                return {};
            }

            SpinLocker locker(&lock);
            auto& soft_pin_timeout = rare_->soft_pin_timeout;
            int metric_delta = 0;
            std::optional<std::chrono::system_clock::time_point>
                removed_deadline;
            std::optional<std::chrono::system_clock::time_point>
                deadline_to_index;
            if (soft_pin_timeout && now >= *soft_pin_timeout) {
                removed_deadline = *soft_pin_timeout;
                soft_pin_timeout.reset();
                --metric_delta;
            }

            switch (pending.action) {
                case SoftPinAction::PRESERVE:
                    break;
                case SoftPinAction::ENABLE:
                    if (pending.ttl_ms == 0) {
                        if (soft_pin_timeout) {
                            removed_deadline = *soft_pin_timeout;
                            soft_pin_timeout.reset();
                            --metric_delta;
                        }
                    } else {
                        if (!soft_pin_timeout) {
                            ++metric_delta;
                        }
                        soft_pin_timeout =
                            ComputeSoftPinDeadline(now, pending.ttl_ms);
                        deadline_to_index = soft_pin_timeout;
                        // Upserting the latest registration supersedes any
                        // expired or previously active deadline.
                        removed_deadline.reset();
                    }
                    break;
                case SoftPinAction::DISABLE:
                    if (soft_pin_timeout) {
                        removed_deadline = *soft_pin_timeout;
                        soft_pin_timeout.reset();
                        --metric_delta;
                    }
                    break;
            }
            return {.active = soft_pin_timeout.has_value(),
                    .metric_delta = metric_delta,
                    .removed_deadline = removed_deadline,
                    .deadline_to_index = deadline_to_index};
        }

        void ClearPendingSoftPinIfNoViableReplica(
            PendingSoftPinMap& pending_map, const std::string& key) {
            if (!HasPendingSoftPin()) {
                return;
            }
            auto it = pending_map.find(key);
            if (it == pending_map.end()) {
                SetHasPendingSoftPin(false);
                return;
            }
            const auto& eligible = it->second.eligible_replica_ids;
            const auto reps = GetAllReplicas();
            const bool has_viable_replica =
                std::any_of(reps.begin(), reps.end(),
                            [&eligible](const Replica& replica) {
                                const bool belongs_to_write =
                                    std::find(eligible.begin(), eligible.end(),
                                              replica.id()) != eligible.end();
                                const bool valid_handle =
                                    !replica.has_invalid_mem_handle() &&
                                    !replica.has_invalid_nof_handle();
                                return belongs_to_write &&
                                       replica.is_processing() && valid_handle;
                            });
            if (!has_viable_replica) {
                pending_map.erase(it);
                SetHasPendingSoftPin(false);
            }
        }

        // Check if the metadata is valid
        // Valid means it has at least one valid replica and size is greater
        // than 0
        bool IsValid() const {
            return size > 0 && HasReplica([](const Replica& replica) {
                       return !replica.is_memory_replica() ||
                              !replica.has_invalid_mem_handle();
                   });
        }

        std::vector<std::string> GetReplicaSegmentNames() const {
            std::vector<std::string> segment_names;
            for (const auto& replica : GetAllReplicas()) {
                const auto& segment_name_options = replica.get_segment_names();
                for (const auto& segment_name_opt : segment_name_options) {
                    if (segment_name_opt.has_value()) {
                        segment_names.push_back(segment_name_opt.value());
                    }
                }
            }
            return segment_names;
        }

       private:
        struct HeapReplicas {
            Replica* data;
            uint32_t size;
            uint32_t cap;
        };

        union ReplicaStorage {
            ReplicaStorage() noexcept : heap_{nullptr, 0, 0} {}
            ~ReplicaStorage() noexcept {}
            Replica inline_;
            HeapReplicas heap_;
        };

        std::span<Replica> MutableReplicas() noexcept {
            if (replica_mode_ == kReplicaModeEmpty) {
                return {};
            }
            if (replica_mode_ == kReplicaModeInline) {
                return {&replicas_.inline_, 1};
            }
            return {replicas_.heap_.data, replicas_.heap_.size};
        }

        void AccountFileReplicasAdded(
            std::span<const Replica> added) const noexcept {
            int64_t delta = 0;
            for (const auto& replica : added) {
                if (replica.status() == ReplicaStatus::UNDEFINED) {
                    continue;
                }
                if (replica.is_disk_replica()) {
                    delta +=
                        static_cast<int64_t>(replica.get_disk_object_size());
                } else if (replica.is_local_disk_replica()) {
                    delta += static_cast<int64_t>(size);
                }
            }
            if (delta > 0) {
                MasterMetricManager::instance().inc_allocated_file_size(delta);
            }
        }

        void AccountFileReplicasRemoved(
            std::span<const Replica> removed) const noexcept {
            int64_t delta = 0;
            for (const auto& replica : removed) {
                if (replica.status() == ReplicaStatus::UNDEFINED) {
                    continue;
                }
                if (replica.is_disk_replica()) {
                    delta +=
                        static_cast<int64_t>(replica.get_disk_object_size());
                } else if (replica.is_local_disk_replica()) {
                    delta += static_cast<int64_t>(size);
                }
            }
            if (delta > 0) {
                MasterMetricManager::instance().dec_allocated_file_size(delta);
            }
        }

        void DestroyReplicas() noexcept {
            if (replica_mode_ == kReplicaModeInline) {
                std::destroy_at(&replicas_.inline_);
            } else if (replica_mode_ == kReplicaModeHeap) {
                std::destroy_n(replicas_.heap_.data, replicas_.heap_.size);
                ::operator delete(replicas_.heap_.data);
            }
            replica_mode_ = kReplicaModeEmpty;
        }

        void AddReplica(Replica&& replica) {
            replica.intern_local_disk();
            if (replica_mode_ == kReplicaModeEmpty) {
                AccountFileReplicasAdded({&replica, 1});
                std::construct_at(&replicas_.inline_, std::move(replica));
                replica_mode_ = kReplicaModeInline;
                return;
            }
            const uint32_t old_count = static_cast<uint32_t>(CountReplicas());
            const uint32_t new_count = old_count + 1;
            if (replica_mode_ == kReplicaModeHeap &&
                new_count <= replicas_.heap_.cap) {
                AccountFileReplicasAdded({&replica, 1});
                std::construct_at(&replicas_.heap_.data[old_count],
                                  std::move(replica));
                replicas_.heap_.size = new_count;
                return;
            }
            const uint32_t old_cap =
                replica_mode_ == kReplicaModeHeap ? replicas_.heap_.cap : 0;
            const uint32_t new_cap =
                std::max<uint32_t>(new_count, old_cap * 2u);
            Replica* new_buf = static_cast<Replica*>(
                ::operator new(static_cast<size_t>(new_cap) * sizeof(Replica)));
            AccountFileReplicasAdded({&replica, 1});
            uint32_t out = 0;
            if (replica_mode_ == kReplicaModeInline) {
                std::construct_at(&new_buf[out++], std::move(replicas_.inline_));
                std::destroy_at(&replicas_.inline_);
            } else if (replica_mode_ == kReplicaModeHeap) {
                Replica* old_buf = replicas_.heap_.data;
                for (uint32_t i = 0; i < old_count; ++i) {
                    std::construct_at(&new_buf[out++], std::move(old_buf[i]));
                }
                std::destroy_n(old_buf, old_count);
                ::operator delete(old_buf);
            }
            std::construct_at(&new_buf[out++], std::move(replica));
            std::construct_at(&replicas_.heap_,
                              HeapReplicas{new_buf, new_count, new_cap});
            replica_mode_ = kReplicaModeHeap;
        }

        // Replicas are added through the ObjectMap holding the object, which
        // keeps its memory index (ObjectMap::AddReplicas).
        void AddReplicas(std::vector<Replica>&& replicas) {
            if (replicas.empty()) {
                return;
            }
            for (auto& replica : replicas) {
                replica.intern_local_disk();
            }

            const uint32_t add_count = static_cast<uint32_t>(replicas.size());
            if (replica_mode_ == kReplicaModeEmpty && add_count == 1) {
                AccountFileReplicasAdded(replicas);
                std::construct_at(&replicas_.inline_, std::move(replicas[0]));
                replica_mode_ = kReplicaModeInline;
                return;
            }

            const uint32_t old_count = static_cast<uint32_t>(CountReplicas());
            const uint32_t new_count = old_count + add_count;

            if (replica_mode_ == kReplicaModeHeap &&
                new_count <= replicas_.heap_.cap) {
                AccountFileReplicasAdded(replicas);
                Replica* dst = replicas_.heap_.data + old_count;
                for (uint32_t i = 0; i < add_count; ++i) {
                    std::construct_at(&dst[i], std::move(replicas[i]));
                }
                replicas_.heap_.size = new_count;
                return;
            }

            const uint32_t old_cap =
                replica_mode_ == kReplicaModeHeap ? replicas_.heap_.cap : 0;
            const uint32_t new_cap =
                std::max<uint32_t>(new_count, old_cap * 2u);
            Replica* new_buf = static_cast<Replica*>(
                ::operator new(static_cast<size_t>(new_cap) * sizeof(Replica)));

            // No-throw from this point on: Replica move ctor is noexcept.
            AccountFileReplicasAdded(replicas);
            uint32_t out = 0;
            if (replica_mode_ == kReplicaModeInline) {
                std::construct_at(&new_buf[out++], std::move(replicas_.inline_));
                std::destroy_at(&replicas_.inline_);
            } else if (replica_mode_ == kReplicaModeHeap) {
                Replica* old_buf = replicas_.heap_.data;
                for (uint32_t i = 0; i < old_count; ++i) {
                    std::construct_at(&new_buf[out++], std::move(old_buf[i]));
                }
                std::destroy_n(old_buf, old_count);
                ::operator delete(old_buf);
            }
            for (uint32_t i = 0; i < add_count; ++i) {
                std::construct_at(&new_buf[out++], std::move(replicas[i]));
            }
            std::construct_at(&replicas_.heap_,
                              HeapReplicas{new_buf, new_count, new_cap});
            replica_mode_ = kReplicaModeHeap;
        }

        // Use the accessors to visit and modify the replicas.
        ReplicaStorage replicas_;
    };

    static_assert(alignof(Replica) <= __STDCPP_DEFAULT_NEW_ALIGNMENT__,
                  "Replica alignment must not require over-aligned ::operator new");
    static_assert(sizeof(ObjectMetadata) <= 80,
                  "ObjectMetadata must stay <= 80 bytes so std::unordered_map "
                  "nodes fit within the 128-byte jemalloc size class");

    // A tenant's objects by key, with a list of those holding a memory
    // replica (docs/source/design/store/master-memory-object-index.md,
    // master-memory-eviction-lease-lru.md): memory eviction walks the list,
    // not the map, most of whose objects hold only disk replicas.
    //
    // The list has every object of the map that holds a memory replica. It
    // may keep, until the next memory eviction of the shard drops it, one
    // that no longer does: removing replicas does not update it. An object
    // leaves the list before it leaves the map, so an entry never dangles:
    // the map is private here, erase, extract and clear go through this
    // class, and so does adding replicas (ObjectMetadata::AddReplicas is
    // private). Entries point at the map's nodes, which stay where they are
    // through rehashes and moves of the map.
    //
    // The objects are in three lists of nodes in a pool, linked by pool
    // index: lru_, in the order they got their memory replica or were last
    // touched (TouchOnLeaseGrant), oldest at the head; pinned_, the
    // hard-pinned objects; and pending_, the objects memory eviction found
    // it could not evict yet (MoveToPending), until they go back to lru_
    // (ReturnFromPending). An object's memory_index_slot_ holds its list and
    // pool index; growing the pool moves the nodes but changes no index.
    // Guarded like the map, by its shard's lock. Under the shard's shared
    // lock the lists are relinked under lru_lock_, a leaf lock (a read's
    // touch, a soft pin's expiry); what holds the shard exclusively relinks
    // them without it (no read runs meanwhile), and alone allocates or frees
    // nodes.
    class ObjectMap {
       public:
        using Map = std::unordered_map<std::string, ObjectMetadata>;
        using key_type = Map::key_type;
        using mapped_type = Map::mapped_type;
        using value_type = Map::value_type;
        using size_type = Map::size_type;
        using iterator = Map::iterator;
        using const_iterator = Map::const_iterator;
        using node_type = Map::node_type;
        using insert_return_type = Map::insert_return_type;
        using TimePoint = std::chrono::system_clock::time_point;

        // A read moves an object to the tail of the list only once its lease
        // moves into a later cell of this width: a hot object takes
        // lru_lock_ about once a cell, however often it is read.
        static constexpr int64_t kLeaseCellSeconds = 10;

        ObjectMap() = default;
        ObjectMap(ObjectMap&& other) noexcept
            : map_(std::move(other.map_)),
              pool_(std::move(other.pool_)),
              free_head_(std::exchange(other.free_head_, kNil)),
              lru_(std::exchange(other.lru_, List{})),
              pinned_(std::exchange(other.pinned_, List{})),
              pending_(std::exchange(other.pending_, List{})) {
            other.map_.clear();
            other.pool_.clear();
        }
        ObjectMap& operator=(ObjectMap&& other) noexcept {
            if (this != &other) {
                map_ = std::move(other.map_);
                pool_ = std::move(other.pool_);
                free_head_ = std::exchange(other.free_head_, kNil);
                lru_ = std::exchange(other.lru_, List{});
                pinned_ = std::exchange(other.pinned_, List{});
                pending_ = std::exchange(other.pending_, List{});
                other.map_.clear();
                other.pool_.clear();
            }
            return *this;
        }
        ObjectMap(const ObjectMap&) = delete;
        ObjectMap& operator=(const ObjectMap&) = delete;

        iterator begin() noexcept { return map_.begin(); }
        iterator end() noexcept { return map_.end(); }
        const_iterator begin() const noexcept { return map_.begin(); }
        const_iterator end() const noexcept { return map_.end(); }
        const_iterator cbegin() const noexcept { return map_.cbegin(); }
        const_iterator cend() const noexcept { return map_.cend(); }
        iterator find(const key_type& key) { return map_.find(key); }
        const_iterator find(const key_type& key) const {
            return map_.find(key);
        }
        bool contains(const key_type& key) const { return map_.contains(key); }
        mapped_type& at(const key_type& key) { return map_.at(key); }
        const mapped_type& at(const key_type& key) const {
            return map_.at(key);
        }
        size_type count(const key_type& key) const { return map_.count(key); }
        size_type size() const noexcept { return map_.size(); }
        bool empty() const noexcept { return map_.empty(); }
        size_type bucket_count() const noexcept { return map_.bucket_count(); }
        float load_factor() const noexcept { return map_.load_factor(); }
        float max_load_factor() const noexcept {
            return map_.max_load_factor();
        }
        void max_load_factor(float ml) { map_.max_load_factor(ml); }
        void rehash(size_type count) { map_.rehash(count); }
        void reserve(size_type count) { map_.reserve(count); }

        template <class... Args>
        std::pair<iterator, bool> emplace(Args&&... args) {
            auto result = map_.emplace(std::forward<Args>(args)...);
            if (result.second) {
                SyncMemoryIndex(*result.first);
            }
            return result;
        }
        template <class... Args>
        std::pair<iterator, bool> try_emplace(const key_type& key,
                                              Args&&... args) {
            auto result = map_.try_emplace(key, std::forward<Args>(args)...);
            if (result.second) {
                SyncMemoryIndex(*result.first);
            }
            return result;
        }
        // A node extracted from a map: from an ObjectMap it left the list
        // then. Just inserted, it is in no list of this map.
        insert_return_type insert(node_type&& node) {
            auto result = map_.insert(std::move(node));
            if (result.inserted) {
                result.position->second.memory_index_slot_ =
                    ObjectMetadata::kNotIndexed;
                SyncMemoryIndex(*result.position);
            }
            return result;
        }

        iterator erase(iterator pos) {
            Unindex(*pos);
            return map_.erase(pos);
        }
        iterator erase(const_iterator pos) {
            // The map is not const: its nodes are not either.
            Unindex(const_cast<value_type&>(*pos));
            return map_.erase(pos);
        }
        iterator erase(const_iterator first, const_iterator last) {
            for (auto it = first; it != last; ++it) {
                Unindex(const_cast<value_type&>(*it));
            }
            return map_.erase(first, last);
        }
        size_type erase(const key_type& key) {
            auto it = map_.find(key);
            if (it == map_.end()) {
                return 0;
            }
            erase(it);
            return 1;
        }
        node_type extract(const_iterator pos) {
            Unindex(const_cast<value_type&>(*pos));
            return map_.extract(pos);
        }
        node_type extract(const key_type& key) {
            auto it = map_.find(key);
            if (it == map_.end()) {
                return node_type{};
            }
            return extract(const_iterator(it));
        }
        void clear() noexcept {
            pool_.clear();
            free_head_ = kNil;
            lru_ = List{};
            pinned_ = List{};
            pending_ = List{};
            map_.clear();
        }

        // Adds replicas to the object at `it`, which joins the memory list
        // if one of them is a memory replica.
        void AddReplicas(iterator it, std::vector<Replica>&& replicas) {
            it->second.AddReplicas(std::move(replicas));
            SyncMemoryIndex(*it);
        }
        // For a caller that has only the object: replicas none of which is
        // a memory replica, so they do not change whether it is listed.
        static void AddNonMemoryReplicas(ObjectMetadata& metadata,
                                         std::vector<Replica>&& replicas) {
            for (const auto& replica : replicas) {
                CHECK(!replica.is_memory_replica())
                    << "a memory replica must be added through "
                       "ObjectMap::AddReplicas";
            }
            metadata.AddReplicas(std::move(replicas));
        }

        static void AddNonMemoryReplica(ObjectMetadata& metadata,
                                        Replica&& replica) {
            DCHECK(!replica.is_memory_replica())
                << "a memory replica must be added through "
                   "ObjectMap::AddReplicas";
            metadata.AddReplica(std::move(replica));
        }

        // Brings the lists up to date with the object's replicas: in one if
        // it holds a memory replica, in none if not. O(1).
        void SyncMemoryIndex(value_type& node) {
            const bool holds = node.second.HoldsMemoryReplica();
            const bool indexed =
                node.second.memory_index_slot_ != ObjectMetadata::kNotIndexed;
            if (holds && !indexed) {
                Index(node);
            } else if (!holds && indexed) {
                Unindex(node);
            }
        }

        // The objects listed: those holding a memory replica, and maybe some
        // that no longer do.
        size_t memory_object_count() const noexcept {
            return static_cast<size_t>(lru_.size) + pinned_.size +
                   pending_.size;
        }
        size_t lru_size() const noexcept { return lru_.size; }
        size_t pending_size() const noexcept { return pending_.size; }

        // Visits every listed object: lru_ from its head (the oldest), then
        // the hard-pinned ones, then the pending ones. `f` may drop the
        // object it is given from its list (SyncMemoryIndex, erase), no
        // other.
        template <class F>
        void ForEachMemoryObject(F&& f) {
            for (List* list :
                 std::array<List*, 3>{&lru_, &pinned_, &pending_}) {
                for (uint32_t i = list->head; i != kNil;) {
                    const uint32_t next = pool_[i].next;
                    f(*pool_[i].node);
                    i = next;
                }
            }
        }
        template <class F>
        void ForEachMemoryObject(F&& f) const {
            for (const List* list :
                 std::array<const List*, 3>{&lru_, &pinned_, &pending_}) {
                for (uint32_t i = list->head; i != kNil; i = pool_[i].next) {
                    f(static_cast<const value_type&>(*pool_[i].node));
                }
            }
        }

        // A read moved `metadata`'s lease from `before` to `after`. Once that
        // is into a later cell (kLeaseCellSeconds), the object goes to the
        // tail of lru_, so the list keeps the objects in lease order within
        // about a cell. A first lease (from the epoch) moves it too: after a
        // promotion every object's lease is the epoch and the list is in
        // write order, and the objects read since go behind those that were
        // not. An object in pinned_ or pending_ stays where it is. Under the
        // shard's lock, shared or exclusive. Returns whether it took
        // lru_lock_; sets `waited` if another thread held it then.
        bool TouchOnLeaseGrant(const ObjectMetadata& metadata, TimePoint before,
                               TimePoint after,
                               bool& waited) const NO_THREAD_SAFETY_ANALYSIS {
            const uint32_t slot = LoadSlot(metadata);
            if (slot == ObjectMetadata::kNotIndexed ||
                ListOf(slot) != kLruList) {
                return false;
            }
            if (before != TimePoint{} &&
                LeaseCell(after) <= LeaseCell(before)) {
                return false;
            }
            if (!lru_lock_.try_lock()) {
                waited = true;
                lru_lock_.lock();
            }
            // Read again under the lock: another thread may have moved it
            // to pending_ meanwhile (a pending move takes the lock too).
            const uint32_t now_slot = LoadSlot(metadata);
            if (now_slot != ObjectMetadata::kNotIndexed &&
                ListOf(now_slot) == kLruList) {
                const uint32_t i = IndexOf(now_slot);
                if (lru_.tail != i) {
                    Unlink(lru_, i);
                    Append(lru_, i);
                }
            }
            lru_lock_.unlock();
            return true;
        }

        // Where an object is filed.
        bool InLru(const ObjectMetadata& metadata) const {
            const uint32_t slot = LoadSlot(metadata);
            return slot != ObjectMetadata::kNotIndexed &&
                   ListOf(slot) == kLruList;
        }
        bool IsPending(const ObjectMetadata& metadata) const {
            const uint32_t slot = LoadSlot(metadata);
            return slot != ObjectMetadata::kNotIndexed &&
                   ListOf(slot) == kPendingList;
        }

        // The object at the head of lru_ (the oldest) or of pending_, or
        // null. Under the shard's exclusive lock (a read may move the head
        // under the shared one).
        value_type* LruHead() const {
            return lru_.head == kNil ? nullptr : pool_[lru_.head].node;
        }
        value_type* PendingHead() const {
            return pending_.head == kNil ? nullptr : pool_[pending_.head].node;
        }
        // The object after `node` in its list, or null. Under the shard's
        // exclusive lock.
        value_type* NextInList(const value_type& node) const {
            const uint32_t next =
                pool_[IndexOf(node.second.memory_index_slot_)].next;
            return next == kNil ? nullptr : pool_[next].node;
        }
        // The lease of the head of lru_, or nullopt if it is empty. Under the
        // shard's lock, shared or exclusive.
        std::optional<TimePoint> LruHeadLease() const
            NO_THREAD_SAFETY_ANALYSIS {
            std::lock_guard<SpinLock> guard(lru_lock_);
            if (lru_.head == kNil) {
                return std::nullopt;
            }
            return pool_[lru_.head].node->second.ReadLeaseTimeout();
        }

        // Moves an object of lru_ to the tail of pending_: memory eviction
        // cannot evict it yet. Under the shard's exclusive lock.
        void MoveToPending(value_type& node) NO_THREAD_SAFETY_ANALYSIS {
            const uint32_t slot = node.second.memory_index_slot_;
            if (slot == ObjectMetadata::kNotIndexed ||
                ListOf(slot) != kLruList) {
                return;
            }
            std::lock_guard<SpinLock> guard(lru_lock_);
            const uint32_t i = IndexOf(slot);
            Unlink(lru_, i);
            Append(pending_, i);
            StoreSlot(node.second, MakeSlot(kPendingList, i));
        }
        // Moves an object of pending_ back to lru_: to the head if its lease
        // is no later than the head's (it is old: the next eviction takes
        // it), else to the tail. Under the shard's lock, shared or exclusive.
        // Returns whether it was in pending_.
        bool ReturnFromPending(const ObjectMetadata& metadata) const
            NO_THREAD_SAFETY_ANALYSIS {
            std::lock_guard<SpinLock> guard(lru_lock_);
            const uint32_t slot = LoadSlot(metadata);
            if (slot == ObjectMetadata::kNotIndexed ||
                ListOf(slot) != kPendingList) {
                return false;
            }
            const uint32_t i = IndexOf(slot);
            Unlink(pending_, i);
            const TimePoint lease = metadata.ReadLeaseTimeout();
            if (lru_.head == kNil ||
                lease <= pool_[lru_.head].node->second.ReadLeaseTimeout()) {
                Prepend(lru_, i);
            } else {
                Append(lru_, i);
            }
            StoreSlot(metadata, MakeSlot(kLruList, i));
            return true;
        }
        // Moves the head of pending_ to its tail, so the next recheck sees
        // another object. Under the shard's exclusive lock.
        void RotatePending() NO_THREAD_SAFETY_ANALYSIS {
            if (pending_.head == kNil || pending_.head == pending_.tail) {
                return;
            }
            std::lock_guard<SpinLock> guard(lru_lock_);
            const uint32_t i = pending_.head;
            Unlink(pending_, i);
            Append(pending_, i);
        }
        // Moves the head of lru_ to its tail (a test that sets leases by
        // hand puts the list in lease order with it). Under the shard's
        // exclusive lock.
        void MoveToLruTail(value_type& node) NO_THREAD_SAFETY_ANALYSIS {
            const uint32_t slot = node.second.memory_index_slot_;
            if (slot == ObjectMetadata::kNotIndexed ||
                ListOf(slot) != kLruList) {
                return;
            }
            std::lock_guard<SpinLock> guard(lru_lock_);
            const uint32_t i = IndexOf(slot);
            if (lru_.tail != i) {
                Unlink(lru_, i);
                Append(lru_, i);
            }
        }

        // The keys of lru_ (or pending_), head first; for tests.
        std::vector<std::string> MemoryListKeys(bool pending = false) const
            NO_THREAD_SAFETY_ANALYSIS {
            std::lock_guard<SpinLock> guard(lru_lock_);
            const List& list = pending ? pending_ : lru_;
            std::vector<std::string> keys;
            for (uint32_t i = list.head; i != kNil; i = pool_[i].next) {
                keys.push_back(pool_[i].node->first);
            }
            return keys;
        }

        // Whether the lists are what the map says they should be: every
        // object holding a memory replica in the list its pinning says, at
        // the node its slot records, the lists linked both ways, and no other
        // node in use. Walks the whole map; for tests.
        bool MemoryIndexConsistent() const NO_THREAD_SAFETY_ANALYSIS {
            std::lock_guard<SpinLock> guard(lru_lock_);
            size_t linked = 0;
            for (uint32_t id : {kLruList, kPinnedList, kPendingList}) {
                const List* list = &ListRef(id);
                uint32_t prev = kNil;
                uint32_t count = 0;
                for (uint32_t i = list->head; i != kNil; i = pool_[i].next) {
                    if (i >= pool_.size() || pool_[i].prev != prev ||
                        pool_[i].node == nullptr || ++count > pool_.size()) {
                        return false;
                    }
                    const value_type* node = pool_[i].node;
                    auto it = map_.find(node->first);
                    if (it == map_.end() || &*it != node ||
                        node->second.memory_index_slot_ != MakeSlot(id, i) ||
                        node->second.IsHardPinned() != (id == kPinnedList)) {
                        return false;
                    }
                    prev = i;
                }
                if (list->tail != prev || list->size != count) {
                    return false;
                }
                linked += count;
            }
            size_t indexed = 0;
            for (const auto& node : map_) {
                const uint32_t slot = node.second.memory_index_slot_;
                if (slot == ObjectMetadata::kNotIndexed) {
                    if (node.second.HoldsMemoryReplica()) {
                        return false;
                    }
                    continue;
                }
                const uint32_t i = IndexOf(slot);
                if (i >= pool_.size() || pool_[i].node != &node) {
                    return false;
                }
                ++indexed;
            }
            return indexed == linked;
        }

       private:
        static constexpr uint32_t kNil = std::numeric_limits<uint32_t>::max();
        // memory_index_slot_: the list in the top two bits, the pool index
        // in the others. kNotIndexed is list 3, no list.
        static constexpr uint32_t kListShift = 30;
        static constexpr uint32_t kIndexMask = (uint32_t{1} << kListShift) - 1;
        static constexpr uint32_t kLruList = 0;
        static constexpr uint32_t kPinnedList = 1;
        static constexpr uint32_t kPendingList = 2;
        static uint32_t ListOf(uint32_t slot) { return slot >> kListShift; }
        static uint32_t IndexOf(uint32_t slot) { return slot & kIndexMask; }
        static uint32_t MakeSlot(uint32_t list, uint32_t i) {
            return (list << kListShift) | i;
        }
        // The slot as threads under the shard's shared lock see it: a
        // pending object may go back to lru_ there (under lru_lock_) while a
        // read looks at its slot. Under the exclusive lock plain accesses do.
        static uint32_t LoadSlot(const ObjectMetadata& metadata) {
            return std::atomic_ref<uint32_t>(
                       const_cast<uint32_t&>(metadata.memory_index_slot_))
                .load(std::memory_order_relaxed);
        }
        static void StoreSlot(const ObjectMetadata& metadata, uint32_t slot) {
            std::atomic_ref<uint32_t>(
                const_cast<uint32_t&>(metadata.memory_index_slot_))
                .store(slot, std::memory_order_relaxed);
        }

        struct Node {
            uint32_t prev{kNil};
            // Also the next free node while the node is free.
            uint32_t next{kNil};
            // The map's node; null while the node is free.
            value_type* node{nullptr};
        };
        struct List {
            uint32_t head{kNil};
            uint32_t tail{kNil};
            uint32_t size{0};
        };

        static int64_t LeaseCell(TimePoint t) {
            using Cell =
                std::chrono::duration<int64_t, std::ratio<kLeaseCellSeconds>>;
            return std::chrono::floor<Cell>(t.time_since_epoch()).count();
        }

        void Unlink(List& list, uint32_t i) const {
            Node& n = pool_[i];
            if (n.prev == kNil) {
                list.head = n.next;
            } else {
                pool_[n.prev].next = n.next;
            }
            if (n.next == kNil) {
                list.tail = n.prev;
            } else {
                pool_[n.next].prev = n.prev;
            }
            n.prev = kNil;
            n.next = kNil;
            --list.size;
        }
        List& ListRef(uint32_t id) const {
            return id == kLruList ? lru_
                                  : (id == kPinnedList ? pinned_ : pending_);
        }
        void Prepend(List& list, uint32_t i) const {
            Node& n = pool_[i];
            n.prev = kNil;
            n.next = list.head;
            if (list.head == kNil) {
                list.tail = i;
            } else {
                pool_[list.head].prev = i;
            }
            list.head = i;
            ++list.size;
        }
        void Append(List& list, uint32_t i) const {
            Node& n = pool_[i];
            n.prev = list.tail;
            n.next = kNil;
            if (list.tail == kNil) {
                list.head = i;
            } else {
                pool_[list.tail].next = i;
            }
            list.tail = i;
            ++list.size;
        }

        // Files the object at the tail of its list. Under the shard's
        // exclusive lock: the pool may grow.
        void Index(value_type& node) {
            uint32_t i;
            if (free_head_ != kNil) {
                i = free_head_;
                free_head_ = pool_[i].next;
            } else {
                CHECK_LT(pool_.size(), static_cast<size_t>(kIndexMask))
                    << "memory list pool full";
                i = static_cast<uint32_t>(pool_.size());
                pool_.emplace_back();
            }
            pool_[i].node = &node;
            const uint32_t list =
                node.second.IsHardPinned() ? kPinnedList : kLruList;
            Append(ListRef(list), i);
            node.second.memory_index_slot_ = MakeSlot(list, i);
        }
        void Unindex(value_type& node) {
            const uint32_t slot = node.second.memory_index_slot_;
            if (slot == ObjectMetadata::kNotIndexed) {
                return;
            }
            const uint32_t i = IndexOf(slot);
            Unlink(ListRef(ListOf(slot)), i);
            pool_[i].node = nullptr;
            pool_[i].next = free_head_;
            free_head_ = i;
            node.second.memory_index_slot_ = ObjectMetadata::kNotIndexed;
        }

        Map map_;
        // Mutable for TouchOnLeaseGrant, under lru_lock_.
        mutable std::vector<Node> pool_;
        uint32_t free_head_{kNil};
        mutable List lru_;
        mutable List pinned_;
        mutable List pending_;
        mutable SpinLock lru_lock_;
    };

    struct DynamicReplicaPending {
        UUID proposal_id{};
        UUID lease_id{};
        std::string source_segment;
        std::string target_segment;
        std::string target_domain;
        uint64_t version_epoch{0};
        int64_t expire_at_ms_epoch{0};
        UUID task_id{};
    };

    struct ReplicationTask {
        UUID client_id;
        std::chrono::system_clock::time_point start_time;
        enum class Type {
            COPY,
            MOVE,
        } type;
        ReplicaID source_id;
        std::vector<ReplicaID> replica_ids;
        uint64_t pending_quota_charge_bytes{0};
        UUID dynamic_replication_lease_id{};
        uint64_t dynamic_replication_version_epoch{0};
        bool durable_cleanup_pending{false};
    };

    // An offload of one key, queued on the mailbox of every client that
    // holds a completed MEMORY replica of it. Each such client has its own
    // source: the replica it reads from, pinned (inc_refcnt) until that
    // client reports success or failure, so the replica cannot be evicted
    // before it is on disk. A client's report releases only its own source;
    // the task is erased once no source is left. The mailbox keeps one entry
    // per key and client, so a client appears at most once in `sources`.
    struct OffloadingTask {
        struct Source {
            UUID client_id;
            ReplicaID source_id;
            // mem1_ssd2: once this client reports, its memory replica goes
            // (DropSecondMemoryReplicaLater).
            bool drop_memory_after = false;
        };
        std::vector<Source> sources;
        std::chrono::system_clock::time_point start_time;
    };

    // Tracks an in-flight LOCAL_DISK -> MEMORY copy. The source
    // LOCAL_DISK replica is refcnt-pinned for the duration of the task
    // so it cannot be evicted.
    //
    // alloc_id pins down which staged PROCESSING MEMORY replica
    enum class PromotionQueueResult {
        kQueued,
        kDisabled,
        kFrequencyRejected,
        kWatermarkRejected,
        kQueueCapRejected,
        kAlreadyInFlight,
        kMemoryReplicaPresent,
        kNoLocalDiskSource,
        kNotFound,
        kPushFailed,
    };

    enum class PromotionCandidateReason {
        kWatermark,
        kQueueCap,
        kPushFailed,
        kExecutionFailed,
    };

    struct PromotionCandidate {
        uint8_t sketch_score{0};
        std::chrono::steady_clock::time_point first_seen;
        std::chrono::steady_clock::time_point last_seen;
        std::chrono::steady_clock::time_point retry_after;
        PromotionCandidateReason last_reason{
            PromotionCandidateReason::kQueueCap};
        ErrorCode last_error{ErrorCode::OK};
        uint32_t retry_count{0};
        // Execution failures in this admission chain (AllocStart / TE-write /
        // SSD failures reported via NotifyPromotionFailure). Propagated into
        // PromotionTask at admission so the bound survives the candidate's
        // consumption; reset only when a genuinely new chain starts (fresh
        // insert with 0, e.g. after a give-up or a success).
        uint32_t execution_failures{0};
    };

    // NotifyPromotionSuccess should commit, so a concurrent Put on the
    // same key cannot be confused with ours. 0 until
    // PromotionAllocStart records the new replica.
    //
    // start_time is the reaper deadline anchor. Set at task admission
    // and reset at PromotionAllocStart so each phase (queue-wait and
    // active-transfer) gets its own full put_start_release_timeout_sec_
    // window. Without the reset a backlogged task could enter active
    // transfer with little TTL left, and the reaper could free the
    // staged replica via EraseReplicaByID mid-RDMA-write.
    //
    // holder_id is the client owning the source LOCAL_DISK segment and
    // the only one authorized to commit (NotifyPromotionSuccess) or
    // abort (NotifyPromotionFailure) the task. Without it, any client
    // knowing the key could flip the staged PROCESSING replica to
    // COMPLETE before the holder's RDMA write landed, exposing torn
    // data to readers.
    struct PromotionTask {
        ReplicaID source_id;    // the LOCAL_DISK replica being promoted
        ReplicaID alloc_id{0};  // the new MEMORY replica staged by AllocStart
        uint64_t object_size;
        uint64_t pending_quota_charge_bytes{0};
        std::chrono::system_clock::time_point start_time;
        UUID holder_id;  // owner of source LOCAL_DISK; only Notifier allowed
        // Execution failures so far in this admission chain. Read by
        // NotifyPromotionFailure before the task is erased and re-recorded as
        // execution_failures+1 until kMaxPromotionExecutionFailures. Note the
        // asymmetry with PromotionCandidate::execution_failures: admission
        // copies candidate -> task verbatim, failure re-record writes
        // task+1 -> candidate.
        uint32_t execution_failures{0};
    };

    static constexpr size_t kNumShards = 1024;  // Number of metadata shards
    static_assert(
        kNumShards == ha::simple_ha::kCheckpointShardCount,
        "Simple HA checkpoint shard count must match MasterService shards");

    struct TenantState {
        TenantQuotaHandle quota_account{nullptr};
        ObjectMap metadata;
        std::unordered_set<std::string> processing_keys;
        ObjectMetadata::PendingSoftPinMap pending_soft_pin_actions;
        std::unordered_map<std::string, ReplicationTask> replication_tasks;
        std::unordered_map<std::string, OffloadingTask> offloading_tasks;
        std::unordered_map<std::string, PromotionTask> promotion_tasks;
        std::unordered_map<std::string, PromotionCandidate>
            promotion_candidates;

        std::unordered_map<std::string, DynamicReplicaPending>
            dynamic_replication_pending;
        std::unordered_map<UUID, ReplicaActionLease, boost::hash<UUID>>
            dynamic_replication_leases;
        std::unordered_map<std::string, std::chrono::steady_clock::time_point>
            dynamic_replication_cooldowns;

        std::unordered_map<std::string, std::unordered_set<std::string>>
            group_members;  // group_id → set of keys

        bool Empty() const {
            return metadata.empty() && processing_keys.empty() &&
                   pending_soft_pin_actions.empty() &&
                   replication_tasks.empty() && offloading_tasks.empty() &&
                   promotion_tasks.empty() && promotion_candidates.empty() &&
                   dynamic_replication_pending.empty() &&
                   dynamic_replication_leases.empty() &&
                   dynamic_replication_cooldowns.empty() &&
                   group_members.empty();
        }
    };

    // Sharded metadata maps and their mutexes
    struct MetadataShard {
        mutable SharedMutex mutex;
        std::unordered_map<TenantId, TenantState, TenantIdHash> tenants
            GUARDED_BY(mutex);
        // Objects that have at least one completed LOCAL_DISK replica, with or
        // without a memory replica. Kept up to date with the replicas (also
        // by the Simple HA standby) for tests and diagnostics; no eviction
        // decision reads it: memory eviction frees bytes shard by shard.
        long disk_object_count GUARDED_BY(mutex) = 0;
        // max_load_factor of the object maps of this shard's tenants, set
        // when a tenant's state is created (ConfigureShardObjectMaps).
        float metadata_max_load_factor = 1.0f;
        // Buckets an object map gets once it holds kObjectMapReserveAt
        // objects (PrepareObjectMapInsert); 0: it grows as it fills.
        size_t metadata_reserved_buckets = 0;
    };
    std::array<MetadataShard, kNumShards> metadata_shards_;
    // Keys hash evenly over the shards, so object maps that share one
    // max_load_factor fill up together and rehash together: at 2.1e7,
    // 4.3e7 and 8.7e7 keys the 11-06 scale run spent 10-15 s of eviction
    // thread time rehashing all 1024 shards in a row, and each doubling of
    // the key count doubles that. Shard i gets 0.75 * (1 + i / kNumShards):
    // spread over a factor of 2, the growth of a rehash, so the shards
    // rehash one by one across each doubling of the key count instead. The
    // load factors average about the default's, as does the bucket memory.
    //
    // Each rehash still holds its shard for as long as it takes, and the
    // reads of the shard and the pings on their I/O threads wait: 25 ms at
    // 1e5 keys a shard, 60-110 ms at 1.3e5-1.7e5 (11-09 scale run). An object
    // map is therefore sized for --metadata_expected_keys while it is still
    // small: from then on it rehashes only past that many keys, at the
    // staggered load factors. Every shard gets the buckets its share needs
    // at the lowest load factor, so shard i rehashes past (1 + i /
    // kNumShards) times its share.
    static float ShardMaxLoadFactor(size_t shard_index);
    // Buckets for a shard's share of --metadata_expected_keys at the lowest
    // load factor; 0 when the flag is 0.
    static size_t ShardReservedBuckets();
    // The load factors and reserved buckets of `shards` (the serving
    // shards, a Simple HA standby's: a promotion moves those maps here).
    static void ConfigureShardObjectMaps(
        std::array<MetadataShard, kNumShards>& shards);
    static constexpr size_t kObjectMapReserveAt = 1024;
    // Before an insert into `state.metadata` (which may rehash anyway): once
    // the map reaches kObjectMapReserveAt objects, gives it the shard's
    // reserved buckets.
    static void PrepareObjectMapInsert(const MetadataShard& shard,
                                       TenantState& state);
    // ShrinkBucketsIfSparse for `state.metadata`, never below the shard's
    // reserved buckets: a map shrunk below them would get them back with
    // its next inserts. Shrunk after each memory eviction pass and grown
    // back, the 1024 shards rehashed 3762 times in two eviction rounds of
    // the 11-09 scale run (184 s with their shard held). Without reserved
    // buckets (--metadata_expected_keys=0), as ShrinkBucketsIfSparse. The
    // leader runs it after a memory eviction pass.
    static void ShrinkObjectMapIfSparse(const MetadataShard& shard,
                                        TenantState& state);
    // ShrinkObjectMapIfSparse, then PrepareObjectMapInsert: before an insert
    // on the Simple HA standby, which applies the leader's removals but runs
    // no eviction pass. Its maps follow the leader's: shrunk once sparse,
    // never below the reserved buckets.
    static void FitObjectMapForInsert(const MetadataShard& shard,
                                      TenantState& state);

    class SoftPinDeadlineIndex {
       public:
        using TimePoint = std::chrono::system_clock::time_point;

        struct Entry {
            TimePoint deadline;
            size_t shard_idx;
            std::string scoped_key;
        };

        void Upsert(std::string scoped_key, size_t shard_idx,
                    const TimePoint& deadline);
        void Remove(const std::string& scoped_key);
        void RemoveIfMatches(const std::string& scoped_key, size_t shard_idx,
                             const TimePoint& deadline);
        std::vector<Entry> PopExpired(const TimePoint& now);
        void Clear();

        size_t HeapSizeForTest() const;
        size_t RegistrationCountForTest() const;

       private:
        struct Registration {
            TimePoint deadline;
            size_t shard_idx;
        };

        struct EarlierDeadline {
            bool operator()(const Entry& lhs, const Entry& rhs) const {
                return lhs.deadline > rhs.deadline;
            }
        };

        static constexpr size_t kMinCompactionThreshold = 4096;
        static constexpr size_t kCompactionRatio = 2;

        void MaybeCompactLocked() REQUIRES(mutex_);

        mutable std::mutex mutex_;
        std::priority_queue<Entry, std::vector<Entry>, EarlierDeadline> heap_
            GUARDED_BY(mutex_);
        std::unordered_map<std::string, Registration> registrations_
            GUARDED_BY(mutex_);
    };

    mutable SoftPinDeadlineIndex soft_pin_deadline_index_;

    static bool HasCompletedMemoryCacheReplica(const ObjectMetadata& metadata);
    static bool HasCompletedDiskCacheReplica(const ObjectMetadata& metadata);
    static void SyncCacheTotalAccounting(ObjectMetadata& metadata);
    void RebuildCacheTotalAccounting();
    static void AccountCacheTotalRemoval(ObjectMetadata& metadata);
    std::vector<Replica> PopReplicasWithCacheTotalAccounting(
        ObjectMetadata& metadata,
        const std::function<bool(const Replica&)>& pred_fn);
    std::vector<Replica> PopReplicasWithCacheTotalAccounting(
        ObjectMetadata& metadata);
    size_t RecordDynamicReplicaRemoval(
        ObjectMetadata& metadata, const std::vector<ReplicaID>& replica_ids);
    size_t EraseReplicasWithCacheTotalAccounting(
        const std::string& key, ObjectMetadata& metadata,
        const std::function<bool(const Replica&)>& pred_fn,
        std::vector<ReplicaID>* erased_replica_ids = nullptr);

    std::unordered_map<std::string, std::string> object_group_ids_
        GUARDED_BY(group_routing_mutex_);
    mutable std::unordered_set<std::string> groups_needing_lease_refresh_
        GUARDED_BY(group_routing_mutex_);
    mutable std::shared_mutex group_routing_mutex_;

    static constexpr size_t kObjectOperationLockStripes = 4096;

    struct ObjectOperationLock {
        std::unique_lock<std::mutex> lock;
    };

    ObjectOperationLock AcquireObjectOperationLock(const TenantId& tenant_id,
                                                   const std::string& key);

    std::array<std::mutex, kObjectOperationLockStripes> object_operation_locks_;

    // For accessing a metadata shard with read-write permission
    class MetadataShardAccessorRW {
       public:
        MetadataShardAccessorRW(MasterService* master_service,
                                size_t shard_index)
            : shard_(master_service->metadata_shards_[shard_index]),
              lock_(&shard_.mutex) {}

        MetadataShard* operator->() { return &shard_; }

        const MetadataShard* operator->() const { return &shard_; }

        MetadataShard& get() { return shard_; }

        const MetadataShard& get() const { return shard_; }

        // Called after adding a LOCAL_DISK replica. Increments
        // disk_object_count if this is the first completed LOCAL_DISK
        // replica for the object (i.e., exactly 1 completed disk replica now).
        void OnDiskReplicaAdded(const ObjectMetadata& metadata) {
            size_t disk_count = metadata.CountReplicas([](const Replica& r) {
                return r.is_local_disk_replica() && r.is_completed();
            });
            if (disk_count == 1) shard_.disk_object_count++;
        }

        // Called after removing a LOCAL_DISK replica, or when erasing an
        // object that had one. Pass had_completed_disk=true if the object
        // had at least one completed LOCAL_DISK replica before the removal.
        // When the entire object is being erased, call the one-arg overload.
        void OnDiskReplicaRemoved(bool had_completed_disk,
                                  const ObjectMetadata& metadata) {
            if (!had_completed_disk) return;
            bool still_has_disk = metadata.HasReplica([](const Replica& r) {
                return r.is_local_disk_replica() && r.is_completed();
            });
            if (!still_has_disk) shard_.disk_object_count--;
        }

        // Overload for full object erasure — no metadata needed.
        void OnDiskReplicaRemoved(bool had_completed_disk) {
            if (had_completed_disk) shard_.disk_object_count--;
        }

       private:
        MetadataShard& shard_;
        SharedMutexLocker lock_;
    };

    // For accessing a metadata shard with read-only permission
    class MetadataShardAccessorRO {
       public:
        MetadataShardAccessorRO(const MasterService* master_service,
                                size_t shard_index)
            : shard_(master_service->metadata_shards_[shard_index]),
              lock_(&shard_.mutex, shared_lock) {}

        const MetadataShard* operator->() const { return &shard_; }

        const MetadataShard& get() const { return shard_; }

       private:
        const MetadataShard& shard_;
        SharedMutexLocker lock_;
    };

    static ObjectIdentity MakeObjectIdentity(const std::string& user_key,
                                             TenantId tenant_id) {
        return {std::move(tenant_id), user_key};
    }
    const TenantId& ResolveRequestTenantId(const TenantId& tenant_id) const;
    ObjectIdentity MakeObjectIdentityForRequest(
        const std::string& user_key, const TenantId& tenant_id) const;
    tl::expected<TenantId, ErrorCode> ResolveTenantIdForWrite(
        const TenantId& tenant_id) const;
    tl::expected<TenantId, ErrorCode> ResolveTenantIdForWriteLocked(
        const TenantId& tenant_id) const;
    bool IsTenantRegistered(const TenantId& tenant_id) const;
    bool TenantHasObjects(const TenantId& tenant_id) const;

    // Helper to get shard index from tenant-scoped object identity.
    size_t getShardIndex(const TenantId& tenant_id,
                         const std::string& user_key) const {
        if (tenant_id.IsDefault()) {
            return std::hash<std::string>{}(user_key) % kNumShards;
        }
        size_t seed = std::hash<std::string>{}(tenant_id.value());
        boost::hash_combine(seed, user_key);
        return seed % kNumShards;
    }

    // Legacy helper routes plain keys to the default tenant.
    size_t getShardIndex(const std::string& key) const {
        return std::hash<std::string>{}(key) % kNumShards;
    }

    size_t getMetadataShardIndex(const TenantId& tenant_id,
                                 const std::string& key) const;
    size_t getMetadataShardIndexLocked(const TenantId& tenant_id,
                                       const std::string& key) const;
    std::optional<std::string> GetGroupRoute(const TenantId& tenant_id,
                                             const std::string& key) const;
    void RegisterGroupMember(TenantState& tenant_state,
                             const TenantId& tenant_id, const std::string& key,
                             const std::string& group_id);
    void UnregisterGroupMember(TenantState& tenant_state,
                               const TenantId& tenant_id,
                               const std::string& key,
                               const std::string& group_id);
    std::unordered_map<std::string, ObjectMetadata>::iterator EraseMetadata(
        TenantState& tenant_state,
        std::unordered_map<std::string, ObjectMetadata>::iterator it,
        const TenantId& tenant_id);
    void ReleaseLocalDiskUsage(size_t object_size,
                               std::span<const Replica> replicas);
    enum class QuotaEraseMode {
        kFull,
        kPreserveOld,
        kAbortOnly,
    };
    std::unordered_map<std::string, ObjectMetadata>::iterator EraseMetadata(
        TenantState& tenant_state,
        std::unordered_map<std::string, ObjectMetadata>::iterator it,
        const TenantId& tenant_id, QuotaEraseMode quota_mode);
    tl::expected<void, ErrorCode> SettlePrimaryWriteQuotaIfReady(
        TenantState& tenant_state, const TenantId& tenant_id,
        const std::string& key, ObjectMetadata& metadata);
    uint64_t CompletedMemoryQuotaCharge(const ObjectMetadata& metadata) const;
    uint64_t RequestedMemoryQuotaCharge(uint64_t value_length,
                                        const ReplicateConfig& config) const;
    TenantState& GetOrCreateTenantState(MetadataShard& shard,
                                        const TenantId& tenant_id);
    TenantQuotaHandle GetBoundTenantQuotaHandle(
        const TenantState& tenant_state) const;
    tl::expected<void, ErrorCode> ChargeTenantQuota(
        TenantQuotaHandle account, uint64_t bytes,
        uint64_t* deficit_bytes = nullptr);
    void ReleaseTenantQuota(TenantQuotaHandle account, uint64_t bytes);
    void RecomputeTenantEffectiveQuotas();
    void RebuildTenantQuotaUsageFromMetadata();
    void LoadTenantQuotaPoliciesFromStoreOrThrow();
    void ApplyTenantQuotaPolicies(const TenantQuotaPolicySnapshot& snapshot);
    TenantQuotaPolicySnapshot BuildTenantQuotaPolicySnapshot() const;
    std::unordered_map<std::string, ObjectMetadata>::iterator EraseMetadata(
        TenantState& tenant_state,
        std::unordered_map<std::string, ObjectMetadata>::iterator it,
        const TenantId& tenant_id, QuotaEraseMode quota_mode,
        MetadataShardAccessorRW* shard);
    void FinalizeRemovedReplicasAfterDurable(
        const OpLogEntry& durable_entry,
        const std::vector<ReplicaID>& replica_ids, QuotaEraseMode quota_mode);
    void FinalizeMetadataEraseAfterDurable(const OpLogEntry& durable_entry,
                                           QuotaEraseMode quota_mode);
    void FinalizeExpiredProcessingReplicasAfterDurable(
        const OpLogEntry& durable_entry,
        const std::chrono::system_clock::time_point& ttl);
    void FinalizeExpiredReplicationTaskAfterDurable(
        const OpLogEntry& durable_entry, ReplicaID source_id,
        const std::vector<ReplicaID>& target_ids,
        const UUID& dynamic_replication_lease_id,
        uint64_t dynamic_replication_version_epoch,
        const std::chrono::system_clock::time_point& ttl);
    struct StaleHandleCleanupPlan {
        std::vector<ReplicaID> removed_ids;
        std::vector<Replica::Descriptor> remaining;
        bool would_invalidate{false};
    };
    StaleHandleCleanupPlan BuildStaleHandleCleanupPlan(
        const ObjectMetadata& metadata,
        const std::unordered_set<UUID, boost::hash<UUID>>& alive_clients) const;
    StaleHandleCleanupPlan BuildStaleHandleCleanupPlan(
        const ObjectMetadata& metadata,
        const std::function<bool(const Replica&)>& is_stale) const;
    tl::expected<void, ErrorCode> PersistStaleHandleCleanupForHA(
        const std::string& why, const TenantId& tenant_id,
        const std::string& key, ObjectMetadata& metadata,
        const StaleHandleCleanupPlan& plan);
    void RebuildGroupRoutingIndex();
    void GrantLeaseForGroup(const TenantState& tenant_state,
                            const TenantId& tenant_id, const std::string& key,
                            const ObjectMetadata& metadata) const;
    static void ApplySoftPinMetricDelta(int metric_delta);
    size_t GetMetadataShardIndex(const TenantId& tenant_id,
                                 const std::string& key,
                                 const ObjectMetadata& metadata) const;
    void ApplySoftPinEvaluation(
        const TenantId& tenant_id, const std::string& key,
        const ObjectMetadata& metadata,
        const ObjectMetadata::SoftPinEvaluation& result) const;
    bool IsSoftPinActive(
        const TenantId& tenant_id, const std::string& key,
        const ObjectMetadata& metadata,
        const std::chrono::system_clock::time_point& now) const;
    void CleanupExpiredSoftPins(
        const std::chrono::system_clock::time_point& now);
    auto ResolveSoftPinRequest(const ReplicateConfig& config) const
        -> tl::expected<ResolvedSoftPinRequest, ErrorCode>;

    // Helper to clean up stale handles pointing to unmounted segments
    // or local_disk replicas whose owner client is no longer alive.
    bool CleanupStaleHandles(
        TenantState& tenant_state, const TenantId& tenant_id,
        const std::string& key, ObjectMetadata& metadata,
        const std::unordered_set<UUID, boost::hash<UUID>>& alive_clients,
        MetadataShardAccessorRW* shard = nullptr);
    // Predicate form, so the owner-targeted LOCAL_DISK sweep can reuse the
    // accounting (quota release, promotion-task cancellation, disk-replica
    // shard bookkeeping) instead of duplicating it.
    bool CleanupStaleHandles(
        TenantState& tenant_state, const TenantId& tenant_id,
        const std::string& key, ObjectMetadata& metadata,
        const std::function<bool(const Replica&)>& is_stale,
        MetadataShardAccessorRW* shard = nullptr);

    // True when client_id currently has a LOCAL_DISK registration.
    // Momentarily takes the LocalSsdManager registry lock, so callers must not
    // hold it; call before taking a metadata shard lock. Callers that need the
    // answer to stay true across a later metadata write must hold
    // snapshot_mutex_ (shared) across both -- UnmountLocalDiskSegment
    // deregisters the client under the exclusive lock, so the check and the
    // write cannot straddle a deregistration.
    bool HasMountedLocalDiskSegment(const UUID& client_id);

    // Helper: allocate replicas, create ObjectMetadata, insert into shard,
    // and return descriptor list.  Shared by PutStart and UpsertStart.
    auto AllocateAndInsertMetadata(
        MetadataShardAccessorRW& shard, const UUID& client_id,
        const std::string& key, uint64_t value_length,
        const ReplicateConfig& config, const std::string& writer_host_id,
        const std::string& group_id, const TenantId& tenant_id,
        const std::chrono::system_clock::time_point& now,
        const ResolvedSoftPinRequest& soft_pin_request,
        uint64_t& quota_deficit_bytes,
        std::optional<std::chrono::system_clock::time_point>
            committed_soft_pin_timeout = std::nullopt)
        -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode>;

    /**
     * @brief Helper to discard expired processing keys.
     */
    void DiscardExpiredProcessingReplicas(
        MetadataShardAccessorRW& shard,
        const std::chrono::system_clock::time_point& now);
    void FreeDfsReplicas(const std::string& key,
                         std::span<const Replica> replicas);
    void RunDfsEviction();
    void InitDfsAllocatorFromEnvironment(const MasterServiceConfig& config);
    /**
     * @brief Helper to release space of expired discarded replicas.
     * @return Number of released objects that have memory replicas
     */
    uint64_t ReleaseExpiredDiscardedReplicas(
        const std::chrono::system_clock::time_point& now);

    // Eviction thread function
    void EvictionThreadFunc();
    void NofHeartbeatThreadFunc();
    bool TryUnmountNoFSegmentByHeartbeat(
        const MountedNoFSegmentSnapshot& snapshot,
        const std::string& error_reason);
    bool ProbeNoFSegment(const std::string& te_endpoint,
                         std::string* error_reason);

    // Pushes an offload mirror for `replica` onto its host client's LocalSSD
    // mailbox. When `mirror_clients` is non-null, the destination client is
    // appended to it on success.
    tl::expected<void, ErrorCode> PushOffloadingQueue(
        const ObjectIdentity& object_id, Replica& replica,
        std::vector<UUID>* mirror_clients = nullptr);

    // Whether `key` ends in any --skip_offload_key_suffixes suffix: its
    // object never offloads to the local disk, in PutEnd's eager queueing
    // and in the offload-on-evict paths, and lives only in the memory tier
    // (no suffixes: every key offloads as before).
    bool IsSkipOffloadKey(const std::string& key) const;

    // Queues an offload of `replica` on its owner's mailbox and, on success,
    // pins the replica and appends one source per owner to `sources`.
    // Returns false when nothing was queued (no disk, offload disabled, the
    // mailbox full); the replica is then neither pinned nor recorded.
    bool QueueOffloadSource(const ObjectIdentity& object_id, Replica& replica,
                            std::vector<OffloadingTask::Source>& sources);

    // Releases the source of `client_id` in the offload task of `key`: the
    // pin of its replica (when `metadata` still has it) and its entry. The
    // task is erased once it has no source left. Returns false when the key
    // has no offload task.
    // Under mem1_ssd2, a released source marked drop_memory_after queues
    // its replica's drop (DropSecondMemoryReplicaLater), with `object_id`.
    bool ReleaseOffloadSourceOf(TenantState& tenant_state,
                                ObjectMetadata* metadata,
                                const std::string& key, const UUID& client_id,
                                const ObjectIdentity& object_id);

    // Releases the pins of every source left in `task`. The caller erases the
    // task.
    static void ReleaseAllOffloadSources(ObjectMetadata* metadata,
                                         const OffloadingTask& task);

    // Drops the sources whose client can no longer report: its replica is
    // gone from the metadata (its memory segment was unmounted), or the
    // client has no LOCAL_DISK segment any more (it expired or unmounted its
    // disk, and its mailbox with it). Pins of replicas still present are
    // released. Tasks left without a source are erased. Run by the unmount
    // sweep, so that the task of a key does not outlive the client it waits
    // for until the TTL reaper.
    void PruneDepartedOffloadSources(TenantState& tenant_state)
        NO_THREAD_SAFETY_ANALYSIS;

    // Cancels the offload task on `object_id`, releasing the source refcnts
    // and dropping the task marker along with its mirrors. Returns false
    // without touching the task if any mirror has already been drained by a
    // store worker.
    bool CancelQueuedOffloadTask(TenantState& tenant_state,
                                 ObjectMetadata& metadata,
                                 const ObjectIdentity& object_id);

    struct GracefulUnmountDeadlineRecord {
        UUID segment_id;
        UUID client_id;
    };

    DeadlineScheduler<GracefulUnmountDeadlineRecord>
        graceful_unmount_scheduler_;
    // Whether background work runs on the eviction thread: the replica
    // sweep of an unmount (UnmountCleanupTarget) and the requests that carry
    // their keys (KeyedRequest). With Simple HA, and without any HA,
    // snapshot or CXL; otherwise the caller does the work.
    const bool background_work_on_eviction_thread_;

    /**
     * @brief Mirror of PushOffloadingQueue for promotion-on-hit. Inserts an
     * task into the holder client's LocalSSD mailbox.
     * Caller is responsible for refcnt-pinning the source replica and
     * recording the task in the shard's promotion_tasks map.
     */
    tl::expected<void, ErrorCode> PushPromotionQueue(
        const ObjectIdentity& object_id, Replica& source_replica,
        uint64_t object_size);

    /**
     * @brief Helper invoked from GetReplicaList when an only-LOCAL_DISK key is
     * observed. Applies the gating chain (frequency / watermark / dedup /
     * cap), refcnt-pins the source LOCAL_DISK replica, records a
     * PromotionTask, and pushes onto the holder client's LocalSSD mailbox.
     * Acquires its own RW shard accessor; safe to call after
     * GetReplicaList's RO accessor has been released.
     */
    PromotionQueueResult TryPushPromotionQueue(const ObjectIdentity& object_id,
                                               bool record_candidate = true);
    void RecordOrUpdateCandidate(TenantState& tenant_state,
                                 const std::string& key, uint8_t sketch_score,
                                 PromotionCandidateReason reason,
                                 ErrorCode last_error,
                                 uint32_t execution_failures = 0);
    void EraseCandidate(TenantState& tenant_state, const std::string& key);
    void EraseCandidate(const ObjectIdentity& object_id);
    void DecrementCandidateCount();
    void BackoffCandidate(const ObjectIdentity& object_id,
                          PromotionQueueResult result);
    void ClearCandidatesForReload();
    std::chrono::milliseconds CandidateBackoff(uint32_t retry_count) const;
    bool IsTransientResult(PromotionQueueResult result) const;
    size_t RunPromotionCandidateRetry(size_t max_shards_to_scan);
    size_t RunPromotionCandidateRetry();
    size_t RunPromotionCandidateRetryForTesting();
    size_t CountCandidatesForTesting(const TenantId& tenant_id);
    void ResetCandidateBackoffsForTesting();

    // Erase any in-flight PromotionTask for `key`, refund its pending charge,
    // and decrement the cluster-wide in-flight counter. Safe no-op if no task
    // exists.
    void ErasePromotionTaskIfPresent(TenantState& tenant_state,
                                     const std::string& key)
        NO_THREAD_SAFETY_ANALYSIS {
        auto task_it = tenant_state.promotion_tasks.find(key);
        if (task_it != tenant_state.promotion_tasks.end()) {
            ReleaseTenantQuota(
                GetBoundTenantQuotaHandle(tenant_state),
                std::exchange(task_it->second.pending_quota_charge_bytes, 0));
            tenant_state.promotion_tasks.erase(task_it);
            promotion_in_flight_.fetch_sub(1, std::memory_order_relaxed);
            MasterMetricManager::instance().dec_promotion_in_flight();
            MasterMetricManager::instance().inc_promotion_cancelled();
        }
    }
    void CancelPromotionTaskForRemovedReplicas(
        TenantState& tenant_state, const TenantId& tenant_id,
        const std::string& key, ObjectMetadata& metadata,
        const std::vector<ReplicaID>& removed_replica_ids)
        NO_THREAD_SAFETY_ANALYSIS;

    // Registers `replica`, a LOCAL_DISK replica of `client_id`, on `metadata`.
    // An object keeps at most one LOCAL_DISK replica per host (the endpoint
    // without the port): the caller's own one is kept as it is, and one owned
    // by another client on the same host is replaced (removed, then the new
    // one added). The registering client has just found the file on its
    // disk, so the new replica is readable; the old owner is usually a
    // previous process of the same mc-client, restarted under a new client_id,
    // whose replica would otherwise be dropped with the whole key when that
    // id expires. One on another host is kept: it is the other copy of a
    // cross-host pair. A replica whose host is unknown is replaced, as when
    // an object kept one LOCAL_DISK replica. Returns true when a replica was
    // added, i.e. when the caller's disk usage has to grow by the object
    // size.
    // Callers hold the object's shard lock and append the post-image.
    bool RegisterLocalDiskReplicaLocked(
        TenantState& tenant_state, const TenantId& tenant_id,
        const std::string& key, ObjectMetadata& metadata,
        MetadataShardAccessorRW& shard, const UUID& client_id,
        Replica&& replica) NO_THREAD_SAFETY_ANALYSIS;

    // Lease related members
    const uint64_t default_kv_lease_ttl_;     // in milliseconds
    const uint64_t default_kv_soft_pin_ttl_;  // in milliseconds
    const uint64_t max_kv_soft_pin_ttl_;      // in milliseconds
    const bool allow_evict_soft_pinned_objects_;
    // Memory eviction by lease over all the shards, and reads that keep the
    // memory lists in lease order: a read whose lease moves into a later
    // cell moves the object to the tail of its ObjectMap's memory list
    // (master-memory-eviction-lease-lru.md). Off: every shard frees the
    // same share, and reads leave the lists as they are.
    const bool enable_global_lru_eviction_;
    // A task by lease goes in rounds: the maps whose head is at most the
    // oldest head plus this evict up to it, each under one lock of its shard.
    const std::chrono::seconds memory_eviction_batch_window_;
    // The workers a round by lease spreads its maps over, by shard (1 with
    // the OpLog).
    const size_t memory_eviction_threads_;
    // Objects of a list a lock of its shard walks at most in a round by
    // lease (0: no limit). Objects written in a burst share a window: without
    // it one lock takes them all, tens of ms.
    const size_t memory_eviction_max_objects_per_lock_;
    // Reads that moved an object in its memory list, and those of them
    // that waited for the list's lock. Apart, so the readers counting the
    // first do not slow down the second.
    alignas(64) mutable std::atomic<uint64_t> mem_lru_touches_{0};
    alignas(64) mutable std::atomic<uint64_t> mem_lru_touch_waits_{0};

    // Eviction related members
    std::atomic<bool> need_mem_eviction_{
        false};  // Set to trigger memory eviction when allocation fails
    std::atomic<bool> need_nof_eviction_{
        false};  // Set to trigger NoF eviction when allocation fails
    const double eviction_ratio_;                     // in range [0.0, 1.0]
    const double eviction_high_watermark_ratio_;      // in range [0.0, 1.0]
    // Below the high watermark; derived as high - eviction_ratio when not
    // configured.
    const double eviction_low_watermark_ratio_;
    const size_t mem_evict_shards_per_round_;  // in range [1, kNumShards]
    // Memory eviction state, owned by the eviction thread.
    MemoryEvictionTask mem_evict_task_;
    // What a shard's last memory eviction scan kept: the oldest known lease
    // of its candidates (the inversion measure). Only the memory eviction
    // uses them (a shard on one batch worker, joined before they are read).
    struct MemoryEvictionShardRecord {
        bool valid{false};
        // mem_evict_state_generation_ when it was recorded.
        uint64_t generation{0};
        std::chrono::system_clock::time_point kept_oldest_lease{
            std::chrono::system_clock::time_point::max()};
    };
    std::vector<MemoryEvictionShardRecord> mem_evict_shard_records_ =
        std::vector<MemoryEvictionShardRecord>(kNumShards);

    // Bumped whenever the serving metadata is replaced wholesale (a Simple
    // HA promotion or demotion, a snapshot restore): the shard records and
    // the heap of a task by lease describe metadata this master no longer
    // serves (NoteServingStateReplaced). Atomic: bumped on the promoting
    // thread, read by the eviction thread.
    std::atomic<uint64_t> mem_evict_state_generation_{1};
    void NoteServingStateReplaced();
    // Grants `metadata` its read lease. With enable_global_lru_eviction_, a
    // lease into a later cell also moves the object to the tail of the
    // memory list of `objects`, the ObjectMap holding it
    // (ObjectMap::TouchOnLeaseGrant), and an object of its pending list that
    // could now be evicted goes back to the memory list; null: neither.
    void GrantObjectReadLease(const ObjectMap* objects,
                              const TenantId& tenant_id,
                              const std::string& key,
                              const ObjectMetadata& metadata,
                              uint64_t ttl) const;
    // Whether `metadata` could be evicted now but for its lease: a memory
    // replica that can go, and no soft pin the task keeps.
    bool EvictableButForLease(
        const TenantId& tenant_id, const std::string& key,
        const ObjectMetadata& metadata, bool allow_soft_pinned,
        const std::chrono::system_clock::time_point& now) const;
    // Moves `node` from its ObjectMap's pending list back to the memory
    // list if it could be evicted now but for its lease (a soft pin that
    // expired, a reference released). Under the shard's lock, shared or
    // exclusive.
    void ReturnFromPendingIfEvictable(const ObjectMap& objects,
                                      const TenantId& tenant_id,
                                      const std::string& key,
                                      const ObjectMetadata& metadata) const;
    std::chrono::steady_clock::time_point mem_evict_backoff_until_{};
    // Whether the next task ignores soft pins: the last one left memory over
    // the high watermark (NextMemoryEvictionAllowsSoftPinned).
    bool mem_evict_soft_pinned_next_{false};
    // A task that leaves memory over the high watermark holds off the next one
    // this long, unless the next one is to ignore the soft pins it kept.
    static constexpr std::chrono::milliseconds kMemEvictBackoff{1000};

    // Unmount cleanup state. Targets are added by any thread under the mutex
    // and swept by the eviction thread.
    const size_t unmount_cleanup_shards_per_round_;  // in [1, kNumShards]
    mutable std::mutex unmount_cleanup_mutex_;
    std::vector<UnmountCleanupTarget> unmount_cleanup_pending_
        GUARDED_BY(unmount_cleanup_mutex_);
    // Owned by the eviction thread.
    std::vector<UnmountCleanupTarget> unmount_cleanup_active_;
    size_t unmount_cleanup_cursor_{0};
    // Shards swept for stale replicas since the last leader_sweeps_total
    // increment (eviction thread only); every kNumShards shards count as one
    // full replica sweep. Intentionally preserved across partial steps and
    // term changes so leader_sweep_us_total / leader_sweeps_total and
    // leader_sweep_objects_total / leader_sweeps_total stay proportional.
    size_t unmount_cleanup_replica_shards_{0};
    // What the unmount cleanup removed so far (the eviction thread's).
    StaleHandleSweepCounts unmount_cleanup_removed_;
    // Targets queued or in progress.
    std::atomic<size_t> unmount_cleanup_in_progress_{0};
    // Local disk owners deregistered and not yet swept, with a count per
    // owner (an owner can be cleaned up twice, by an unmount and its expiry).
    mutable std::shared_mutex departing_local_disk_mutex_;
    std::unordered_map<UUID, size_t, boost::hash<UUID>>
        departing_local_disk_owners_ GUARDED_BY(departing_local_disk_mutex_);
    std::atomic<size_t> departing_local_disk_count_{0};

    // Requests that carry their keys (KeyedRequest). Queued by any thread
    // under keyed_queue_mutex_; processed, and answered, by the eviction
    // thread under keyed_process_mutex_, which RefuseKeyedRequests takes to
    // answer them from another thread.
    mutable std::mutex keyed_queue_mutex_;
    std::vector<KeyedRequestPtr> keyed_queue_ GUARDED_BY(keyed_queue_mutex_);
    std::vector<KeyedRequestPtr> keyed_urgent_queue_
        GUARDED_BY(keyed_queue_mutex_);
    // keyed_urgent_queue_.size(), read without the lock.
    std::atomic<size_t> keyed_urgent_waiting_{0};
    // False after RefuseKeyedRequests until the next promotion, and once
    // the eviction thread stopped: a request is refused at once.
    bool keyed_accepting_ GUARDED_BY(keyed_queue_mutex_){true};
    std::mutex keyed_process_mutex_;
    std::vector<KeyedRequestPtr> keyed_active_ GUARDED_BY(keyed_process_mutex_);
    size_t keyed_turn_ GUARDED_BY(keyed_process_mutex_){0};
    // Time the large eviction in progress may still take beside the other
    // requests: what they took since it last had its turn (deficit round
    // robin), so it gets about half the request time, at least a slice per
    // turn.
    std::chrono::steady_clock::duration keyed_large_credit_
        GUARDED_BY(keyed_process_mutex_){};
    // Measured time an eviction takes per key (moving average), for
    // LargeEvictionWouldBeLate.
    std::chrono::nanoseconds keyed_evict_cost_per_key_
        GUARDED_BY(keyed_process_mutex_){std::chrono::microseconds(10)};
    bool keyed_evict_cost_fixed_for_testing_ GUARDED_BY(keyed_process_mutex_){
        false};
    // Slices of fewer keys are not measured.
    static constexpr size_t kKeyedEvictCostMinKeys = 256;
    // How long a client waits for a request: its RPC timeout
    // (MC_RPC_TIMEOUT_MS, coro_rpc's 30 s by default), less time for the
    // answer to reach it.
    std::chrono::milliseconds keyed_client_wait_
        GUARDED_BY(keyed_process_mutex_){28000};
    // A large eviction gets at least half the thread beside the scans and
    // half the request time beside the other requests.
    static constexpr int kKeyedLargeEvictWorstSlowdown = 4;
    // Set while RefuseKeyedRequests waits for keyed_process_mutex_: the
    // eviction thread then leaves it alone.
    std::atomic<bool> keyed_refusing_{false};
    // Queued plus being processed.
    std::atomic<size_t> keyed_requests_in_progress_{0};
    // Keys of eviction requests not processed yet (a metric).
    std::atomic<int64_t> keyed_evict_keys_pending_{0};
    // An eviction request processes this many keys per turn.
    static constexpr size_t kKeyedEvictSlice = 1024;
    // Waiting requests are served after each scan's step, which stops at the
    // shard (or batch) it is on for them, for at least as long as that step
    // took, and at least this long (a request is processed whole once
    // started, whatever is left of the time). Small: it is granted after
    // every shard or batch while requests keep coming, where a shard of a
    // small store takes well under a millisecond.
    static constexpr std::chrono::milliseconds kKeyedMinSlice{10};
    // Below a client's 30 s RPC timeout: past it, the client may have given
    // up on the request and rolled back.
    std::chrono::milliseconds keyed_request_start_deadline_{20000};
    std::atomic<bool> keyed_requests_paused_for_testing_{false};
    // Shards a memory eviction task processes as one batch: in parallel, one
    // thread each, under one hold of snapshot_mutex_ (as many threads as the
    // former census used).
    static constexpr size_t kMemEvictShardsPerBatch = 16;
    const double nof_eviction_ratio_;                 // in range [0.0, 1.0]
    const double nof_eviction_high_watermark_ratio_;  // in range [0.0, 1.0]

    // Eviction thread related members
    std::thread eviction_thread_;
    std::atomic<bool> eviction_running_{false};
    // The eviction thread waits this long when idle, and runs its periodic
    // work (expired PutStart staging, promotion retries, NoF and DFS
    // eviction checks) at most this often. With work pending it does not
    // wait.
    static constexpr uint64_t kEvictionThreadSleepMs = 10;
    std::mutex eviction_wake_mutex_;
    std::condition_variable eviction_wake_cv_;
    bool eviction_wake_ GUARDED_BY(eviction_wake_mutex_){false};
    // Set by the eviction thread when it starts.
    std::atomic<std::thread::id> eviction_thread_id_{};

    // Snapshot manager handles snapshot lifecycle orchestration
    std::unique_ptr<MasterSnapshotManager> snapshot_manager_;

    // Task cleanup thread related members
    std::thread task_cleanup_thread_;
    std::atomic<bool> task_cleanup_running_{false};
    static constexpr uint64_t kTaskCleanupThreadSleepMs =
        30000;  // 30000 ms sleep between task cleanup checks

    // Used to wake task cleanup thread immediately during shutdown.
    std::mutex task_cleanup_mutex_;
    std::condition_variable task_cleanup_cv_;

    // Helper class for accessing metadata with automatic locking and cleanup
    class MetadataAccessorRW {
       public:
        MetadataAccessorRW(MasterService* service, ObjectIdentity object_id)
            : service_(service),
              object_id_(std::move(object_id)),
              shard_idx_(service_->getMetadataShardIndex(object_id_.tenant_id,
                                                         object_id_.user_key)),
              shard_guard_(service_, shard_idx_),
              tenant_it_(shard_guard_->tenants.find(object_id_.tenant_id)),
              tenant_state_(tenant_it_ == shard_guard_->tenants.end()
                                ? nullptr
                                : &tenant_it_->second),
              it_(tenant_state_ == nullptr
                      ? ObjectMetadataIterator{}
                      : tenant_state_->metadata.find(object_id_.user_key)),
              processing_it_(tenant_state_ == nullptr
                                 ? ProcessingIterator{}
                                 : tenant_state_->processing_keys.find(
                                       object_id_.user_key)),
              replication_task_it_(tenant_state_ == nullptr
                                       ? ReplicationTaskIterator{}
                                       : tenant_state_->replication_tasks.find(
                                             object_id_.user_key)) {
            if (tenant_state_ != nullptr) {
                service_->GetBoundTenantQuotaHandle(*tenant_state_);
            }
            // Automatically clean up invalid handles (memory replicas only).
            // Note: We only check memory replicas here to avoid lock order
            // violation (client_mutex_ must be acquired before metadata shard).
            // local_disk replicas are cleaned up by their owner's expiry
            // (ClearExpiredClientHandles() in ClientMonitorFunc).
            if (!(service_->enable_ha_ && service_->enable_oplog_) &&
                tenant_state_ != nullptr &&
                it_ != tenant_state_->metadata.end()) {
                // Erase invalid memory replicas (those with unmounted
                // segments). No client_mutex_ needed since we only check memory
                // replicas.
                const uint64_t before_charge =
                    service_->CompletedMemoryQuotaCharge(it_->second);
                std::vector<ReplicaID> removed_replica_ids;
                service_->EraseReplicasWithCacheTotalAccounting(
                    object_id_.user_key, it_->second,
                    [](const Replica& replica) {
                        return replica.has_invalid_mem_handle();
                    },
                    &removed_replica_ids);
                service_->CancelPromotionTaskForRemovedReplicas(
                    *tenant_state_, object_id_.tenant_id, object_id_.user_key,
                    it_->second, removed_replica_ids);
                const uint64_t after_charge =
                    service_->CompletedMemoryQuotaCharge(it_->second);
                if (service_->enable_multi_tenants_ &&
                    before_charge > after_charge) {
                    auto release_result =
                        it_->second.MutableQuotaLedger().ReleaseCommitted(
                            service_->GetBoundTenantQuotaHandle(*tenant_state_),
                            before_charge - after_charge);
                    if (!release_result) {
                        LOG(ERROR)
                            << "tenant quota committed release mismatch tenant="
                            << object_id_.tenant_id.value()
                            << ", key=" << object_id_.user_key
                            << ", bytes=" << before_charge - after_charge;
                    }
                }
                // If no valid replicas remain, delete the whole object.
                if (!it_->second.IsValid()) {
                    // NOTE: Erase() -> EraseMetadata() already removes the key
                    // from processing_keys (by key), so calling
                    // EraseFromProcessing() here would re-erase the same node
                    // via the now-dangling processing_it_ iterator
                    // (use-after-free, prod segfault 2026-08-03).
                    this->Erase();
                    if (tenant_state_ != nullptr) {
                        service_->ErasePromotionTaskIfPresent(
                            *tenant_state_, object_id_.user_key);
                        MaybeEraseEmptyTenant();
                    }
                } else if (!removed_replica_ids.empty()) {
                    it_->second.ClearPendingSoftPinIfNoViableReplica(
                        tenant_state_->pending_soft_pin_actions,
                        object_id_.user_key);
                    service_->AppendSimpleHAObjectPostImage(
                        object_id_.tenant_id, object_id_.user_key, it_->second);
                }
            }
        }

        // Check if metadata exists
        bool Exists() const NO_THREAD_SAFETY_ANALYSIS {
            return tenant_state_ != nullptr &&
                   it_ != tenant_state_->metadata.end() &&
                   it_->second.IsValid();
        }

        bool InProcessing() const NO_THREAD_SAFETY_ANALYSIS {
            return tenant_state_ != nullptr &&
                   processing_it_ != tenant_state_->processing_keys.end();
        }

        bool HasReplicationTask() const NO_THREAD_SAFETY_ANALYSIS {
            return tenant_state_ != nullptr &&
                   replication_task_it_ !=
                       tenant_state_->replication_tasks.end();
        }

        MetadataShardAccessorRW& GetShard() NO_THREAD_SAFETY_ANALYSIS {
            return shard_guard_;
        }

        TenantState& GetTenantState() NO_THREAD_SAFETY_ANALYSIS {
            EnsureTenantState();
            return *tenant_state_;
        }

        // Get metadata (only call when Exists() is true)
        ObjectMetadata& Get() NO_THREAD_SAFETY_ANALYSIS { return it_->second; }

        // Adds replicas to the object (only call when Exists() is true).
        void AddReplicas(std::vector<Replica>&& replicas)
            NO_THREAD_SAFETY_ANALYSIS {
            tenant_state_->metadata.AddReplicas(it_, std::move(replicas));
        }

        ReplicationTask& GetReplicationTask() NO_THREAD_SAFETY_ANALYSIS {
            return replication_task_it_->second;
        }

        // Delete current metadata (for PutRevoke or Remove operations)
        void Erase() NO_THREAD_SAFETY_ANALYSIS {
            service_->EraseMetadata(*tenant_state_, it_, object_id_.tenant_id,
                                    QuotaEraseMode::kFull, &shard_guard_);
            it_ = tenant_state_->metadata.end();
            MaybeEraseEmptyTenant();
        }

        void EraseFromProcessing() NO_THREAD_SAFETY_ANALYSIS {
            tenant_state_->processing_keys.erase(processing_it_);
            processing_it_ = tenant_state_->processing_keys.end();
            MaybeEraseEmptyTenant();
        }

        void EraseReplicationTask() NO_THREAD_SAFETY_ANALYSIS {
            tenant_state_->replication_tasks.erase(replication_task_it_);
            replication_task_it_ = tenant_state_->replication_tasks.end();
            MaybeEraseEmptyTenant();
        }

        void Create(const UUID& client_id, uint64_t total_length,
                    std::vector<Replica> replicas, bool enable_hard_pin = false,
                    ObjectDataType data_type = ObjectDataType::UNKNOWN,
                    std::string group_id = "") {
            if (Exists()) {
                throw std::logic_error("Already exists");
            }
            const auto now = std::chrono::system_clock::now();
            EnsureTenantState();
            PrepareObjectMapInsert(shard_guard_.get(), *tenant_state_);
            auto result = tenant_state_->metadata.emplace(
                std::piecewise_construct,
                std::forward_as_tuple(object_id_.user_key),
                std::forward_as_tuple(client_id, now, total_length,
                                      std::move(replicas), std::nullopt,
                                      enable_hard_pin, data_type,
                                      std::move(group_id)));
            it_ = result.first;
        }

       private:
        using ObjectMetadataIterator =
            std::unordered_map<std::string, ObjectMetadata>::iterator;
        using ProcessingIterator = std::unordered_set<std::string>::iterator;
        using ReplicationTaskIterator =
            std::unordered_map<std::string, ReplicationTask>::iterator;

        void EnsureTenantState() NO_THREAD_SAFETY_ANALYSIS {
            if (tenant_state_ != nullptr) {
                return;
            }
            tenant_state_ = &service_->GetOrCreateTenantState(
                shard_guard_.get(), object_id_.tenant_id);
            tenant_it_ = shard_guard_->tenants.find(object_id_.tenant_id);
            it_ = tenant_state_->metadata.end();
            processing_it_ = tenant_state_->processing_keys.end();
            replication_task_it_ = tenant_state_->replication_tasks.end();
        }

        void MaybeEraseEmptyTenant() NO_THREAD_SAFETY_ANALYSIS {
            if (tenant_state_ == nullptr || !tenant_state_->Empty()) {
                return;
            }
            shard_guard_->tenants.erase(tenant_it_);
            tenant_state_ = nullptr;
        }

        MasterService* service_;
        ObjectIdentity object_id_;
        size_t shard_idx_;
        MetadataShardAccessorRW shard_guard_;
        std::unordered_map<TenantId, TenantState, TenantIdHash>::iterator
            tenant_it_;
        TenantState* tenant_state_;
        ObjectMetadataIterator it_;
        ProcessingIterator processing_it_;
        ReplicationTaskIterator replication_task_it_;
    };

    class MetadataSerializer {
       public:
        MetadataSerializer(MasterService* service) : service_(service) {}

        // Serialize metadata of all shards
        tl::expected<std::vector<uint8_t>, SerializationError> Serialize();

        tl::expected<void, SerializationError> Deserialize(
            const std::vector<uint8_t>& data);

        void Reset();

       private:
        MasterService* service_;

        // Serialize a single ObjectMetadata
        tl::expected<void, SerializationError> SerializeMetadata(
            const ObjectMetadata& metadata, MsgpackPacker& packer) const;

        // Deserialize a single ObjectMetadata
        [[nodiscard]] tl::expected<std::unique_ptr<ObjectMetadata>,
                                   SerializationError>
        DeserializeMetadata(const msgpack::object& obj) const;

        // Serialize a single MetadataShard
        tl::expected<void, SerializationError> SerializeShard(
            const MetadataShard& shard, MsgpackPacker& packer) const;

        // Deserialize a single MetadataShard
        tl::expected<void, SerializationError> DeserializeShard(
            const msgpack::object& obj, MetadataShard& shard);

        // Serialize discarded replicas
        tl::expected<void, SerializationError> SerializeDiscardedReplicas(
            MsgpackPacker& packer) const;

        // Deserialize discarded replicas
        tl::expected<void, SerializationError> DeserializeDiscardedReplicas(
            const msgpack::object& obj);
    };

    friend class MetadataAccessor;
    class MetadataAccessorRO {
       public:
        MetadataAccessorRO(const MasterService* service,
                           ObjectIdentity object_id)
            : service_(service),
              object_id_(std::move(object_id)),
              shard_idx_(service_->getMetadataShardIndex(object_id_.tenant_id,
                                                         object_id_.user_key)),
              shard_guard_(service_, shard_idx_),
              tenant_it_(shard_guard_->tenants.find(object_id_.tenant_id)),
              tenant_state_(tenant_it_ == shard_guard_->tenants.end()
                                ? nullptr
                                : &tenant_it_->second),
              it_(tenant_state_ == nullptr
                      ? ObjectMetadataConstIterator{}
                      : tenant_state_->metadata.find(object_id_.user_key)),
              processing_it_(tenant_state_ == nullptr
                                 ? ProcessingConstIterator{}
                                 : tenant_state_->processing_keys.find(
                                       object_id_.user_key)) {}

        // Check if metadata exists
        bool Exists() const NO_THREAD_SAFETY_ANALYSIS {
            return tenant_state_ != nullptr &&
                   it_ != tenant_state_->metadata.end() &&
                   it_->second.IsValid();
        }

        bool InProcessing() const NO_THREAD_SAFETY_ANALYSIS {
            return tenant_state_ != nullptr &&
                   processing_it_ != tenant_state_->processing_keys.end();
        }

        // Get metadata (only call when Exists() is true)
        const ObjectMetadata& Get() NO_THREAD_SAFETY_ANALYSIS {
            return it_->second;
        }

        MetadataShardAccessorRO& GetShard() NO_THREAD_SAFETY_ANALYSIS {
            return shard_guard_;
        }

        const TenantState* GetTenantState() const NO_THREAD_SAFETY_ANALYSIS {
            return tenant_state_;
        }

       private:
        using ObjectMetadataConstIterator =
            std::unordered_map<std::string, ObjectMetadata>::const_iterator;
        using ProcessingConstIterator =
            std::unordered_set<std::string>::const_iterator;

        const MasterService* service_;
        const ObjectIdentity object_id_;
        const size_t shard_idx_;
        MetadataShardAccessorRO shard_guard_;
        std::unordered_map<TenantId, TenantState, TenantIdHash>::const_iterator
            tenant_it_;
        const TenantState* tenant_state_;
        ObjectMetadataConstIterator it_;
        ProcessingConstIterator processing_it_;
    };

    friend class MetadataAccessorRW;
    friend class MetadataAccessorRO;

    ViewVersionId view_version_;

    // Client related members
    mutable std::shared_mutex client_mutex_;
    std::unordered_set<UUID, boost::hash<UUID>>
        ok_client_;  // client with ok status
    std::unordered_map<UUID, std::string, boost::hash<UUID>> client_host_id_;
    void ClientMonitorFunc();
    std::thread client_monitor_thread_;
    std::atomic<bool> client_monitor_running_{false};
    static constexpr uint64_t kClientMonitorSleepMs =
        1000;  // 1000 ms sleep between client monitor checks
    // boost lockfree queue requires trivial assignment operator
    struct PodUUID {
        uint64_t first;
        uint64_t second;
    };
    static constexpr size_t kClientPingQueueSize =
        128 * 1024;  // Size of the client ping queue
    boost::lockfree::queue<PodUUID> client_ping_queue_{kClientPingQueueSize};
    // Set when a ping could not be queued; the next monitor round then does
    // not trust its ping times (see HeartbeatSnapshot::trusted).
    std::atomic<bool> client_ping_queue_overflowed_{false};

    // The heartbeats of the replica owners, as ClientMonitorFunc last saw
    // them. Replica lists are ordered by them within each replica type, so
    // that a reader, old or new, tries a replica whose owner still pings
    // before one whose owner stopped (see OrderReplicasByHeartbeat). Only the
    // order changes: no replica is hidden, and expiry is unchanged.
    struct HeartbeatSnapshot {
        std::chrono::steady_clock::time_point taken_at;
        // False when the master itself may have stalled (the round came more
        // than two intervals after the previous one, or a ping was dropped
        // from a full queue): every owner is then taken as online.
        bool trusted{false};
        // When each client's last ping was processed by the monitor.
        std::unordered_map<UUID, std::chrono::steady_clock::time_point,
                           boost::hash<UUID>>
            last_ping;
        // Memory segment name -> owner client.
        std::unordered_map<std::string, UUID> owner_by_segment;
        // Memory segment name -> host_id (allocatable segments only).
        std::unordered_map<std::string, std::string> host_by_segment;
        // Client -> host_id of its memory segments.
        std::unordered_map<UUID, std::string, boost::hash<UUID>> host_by_client;
        // Sub-healthy clients (client-state.md 3.1: heartbeat lost, not
        // expired) and their memory segments, which take no new allocation;
        // empty when the snapshot is not trusted, or in a group event.
        std::unordered_set<UUID, boost::hash<UUID>> fenced_clients;
        std::set<std::string> fenced_segments;
    };
    // Published with std::atomic_store, read with std::atomic_load.
    std::shared_ptr<const HeartbeatSnapshot> heartbeat_snapshot_;
    // Sub-healthy clients on this many hosts at once are a group event (the
    // master more likely stalled than they all failed): none is fenced.
    static constexpr size_t kFenceSuspendHosts = 3;
    // Whether the last snapshot fences any client: the allocation paths
    // load the snapshot only then. Set by the client monitor.
    std::atomic<bool> any_fenced_{false};
    // The client monitor's: whether the last round was a group event.
    bool fence_suspended_{false};
    // The snapshot when it fences a client, else null.
    std::shared_ptr<const HeartbeatSnapshot> LoadFencingSnapshot() const;
    // Whether `client_id` is sub-healthy and fenced (EC's choice of P).
    bool IsClientFenced(const UUID& client_id) const;
    // The memory usage behind the eviction watermarks: without the fenced
    // segments, whose free space no allocation takes. O(1) unless some are
    // fenced, then O(segments).
    StorageUsage WatermarkMemoryUsage() const;

    void PublishHeartbeatSnapshot(
        const std::unordered_map<UUID, std::chrono::steady_clock::time_point,
                                 boost::hash<UUID>>& client_ttl,
        std::chrono::steady_clock::time_point now, bool trusted);
    std::shared_ptr<const HeartbeatSnapshot> LoadHeartbeatSnapshot() const;
    // The heartbeat of `replica`'s owner, quantized (see ReplicaHeartbeat).
    // `descriptor` is the replica's descriptor. Every owner is online when
    // there is no snapshot or it is not trusted.
    static ReplicaHeartbeat HeartbeatOfReplica(
        const Replica& replica, const Replica::Descriptor& descriptor,
        const HeartbeatSnapshot* snapshot,
        std::chrono::steady_clock::time_point now,
        std::chrono::milliseconds heartbeat_lost_threshold);
    // Sorts `replicas`, with `heartbeats` alongside, by heartbeat loss within
    // each replica type, stably: MEMORY and NOF_SSD by increasing loss (an
    // old client takes the first), LOCAL_DISK by decreasing loss (an old
    // client takes the last). Other types and the positions of the types are
    // left as they are. Returns whether the order changed.
    static bool OrderReplicasByHeartbeat(
        std::vector<Replica::Descriptor>& replicas,
        std::vector<ReplicaHeartbeat>& heartbeats);
    const int64_t client_live_ttl_sec_;
    // An owner is online while its last ping is at most this old
    // (--client_heartbeat_lost_ms).
    const std::chrono::milliseconds heartbeat_lost_threshold_;
    const std::chrono::seconds nof_heartbeat_interval_sec_;
    const std::chrono::milliseconds nof_heartbeat_probe_timeout_ms_;
    const uint32_t nof_heartbeat_failures_threshold_;

    struct NoFHeartbeatState {
        UUID owner_client_id{0, 0};
        std::string segment_name;
        std::string te_endpoint;
        std::chrono::steady_clock::time_point next_probe_at{};
        std::chrono::steady_clock::time_point last_success_at{};
        uint32_t consecutive_failures{0};
        std::string last_error_reason;
    };
    std::mutex nof_heartbeat_mutex_;
    std::unordered_map<UUID, NoFHeartbeatState, boost::hash<UUID>>
        nof_heartbeat_states_;
    std::thread nof_heartbeat_thread_;
    std::atomic<bool> nof_heartbeat_running_{false};
    static constexpr uint64_t kNoFHeartbeatThreadSleepMs = 100;
    mutable std::mutex nof_probe_fn_mutex_;
    NoFProbeFn nof_probe_fn_;

    // if high availability features enabled
    const bool enable_ha_;

    const bool enable_offload_;

    // Offload-on-evict: defer disk offload to eviction time
    // (config: offload_on_evict)
    bool offload_on_evict_{false};
    // Skip-offload key suffixes: a key ending in any of them never offloads
    // to the local disk; it lives only in the memory tier, like an object
    // under enable_offload=false (config: skip_offload_key_suffixes)
    std::vector<std::string> skip_offload_key_suffixes_;
    // Force-evict: allow evicting MEMORY replicas without disk offload when cap
    // exceeded (config: offload_force_evict, only effective when
    // offload_on_evict_=true)
    bool offload_force_evict_{false};
    // BatchEvictDiskReplicaIfIdle keeps the groups accessed within the idle
    // time asked; off, it only counts them (config: evict_disk_if_idle).
    bool evict_disk_if_idle_{true};

    // Promotion-on-hit: opt-in flag enabling LOCAL_DISK -> MEMORY promotion
    // when a Get observes a key with only LOCAL_DISK replicas.
    bool promotion_on_hit_{false};
    uint32_t promotion_admission_threshold_{2};
    uint32_t promotion_queue_limit_{50000};
    uint32_t promotion_max_per_heartbeat_{1};
    // Global in-flight task counter, checked against promotion_queue_limit_
    // as the gate cap. Promotion specifically targets skewed
    // access (hot keys re-accessed after eviction), so the global counter
    // is the correct primitive. Incremented in TryPushPromotionQueue after
    // successful enqueue; decremented in NotifyPromotionSuccess and in the
    // promotion task reaper after the task entry is erased. Relaxed memory
    // order is safe — the value is an advisory soft cap, not a barrier.
    std::atomic<uint64_t> promotion_in_flight_{0};
    // Promotion retry candidate state.
    std::atomic<uint64_t> promotion_candidate_count_{0};
    std::atomic<size_t> promotion_retry_cursor_{0};
    static constexpr size_t kPromotionCandidateLimit = 50000;
    // Retry budget is sized to the condition it waits on: the watermark /
    // queue-cap / push-failure gates clear on the client's offload heartbeat
    // (10s-scale), not in milliseconds. The old budget (8 retries ≈ 2.3s)
    // expired candidates long before their condition could clear, silently
    // killing promotions whose only trigger was a one-off read. 64 retries
    // with a 5s backoff cap spans ~5 minutes (≈ 30 heartbeat ticks); the TTL
    // bounds how long an unread key can keep a slot.
    static constexpr uint32_t kPromotionCandidateMaxRetries = 64;
    static constexpr size_t kPromotionRetryBatchSize = 128;
    static constexpr size_t kPromotionRetryShardBatch = 64;
    static constexpr std::chrono::milliseconds kPromotionCandidateTtl{300000};
    static constexpr std::chrono::milliseconds
        kPromotionCandidateInitialBackoff{10};
    static constexpr std::chrono::milliseconds kPromotionCandidateMaxBackoff{
        5000};
    // Bound on self-sustaining execution-failure cycles: a key whose
    // promotion keeps failing at execution time (AllocStart under DRAM
    // pressure, TE-write flake, SSD error) is re-recorded at most this many
    // times. Bounds a persistently-failing ("poison") key to this many
    // delivery slots (~this many heartbeat ticks, ~30s at the 10s default)
    // before it stops re-queueing itself; genuine reads can still re-admit
    // it afterwards with a fresh count.
    static constexpr uint32_t kMaxPromotionExecutionFailures = 3;

    // Master-side frequency sketch. Constructed only when promotion_on_hit_ is
    // true. CountMinSketch is mutex-protected internally so we can call into it
    // from any GetReplicaList caller without additional locking.
    std::unique_ptr<CountMinSketch> promotion_sketch_;

    enum class DynamicReplicationMode { kOff, kObserve, kEnforce };
    struct DynamicReplicationWindow {
        std::chrono::steady_clock::time_point window_start{};
        uint32_t hits{0};
    };
    struct DynamicReplicaPlan {
        std::string source_segment;
        std::string target_segment;
        std::string target_domain;
    };

    DynamicReplicationMode dynamic_replication_mode_{
        DynamicReplicationMode::kOff};
    uint32_t dynamic_replication_heat_window_seconds_{10};
    double dynamic_replication_admission_qps_threshold_{0.8};
    size_t dynamic_replication_max_memory_replicas_{2};
    std::mutex dynamic_replication_mutex_;
    std::unordered_map<std::string, DynamicReplicationWindow>
        dynamic_replication_windows_;
    std::deque<std::string> dynamic_replication_window_order_;
    std::chrono::steady_clock::time_point
        dynamic_replication_next_window_cleanup_{};
    std::mutex dynamic_replication_admission_mutex_;
    std::condition_variable dynamic_replication_admission_cv_;
    std::queue<ObjectIdentity> dynamic_replication_admission_queue_;
    std::unordered_set<std::string> dynamic_replication_admission_queued_;
    std::thread dynamic_replication_admission_thread_;
    std::atomic<bool> dynamic_replication_admission_running_{false};
    static constexpr std::chrono::milliseconds
        kDynamicReplicationActionCooldown{30000};
    static constexpr std::chrono::milliseconds kDynamicReplicationLeaseTtl{
        30000};
    static constexpr std::chrono::milliseconds
        kDynamicReplicationRecreateCooldown{60000};
    static constexpr std::chrono::milliseconds
        kDynamicReplicationWindowCleanupInterval{1000};
    static constexpr uint64_t kDynamicReplicationAdmissionThreadSleepMs = 100;
    static constexpr size_t kDynamicReplicationWindowEntryLimit = 50000;
    static constexpr size_t kDynamicReplicationWindowCleanupBudget = 256;
    static constexpr size_t kDynamicReplicationAdmissionQueueLimit = 50000;
    static constexpr size_t kDynamicReplicationAdmissionBatchSize = 64;
    static constexpr double kDynamicReplicationTargetHighWatermark = 0.85;

    bool DynamicReplicationEnabled() const;
    static uint64_t DynamicReplicationStableScore(const std::string& key,
                                                  const std::string& segment);
    bool DynamicReplicationEnforce() const;
    uint32_t DynamicReplicationAdmissionMinHits() const;
    void CleanupDynamicReplicationWindowsLocked(
        std::chrono::steady_clock::time_point now, std::chrono::seconds window);
    bool ObserveDynamicReplicationAccess(const ObjectIdentity& object_id);
    bool DynamicReplicationHeatAdmitted(const ObjectIdentity& object_id);
    void MaybeQueueDynamicReplicaProposal(const ObjectIdentity& object_id);
    void EnqueueDynamicReplicaProposal(const ObjectIdentity& object_id);
    void TrySubmitDynamicReplicaProposal(const ObjectIdentity& object_id);
    tl::expected<ReplicaActionLease, ErrorCode>
    SubmitReplicaActionProposalLocked(const ReplicaActionProposal& proposal);
    uint64_t DynamicReplicationVersionEpoch(
        const ObjectMetadata& metadata) const;
    void ClearDynamicReplicationStateForKey(TenantState& tenant_state,
                                            const std::string& key);
    void CleanupExpiredDynamicReplicationState();
    bool HasDynamicReplicationPending(TenantState& tenant_state,
                                      const std::string& key);
    std::optional<DynamicReplicaPlan> SelectDynamicReplicaPlan(
        const std::string& object_key, const ObjectMetadata& metadata,
        const std::optional<std::string>& preferred_target_segment,
        std::string target_domain);
    tl::expected<UUID, ErrorCode> SubmitDynamicReplicaCopyTask(
        const ObjectIdentity& object_id, const DynamicReplicaPlan& plan,
        const UUID& lease_id, uint64_t version_epoch);
    tl::expected<void, ErrorCode> ValidateDynamicReplicaPendingForCopyStart(
        TenantState& tenant_state, const std::string& key,
        const UUID& dynamic_replication_lease_id, const UUID& client_id,
        const std::string& source_segment, uint64_t current_version_epoch,
        uint64_t dynamic_replication_version_epoch,
        const std::vector<std::string>& target_segments);
    void RegisterDynamicReplicaStart(
        TenantState& tenant_state, ObjectMetadata& metadata,
        const std::string& key, const std::string& source_segment,
        uint64_t version_epoch, const std::vector<std::string>& target_segments,
        const std::vector<ReplicaID>& replica_ids);
    static int64_t DynamicReplicationNowMs();

    const bool enable_oplog_;
    const uint32_t oplog_batch_max_entries_;

    // cluster id for persistent sub directory
    const std::string cluster_id_;
    // root filesystem directory for persistent storage
    const std::string root_fs_dir_;
    // storage backend eviction configuration
    const bool enable_disk_eviction_;
    const uint64_t quota_bytes_;
    const bool enable_multi_tenants_;
    std::unique_ptr<TenantQuotaPolicyStore> tenant_quota_policy_store_;
    mutable std::mutex tenant_quota_policy_mutex_;
    mutable std::mutex tenant_quota_recompute_mutex_;
    ShardedTenantQuotaTable<1024> tenant_quota_table_;

    // HTTP metadata server pointer for cleanup on client timeout
    // nullptr means cleanup is disabled
    HttpMetadataServer* http_metadata_server_{nullptr};

    // Remote HTTP metadata client, used when the metadata server is deployed
    // separately. nullptr = no remote cleanup (co-located prefers the pointer).
    std::shared_ptr<MetadataStoragePlugin> http_metadata_remote_;

    // Cached HTTP metadata key prefix (initialized once at startup)
    std::string http_metadata_prefix_;

    // Async worker for remote cleanup: segments are enqueued from the client
    // monitor thread so a slow/unreachable server never blocks heartbeats.
    std::thread http_metadata_cleanup_thread_;
    std::atomic<bool> http_metadata_cleanup_running_{false};
    std::mutex http_metadata_cleanup_mutex_;
    std::condition_variable http_metadata_cleanup_cv_;
    std::vector<std::string> http_metadata_cleanup_queue_;

    void HttpMetadataCleanupThreadFunc();

    // Clean up HTTP metadata (mooncake/ram/*, mooncake/rpc_meta/*) for a
    // segment. For the co-located case this is synchronous (no network I/O);
    // for the remote case it enqueues to the async cleanup worker.
    void cleanupHttpMetadata(const std::string& segment_name);

    bool use_disk_replica_{false};
    bool enable_dfs_{false};
    std::unique_ptr<DfsGlobalAllocator> dfs_allocator_;

    // Segment management
    SegmentManager segment_manager_;
    LocalSsdManager local_ssd_manager_;
    NoFSegmentManager nof_segment_manager_;
    BufferAllocatorType memory_allocator_type_;
    const AllocationStrategyType allocation_strategy_type_;
    std::shared_ptr<AllocationStrategy> allocation_strategy_;
    // A second memory replica on another host for puts of one replica, or
    // the EC of the SSD tier (config: cross_host_replica_mode). OFF with
    // CXL, without offload, and with offload_on_evict; mem1_ssd_ecN is OFF
    // with enable_oplog too.
    CrossHostReplicaMode cross_host_replica_mode_{CrossHostReplicaMode::OFF};
    // mem1_ssd_ecN (erasure-coding.md 10): N, and the EC flags, checked and
    // kept for the EC bucket manager. Set once at construction.
    uint32_t ec_max_stripe_width_{kDefaultEcMaxStripeWidth};
    uint32_t ec_min_stripe_width_{kDefaultEcMinStripeWidth};
    uint64_t ec_rebuild_read_bytes_per_host_{kDefaultEcRebuildReadBytesPerHost};
    EcFaultDomain ec_fault_domain_{EcFaultDomain::HOST};
    // --client_delist_s, every mode (client-state.md 3.3; 0: delisted at
    // client_ttl).
    uint64_t client_delist_s_{kDefaultClientDelistSec};
    // The EC bucket manager (erasure-coding.md 3.1): under mem1_ssd_ecN on
    // the node that serves, one a term of leadership (a new epoch each:
    // 4.3); none on a Simple HA standby. Soft state: not in the WAL nor the
    // checkpoint. Access it through LoadEcBucketManager() /
    // std::atomic_store (the BGRL threads take a reference a call).
    std::shared_ptr<EcBucketManager> ec_bucket_manager_;
    std::shared_ptr<EcBucketManager> LoadEcBucketManager() const {
        return std::atomic_load(&ec_bucket_manager_);
    }
    EcBucketManager::Options EcBucketManagerOptions();
    // Under mem1_ssd_ecN, starts a bucket manager unless one runs.
    void StartEcBucketManager();
    void StopEcBucketManager();
    // RemoveAll (R16): the clients clear their disks.
    void ResetEcBucketManager();

    // Expired clients (client-state.md 3.2-3.4; under mem1_ssd_ecN the
    // degraded owners of erasure-coding.md 7.1, 15.5 G1-G6): a client past
    // its TTL with a local disk keeps it registered (no UNMOUNT, not
    // departing); its LOCAL_DISK replicas are unreadable, and stale for
    // puts, but under EC those whose bucket is in a live stripe (decoded by
    // the readers, rebuilt on the stripes' parities); its heartbeats say
    // lost. It leaves when it pings again (the same instance: readable as
    // before, no rescan). It is delisted (its local disk unmounted, as any)
    // --client_delist_s after, or once a new instance holds its disk
    // endpoint (under EC, and while a member of stripes, once it is a member
    // of none: their rebuilds need its registrations). Not persisted: a
    // promotion or a restore enters a local disk owner without a memory
    // segment as expired anew (3.4), a new leader expires the others again.
    // ~100 B a client.
    struct ExpiredClient {
        std::chrono::steady_clock::time_point since;
        std::chrono::steady_clock::time_point last_ping;
        // Taken off the capacity metric while expired.
        int64_t capacity_excluded{0};
        // A new instance holds its disk endpoint (3.3).
        bool new_instance{false};
        // Being unmounted (delisted): no longer recovered by a ping.
        bool ending{false};
    };
    mutable std::shared_mutex expired_mutex_;
    std::unordered_map<UUID, ExpiredClient, boost::hash<UUID>>
        expired_clients_;  // guarded by expired_mutex_
    // expired_clients_.size(): the readers look at the clients only while
    // it is not 0.
    std::atomic<size_t> expired_count_{0};
    // The expired clients as the readers see them (IsExpiredOwner, the
    // replica queries' hot path): their ids in slots of relaxed atomics, no
    // lock; past kExpiredSlots (never in practice: whole hosts failing)
    // the map under its lock. Written under expired_mutex_.
    static constexpr size_t kExpiredSlots = 64;
    struct ExpiredSlot {
        std::atomic<uint64_t> first{0};
        std::atomic<uint64_t> second{0};
    };
    std::array<ExpiredSlot, kExpiredSlots> expired_slots_;
    std::atomic<size_t> expired_slots_used_{0};  // the highest used + 1
    std::atomic<bool> expired_overflow_{false};
    // Under expired_mutex_ (unique).
    void AddExpiredSlot(const UUID& client_id);
    void RemoveExpiredSlot(const UUID& client_id);
    // Whether `owner` is expired. O(slots used): a few relaxed loads.
    bool IsExpiredOwner(const UUID& owner) const;
    // A LOCAL_DISK replica of an expired owner.
    bool IsExpiredReplica(const Replica& replica) const;
    // nullopt: not an expired owner's LOCAL_DISK replica; else whether a
    // reader decodes it (EC: its bucket is in a live stripe; false in the
    // other modes). O(1): the slots, a table lookup. `bm`: the bucket
    // manager if the caller has it, else it is loaded.
    std::optional<bool> ExpiredReplicaDecodable(
        const Replica& replica, const EcBucketManager* bm = nullptr) const;
    bool IsUnreadableExpiredReplica(const Replica& replica,
                                    const EcBucketManager* bm = nullptr) const;
    // has_stale_local_disk_client, but an expired owner's replica only once
    // a reader cannot decode it (G3).
    bool IsStaleLocalDiskReplica(
        const Replica& replica,
        const std::unordered_set<UUID, boost::hash<UUID>>& alive_clients) const;
    void MarkClientExpired(const UUID& client_id,
                           std::chrono::steady_clock::time_point last_ping,
                           bool new_instance);
    // A ping of an expired client (the same instance); false if it is not
    // one.
    bool RecoverExpiredClient(const UUID& client_id);
    // An expired client (not being delisted) reports a new disk capacity:
    // it is what its return puts back in the metric. False if it is not
    // one (the caller updates the metric).
    bool UpdateExpiredCapacity(const UUID& client_id, int64_t capacity_bytes);
    void CheckExpiredClients(std::chrono::steady_clock::time_point now);
    void DelistClient(const UUID& client_id);
    void ClearExpiredClients();
    // The disk endpoint of each client (client-state.md 3.3): the
    // transport_endpoint of its LOCAL_DISK replicas (ip:port), taken from
    // its first offload notification. Another client at an expired one's
    // endpoint is its new instance (its disk wiped): that one is delisted.
    // Not persisted. ~64 B a client.
    mutable std::mutex client_disk_endpoint_mutex_;
    std::unordered_map<UUID, std::string, boost::hash<UUID>>
        client_disk_endpoint_;  // guarded by client_disk_endpoint_mutex_
    // One lookup a batch; a client's first marks the expired clients at its
    // endpoint, O(clients) once a client.
    void RecordDiskEndpoint(
        const UUID& client_id,
        const std::vector<StorageObjectMetadata>& metadatas);
    void ForgetDiskEndpoint(const UUID& client_id);
    // Whether a client other than `client_id`, its local disk mounted and
    // not expired, holds `client_id`'s disk endpoint. O(clients).
    bool DiskEndpointHeldByLiveClient(const UUID& client_id);
    // Cancels the promotions in shard `shard_idx` read from the disks of
    // `holders`, expired clients whose disks are kept (client-state.md 3.2):
    // they will not run them, and their slots would be held until the
    // reaper's put_start_release_timeout_sec. A holder no longer expired is
    // left alone. The caller holds snapshot_mutex_ shared; this takes the
    // shard's lock. O(the shard's tenants and promotion tasks); none while
    // no promotion is in flight. Returns how many it cancelled, and adds
    // each holder's to `by_holder` if given.
    size_t CancelHolderPromotionsInShard(
        size_t shard_idx,
        const std::unordered_set<UUID, boost::hash<UUID>>& holders,
        std::unordered_map<UUID, size_t, boost::hash<UUID>>* by_holder =
            nullptr);
    // The replicas `which` selects, with the accounting of an owner sweep
    // (usage, promotion tasks, disk object count). With the shard lock.
    void DropLocalDiskReplicas(
        TenantState& tenant_state, const TenantId& tenant_id,
        const std::string& key, ObjectMetadata& metadata,
        MetadataShardAccessorRW& shard,
        const std::function<bool(const Replica&)>& which);
    // ReplaceLocalDisk's items a call at most (the client sends 1024).
    static constexpr size_t kEcMaxReplaceItems = 65536;
    // The live stripes of the LOCAL_DISK replicas among `replicas`, one
    // lookup each (BatchGetReplicaListImpl): they were read at `now_min`
    // (R17, both queries, a read of any replica of the key), and, with
    // `views`, each one's index goes into the stripe_idx of its location
    // in `locations` (BatchGetReplicaListEc, one per replica or empty) when
    // a reader can decode the value from it (EcBucketManager::Lookup).
    static void ResolveEcStripes(
        EcBucketManager& bucket_manager,
        const std::vector<Replica::Descriptor>& replicas, uint32_t now_min,
        EcBucketManager::StripeViews* views,
        std::vector<ReplicaLocation>* locations);

    enum class CrossHostAllocFailure {
        kNone,
        kNoEligibleHost,  // No other host has a segment whose owner offloads
        kNoSpace,         // Every eligible host is full
    };
    // Allocates the cross-host second replica of a put whose first memory
    // replica is `first`. Eligible segments are the allocatable memory
    // segments of the hosts other than the first replica's host (the host_id
    // of its segment) whose owner has a LOCAL_DISK with offload enabled.
    // random and local_first pick an eligible host weighted by its memory
    // free ratio (see AllocateByFreeRatio); free_ratio_first and
    // ssd_free_ratio_first run their own ranking over the eligible segments.
    // mem1_ssd2 (cross-host-replica.md 11): the second memory replica of a
    // write goes once its owner has offloaded it and nobody may be reading
    // it, from the eviction thread. In memory only: a node that stops
    // leading drops the queue, and the objects left keep both memory
    // replicas until evicted.
    //
    // A queue in the order of arrival. A replica waits one read lease
    // (default_kv_lease_ttl_) from its arrival: every lease is granted for
    // that long, so the object's lease of then has ended, and those that
    // arrived first are due first. Only the front is looked at; one not due
    // ends the round. One due is taken out and checked: leased again
    // meanwhile, or pinned, it goes to the back for another lease, so it
    // never holds up those behind it.
    struct SecondMemoryDrop {
        std::chrono::steady_clock::time_point due;
        ObjectIdentity object_id;
        ReplicaID replica_id;
        uint64_t size;
    };
    // Queues the drop of `replica_id` of `metadata`. With the shard lock
    // held. Not queued once the queue holds
    // second_memory_drop_queue_limit_: that replica stays, the object
    // keeping both memory replicas until evicted, as under mem2_ssd2.
    void DropSecondMemoryReplicaLater(const ObjectIdentity& object_id,
                                      const ObjectMetadata& metadata,
                                      ReplicaID replica_id);
    // Takes those due by `now` from the front (at most
    // kSecondMemoryDropBatch; their number is returned) and checks each
    // under its shard lock, leases against `wall_now`: gone meanwhile, it is
    // forgotten; leased or pinned, it waits again; the object's only
    // readable replica, it is kept; else it is dropped.
    size_t RunSecondMemoryDrops(std::chrono::steady_clock::time_point now,
                                std::chrono::system_clock::time_point wall_now);
    void ClearSecondMemoryDrops();
    static constexpr size_t kSecondMemoryDropBatch = 4096;
    // --mem1_ssd2_drop_queue_limit, set once at construction. One waiting
    // again was in the queue, and goes back whatever its length.
    size_t second_memory_drop_queue_limit_ = 1000000;
    std::mutex second_memory_drops_mutex_;
    std::deque<SecondMemoryDrop> second_memory_drops_
        GUARDED_BY(second_memory_drops_mutex_);
    uint64_t second_memory_drop_bytes_ GUARDED_BY(second_memory_drops_mutex_) =
        0;

    // `fenced`: segments of sub-healthy clients, not taken.
    std::optional<Replica> AllocateCrossHostReplica(
        const ScopedAllocatorAccess& allocator_access, uint64_t value_length,
        const Replica& first, const std::set<std::string>& fenced,
        CrossHostAllocFailure& failure);

    // Allocates `value_length` from one of `hosts` (each a list of segment
    // names), picked at random weighted by its memory free ratio (free bytes
    // over capacity, summed over its listed segments; all hosts equally when
    // every ratio is zero); on that host a segment is picked the same way.
    // A segment that has no room is dropped, then a host with none left, and
    // the pick is repeated.
    std::optional<Replica> AllocateByFreeRatio(
        const AllocatorManager& allocator_manager, uint64_t value_length,
        std::vector<std::vector<std::string>> hosts);

    // Protection state of objects under cross-host replicas: pending (two
    // hosts have a readable replica, at least one of them only in memory),
    // established (two hosts have a LOCAL_DISK replica) or degraded (one
    // host). The eviction thread samples one shard per
    // kProtectionStatsShardInterval and publishes the scaled-up counts by
    // state and object age once it has gone through every shard.
    void RunProtectionStatsStep(std::chrono::steady_clock::time_point now);
    static constexpr std::chrono::milliseconds kProtectionStatsShardInterval{
        100};
    static constexpr size_t kProtectionStatsSamplesPerShard = 256;
    // Touched by the eviction thread only.
    size_t protection_stats_cursor_{0};
    std::chrono::steady_clock::time_point protection_stats_next_{};
    std::array<std::array<double, 4>, 3> protection_objects_{};
    std::array<std::array<double, 4>, 3> protection_bytes_{};

    std::unique_ptr<SnapshotObjectStore> snapshot_object_store_;
    std::unique_ptr<ha::SnapshotCatalogStore> snapshot_catalog_store_;
    std::unique_ptr<MasterSnapshotRepository> snapshot_repository_;
    std::unique_ptr<ha::MasterSnapshotCodec> snapshot_codec_;
    mutable std::shared_mutex snapshot_mutex_;

    // -- Exclusive snapshot_mutex_ ahead of a served checkpoint --
    //
    // snapshot_mutex_ is a glibc rwlock, which lets new readers in while a
    // writer waits. The workers serving a Simple HA checkpoint take it
    // shared one shard after another, 32 at once, so it is almost never
    // free, and an exclusive acquisition (remount, unmount, client expiry,
    // leader start/stop) waited 3.77 s in the 11-06 scale run. Each
    // exclusive acquisition is counted while it waits, and a checkpoint read
    // that finds one waiting holds off before taking the lock shared, so
    // the writer gets in once the shard copies in progress end. The lock
    // itself and its other readers are unchanged.
    //
    // Counts the acquisition from construction until Acquired() (or
    // destruction); records its wait.
    class SnapshotExclusiveWait {
       public:
        SnapshotExclusiveWait(MasterService* service, const char* caller);
        ~SnapshotExclusiveWait() { Acquired(); }
        SnapshotExclusiveWait(const SnapshotExclusiveWait&) = delete;
        SnapshotExclusiveWait& operator=(const SnapshotExclusiveWait&) = delete;
        void Acquired();

       private:
        MasterService* service_;
        const char* caller_;
        std::chrono::steady_clock::time_point start_;
        bool counted_{true};
    };
    // snapshot_mutex_ exclusively, counted as above.
    std::unique_lock<std::shared_mutex> LockSnapshotExclusive(
        const char* caller);
    // Called by a checkpoint read before it takes snapshot_mutex_ shared:
    // while an exclusive acquisition waits, waits for it to get the lock,
    // for at most kCheckpointWriterYieldMax, so a run of exclusive
    // acquisitions cannot starve the checkpoint.
    void YieldToSnapshotWriters();
    static constexpr std::chrono::milliseconds kCheckpointWriterYieldMax{200};
    // An exclusive acquisition that waited this long is logged.
    static constexpr std::chrono::milliseconds kSnapshotExclusiveWaitLogged{
        1000};
    std::atomic<int> snapshot_exclusive_waiters_{0};
    std::mutex snapshot_writer_yield_mutex_;
    std::condition_variable snapshot_writer_yield_cv_;

    // Discarded replicas management
    const std::chrono::seconds put_start_discard_timeout_sec_;
    const std::chrono::seconds put_start_release_timeout_sec_;
    class DiscardedReplicas {
       public:
        DiscardedReplicas() = delete;

        DiscardedReplicas(std::vector<Replica>&& replicas,
                          std::chrono::system_clock::time_point ttl,
                          uint64_t object_size)
            : replicas_(std::move(replicas)),
              ttl_(ttl),
              mem_size_(0),
              object_size_(object_size) {
            for (auto& replica : replicas_) {
                if (replica.is_memory_replica()) {
                    mem_size_ += replica.get_memory_buffer_size();
                }
            }
            MasterMetricManager::instance().inc_put_start_discard_cnt(
                1, mem_size_);
        }

        ~DiscardedReplicas() {
            MasterMetricManager::instance().inc_put_start_release_cnt(
                1, mem_size_);
        }

        uint64_t memSize() const { return mem_size_; }

        bool isExpired(const std::chrono::system_clock::time_point& now) const {
            return ttl_ <= now;
        }

       private:
        friend class MetadataSerializer;
        std::vector<Replica> replicas_;
        std::chrono::system_clock::time_point ttl_;
        uint64_t mem_size_;
        uint64_t object_size_{0};
    };
    std::mutex discarded_replicas_mutex_;
    std::list<DiscardedReplicas> discarded_replicas_
        GUARDED_BY(discarded_replicas_mutex_);
    size_t offloading_queue_limit_ = 50000;
    double offload_cap_ratio_ = 0.5;

    // Task manager
    ClientTaskManager task_manager_;

    struct ActiveDrainTask {
        UUID task_id;
        TenantId tenant_id;
        std::string key;
        std::string source_segment;
        std::string target_segment;
        size_t bytes;
        std::string unit_key;
    };

    struct DrainJob {
        mutable std::mutex mutex;
        UUID id;
        JobType type{JobType::DRAIN};
        JobStatus status{JobStatus::CREATED};
        CreateDrainJobRequest request;
        std::chrono::system_clock::time_point created_at;
        std::chrono::system_clock::time_point last_updated_at;
        std::string message;
        uint64_t succeeded_units{0};
        uint64_t failed_units{0};
        uint64_t blocked_units{0};
        uint64_t migrated_bytes{0};
        std::unordered_map<UUID, ActiveDrainTask, boost::hash<UUID>>
            active_tasks;
        std::unordered_set<std::string> completed_unit_keys;
        std::unordered_map<std::string, uint32_t> retry_counts;
        std::unordered_set<std::string> terminal_failed_unit_keys;
    };

    static constexpr uint32_t kMaxDrainUnitRetries = 3;

    tl::expected<void, ErrorCode> ValidateDrainRequest(
        const CreateDrainJobRequest& request);
    tl::expected<void, ErrorCode> ValidateDrainRequestLocked(
        ScopedSegmentAccess& segment_access,
        const CreateDrainJobRequest& request);
    void ProcessDrainJobs();
    void RefreshDrainJobTasks(DrainJob& job);
    void ScheduleDrainJobTasks(DrainJob& job);
    bool MaybeCompleteDrainJob(DrainJob& job);
    std::optional<std::string> SelectDrainTargetForKey(
        const ObjectMetadata& metadata, const std::string& source_segment,
        const std::vector<std::string>& requested_targets);
    std::string MakeDrainUnitKey(const TenantId& tenant_id,
                                 const std::string& key,
                                 const std::string& source_segment) const;

    std::thread job_dispatch_thread_;
    std::atomic<bool> job_dispatch_running_{false};
    static constexpr uint64_t kJobDispatchThreadSleepMs = 500;
    std::mutex job_mutex_;
    std::unordered_map<UUID, std::shared_ptr<DrainJob>, boost::hash<UUID>>
        drain_jobs_ GUARDED_BY(job_mutex_);

    std::unique_ptr<KvEventPublisher> kv_event_publisher_;

    static KvEventConfig BuildKvEventConfig(const MasterServiceConfig& config);
    static std::string MediumForReplicaType(ReplicaType replica_type);
    static std::string MediumForMetadata(const ObjectMetadata& metadata);
    void PublishKvStored(const std::string& key, ReplicaType replica_type,
                         const ObjectMetadata& metadata,
                         const TenantId& tenant_id);
    void PublishKvRemoved(const std::string& key,
                          const ObjectMetadata& metadata,
                          const TenantId& tenant_id);
    void PublishKvRemoved(const std::string& key, const std::string& medium,
                          const TenantId& tenant_id,
                          const std::string& group_id);
    void PublishKvRemovedAfterEvict(const std::string& key,
                                    uint64_t freed_bytes,
                                    const std::string& medium,
                                    const ObjectMetadata& metadata,
                                    const TenantId& tenant_id);

    // OpLog publishing
    std::shared_ptr<HaKvBackend> batch_oplog_kv_backend_;
    std::unique_ptr<OpLogBatchStorage> batch_oplog_storage_;
    std::unique_ptr<OrderedOpLogWriter> ordered_oplog_writer_;
    // Simple HA in-memory WAL. Present only while this node serves as the
    // Simple HA leader. Access it through LoadSimpleHAWal() /
    // std::atomic_store so a demotion cannot free it under an append.
    std::shared_ptr<ha::simple_ha::SimpleHAWal> simple_ha_wal_;
    // The WAL a shutdown took off the leader (StopSimpleHALeader with
    // move_drain=false), freed with the service. The role controller releases
    // leadership only after StopSimpleHALeader returns, and freeing a full
    // ring there, entry by entry under simple_ha_state_mutex_, kept the peer
    // from taking over: 8.3 s for 31.5M entries on 11-10. Guarded by
    // simple_ha_state_mutex_.
    std::shared_ptr<ha::simple_ha::SimpleHAWal> simple_ha_shutdown_wal_;
    // Leader-side checkpoint session. The pointer is guarded by
    // simple_ha_state_mutex_; a checkpoint serialize thread keeps its own
    // reference so that it serializes without the state mutex, and a
    // demotion's Invalidate() turns its answer into an invalid checkpoint.
    std::shared_ptr<ha::simple_ha::SimpleHACheckpointSession>
        simple_ha_checkpoint_;
    // Local checkpoint: standby state, the move-drain target on demotion and
    // the source of the serving state on promotion. Created whenever Simple
    // HA is enabled; its records live in the hot store below.
    std::shared_ptr<ha::simple_ha::LocalCheckpoint>
        simple_ha_local_checkpoint_;
    // The hot standby store (design note 04): the standby's records kept in
    // the serving structures, so a promotion moves them into the serving
    // state instead of rebuilding them. Owned by the local checkpoint and
    // used only under its lock (LocalCheckpoint::WithStore).
    class SimpleHAHotStore;
    SimpleHAHotStore* simple_ha_hot_store_{nullptr};
    // simple_ha_hot_standby.cpp. The promotion and the move-drain hold
    // simple_ha_state_mutex_, client_mutex_ and snapshot_mutex_ exclusively
    // with the serve gate closed, like the drain.
    std::unique_ptr<ha::simple_ha::RecordStore> MakeSimpleHAHotStore();
    ha::simple_ha::SimpleHARestoreStats MoveSimpleHAHotStoreIntoServing()
        NO_THREAD_SAFETY_ANALYSIS;
    ha::simple_ha::SimpleHADrainStats MoveServingIntoSimpleHAHotStore()
        NO_THREAD_SAFETY_ANALYSIS;
    const uint64_t simple_ha_wal_slots_;
    const uint64_t simple_ha_wal_max_bytes_;
    const uint32_t simple_ha_checkpoint_timeout_ms_;
    const uint32_t simple_ha_restored_client_grace_ms_;
    const uint32_t simple_ha_checkpoint_shard_worker_num_;
    // Leader start/stop hold this exclusively; the sync RPC handlers and the
    // probe hold it shared, so a demotion waits for in-flight handlers and
    // never serves a checkpoint page from a half-drained shard. Lock order:
    // simple_ha_state_mutex_ -> client_mutex_ -> snapshot_mutex_.
    mutable std::shared_mutex simple_ha_state_mutex_;
    // Clients restored from the local checkpoint that have not remounted yet.
    // They are in ok_client_ (their restored replicas are live), but Ping
    // still answers NEED_REMOUNT so they remount and re-publish their segment
    // descriptors to the new leader. Guarded by client_mutex_.
    std::unordered_set<UUID, boost::hash<UUID>>
        simple_ha_pending_remount_clients_;
    // Until this steady-clock time, the client monitor does not expire a
    // client that is still in simple_ha_pending_remount_clients_: its
    // heartbeat may be stuck in a ping to the old leader for a whole RPC
    // timeout. Set by the promotion, reset by the move-drain; the minimum when
    // no promotion grace runs.
    std::atomic<std::chrono::steady_clock::rep>
        simple_ha_restored_client_grace_until_{
            std::numeric_limits<std::chrono::steady_clock::rep>::min()};
    // The end of the promotion grace when `client_id` is still pending
    // remount at `now` and the grace has not ended; nullopt otherwise.
    std::optional<std::chrono::steady_clock::time_point>
    SimpleHARestoredClientGraceEnd(
        const UUID& client_id, std::chrono::steady_clock::time_point now) const;
    // Last move-drain / promotion restore outcome. Guarded by
    // simple_ha_state_mutex_.
    ha::simple_ha::SimpleHADrainStats simple_ha_last_drain_stats_;
    ha::simple_ha::SimpleHARestoreStats simple_ha_last_restore_stats_;
    // Set by StopSimpleHALeader from just before it releases leadership until
    // its move-drain is published: the state the drain leaves in the local
    // checkpoint (the drained WAL's incarnation and last sequence). The drain
    // holds simple_ha_state_mutex_ exclusively, so GetSimpleHAState answers
    // the peer's probe from here instead of waiting. A leaf lock: never wait
    // for another lock while holding it.
    mutable std::mutex simple_ha_demotion_mutex_;
    std::optional<SimpleHAGetStateResponse> simple_ha_demotion_state_;
    // Test hook invoked during a move-drain demotion after the leader key was
    // released and before the serving state is drained, with the drain's
    // locks held.
    std::function<void()> simple_ha_before_move_drain_for_testing_;
    // Test hook invoked once a local disk's replicas are swept and before its
    // UNMOUNT entry is appended: on the eviction thread when it commits the
    // target, in UnmountLocalDiskSegment with etcd HA, snapshot or CXL.
    std::function<void()> simple_ha_local_disk_unmount_observer_for_testing_;
    // Test hook invoked on the client monitor thread while it expires
    // clients: once their local disks are deregistered, and once the replica
    // sweep is done (before the UNMOUNT entries are appended). Set it before
    // the clients it observes mount: their first ping orders the write
    // before the monitor thread reads it.
    // kQueued: the expired clients' cleanup was handed to the eviction
    // thread (the client monitor thread goes on; not with etcd HA, snapshot
    // or CXL). kSwept: their replicas are gone (on the eviction thread, once
    // the last of their targets is committed, when it was handed over).
    enum class ClientExpiryStep { kDeregistered, kQueued, kSwept };
    std::function<void(ClientExpiryStep)> client_expiry_observer_for_testing_;
    // Serializes a change to one client's local disk registration (mount,
    // unmount, expiry, capacity, offloading flag) with its Simple HA WAL
    // entry, so changes of one client reach the WAL in the order they were
    // applied. Taken only with Simple HA, before client_mutex_ and
    // snapshot_mutex_, and never together with simple_ha_state_mutex_.
    static constexpr size_t kSimpleHALocalDiskLockStripes = 64;
    std::array<std::mutex, kSimpleHALocalDiskLockStripes>
        simple_ha_local_disk_locks_;
    // Returns an empty lock without Simple HA.
    std::unique_lock<std::mutex> LockSimpleHALocalDisk(const UUID& client_id);
    std::vector<std::unique_lock<std::mutex>> LockSimpleHALocalDisks(
        const std::vector<UUID>& client_ids);
    std::shared_ptr<ha::simple_ha::SimpleHAWal> LoadSimpleHAWal() const {
        return std::atomic_load(&simple_ha_wal_);
    }
    bool StartSimpleHALeaderLocked(ha::simple_ha::IncarnationId incarnation);
    // Move-drain / promotion restore bodies (simple_ha_serving_state.cpp).
    // The caller holds simple_ha_state_mutex_, client_mutex_ and
    // snapshot_mutex_ exclusively with the serve gate closed. The shard locks
    // they take through MetadataShardAccessorRW and the std:: mutexes are not
    // visible to the thread-safety analysis, hence NO_THREAD_SAFETY_ANALYSIS.
    ha::simple_ha::SimpleHADrainStats DrainSimpleHAServingStateLocked(
        ha::simple_ha::LocalCheckpoint& checkpoint) NO_THREAD_SAFETY_ANALYSIS;
    uint64_t CountSimpleHAObjects() const;
    // CountSimpleHAObjects for a caller that holds snapshot_mutex_ (either
    // mode); takes only the shard locks.
    uint64_t CountSimpleHAObjectsUnderSnapshotLock() const;
    mutable std::mutex simple_ha_gate_mutex_;
    SimpleHAServeGate simple_ha_serve_gate_;
    // Suppresses Simple HA WAL appends while serving state is being restored
    // from a snapshot / local checkpoint; restored records are the base state
    // of the new WAL instance, not mutations.
    std::atomic<bool> simple_ha_wal_suppressed_{false};
    // Read lease every object holds after a Simple HA promotion, in
    // system_clock ticks: the new leader does not know which objects its
    // predecessor leased to readers, so all of them count as leased until
    // this time (invariant 11). The minimum means no floor.
    std::atomic<std::chrono::system_clock::rep> simple_ha_lease_floor_{
        std::numeric_limits<std::chrono::system_clock::rep>::min()};
    // ObjectMetadata::IsLeaseExpired, also respecting the promotion floor.
    bool IsObjectLeaseExpired(const ObjectMetadata& metadata) const;
    bool IsObjectLeaseExpired(
        const ObjectMetadata& metadata,
        const std::chrono::system_clock::time_point& now) const;
    BatchOpLogWriterFactory batch_oplog_writer_factory_;

    // OpLog publishing helpers
    std::string SerializeMetadataForOpLog(const ObjectMetadata& metadata) const;
    std::string SerializeMetadataForOpLogWithoutMemReplicas(
        const ObjectMetadata& metadata) const;
    std::string SerializeMetadataForOpLogFromReplicaDescriptors(
        const ObjectMetadata& metadata,
        const std::vector<Replica::Descriptor>& replicas) const;
    ErrorCode InitializeBatchOpLogWriter(std::shared_ptr<HaKvBackend> backend);
    tl::expected<uint64_t, ErrorCode> AppendOpLogVisibleBeforeDurable(
        OpType type, const std::string& tenant_id, const std::string& key,
        const std::string& payload);
    tl::expected<OpLogEntry, ErrorCode> AppendOpLogWithDurableFinalize(
        OpType type, const std::string& tenant_id, const std::string& key,
        const std::string& payload, DurableFinalizeCallback callback);
    tl::expected<OrderedOpLogWriter::Reservation, ErrorCode>
    ReserveBatchOpLogSlot();
    tl::expected<OpLogEntry, ErrorCode> AppendReservedOpLogWithDurableFinalize(
        OrderedOpLogWriter::Reservation&& reservation, OpType type,
        const std::string& tenant_id, const std::string& key,
        const std::string& payload, DurableFinalizeCallback callback);

    // Invalid endpoints from standby that don't exist locally
    std::unordered_set<std::string> invalid_replica_endpoints_;

    // Keep DummyBufferAllocator alive after standby restore.
    // Key: transport_endpoint, Value: allocator.
    std::unordered_map<std::string, std::shared_ptr<BufferAllocatorBase>>
        standby_allocator_keepalive_;
    std::vector<StandbySegmentInfo> standby_memory_segments_;
    std::unordered_map<std::string, uint64_t> standby_accounted_memory_bytes_;

    ErrorCode ValidateStandbyRemountSegment(const Segment& segment) const;

    // `bm`: the bucket manager if the caller has it (the batch queries load
    // it once), else IsUnreadableExpiredReplica loads it when it needs it.
    bool IsReplicaReadable(const Replica& replica,
                           const EcBucketManager* bm = nullptr) const;
    bool HasReadableReplica(const ObjectMetadata& metadata) const;
    bool IsEvictableMemoryReplica(const Replica& replica) const;

    /**
     * Segment lifecycle persist helper. Tries to durably persist the
     * SEGMENT_MOUNT / SEGMENT_UNMOUNT entry up-front; on failure enqueues
     * the same OpLogEntry (with its already-allocated sequence_id) for
     * background retry so the standby segment registry eventually
     * converges. Suitable for paths where the local segment commit has
     * already happened (UnmountSegment) and rolling back is impossible.
     */
    void PersistSegmentOpForHAOrEnqueue(const char* why, OpType type,
                                        const std::string& key,
                                        const std::string& payload);
    void PersistSegmentOpForHAOrEnqueue(const char* why, OpType type,
                                        const TenantId& tenant_id,
                                        const std::string& key,
                                        const std::string& payload);

    /**
     * Helper to persist REMOVE OpLog for a key with strong-consistency.
     * @return OK on success, error on persist failure (caller must skip erase)
     */
    tl::expected<void, ErrorCode> PersistRemoveForHA(const char* why,
                                                     const std::string& key);
    tl::expected<void, ErrorCode> PersistRemoveForHA(const char* why,
                                                     const TenantId& tenant_id,
                                                     const std::string& key);

    /**
     * Build replica descriptors after removing replicas matching pred_fn.
     * Returns empty if no complete replicas remain.
     */
    std::vector<Replica::Descriptor> BuildRemainingReplicaDescriptors(
        const ObjectMetadata& metadata,
        const std::function<bool(const Replica&)>& should_remove) const;

    // -- Simple HA WAL hooks ------------------------------------------------
    // Appends the object's post-image (SET) or its absence (DEL). These are
    // no-ops when Simple HA is disabled. Callers must hold the metadata shard
    // lock that guards the object; the WAL ring lock is nested inside it.
    void AppendSimpleHAObjectPostImage(const TenantId& tenant_id,
                                       const std::string& key,
                                       const ObjectMetadata& metadata);
    ha::simple_ha::ObjectRecord BuildSimpleHAObjectRecord(
        const TenantId& tenant_id, const std::string& key,
        const ObjectMetadata& metadata) const;
    void AppendSimpleHAObjectDelete(const TenantId& tenant_id,
                                    const std::string& key);
    // Segment post-images. Callers hold the segment manager lock when the
    // record is built, then append before releasing it.
    ha::simple_ha::SegmentRecord MakeSimpleHASegmentRecord(
        const Segment& segment, const UUID& client_id,
        ha::simple_ha::SegmentKind kind) const;
    ha::simple_ha::SegmentRecord MakeSimpleHASegmentRecord(
        const NoFSegment& segment, const UUID& client_id) const;
    void AppendSimpleHASegmentMount(ha::simple_ha::SegmentRecord record);
    static ha::simple_ha::SegmentRecord MakeSimpleHALocalDiskRecord(
        const UUID& client_id, int64_t capacity_bytes, bool enable_offloading);
    // Appends the current capacity / offloading post-image of a local disk
    // registration. The caller holds LockSimpleHALocalDisk(client_id).
    void AppendSimpleHALocalDiskUpdate(const UUID& client_id);
    void AppendSimpleHASegmentUnmount(const UUID& segment_id,
                                      ha::simple_ha::SegmentKind kind,
                                      const UUID& client_id);

    // -- Simple HA checkpoint provider --------------------------------------
    std::vector<std::string> ListSimpleHATenantsForCheckpoint();
    tl::expected<std::vector<ha::simple_ha::SegmentRecord>, std::string>
    SnapshotSimpleHASegmentsForCheckpoint();
    tl::expected<std::vector<uint8_t>, std::string>
    SerializeSimpleHATenantShard(const std::string& tenant,
                                 uint32_t shard_index);

    // Shard workers may wait for segment operations. Keep segment owners
    // alive until the standby pool is drained.
    std::unique_ptr<ha::simple_ha::SimpleHACheckpointServePool>
        simple_ha_segment_pool_;
    // The standby's workers (design note 03, checkpoint fetched
    // concurrently): pull and merge checkpoint shards and run the per-shard
    // cleanup. Created with the service when Simple HA is enabled and kept
    // across role changes; apart from the serialize pool below, so neither
    // use holds the other's threads across a role change. Its tasks use the
    // local checkpoint, so it is destroyed right after the serialize pool.
    std::unique_ptr<ha::simple_ha::SimpleHACheckpointServePool>
        simple_ha_standby_pool_;
    // Serializes the checkpoint shards the peer asks for while this node
    // leads (design note 03, checkpoint fetched concurrently). Created with
    // the service when Simple HA is enabled and kept across role changes.
    // Its tasks use the service, so it is the last member: destroyed (and
    // its threads joined) first.
    std::unique_ptr<ha::simple_ha::SimpleHACheckpointServePool>
        simple_ha_checkpoint_serve_pool_;
};

}  // namespace mooncake
