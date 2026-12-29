#pragma once

#include <csignal>

#include <string>
#include <boost/functional/hash.hpp>
#include <cstdint>
#include <ylt/coro_rpc/coro_rpc_server.hpp>
#include <ylt/util/tl/expected.hpp>

#include "master_service.h"
#include "types.h"
#include "rpc_types.h"
#include "master_config.h"
#include "kv_event/kv_event_publisher.h"
#include "segment.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <thread>
#include <vector>

namespace mooncake {

// Forward declaration
class HttpMetadataServer;
class WrappedMasterService {
   public:
    // Constructor with optional metadata-cleanup-on-timeout configuration.
    // - http_metadata_server: in-process pointer used when the HTTP metadata
    //   server is co-located in the master process (nullptr = not co-located).
    // - http_metadata_remote_url: http(s) connection string used when the
    //   metadata server is deployed separately (empty = none). Only consulted
    //   when http_metadata_server is nullptr. If both are unset, cleanup is
    //   disabled.
    WrappedMasterService(const WrappedMasterServiceConfig& config,
                         HttpMetadataServer* http_metadata_server = nullptr,
                         const std::string& http_metadata_remote_url = "");

    ~WrappedMasterService();

    // Simple HA node lifecycle needs the underlying service to create/drop
    // the leader WAL and to install the serve gate.
    MasterService& GetMasterService() { return master_service_; }

    // The BatchExistKey requests queued for the lookup workers hold their RPC
    // connections, as the eviction thread's requests do (see
    // MasterService::RefuseKeyedRequests). RefuseBatchExistRequests stops
    // queuing new ones, answers the queued ones UNAVAILABLE_IN_CURRENT_STATUS
    // and waits for the running ones to answer: call it before the client RPC
    // listener stops (a Simple HA demotion). AcceptBatchExistRequests opens
    // the queue again before the listener starts (a promotion). Accepting
    // from construction.
    void RefuseBatchExistRequests();
    void AcceptBatchExistRequests();
    // Requests queued for or currently running on the lookup workers (tests).
    size_t QueuedBatchExistRequestsForTesting();
    size_t RunningBatchExistRequestsForTesting();

    tl::expected<bool, ErrorCode> ExistKey(
        const std::string& key, const std::string& tenant_id = "default");

    tl::expected<MasterMetricManager::CacheHitStatDict, ErrorCode>
    CalcCacheStats();

    std::vector<tl::expected<bool, ErrorCode>> BatchExistKey(
        const std::vector<std::string>& keys,
        const std::string& tenant_id = "default");

    tl::expected<
        std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
        ErrorCode>
    BatchQueryIp(const std::vector<UUID>& client_ids);

    tl::expected<std::vector<std::string>, ErrorCode> BatchReplicaClear(
        const std::vector<std::string>& object_keys, const UUID& client_id,
        const std::string& segment_name);

    // Callback-style handlers, as NotifyOffloadSuccess: GetReplicaListByRegex,
    // RemoveByRegex, RemoveAll, ReMountSegment, GracefulUnmountSegment and
    // UnmountLocalDiskSegment walk the metadata table or wait for
    // snapshot_mutex_ exclusively. The master runs them on its eviction
    // thread (see MasterService::ReMountSegmentAsync) and answers through
    // `context` once done, so the I/O thread their connection is bound to
    // goes on serving the others (pings included). The RPC ids come from the
    // qualified names and the arguments and results are unchanged, so
    // clients of either signature reach them.
    using RegexReplicaListResult = tl::expected<
        std::unordered_map<std::string, std::vector<Replica::Descriptor>>,
        ErrorCode>;
    void GetReplicaListByRegex(
        coro_rpc::context<RegexReplicaListResult> context,
        const std::string& str, const std::string& tenant_id);

    tl::expected<GetReplicaListResponse, ErrorCode> GetReplicaList(
        const std::string& key, const std::string& tenant_id = "default");

    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
    BatchGetReplicaList(const std::vector<std::string>& keys,
                        const std::string& tenant_id = "default");

    // BatchGetReplicaList with the locations of the values on SSD
    // (mem1_ssd_ecN; MasterService::BatchGetReplicaListEc): the same lookup,
    // metrics and logs. The RPC id is the MD5 of this qualified name, which
    // 2.0 clients declare too: never rename nor overload it.
    BatchGetReplicaListEcResponse BatchGetReplicaListEc(
        const std::vector<std::string>& keys,
        const std::string& tenant_id = "default");

    // The EC bucket manager's calls (erasure-coding.md 15.7,
    // MasterService::EcHeartbeat and EcStripeIdle). Their RPC ids are the
    // MD5 of these qualified names, which 2.0 clients declare too, with
    // these very signatures: never rename, overload nor change them.
    tl::expected<EcHeartbeatResponse, ErrorCode> EcHeartbeat(
        const EcHeartbeatRequest& request);
    tl::expected<std::vector<int64_t>, ErrorCode> EcStripeIdle(
        const std::vector<EcStripeId>& stripes);
    // A rebuild's keys made its P's LOCAL_DISK replicas (erasure-coding.md
    // 15.8; MasterService::ReplaceLocalDisk): one kReplace* result per
    // item. The same rule of names as above.
    tl::expected<std::vector<uint8_t>, ErrorCode> ReplaceLocalDisk(
        const ReplaceLocalDiskRequest& request);

    // Read-only admin variants: no lease grants, no promotion, no metric
    // updates.
    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
    BatchGetReplicaListForAdmin(const std::vector<std::string>& keys,
                                const std::string& tenant_id = "default");

    tl::expected<GetReplicaListResponse, ErrorCode> GetReplicaListForAdmin(
        const std::string& key, const std::string& tenant_id = "default");

    tl::expected<std::vector<Replica::Descriptor>, ErrorCode> PutStart(
        const UUID& client_id, const std::string& key,
        const uint64_t slice_length, const ReplicateConfig& config,
        const std::string& tenant_id = "default");

    tl::expected<void, ErrorCode> PutEnd(
        const UUID& client_id, const ObjectMeta& object_meta,
        ReplicaType replica_type = ReplicaType::ALL,
        const std::string& tenant_id = "default");

    tl::expected<void, ErrorCode> PutRevoke(
        const UUID& client_id, const std::string& key,
        ReplicaType replica_type = ReplicaType::ALL,
        const std::string& tenant_id = "default");

    std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
    BatchPutStart(const UUID& client_id, const std::vector<std::string>& keys,
                  const std::vector<uint64_t>& slice_lengths,
                  const ReplicateConfig& config,
                  const std::string& tenant_id = "default");

    std::vector<tl::expected<void, ErrorCode>> BatchPutEnd(
        const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
        ReplicaType replica_type = ReplicaType::ALL,
        const std::string& tenant_id = "default");

    std::vector<tl::expected<void, ErrorCode>> BatchPutRevoke(
        const UUID& client_id, const std::vector<std::string>& keys,
        ReplicaType replica_type = ReplicaType::ALL,
        const std::string& tenant_id = "default");

    tl::expected<std::vector<Replica::Descriptor>, ErrorCode> UpsertStart(
        const UUID& client_id, const std::string& key,
        const uint64_t slice_length, const ReplicateConfig& config,
        const std::string& tenant_id = "default");

    tl::expected<void, ErrorCode> UpsertEnd(
        const UUID& client_id, const ObjectMeta& object_meta,
        ReplicaType replica_type = ReplicaType::ALL,
        const std::string& tenant_id = "default");

    tl::expected<void, ErrorCode> UpsertRevoke(
        const UUID& client_id, const std::string& key,
        ReplicaType replica_type = ReplicaType::ALL,
        const std::string& tenant_id = "default");

    std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
    BatchUpsertStart(const UUID& client_id,
                     const std::vector<std::string>& keys,
                     const std::vector<uint64_t>& slice_lengths,
                     const ReplicateConfig& config,
                     const std::string& tenant_id = "default");

    std::vector<tl::expected<void, ErrorCode>> BatchUpsertEnd(
        const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
        const std::string& tenant_id = "default");

    std::vector<tl::expected<void, ErrorCode>> BatchUpsertRevoke(
        const UUID& client_id, const std::vector<std::string>& keys,
        const std::string& tenant_id = "default");

    tl::expected<void, ErrorCode> Remove(
        const std::string& key, bool force = false,
        const std::string& tenant_id = "default");

    void RemoveByRegex(coro_rpc::context<tl::expected<long, ErrorCode>> context,
                       const std::string& str, bool force,
                       const std::string& tenant_id);

    // RPC entry of RemoveAllObjects. The scalar result cannot carry an
    // ErrorCode, so a call rejected because this node is not serving (Simple
    // HA) fails at the RPC layer instead of answering 0.
    void RemoveAll(coro_rpc::context<long> context, bool force,
                   const std::string& tenant_id);
    // In the calling thread (the admin API). Returns
    // UNAVAILABLE_IN_CURRENT_STATUS when this node is not serving.
    tl::expected<long, ErrorCode> RemoveAllObjects(
        bool force = false, const std::string& tenant_id = "default");

    std::vector<tl::expected<void, ErrorCode>> BatchRemove(
        const std::vector<std::string>& keys, bool force = false,
        const std::string& tenant_id = "default");

    tl::expected<void, ErrorCode> MountSegment(const Segment& segment,
                                               const UUID& client_id);

    tl::expected<void, ErrorCode> MountNoFSegment(const NoFSegment& segment,
                                                  const UUID& client_id);

    void ReMountSegment(
        coro_rpc::context<tl::expected<void, ErrorCode>> context,
        const std::vector<Segment>& segments, const UUID& client_id);

    tl::expected<void, ErrorCode> ReMountNoFSegment(
        const std::vector<NoFSegment>& segments, const UUID& client_id);

    tl::expected<void, ErrorCode> UnmountSegment(const UUID& segment_id,
                                                 const UUID& client_id);

    void GracefulUnmountSegment(
        coro_rpc::context<tl::expected<void, ErrorCode>> context,
        const UUID& segment_id, const UUID& client_id,
        uint64_t grace_period_ms);

    tl::expected<void, ErrorCode> UnmountNoFSegment(const UUID& segment_id,
                                                    const UUID& client_id);

    [[nodiscard]] tl::expected<std::vector<NoFSegment>, ErrorCode>
    GetAllNoFSegments();

    [[nodiscard]] tl::expected<std::vector<NoFSegmentOwnerInfo>, ErrorCode>
    GetNoFSegmentsByName(const std::string& segment_name);

    tl::expected<std::string, ErrorCode> GetFsdir();

    tl::expected<GetStorageConfigResponse, ErrorCode> GetStorageConfig();

    tl::expected<PingResponse, ErrorCode> Ping(const UUID& client_id);

    tl::expected<std::string, ErrorCode> ServiceReady();

    // Callback-style handler: a pull parked for new WAL entries is answered
    // later through `context`, so the IO thread keeps serving other
    // requests. Clients call it as returning
    // tl::expected<SimpleHAPullWalResponse, ErrorCode>.
    void PullWal(
        coro_rpc::context<tl::expected<SimpleHAPullWalResponse, ErrorCode>>
            context,
        const SimpleHAPullWalRequest& request);

    tl::expected<SimpleHABeginCheckpointResponse, ErrorCode> BeginCheckpoint();

    // Callback-style handler: the shard is serialized on a checkpoint
    // serialize thread and answered through `context`, so the IO thread
    // keeps serving the probe and WAL pulls. The RPC id comes from the
    // qualified name, so clients of either signature reach it; they call it
    // as returning tl::expected<SimpleHACheckpointChunkResponse, ErrorCode>.
    void CheckpointChunk(
        coro_rpc::context<
            tl::expected<SimpleHACheckpointChunkResponse, ErrorCode>>
            context,
        const SimpleHACheckpointChunkRequest& request);

    tl::expected<SimpleHAGetStateResponse, ErrorCode> GetState();

    [[nodiscard]] TieredStorageUsageSnapshot GetStorageUsageSnapshot() const;

    tl::expected<std::vector<TenantQuotaSnapshot>, ErrorCode>
    ListTenantQuotaSnapshots();
    tl::expected<TenantQuotaSnapshot, ErrorCode> GetTenantQuotaSnapshot(
        const std::string& tenant_id);
    tl::expected<TenantQuotaSnapshot, ErrorCode> UpsertTenantQuotaPolicy(
        const std::string& tenant_id, uint64_t requested_quota_bytes);
    tl::expected<std::optional<TenantQuotaSnapshot>, ErrorCode>
    DeleteTenantQuotaPolicy(const std::string& tenant_id);
    tl::expected<uint64_t, ErrorCode> GetTenantQuotaAllocatableCapacityBytes();

    tl::expected<std::vector<std::string>, ErrorCode> GetAllKeysForAdmin();

    tl::expected<std::vector<std::string>, ErrorCode> GetAllSegmentsForAdmin();

    tl::expected<std::vector<MasterService::SegmentDetailInfo>, ErrorCode>
    GetSegmentsDetailForAdmin();

    tl::expected<std::pair<uint64_t, uint64_t>, ErrorCode> QuerySegmentForAdmin(
        const std::string& segment);

    tl::expected<void, ErrorCode> MountLocalDiskSegment(const UUID& client_id,
                                                        bool enable_offloading);

    void UnmountLocalDiskSegment(
        coro_rpc::context<tl::expected<void, ErrorCode>> context,
        const UUID& client_id);

    tl::expected<std::vector<OffloadTaskItem>, ErrorCode>
    OffloadObjectHeartbeat(const UUID& client_id, bool enable_offloading);

    tl::expected<bool, ErrorCode> PollRemoveAll(const UUID& client_id);

    tl::expected<void, ErrorCode> ReportSsdCapacity(
        const UUID& client_id, int64_t ssd_total_capacity_bytes);

    // Callback-style handler: the master processes the request on its
    // eviction thread and answers through `context` once processed, so the
    // IO thread only deserializes it. The RPC id comes from the qualified
    // name, so clients of either signature reach it; they call it as
    // returning tl::expected<void, ErrorCode>.
    void NotifyOffloadSuccess(
        coro_rpc::context<tl::expected<void, ErrorCode>> context,
        const UUID& client_id, const std::vector<OffloadTaskItem>& tasks,
        const std::vector<StorageObjectMetadata>& metadatas);
    // The request boundary of NotifyOffloadSuccess: every task names a valid
    // tenant (INVALID_PARAMS otherwise).
    tl::expected<void, ErrorCode> ValidateOffloadTasks(
        const std::vector<OffloadTaskItem>& tasks) const;

    // Promotion-on-hit RPCs.
    tl::expected<std::vector<PromotionTaskItem>, ErrorCode>
    PromotionObjectHeartbeat(const UUID& client_id);

    tl::expected<PromotionAllocStartResponse, ErrorCode> PromotionAllocStart(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id, uint64_t size,
        const std::vector<std::string>& preferred_segments);

    tl::expected<void, ErrorCode> NotifyPromotionSuccess(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id);

    tl::expected<void, ErrorCode> NotifyPromotionFailure(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id);

    std::vector<tl::expected<PromotionAllocStartResponse, ErrorCode>>
    BatchPromotionAllocStart(
        const UUID& client_id, const std::vector<PromotionTaskItem>& tasks,
        const std::vector<std::string>& preferred_segments);

    std::vector<tl::expected<void, ErrorCode>> BatchNotifyPromotionSuccess(
        const UUID& client_id, const std::vector<std::string>& keys,
        const std::vector<std::string>& tenant_ids);

    std::vector<tl::expected<void, ErrorCode>> BatchNotifyPromotionFailure(
        const UUID& client_id, const std::vector<std::string>& keys,
        const std::vector<std::string>& tenant_ids);

    tl::expected<UUID, ErrorCode> CreateDrainJob(
        const CreateDrainJobRequest& request);

    tl::expected<QueryJobResponse, ErrorCode> QueryDrainJob(const UUID& job_id);

    tl::expected<void, ErrorCode> CancelDrainJob(const UUID& job_id);

    tl::expected<SegmentStatus, ErrorCode> QuerySegmentStatus(
        const std::string& segment_name);
    tl::expected<SegmentStatus, ErrorCode> QuerySegmentStatusById(
        const UUID& segment_id);

    // Internal method called by supervisor during promotion; NOT an RPC
    // endpoint.
    tl::expected<void, ErrorCode> RestoreFromStandby(
        const std::vector<StandbyObjectEntry>& objects,
        uint64_t initial_oplog_sequence_id,
        const std::vector<StandbySegmentInfo>& segments);

    tl::expected<UUID, ErrorCode> CreateCopyTask(
        const std::string& key, const std::string& tenant_id,
        const std::vector<std::string>& targets);

    tl::expected<UUID, ErrorCode> CreateMoveTask(const std::string& key,
                                                 const std::string& tenant_id,
                                                 const std::string& source,
                                                 const std::string& target);

    tl::expected<QueryTaskResponse, ErrorCode> QueryTask(const UUID& task_id);

    tl::expected<std::vector<TaskAssignment>, ErrorCode> FetchTasks(
        const UUID& client_id, size_t batch_size);

    tl::expected<void, ErrorCode> MarkTaskToComplete(
        const UUID& client_id, const TaskCompleteRequest& request);

    tl::expected<CopyStartResponse, ErrorCode> CopyStart(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id, const std::string& src_segment,
        const std::vector<std::string>& tgt_segments);

    tl::expected<CopyStartResponse, ErrorCode> DynamicReplicaCopyStart(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id, const std::string& src_segment,
        const std::vector<std::string>& tgt_segments,
        const UUID& dynamic_replication_lease_id,
        uint64_t dynamic_replication_version_epoch);

    tl::expected<void, ErrorCode> CopyEnd(const UUID& client_id,
                                          const std::string& key,
                                          const std::string& tenant_id);
    tl::expected<void, ErrorCode> DynamicReplicaCopyEnd(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id, const UUID& dynamic_replication_lease_id,
        uint64_t dynamic_replication_version_epoch);

    tl::expected<void, ErrorCode> CopyRevoke(const UUID& client_id,
                                             const std::string& key,
                                             const std::string& tenant_id);
    tl::expected<void, ErrorCode> DynamicReplicaCopyRevoke(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id, const UUID& dynamic_replication_lease_id,
        uint64_t dynamic_replication_version_epoch);

    tl::expected<MoveStartResponse, ErrorCode> MoveStart(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id, const std::string& src_segment,
        const std::string& tgt_segment);

    tl::expected<void, ErrorCode> MoveEnd(const UUID& client_id,
                                          const std::string& key,
                                          const std::string& tenant_id);

    tl::expected<void, ErrorCode> MoveRevoke(const UUID& client_id,
                                             const std::string& key,
                                             const std::string& tenant_id);

    tl::expected<void, ErrorCode> EvictDiskReplica(const UUID& client_id,
                                                   const std::string& key,
                                                   const std::string& tenant_id,
                                                   ReplicaType replica_type);

    // Callback-style handler, as NotifyOffloadSuccess; clients call it as
    // returning std::vector<tl::expected<void, ErrorCode>>.
    void BatchEvictDiskReplica(
        coro_rpc::context<std::vector<tl::expected<void, ErrorCode>>> context,
        const UUID& client_id, const std::vector<std::string>& keys,
        const std::string& tenant_id, ReplicaType replica_type);

    // MasterService::BatchEvictDiskReplicaIfIdleAsync: the groups of keys
    // none of which was accessed within `min_idle_ms` are evicted, the
    // others kept. Callback-style, as BatchEvictDiskReplica; clients call
    // it as returning BatchEvictIfIdleResponse.
    void BatchEvictDiskReplicaIfIdle(
        coro_rpc::context<BatchEvictIfIdleResponse> context,
        const UUID& client_id, const std::vector<std::string>& keys,
        const std::vector<uint32_t>& group_sizes, uint64_t min_idle_ms,
        const std::string& tenant_id, ReplicaType replica_type);

    bool KvEventsEnabled() const;
    KvEventPublisher::Stats GetKvEventStats() const;

   private:
    friend void RegisterClientRpcService(coro_rpc::coro_rpc_server& server,
                                         WrappedMasterService& service);

    using BatchExistResults = std::vector<tl::expected<bool, ErrorCode>>;
    using BatchExistContext = coro_rpc::context<BatchExistResults>;

    void HandleBatchExistKey(BatchExistContext context,
                             std::vector<std::string> keys,
                             const std::string& tenant_id);

    // A BatchExistKey request above batch_exist_max_inline_keys_, queued for
    // the lookup workers.
    struct BatchExistRequest {
        BatchExistContext context;
        std::vector<std::string> keys;
        TenantId tenant_id;
        MasterService::BatchExistTerm term;
        std::chrono::steady_clock::time_point enqueue_time;
    };
    void RunBatchExistWorker();
    void ProcessBatchExistRequest(BatchExistRequest& request);

    // The body of BatchGetReplicaList and BatchGetReplicaListEc: the lookup,
    // its metrics and its logs. Given `ec`, its locations, stripes and peers
    // are set; the replicas are returned either way.
    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
    BatchGetReplicaListCounted(const char* rpc_name,
                               const std::vector<std::string>& keys,
                               const std::string& tenant_id,
                               BatchGetReplicaListEcResponse* ec);

    MasterService master_service_;
    const size_t batch_exist_max_inline_keys_;
    // A request not started within this time is answered
    // TASK_PENDING_LIMIT_EXCEEDED unprocessed. 0 = no limit.
    const std::chrono::milliseconds batch_exist_queue_timeout_;

    // The lookup workers and their queue. The workers are joined in the
    // destructor body, before master_service_ is destroyed.
    std::mutex batch_exist_mutex_;
    std::condition_variable batch_exist_work_cv_;
    std::condition_variable batch_exist_idle_cv_;
    std::deque<BatchExistRequest> batch_exist_queue_;
    size_t batch_exist_running_ = 0;
    bool batch_exist_accepting_ = true;
    bool batch_exist_stopping_ = false;
    // Set by RefuseBatchExistRequests so running lookups abort at the next
    // shard before the listener stops and StopSimpleHALeader clears the WAL.
    std::atomic<bool> batch_exist_refusing_{false};
    std::vector<std::thread> batch_exist_workers_;
};

// Registers every master RPC: RegisterClientRpcService and
// RegisterSimpleHAReplicationRpcService on one server.
void RegisterRpcService(coro_rpc::coro_rpc_server& server,
                        mooncake::WrappedMasterService& wrapped_master_service);
// Every RPC except the Simple HA replication ones.
void RegisterClientRpcService(
    coro_rpc::coro_rpc_server& server,
    mooncake::WrappedMasterService& wrapped_master_service);
// Simple HA peer RPCs: probe (GetState), checkpoint and WAL pull.
void RegisterSimpleHAReplicationRpcService(
    coro_rpc::coro_rpc_server& server,
    mooncake::WrappedMasterService& wrapped_master_service);

}  // namespace mooncake
