#pragma once

#include <compare>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "types.h"
#include "replica.h"
#include "task_manager.h"

namespace mooncake {

/**
 * @brief The outcome of the writes of a put, by replica ID.
 *
 * Sent with PutEnd when a put allocated more memory replicas than it asked
 * for (a cross-host second replica): `succeeded` holds the replicas written,
 * `failed` those whose write failed or was skipped. Together they are exactly
 * the object's PROCESSING memory replicas; the master commits the first and
 * frees the second.
 */
struct ReplicaWriteOutcome {
    std::vector<uint64_t> succeeded;
    std::vector<uint64_t> failed;
};
YLT_REFL(ReplicaWriteOutcome, succeeded, failed);

struct ObjectMeta {
    std::string key;
    std::optional<uint64_t> object_checksum;
    // Absent: every replica of the put is committed or none (the default,
    // and what a master that does not know the field does).
    struct_pack::compatible<ReplicaWriteOutcome, 1> replica_outcome;
};
YLT_REFL(ObjectMeta, key, object_checksum, replica_outcome);

enum class ReplicaActionType {
    ADD = 0,
};

struct ReplicaActionProposal {
    ReplicaActionType action{ReplicaActionType::ADD};
    UUID proposal_id{};
    std::string tenant_id{"default"};
    std::string key;
    std::string requester_domain;
    uint64_t observed_version_epoch{0};
    uint64_t object_size_bytes{0};
    std::string target_domain;
    std::optional<std::string> preferred_target_segment;
    int64_t expire_at_ms_epoch{0};
};
YLT_REFL(ReplicaActionProposal, action, proposal_id, tenant_id, key,
         requester_domain, observed_version_epoch, object_size_bytes,
         target_domain, preferred_target_segment, expire_at_ms_epoch);

struct ReplicaActionLease {
    UUID proposal_id{};
    UUID lease_id{};
    ReplicaActionType action{ReplicaActionType::ADD};
    std::string tenant_id{"default"};
    std::string key;
    std::string source_segment;
    std::string target_segment;
    std::string target_domain;
    uint64_t version_epoch{0};
    int64_t expire_at_ms_epoch{0};
    UUID task_id{};
};
YLT_REFL(ReplicaActionLease, proposal_id, lease_id, action, tenant_id, key,
         source_segment, target_segment, target_domain, version_epoch,
         expire_at_ms_epoch, task_id);

/**
 * @brief Response structure for Ping operation
 */
struct PingResponse {
    ViewVersionId view_version_id;
    ClientStatus client_status;

    PingResponse() = default;
    PingResponse(ViewVersionId view_version, ClientStatus status)
        : view_version_id(view_version), client_status(status) {}

    friend std::ostream& operator<<(std::ostream& os,
                                    const PingResponse& response) noexcept {
        return os << "PingResponse: { view_version_id: "
                  << response.view_version_id
                  << ", client_status: " << response.client_status << " }";
    }
};
YLT_REFL(PingResponse, view_version_id, client_status);

/**
 * @brief The heartbeat of a replica's owner, as the master last saw it.
 */
struct ReplicaHeartbeat {
    // Time since the owner's last ping, quantized: 0 while it is at most
    // 3 s (online), else floored to whole seconds. Milliseconds.
    uint64_t heartbeat_lost_ms{0};
    // The host of the replica: the host_id of its segment (the owner's
    // memory segment for a LOCAL_DISK replica), else its endpoint without
    // the port. Empty when unknown.
    std::string host_id;
};
YLT_REFL(ReplicaHeartbeat, heartbeat_lost_ms, host_id);

/**
 * @brief Response structure for GetReplicaList operation
 */
struct GetReplicaListResponse {
    std::vector<Replica::Descriptor> replicas;
    uint64_t lease_ttl_ms;
    std::optional<uint64_t> object_checksum;
    // One entry per replica, in the order of `replicas`. Absent from an old
    // master: every replica is then taken as online.
    struct_pack::compatible<std::vector<ReplicaHeartbeat>, 1>
        replica_heartbeats;

    GetReplicaListResponse() : lease_ttl_ms(0) {}
    GetReplicaListResponse(
        std::vector<Replica::Descriptor>&& replicas_param,
        uint64_t lease_ttl_ms_param,
        std::optional<uint64_t> object_checksum_param = std::nullopt)
        : replicas(std::move(replicas_param)),
          lease_ttl_ms(lease_ttl_ms_param),
          object_checksum(object_checksum_param) {}
};
YLT_REFL(GetReplicaListResponse, replicas, lease_ttl_ms, object_checksum,
         replica_heartbeats);

// --- BatchGetReplicaListEc (mem1_ssd_ecN) -----------------------------------
//
// docs/source/design/store/mooncake-2.0/erasure-coding.md 5.1: the replica
// lists of BatchGetReplicaList and, for a LOCAL_DISK replica whose bucket is
// in a stripe, where its value lies and the stripe's members, so that a
// reader decodes the value at once when the owner fails, without asking the
// master again. Plain types: the 2.0 client declares the same.

// ReplicaLocation::stripe_idx of a bucket in no stripe.
inline constexpr uint32_t kNoEcStripe = std::numeric_limits<uint32_t>::max();

/**
 * @brief Where a replica's value lies on its owner's disk.
 */
struct ReplicaLocation {
    // The bucket on the owner's local engine; 0: no location (not a
    // LOCAL_DISK replica, or its location is not known).
    uint64_t bucket_id{0};
    // The byte offset of the value in the bucket.
    uint64_t offset{0};
    // The bucket's stripe, an index into
    // BatchGetReplicaListEcResponse::stripes; kNoEcStripe for none.
    uint32_t stripe_idx{kNoEcStripe};
};
YLT_REFL(ReplicaLocation, bucket_id, offset, stripe_idx);

/**
 * @brief A bucket of a stripe: one of its data buckets, or its parity.
 */
struct EcStripeMember {
    // The bucket's owner, an index into BatchGetReplicaListEcResponse::peers.
    uint32_t peer_idx{0};
    uint64_t bucket_id{0};
    // Where the member's body starts in its bucket: 0 for a data bucket, the
    // offset of the XOR body in the parity bucket.
    uint64_t offset{0};
    // The length of the body: a value range past it reads as zeros.
    uint64_t body_len{0};
    // The bucket's seal tag: a read of a bucket with another tag fails.
    uint32_t seal_tag{0};
};
YLT_REFL(EcStripeMember, peer_idx, bucket_id, offset, body_len, seal_tag);

/**
 * @brief A stripe: its data buckets, then its parity (the last member).
 */
struct EcStripeView {
    std::vector<EcStripeMember> members;
};
YLT_REFL(EcStripeView, members);

/**
 * @brief Response of BatchGetReplicaListEc.
 */
struct BatchGetReplicaListEcResponse {
    // One per key, what BatchGetReplicaList answers.
    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>> replicas;
    // One per key: empty when none of its replicas has a location, else one
    // per replica, in the order of the key's replicas.
    std::vector<std::vector<ReplicaLocation>> locations;
    // The stripes the locations refer to, each once.
    std::vector<EcStripeView> stripes;
    // The RPC endpoints of the stripes' members, each once.
    std::vector<std::string> peers;
};
YLT_REFL(BatchGetReplicaListEcResponse, replicas, locations, stripes, peers);

// --- EcHeartbeat and EcStripeIdle (mem1_ssd_ecN) -----------------------------
//
// erasure-coding.md 15.7: what the clients and the master's BucketManager
// tell each other (3.1.1). The 2.0 client declares the same types
// (legacy_master/wire_types.h): struct_pack writes the members in YLT_REFL's
// order, so neither side may rename, reorder, add or drop one without the
// other. Error codes travel as int32_t (ErrorCode's values).

/**
 * @brief A stripe: the epoch of the BucketManager that formed it (a random
 * number, new at each start: 4.3) and a counter within that epoch.
 */
struct EcStripeId {
    uint64_t epoch{0};
    uint64_t seq{0};

    bool operator==(const EcStripeId&) const = default;
    auto operator<=>(const EcStripeId&) const = default;
};
YLT_REFL(EcStripeId, epoch, seq);

/**
 * @brief A bucket of a client's local engine. A parity bucket says the
 * stripe it is the parity of; last_access_ms (ms since the Unix epoch, the
 * client's clock) only in a full report, for a parity bucket: the latest
 * read of its stripe's members the client knows of (R17).
 */
struct EcBucketInfo {
    uint64_t bucket_id{0};
    uint64_t body_len{0};
    uint64_t meta_len{0};
    uint32_t seal_tag{0};
    int64_t seal_time_ms{0};  // ms since the Unix epoch, the client's clock
    bool parity{false};
    EcStripeId parity_of;
    int64_t last_access_ms{0};
};
YLT_REFL(EcBucketInfo, bucket_id, body_len, meta_len, seal_tag, seal_time_ms,
         parity, parity_of, last_access_ms);

// EcEvent::type.
inline constexpr uint8_t kEcEventSealed = 1;
inline constexpr uint8_t kEcEventGone = 2;  // bucket.bucket_id only

struct EcEvent {
    uint8_t type{0};
    EcBucketInfo bucket;
};
YLT_REFL(EcEvent, type, bucket);

/**
 * @brief A data bucket of a stripe. meta_off_in_parity: where the copy of
 * its meta region is in the parity bucket's file (0 in an encode task: P
 * places it).
 */
struct EcMember {
    UUID client_id{0, 0};
    std::string endpoint;  // its real client's RPC address
    uint64_t bucket_id{0};
    uint64_t body_len{0};
    uint32_t seal_tag{0};
    uint64_t meta_off_in_parity{0};
    uint64_t meta_len{0};
};
YLT_REFL(EcMember, client_id, endpoint, bucket_id, body_len, seal_tag,
         meta_off_in_parity, meta_len);

/**
 * @brief A parity bucket as its client reports it: the stripe, its members
 * (those the parity was computed from), and where the XOR of their bodies
 * is (parity_offset: in the parity bucket's file).
 */
struct EcParityHeader {
    EcStripeId id;
    std::vector<EcMember> members;
    uint64_t parity_bucket_id{0};
    uint64_t parity_offset{0};
    uint32_t parity_seal_tag{0};
    uint64_t xor_len{0};
};
YLT_REFL(EcParityHeader, id, members, parity_bucket_id, parity_offset,
         parity_seal_tag, xor_len);

// EcTask::type. The master issues encode and delete_parity; rebuild and
// delete_bucket are PR 5's.
inline constexpr uint8_t kEcTaskEncode = 1;
inline constexpr uint8_t kEcTaskRebuild = 2;
inline constexpr uint8_t kEcTaskDeleteParity = 3;
inline constexpr uint8_t kEcTaskDeleteBucket = 4;

/**
 * @brief A task for a client (15.3 B2). slot: a rebuild's member (its index
 * in members); bucket_id: a delete_bucket's. deadline_ms: how long the
 * client has for it from when it gets it, in ms (no clocks compared): the
 * master gives up on it then.
 */
struct EcTask {
    uint64_t task_id{0};
    uint8_t type{0};
    EcStripeId stripe;
    std::vector<EcMember> members;
    uint32_t slot{0};
    uint64_t bucket_id{0};
    int64_t deadline_ms{0};
};
YLT_REFL(EcTask, task_id, type, stripe, members, slot, bucket_id, deadline_ms);

/**
 * @brief A task's result. error: an ErrorCode. parity: an encode's, when it
 * succeeded (15.3 B3); dropped_slots: the members (indexes into the task's)
 * left out of it.
 */
struct EcTaskResult {
    uint64_t task_id{0};
    int32_t error{0};
    EcParityHeader parity;
    std::vector<uint32_t> dropped_slots;
};
YLT_REFL(EcTaskResult, task_id, error, parity, dropped_slots);

/**
 * @brief EcHeartbeat's request. Incremental (full false): the client's
 * bucket events in its order, and its tasks' results. Full: every bucket as
 * a Sealed event and every parity's header, in pages (page of pages; the
 * report is complete after the last).
 */
struct EcHeartbeatRequest {
    UUID client_id{0, 0};
    std::string rpc_endpoint;
    uint64_t ec_epoch_seen{0};
    bool full{false};
    uint32_t page{0};
    uint32_t pages{0};
    std::vector<EcEvent> events;
    std::vector<EcTaskResult> results;
    std::vector<EcParityHeader> parities;  // full reports only
};
YLT_REFL(EcHeartbeatRequest, client_id, rpc_endpoint, ec_epoch_seen, full, page,
         pages, events, results, parities);

/**
 * @brief EcHeartbeat's response. enabled: the master runs mem1_ssd_ecN;
 * need_full: report in full; more_tasks: ask again at once. degraded is PR
 * 5's (empty).
 */
struct EcHeartbeatResponse {
    bool enabled{false};
    uint64_t ec_epoch{0};
    bool need_full{false};
    bool more_tasks{false};
    std::vector<EcTask> tasks;
    std::vector<EcStripeId> degraded;
};
YLT_REFL(EcHeartbeatResponse, enabled, ec_epoch, need_full, more_tasks, tasks,
         degraded);

// EcStripeIdle's answer for a stripe that is not (any more) a stripe.
inline constexpr int64_t kEcStripeInvalid = -1;

// --- ReplaceLocalDisk (mem1_ssd_ecN rebuilds) --------------------------------
//
// erasure-coding.md 15.8: a rebuild's P (client_id) asks that each key of the
// bucket from_bucket_id of from_client_id (the stripe's member it rebuilt)
// be its LOCAL_DISK replica from now on, where P wrote it. The 2.0 client
// declares the same members in the same order (legacy_master/wire_types.h).

/**
 * @brief A key P rebuilt: the key (without its tenant: the request's
 * tenant_id), the value's size, and its new bucket and offset in P's local
 * engine (0 and 0 when either is over 32 bits).
 */
struct ReplaceLocalDiskItem {
    std::string key;
    uint64_t size{0};
    uint64_t new_bucket_id{0};
    uint64_t new_offset{0};
};
YLT_REFL(ReplaceLocalDiskItem, key, size, new_bucket_id, new_offset);

struct ReplaceLocalDiskRequest {
    UUID client_id{0, 0};  // P
    std::string tenant_id;
    EcStripeId stripe;
    UUID from_client_id{0, 0};  // X
    uint64_t from_bucket_id{0};
    uint32_t from_seal_tag{0};
    std::vector<ReplaceLocalDiskItem> items;
};
YLT_REFL(ReplaceLocalDiskRequest, client_id, tenant_id, stripe, from_client_id,
         from_bucket_id, from_seal_tag, items);

// ReplaceLocalDisk's answer, one per item: the replica is P's now; P had one
// of the key already (its location now the new one); the key is not X's in
// that bucket any more (deleted, written again): P deletes its copy.
inline constexpr uint8_t kReplaceReplaced = 1;
inline constexpr uint8_t kReplaceAlreadyOnCaller = 2;
inline constexpr uint8_t kReplaceGone = 3;

/**
 * @brief Response of BatchEvictDiskReplicaIfIdle.
 *
 * `results`: one per key, as BatchEvictDiskReplica's; OK for the keys of a
 * group that was kept. `kept_idle_ms`: one per group, how long the least
 * idle of its keys had been idle (ms) when the group was kept, not
 * evicted; -1 for a group evicted (or failed: see its keys' results).
 */
struct BatchEvictIfIdleResponse {
    std::vector<ErrorCode> results;
    std::vector<int64_t> kept_idle_ms;
};
YLT_REFL(BatchEvictIfIdleResponse, results, kept_idle_ms);

struct CachedQueryResultResponse {
    bool success;
    GetReplicaListResponse value;
    ErrorCode error;

    CachedQueryResultResponse()
        : success(false), value(), error(ErrorCode::INVALID_PARAMS) {}
    CachedQueryResultResponse(GetReplicaListResponse&& value_param)
        : success(true), value(std::move(value_param)), error(ErrorCode::OK) {}
    CachedQueryResultResponse(ErrorCode error_param)
        : success(false), value(), error(error_param) {}
};
YLT_REFL(CachedQueryResultResponse, success, value, error);

/**
 * @brief Response structure for GetStorageConfig operation
 */
struct GetStorageConfigResponse {
    std::string fsdir;
    bool enable_disk_eviction;
    uint64_t quota_bytes;

    GetStorageConfigResponse() : enable_disk_eviction(true), quota_bytes(0) {}
    GetStorageConfigResponse(const std::string& fsdir_param,
                             bool enable_eviction, uint64_t quota)
        : fsdir(fsdir_param),
          enable_disk_eviction(enable_eviction),
          quota_bytes(quota) {}
};
YLT_REFL(GetStorageConfigResponse, fsdir, enable_disk_eviction, quota_bytes);

struct NoFSegmentOwnerInfo {
    UUID segment_id;
    UUID client_id;

    NoFSegmentOwnerInfo() = default;
    NoFSegmentOwnerInfo(const UUID& segment_id_param,
                        const UUID& client_id_param)
        : segment_id(segment_id_param), client_id(client_id_param) {}
};
YLT_REFL(NoFSegmentOwnerInfo, segment_id, client_id);

/**
 * @brief Response structure for CopyStart operation
 */
struct CopyStartResponse {
    Replica::Descriptor source;
    std::vector<Replica::Descriptor> targets;
};
YLT_REFL(CopyStartResponse, source, targets);

/**
 * @brief Response structure for PromotionAllocStart (L2->L1 promotion-on-hit).
 * Carries the staged PROCESSING MEMORY replica descriptor.
 */
struct PromotionAllocStartResponse {
    Replica::Descriptor memory_descriptor;
};
YLT_REFL(PromotionAllocStartResponse, memory_descriptor);

/**
 * @brief Response structure for MoveStart operation
 */
struct MoveStartResponse {
    Replica::Descriptor source;
    std::optional<Replica::Descriptor> target;
};
YLT_REFL(MoveStartResponse, source, target);

enum class JobType {
    DRAIN = 0,
};

inline std::ostream& operator<<(std::ostream& os, const JobType& type) {
    switch (type) {
        case JobType::DRAIN:
            os << "DRAIN";
            break;
        default:
            os << "UNKNOWN_JOB_TYPE";
            break;
    }
    return os;
}

enum class JobStatus {
    CREATED = 0,
    PLANNING,
    RUNNING,
    SUCCEEDED,
    FAILED,
    CANCELED,
};

inline std::ostream& operator<<(std::ostream& os, const JobStatus& status) {
    switch (status) {
        case JobStatus::CREATED:
            os << "CREATED";
            break;
        case JobStatus::PLANNING:
            os << "PLANNING";
            break;
        case JobStatus::RUNNING:
            os << "RUNNING";
            break;
        case JobStatus::SUCCEEDED:
            os << "SUCCEEDED";
            break;
        case JobStatus::FAILED:
            os << "FAILED";
            break;
        case JobStatus::CANCELED:
            os << "CANCELED";
            break;
        default:
            os << "UNKNOWN_JOB_STATUS";
            break;
    }
    return os;
}

struct CreateDrainJobRequest {
    std::vector<std::string> segments;
    std::vector<std::string> target_segments;
    uint32_t max_concurrency{4};
};
YLT_REFL(CreateDrainJobRequest, segments, target_segments, max_concurrency);

struct QueryJobResponse {
    UUID id;
    JobType type;
    JobStatus status;
    int64_t created_at_ms_epoch;
    int64_t last_updated_at_ms_epoch;
    std::vector<std::string> segments;
    uint64_t succeeded_units;
    uint64_t failed_units;
    uint64_t blocked_units;
    uint64_t active_units;
    uint64_t migrated_bytes;
    std::string message;
};
YLT_REFL(QueryJobResponse, id, type, status, created_at_ms_epoch,
         last_updated_at_ms_epoch, segments, succeeded_units, failed_units,
         blocked_units, active_units, migrated_bytes, message);

/**
 * @brief Response structure for QueryTask operation
 */
struct QueryTaskResponse {
    UUID id;
    TaskType type;
    TaskStatus status;
    int64_t created_at_ms_epoch;
    int64_t last_updated_at_ms_epoch;
    UUID assigned_client;
    std::string message;

    QueryTaskResponse() = default;
    QueryTaskResponse(const Task& task)
        : id(task.id),
          type(task.type),
          status(task.status),
          created_at_ms_epoch(static_cast<int64_t>(
              std::chrono::duration_cast<std::chrono::milliseconds>(
                  task.created_at.time_since_epoch())
                  .count())),
          last_updated_at_ms_epoch(static_cast<int64_t>(
              std::chrono::duration_cast<std::chrono::milliseconds>(
                  task.last_updated_at.time_since_epoch())
                  .count())),
          assigned_client(task.assigned_client),
          message(task.message) {}
};
YLT_REFL(QueryTaskResponse, id, type, status, created_at_ms_epoch,
         last_updated_at_ms_epoch, assigned_client, message);

/**
 * @brief Task execution structure
 */
struct TaskAssignment {
    UUID id;
    TaskType type;
    std::string payload;
    int64_t created_at_ms_epoch;
    uint32_t max_retry_attempts;

    TaskAssignment() = default;
    TaskAssignment(const Task& task)
        : id(task.id),
          type(task.type),
          payload(task.payload),
          created_at_ms_epoch(static_cast<int64_t>(
              std::chrono::duration_cast<std::chrono::milliseconds>(
                  task.created_at.time_since_epoch())
                  .count())),
          max_retry_attempts(task.max_retry_attempts) {}
};
YLT_REFL(TaskAssignment, id, type, payload, created_at_ms_epoch,
         max_retry_attempts);

/**
 * @brief Task update structure
 */
struct TaskCompleteRequest {
    UUID id;
    TaskStatus status;
    std::string message;

    TaskCompleteRequest() = default;
};
YLT_REFL(TaskCompleteRequest, id, status, message);

struct BatchGetOffloadObjectResponse {
    uint64_t batch_id;
    std::vector<uint64_t> pointers;
    std::string transfer_engine_addr;
    uint64_t gc_ttl_ms;

    BatchGetOffloadObjectResponse() : batch_id(0), gc_ttl_ms(0) {}
    BatchGetOffloadObjectResponse(uint64_t batch_id_param,
                                  std::vector<uint64_t>&& pointers_param,
                                  std::string transfer_engine_addr_param,
                                  uint64_t gc_ttl_ms_param)
        : batch_id(batch_id_param),
          pointers(std::move(pointers_param)),
          transfer_engine_addr(std::move(transfer_engine_addr_param)),
          gc_ttl_ms(gc_ttl_ms_param) {}
};
YLT_REFL(BatchGetOffloadObjectResponse, batch_id, pointers,
         transfer_engine_addr, gc_ttl_ms);

// A destination range in the requesting client's registered address space.
// The SSD owner uses these ranges to push completed reads back immediately,
// allowing disk I/O and network transfer to overlap.
struct OffloadDestinationSlice {
    uint64_t pointer{0};
    uint64_t size{0};
};
YLT_REFL(OffloadDestinationSlice, pointer, size);

constexpr uint64_t kOffloadCapabilityPipelinedRemoteRead = 1ULL << 0;

enum class RemoteRestoreStatus : int32_t {
    UNKNOWN = 0,
    RUNNING = 1,
    SUCCEEDED = 2,
    FAILED = 3,
};

struct OffloadCapabilitiesResponse {
    uint64_t capabilities{0};
};
YLT_REFL(OffloadCapabilitiesResponse, capabilities);

// Application-level result returned only after all writes submitted by the
// request have quiesced. RPC transport errors remain distinguishable at the
// caller, where retrying into the same destination would be unsafe.
struct BatchGetIntoOffloadObjectResponse {
    int32_t error_code{0};
};
YLT_REFL(BatchGetIntoOffloadObjectResponse, error_code);

struct BatchGetIntoOffloadObjectV2Response {
    int32_t error_code{0};
    UUID operation_id{};
    RemoteRestoreStatus status{RemoteRestoreStatus::UNKNOWN};
};
YLT_REFL(BatchGetIntoOffloadObjectV2Response, error_code, operation_id, status);

struct QueryRemoteRestoreResponse {
    int32_t error_code{0};
    RemoteRestoreStatus status{RemoteRestoreStatus::UNKNOWN};
};
YLT_REFL(QueryRemoteRestoreResponse, error_code, status);

// Simple HA WAL pull. `status` is a simple_ha::SimpleHAPullStatus value.
// Each entry is a portable, encoded WalEntry.
struct SimpleHAPullWalRequest {
    std::string session_id;
    uint64_t from_seq{0};
    uint32_t max_entries{0};
    // When the standby is caught up, the leader holds the request until the
    // next append or this long (design note 03, WAL pull). 0 answers at once.
    uint32_t wait_ms{0};
};
YLT_REFL(SimpleHAPullWalRequest, session_id, from_seq, max_entries, wait_ms);

struct SimpleHAPullWalResponse {
    uint8_t status{0};
    std::vector<std::vector<uint8_t>> entries;
    uint64_t next_seq{0};
    uint64_t last_seq{0};
    std::string incarnation;
};
YLT_REFL(SimpleHAPullWalResponse, status, entries, next_seq, last_seq,
         incarnation);

// Simple HA checkpoint. `status` is a simple_ha::CheckpointStatus value.
struct SimpleHABeginCheckpointResponse {
    uint8_t status{0};
    std::string checkpoint_id;
    std::string incarnation;
    uint64_t base_seq{0};
    std::vector<std::string> tenants;
    uint32_t shard_count{0};
    // Encoded batch of simple_ha::SegmentRecord.
    std::vector<uint8_t> segments;
};
YLT_REFL(SimpleHABeginCheckpointResponse, status, checkpoint_id, incarnation,
         base_seq, tenants, shard_count, segments);

struct SimpleHACheckpointChunkRequest {
    std::string session_id;
    std::string checkpoint_id;
    uint32_t tenant_index{0};
    uint32_t shard_index{0};
    uint64_t offset{0};
    uint32_t max_bytes{0};
};
YLT_REFL(SimpleHACheckpointChunkRequest, session_id, checkpoint_id,
         tenant_index, shard_index, offset, max_bytes);

struct SimpleHACheckpointChunkResponse {
    uint8_t status{0};
    std::string checkpoint_id;
    std::string incarnation;
    std::vector<uint8_t> data;
    uint64_t next_offset{0};
    uint64_t total_size{0};
    bool done{false};
};
YLT_REFL(SimpleHACheckpointChunkResponse, status, checkpoint_id, incarnation,
         data, next_offset, total_size, done);

// Simple HA peer probe state. The local applied state is the serving metadata
// on a leader and the local checkpoint on a standby.
struct SimpleHAGetStateResponse {
    bool has_data{false};
    uint64_t key_count{0};
    uint64_t applied_seq{0};
    std::string incarnation;
};
YLT_REFL(SimpleHAGetStateResponse, has_data, key_count, applied_seq,
         incarnation);

}  // namespace mooncake
