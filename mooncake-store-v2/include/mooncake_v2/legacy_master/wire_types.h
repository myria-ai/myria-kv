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

// The 1.x wire types 2.0 exchanges with today's master and with today's
// dummy client (real-client.md, 3.1 and 3.2). struct_pack checks a hash of
// each argument's and result's type, built from the members' types in
// order (not their names): these copy 1.x's members exactly, and an
// aggregate here is an aggregate there (ReplicateConfig is reflected as an
// aggregate in 1.x, the others through YLT_REFL). Unchanged across the prod
// Wire types matching mooncake-store's master protocol. The
// struct_pack::compatible members (cross-host replicas, 1.x 27c6b864) are
// not part of that hash: a master or client without them reads the rest.
#pragma once

#include <chrono>
#include <compare>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include <ylt/reflection/user_reflect_macro.hpp>
#include <ylt/struct_pack/compatible.hpp>
#include <ylt/util/tl/expected.hpp>

#include "mooncake_v2/common/error_code.h"

namespace mooncake::v2::legacy_master {

// 1.x UUID (types.h).
using Uuid = std::pair<uint64_t, uint64_t>;

// 1.x Segment (types.h).
struct Segment {
    Uuid id{0, 0};
    std::string name;  // logical name, for preferred allocation
    uintptr_t base = 0;
    size_t size = 0;
    std::string te_endpoint;  // TE handshake address (ip:port)
    std::string protocol;
    std::string host_id;
};
YLT_REFL(Segment, id, name, base, size, te_endpoint, protocol, host_id);

// 1.x ClientStatus (types.h).
enum class ClientStatus {
    UNDEFINED = 0,
    OK,
    NEED_REMOUNT,  // the master does not know the client (TTL, new leader)
};

// 1.x SegmentStatus (segment.h).
enum class SegmentStatus {
    UNDEFINED = 0,
    OK,
    DRAINING,
    DRAINED,
    GRACEFULLY_UNMOUNTING,
    UNMOUNTING,
};

// 1.x PingResponse (rpc_types.h); the master's and the real client's.
struct PingResponse {
    int64_t view_version_id = 0;
    ClientStatus client_status = ClientStatus::UNDEFINED;
};
YLT_REFL(PingResponse, view_version_id, client_status);

// ------------------------------------------------------------- replicas

// 1.x SoftPinAction (replica.h).
enum class SoftPinAction : uint8_t {
    PRESERVE = 0,
    ENABLE = 1,
    DISABLE = 2,
};

// 1.x ObjectDataType (types.h).
enum class ObjectDataType : uint8_t {
    UNKNOWN = 0,
    KVCACHE = 1,
    TENSOR = 2,
    WEIGHT = 3,
    SAMPLE = 4,
    ACTIVATION = 5,
    GRADIENT = 6,
    OPTIMIZER_STATE = 7,
    METADATA = 8,
    GENERAL = 9,
};

// 1.x ReplicateConfig (replica.h): an aggregate, every member in order.
struct ReplicateConfig {
    size_t replica_num{1};
    size_t nof_replica_num{0};
    size_t dfs_replica_num{0};
    SoftPinAction soft_pin_action{SoftPinAction::PRESERVE};
    std::optional<uint64_t> soft_pin_ttl_ms{};
    bool with_hard_pin{false};
    std::vector<std::string> preferred_segments{};
    std::string preferred_segment{};  // deprecated in 1.x
    std::vector<std::string> preferred_nof_segments{};
    bool prefer_alloc_in_same_node{false};
    ObjectDataType data_type{ObjectDataType::UNKNOWN};
    std::string host_id{};
    std::optional<std::vector<std::string>> group_ids{};
};

// 1.x ReplicaStatus (replica.h).
enum class ReplicaStatus {
    UNDEFINED = 0,
    INITIALIZED,
    PROCESSING,
    COMPLETE,
    REMOVED,
    FAILED,
};

// 1.x ReplicaType (allocator.h).
enum class ReplicaType {
    MEMORY = 0,
    DISK = 1,
    LOCAL_DISK = 2,
    NOF_SSD = 3,
    ALL = 4,
    DFS = 100,
};

// 1.x AllocatedBuffer::Descriptor (allocator.h).
struct BufferDescriptor {
    uint64_t size_ = 0;
    uintptr_t buffer_address_ = 0;
    std::string protocol_;
    std::string transport_endpoint_;
};
YLT_REFL(BufferDescriptor, size_, buffer_address_, protocol_,
         transport_endpoint_);

// 1.x replica descriptors (replica.h).
struct MemoryDescriptor {
    BufferDescriptor buffer_descriptor;
};
YLT_REFL(MemoryDescriptor, buffer_descriptor);

struct NoFDescriptor {
    BufferDescriptor buffer_descriptor;
};
YLT_REFL(NoFDescriptor, buffer_descriptor);

struct DiskDescriptor {
    std::string file_path{};
    uint64_t object_size = 0;
};
YLT_REFL(DiskDescriptor, file_path, object_size);

struct LocalDiskDescriptor {
    Uuid client_id{0, 0};
    uint64_t object_size = 0;
    std::string transport_endpoint;
};
YLT_REFL(LocalDiskDescriptor, client_id, object_size, transport_endpoint);

struct DistributedFSDescriptor {
    std::string file_path;
    uint64_t offset = 0;
    uint64_t object_size = 0;
    uint64_t aligned_size = 0;
    int shard_idx = 0;
};
YLT_REFL(DistributedFSDescriptor, file_path, offset, object_size, aligned_size,
         shard_idx);

// 1.x Replica::Descriptor (replica.h).
struct ReplicaDescriptor {
    uint64_t id = 0;
    std::variant<MemoryDescriptor, NoFDescriptor, DiskDescriptor,
                 LocalDiskDescriptor, DistributedFSDescriptor>
        descriptor_variant;
    ReplicaStatus status = ReplicaStatus::UNDEFINED;

    const MemoryDescriptor* memory() const {
        return std::get_if<MemoryDescriptor>(&descriptor_variant);
    }
    const LocalDiskDescriptor* local_disk() const {
        return std::get_if<LocalDiskDescriptor>(&descriptor_variant);
    }
};
YLT_REFL(ReplicaDescriptor, id, descriptor_variant, status);

// 1.x ReplicaWriteOutcome (rpc_types.h): the outcome of the writes of a put
// given more memory replicas than it asked for (a cross-host second
// replica), by replica id: written, and failed or not written. Together
// exactly the object's PROCESSING memory replicas; the master commits the
// first and frees the second.
struct ReplicaWriteOutcome {
    std::vector<uint64_t> succeeded;
    std::vector<uint64_t> failed;
};
YLT_REFL(ReplicaWriteOutcome, succeeded, failed);

// 1.x ObjectMeta (rpc_types.h).
struct ObjectMeta {
    std::string key;
    std::optional<uint64_t> object_checksum;
    // Absent: every replica of the put is committed or none (what a master
    // without the field does, too).
    struct_pack::compatible<ReplicaWriteOutcome, 1> replica_outcome;
};
YLT_REFL(ObjectMeta, key, object_checksum, replica_outcome);

// 1.x ReplicaHeartbeat (rpc_types.h): the heartbeat of a replica's owner as
// the master last saw it.
struct ReplicaHeartbeat {
    // Time since the owner's last ping, quantized: 0 while it is at most
    // 3 s (online), else floored to whole seconds. Milliseconds.
    uint64_t heartbeat_lost_ms = 0;
    // The host of the replica (its segment's host_id), empty when unknown.
    std::string host_id;
};
YLT_REFL(ReplicaHeartbeat, heartbeat_lost_ms, host_id);

// 1.x GetReplicaListResponse (rpc_types.h).
struct GetReplicaListResponse {
    std::vector<ReplicaDescriptor> replicas;
    uint64_t lease_ttl_ms = 0;
    std::optional<uint64_t> object_checksum;
    // One per replica, in the order of `replicas`. Absent (a master without
    // cross-host replicas) or of another length: every owner online.
    struct_pack::compatible<std::vector<ReplicaHeartbeat>, 1>
        replica_heartbeats;

    // The heartbeat lost of replica `i`'s owner, 0 when not said.
    uint64_t HeartbeatLostMs(size_t i) const {
        if (!replica_heartbeats ||
            replica_heartbeats->size() != replicas.size())
            return 0;
        return (*replica_heartbeats)[i].heartbeat_lost_ms;
    }
};
YLT_REFL(GetReplicaListResponse, replicas, lease_ttl_ms, object_checksum,
         replica_heartbeats);

// ----------------------------------------------------------- the disk tier

// 1.x OffloadTaskItem (types.h): an object whose memory replica is in this
// client's segment, to be written to its disk.
struct OffloadTaskItem {
    std::string tenant_id;
    std::string key;
    int64_t size = 0;
};
YLT_REFL(OffloadTaskItem, tenant_id, key, size);

// 1.x StorageObjectMetadata (types.h). The master reads data_size (< 0: the
// offload failed) and transport_endpoint; the others describe 1.x's bucket
// files and are 0 from 2.0.
struct StorageObjectMetadata {
    int64_t bucket_id = 0;
    int64_t offset = 0;
    int64_t key_size = 0;
    int64_t data_size = 0;
    std::string transport_endpoint;
};
YLT_REFL(StorageObjectMetadata, bucket_id, offset, key_size, data_size,
         transport_endpoint);

// 1.x PromotionTaskItem (types.h): an object on this client's disk to copy
// back into memory.
struct PromotionTaskItem {
    std::string tenant_id;
    std::string key;
    int64_t size = 0;
};
YLT_REFL(PromotionTaskItem, tenant_id, key, size);

// 1.x PromotionAllocStartResponse (rpc_types.h): the memory replica to
// write, PROCESSING until NotifyPromotionSuccess.
struct PromotionAllocStartResponse {
    ReplicaDescriptor memory_descriptor;
};
YLT_REFL(PromotionAllocStartResponse, memory_descriptor);

// --------------------------------------------- remote SSD reads (peers)
// 1.x rpc_types.h: what one real client asks of another for a value on the
// other's disk (real-client.md 3.3). Push: the owner reads and writes the
// values into the reader's registered memory (destination slices), and
// answers once every write has finished. Pull: the owner reads into its
// own registered buffer and answers where; the reader reads them and
// releases the buffer (or the owner frees it after gc_ttl_ms).

constexpr uint64_t kOffloadCapabilityPipelinedRemoteRead = 1ULL << 0;
// 2.0 owners (real-client.md 9.8): a push that has not started writing
// kPushWriteDeadline after it arrived never writes, and its writes are not
// retried by TE, so the last ends within kPushWriteBound of starting. A
// reader that sent one kPushReleaseAfter ago may use its buffers again,
// answered or not; it pushes only to owners with this bit. 1.x knows bit 0
// only and ignores the others.
constexpr uint64_t kOffloadCapabilityPushDeadline = 1ULL << 1;
inline constexpr std::chrono::milliseconds kPushWriteDeadline{3000};
inline constexpr std::chrono::milliseconds kPushWriteBound{2000};
inline constexpr std::chrono::milliseconds kPushReleaseAfter =
    kPushWriteDeadline + kPushWriteBound + std::chrono::milliseconds{1000};
// 2.0 owners that take batch_get_into_offload_object_v3: before writing,
// they fetch the reader's TE segment description again if the reader
// registered memory since they last did (OffloadDestinationVersion). A
// dummy client's new segment may be mapped where an old one was, under
// another rkey: TE, finding the address in the description it cached,
// would write with the old rkey, and the access error breaks the RC
// connection both ways (real-client.md 9 item 6).
constexpr uint64_t kOffloadCapabilityPushRefresh = 1ULL << 2;
// 2.0 owners that take batch_get_into_offload_object_v4 and peer_clock
// (mooncake-2.0/push-deadline.md): the reader says when the push's writes
// must have started by, on the owner's wall clock as the reader estimates
// it (peer_clock's samples), so that an owner that takes a push late
// (frozen with it in its socket: its own deadline runs from then) writes
// nothing after the reader gave up on it. A reader pushes v4 only while its
// estimate of that owner's clock is stable, else pulls; an owner whose own
// clock stepped refuses v4 pushes for kPushClockStepRefusal
// (ErrorCode::CLOCK_STEPPED).
constexpr uint64_t kOffloadCapabilityPushOwnerDeadline = 1ULL << 3;
// 2.0 owners that take batch_get_into_offload_object_v5 and
// batch_get_offload_object_v2 carrying local_engine::Priority so low-priority
// background reads (promote/prefetch) do not compete with P0 foreground reads.
constexpr uint64_t kOffloadCapabilityReadPriority = 1ULL << 4;
// A sample of an owner's clock agrees with the estimate within this, plus
// both their errors, so the estimate may be this far off: it is taken off
// the deadline a reader sends too. A host's wall clock moved this much
// against its steady clock has stepped (a slew moves both alike). A sample
// whose error (half its round trip) is larger is not taken.
inline constexpr std::chrono::milliseconds kPushClockTolerance{100};
// How fast two hosts' clocks may drift apart while slewed (chrony's
// maxslewrate, 83333 ppm, a slew moving the steady clock as well, so no
// step is seen): an estimate's error grows by this much of its age, and
// the deadline sent is that much earlier.
inline constexpr int64_t kPushClockMaxSlewPpm = 83333;
// An estimate whose last sample taken (not discarded) is older than this is
// not trusted: the owner is unstable.
inline constexpr std::chrono::milliseconds kPushClockStaleAfter{30000};
// A deadline leaving the owner less than this from the push sent to start
// writing (the estimate's error, its age's drift and the tolerance taken
// off kPushWriteDeadline) is not sent: pulled instead, rather than a push
// that would likely miss it (LEASE_EXPIRED, not pulled after).
inline constexpr std::chrono::milliseconds kPushMinWriteBudget{1000};
// An owner whose clock stepped refuses v4 pushes this long.
inline constexpr std::chrono::milliseconds kPushClockStepRefusal{30000};
// The reader's estimate: the last samples of each owner, the one with the
// shortest round trip taken; a new owner sampled that many times at once,
// stable once they agree; an unstable one stable again once that many agree
// within kPushClockRecoverWithin.
inline constexpr size_t kPushClockSamples = 8;
inline constexpr size_t kPushClockFirstSamples = 3;
inline constexpr size_t kPushClockRecoverSamples = 4;
inline constexpr std::chrono::milliseconds kPushClockRecoverWithin{30000};
// Sampled this often while stable, and while not; owners not read this
// long are not sampled any more, and forgotten.
inline constexpr std::chrono::milliseconds kPushClockSampleEvery{10000};
inline constexpr std::chrono::milliseconds kPushClockUnstableSampleEvery{2000};
inline constexpr std::chrono::milliseconds kPushClockActiveFor{60000};

struct OffloadDestinationSlice {
    uint64_t pointer = 0;
    uint64_t size = 0;
};
YLT_REFL(OffloadDestinationSlice, pointer, size);

// What a push's destinations are among: the reader process, and how many
// segments it had registered with TE when it sent the push (it never
// unregisters one that a push may still write into).
struct OffloadDestinationVersion {
    Uuid incarnation{0, 0};  // new at each start; {0, 0}: not said
    uint64_t registered = 0;
};
YLT_REFL(OffloadDestinationVersion, incarnation, registered);

// 1.x BatchEvictIfIdleResponse (rpc_types.h): BatchEvictDiskReplicaIfIdle's
// answer. `results`: one per key, as BatchEvictDiskReplica's (OK for the
// keys of a group kept). `kept_idle_ms`: one per group, how long its most
// recently accessed key had been idle, on the master's clock, when the
// group was kept; -1 for one evicted.
struct BatchEvictIfIdleResponse {
    std::vector<ErrorCode> results;
    std::vector<int64_t> kept_idle_ms;
};
YLT_REFL(BatchEvictIfIdleResponse, results, kept_idle_ms);

struct OffloadCapabilitiesResponse {
    uint64_t capabilities = 0;
};
YLT_REFL(OffloadCapabilitiesResponse, capabilities);

enum class RemoteRestoreStatus : int32_t {
    UNKNOWN = 0,
    RUNNING = 1,
    SUCCEEDED = 2,
    FAILED = 3,
};

struct BatchGetIntoOffloadObjectResponse {
    int32_t error_code = 0;
};
YLT_REFL(BatchGetIntoOffloadObjectResponse, error_code);

struct BatchGetIntoOffloadObjectV2Response {
    int32_t error_code = 0;
    Uuid operation_id{0, 0};
    RemoteRestoreStatus status = RemoteRestoreStatus::UNKNOWN;
};
YLT_REFL(BatchGetIntoOffloadObjectV2Response, error_code, operation_id, status);

// batch_get_into_offload_object_v4 (kOffloadCapabilityPushOwnerDeadline):
// v3's arguments, and `deadline_owner_us`, µs since the epoch on the
// owner's wall clock: past it the owner starts no write, nor past
// kPushWriteDeadline after it took the push.
struct BatchGetIntoOffloadObjectV4Request {
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::string destination_endpoint;
    std::vector<std::vector<OffloadDestinationSlice>> destinations;
    Uuid operation_id{0, 0};
    OffloadDestinationVersion destination_version;
    int64_t deadline_owner_us = 0;
};
YLT_REFL(BatchGetIntoOffloadObjectV4Request, keys, sizes, destination_endpoint,
         destinations, operation_id, destination_version, deadline_owner_us);

struct BatchGetIntoOffloadObjectV4Response {
    int32_t error_code = 0;
    Uuid operation_id{0, 0};
    RemoteRestoreStatus status = RemoteRestoreStatus::UNKNOWN;
};
YLT_REFL(BatchGetIntoOffloadObjectV4Response, error_code, operation_id, status);

// batch_get_into_offload_object_v5 (kOffloadCapabilityReadPriority): v4's
// arguments plus `priority` (local_engine::Priority, 0 = kP0).
struct BatchGetIntoOffloadObjectV5Request {
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::string destination_endpoint;
    std::vector<std::vector<OffloadDestinationSlice>> destinations;
    Uuid operation_id{0, 0};
    OffloadDestinationVersion destination_version;
    int64_t deadline_owner_us = 0;
    uint8_t priority = 0;
};
YLT_REFL(BatchGetIntoOffloadObjectV5Request, keys, sizes, destination_endpoint,
         destinations, operation_id, destination_version, deadline_owner_us,
         priority);

// batch_get_offload_object_v2 (kOffloadCapabilityReadPriority): pull request
// carrying `priority` (local_engine::Priority, 0 = kP0).
struct BatchGetOffloadObjectV2Request {
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    uint8_t priority = 0;
};
YLT_REFL(BatchGetOffloadObjectV2Request, keys, sizes, priority);

// peer_clock (kOffloadCapabilityPushOwnerDeadline): the owner's wall clock,
// µs since the epoch; `refusing`: it refuses v4 pushes now, its clock having
// stepped (kPushClockStepRefusal).
struct PeerClockResponse {
    int64_t wall_us = 0;
    bool refusing = false;
};
YLT_REFL(PeerClockResponse, wall_us, refusing);

struct QueryRemoteRestoreResponse {
    int32_t error_code = 0;
    RemoteRestoreStatus status = RemoteRestoreStatus::UNKNOWN;
};
YLT_REFL(QueryRemoteRestoreResponse, error_code, status);

struct BatchGetOffloadObjectResponse {
    uint64_t batch_id = 0;
    std::vector<uint64_t> pointers;
    std::string transfer_engine_addr;
    uint64_t gc_ttl_ms = 0;
};
YLT_REFL(BatchGetOffloadObjectResponse, batch_id, pointers,
         transfer_engine_addr, gc_ttl_ms);

// ------------------------- erasure coding: the first query of a get (5.1)
// 1.x rpc_types.h (BatchGetReplicaListEc, 7130bb51): BatchGetReplicaList's
// answer with, for each LOCAL_DISK replica whose bucket is in a stripe, where
// its value lies and the stripe's members, so that a reader decodes the value
// at once when its owner fails (erasure-coding.md 5.1, 15.4 D0). Members in
// 1.x's order.

// ReplicaLocation::stripe_idx of a bucket in no stripe.
inline constexpr uint32_t kNoEcStripe = std::numeric_limits<uint32_t>::max();

// Where a replica's value lies on its owner's disk. bucket_id 0: no location
// (not a LOCAL_DISK replica, or its location is not known).
struct ReplicaLocation {
    uint64_t bucket_id = 0;
    uint64_t offset = 0;  // of the value in the bucket's file
    // Into BatchGetReplicaListEcResponse::stripes; kNoEcStripe for none.
    uint32_t stripe_idx = kNoEcStripe;
};
YLT_REFL(ReplicaLocation, bucket_id, offset, stripe_idx);

// A bucket of a stripe: one of its data buckets, or its parity.
struct EcStripeMember {
    // Its owner: an index into BatchGetReplicaListEcResponse::peers.
    uint32_t peer_idx = 0;
    uint64_t bucket_id = 0;
    // Where its body starts in its file: 0 for a data bucket, the XOR
    // body's offset for the parity.
    uint64_t offset = 0;
    // The body's length: a range past it reads as zeros.
    uint64_t body_len = 0;
    // A read of a bucket of another tag fails (OBJECT_NOT_FOUND).
    uint32_t seal_tag = 0;
};
YLT_REFL(EcStripeMember, peer_idx, bucket_id, offset, body_len, seal_tag);

// A stripe: its data buckets, then its parity (the last member).
struct EcStripeView {
    std::vector<EcStripeMember> members;
};
YLT_REFL(EcStripeView, members);

struct BatchGetReplicaListEcResponse {
    // One per key, what BatchGetReplicaList answers.
    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>> replicas;
    // One per key: empty when none of its replicas has a location, else one
    // per replica, in the order of the key's replicas.
    std::vector<std::vector<ReplicaLocation>> locations;
    // The stripes the locations refer to, each once.
    std::vector<EcStripeView> stripes;
    // The real client RPC addresses of the stripes' members, each once.
    std::vector<std::string> peers;
};
YLT_REFL(BatchGetReplicaListEcResponse, replicas, locations, stripes, peers);

// ------------------------------------------- erasure coding (mem1_ssd_ecN)
// docs/source/design/store/mooncake-2.0/erasure-coding.md 15.7: the 1.x
// master's EcHeartbeat and EcStripeIdle (its BucketManager), members in that
// section's order. To be copied from 1.x's rpc_types.h, where the master
// declares the same wire layout. Error codes travel as
// int32_t (ErrorCode's values), not as the enum.

// A stripe: the BucketManager's epoch (a random number, new at each start)
// and a counter within it.
struct EcStripeId {
    uint64_t epoch = 0;
    uint64_t seq = 0;

    bool operator==(const EcStripeId&) const = default;
    auto operator<=>(const EcStripeId&) const = default;
};
YLT_REFL(EcStripeId, epoch, seq);

// A bucket of a client's local engine (local_engine::BucketInfo). A parity
// bucket says the stripe it is the parity of; last_access_ms (ms since the
// Unix epoch, this client's clock) only in a full report, for a parity
// bucket: the latest access to its stripe's members it knows of (R17).
struct EcBucketInfo {
    uint64_t bucket_id = 0;
    uint64_t body_len = 0;
    uint64_t meta_len = 0;
    uint32_t seal_tag = 0;
    int64_t seal_time_ms = 0;  // ms since the Unix epoch, this client's clock
    bool parity = false;
    EcStripeId parity_of;
    int64_t last_access_ms = 0;
};
YLT_REFL(EcBucketInfo, bucket_id, body_len, meta_len, seal_tag, seal_time_ms,
         parity, parity_of, last_access_ms);

inline constexpr uint8_t kEcEventSealed = 1;
inline constexpr uint8_t kEcEventGone = 2;  // bucket.bucket_id only
struct EcEvent {
    uint8_t type = 0;
    EcBucketInfo bucket;
};
YLT_REFL(EcEvent, type, bucket);

// A data bucket of a stripe. meta_off_in_parity: where the copy of its meta
// region is in the parity bucket's file.
struct EcMember {
    Uuid client_id{0, 0};
    std::string endpoint;  // its real client's RPC address
    uint64_t bucket_id = 0;
    uint64_t body_len = 0;
    uint32_t seal_tag = 0;
    uint64_t meta_off_in_parity = 0;
    uint64_t meta_len = 0;
};
YLT_REFL(EcMember, client_id, endpoint, bucket_id, body_len, seal_tag,
         meta_off_in_parity, meta_len);

// A parity bucket as its client reports it: the stripe, its members, and
// where the XOR of their bodies is (parity_offset: in the parity bucket's
// file).
struct EcParityHeader {
    EcStripeId id;
    std::vector<EcMember> members;
    uint64_t parity_bucket_id = 0;
    uint64_t parity_offset = 0;
    uint32_t parity_seal_tag = 0;
    uint64_t xor_len = 0;
};
YLT_REFL(EcParityHeader, id, members, parity_bucket_id, parity_offset,
         parity_seal_tag, xor_len);

inline constexpr uint8_t kEcTaskEncode = 1;
inline constexpr uint8_t kEcTaskRebuild = 2;
inline constexpr uint8_t kEcTaskDeleteParity = 3;
inline constexpr uint8_t kEcTaskDeleteBucket = 4;
// slot: a rebuild's member to rebuild (its index in members); bucket_id: a
// delete_bucket's. deadline_ms: how long the client has for it from when it
// gets it, in ms (no wall clocks compared); 0: no limit said.
struct EcTask {
    uint64_t task_id = 0;
    uint8_t type = 0;
    EcStripeId stripe;
    std::vector<EcMember> members;
    uint32_t slot = 0;
    uint64_t bucket_id = 0;
    int64_t deadline_ms = 0;
};
YLT_REFL(EcTask, task_id, type, stripe, members, slot, bucket_id, deadline_ms);

// error: an ErrorCode. parity: an encode's, when it succeeded;
// dropped_slots: the members (by index into the task's) left out of it.
struct EcTaskResult {
    uint64_t task_id = 0;
    int32_t error = 0;
    EcParityHeader parity;
    std::vector<uint32_t> dropped_slots;
};
YLT_REFL(EcTaskResult, task_id, error, parity, dropped_slots);

// Incremental (full false): events in the client's order, task results.
// Full: every bucket as a Sealed event and every parity's header, in pages
// (page of pages; the master takes the report as done after the last).
struct EcHeartbeatRequest {
    Uuid client_id{0, 0};
    std::string rpc_endpoint;
    uint64_t ec_epoch_seen = 0;
    bool full = false;
    uint32_t page = 0;
    uint32_t pages = 0;
    std::vector<EcEvent> events;
    std::vector<EcTaskResult> results;
    std::vector<EcParityHeader> parities;
};
YLT_REFL(EcHeartbeatRequest, client_id, rpc_endpoint, ec_epoch_seen, full, page,
         pages, events, results, parities);

// degraded (PR 5): the stripes of a client gone whose parity is this
// client's, to be rebuilt from it; their parities are kept from eviction
// (R3). The latest answer's are what holds.
struct EcHeartbeatResponse {
    bool enabled = false;
    uint64_t ec_epoch = 0;
    bool need_full = false;
    bool more_tasks = false;
    std::vector<EcTask> tasks;
    std::vector<EcStripeId> degraded;
};
YLT_REFL(EcHeartbeatResponse, enabled, ec_epoch, need_full, more_tasks, tasks,
         degraded);

// ------------------------------------ erasure coding: bucket rebuilds (PR 5)
// erasure-coding.md 15.8: the 1.x master's ReplaceLocalDisk, members in that
// section's order. To be copied from 1.x's rpc_types.h once PR 5's master
// side declares the same wire layout. A rebuild's P (client_id) asks that each key of the
// bucket from_bucket_id of from_client_id (the stripe's member it rebuilt)
// be its LOCAL_DISK replica from now on, where P wrote it: the key (without
// its tenant: tenant_id says it), the value's size, and its new bucket and
// offset in P's local engine (0 and 0 when either is over 32 bits, as
// NotifyOffloadSuccess's).
struct ReplaceLocalDiskItem {
    std::string key;
    uint64_t size = 0;
    uint64_t new_bucket_id = 0;
    uint64_t new_offset = 0;
};
YLT_REFL(ReplaceLocalDiskItem, key, size, new_bucket_id, new_offset);

struct ReplaceLocalDiskRequest {
    Uuid client_id{0, 0};  // P
    std::string tenant_id;
    EcStripeId stripe;
    Uuid from_client_id{0, 0};  // X
    uint64_t from_bucket_id = 0;
    uint32_t from_seal_tag = 0;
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

// ----------------------------- erasure coding: reads between real clients
// erasure-coding.md 15.7, 2.0's only (mooncake::RealClient's
// batch_read_bucket_ranges): bytes of the owner's bucket files written into
// the caller's TE memory at dest_addr, checked against the bucket's seal
// tag. The owner fetches the caller's TE description again for each new
// operation_id.first it sees from it (2.0 callers send their process's
// incarnation there, a counter in .second), as for a push whose reader
// registered memory since (kOffloadCapabilityPushRefresh). priority: 0 a
// decode read, 2 encoding and rebuilding (local_engine::Priority).
struct BucketRange {
    uint64_t bucket_id = 0;
    uint32_t seal_tag = 0;
    uint64_t file_offset = 0;
    uint64_t length = 0;
    uint64_t dest_addr = 0;
};
YLT_REFL(BucketRange, bucket_id, seal_tag, file_offset, length, dest_addr);

struct ReadBucketRangesRequest {
    std::vector<BucketRange> ranges;
    std::string dest_endpoint;  // the caller's TE address
    Uuid operation_id{0, 0};
    uint8_t priority = 0;
};
YLT_REFL(ReadBucketRangesRequest, ranges, dest_endpoint, operation_id,
         priority);

}  // namespace mooncake::v2::legacy_master
