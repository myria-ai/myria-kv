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

// Today's (1.x) master, spoken to with its own RPC protocol: in phase 1 the
// master's interface does not change (real-client.md, 3.2). 2.0 does not
// link 1.x. coro_rpc names a call by the function's qualified name
// (mooncake::WrappedMasterService::MountSegment), so the stubs in
// legacy_master/wire.h, declared under that name with the argument types
// copied from 1.x, reach today's master. Only the calls 2.0 uses are here.
//
// The types are in wire_types.h.
#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <async_simple/coro/Lazy.h>
#include <ylt/coro_io/io_context_pool.hpp>
#include <ylt/reflection/user_reflect_macro.hpp>
#include <ylt/util/tl/expected.hpp>

#include "mooncake_v2/common/error_code.h"
#include "mooncake_v2/legacy_master/wire_types.h"

namespace mooncake::v2::legacy_master {

std::string ToString(const Uuid& id);
// A random id, as 1.x's generate_uuid.
Uuid NewUuid();

// 1.x's host_id for a host name or address (utils.cpp,
// ResolveMooncakeHostId): without its port; empty for a loopback or
// wildcard address.
std::string HostIdOf(const std::string& host);

// Told of every call a MasterClient makes (metrics), on its executor.
class RpcObserver {
   public:
    virtual ~RpcObserver() = default;
    // `name`: the method's, as 1.x's rpc_name (BatchGetReplicaList); `ok`:
    // the master answered (whatever it answered).
    virtual void OnRpc(std::string_view name, std::chrono::microseconds took,
                       bool ok) = 0;
};

// One client of the master, `client_id`, on one connection. Not thread
// safe: every call on the executor given at construction. Calls may
// overlap: they are pipelined on the connection. RPC_FAIL when not connected or
// the connection failed (Connect again), RPC_TIMEOUT on a timeout; otherwise
// what the master answered.
class MasterClient {
   public:
    static constexpr std::chrono::milliseconds kConnectTimeout{3000};
    // As 1.x: a ping times out sooner than the rest.
    static constexpr std::chrono::milliseconds kPingTimeout{5000};
    static constexpr std::chrono::milliseconds kCallTimeout{10000};
    // A leader just elected: 1.x's Simple HA leader says it leads
    // (master_view) a moment before its port listens (~250 ms in the test
    // env, 2026-11-19), so a connection to it is tried again, every
    // kConnectRetry, this long (Connect's `retry_for`).
    static constexpr std::chrono::milliseconds kNewLeaderWait{2000};
    static constexpr std::chrono::milliseconds kConnectRetry{50};

    MasterClient(Uuid client_id, coro_io::ExecutorWrapper<>* executor);
    ~MasterClient();
    MasterClient(const MasterClient&) = delete;
    MasterClient& operator=(const MasterClient&) = delete;

    const Uuid& client_id() const { return client_id_; }

    // Connects to the master at `address` (host:port), closing any earlier
    // connection (its calls in flight fail now); without `force`, keeps one
    // that is up to that address. A connection that fails is tried again
    // every kConnectRetry until `retry_for` passed, the other callers
    // waiting for it; a Close meanwhile gives up.
    async_simple::coro::Lazy<ErrorCode> Connect(
        std::string address, bool force = false,
        std::chrono::milliseconds retry_for = std::chrono::milliseconds(0));
    bool connected() const;
    // The connection closed: the calls in flight on it fail now (RPC_FAIL),
    // the next ones too until Connect. On the executor.
    void Close();
    const std::string& address() const;
    // Null: none. Set before the first call.
    void set_observer(RpcObserver* observer);

    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> MountSegment(
        Segment segment);
    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> ReMountSegment(
        std::vector<Segment> segments);
    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> UnmountSegment(
        Uuid segment_id);
    // No new allocations at once; the master unmounts the segment itself
    // `grace_ms` later.
    async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
    GracefulUnmountSegment(Uuid segment_id, uint64_t grace_ms);
    // SEGMENT_NOT_FOUND once the master has unmounted it.
    async_simple::coro::Lazy<tl::expected<SegmentStatus, ErrorCode>>
    QuerySegmentStatusById(Uuid segment_id);
    async_simple::coro::Lazy<tl::expected<PingResponse, ErrorCode>> Ping();

    // ---- the data path; `tenant_id` as 1.x's ("default")
    using ReplicaList = std::vector<ReplicaDescriptor>;
    // Per key: the replicas to write, or the error. The whole call failing
    // gives one error for every key.
    async_simple::coro::Lazy<std::vector<tl::expected<ReplicaList, ErrorCode>>>
    BatchPutStart(std::vector<std::string> keys, std::vector<uint64_t> sizes,
                  ReplicateConfig config, std::string tenant_id);
    async_simple::coro::Lazy<std::vector<tl::expected<void, ErrorCode>>>
    BatchPutEnd(std::vector<ObjectMeta> objects, ReplicaType type,
                std::string tenant_id);
    async_simple::coro::Lazy<std::vector<tl::expected<void, ErrorCode>>>
    BatchPutRevoke(std::vector<std::string> keys, ReplicaType type,
                   std::string tenant_id);
    async_simple::coro::Lazy<
        std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>>
    BatchGetReplicaList(std::vector<std::string> keys, std::string tenant_id);
    // BatchGetReplicaList with where each value on SSD lies and the
    // stripes of its bucket (erasure coding, 5.1): one answer per key, and
    // one location per replica of a key that has any. NOT_SUPPORTED: the
    // master does not have the call (ylt then closes the connection,
    // failing the calls in flight on it: Connect again). Answers of other
    // sizes: RPC_FAIL.
    async_simple::coro::Lazy<
        tl::expected<BatchGetReplicaListEcResponse, ErrorCode>>
    BatchGetReplicaListEc(std::vector<std::string> keys, std::string tenant_id);
    async_simple::coro::Lazy<tl::expected<bool, ErrorCode>> ExistKey(
        std::string key, std::string tenant_id);
    async_simple::coro::Lazy<std::vector<tl::expected<bool, ErrorCode>>>
    BatchExistKey(std::vector<std::string> keys, std::string tenant_id);
    // Objects removed.
    async_simple::coro::Lazy<tl::expected<int64_t, ErrorCode>> RemoveAll(
        bool force, std::string tenant_id);

    // ---- the disk tier (this client's disk, as 1.x's FileStorage)
    async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
    MountLocalDiskSegment(bool enable_offloading);
    async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
    UnmountLocalDiskSegment();
    // The objects to offload, taken off the master's queue: each must be
    // answered by NotifyOffloadSuccess, written or not (data_size < 0).
    async_simple::coro::Lazy<
        tl::expected<std::vector<OffloadTaskItem>, ErrorCode>>
    OffloadObjectHeartbeat(bool enable_offloading);
    // Whether the master asked for the disk to be cleared; once.
    async_simple::coro::Lazy<tl::expected<bool, ErrorCode>> PollRemoveAll();
    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> ReportSsdCapacity(
        int64_t bytes);
    // Also what a rescan registers the disk's objects with.
    async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
    NotifyOffloadSuccess(std::vector<OffloadTaskItem> tasks,
                         std::vector<StorageObjectMetadata> metadatas);
    async_simple::coro::Lazy<std::vector<tl::expected<void, ErrorCode>>>
    BatchEvictDiskReplica(std::vector<std::string> keys, std::string tenant_id);
    // BatchEvictDiskReplica of the groups of `keys` (in order, of
    // `group_sizes` each) the master saw no access to within `min_idle`;
    // the others it may keep whole (1.x master evict_disk_if_idle). A
    // response of other sizes than asked: RPC_FAIL. Only with a master
    // that has it (ProbeEvictIfIdle): the call to one without closes the
    // connection, failing every call in flight on it.
    async_simple::coro::Lazy<tl::expected<BatchEvictIfIdleResponse, ErrorCode>>
    BatchEvictDiskReplicaIfIdle(std::vector<std::string> keys,
                                std::vector<uint32_t> group_sizes,
                                std::chrono::milliseconds min_idle,
                                std::string tenant_id);
    // Whether the master at address() has BatchEvictDiskReplicaIfIdle,
    // asked on a connection of its own (this one's calls are not
    // disturbed); RPC_FAIL when that could not be told (not reached).
    async_simple::coro::Lazy<tl::expected<bool, ErrorCode>> ProbeEvictIfIdle();
    async_simple::coro::Lazy<
        tl::expected<std::vector<PromotionTaskItem>, ErrorCode>>
    PromotionObjectHeartbeat();
    async_simple::coro::Lazy<
        tl::expected<PromotionAllocStartResponse, ErrorCode>>
    PromotionAllocStart(std::string key, std::string tenant_id, uint64_t size,
                        std::vector<std::string> preferred_segments);
    async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
    NotifyPromotionSuccess(std::string key, std::string tenant_id);
    async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
    NotifyPromotionFailure(std::string key, std::string tenant_id);
    // Batched promotion control-plane RPCs; only with a master that has them
    // (ProbeBatchPromotion).
    async_simple::coro::Lazy<
        std::vector<tl::expected<PromotionAllocStartResponse, ErrorCode>>>
    BatchPromotionAllocStart(std::vector<PromotionTaskItem> tasks,
                             std::vector<std::string> preferred_segments);
    async_simple::coro::Lazy<std::vector<tl::expected<void, ErrorCode>>>
    BatchNotifyPromotionSuccess(std::vector<std::string> keys,
                                std::vector<std::string> tenant_ids);
    async_simple::coro::Lazy<std::vector<tl::expected<void, ErrorCode>>>
    BatchNotifyPromotionFailure(std::vector<std::string> keys,
                                std::vector<std::string> tenant_ids);
    // Whether the master at address() has BatchPromotionAllocStart /
    // BatchNotifyPromotion{Success,Failure}, probed on a separate connection.
    async_simple::coro::Lazy<tl::expected<bool, ErrorCode>>
    ProbeBatchPromotion();

    // ---- erasure coding (erasure-coding.md 15.7). NOT_SUPPORTED: the
    // master does not have the call (a master without EC); ylt then closes
    // the connection, failing the calls in flight on it, so a client of
    // these uses a connection of its own.
    async_simple::coro::Lazy<tl::expected<EcHeartbeatResponse, ErrorCode>>
    EcHeartbeat(EcHeartbeatRequest request);
    // One idle time per stripe (ms; -1: not a stripe any more); a response
    // of another size: RPC_FAIL.
    async_simple::coro::Lazy<tl::expected<std::vector<int64_t>, ErrorCode>>
    EcStripeIdle(std::vector<EcStripeId> stripes);
    // A rebuild's keys made this client's LOCAL_DISK replicas (15.8): one
    // result per item (kReplace*); a response of another size: RPC_FAIL.
    async_simple::coro::Lazy<tl::expected<std::vector<uint8_t>, ErrorCode>>
    ReplaceLocalDisk(ReplaceLocalDiskRequest request);

   private:
    struct Impl;
    const Uuid client_id_;
    std::unique_ptr<Impl> impl_;
};

// Where the master is:
//   "host:port"           that master;
//   "etcd://ep1,ep2,..."  the leader that 1.x's Simple HA publishes in etcd
//                         at mooncake-store/<cluster_id>/master_view, read
//                         through etcd's HTTP API (/v3/kv/range), endpoints
//                         tried in order. An endpoint is host:port or a URL.
class MasterLocator {
   public:
    struct Leader {
        std::string address;
        // etcd: the key's create revision, a new one per leader; 0 direct.
        int64_t view_version = 0;
    };

    virtual ~MasterLocator() = default;
    // The leader now. On the executor given to Create.
    virtual async_simple::coro::Lazy<tl::expected<Leader, ErrorCode>>
    Resolve() = 0;

    // `cluster_id` empty: as 1.x, $MC_STORE_CLUSTER_ID, else
    // "mooncake_cluster".
    static tl::expected<std::unique_ptr<MasterLocator>, ErrorCode> Create(
        const std::string& master_server_address, const std::string& cluster_id,
        coro_io::ExecutorWrapper<>* executor);

    // The etcd key holding the leader's address.
    static std::string MasterViewKey(const std::string& cluster_id);
};

}  // namespace mooncake::v2::legacy_master
