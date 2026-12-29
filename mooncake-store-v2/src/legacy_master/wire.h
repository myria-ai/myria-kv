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

// The 1.x master's RPC service as 2.0 declares it (real-client.md, 3.2).
//
// coro_rpc identifies a call by the MD5 of the function's qualified name, so
// this class must be mooncake::WrappedMasterService and each method keep its
// 1.x name and argument types (mooncake-store/include/rpc_service.h). Two
// of them (ReMountSegment, GracefulUnmountSegment, and of the disk tier's
// UnmountLocalDiskSegment, NotifyOffloadSuccess, BatchEvictDiskReplica) are
// coro_rpc::context handlers in 1.x since 2026-11; on the wire that is the
// same call. Never
// overload a name here: the name alone picks the call.
//
// A client only takes the methods' addresses. The bodies serve a stand-in
// master in tests, through a Backend; without one they fail.
//
// Only for 2.0 binaries: one that also links 1.x's store has its own class
// of this name.
#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "mooncake_v2/common/error_code.h"
#include "mooncake_v2/legacy_master/master_client.h"

namespace mooncake {

class WrappedMasterService {
   public:
    using ErrorCode = v2::ErrorCode;
    using Uuid = v2::legacy_master::Uuid;
    using Segment = v2::legacy_master::Segment;
    using PingResponse = v2::legacy_master::PingResponse;
    using SegmentStatus = v2::legacy_master::SegmentStatus;
    using ReplicateConfig = v2::legacy_master::ReplicateConfig;
    using ReplicaList = std::vector<v2::legacy_master::ReplicaDescriptor>;
    using ReplicaType = v2::legacy_master::ReplicaType;
    using ObjectMeta = v2::legacy_master::ObjectMeta;
    using GetReplicaListResponse = v2::legacy_master::GetReplicaListResponse;
    using OffloadTaskItem = v2::legacy_master::OffloadTaskItem;
    using StorageObjectMetadata = v2::legacy_master::StorageObjectMetadata;
    using PromotionTaskItem = v2::legacy_master::PromotionTaskItem;
    using PromotionAllocStartResponse =
        v2::legacy_master::PromotionAllocStartResponse;
    using BatchEvictIfIdleResponse =
        v2::legacy_master::BatchEvictIfIdleResponse;
    using BatchGetReplicaListEcResponse =
        v2::legacy_master::BatchGetReplicaListEcResponse;
    using EcStripeId = v2::legacy_master::EcStripeId;
    using EcHeartbeatRequest = v2::legacy_master::EcHeartbeatRequest;
    using EcHeartbeatResponse = v2::legacy_master::EcHeartbeatResponse;
    using ReplaceLocalDiskRequest = v2::legacy_master::ReplaceLocalDiskRequest;
    template <typename T>
    using Results = std::vector<tl::expected<T, ErrorCode>>;

    // What a stand-in master does.
    class Backend {
       public:
        virtual ~Backend() = default;
        virtual tl::expected<void, ErrorCode> MountSegment(
            const Segment& segment, const Uuid& client_id) = 0;
        virtual tl::expected<void, ErrorCode> ReMountSegment(
            const std::vector<Segment>& segments, const Uuid& client_id) = 0;
        virtual tl::expected<void, ErrorCode> UnmountSegment(
            const Uuid& segment_id, const Uuid& client_id) = 0;
        virtual tl::expected<void, ErrorCode> GracefulUnmountSegment(
            const Uuid& segment_id, const Uuid& client_id,
            uint64_t grace_period_ms) = 0;
        virtual tl::expected<PingResponse, ErrorCode> Ping(
            const Uuid& client_id) = 0;
        virtual tl::expected<SegmentStatus, ErrorCode> QuerySegmentStatusById(
            const Uuid& segment_id) = 0;
        virtual Results<ReplicaList> BatchPutStart(
            const Uuid& client_id, const std::vector<std::string>& keys,
            const std::vector<uint64_t>& sizes, const ReplicateConfig& config,
            const std::string& tenant_id) = 0;
        virtual Results<void> BatchPutEnd(const Uuid& client_id,
                                          const std::vector<ObjectMeta>& metas,
                                          ReplicaType type,
                                          const std::string& tenant_id) = 0;
        virtual Results<void> BatchPutRevoke(
            const Uuid& client_id, const std::vector<std::string>& keys,
            ReplicaType type, const std::string& tenant_id) = 0;
        virtual Results<GetReplicaListResponse> BatchGetReplicaList(
            const std::vector<std::string>& keys,
            const std::string& tenant_id) = 0;
        virtual tl::expected<bool, ErrorCode> ExistKey(
            const std::string& key, const std::string& tenant_id) = 0;
        virtual Results<bool> BatchExistKey(
            const std::vector<std::string>& keys,
            const std::string& tenant_id) = 0;
        virtual long RemoveAll(bool force, const std::string& tenant_id) = 0;

        // The disk tier; a stand-in without one fails these.
        virtual tl::expected<void, ErrorCode> MountLocalDiskSegment(const Uuid&,
                                                                    bool) {
            return Fail();
        }
        virtual tl::expected<void, ErrorCode> UnmountLocalDiskSegment(
            const Uuid&) {
            return Fail();
        }
        virtual tl::expected<std::vector<OffloadTaskItem>, ErrorCode>
        OffloadObjectHeartbeat(const Uuid&, bool) {
            return Fail();
        }
        virtual tl::expected<bool, ErrorCode> PollRemoveAll(const Uuid&) {
            return Fail();
        }
        virtual tl::expected<void, ErrorCode> ReportSsdCapacity(const Uuid&,
                                                                int64_t) {
            return Fail();
        }
        virtual tl::expected<void, ErrorCode> NotifyOffloadSuccess(
            const Uuid&, const std::vector<OffloadTaskItem>&,
            const std::vector<StorageObjectMetadata>&) {
            return Fail();
        }
        virtual Results<void> BatchEvictDiskReplica(
            const Uuid&, const std::vector<std::string>& keys,
            const std::string&, ReplicaType) {
            return Results<void>(keys.size(), Fail());
        }
        virtual BatchEvictIfIdleResponse BatchEvictDiskReplicaIfIdle(
            const Uuid&, const std::vector<std::string>& keys,
            const std::vector<uint32_t>& group_sizes, uint64_t,
            const std::string&, ReplicaType) {
            BatchEvictIfIdleResponse response;
            response.results.assign(keys.size(), ErrorCode::INTERNAL_ERROR);
            response.kept_idle_ms.assign(group_sizes.size(), -1);
            return response;
        }
        virtual tl::expected<std::vector<PromotionTaskItem>, ErrorCode>
        PromotionObjectHeartbeat(const Uuid&) {
            return Fail();
        }
        virtual tl::expected<PromotionAllocStartResponse, ErrorCode>
        PromotionAllocStart(const Uuid&, const std::string&, const std::string&,
                            uint64_t, const std::vector<std::string>&) {
            return Fail();
        }
        virtual tl::expected<void, ErrorCode> NotifyPromotionSuccess(
            const Uuid&, const std::string&, const std::string&) {
            return Fail();
        }
        virtual tl::expected<void, ErrorCode> NotifyPromotionFailure(
            const Uuid&, const std::string&, const std::string&) {
            return Fail();
        }
        virtual Results<PromotionAllocStartResponse> BatchPromotionAllocStart(
            const Uuid&, const std::vector<PromotionTaskItem>& tasks,
            const std::vector<std::string>&) {
            return Results<PromotionAllocStartResponse>(tasks.size(), Fail());
        }
        virtual Results<void> BatchNotifyPromotionSuccess(
            const Uuid&, const std::vector<std::string>& keys,
            const std::vector<std::string>&) {
            return Results<void>(keys.size(), Fail());
        }
        virtual Results<void> BatchNotifyPromotionFailure(
            const Uuid&, const std::vector<std::string>& keys,
            const std::vector<std::string>&) {
            return Results<void>(keys.size(), Fail());
        }
        // Erasure coding (erasure-coding.md 5.1): a stand-in without it
        // answers as BatchGetReplicaList, with no location.
        virtual BatchGetReplicaListEcResponse BatchGetReplicaListEc(
            const std::vector<std::string>& keys,
            const std::string& tenant_id) {
            BatchGetReplicaListEcResponse response;
            response.replicas = BatchGetReplicaList(keys, tenant_id);
            response.locations.resize(keys.size());
            return response;
        }
        // Erasure coding (erasure-coding.md 15.7).
        virtual tl::expected<EcHeartbeatResponse, ErrorCode> EcHeartbeat(
            const EcHeartbeatRequest&) {
            return Fail();
        }
        virtual tl::expected<std::vector<int64_t>, ErrorCode> EcStripeIdle(
            const std::vector<EcStripeId>&) {
            return Fail();
        }
        // Erasure coding's rebuilds (erasure-coding.md 15.8).
        virtual tl::expected<std::vector<uint8_t>, ErrorCode> ReplaceLocalDisk(
            const ReplaceLocalDiskRequest&) {
            return Fail();
        }
    };

    explicit WrappedMasterService(Backend* backend = nullptr)
        : backend_(backend) {}

    tl::expected<void, ErrorCode> MountSegment(const Segment& segment,
                                               const Uuid& client_id) {
        if (!backend_) return Fail();
        return backend_->MountSegment(segment, client_id);
    }
    tl::expected<void, ErrorCode> ReMountSegment(
        const std::vector<Segment>& segments, const Uuid& client_id) {
        if (!backend_) return Fail();
        return backend_->ReMountSegment(segments, client_id);
    }
    tl::expected<void, ErrorCode> UnmountSegment(const Uuid& segment_id,
                                                 const Uuid& client_id) {
        if (!backend_) return Fail();
        return backend_->UnmountSegment(segment_id, client_id);
    }
    tl::expected<void, ErrorCode> GracefulUnmountSegment(
        const Uuid& segment_id, const Uuid& client_id,
        uint64_t grace_period_ms) {
        if (!backend_) return Fail();
        return backend_->GracefulUnmountSegment(segment_id, client_id,
                                                grace_period_ms);
    }
    tl::expected<PingResponse, ErrorCode> Ping(const Uuid& client_id) {
        if (!backend_) return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        return backend_->Ping(client_id);
    }
    tl::expected<SegmentStatus, ErrorCode> QuerySegmentStatusById(
        const Uuid& segment_id) {
        if (!backend_) return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        return backend_->QuerySegmentStatusById(segment_id);
    }

    // The data path. RemoveAll answers a count (negative: an error code)
    // as 1.x's does.
    Results<ReplicaList> BatchPutStart(const Uuid& client_id,
                                       const std::vector<std::string>& keys,
                                       const std::vector<uint64_t>& sizes,
                                       const ReplicateConfig& config,
                                       const std::string& tenant_id) {
        if (!backend_) return Results<ReplicaList>(keys.size(), Fail());
        return backend_->BatchPutStart(client_id, keys, sizes, config,
                                       tenant_id);
    }
    Results<void> BatchPutEnd(const Uuid& client_id,
                              const std::vector<ObjectMeta>& metas,
                              ReplicaType type, const std::string& tenant_id) {
        if (!backend_) return Results<void>(metas.size(), Fail());
        return backend_->BatchPutEnd(client_id, metas, type, tenant_id);
    }
    Results<void> BatchPutRevoke(const Uuid& client_id,
                                 const std::vector<std::string>& keys,
                                 ReplicaType type,
                                 const std::string& tenant_id) {
        if (!backend_) return Results<void>(keys.size(), Fail());
        return backend_->BatchPutRevoke(client_id, keys, type, tenant_id);
    }
    Results<GetReplicaListResponse> BatchGetReplicaList(
        const std::vector<std::string>& keys, const std::string& tenant_id) {
        if (!backend_) {
            return Results<GetReplicaListResponse>(keys.size(), Fail());
        }
        return backend_->BatchGetReplicaList(keys, tenant_id);
    }
    // BatchGetReplicaList with where the values on SSD are and their
    // stripes (mem1_ssd_ecN, erasure-coding.md 5.1): the same lookup and
    // effects. Not tl::expected: 1.x answers the struct itself, and
    // struct_pack checks the result type's hash. A master without it (1.x
    // before EC) answers function_not_registered: the client asks
    // BatchGetReplicaList instead.
    BatchGetReplicaListEcResponse BatchGetReplicaListEc(
        const std::vector<std::string>& keys, const std::string& tenant_id) {
        if (!backend_) {
            BatchGetReplicaListEcResponse response;
            response.replicas.assign(keys.size(), Fail());
            response.locations.resize(keys.size());
            return response;
        }
        return backend_->BatchGetReplicaListEc(keys, tenant_id);
    }
    tl::expected<bool, ErrorCode> ExistKey(const std::string& key,
                                           const std::string& tenant_id) {
        if (!backend_) return Fail();
        return backend_->ExistKey(key, tenant_id);
    }
    Results<bool> BatchExistKey(const std::vector<std::string>& keys,
                                const std::string& tenant_id) {
        if (!backend_) return Results<bool>(keys.size(), Fail());
        return backend_->BatchExistKey(keys, tenant_id);
    }
    long RemoveAll(bool force, const std::string& tenant_id) {
        if (!backend_) return static_cast<long>(ErrorCode::INTERNAL_ERROR);
        return backend_->RemoveAll(force, tenant_id);
    }

    // The disk tier.
    tl::expected<void, ErrorCode> MountLocalDiskSegment(
        const Uuid& client_id, bool enable_offloading) {
        if (!backend_) return Fail();
        return backend_->MountLocalDiskSegment(client_id, enable_offloading);
    }
    tl::expected<void, ErrorCode> UnmountLocalDiskSegment(
        const Uuid& client_id) {
        if (!backend_) return Fail();
        return backend_->UnmountLocalDiskSegment(client_id);
    }
    tl::expected<std::vector<OffloadTaskItem>, ErrorCode>
    OffloadObjectHeartbeat(const Uuid& client_id, bool enable_offloading) {
        if (!backend_) return Fail();
        return backend_->OffloadObjectHeartbeat(client_id, enable_offloading);
    }
    tl::expected<bool, ErrorCode> PollRemoveAll(const Uuid& client_id) {
        if (!backend_) return Fail();
        return backend_->PollRemoveAll(client_id);
    }
    tl::expected<void, ErrorCode> ReportSsdCapacity(
        const Uuid& client_id, int64_t ssd_total_capacity_bytes) {
        if (!backend_) return Fail();
        return backend_->ReportSsdCapacity(client_id, ssd_total_capacity_bytes);
    }
    tl::expected<void, ErrorCode> NotifyOffloadSuccess(
        const Uuid& client_id, const std::vector<OffloadTaskItem>& tasks,
        const std::vector<StorageObjectMetadata>& metadatas) {
        if (!backend_) return Fail();
        return backend_->NotifyOffloadSuccess(client_id, tasks, metadatas);
    }
    Results<void> BatchEvictDiskReplica(const Uuid& client_id,
                                        const std::vector<std::string>& keys,
                                        const std::string& tenant_id,
                                        ReplicaType replica_type) {
        if (!backend_) return Results<void>(keys.size(), Fail());
        return backend_->BatchEvictDiskReplica(client_id, keys, tenant_id,
                                               replica_type);
    }
    // Since 2026-11 (#63); a master without it answers
    // function_not_registered, and the ylt client then closes its
    // connection: MasterClient::ProbeEvictIfIdle asks on one of its own.
    BatchEvictIfIdleResponse BatchEvictDiskReplicaIfIdle(
        const Uuid& client_id, const std::vector<std::string>& keys,
        const std::vector<uint32_t>& group_sizes, uint64_t min_idle_ms,
        const std::string& tenant_id, ReplicaType replica_type) {
        if (!backend_) {
            BatchEvictIfIdleResponse response;
            response.results.assign(keys.size(), ErrorCode::INTERNAL_ERROR);
            response.kept_idle_ms.assign(group_sizes.size(), -1);
            return response;
        }
        return backend_->BatchEvictDiskReplicaIfIdle(
            client_id, keys, group_sizes, min_idle_ms, tenant_id, replica_type);
    }
    tl::expected<std::vector<PromotionTaskItem>, ErrorCode>
    PromotionObjectHeartbeat(const Uuid& client_id) {
        if (!backend_) return Fail();
        return backend_->PromotionObjectHeartbeat(client_id);
    }
    tl::expected<PromotionAllocStartResponse, ErrorCode> PromotionAllocStart(
        const Uuid& client_id, const std::string& key,
        const std::string& tenant_id, uint64_t size,
        const std::vector<std::string>& preferred_segments) {
        if (!backend_) return Fail();
        return backend_->PromotionAllocStart(client_id, key, tenant_id, size,
                                             preferred_segments);
    }
    tl::expected<void, ErrorCode> NotifyPromotionSuccess(
        const Uuid& client_id, const std::string& key,
        const std::string& tenant_id) {
        if (!backend_) return Fail();
        return backend_->NotifyPromotionSuccess(client_id, key, tenant_id);
    }
    tl::expected<void, ErrorCode> NotifyPromotionFailure(
        const Uuid& client_id, const std::string& key,
        const std::string& tenant_id) {
        if (!backend_) return Fail();
        return backend_->NotifyPromotionFailure(client_id, key, tenant_id);
    }
    Results<PromotionAllocStartResponse> BatchPromotionAllocStart(
        const Uuid& client_id, const std::vector<PromotionTaskItem>& tasks,
        const std::vector<std::string>& preferred_segments) {
        if (!backend_) {
            return Results<PromotionAllocStartResponse>(tasks.size(), Fail());
        }
        return backend_->BatchPromotionAllocStart(client_id, tasks,
                                                  preferred_segments);
    }
    Results<void> BatchNotifyPromotionSuccess(
        const Uuid& client_id, const std::vector<std::string>& keys,
        const std::vector<std::string>& tenant_ids) {
        if (!backend_) return Results<void>(keys.size(), Fail());
        return backend_->BatchNotifyPromotionSuccess(client_id, keys,
                                                     tenant_ids);
    }
    Results<void> BatchNotifyPromotionFailure(
        const Uuid& client_id, const std::vector<std::string>& keys,
        const std::vector<std::string>& tenant_ids) {
        if (!backend_) return Results<void>(keys.size(), Fail());
        return backend_->BatchNotifyPromotionFailure(client_id, keys,
                                                     tenant_ids);
    }

    // Erasure coding (erasure-coding.md 15.7, 3.1.1): a client's bucket
    // events, its tasks' results and, paged, its full reports; answered
    // with its tasks, whether EC is on (mem1_ssd_ecN) and the
    // BucketManager's epoch. A master without EC (1.x before it) answers
    // function_not_registered: the client then has EC off, and probes again
    // every 60 s and at a new leader. UNAVAILABLE_IN_CURRENT_STATUS: not
    // taken (the BucketManager's queue full), sent again as it was.
    tl::expected<EcHeartbeatResponse, ErrorCode> EcHeartbeat(
        const EcHeartbeatRequest& request) {
        if (!backend_) return Fail();
        return backend_->EcHeartbeat(request);
    }
    // How long ago (ms, the master's clock) a member of each stripe was
    // last read, one per stripe; -1: not a stripe (any more). For a parity
    // bucket at the front of its client's eviction order (R17).
    tl::expected<std::vector<int64_t>, ErrorCode> EcStripeIdle(
        const std::vector<EcStripeId>& stripes) {
        if (!backend_) return Fail();
        return backend_->EcStripeIdle(stripes);
    }
    // A rebuild's P (erasure-coding.md 7.3, 15.8): each key of the rebuilt
    // member's bucket made P's LOCAL_DISK replica, where P wrote it, if it
    // still is that bucket's (a conditional replacement, so done again it
    // changes nothing); one result per item (lm::kReplace*). A master
    // without it answers function_not_registered.
    tl::expected<std::vector<uint8_t>, ErrorCode> ReplaceLocalDisk(
        const ReplaceLocalDiskRequest& request) {
        if (!backend_) return Fail();
        return backend_->ReplaceLocalDisk(request);
    }

   private:
    static tl::unexpected<ErrorCode> Fail() {
        return tl::unexpected<ErrorCode>(ErrorCode::INTERNAL_ERROR);
    }
    Backend* backend_;
};

}  // namespace mooncake
