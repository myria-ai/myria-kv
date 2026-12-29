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

// The 1.x real client's service as today's dummy client calls it
// (real-client.md 3.1), and as other real clients, 1.x or 2.0, call it to
// read values on this host's disk (3.3): coro_rpc names a call by the
// qualified function name, so this class is mooncake::RealClient and its
// methods keep 1.x's names and argument types
// (mooncake-store/include/real_client.h). Only the calls sglang makes, and
// the remote reads, are served; never overload a name here.
//
// The shared memory itself reaches the real client over a unix socket in
// the abstract namespace, "\0@mooncake_client_<rpc port>.sock" (the 1.x
// python binding names it so): one connection per request, a uint32
// IpcRequestType, then the payload below; the fd rides along (SCM_RIGHTS).
//
// Only for 2.0 binaries: one that also links 1.x's store has its own class
// of this name.
#pragma once

#include <async_simple/coro/Lazy.h>

#include <atomic>
#include <cstdint>
#include <span>
#include <string>
#include <tuple>
#include <vector>

#include <ylt/coro_rpc/impl/errno.h>
#include <ylt/util/tl/expected.hpp>

#include "mooncake_v2/common/error_code.h"
#include "mooncake_v2/legacy_master/master_client.h"
#include "mooncake_v2/legacy_master/wire_types.h"

namespace mooncake {

// 1.x pyclient.h.
enum IpcRequestType : uint32_t {
    IPC_SHM_REGISTER = 0,    // dummy → real: register a shm fd
    IPC_SHM_FD_REQUEST = 1,  // dummy → real: ask for a shm fd (hot cache)
};
enum ShmSegmentType : uint32_t {
    SHM_SEG_HOT_CACHE = 0,
};
struct ShmRegisterRequest {
    uint64_t client_id_first;
    uint64_t client_id_second;
    uint64_t dummy_base_addr;
    uint64_t shm_size;
    int32_t device_id = -1;
    bool is_local_buffer;
};
static_assert(sizeof(ShmRegisterRequest) == 40);
struct ShmFdRequest {
    uint64_t client_id_first;
    uint64_t client_id_second;
    ShmSegmentType segment_type;
};
static_assert(sizeof(ShmFdRequest) == 24);
struct ShmFdResponse {
    int32_t status;
    uint64_t shm_size;
};
static_assert(sizeof(ShmFdResponse) == 16);

class RealClient {
   public:
    using ErrorCode = v2::ErrorCode;
    using Uuid = v2::legacy_master::Uuid;
    using ReplicateConfig = v2::legacy_master::ReplicateConfig;
    using PingResponse = v2::legacy_master::PingResponse;
    using OffloadDestinationSlice = v2::legacy_master::OffloadDestinationSlice;
    using OffloadDestinationVersion =
        v2::legacy_master::OffloadDestinationVersion;
    using BatchGetOffloadObjectResponse =
        v2::legacy_master::BatchGetOffloadObjectResponse;
    using BatchGetIntoOffloadObjectResponse =
        v2::legacy_master::BatchGetIntoOffloadObjectResponse;
    using BatchGetIntoOffloadObjectV2Response =
        v2::legacy_master::BatchGetIntoOffloadObjectV2Response;
    using BatchGetIntoOffloadObjectV4Request =
        v2::legacy_master::BatchGetIntoOffloadObjectV4Request;
    using BatchGetIntoOffloadObjectV4Response =
        v2::legacy_master::BatchGetIntoOffloadObjectV4Response;
    using BatchGetIntoOffloadObjectV5Request =
        v2::legacy_master::BatchGetIntoOffloadObjectV5Request;
    using BatchGetOffloadObjectV2Request =
        v2::legacy_master::BatchGetOffloadObjectV2Request;
    using PeerClockResponse = v2::legacy_master::PeerClockResponse;
    using OffloadCapabilitiesResponse =
        v2::legacy_master::OffloadCapabilitiesResponse;
    using QueryRemoteRestoreResponse =
        v2::legacy_master::QueryRemoteRestoreResponse;
    using ReadBucketRangesRequest = v2::legacy_master::ReadBucketRangesRequest;
    template <typename T>
    using Results = std::vector<tl::expected<T, ErrorCode>>;

    // What serves the calls. The coroutines run on the connection's IO
    // thread and resume there.
    class Backend {
       public:
        virtual ~Backend() = default;
        virtual tl::expected<PingResponse, ErrorCode> Ping(const Uuid& id) = 0;
        virtual async_simple::coro::Lazy<tl::expected<void, ErrorCode>> Put(
            std::string key, std::string value, ReplicateConfig config,
            Uuid id) = 0;
        // Each key's value in the given parts of the dummy client's memory,
        // written end to end.
        virtual async_simple::coro::Lazy<Results<void>> BatchPut(
            std::vector<std::string> keys,
            std::vector<std::vector<uint64_t>> addrs,
            std::vector<std::vector<size_t>> sizes, ReplicateConfig config,
            Uuid id) = 0;
        // Bytes read per key, into the given parts in order.
        virtual async_simple::coro::Lazy<Results<int64_t>> BatchGet(
            std::vector<std::string> keys,
            std::vector<std::vector<uint64_t>> addrs,
            std::vector<std::vector<size_t>> sizes, Uuid id) = 0;
        // Reads the value into the dummy client's local buffer: its address
        // there and its size; released by Release.
        virtual async_simple::coro::Lazy<
            tl::expected<std::tuple<uint64_t, size_t>, ErrorCode>>
        Acquire(std::string key, Uuid id) = 0;
        virtual tl::expected<void, ErrorCode> Release(uint64_t addr,
                                                      Uuid id) = 0;
        virtual async_simple::coro::Lazy<Results<bool>> Exist(
            std::vector<std::string> keys) = 0;
        virtual async_simple::coro::Lazy<tl::expected<int64_t, ErrorCode>>
        RemoveAll(bool force) = 0;
        virtual tl::expected<void, ErrorCode> UnmapAll(Uuid id) = 0;
        virtual tl::expected<void, ErrorCode> Unmap(uint64_t base, Uuid id) = 0;
    };

    // What serves other real clients' reads of this host's disk. Keys are
    // the local engine's ("tenant\0key"), sizes the master's.
    class PeerBackend {
       public:
        virtual ~PeerBackend() = default;
        // Push: reads the values and writes each into its destination
        // slices in `destination_endpoint`'s TE segment; answers once
        // every write ended. `operation_id` names it for Fence;
        // `destination_version` what the destinations are among (v3; not
        // said before it).
        virtual async_simple::coro::Lazy<BatchGetIntoOffloadObjectV2Response>
        Push(std::vector<std::string> keys, std::vector<int64_t> sizes,
             std::string destination_endpoint,
             std::vector<std::vector<OffloadDestinationSlice>> destinations,
             Uuid operation_id,
             OffloadDestinationVersion destination_version) = 0;
        // The state of a push; one not seen yet is failed for good.
        virtual QueryRemoteRestoreResponse Fence(const Uuid& operation_id) = 0;
        // Pull: reads the values into a buffer of this host's.
        virtual async_simple::coro::Lazy<
            tl::expected<BatchGetOffloadObjectResponse, ErrorCode>>
        Pull(std::vector<std::string> keys, std::vector<int64_t> sizes) = 0;
        virtual bool Release(uint64_t batch_id) = 0;
        // Erasure coding (erasure-coding.md 15.7): ranges of this host's
        // bucket files written into the caller's TE memory, one ErrorCode
        // per range, with a push's deadline (its operation id fenced as a
        // push's). A backend without them: NOT_SUPPORTED.
        virtual async_simple::coro::Lazy<std::vector<int32_t>> ReadBucketRanges(
            ReadBucketRangesRequest request) {
            co_return std::vector<int32_t>(
                request.ranges.size(),
                static_cast<int32_t>(ErrorCode::NOT_SUPPORTED));
        }
        // Pushes with the reader's deadline on this host's wall clock, and
        // that clock (mooncake-2.0/push-deadline.md): advertised
        // (kOffloadCapabilityPushOwnerDeadline) only by a backend that says
        // it takes them; one that does not: NOT_SUPPORTED.
        virtual bool TakesOwnerDeadlines() const { return false; }
        virtual async_simple::coro::Lazy<BatchGetIntoOffloadObjectV4Response>
        PushByOwnerDeadline(BatchGetIntoOffloadObjectV4Request request) {
            co_return BatchGetIntoOffloadObjectV4Response{
                .error_code = static_cast<int32_t>(ErrorCode::NOT_SUPPORTED),
                .operation_id = request.operation_id,
                .status = v2::legacy_master::RemoteRestoreStatus::FAILED};
        }
        virtual tl::expected<PeerClockResponse, ErrorCode> PeerClock() {
            return tl::unexpected<ErrorCode>(ErrorCode::NOT_SUPPORTED);
        }
        // Priority-aware remote reads (kOffloadCapabilityReadPriority): v5 push
        // and v2 pull carrying local_engine::Priority.
        virtual bool TakesReadPriority() const { return false; }
        virtual async_simple::coro::Lazy<BatchGetIntoOffloadObjectV4Response>
        PushWithPriority(BatchGetIntoOffloadObjectV5Request request) {
            co_return BatchGetIntoOffloadObjectV4Response{
                .error_code = static_cast<int32_t>(ErrorCode::NOT_SUPPORTED),
                .operation_id = request.operation_id,
                .status = v2::legacy_master::RemoteRestoreStatus::FAILED};
        }
        virtual async_simple::coro::Lazy<
            tl::expected<BatchGetOffloadObjectResponse, ErrorCode>>
        PullWithPriority(BatchGetOffloadObjectV2Request) {
            co_return tl::unexpected<ErrorCode>(ErrorCode::NOT_SUPPORTED);
        }
    };

    // Calls before SetBackend, and after SetBackend(nullptr), fail with
    // UNAVAILABLE_IN_CURRENT_STATUS: the dummy client retries. Likewise for
    // the peers' calls and SetPeerBackend, but get_offload_capabilities,
    // which fails with kNotServingPeers.
    RealClient() = default;
    // The coro_rpc error of get_offload_capabilities while this host does
    // not serve other hosts' reads of its disk; not one of coro_rpc's.
    static constexpr uint16_t kNotServingPeers = 200;
    void SetBackend(Backend* backend) { backend_.store(backend); }
    void SetPeerBackend(PeerBackend* backend) { peer_.store(backend); }

    tl::expected<void, ErrorCode> service_ready_internal() {
        if (!backend_.load()) return Unavailable();
        return {};
    }

    tl::expected<PingResponse, ErrorCode> ping(const Uuid& client_id) {
        Backend* b = backend_.load();
        if (!b) return Unavailable();
        return b->Ping(client_id);
    }

    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> put_dummy_helper(
        std::string key, std::span<const char> value, ReplicateConfig config,
        Uuid client_id) {
        // Copied before the first suspension: the span points into the
        // request buffer, which the connection reuses.
        std::string owned(value.data(), value.size());
        Backend* b = backend_.load();
        if (!b) co_return Unavailable();
        co_return co_await b->Put(std::move(key), std::move(owned),
                                  std::move(config), client_id);
    }

    async_simple::coro::Lazy<Results<void>> batch_put_from_dummy_helper(
        std::vector<std::string> keys, std::vector<uint64_t> dummy_buffers,
        std::vector<size_t> sizes, ReplicateConfig config, int32_t device_id,
        Uuid client_id) {
        (void)device_id;  // Ascend only
        Backend* b = backend_.load();
        if (!b) co_return Fail<void>(keys.size());
        co_return co_await b->BatchPut(
            std::move(keys), Single(std::move(dummy_buffers)),
            Single(std::move(sizes)), std::move(config), client_id);
    }

    async_simple::coro::Lazy<Results<void>>
    batch_put_from_multi_buffers_dummy_helper(
        std::vector<std::string> keys,
        std::vector<std::vector<uint64_t>> dummy_all_buffers,
        std::vector<std::vector<size_t>> all_sizes, ReplicateConfig config,
        int32_t device_id, Uuid client_id) {
        (void)device_id;
        Backend* b = backend_.load();
        if (!b) co_return Fail<void>(keys.size());
        co_return co_await b->BatchPut(
            std::move(keys), std::move(dummy_all_buffers), std::move(all_sizes),
            std::move(config), client_id);
    }

    async_simple::coro::Lazy<Results<int64_t>> batch_get_into_dummy_helper(
        std::vector<std::string> keys, std::vector<uint64_t> buffers,
        std::vector<size_t> sizes, int32_t device_id, Uuid client_id) {
        (void)device_id;
        Backend* b = backend_.load();
        if (!b) co_return Fail<int64_t>(keys.size());
        co_return co_await b->BatchGet(std::move(keys),
                                       Single(std::move(buffers)),
                                       Single(std::move(sizes)), client_id);
    }

    async_simple::coro::Lazy<Results<int64_t>>
    batch_get_into_multi_buffers_dummy_helper(
        std::vector<std::string> keys,
        std::vector<std::vector<uint64_t>> dummy_all_buffers,
        std::vector<std::vector<size_t>> all_sizes,
        bool prefer_alloc_in_same_node, int32_t device_id, Uuid client_id) {
        (void)prefer_alloc_in_same_node;  // a put option; 1.x ignores it here
        (void)device_id;
        Backend* b = backend_.load();
        if (!b) co_return Fail<int64_t>(keys.size());
        co_return co_await b->BatchGet(std::move(keys),
                                       std::move(dummy_all_buffers),
                                       std::move(all_sizes), client_id);
    }

    async_simple::coro::Lazy<
        tl::expected<std::tuple<uint64_t, size_t>, ErrorCode>>
    acquire_buffer_dummy(std::string key, Uuid client_id) {
        Backend* b = backend_.load();
        if (!b) co_return Unavailable();
        co_return co_await b->Acquire(std::move(key), client_id);
    }

    tl::expected<void, ErrorCode> release_buffer_dummy(uint64_t dummy_addr,
                                                       Uuid client_id) {
        Backend* b = backend_.load();
        if (!b) return Unavailable();
        return b->Release(dummy_addr, client_id);
    }

    async_simple::coro::Lazy<tl::expected<bool, ErrorCode>> isExist_internal(
        std::string key) {
        Backend* b = backend_.load();
        if (!b) co_return Unavailable();
        // A named vector: GCC 13 crashes on a braced list in co_await.
        std::vector<std::string> keys{std::move(key)};
        auto results = co_await b->Exist(std::move(keys));
        co_return std::move(results.at(0));
    }

    async_simple::coro::Lazy<Results<bool>> batchIsExist_internal(
        std::vector<std::string> keys) {
        Backend* b = backend_.load();
        if (!b) co_return Fail<bool>(keys.size());
        co_return co_await b->Exist(std::move(keys));
    }

    async_simple::coro::Lazy<tl::expected<int64_t, ErrorCode>>
    removeAll_internal(bool force) {
        Backend* b = backend_.load();
        if (!b) co_return Unavailable();
        co_return co_await b->RemoveAll(force);
    }

    tl::expected<void, ErrorCode> unmap_shm_internal(Uuid client_id) {
        Backend* b = backend_.load();
        if (!b) return Unavailable();
        return b->UnmapAll(client_id);
    }

    tl::expected<void, ErrorCode> unregister_shm_buffer_internal(
        uint64_t dummy_base_addr, Uuid client_id) {
        Backend* b = backend_.load();
        if (!b) return Unavailable();
        return b->Unmap(dummy_base_addr, client_id);
    }

    // ---- other real clients reading this host's disk (1.x's offload RPCs)

    // Answered only while this host serves other hosts' reads: before (its
    // real client starting, the disk not open yet) and after (stopping) the
    // call fails, so that a reader neither takes "no push" for the answer
    // (kept for its connection) nor, as this is its probe, this host for up
    // (real-client.md 9 item 11).
    OffloadCapabilitiesResponse get_offload_capabilities() {
        PeerBackend* b = peer_.load();
        if (!b) {
            throw coro_rpc::rpc_error{
                coro_rpc::err_code{kNotServingPeers},
                "not serving other hosts' reads now (starting or stopping)"};
        }
        return {
            .capabilities =
                v2::legacy_master::kOffloadCapabilityPipelinedRemoteRead |
                v2::legacy_master::kOffloadCapabilityPushDeadline |
                v2::legacy_master::kOffloadCapabilityPushRefresh |
                (b->TakesOwnerDeadlines()
                     ? v2::legacy_master::kOffloadCapabilityPushOwnerDeadline
                     : 0) |
                (b->TakesReadPriority()
                     ? v2::legacy_master::kOffloadCapabilityReadPriority
                     : 0)};
    }

    // 2.0 readers, to owners with kOffloadCapabilityReadPriority: v4 plus
    // local_engine::Priority for background/foreground I/O & staging isolation.
    async_simple::coro::Lazy<BatchGetIntoOffloadObjectV4Response>
    batch_get_into_offload_object_v5(
        BatchGetIntoOffloadObjectV5Request request) {
        PeerBackend* b = peer_.load();
        if (!b) {
            co_return BatchGetIntoOffloadObjectV4Response{
                .error_code = static_cast<int32_t>(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS),
                .operation_id = request.operation_id,
                .status = v2::legacy_master::RemoteRestoreStatus::FAILED};
        }
        co_return co_await b->PushWithPriority(std::move(request));
    }

    // 2.0 readers, to owners with kOffloadCapabilityPushOwnerDeadline: v3,
    // and by when on this host's wall clock its writes must have started
    // (mooncake-2.0/push-deadline.md).
    async_simple::coro::Lazy<BatchGetIntoOffloadObjectV4Response>
    batch_get_into_offload_object_v4(
        BatchGetIntoOffloadObjectV4Request request) {
        PeerBackend* b = peer_.load();
        if (!b) {
            co_return BatchGetIntoOffloadObjectV4Response{
                .error_code = static_cast<int32_t>(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS),
                .operation_id = request.operation_id,
                .status = v2::legacy_master::RemoteRestoreStatus::FAILED};
        }
        co_return co_await b->PushByOwnerDeadline(std::move(request));
    }

    // This host's wall clock, for readers' estimates of it
    // (kOffloadCapabilityPushOwnerDeadline).
    tl::expected<PeerClockResponse, ErrorCode> peer_clock() {
        PeerBackend* b = peer_.load();
        if (!b) return Unavailable();
        return b->PeerClock();
    }

    // 2.0 readers, to owners with kOffloadCapabilityPushRefresh: v2 and
    // what the destinations are among.
    async_simple::coro::Lazy<BatchGetIntoOffloadObjectV2Response>
    batch_get_into_offload_object_v3(
        std::vector<std::string> keys, std::vector<int64_t> sizes,
        std::string destination_endpoint,
        std::vector<std::vector<OffloadDestinationSlice>> destinations,
        Uuid operation_id, OffloadDestinationVersion destination_version) {
        PeerBackend* b = peer_.load();
        if (!b) {
            co_return BatchGetIntoOffloadObjectV2Response{
                .error_code = static_cast<int32_t>(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS),
                .operation_id = operation_id,
                .status = v2::legacy_master::RemoteRestoreStatus::FAILED};
        }
        co_return co_await b->Push(
            std::move(keys), std::move(sizes), std::move(destination_endpoint),
            std::move(destinations), operation_id, destination_version);
    }

    async_simple::coro::Lazy<BatchGetIntoOffloadObjectV2Response>
    batch_get_into_offload_object_v2(
        std::vector<std::string> keys, std::vector<int64_t> sizes,
        std::string destination_endpoint,
        std::vector<std::vector<OffloadDestinationSlice>> destinations,
        Uuid operation_id) {
        co_return co_await batch_get_into_offload_object_v3(
            std::move(keys), std::move(sizes), std::move(destination_endpoint),
            std::move(destinations), operation_id, {});
    }

    // The first version, without an operation id.
    async_simple::coro::Lazy<BatchGetIntoOffloadObjectResponse>
    batch_get_into_offload_object(
        std::vector<std::string> keys, std::vector<int64_t> sizes,
        std::string destination_endpoint,
        std::vector<std::vector<OffloadDestinationSlice>> destinations) {
        auto r = co_await batch_get_into_offload_object_v2(
            std::move(keys), std::move(sizes), std::move(destination_endpoint),
            std::move(destinations), v2::legacy_master::NewUuid());
        co_return BatchGetIntoOffloadObjectResponse{.error_code = r.error_code};
    }

    QueryRemoteRestoreResponse fence_remote_restore(Uuid operation_id) {
        PeerBackend* b = peer_.load();
        if (!b) {
            return {.error_code = static_cast<int32_t>(
                        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS),
                    .status = v2::legacy_master::RemoteRestoreStatus::FAILED};
        }
        return b->Fence(operation_id);
    }

    async_simple::coro::Lazy<
        tl::expected<BatchGetOffloadObjectResponse, ErrorCode>>
    batch_get_offload_object(std::vector<std::string> keys,
                             std::vector<int64_t> sizes) {
        PeerBackend* b = peer_.load();
        if (!b) co_return Unavailable();
        co_return co_await b->Pull(std::move(keys), std::move(sizes));
    }

    async_simple::coro::Lazy<
        tl::expected<BatchGetOffloadObjectResponse, ErrorCode>>
    batch_get_offload_object_v2(BatchGetOffloadObjectV2Request request) {
        PeerBackend* b = peer_.load();
        if (!b) co_return Unavailable();
        co_return co_await b->PullWithPriority(std::move(request));
    }

    bool release_offload_buffer(uint64_t batch_id) {
        PeerBackend* b = peer_.load();
        return b && b->Release(batch_id);
    }

    // ---- erasure coding: other real clients reading this host's buckets
    // (erasure-coding.md 15.7; 2.0's only). One ErrorCode per range:
    // OBJECT_NOT_FOUND for a bucket not here or of another seal tag, not
    // written. A caller whose call failed on the way fences its operation id
    // (fence_remote_restore), as a push's.
    async_simple::coro::Lazy<std::vector<int32_t>> batch_read_bucket_ranges(
        ReadBucketRangesRequest request) {
        PeerBackend* b = peer_.load();
        if (!b) {
            co_return std::vector<int32_t>(
                request.ranges.size(),
                static_cast<int32_t>(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        }
        co_return co_await b->ReadBucketRanges(std::move(request));
    }

   private:
    static tl::unexpected<ErrorCode> Unavailable() {
        return tl::unexpected<ErrorCode>(
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    // For a batch call: one error per key.
    template <typename T>
    static Results<T> Fail(size_t n) {
        return Results<T>(n, Unavailable());
    }
    template <typename T>
    static std::vector<std::vector<T>> Single(std::vector<T> flat) {
        std::vector<std::vector<T>> out;
        out.reserve(flat.size());
        for (T& v : flat) out.push_back({std::move(v)});
        return out;
    }

    std::atomic<Backend*> backend_{nullptr};
    std::atomic<PeerBackend*> peer_{nullptr};
};

}  // namespace mooncake
