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

#include "ha/simple_ha/simple_ha_peer_client.h"

#include <async_simple/coro/Lazy.h>
#include <async_simple/coro/SyncAwait.h>
#include <glog/logging.h>
#include <ylt/coro_rpc/impl/coro_rpc_client.hpp>

#include <algorithm>
#include <chrono>
#include <limits>
#include <mutex>
#include <utility>

#include "ha/simple_ha/simple_ha_wal_codec.h"
#include "rpc_client_io_context.h"
#include "rpc_service.h"
#include "rpc_types.h"
#include "store_rpc_client_io_context.h"

namespace mooncake::ha::simple_ha {
namespace {

RpcClientPool::PoolConfig MakePeerPoolConfig(
    std::chrono::milliseconds connect_timeout) {
    RpcClientPool::PoolConfig config;
    config.client_config.request_timeout_duration = std::chrono::seconds(30);
    config.client_config.connect_timeout_duration = connect_timeout;
    // Probe / checkpoint retries are driven by the role controller and sync
    // controller with their own backoff. Do not let the pool hide a down peer
    // behind several seconds of connect retries.
    config.connect_retry_count = 0;
    config.reconnect_wait_time = std::chrono::milliseconds(0);
    return config;
}

template <auto Method, typename ValueType, typename Duration,
          typename... Args>
tl::expected<ValueType, ErrorCode> InvokePeer(RpcClientPool& pool,
                                              const std::string& address,
                                              Duration timeout,
                                              Args&&... args) {
    auto client_pool = pool.GetOrCreateClientPool(address);
    if (!client_pool) {
        return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    return async_simple::coro::syncAwait(
        [&]() -> async_simple::coro::Lazy<
                  tl::expected<ValueType, ErrorCode>> {
            auto ret = co_await client_pool->send_request(
                [&](coro_io::client_reuse_hint,
                    coro_rpc::coro_rpc_client& client) {
                    coro_rpc::request_config_t request_config;
                    request_config.request_timeout_duration = timeout;
                    return client.send_request<Method>(
                        request_config, std::forward<Args>(args)...);
                });
            if (!ret.has_value()) {
                co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
            }
            auto result = co_await std::move(ret.value());
            if (!result) {
                if (result.error().code == coro_rpc::errc::timed_out) {
                    co_return tl::make_unexpected(ErrorCode::RPC_TIMEOUT);
                }
                co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
            }
            co_return result->result();
        }());
}

}  // namespace

struct SimpleHAPeerClient::Impl {
    Impl(std::string addr, std::chrono::milliseconds connect_timeout)
        : pool(GetStoreRpcClientIoContextPool(),
               MakePeerPoolConfig(connect_timeout)),
          address(std::move(addr)) {}

    RpcClientPool pool;
    std::string address;
    mutable std::mutex session_mutex;
    IncarnationId last_incarnation;
};

SimpleHAPeerClient::SimpleHAPeerClient(
    std::string peer_address, std::chrono::milliseconds connect_timeout)
    : impl_(std::make_unique<Impl>(std::move(peer_address),
                                   connect_timeout)) {}

SimpleHAPeerClient::~SimpleHAPeerClient() = default;

tl::expected<CheckpointFetchBegin, std::string>
SimpleHAPeerClient::BeginCheckpointForSync() {
    auto response =
        InvokePeer<&WrappedMasterService::BeginCheckpoint,
                   SimpleHABeginCheckpointResponse>(
            impl_->pool, impl_->address, std::chrono::seconds(30));
    if (!response) {
        return tl::make_unexpected(toString(response.error()));
    }

    CheckpointFetchBegin result;
    const uint8_t status = response->status;
    if (status > static_cast<uint8_t>(CheckpointStatus::kError)) {
        return tl::make_unexpected("Invalid BeginCheckpoint status");
    }
    result.status = static_cast<CheckpointStatus>(status);
    result.checkpoint_id = response->checkpoint_id;
    result.incarnation = response->incarnation;
    result.base_seq = response->base_seq;
    result.tenants = response->tenants;
    result.shard_count = response->shard_count;

    if (result.status == CheckpointStatus::kOk) {
        auto segments = DecodeSegmentRecords(response->segments);
        if (!segments) {
            return tl::make_unexpected(segments.error());
        }
        result.segments = std::move(*segments);
        std::lock_guard<std::mutex> lock(impl_->session_mutex);
        impl_->last_incarnation = result.incarnation;
    }
    return result;
}

tl::expected<CheckpointFetchChunk, std::string>
SimpleHAPeerClient::CheckpointChunkForSync(
    const IncarnationId& session_id, const std::string& checkpoint_id,
    uint32_t tenant_index, uint32_t shard_index, uint64_t offset,
    uint32_t max_bytes) {
    SimpleHACheckpointChunkRequest request;
    request.session_id = session_id;
    request.checkpoint_id = checkpoint_id;
    request.tenant_index = tenant_index;
    request.shard_index = shard_index;
    request.offset = offset;
    request.max_bytes = max_bytes;

    auto response =
        InvokePeer<&WrappedMasterService::CheckpointChunk,
                   SimpleHACheckpointChunkResponse>(
            impl_->pool, impl_->address, std::chrono::seconds(30), request);
    if (!response) {
        if (response.error() == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS) {
            CheckpointFetchChunk result;
            result.status = CheckpointStatus::kInvalidSession;
            result.checkpoint_id = checkpoint_id;
            result.incarnation = session_id;
            return result;
        }
        return tl::make_unexpected(toString(response.error()));
    }

    CheckpointFetchChunk result;
    const uint8_t status = response->status;
    if (status > static_cast<uint8_t>(CheckpointStatus::kError)) {
        return tl::make_unexpected("Invalid CheckpointChunk status");
    }
    result.status = static_cast<CheckpointStatus>(status);
    result.checkpoint_id = std::move(response->checkpoint_id);
    result.incarnation = std::move(response->incarnation);
    result.data = std::move(response->data);
    result.next_offset = response->next_offset;
    result.total_size = response->total_size;
    result.done = response->done;
    return result;
}

tl::expected<SimpleHAPullBatch, std::string> SimpleHAPeerClient::PullWalForSync(
    const IncarnationId& session_id, WalSeq from_seq, size_t max_entries,
    std::chrono::milliseconds wait) {
    SimpleHAPullWalRequest request;
    request.session_id = session_id;
    request.from_seq = from_seq;
    request.max_entries = static_cast<uint32_t>(std::min<size_t>(
        max_entries, std::numeric_limits<uint32_t>::max()));
    request.wait_ms = static_cast<uint32_t>(std::clamp<int64_t>(
        wait.count(), 0, std::numeric_limits<uint32_t>::max()));

    // The leader may hold the request for `wait` (plus at most one leader
    // tick) before answering.
    auto response =
        InvokePeer<&WrappedMasterService::PullWal, SimpleHAPullWalResponse>(
            impl_->pool, impl_->address, wait + kPullWalTimeoutMargin, request);
    if (!response) {
        if (response.error() == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS) {
            SimpleHAPullBatch batch;
            batch.status = SimpleHAPullStatus::kSessionMismatch;
            batch.incarnation = session_id;
            return batch;
        }
        return tl::make_unexpected(toString(response.error()));
    }

    SimpleHAPullBatch batch;
    const uint8_t status = response->status;
    if (status > static_cast<uint8_t>(SimpleHAPullStatus::kSessionMismatch)) {
        return tl::make_unexpected("Invalid PullWal status");
    }
    batch.status = static_cast<SimpleHAPullStatus>(status);
    batch.next_seq = response->next_seq;
    batch.last_seq = response->last_seq;
    batch.incarnation = std::move(response->incarnation);
    batch.entries.reserve(response->entries.size());
    for (const auto& encoded : response->entries) {
        auto entry = DecodeWalEntry(encoded);
        if (!entry) {
            return tl::make_unexpected(entry.error());
        }
        batch.entries.push_back(std::move(*entry));
    }
    return batch;
}

tl::expected<SimpleHAProbeState, std::string>
SimpleHAPeerClient::GetStateForProbe(
    std::chrono::milliseconds timeout) const {
    auto response =
        InvokePeer<&WrappedMasterService::GetState, SimpleHAGetStateResponse>(
            impl_->pool, impl_->address, timeout);
    if (!response) {
        return tl::make_unexpected(toString(response.error()));
    }
    SimpleHAProbeState state;
    state.has_data = response->has_data;
    state.key_count = response->key_count;
    state.applied_seq = response->applied_seq;
    state.incarnation = response->incarnation;
    return state;
}

tl::expected<bool, std::string> SimpleHAPeerClient::BaseStillAvailable(
    WalSeq base_seq) {
    const IncarnationId incarnation = last_incarnation();
    if (incarnation.empty()) {
        return tl::make_unexpected(std::string("no checkpoint session"));
    }
    // No wait: when nothing was written during the checkpoint the answer is
    // caught up, and the merge should not stall on it.
    auto pull = PullWalForSync(incarnation, base_seq + 1, 1,
                               std::chrono::milliseconds(0));
    if (!pull) {
        // The leader did not answer: whether the ring moved past base + 1
        // is unknown, which is not an overrun.
        return tl::make_unexpected(pull.error());
    }
    return pull->status != SimpleHAPullStatus::kGap &&
           pull->status != SimpleHAPullStatus::kInvalidSequence &&
           pull->status != SimpleHAPullStatus::kSessionMismatch;
}

IncarnationId SimpleHAPeerClient::last_incarnation() const {
    std::lock_guard<std::mutex> lock(impl_->session_mutex);
    return impl_->last_incarnation;
}

std::unique_ptr<SimpleHASyncController> MakeSimpleHAPeerSyncController(
    const SimpleHAConfig& config, LocalCheckpoint& checkpoint,
    std::shared_ptr<SimpleHAPeerClient> peer,
    SimpleHACheckpointServePool* worker_pool,
    SimpleHACheckpointServePool* segment_pool) {
    auto begin_fn = [peer]() { return peer->BeginCheckpointForSync(); };
    auto chunk_fn = [peer](const IncarnationId& session_id,
                           const std::string& checkpoint_id,
                           uint32_t tenant_index, uint32_t shard_index,
                           uint64_t offset, uint32_t max_bytes) {
        return peer->CheckpointChunkForSync(session_id, checkpoint_id,
                                            tenant_index, shard_index, offset,
                                            max_bytes);
    };
    // The leader holds a caught-up pull for up to the pull interval (design
    // note 03, WAL pull).
    const std::chrono::milliseconds wait(config.pull_interval_ms);
    auto pull_fn = [peer, wait](const IncarnationId& session_id,
                                WalSeq from_seq, size_t max_entries) {
        return peer->PullWalForSync(session_id, from_seq, max_entries, wait);
    };
    auto base_available_fn = [peer](WalSeq base_seq) {
        return peer->BaseStillAvailable(base_seq);
    };
    return std::make_unique<SimpleHASyncController>(
        config, checkpoint, std::move(begin_fn), std::move(chunk_fn),
        std::move(pull_fn), std::move(base_available_fn), worker_pool,
        segment_pool);
}

}  // namespace mooncake::ha::simple_ha
