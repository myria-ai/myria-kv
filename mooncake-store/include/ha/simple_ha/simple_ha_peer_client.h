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

#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>

#include <ylt/util/tl/expected.hpp>

#include "ha/simple_ha/simple_ha_checkpoint_fetcher.h"
#include "ha/simple_ha/simple_ha_promotion.h"
#include "ha/simple_ha/simple_ha_standby_puller.h"
#include "ha/simple_ha/simple_ha_sync_controller.h"

namespace mooncake::ha::simple_ha {

/**
 * Master-to-master RPC client for Simple HA checkpoint sync and WAL pull.
 *
 * The methods return the controller-facing structures so the sync controller
 * can be wired without another adapter layer:
 *  - BeginCheckpointForSync / CheckpointChunkForSync map to the checkpoint
 *    fetcher callbacks;
 *  - PullWalForSync maps to the standby puller callback;
 *  - BaseStillAvailable performs the base+1 overwrite probe using the
 *    incarnation captured from the last successful BeginCheckpoint.
 *
 * Server-side session invalidation (UNAVAILABLE_IN_CURRENT_STATUS) is mapped
 * to kSessionMismatch / kInvalidSession so the controller re-checkpoints
 * instead of retrying a dead session forever.
 */
class SimpleHAPeerClient {
   public:
    explicit SimpleHAPeerClient(
        std::string peer_address,
        std::chrono::milliseconds connect_timeout =
            std::chrono::milliseconds(5000));
    ~SimpleHAPeerClient();

    SimpleHAPeerClient(const SimpleHAPeerClient&) = delete;
    SimpleHAPeerClient& operator=(const SimpleHAPeerClient&) = delete;

    tl::expected<CheckpointFetchBegin, std::string> BeginCheckpointForSync();

    tl::expected<CheckpointFetchChunk, std::string> CheckpointChunkForSync(
        const IncarnationId& session_id, const std::string& checkpoint_id,
        uint32_t tenant_index, uint32_t shard_index, uint64_t offset,
        uint32_t max_bytes);

    // `wait` > 0 asks the leader to hold a caught-up pull until the next
    // append or `wait` passed (design note 03, WAL pull).
    tl::expected<SimpleHAPullBatch, std::string> PullWalForSync(
        const IncarnationId& session_id, WalSeq from_seq, size_t max_entries,
        std::chrono::milliseconds wait);

    // Added to the requested wait for the PullWal RPC timeout; also the
    // whole timeout of a pull that does not wait.
    static constexpr std::chrono::milliseconds kPullWalTimeoutMargin{5000};

    // Promotion probe against the configured peer.
    tl::expected<SimpleHAProbeState, std::string> GetStateForProbe(
        std::chrono::milliseconds timeout =
            std::chrono::milliseconds(1000)) const;

    // Uses the incarnation from the last successful BeginCheckpoint. False
    // once base + 1 was overwritten (or the session ended); an error when the
    // probe failed in transport, which says nothing about the ring.
    tl::expected<bool, std::string> BaseStillAvailable(WalSeq base_seq);

    [[nodiscard]] IncarnationId last_incarnation() const;

   private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

// Builds a sync controller whose callbacks are served by `peer`. The
// controller keeps the shared_ptr alive for the lifetime of its worker and
// pull threads. `worker_pool` is the standby's resident worker pool.
std::unique_ptr<SimpleHASyncController> MakeSimpleHAPeerSyncController(
    const SimpleHAConfig& config, LocalCheckpoint& checkpoint,
    std::shared_ptr<SimpleHAPeerClient> peer,
    SimpleHACheckpointServePool* worker_pool = nullptr,
    SimpleHACheckpointServePool* segment_pool = nullptr);

}  // namespace mooncake::ha::simple_ha
