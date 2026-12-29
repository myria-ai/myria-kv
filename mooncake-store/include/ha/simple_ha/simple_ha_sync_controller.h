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

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>

#include "ha/simple_ha/local_checkpoint.h"
#include "ha/simple_ha/simple_ha_checkpoint_fetcher.h"
#include "ha/simple_ha/simple_ha_config.h"
#include "ha/simple_ha/simple_ha_standby_puller.h"
#include "ha/simple_ha/simple_ha_sync_gate.h"

namespace mooncake::ha::simple_ha {

/**
 * Standby synchronization orchestrator.
 *
 * It owns the checkpoint fetcher and the WAL pull loop:
 *  - if the local checkpoint is complete and belongs to the leader's current
 *    WAL incarnation, it follows WAL from applied + 1 without a full sync;
 *  - otherwise it runs a full BeginCheckpoint/CheckpointChunk merge, then
 *    starts pulling from base + 1;
 *  - a pull gap / session mismatch / apply failure requests a new checkpoint;
 *  - transient failures and busy checkpoint sessions retry with backoff while
 *    keeping local records.
 *
 * The caller supplies transport callbacks; this class performs no RPC.
 */
class SimpleHASyncController {
   public:
    using BeginFn = SimpleHACheckpointFetcher::BeginFn;
    using ChunkFn = SimpleHACheckpointFetcher::ChunkFn;
    using PullFn = SimpleHAStandbyPuller::PullFn;
    using BaseAvailableFn = SimpleHACheckpointFetcher::BaseAvailableFn;

    // `worker_pool` is the standby's resident worker pool (the master's);
    // null starts threads for each checkpoint sync (tests).
    SimpleHASyncController(const SimpleHAConfig& config,
                           LocalCheckpoint& checkpoint, BeginFn begin_fn,
                           ChunkFn chunk_fn, PullFn pull_fn,
                           BaseAvailableFn base_available_fn,
                           SimpleHACheckpointServePool* worker_pool = nullptr,
                           SimpleHACheckpointServePool* segment_pool = nullptr);
    ~SimpleHASyncController();

    SimpleHASyncController(const SimpleHASyncController&) = delete;
    SimpleHASyncController& operator=(const SimpleHASyncController&) = delete;

    bool Start();
    // Stops writing to the local checkpoint without waiting for an RPC to the
    // leader in flight: returns once a write in progress has finished, and
    // aborts a checkpoint merge cut short. The threads exit once their RPC
    // returns; Stop() or the destructor joins them.
    void Halt();
    // Halt() and joins the threads.
    void Stop();

    [[nodiscard]] bool running() const { return running_.load(); }
    [[nodiscard]] uint64_t checkpoint_sync_count() const {
        return checkpoint_sync_count_.load();
    }
    [[nodiscard]] uint64_t checkpoint_failure_count() const {
        return checkpoint_failure_count_.load();
    }
    [[nodiscard]] CheckpointSyncStatus last_checkpoint_status() const {
        return static_cast<CheckpointSyncStatus>(
            last_checkpoint_status_.load());
    }
    [[nodiscard]] std::string last_error() const;

   private:
    void WorkerLoop();
    bool FastPathEligible(const CheckpointFetchBegin& begin) const;
    void RequestCheckpoint(std::string reason, bool force_full_sync);
    void BackoffWait();
    void ResetBackoff();
    void RecordFailure(CheckpointSyncStatus status, std::string error);
    bool ForceFullSync();
    void ClearForceFullSync();
    // Runs a full checkpoint sync from `begin`, warning first when it is
    // estimated to outlast the leader's WAL ring (design note 03).
    CheckpointSyncResult FullSync(const CheckpointFetchBegin& begin);
    // Warns (and counts) when the last sync's size at the configured rate,
    // or its duration, exceeds 80% of the time the ring covers at the write
    // rate seen between two BeginCheckpoint answers. Only warns.
    void WarnIfRingAtRisk(const CheckpointFetchBegin& begin);

    const std::chrono::milliseconds backoff_base_;
    const std::chrono::milliseconds backoff_max_;
    // The ring is sized with the same flag on both nodes; this node's value
    // stands in for the leader's.
    const uint64_t wal_slots_;
    const uint64_t pull_rate_bytes_per_sec_;
    LocalCheckpoint& checkpoint_;
    // Declared before the fetcher and puller, which write through it.
    SimpleHASyncGate gate_;
    BeginFn begin_fn_;
    SimpleHACheckpointFetcher fetcher_;
    SimpleHAStandbyPuller puller_;

    std::atomic<bool> running_{false};
    std::thread worker_;
    std::mutex mutex_;
    std::condition_variable cv_;
    bool checkpoint_required_{true};
    bool force_full_sync_{false};
    // Worker-thread only: the last successful BeginCheckpoint response. Its
    // checkpoint session is reused for retries and gap-triggered full syncs
    // instead of issuing a second BeginCheckpoint (which would return busy).
    std::optional<CheckpointFetchBegin> cached_begin_;
    std::chrono::milliseconds backoff_current_;
    // Worker-thread only: the leader's WAL position at the previous full
    // sync attempt, to estimate its write rate.
    IncarnationId previous_base_incarnation_;
    WalSeq previous_base_seq_{0};
    std::chrono::steady_clock::time_point previous_base_time_{};

    std::atomic<uint64_t> checkpoint_sync_count_{0};
    std::atomic<uint64_t> checkpoint_failure_count_{0};
    std::atomic<uint8_t> last_checkpoint_status_{
        static_cast<uint8_t>(CheckpointSyncStatus::kRetry)};
    mutable std::mutex stats_mutex_;
    std::string last_error_;
};

}  // namespace mooncake::ha::simple_ha
