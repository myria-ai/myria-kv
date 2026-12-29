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
#include <functional>
#include <string>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "ha/simple_ha/local_checkpoint.h"
#include "ha/simple_ha/simple_ha_checkpoint_session.h"
#include "ha/simple_ha/simple_ha_sync_gate.h"
#include "ha/simple_ha/simple_ha_types.h"

namespace mooncake::ha::simple_ha {

class SimpleHACheckpointServePool;

struct CheckpointFetchBegin {
    CheckpointStatus status{CheckpointStatus::kOk};
    std::string checkpoint_id;
    IncarnationId incarnation;
    WalSeq base_seq{0};
    std::vector<std::string> tenants;
    uint32_t shard_count{kCheckpointShardCount};
    std::vector<SegmentRecord> segments;
};

struct CheckpointFetchChunk {
    CheckpointStatus status{CheckpointStatus::kOk};
    std::string checkpoint_id;
    IncarnationId incarnation;
    std::vector<uint8_t> data;
    uint64_t next_offset{0};
    uint64_t total_size{0};
    bool done{false};
};

enum class CheckpointSyncStatus : uint8_t {
    // Checkpoint fully installed, residual cleanup done, applied = base_seq.
    kOk = 0,
    // Another checkpoint session is active; caller retries with backoff.
    kBusy = 1,
    // Retryable failure; an installation already deleting residuals must
    // finish forward before the checkpoint can be used or restarted.
    kRetry = 2,
    // Session/cursor/base gap; caller must invalidate the session and
    // re-BeginCheckpoint.
    kResync = 3,
};

inline const char* CheckpointSyncStatusToString(CheckpointSyncStatus status) {
    switch (status) {
        case CheckpointSyncStatus::kOk:
            return "ok";
        case CheckpointSyncStatus::kBusy:
            return "busy";
        case CheckpointSyncStatus::kRetry:
            return "retry";
        case CheckpointSyncStatus::kResync:
            return "resync";
    }
    return "unknown";
}

struct CheckpointSyncResult {
    CheckpointSyncStatus status{CheckpointSyncStatus::kRetry};
    std::string checkpoint_id;
    IncarnationId incarnation;
    WalSeq base_seq{0};
    size_t objects{0};
    size_t segments{0};
    // Checkpoint bytes pulled (all shards) and the wall time of the sync.
    uint64_t bytes{0};
    std::chrono::milliseconds duration{0};
    std::string error;
};

// How a checkpoint is fetched (design note 03, checkpoint fetched
// concurrently).
struct CheckpointFetchOptions {
    // Shards pulled and merged at once; 1 pulls them one by one.
    uint32_t workers{1};
    // Bytes per CheckpointChunk request. A shard larger than this is paged
    // by offset.
    uint32_t max_chunk_bytes{kCheckpointChunkBytes};
    // Shared bandwidth limit of the pulls, bytes per second; 0 = unlimited.
    uint64_t rate_bytes_per_sec{0};
    // How often base + 1 is checked while shards are still being pulled, so
    // a sync the ring already outran stops early; 0 checks only at the end.
    // A check that fails in transport is skipped until the next interval.
    std::chrono::milliseconds base_check_interval{2000};
    // The standby's resident worker pool, which runs the shard pulls and the
    // residual cleanup; it must outlive the fetcher. Null starts a pool of
    // `workers` threads for each sync (tests and tools).
    SimpleHACheckpointServePool* pool{nullptr};
    // Distinct resident pool for checkpoint segment operations. Null uses the
    // shard-local allocator path (standalone fetchers and benchmark control).
    SimpleHACheckpointServePool* segment_pool{nullptr};
};

/**
 * Standby-side full checkpoint fetch + merge.
 *
 * The caller supplies transport callbacks (BeginCheckpoint / CheckpointChunk)
 * and a `base_available` probe used to enforce the design rule that residual
 * cleanup must not run when base+1 has already been overwritten by the ring.
 *
 * With more than one worker the shards are fetched concurrently: a single
 * dispatcher (the Sync() caller) assigns each physical shard to a fixed
 * worker, across tenants and checkpoints. The worker pulls its pages,
 * decodes them and merges the records in bounded local batches.
 * Pull bandwidth is limited by a debt the dispatcher keeps: a shard is
 * handed out only while no debt is outstanding, and each pulled shard adds
 * its size / rate to the debt (consume first, repay afterwards), so a shard
 * larger than any time slice's worth of bandwidth never stalls the fetch.
 *
 * Before installation, failures fold the accepted records back and skip
 * residual cleanup. Once deletion starts the local checkpoint must finish
 * the install before publishing the base, including on a later retry/Halt.
 */
class SimpleHACheckpointFetcher {
   public:
    using BeginFn =
        std::function<tl::expected<CheckpointFetchBegin, std::string>()>;
    using ChunkFn =
        std::function<tl::expected<CheckpointFetchChunk, std::string>(
            const IncarnationId& session_id, const std::string& checkpoint_id,
            uint32_t tenant_index, uint32_t shard_index, uint64_t offset,
            uint32_t max_bytes)>;
    // Whether base + 1 is still in the leader's WAL ring: false once it was
    // overwritten; an error when the leader could not tell (the probe failed
    // in transport), which is not an overrun.
    using BaseAvailableFn =
        std::function<tl::expected<bool, std::string>(WalSeq base_seq)>;

    // Writes to `checkpoint` go through `gate` (an own gate when null), so
    // the owner can halt the fetcher without waiting for its RPCs.
    SimpleHACheckpointFetcher(LocalCheckpoint& checkpoint, BeginFn begin_fn,
                              ChunkFn chunk_fn,
                              BaseAvailableFn base_available_fn,
                              uint32_t max_chunk_bytes = kCheckpointChunkBytes,
                              SimpleHASyncGate* gate = nullptr);
    SimpleHACheckpointFetcher(LocalCheckpoint& checkpoint, BeginFn begin_fn,
                              ChunkFn chunk_fn,
                              BaseAvailableFn base_available_fn,
                              CheckpointFetchOptions options,
                              SimpleHASyncGate* gate = nullptr);

    SimpleHACheckpointFetcher(const SimpleHACheckpointFetcher&) = delete;
    SimpleHACheckpointFetcher& operator=(const SimpleHACheckpointFetcher&) =
        delete;

    CheckpointSyncResult Sync();

    // Uses an already-fetched BeginCheckpoint response. The sync controller
    // uses this to decide between the WAL fast path and a full checkpoint
    // without issuing BeginCheckpoint twice.
    CheckpointSyncResult SyncFromBegin(const CheckpointFetchBegin& begin);

    [[nodiscard]] const CheckpointFetchOptions& options() const {
        return options_;
    }

   private:
    struct ShardResult;
    struct ShardTask;

    CheckpointSyncResult Fail(CheckpointSyncStatus status,
                              const CheckpointSyncResult& partial,
                              uint64_t attempt, std::string error);
    // The gate was halted: stop without touching the checkpoint.
    static CheckpointSyncResult Halted(CheckpointSyncResult partial);
    ShardResult FetchShard(const CheckpointFetchBegin& begin, ShardTask& task);
    // False pauses a decoded shard at a local batch boundary for a cross-shard
    // drain. Its owner resumes at next_object without pulling the pages again.
    bool MergeBatches(ShardTask& task, uint64_t attempt);

    LocalCheckpoint& checkpoint_;
    SimpleHASyncGate own_gate_;
    SimpleHASyncGate* const gate_;
    BeginFn begin_fn_;
    ChunkFn chunk_fn_;
    BaseAvailableFn base_available_fn_;
    const CheckpointFetchOptions options_;
};

}  // namespace mooncake::ha::simple_ha
