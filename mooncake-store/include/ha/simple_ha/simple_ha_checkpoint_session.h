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
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "ha/simple_ha/simple_ha_config.h"
#include "ha/simple_ha/simple_ha_types.h"

namespace mooncake::ha::simple_ha {

enum class CheckpointStatus : uint8_t {
    kOk = 0,
    // Another checkpoint session is still active. The response carries the
    // current incarnation / checkpoint_id so the standby can keep pulling WAL
    // or reuse an existing cursor.
    kBusy = 1,
    // session_id does not match the leader's WAL incarnation.
    kInvalidSession = 2,
    // checkpoint_id is unknown / expired.
    kInvalidCheckpoint = 3,
    // tenant_index / shard_index / offset is out of range.
    kInvalidCursor = 4,
    // The checkpoint session idle timeout elapsed.
    kTimeout = 5,
    // A provider callback failed.
    kError = 6,
};

inline const char* CheckpointStatusToString(CheckpointStatus status) {
    switch (status) {
        case CheckpointStatus::kOk:
            return "ok";
        case CheckpointStatus::kBusy:
            return "busy";
        case CheckpointStatus::kInvalidSession:
            return "invalid_session";
        case CheckpointStatus::kInvalidCheckpoint:
            return "invalid_checkpoint";
        case CheckpointStatus::kInvalidCursor:
            return "invalid_cursor";
        case CheckpointStatus::kTimeout:
            return "timeout";
        case CheckpointStatus::kError:
            return "error";
    }
    return "unknown";
}

struct CheckpointBeginResult {
    CheckpointStatus status{CheckpointStatus::kOk};
    std::string checkpoint_id;
    IncarnationId incarnation;
    WalSeq base_seq{0};
    // Sorted tenant names. tenant_index in CheckpointChunk indexes this list.
    std::vector<std::string> tenants;
    uint32_t shard_count{kCheckpointShardCount};
    std::vector<SegmentRecord> segments;
};

struct CheckpointChunkResult {
    CheckpointStatus status{CheckpointStatus::kOk};
    std::string checkpoint_id;
    IncarnationId incarnation;
    std::vector<uint8_t> data;
    uint64_t next_offset{0};
    uint64_t total_size{0};
    bool done{false};
};

/**
 * Leader-side checkpoint session.
 *
 * Only one session is active at a time. Chunk requests for different shards
 * run concurrently: the session mutex only guards validation and the
 * bookkeeping, and a shard is serialized outside it (design note 03,
 * checkpoint fetched concurrently).
 *
 * A request whose max_bytes covers the shard gets the whole shard and leaves
 * nothing behind. A shard larger than max_bytes is paged by offset, as an
 * older standby does with 4 MiB pages: the session keeps the last paged
 * (tenant, shard) so that its later offsets and same-cursor retries are cut
 * from it instead of serializing the shard again. Another paged shard, a
 * checkpoint timeout or Invalidate() releases it.
 *
 * Begin's provider callbacks run under the session mutex; the shard callback
 * runs without it and may run on several threads at once. The callbacks must
 * not call back into this session.
 */
class SimpleHACheckpointSession {
   public:
    using BaseFn = std::function<
        tl::expected<std::pair<IncarnationId, WalSeq>, std::string>()>;
    using TenantsFn = std::function<std::vector<std::string>()>;
    using SegmentsFn =
        std::function<tl::expected<std::vector<SegmentRecord>, std::string>()>;
    using ShardFn =
        std::function<tl::expected<std::vector<uint8_t>, std::string>(
            const std::string& tenant, uint32_t shard_index)>;

    SimpleHACheckpointSession(const SimpleHAConfig& config, BaseFn base_fn,
                              TenantsFn tenants_fn, SegmentsFn segments_fn,
                              ShardFn shard_fn);

    SimpleHACheckpointSession(const SimpleHACheckpointSession&) = delete;
    SimpleHACheckpointSession& operator=(const SimpleHACheckpointSession&) =
        delete;

    CheckpointBeginResult Begin();
    CheckpointChunkResult Chunk(const std::string& session_id,
                                const std::string& checkpoint_id,
                                uint32_t tenant_index, uint32_t shard_index,
                                uint64_t offset, uint32_t max_bytes);

    // Drops the active session and the kept shard, e.g. on resignation. A
    // Chunk serializing outside the mutex answers kInvalidCheckpoint.
    void Invalidate();

    [[nodiscard]] bool active() const;

   private:
    using Clock = std::chrono::steady_clock;
    bool ExpireIfIdleLocked(Clock::time_point now);
    void ReleaseLocked();
    // The session id / checkpoint / cursor checks of a Chunk request; kOk
    // when it may be served. Refreshes the idle clock.
    CheckpointStatus ValidateLocked(const std::string& session_id,
                                    const std::string& checkpoint_id,
                                    uint32_t tenant_index, uint32_t shard_index,
                                    Clock::time_point now);
    // Cuts a page of `shard` at `offset` into `result`.
    static void FillPage(const std::vector<uint8_t>& shard, uint64_t offset,
                         uint64_t page, CheckpointChunkResult& result);

    const std::chrono::milliseconds session_timeout_;
    BaseFn base_fn_;
    TenantsFn tenants_fn_;
    SegmentsFn segments_fn_;
    ShardFn shard_fn_;

    mutable std::mutex mutex_;
    bool active_{false};
    std::string checkpoint_id_;
    IncarnationId incarnation_;
    WalSeq base_seq_{0};
    std::vector<std::string> tenants_;
    std::vector<SegmentRecord> segments_;
    Clock::time_point last_activity_{};

    // Bumped by every Begin / release, so a Chunk serializing outside the
    // mutex can tell that its session ended meanwhile.
    uint64_t generation_{0};
    // Chunks validated but not answered yet. Idle expiry waits for them: an
    // in-flight serialization is not idleness.
    uint32_t inflight_{0};

    // The last shard served by offset pages.
    bool staged_{false};
    uint32_t staged_tenant_index_{0};
    uint32_t staged_shard_index_{0};
    std::vector<uint8_t> staged_buffer_;
};

}  // namespace mooncake::ha::simple_ha
