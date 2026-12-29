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

#include "ha/simple_ha/simple_ha_checkpoint_session.h"

#include <glog/logging.h>

#include <algorithm>
#include <chrono>
#include <utility>

#include "ha/simple_ha/simple_ha_metrics.h"

namespace mooncake::ha::simple_ha {

SimpleHACheckpointSession::SimpleHACheckpointSession(
    const SimpleHAConfig& config, BaseFn base_fn, TenantsFn tenants_fn,
    SegmentsFn segments_fn, ShardFn shard_fn)
    : session_timeout_(std::chrono::milliseconds(
          std::max<uint32_t>(config.checkpoint_session_timeout_ms, 1))),
      base_fn_(std::move(base_fn)),
      tenants_fn_(std::move(tenants_fn)),
      segments_fn_(std::move(segments_fn)),
      shard_fn_(std::move(shard_fn)) {}

bool SimpleHACheckpointSession::ExpireIfIdleLocked(
    Clock::time_point now) {
    // A shard being serialized for the peer keeps the session alive.
    if (!active_ || inflight_ != 0 || now - last_activity_ < session_timeout_) {
        return false;
    }
    LOG(INFO) << "simple_ha: checkpoint session expired"
              << ", checkpoint_id=" << checkpoint_id_
              << ", incarnation=" << incarnation_;
    ReleaseLocked();
    return true;
}

void SimpleHACheckpointSession::ReleaseLocked() {
    // Chunks of the ended session see the new generation and do not count
    // against the next one.
    ++generation_;
    inflight_ = 0;
    active_ = false;
    checkpoint_id_.clear();
    incarnation_.clear();
    base_seq_ = 0;
    tenants_.clear();
    segments_.clear();
    staged_ = false;
    staged_tenant_index_ = 0;
    staged_shard_index_ = 0;
    staged_buffer_.clear();
    staged_buffer_.shrink_to_fit();
}

CheckpointBeginResult SimpleHACheckpointSession::Begin() {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto now = Clock::now();
    ExpireIfIdleLocked(now);

    CheckpointBeginResult result;
    if (active_) {
        // With two nodes every BeginCheckpoint comes from the peer's current
        // sync controller, which no longer uses the active session (it pages
        // a session it holds without beginning another). The active session
        // belongs to a completed or failed sync, or to the peer's previous
        // process, so it is replaced: answering busy until the idle timeout
        // would leave the standby unsynced for up to the timeout.
        LOG(WARNING)
            << "simple_ha: checkpoint session replaced by a new "
               "BeginCheckpoint before it expired; the standby restarted or "
               "began a new sync"
            << ", old_checkpoint_id=" << checkpoint_id_
            << ", incarnation=" << incarnation_ << ", base_seq=" << base_seq_
            << ", idle_ms="
            << std::chrono::duration_cast<std::chrono::milliseconds>(
                   now - last_activity_)
                   .count()
            << ", last_tenant_index=" << staged_tenant_index_
            << ", last_shard_index=" << staged_shard_index_
            << ", tenants=" << tenants_.size();
        SimpleHAMetrics::instance().checkpoint_sessions_replaced_total.inc();
        ReleaseLocked();
    }

    auto base = base_fn_();
    if (!base) {
        LOG(ERROR) << "simple_ha: BeginCheckpoint base snapshot failed: "
                   << base.error();
        result.status = CheckpointStatus::kError;
        return result;
    }
    auto segments = segments_fn_();
    if (!segments) {
        LOG(ERROR) << "simple_ha: BeginCheckpoint segment snapshot failed: "
                   << segments.error();
        result.status = CheckpointStatus::kError;
        return result;
    }

    active_ = true;
    ++generation_;
    inflight_ = 0;
    checkpoint_id_ = UuidToString(generate_uuid());
    incarnation_ = std::move(base->first);
    base_seq_ = base->second;
    tenants_ = tenants_fn_();
    std::sort(tenants_.begin(), tenants_.end());
    segments_ = std::move(*segments);
    staged_ = false;
    staged_buffer_.clear();
    last_activity_ = now;

    result.status = CheckpointStatus::kOk;
    result.checkpoint_id = checkpoint_id_;
    result.incarnation = incarnation_;
    result.base_seq = base_seq_;
    result.tenants = tenants_;
    result.shard_count = kCheckpointShardCount;
    result.segments = segments_;
    return result;
}

CheckpointStatus SimpleHACheckpointSession::ValidateLocked(
    const std::string& session_id, const std::string& checkpoint_id,
    uint32_t tenant_index, uint32_t shard_index, Clock::time_point now) {
    if (ExpireIfIdleLocked(now)) {
        return CheckpointStatus::kTimeout;
    }
    if (!active_) {
        return CheckpointStatus::kInvalidCheckpoint;
    }
    if (session_id != incarnation_) {
        return CheckpointStatus::kInvalidSession;
    }
    if (checkpoint_id != checkpoint_id_) {
        return CheckpointStatus::kInvalidCheckpoint;
    }
    if (tenant_index >= tenants_.size() ||
        shard_index >= kCheckpointShardCount) {
        return CheckpointStatus::kInvalidCursor;
    }
    last_activity_ = now;
    return CheckpointStatus::kOk;
}

void SimpleHACheckpointSession::FillPage(const std::vector<uint8_t>& shard,
                                         uint64_t offset, uint64_t page,
                                         CheckpointChunkResult& result) {
    result.total_size = shard.size();
    if (offset > result.total_size) {
        result.status = CheckpointStatus::kInvalidCursor;
        return;
    }
    const uint64_t length = std::min(page, result.total_size - offset);
    result.data.assign(shard.begin() + static_cast<size_t>(offset),
                       shard.begin() + static_cast<size_t>(offset + length));
    result.next_offset = offset + length;
    result.done = result.next_offset == result.total_size;
    result.status = CheckpointStatus::kOk;
}

CheckpointChunkResult SimpleHACheckpointSession::Chunk(
    const std::string& session_id, const std::string& checkpoint_id,
    uint32_t tenant_index, uint32_t shard_index, uint64_t offset,
    uint32_t max_bytes) {
    const uint64_t page = max_bytes == 0 ? kCheckpointChunkBytes
                                         : static_cast<uint64_t>(max_bytes);
    CheckpointChunkResult result;
    result.checkpoint_id = checkpoint_id;
    std::string tenant;
    uint64_t generation = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto now = Clock::now();
        result.status = ValidateLocked(session_id, checkpoint_id, tenant_index,
                                       shard_index, now);
        if (active_) {
            result.incarnation = incarnation_;
        }
        if (result.status != CheckpointStatus::kOk) {
            return result;
        }
        // A later page of the paged shard, or a retry of one.
        if (staged_ && staged_tenant_index_ == tenant_index &&
            staged_shard_index_ == shard_index) {
            FillPage(staged_buffer_, offset, page, result);
            return result;
        }
        tenant = tenants_[tenant_index];
        generation = generation_;
        ++inflight_;
    }

    // Serialize without the session mutex: chunks of other shards proceed
    // meanwhile, and Invalidate() does not wait for this one.
    auto serialized = shard_fn_(tenant, shard_index);

    std::lock_guard<std::mutex> lock(mutex_);
    if (generation == generation_) {
        --inflight_;
        last_activity_ = Clock::now();
    }
    if (!serialized) {
        LOG(ERROR) << "simple_ha: checkpoint shard serialization failed: "
                   << serialized.error();
        result.status = CheckpointStatus::kError;
        return result;
    }
    if (generation != generation_) {
        // The session ended (resignation, replacement, timeout) while the
        // shard was serialized: its records may postdate a drain.
        result.status = CheckpointStatus::kInvalidCheckpoint;
        return result;
    }
    FillPage(*serialized, offset, page, result);
    if (result.status == CheckpointStatus::kOk && !result.done) {
        // Paged: keep the shard for its later offsets.
        staged_ = true;
        staged_tenant_index_ = tenant_index;
        staged_shard_index_ = shard_index;
        staged_buffer_ = std::move(*serialized);
    }
    return result;
}

void SimpleHACheckpointSession::Invalidate() {
    std::lock_guard<std::mutex> lock(mutex_);
    ReleaseLocked();
}

bool SimpleHACheckpointSession::active() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return active_;
}

}  // namespace mooncake::ha::simple_ha
