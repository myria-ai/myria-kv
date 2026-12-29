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

#include "ha/simple_ha/simple_ha_sync_controller.h"

#include <glog/logging.h>

#include <algorithm>
#include <string>
#include <utility>

#include "ha/simple_ha/simple_ha_metrics.h"

namespace mooncake::ha::simple_ha {
namespace {

CheckpointFetchOptions MakeFetchOptions(
    const SimpleHAConfig& config, SimpleHACheckpointServePool* pool,
    SimpleHACheckpointServePool* segment_pool) {
    CheckpointFetchOptions options;
    options.pool = pool;
    options.segment_pool = segment_pool;
    options.workers = std::max<uint32_t>(config.checkpoint_shard_worker_num, 1);
    // A whole shard per request; an older leader pages it at this size too,
    // and serializes it once.
    options.max_chunk_bytes = kCheckpointShardPageBytes;
    options.rate_bytes_per_sec =
        static_cast<uint64_t>(config.checkpoint_pull_rate_mb) * 1024 * 1024;
    return options;
}

}  // namespace

SimpleHASyncController::SimpleHASyncController(
    const SimpleHAConfig& config, LocalCheckpoint& checkpoint, BeginFn begin_fn,
    ChunkFn chunk_fn, PullFn pull_fn, BaseAvailableFn base_available_fn,
    SimpleHACheckpointServePool* worker_pool,
    SimpleHACheckpointServePool* segment_pool)
    : backoff_base_(std::max<uint32_t>(config.pull_interval_ms, 1)),
      backoff_max_(std::max(backoff_base_, std::chrono::milliseconds(10000))),
      wal_slots_(config.wal_slots),
      pull_rate_bytes_per_sec_(
          static_cast<uint64_t>(config.checkpoint_pull_rate_mb) * 1024 * 1024),
      checkpoint_(checkpoint),
      begin_fn_(std::move(begin_fn)),
      fetcher_(checkpoint, begin_fn_, std::move(chunk_fn),
               std::move(base_available_fn),
               MakeFetchOptions(config, worker_pool, segment_pool), &gate_),
      puller_(
          config, checkpoint, std::move(pull_fn),
          [this](const IncarnationId& incarnation, SimpleHAPullStatus status) {
              RequestCheckpoint(std::string("pull resync: ") +
                                    SimpleHAPullStatusToString(status) +
                                    ", leader_incarnation=" + incarnation,
                                /*force_full_sync=*/true);
          },
          &gate_),
      backoff_current_(backoff_base_) {}

SimpleHASyncController::~SimpleHASyncController() { Stop(); }

bool SimpleHASyncController::Start() {
    bool expected = false;
    if (!running_.compare_exchange_strong(expected, true)) {
        return false;
    }
    // Threads of an earlier run may still be finishing an RPC after Halt().
    puller_.Stop();
    if (worker_.joinable()) {
        worker_.join();
    }
    gate_.Reset();
    {
        std::lock_guard<std::mutex> lock(mutex_);
        checkpoint_required_ = true;
        force_full_sync_ = false;
        backoff_current_ = backoff_base_;
    }
    cached_begin_.reset();
    puller_.Start();
    worker_ = std::thread([this] { WorkerLoop(); });
    return true;
}

void SimpleHASyncController::Halt() {
    running_.store(false);
    cv_.notify_all();
    puller_.RequestStop();
    // A merge cut short stays incomplete, as when a fetch fails midway. Clear
    // live checkpoint progress gauges under the exclusive gate so no halted
    // worker can overwrite them afterwards, and a retired controller's later
    // Stop() call cannot clobber a newer controller's gauges (gate_.Halt runs
    // its callback once).
    gate_.Halt([this] {
        checkpoint_.AbortMerge();
        auto& metrics = SimpleHAMetrics::instance();
        metrics.checkpoint_inflight_shards.update(0);
        metrics.checkpoint_debt_ms.update(0);
    });
}

void SimpleHASyncController::Stop() {
    Halt();
    puller_.Stop();
    if (worker_.joinable()) {
        worker_.join();
    }
    cached_begin_.reset();
}

std::string SimpleHASyncController::last_error() const {
    std::lock_guard<std::mutex> lock(stats_mutex_);
    return last_error_;
}

bool SimpleHASyncController::FastPathEligible(
    const CheckpointFetchBegin& begin) const {
    return checkpoint_.merge_complete() &&
           !begin.incarnation.empty() &&
           checkpoint_.incarnation() == begin.incarnation &&
           checkpoint_.applied_seq() <= begin.base_seq;
}

bool SimpleHASyncController::ForceFullSync() {
    std::lock_guard<std::mutex> lock(mutex_);
    return force_full_sync_;
}

void SimpleHASyncController::ClearForceFullSync() {
    std::lock_guard<std::mutex> lock(mutex_);
    force_full_sync_ = false;
}

void SimpleHASyncController::RequestCheckpoint(std::string reason,
                                               bool force_full_sync) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        checkpoint_required_ = true;
        force_full_sync_ = force_full_sync_ || force_full_sync;
    }
    LOG(INFO) << "simple_ha: checkpoint requested: " << reason;
    cv_.notify_all();
}

void SimpleHASyncController::ResetBackoff() {
    std::lock_guard<std::mutex> lock(mutex_);
    backoff_current_ = backoff_base_;
}

void SimpleHASyncController::BackoffWait() {
    std::unique_lock<std::mutex> lock(mutex_);
    cv_.wait_for(lock, backoff_current_,
                 [this] { return !running_.load(); });
    if (!running_.load()) {
        return;
    }
    const auto doubled =
        std::chrono::milliseconds(backoff_current_.count() * 2);
    backoff_current_ = std::min(backoff_max_, doubled);
}

void SimpleHASyncController::RecordFailure(CheckpointSyncStatus status,
                                           std::string error) {
    checkpoint_failure_count_.fetch_add(1);
    SimpleHAMetrics::instance().checkpoint_sync_failures_total.inc();
    last_checkpoint_status_.store(static_cast<uint8_t>(status));
    {
        std::lock_guard<std::mutex> lock(stats_mutex_);
        last_error_ = error;
    }
    LOG(WARNING) << "simple_ha: sync failure status="
                 << CheckpointSyncStatusToString(status)
                 << ", error=" << error;
}

CheckpointSyncResult SimpleHASyncController::FullSync(
    const CheckpointFetchBegin& begin) {
    WarnIfRingAtRisk(begin);
    return fetcher_.SyncFromBegin(begin);
}

void SimpleHASyncController::WarnIfRingAtRisk(
    const CheckpointFetchBegin& begin) {
    const auto now = std::chrono::steady_clock::now();
    const bool comparable = !previous_base_incarnation_.empty() &&
                            previous_base_incarnation_ == begin.incarnation &&
                            begin.base_seq > previous_base_seq_ &&
                            now > previous_base_time_;
    const double write_rate =
        comparable
            ? static_cast<double>(begin.base_seq - previous_base_seq_) /
                  std::chrono::duration<double>(now - previous_base_time_)
                      .count()
            : 0.0;
    previous_base_incarnation_ = begin.incarnation;
    previous_base_seq_ = begin.base_seq;
    previous_base_time_ = now;

    auto& metrics = SimpleHAMetrics::instance();
    const double last_duration_s =
        static_cast<double>(metrics.checkpoint_last_duration_ms.value()) /
        1000.0;
    const double last_bytes =
        static_cast<double>(metrics.checkpoint_last_bytes.value());
    double estimated_s = last_duration_s;
    if (pull_rate_bytes_per_sec_ != 0) {
        estimated_s = std::max(
            estimated_s,
            last_bytes / static_cast<double>(pull_rate_bytes_per_sec_));
    }
    if (write_rate <= 0.0 || estimated_s <= 0.0 || wal_slots_ == 0) {
        return;
    }
    const double ring_covers_s = static_cast<double>(wal_slots_) / write_rate;
    if (estimated_s <= 0.8 * ring_covers_s) {
        return;
    }
    metrics.checkpoint_ring_risk_total.inc();
    LOG(WARNING) << "simple_ha: checkpoint may outrun the WAL ring: estimated "
                 << estimated_s << "s at "
                 << (pull_rate_bytes_per_sec_ == 0
                         ? std::string("unlimited")
                         : std::to_string(pull_rate_bytes_per_sec_ /
                                          (1024 * 1024)))
                 << " MiB/s, ring covers " << ring_covers_s << "s at "
                 << static_cast<uint64_t>(write_rate)
                 << " entries/s; raise simple_ha_checkpoint_pull_rate_mb or "
                    "simple_ha_checkpoint_shard_worker_num, or simple_ha_wal_"
                    "slots";
}

void SimpleHASyncController::WorkerLoop() {
    while (running_.load()) {
        {
            std::unique_lock<std::mutex> lock(mutex_);
            cv_.wait(lock, [this] {
                return !running_.load() || checkpoint_required_;
            });
            if (!running_.load()) {
                break;
            }
            checkpoint_required_ = false;
        }

        const bool force_full_sync = ForceFullSync();

        // A checkpoint session we already own is reused for retries and for a
        // gap-triggered full sync; issuing BeginCheckpoint again would return
        // busy because this session is still active.
        if (cached_begin_ &&
            (force_full_sync || !checkpoint_.merge_complete())) {
            puller_.ClearSession();
            auto sync = FullSync(*cached_begin_);
            if (!running_.load()) {
                // Halted while the sync was in flight.
                break;
            }
            last_checkpoint_status_.store(
                static_cast<uint8_t>(sync.status));
            if (sync.status == CheckpointSyncStatus::kOk) {
                checkpoint_sync_count_.fetch_add(1);
                SimpleHAMetrics::instance().checkpoint_syncs_total.inc();
                cached_begin_.reset();
                ClearForceFullSync();
                {
                    std::lock_guard<std::mutex> lock(stats_mutex_);
                    last_error_.clear();
                }
                puller_.SetSession(sync.incarnation);
                ResetBackoff();
                continue;
            }
            if (sync.status == CheckpointSyncStatus::kResync) {
                cached_begin_.reset();
            }
            if (sync.status == CheckpointSyncStatus::kBusy) {
                last_checkpoint_status_.store(
                    static_cast<uint8_t>(CheckpointSyncStatus::kBusy));
            } else {
                RecordFailure(sync.status, sync.error);
            }
            BackoffWait();
            RequestCheckpoint("cached checkpoint retry", force_full_sync);
            continue;
        }

        auto begin = begin_fn_();
        if (!running_.load()) {
            break;
        }
        if (!begin) {
            RecordFailure(CheckpointSyncStatus::kRetry, begin.error());
            BackoffWait();
            RequestCheckpoint("BeginCheckpoint transport failure",
                              force_full_sync);
            continue;
        }

        if (begin->status == CheckpointStatus::kBusy) {
            if (!force_full_sync && FastPathEligible(*begin)) {
                puller_.SetSession(begin->incarnation);
                ResetBackoff();
                continue;
            }
            last_checkpoint_status_.store(
                static_cast<uint8_t>(CheckpointSyncStatus::kBusy));
            BackoffWait();
            RequestCheckpoint("checkpoint session busy", force_full_sync);
            continue;
        }
        if (begin->status != CheckpointStatus::kOk) {
            RecordFailure(CheckpointSyncStatus::kRetry,
                          std::string("BeginCheckpoint status=") +
                              CheckpointStatusToString(begin->status));
            BackoffWait();
            RequestCheckpoint("BeginCheckpoint failed", force_full_sync);
            continue;
        }

        cached_begin_ = *begin;
        if (!force_full_sync && FastPathEligible(*begin)) {
            puller_.SetSession(begin->incarnation);
            ResetBackoff();
            continue;
        }

        // A full merge must not race with WAL replay from another session.
        puller_.ClearSession();
        auto sync = FullSync(*begin);
        if (!running_.load()) {
            break;
        }
        last_checkpoint_status_.store(static_cast<uint8_t>(sync.status));
        if (sync.status == CheckpointSyncStatus::kOk) {
            checkpoint_sync_count_.fetch_add(1);
            SimpleHAMetrics::instance().checkpoint_syncs_total.inc();
            cached_begin_.reset();
            ClearForceFullSync();
            {
                std::lock_guard<std::mutex> lock(stats_mutex_);
                last_error_.clear();
            }
            puller_.SetSession(sync.incarnation);
            ResetBackoff();
            continue;
        }

        if (sync.status == CheckpointSyncStatus::kResync) {
            cached_begin_.reset();
        }
        if (sync.status == CheckpointSyncStatus::kBusy) {
            last_checkpoint_status_.store(
                static_cast<uint8_t>(CheckpointSyncStatus::kBusy));
        } else {
            RecordFailure(sync.status, sync.error);
        }
        BackoffWait();
        RequestCheckpoint("checkpoint merge failed", force_full_sync);
    }
}

}  // namespace mooncake::ha::simple_ha
