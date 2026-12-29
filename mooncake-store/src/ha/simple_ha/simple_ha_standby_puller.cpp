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

#include "ha/simple_ha/simple_ha_standby_puller.h"

#include <glog/logging.h>

#include <algorithm>
#include <exception>
#include <utility>

#include "ha/simple_ha/simple_ha_metrics.h"

namespace mooncake::ha::simple_ha {
namespace {

// The config's defaults name the ring's constants.
static_assert(kDefaultPullMaxEntries == kMaxPullWalBatchEntries);
static_assert(kMaxPullMaxEntries == kPullWalBatchEntriesLimit);

std::chrono::milliseconds PullInterval(const SimpleHAConfig& config) {
    const uint32_t interval = std::max<uint32_t>(config.pull_interval_ms, 1);
    return std::chrono::milliseconds(interval);
}

}  // namespace

SimpleHAStandbyPuller::SimpleHAStandbyPuller(const SimpleHAConfig& config,
                                             LocalCheckpoint& checkpoint,
                                             PullFn pull_fn, ResyncFn on_resync,
                                             SimpleHASyncGate* gate)
    : pull_interval_(PullInterval(config)),
      pull_max_entries_(
          std::clamp<size_t>(config.pull_max_entries, 1, kMaxPullMaxEntries)),
      checkpoint_(checkpoint),
      gate_(gate != nullptr ? gate : &own_gate_),
      pull_fn_(std::move(pull_fn)),
      on_resync_(std::move(on_resync)) {}

SimpleHAStandbyPuller::~SimpleHAStandbyPuller() { Stop(); }

void SimpleHAStandbyPuller::PublishLag(WalSeq leader_last_seq) {
    const WalSeq applied = checkpoint_.applied_seq();
    SimpleHAMetrics::instance().replication_lag_entries.update(
        leader_last_seq > applied
            ? static_cast<int64_t>(leader_last_seq - applied)
            : 0);
}

bool SimpleHAStandbyPuller::Start() {
    bool expected = false;
    if (!running_.compare_exchange_strong(expected, true)) {
        return false;
    }
    {
        std::lock_guard<std::mutex> lock(mutex_);
        // A batch a stopped run left pulls again from applied + 1.
        NewGenerationLocked();
    }
    pull_thread_ = std::thread([this] { PullLoop(); });
    apply_thread_ = std::thread([this] { ApplyLoop(); });
    return true;
}

void SimpleHAStandbyPuller::RequestStop() {
    {
        // Under the mutex, so a thread about to wait cannot miss it.
        std::lock_guard<std::mutex> lock(mutex_);
        running_.store(false);
    }
    pull_cv_.notify_all();
    apply_cv_.notify_all();
}

void SimpleHAStandbyPuller::Stop() {
    RequestStop();
    if (pull_thread_.joinable()) {
        pull_thread_.join();
    }
    if (apply_thread_.joinable()) {
        apply_thread_.join();
    }
}

void SimpleHAStandbyPuller::SetSession(IncarnationId session_id) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        session_ = std::move(session_id);
        NewGenerationLocked();
    }
    pull_cv_.notify_all();
}

void SimpleHAStandbyPuller::ClearSession() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        session_.clear();
        NewGenerationLocked();
    }
    pull_cv_.notify_all();
}

void SimpleHAStandbyPuller::NewGenerationLocked() {
    ++generation_;
    slot_.reset();
    wake_ = true;
}

void SimpleHAStandbyPuller::WaitForNextPull() {
    std::unique_lock<std::mutex> lock(mutex_);
    pull_cv_.wait_for(lock, pull_interval_,
                      [this] { return !running_.load() || wake_; });
    wake_ = false;
}

void SimpleHAStandbyPuller::PullLoop() {
    // The cursor: where the next pull starts, in generation `cursor_of`.
    std::optional<uint64_t> cursor_of;
    WalSeq from_seq = 0;
    while (running_.load()) {
        IncarnationId session;
        uint64_t generation = 0;
        {
            // Pull only into a free slot: one batch is applied, one waits.
            std::unique_lock<std::mutex> lock(mutex_);
            pull_cv_.wait(lock, [this] { return !running_.load() || !slot_; });
            if (!running_.load()) {
                break;
            }
            session = session_;
            generation = generation_;
        }
        if (session.empty()) {
            WaitForNextPull();
            continue;
        }
        if (cursor_of != generation) {
            // Read under the gate, so no apply of an older generation is in
            // flight: one that enters the gate later sees the new generation
            // and skips its batch.
            auto write = gate_->Enter();
            if (!write.owns_lock()) {
                break;
            }
            from_seq = checkpoint_.applied_seq() + 1;
            cursor_of = generation;
        }

        // Pull again at once after entries, or after a caught-up answer the
        // leader held for the pull interval (long polling, design note 03);
        // otherwise wait one interval: no session, a failed pull, a resync,
        // or a caught-up answer that came back early (a leader that does not
        // hold pulls), so a standby never spins.
        bool pull_again = false;
        bool resync = false;
        try {
            const auto pull_start = std::chrono::steady_clock::now();
            auto pulled = pull_fn_(session, from_seq, pull_max_entries_);
            if (!running_.load()) {
                // Stopped while the pull was in flight.
                break;
            }
            auto& metrics = SimpleHAMetrics::instance();
            // A caught-up answer the leader held is idle time, not pulling.
            if (pulled.has_value() &&
                pulled->status == SimpleHAPullStatus::kOk) {
                metrics.wal_pull_us_total.inc(
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        std::chrono::steady_clock::now() - pull_start)
                        .count());
            }
            if (!pulled.has_value()) {
                metrics.pull_errors_total.inc();
                // Logged once per failure streak; the counter has every
                // failure.
                if (consecutive_pull_failures_++ == 0) {
                    LOG(WARNING) << "simple_ha: WAL pull failed, retrying "
                                    "every pull interval: "
                                 << pulled.error();
                }
            } else {
                if (consecutive_pull_failures_ != 0) {
                    LOG(INFO) << "simple_ha: WAL pull recovered after "
                              << consecutive_pull_failures_ << " failures";
                    consecutive_pull_failures_ = 0;
                }
                WalSeq next_from = from_seq;
                switch (pulled->status) {
                    case SimpleHAPullStatus::kOk:
                        if (!pulled->entries.empty()) {
                            next_from = pulled->entries.back().seq + 1;
                        }
                        pull_again = true;
                        break;
                    case SimpleHAPullStatus::kCaughtUp:
                        pull_again =
                            std::chrono::steady_clock::now() - pull_start >=
                            pull_interval_ / 2;
                        break;
                    case SimpleHAPullStatus::kGap:
                    case SimpleHAPullStatus::kInvalidSequence:
                    case SimpleHAPullStatus::kCorruptSlot:
                    case SimpleHAPullStatus::kSessionMismatch:
                        resync = true;
                        break;
                }
                bool handed_over = false;
                {
                    std::lock_guard<std::mutex> lock(mutex_);
                    // Only this thread fills the slot, so it is still free;
                    // a new generation (session change, resync) drops the
                    // answer, and the cursor restarts.
                    if (running_.load() && generation_ == generation) {
                        slot_ = Pulled{generation, std::move(*pulled)};
                        from_seq = next_from;
                        handed_over = true;
                    }
                }
                if (handed_over) {
                    apply_cv_.notify_one();
                }
            }
        } catch (const std::exception& e) {
            LOG(ERROR) << "Simple HA standby pull failed: " << e.what();
        } catch (...) {
            LOG(ERROR) << "Simple HA standby pull failed: unknown error";
        }

        if (resync) {
            // The resync is on its way to the apply thread, which ends this
            // generation; pull nothing more in it.
            std::unique_lock<std::mutex> lock(mutex_);
            pull_cv_.wait(lock, [this, generation] {
                return !running_.load() || generation_ != generation;
            });
            continue;
        }
        if (!pull_again) {
            WaitForNextPull();
        }
    }
}

void SimpleHAStandbyPuller::ApplyLoop() {
    while (true) {
        Pulled pulled;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            apply_cv_.wait(lock, [this] { return !running_.load() || slot_; });
            if (!running_.load()) {
                break;
            }
            pulled = std::move(*slot_);
            slot_.reset();
        }
        // The slot is free: the next pull overlaps this apply.
        pull_cv_.notify_all();
        try {
            if (!Apply(std::move(pulled))) {
                // Halted: neither thread touches the checkpoint again.
                RequestStop();
                break;
            }
        } catch (const std::exception& e) {
            LOG(ERROR) << "Simple HA standby apply failed: " << e.what();
            SimpleHAMetrics::instance().wal_apply_failures_total.inc();
            // Pull the batch again from applied + 1, as after a failed pull.
            std::lock_guard<std::mutex> lock(mutex_);
            NewGenerationLocked();
        } catch (...) {
            LOG(ERROR) << "Simple HA standby apply failed: unknown error";
            SimpleHAMetrics::instance().wal_apply_failures_total.inc();
            std::lock_guard<std::mutex> lock(mutex_);
            NewGenerationLocked();
        }
        pull_cv_.notify_all();
    }
}

bool SimpleHAStandbyPuller::Apply(Pulled pulled) {
    auto& metrics = SimpleHAMetrics::instance();
    auto& batch = pulled.batch;
    SimpleHAPullStatus resync_status = SimpleHAPullStatus::kOk;
    {
        auto write = gate_->Enter();
        if (!write.owns_lock()) {
            // Halted: the batch must not reach the checkpoint.
            return false;
        }
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (pulled.generation != generation_) {
                // Pulled before a session change or a resync.
                return true;
            }
        }
        switch (batch.status) {
            case SimpleHAPullStatus::kOk: {
                const size_t entry_count = batch.entries.size();
                StageTimer apply_timer;
                auto applied =
                    ApplyWalBatch(checkpoint_, std::move(batch.entries));
                apply_timer.AddTo(metrics.wal_apply_us_total);
                if (!applied.success) {
                    resync_status = SimpleHAPullStatus::kCorruptSlot;
                } else {
                    metrics.wal_replay_batches_total.inc();
                    metrics.wal_replay_entries_total.inc(
                        static_cast<int64_t>(entry_count));
                    checkpoint_.NoteWalProgress(batch.last_seq);
                    PublishLag(batch.last_seq);
                }
                break;
            }
            case SimpleHAPullStatus::kCaughtUp:
                checkpoint_.NoteWalProgress(batch.last_seq);
                PublishLag(batch.last_seq);
                break;
            case SimpleHAPullStatus::kGap:
            case SimpleHAPullStatus::kInvalidSequence:
            case SimpleHAPullStatus::kCorruptSlot:
            case SimpleHAPullStatus::kSessionMismatch:
                resync_status = batch.status;
                break;
        }
    }
    if (resync_status == SimpleHAPullStatus::kOk) {
        return true;
    }
    {
        // Drop the stale session before notifying; the callback installs the
        // new incarnation after re-BeginCheckpoint. A session the caller set
        // meanwhile is newer than this answer and stays.
        std::lock_guard<std::mutex> lock(mutex_);
        if (pulled.generation != generation_) {
            return true;
        }
        session_.clear();
        NewGenerationLocked();
    }
    pull_cv_.notify_all();
    metrics.resyncs_total.inc();
    if (resync_status == SimpleHAPullStatus::kGap) {
        metrics.ring_overruns_total.inc();
    } else if (resync_status == SimpleHAPullStatus::kSessionMismatch) {
        metrics.session_invalidations_total.inc();
    }
    if (on_resync_) {
        on_resync_(batch.incarnation, resync_status);
    }
    return true;
}

}  // namespace mooncake::ha::simple_ha
