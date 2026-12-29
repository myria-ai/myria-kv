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

#include "ha/simple_ha/simple_ha_checkpoint_fetcher.h"

#include <glog/logging.h>

#include <algorithm>
#include <condition_variable>
#include <iterator>
#include <functional>
#include <exception>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <utility>

#include "ha/simple_ha/simple_ha_checkpoint_serve_pool.h"
#include "ha/simple_ha/simple_ha_metrics.h"
#include "ha/simple_ha/simple_ha_wal_codec.h"

namespace mooncake::ha::simple_ha {

// The outcome of one shard: merged, or why it was not.
struct SimpleHACheckpointFetcher::ShardResult {
    std::optional<CheckpointSyncStatus> failure;
    std::string error;
    bool halted{false};
    size_t objects{0};
};

struct SimpleHACheckpointFetcher::ShardTask {
    uint32_t tenant_index{0};
    uint32_t shard{0};
    bool running{false};
    bool decoded{false};
    std::vector<ObjectRecord> records;
    size_t next_object{0};
    uint64_t bytes{0};
    ShardResult result;
};

namespace {

using Clock = std::chrono::steady_clock;

// The longest the dispatcher sleeps without looking at the sync gate: a halt
// (the node stops following this leader) must not wait for a pull debt or a
// base check to come due.
constexpr std::chrono::milliseconds kDispatcherHaltPoll{50};

// Pull bandwidth debt, "consume first, repay afterwards" (design note 03): a
// shard may be handed out while no debt is outstanding, and the bytes it
// brought back push the debt out by bytes / rate. A shard is never held back
// for being larger than some time slice's worth of bandwidth.
class PullCredit {
   public:
    explicit PullCredit(uint64_t rate_bytes_per_sec)
        : rate_(rate_bytes_per_sec) {}

    [[nodiscard]] bool Clear(Clock::time_point now) const {
        return rate_ == 0 || now >= debt_until_;
    }
    [[nodiscard]] Clock::time_point debt_until() const { return debt_until_; }

    void Repay(uint64_t bytes, Clock::time_point now) {
        if (rate_ == 0) {
            return;
        }
        const auto debt = std::chrono::duration_cast<Clock::duration>(
            std::chrono::duration<double>(static_cast<double>(bytes) /
                                          static_cast<double>(rate_)));
        debt_until_ = std::max(now, debt_until_) + debt;
    }

   private:
    const uint64_t rate_;
    Clock::time_point debt_until_{};
};

// Bound the work admitted under one shared gate. A record is always
// published as a unit even if its descriptors alone exceed a batch budget.
constexpr size_t kBatchObjects = 256;
constexpr size_t kBatchReplicas = 1024;
constexpr size_t kBatchBytes = 1 << 20;

size_t DescriptorBytes(const ObjectRecord& record) {
    size_t bytes = sizeof(record) + record.key.size() + record.group_id.size() +
                   record.tenant_id.value().size() +
                   record.replicas.size() * sizeof(Replica::Descriptor);
    for (const auto& replica : record.replicas) {
        bytes += std::visit(
            [](const auto& descriptor) -> size_t {
                if constexpr (requires { descriptor.buffer_descriptor; }) {
                    const auto& buffer = descriptor.buffer_descriptor;
                    return buffer.protocol_.size() +
                           buffer.transport_endpoint_.size();
                } else if constexpr (requires { descriptor.file_path; }) {
                    return descriptor.file_path.size();
                } else {
                    return descriptor.transport_endpoint.size();
                }
            },
            replica.descriptor_variant);
    }
    return bytes;
}

size_t BatchEnd(const std::vector<ObjectRecord>& records, size_t first) {
    size_t replicas = 0;
    size_t bytes = 0;
    size_t end = first;
    while (end < records.size() && end - first < kBatchObjects) {
        const auto& record = records[end];
        const auto weight = DescriptorBytes(record);
        if (end != first &&
            (replicas + record.replicas.size() > kBatchReplicas ||
             bytes + weight > kBatchBytes)) {
            break;
        }
        replicas += record.replicas.size();
        bytes += weight;
        ++end;
    }
    return end;
}

ParallelRunner ShardRunner(
    SimpleHACheckpointServePool::Reservation& reservation,
    size_t worker_count) {
    return
        [&reservation, worker_count](std::vector<std::function<void()>> tasks) {
            std::vector<SimpleHACheckpointServePool::Task> owners(worker_count);
            for (size_t i = 0; i < std::min(worker_count, tasks.size()); ++i) {
                owners[i] = [&, i] {
                    for (size_t shard = i; shard < tasks.size();
                         shard += worker_count) {
                        if (tasks[shard]) tasks[shard]();
                    }
                };
            }
            reservation.RunOnOwners(std::move(owners));
        };
}

}  // namespace

SimpleHACheckpointFetcher::SimpleHACheckpointFetcher(
    LocalCheckpoint& checkpoint, BeginFn begin_fn, ChunkFn chunk_fn,
    BaseAvailableFn base_available_fn, uint32_t max_chunk_bytes,
    SimpleHASyncGate* gate)
    : SimpleHACheckpointFetcher(
          checkpoint, std::move(begin_fn), std::move(chunk_fn),
          std::move(base_available_fn),
          CheckpointFetchOptions{
              .workers = 1,
              .max_chunk_bytes = max_chunk_bytes,
              .rate_bytes_per_sec = 0,
              .base_check_interval = std::chrono::milliseconds(0)},
          gate) {}

SimpleHACheckpointFetcher::SimpleHACheckpointFetcher(
    LocalCheckpoint& checkpoint, BeginFn begin_fn, ChunkFn chunk_fn,
    BaseAvailableFn base_available_fn, CheckpointFetchOptions options,
    SimpleHASyncGate* gate)
    : checkpoint_(checkpoint),
      gate_(gate != nullptr ? gate : &own_gate_),
      begin_fn_(std::move(begin_fn)),
      chunk_fn_(std::move(chunk_fn)),
      base_available_fn_(std::move(base_available_fn)),
      options_([&options] {
          options.workers = std::max<uint32_t>(options.workers, 1);
          if (options.max_chunk_bytes == 0) {
              options.max_chunk_bytes = kCheckpointChunkBytes;
          }
          return options;
      }()) {
    if (!base_available_fn_) {
        base_available_fn_ = [](WalSeq) -> tl::expected<bool, std::string> {
            return true;
        };
    }
}

CheckpointSyncResult SimpleHACheckpointFetcher::Fail(
    CheckpointSyncStatus status, const CheckpointSyncResult& partial,
    uint64_t attempt, std::string error) {
    {
        // A halt has already aborted the merge.
        auto write = gate_->Enter();
        if (attempt != 0 && write.owns_lock()) {
            checkpoint_.AbortMerge(attempt);
        }
    }
    CheckpointSyncResult result = partial;
    result.status = status;
    result.error = std::move(error);
    LOG(WARNING) << "simple_ha: checkpoint sync failed, status="
                 << CheckpointSyncStatusToString(status)
                 << ", error=" << result.error
                 << ", incarnation=" << result.incarnation
                 << ", base_seq=" << result.base_seq;
    return result;
}

CheckpointSyncResult SimpleHACheckpointFetcher::Halted(
    CheckpointSyncResult partial) {
    partial.status = CheckpointSyncStatus::kRetry;
    partial.error = "sync halted";
    return partial;
}

CheckpointSyncResult SimpleHACheckpointFetcher::Sync() {
    auto begin = begin_fn_();
    if (!begin) {
        CheckpointSyncResult result;
        result.status = CheckpointSyncStatus::kRetry;
        result.error = begin.error();
        return result;
    }
    return SyncFromBegin(*begin);
}

SimpleHACheckpointFetcher::ShardResult SimpleHACheckpointFetcher::FetchShard(
    const CheckpointFetchBegin& begin, ShardTask& task) {
    ShardResult shard_result;
    const auto fail = [&shard_result](CheckpointSyncStatus status,
                                      std::string error) {
        shard_result.failure = status;
        shard_result.error = std::move(error);
        return shard_result;
    };
    auto& metrics = SimpleHAMetrics::instance();
    std::vector<uint8_t> buffer;
    uint64_t offset = 0;
    while (true) {
        if (gate_->halted()) {
            shard_result.halted = true;
            return shard_result;
        }
        StageTimer fetch_timer;
        auto chunk =
            chunk_fn_(begin.incarnation, begin.checkpoint_id, task.tenant_index,
                      task.shard, offset, options_.max_chunk_bytes);
        fetch_timer.AddTo(metrics.checkpoint_fetch_us_total);
        if (!chunk) {
            return fail(CheckpointSyncStatus::kRetry, chunk.error());
        }
        switch (chunk->status) {
            case CheckpointStatus::kOk:
                break;
            case CheckpointStatus::kInvalidSession:
            case CheckpointStatus::kTimeout:
            case CheckpointStatus::kInvalidCheckpoint:
                SimpleHAMetrics::instance().session_invalidations_total.inc();
                return fail(CheckpointSyncStatus::kResync,
                            "checkpoint session expired");
            case CheckpointStatus::kBusy:
            case CheckpointStatus::kInvalidCursor:
            case CheckpointStatus::kError:
                return fail(CheckpointSyncStatus::kRetry,
                            "CheckpointChunk failed");
        }

        task.bytes += chunk->data.size();
        if (buffer.empty() && chunk->done && offset == 0) {
            // The whole shard in one page: no copy.
            buffer = std::move(chunk->data);
            if (chunk->next_offset != buffer.size()) {
                return fail(CheckpointSyncStatus::kRetry,
                            "checkpoint chunk offset mismatch");
            }
            break;
        }
        buffer.insert(buffer.end(), chunk->data.begin(), chunk->data.end());
        if (chunk->done) {
            if (chunk->next_offset != buffer.size()) {
                return fail(CheckpointSyncStatus::kRetry,
                            "checkpoint chunk offset mismatch");
            }
            break;
        }
        if (chunk->next_offset <= offset) {
            return fail(CheckpointSyncStatus::kRetry,
                        "checkpoint chunk made no progress");
        }
        offset = chunk->next_offset;
    }

    if (gate_->halted()) {
        shard_result.halted = true;
        return shard_result;
    }
    if (buffer.empty()) {
        return shard_result;
    }
    StageTimer decode_timer;
    auto records = DecodeObjectRecords(buffer);
    decode_timer.AddTo(metrics.checkpoint_decode_us_total);
    if (!records) {
        return fail(CheckpointSyncStatus::kRetry, records.error());
    }
    const std::string& tenant = begin.tenants[task.tenant_index];
    for (const auto& record : *records) {
        if (record.tenant_id.value() != tenant) {
            return fail(CheckpointSyncStatus::kRetry,
                        "checkpoint object tenant mismatch");
        }
    }
    shard_result.objects = records->size();
    task.records = std::move(*records);
    return shard_result;
}

bool SimpleHACheckpointFetcher::MergeBatches(ShardTask& task,
                                             uint64_t attempt) {
    while (!task.result.halted && !task.result.failure) {
        auto write = gate_->EnterShared();
        if (!write.owns_lock()) {
            task.result.halted = true;
            break;
        }
        if (options_.segment_pool &&
            checkpoint_.HasDeferredCheckpointRecords()) {
            return false;
        }
        if (task.next_object == task.result.objects) {
            break;
        }
        const size_t end = BatchEnd(task.records, task.next_object);
        std::vector<ObjectRecord> batch;
        if (task.next_object == 0 && end == task.result.objects) {
            batch = std::move(task.records);
        } else {
            batch.assign(std::make_move_iterator(task.records.begin() +
                                                 task.next_object),
                         std::make_move_iterator(task.records.begin() + end));
        }
        StageTimer merge_timer;
        const bool merged = checkpoint_.MergeShard(
            task.shard, std::move(batch), attempt, options_.segment_pool);
        merge_timer.AddTo(
            SimpleHAMetrics::instance().checkpoint_merge_us_total);
        if (!merged) {
            task.result.failure = CheckpointSyncStatus::kRetry;
            task.result.error = "failed to merge checkpoint object";
            break;
        }
        task.next_object = end;
    }
    return true;
}

CheckpointSyncResult SimpleHACheckpointFetcher::SyncFromBegin(
    const CheckpointFetchBegin& begin_value) {
    const auto started = Clock::now();
    CheckpointSyncResult result;
    const CheckpointFetchBegin* begin = &begin_value;
    result.checkpoint_id = begin->checkpoint_id;
    result.incarnation = begin->incarnation;
    result.base_seq = begin->base_seq;
    switch (begin->status) {
        case CheckpointStatus::kOk:
            break;
        case CheckpointStatus::kBusy:
            result.status = CheckpointSyncStatus::kBusy;
            result.error = "checkpoint session busy";
            return result;
        case CheckpointStatus::kInvalidSession:
        case CheckpointStatus::kTimeout:
            SimpleHAMetrics::instance().session_invalidations_total.inc();
            result.status = CheckpointSyncStatus::kResync;
            result.error = "checkpoint session invalid";
            return result;
        default:
            result.status = CheckpointSyncStatus::kRetry;
            result.error = "BeginCheckpoint failed";
            return result;
    }

    const uint32_t shard_count = begin->shard_count;
    if (shard_count == 0 || shard_count > (1u << 20)) {
        result.status = CheckpointSyncStatus::kRetry;
        result.error = "invalid checkpoint shard count";
        return result;
    }
    if (begin->tenants.size() > std::numeric_limits<uint32_t>::max() ||
        begin->tenants.size() >
            std::numeric_limits<size_t>::max() / shard_count) {
        result.status = CheckpointSyncStatus::kRetry;
        result.error = "checkpoint tenant count is too large";
        return result;
    }

    // Writes to the checkpoint run under the sync gate, RPCs outside it, and
    // Fail() is called with the gate released.
    auto& metrics = SimpleHAMetrics::instance();
    if (options_.segment_pool && options_.segment_pool == options_.pool) {
        result.error = "checkpoint shard and segment pools must be distinct";
        return result;
    }
    uint64_t attempt = 0;
    try {
        auto write = gate_->Enter();
        if (!write.owns_lock()) {
            return Halted(result);
        }
        attempt = checkpoint_.BeginMerge(begin->incarnation, begin->base_seq);
        metrics.checkpoint_shards_total.update(
            static_cast<int64_t>(begin->tenants.size() * shard_count));
        metrics.checkpoint_shards_merged.update(0);
        metrics.checkpoint_inflight_shards.update(0);
        metrics.checkpoint_debt_ms.update(0);
        // The directory preserves registration order (including overlapping
        // endpoint ranges); all registrations finish before the first shard.
        for (const auto& segment : begin->segments) {
            const auto merge_segment = [&] {
                if (!checkpoint_.MergeSegment(segment, attempt)) {
                    throw std::runtime_error(
                        "failed to merge checkpoint segment");
                }
            };
            if (auto* segments = options_.segment_pool) {
                std::vector<SimpleHACheckpointServePool::Task> jobs(
                    segments->threads());
                const auto& key = segment.kind == SegmentKind::kLocalDisk
                                      ? segment.client_id
                                      : segment.id;
                jobs[boost::hash<UUID>{}(key) % jobs.size()] = merge_segment;
                segments->RunOnOwners(std::move(jobs));
            } else {
                merge_segment();
            }
        }
        if (!checkpoint_.BeginParallelMerge(options_.segment_pool)) {
            throw std::runtime_error("failed to begin checkpoint shard merge");
        }
    } catch (const std::exception& error) {
        return Fail(CheckpointSyncStatus::kRetry, result, attempt,
                    error.what());
    }
    result.segments = begin->segments.size();

    std::unique_ptr<SimpleHACheckpointServePool> own_pool;
    SimpleHACheckpointServePool* pool = options_.pool;
    if (pool == nullptr) {
        own_pool = std::make_unique<SimpleHACheckpointServePool>(
            options_.workers, nullptr, "checkpoint fetch");
        pool = own_pool.get();
    }
    const size_t worker_count = pool->threads();
    const size_t max_inflight =
        std::min<size_t>(worker_count, options_.workers);
    std::vector<ShardTask> cursors(std::min<size_t>(worker_count, shard_count));
    for (uint32_t i = 0; i < cursors.size(); ++i) {
        cursors[i].shard = i;
    }
    size_t remaining = begin->tenants.size() * shard_count;

    // Shared with the shard tasks. The dispatcher waits for every task it
    // handed out before it goes on, but a task may still be unwinding then.
    struct FetchState {
        explicit FetchState(uint64_t rate_bytes_per_sec)
            : credit(rate_bytes_per_sec) {}
        std::mutex mutex;
        std::condition_variable dispatcher_cv;
        size_t inflight{0};
        ShardResult first_failure;
        std::exception_ptr exception;
        bool failed{false};
        bool halted{false};
        bool needs_drain{false};
        size_t object_count{0};
        uint64_t bytes{0};
        PullCredit credit;
    };
    auto state = std::make_shared<FetchState>(options_.rate_bytes_per_sec);
    // Wait without the gate, including on an empty checkpoint. on_idle wakes
    // us as soon as this attempt's last lane is free. A lane returning from
    // an older controller's RPC notifies that controller, so also poll.
    const auto reserve_local = [&] {
        std::unique_lock lock(state->mutex);
        std::unique_ptr<SimpleHACheckpointServePool::Reservation> reserved;
        while (!gate_->halted()) {
            if ((reserved = pool->TryReserveAll())) break;
            state->dispatcher_cv.wait_for(lock, kDispatcherHaltPoll);
        }
        return reserved;
    };
    // Called with state->mutex held.
    const auto hand_out = [&](size_t owner, ShardTask& task) {
        auto run = [&, state, owner] {
            bool complete = true;
            try {
                if (!task.decoded) {
                    task.result = FetchShard(*begin, task);
                    task.decoded = true;
                }
                complete = MergeBatches(task, attempt);
            } catch (...) {
                task.result.failure = CheckpointSyncStatus::kRetry;
                // Do not allocate an error string on the worker's failure
                // path: the dispatcher still needs the inflight
                // acknowledgement.
                std::lock_guard lock(state->mutex);
                if (!state->failed) state->exception = std::current_exception();
            }
            // A late return from a retired controller still finishes its own
            // accounting but cannot update the gauges reset by the new sync.
            std::lock_guard<std::mutex> lock(state->mutex);
            auto stats_write = gate_->EnterShared();
            task.running = false;
            --state->inflight;
            if (stats_write.owns_lock()) {
                metrics.checkpoint_inflight_shards.update(
                    static_cast<int64_t>(state->inflight));
            }
            if (!complete) {
                state->needs_drain = true;
                return;
            }
            auto& shard = task.result;
            state->bytes += task.bytes;
            state->credit.Repay(task.bytes, Clock::now());
            metrics.checkpoint_bytes_total.inc(
                static_cast<int64_t>(task.bytes));
            if (!stats_write.owns_lock() || shard.halted) {
                state->halted = true;
            } else if (shard.failure) {
                if (!state->failed) {
                    state->failed = true;
                    state->first_failure = std::move(shard);
                }
            } else {
                state->object_count += shard.objects;
                metrics.checkpoint_shards_merged.inc();
                metrics.checkpoint_objects_total.inc(
                    static_cast<int64_t>(shard.objects));
            }
            task.records.clear();
            task.result = {};
            task.bytes = 0;
            task.decoded = false;
            task.next_object = 0;
            --remaining;
            task.shard += worker_count;
            if (task.shard >= shard_count) {
                task.shard = owner;
                ++task.tenant_index;
            }
        };
        const bool queued = pool->TrySubmitTo(owner, std::move(run), [state] {
            // The lane is physically idle now: a notification before the
            // pool releases it can cost another halt-poll interval per shard.
            std::lock_guard<std::mutex> lock(state->mutex);
            state->dispatcher_cv.notify_one();
        });
        if (queued) {
            task.running = true;
            ++state->inflight;
            metrics.checkpoint_inflight_shards.update(
                static_cast<int64_t>(state->inflight));
        }
    };

    bool base_overwritten = false;
    auto next_base_check = Clock::now() + options_.base_check_interval;
    {
        std::unique_lock<std::mutex> lock(state->mutex);
        try {
            while (true) {
                if (state->failed || state->halted || gate_->halted() ||
                    base_overwritten) {
                    break;
                }
                if (remaining == 0 && state->inflight == 0) {
                    break;
                }
                const auto now = Clock::now();
                if (options_.base_check_interval.count() > 0 &&
                    now >= next_base_check) {
                    // Checked off the lock: it is an RPC to the leader.
                    lock.unlock();
                    const auto available = base_available_fn_(begin->base_seq);
                    lock.lock();
                    next_base_check =
                        Clock::now() + options_.base_check_interval;
                    // A probe that failed in transport says nothing about the
                    // ring: the next interval checks again, and the shards'
                    // own RPCs report a leader that is gone.
                    if (available.has_value() && !*available) {
                        base_overwritten = true;
                        continue;
                    }
                }
                if (state->needs_drain && state->inflight == 0) {
                    lock.unlock();
                    auto reserved = reserve_local();
                    auto write = gate_->Enter();
                    if (!reserved || !write.owns_lock()) {
                        return Halted(result);
                    }
                    if (!checkpoint_.DrainCheckpointDeferred(
                            attempt, ShardRunner(*reserved, worker_count))) {
                        throw std::runtime_error("stale checkpoint drain");
                    }
                    write.unlock();
                    state->needs_drain = false;
                    lock.lock();
                    continue;
                }
                auto stats_write = gate_->EnterShared();
                if (!stats_write.owns_lock()) break;
                const bool slot_free = state->inflight < max_inflight;
                if (!state->needs_drain && slot_free) {
                    // A paused shard already consumed its pull credit. Resume
                    // its decoded records on its own lane even while there is
                    // debt.
                    for (size_t owner = 0; owner < cursors.size() &&
                                           state->inflight < max_inflight;
                         ++owner) {
                        auto& task = cursors[owner];
                        if (!task.running &&
                            task.tenant_index < begin->tenants.size() &&
                            (task.decoded || state->credit.Clear(now))) {
                            hand_out(owner, task);
                        }
                    }
                }
                // Sleep until a task hands a shard back, the debt is repaid,
                // the next base check is due, or the halt poll.
                auto wake = now + kDispatcherHaltPoll;
                if (options_.base_check_interval.count() > 0) {
                    wake = std::min(wake, next_base_check);
                }
                if (remaining && slot_free && !state->credit.Clear(now)) {
                    wake = std::min(wake, state->credit.debt_until());
                }
                metrics.checkpoint_debt_ms.update(
                    state->credit.Clear(now)
                        ? 0
                        : std::chrono::duration_cast<std::chrono::milliseconds>(
                              state->credit.debt_until() - now)
                              .count());
                stats_write.unlock();
                state->dispatcher_cv.wait_until(lock, wake);
            }
        } catch (...) {
            // A throwing submit/probe can leave other shards borrowing this
            // dispatcher's cursors. Join them before returning the failure.
            if (!lock.owns_lock()) lock.lock();
            state->failed = true;
            state->exception = std::current_exception();
        }
        // Every shard handed out is answered before the merge window closes
        // or the merge is aborted: on an early end the tasks still in flight
        // see the halt or finish their shard.
        state->dispatcher_cv.wait(lock, [&] { return state->inflight == 0; });
    }
    if (auto write = gate_->EnterShared(); write.owns_lock()) {
        metrics.checkpoint_inflight_shards.update(0);
        metrics.checkpoint_debt_ms.update(0);
    }
    // The serial end of the sync: the cross-shard work queued by the shard
    // merges, the base check, the residual cleanup and the fold.
    const StageTimer finish_timer;
    // No task is in flight: the state is the dispatcher's alone now.
    const bool failed = state->failed;
    const bool halted = state->halted;
    result.bytes = state->bytes;
    for (const auto& cursor : cursors) {
        if (cursor.decoded) {
            result.bytes += cursor.bytes;
            metrics.checkpoint_bytes_total.inc(
                static_cast<int64_t>(cursor.bytes));
        }
    }
    result.objects = state->object_count;
    const size_t object_count = state->object_count;

    if (halted || gate_->halted()) {
        return Halted(result);
    }
    if (state->exception) {
        try {
            std::rethrow_exception(state->exception);
        } catch (const std::exception& e) {
            return Fail(CheckpointSyncStatus::kRetry, result, attempt,
                        e.what());
        } catch (...) {
            return Fail(CheckpointSyncStatus::kRetry, result, attempt,
                        "checkpoint shard failed");
        }
    }
    if (failed) {
        return Fail(*state->first_failure.failure, result, attempt,
                    state->first_failure.error);
    }
    if (base_overwritten) {
        metrics.ring_overruns_total.inc();
        metrics.checkpoint_early_aborts_total.inc();
        LOG(WARNING) << "simple_ha: checkpoint aborted: base+1 was overwritten "
                        "during checkpoint, merged_shards="
                     << metrics.checkpoint_shards_merged.value() << "/"
                     << metrics.checkpoint_shards_total.value();
        return Fail(CheckpointSyncStatus::kResync, result, attempt,
                    "base+1 was overwritten during checkpoint");
    }

    LocalCheckpoint::ResidualCounts residuals;
    bool installed = false;
    try {
        {
            auto reserved = reserve_local();
            auto write = gate_->Enter();
            if (!reserved || !write.owns_lock()) return Halted(result);
            if (!checkpoint_.EndParallelMerge(
                    attempt, ShardRunner(*reserved, worker_count))) {
                throw std::runtime_error("stale checkpoint attempt");
            }
        }

        // No reservation across a remote probe: a frozen old leader cannot
        // keep new sessions out of the worker pool. If an intervening task
        // took a lane, wait without the gate and validate the base again.
        std::unique_ptr<SimpleHACheckpointServePool::Reservation> reserved;
        while (!reserved) {
            if (gate_->halted()) return Halted(result);
            const auto base_available = base_available_fn_(begin->base_seq);
            if (gate_->halted()) return Halted(result);
            if (!base_available.has_value()) {
                return Fail(
                    CheckpointSyncStatus::kResync, result, attempt,
                    "base+1 could not be checked: " + base_available.error());
            }
            if (!*base_available) {
                metrics.ring_overruns_total.inc();
                return Fail(CheckpointSyncStatus::kResync, result, attempt,
                            "base+1 was overwritten during checkpoint");
            }
            reserved = pool->TryReserveAll();
            if (!reserved && !reserve_local()) {
                return Halted(result);
            }
        }
        auto run = ShardRunner(*reserved, worker_count);
        auto write = gate_->Enter();
        if (!write.owns_lock()) return Halted(result);
        installed = checkpoint_.MarkMergeInstalled(attempt);
        if (!installed)
            throw std::runtime_error("failed to mark checkpoint installed");
        residuals = checkpoint_.EraseResiduals(run);
        if (!checkpoint_.CompleteMerge()) {
            throw std::runtime_error("failed to complete checkpoint merge");
        }
    } catch (const std::exception& e) {
        if (!installed)
            return Fail(CheckpointSyncStatus::kRetry, result, attempt,
                        e.what());
        // Once deletion has started, an error cannot roll back the merge.
        result.error =
            std::string("checkpoint installation incomplete: ") + e.what();
        LOG(ERROR) << result.error;
        return result;
    }
    metrics.residual_cleanup_objects_total.inc(
        static_cast<int64_t>(residuals.objects));
    metrics.residual_cleanup_segments_total.inc(
        static_cast<int64_t>(residuals.segments));

    result.status = CheckpointSyncStatus::kOk;
    result.error.clear();
    result.duration = std::chrono::duration_cast<std::chrono::milliseconds>(
        Clock::now() - started);
    const int64_t finish_ms = finish_timer.ElapsedMs();
    metrics.checkpoint_last_duration_ms.update(result.duration.count());
    metrics.checkpoint_last_finish_ms.update(finish_ms);
    metrics.checkpoint_last_bytes.update(static_cast<int64_t>(result.bytes));
    LOG(INFO) << "simple_ha: checkpoint sync completed"
              << ", incarnation=" << result.incarnation
              << ", base_seq=" << result.base_seq
              << ", objects=" << object_count
              << ", segments=" << result.segments
              << ", residual_objects=" << residuals.objects
              << ", residual_segments=" << residuals.segments
              << ", bytes=" << result.bytes
              << ", duration_ms=" << result.duration.count()
              << ", finish_ms=" << finish_ms << ", workers=" << worker_count;
    return result;
}

}  // namespace mooncake::ha::simple_ha
