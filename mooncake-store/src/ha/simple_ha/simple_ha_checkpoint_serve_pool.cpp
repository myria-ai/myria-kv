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

#include "ha/simple_ha/simple_ha_checkpoint_serve_pool.h"

#include <glog/logging.h>

#include <algorithm>
#include <exception>
#include <memory>
#include <stdexcept>
#include <utility>

namespace mooncake::ha::simple_ha {

SimpleHACheckpointServePool::SimpleHACheckpointServePool(
    size_t threads, QueueDepthFn on_queue_depth, std::string name)
    : on_queue_depth_(std::move(on_queue_depth)),
      name_(std::move(name)),
      lanes_(std::max<size_t>(threads, 1)) {
    threads_.reserve(lanes_.size());
    try {
        for (size_t i = 0; i < lanes_.size(); ++i) {
            threads_.emplace_back([this, i] { Run(i); });
        }
    } catch (...) {
        {
            std::lock_guard lock(mutex_);
            stopping_ = true;
        }
        cv_.notify_all();
        for (auto& thread : threads_) {
            thread.join();
        }
        throw;
    }
}

SimpleHACheckpointServePool::~SimpleHACheckpointServePool() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stopping_ = true;
    }
    cv_.notify_all();
    for (auto& thread : threads_) {
        if (thread.joinable()) {
            thread.join();
        }
    }
}

bool SimpleHACheckpointServePool::Submit(Task task) {
    size_t depth = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (stopping_) {
            return false;
        }
        queue_.push_back(std::move(task));
        depth = queue_.size();
    }
    cv_.notify_one();
    if (on_queue_depth_) {
        on_queue_depth_(depth);
    }
    return true;
}

void SimpleHACheckpointServePool::RunAll(std::vector<Task> tasks) {
    // A task's exception is kept, not only logged: a WAL replay that lost
    // part of a batch must not advance past it, as it would not running the
    // tasks one after the other.
    std::exception_ptr first_failure;
    if (OnPoolThread()) {
        for (const auto& task : tasks) {
            RunTaskKeepingFailure(task, first_failure);
        }
        if (first_failure) {
            std::rethrow_exception(first_failure);
        }
        return;
    }
    // Shared with the tasks: the last one may still be unwinding when this
    // call returns.
    struct Pending {
        std::mutex mutex;
        std::condition_variable done;
        size_t left{0};
        std::exception_ptr failure;
    };
    auto pending = std::make_shared<Pending>();
    pending->left = tasks.size();
    const auto run = [this, pending](const Task& task) {
        std::exception_ptr failure;
        RunTaskKeepingFailure(task, failure);
        std::lock_guard<std::mutex> lock(pending->mutex);
        if (failure && !pending->failure) {
            pending->failure = failure;
        }
        if (--pending->left == 0) {
            pending->done.notify_all();
        }
    };
    for (auto& task : tasks) {
        auto shared = std::make_shared<Task>(std::move(task));
        const bool queued = Submit([run, shared] { run(*shared); });
        if (!queued) {
            run(*shared);
        }
    }
    std::unique_lock<std::mutex> lock(pending->mutex);
    pending->done.wait(lock, [&] { return pending->left == 0; });
    if (pending->failure) {
        std::rethrow_exception(pending->failure);
    }
}

void SimpleHACheckpointServePool::RunTaskKeepingFailure(
    const Task& task, std::exception_ptr& failure) const {
    try {
        task();
    } catch (const std::exception& e) {
        LOG(ERROR) << "simple_ha: " << name_ << " task failed: " << e.what();
        if (!failure) {
            failure = std::current_exception();
        }
    } catch (...) {
        LOG(ERROR) << "simple_ha: " << name_ << " task failed";
        if (!failure) {
            failure = std::current_exception();
        }
    }
}

bool SimpleHACheckpointServePool::OnPoolThread() const {
    const auto self = std::this_thread::get_id();
    return std::any_of(
        threads_.begin(), threads_.end(),
        [self](const std::thread& t) { return t.get_id() == self; });
}

void SimpleHACheckpointServePool::RunTask(const Task& task) const {
    try {
        task();
    } catch (const std::exception& e) {
        LOG(ERROR) << "simple_ha: " << name_ << " task failed: " << e.what();
    } catch (...) {
        LOG(ERROR) << "simple_ha: " << name_ << " task failed";
    }
}

struct SimpleHACheckpointServePool::Batch {
    std::mutex mutex;
    std::condition_variable done;
    size_t left = 0;
    const std::vector<TaskSize>* sizes = nullptr;
    std::chrono::steady_clock::time_point submitted;
    std::exception_ptr error;

    void Finish(std::exception_ptr failure) {
        std::lock_guard lock(mutex);
        if (!error) {
            error = std::move(failure);
        }
        if (--left == 0) {
            done.notify_one();
        }
    }
};

bool SimpleHACheckpointServePool::TrySubmitTo(size_t owner, Task task,
                                              Task on_idle) {
    {
        std::lock_guard lock(mutex_);
        auto& lane = lanes_.at(owner);
        if (stopping_ || reservation_ || lane.busy || lane.slot.task ||
            lane.head || !queue_.empty()) {
            return false;
        }
        lane.slot = {std::move(task), std::move(on_idle)};
    }
    cv_.notify_all();  // Only the addressed worker can take this job.
    return true;
}

std::unique_ptr<SimpleHACheckpointServePool::Reservation>
SimpleHACheckpointServePool::TryReserveAll() {
    std::lock_guard lock(mutex_);
    if (stopping_ || reservation_ || !queue_.empty() ||
        std::any_of(lanes_.begin(), lanes_.end(), [](const Lane& lane) {
            return lane.busy || lane.slot.task || lane.head;
        })) {
        return nullptr;
    }
    std::unique_ptr<Reservation> lease(new Reservation(*this));
    reservation_ = lease.get();
    return lease;
}

SimpleHACheckpointServePool::Reservation::~Reservation() {
    {
        std::lock_guard lock(pool_.mutex_);
        pool_.reservation_ = nullptr;
    }
    pool_.cv_.notify_all();
}

void SimpleHACheckpointServePool::Reservation::RunOnOwners(
    std::vector<Task> tasks) {
    pool_.RunOwnerBatch(std::move(tasks), this, {});
}

void SimpleHACheckpointServePool::StartOwnerMeasurement() {
    std::lock_guard lock(mutex_);
    if (measure_owners_.load(std::memory_order_relaxed)) {
        throw std::logic_error("checkpoint owner measurement already started");
    }
    stats_.resize(lanes_.size());
    measure_owners_.store(true, std::memory_order_relaxed);
}

std::vector<SimpleHACheckpointServePool::OwnerStats>
SimpleHACheckpointServePool::GetOwnerStats() {
    std::lock_guard lock(mutex_);
    return stats_;
}

void SimpleHACheckpointServePool::RunOnOwners(
    std::vector<Task> tasks, const std::vector<TaskSize>& sizes) {
    RunOwnerBatch(std::move(tasks), nullptr, sizes);
}

void SimpleHACheckpointServePool::RunOwnerBatch(
    std::vector<Task> tasks, const Reservation* reservation,
    const std::vector<TaskSize>& sizes) {
    if (tasks.size() > lanes_.size() || OnPoolThread() ||
        (!sizes.empty() && sizes.size() != tasks.size())) {
        throw std::logic_error("invalid checkpoint owner batch");
    }
    Batch batch;
    std::vector<Entry> entries;
    entries.reserve(tasks.size());
    for (auto& task : tasks) {
        entries.push_back({&task, &batch});
        if (task) ++batch.left;
    }
    if (batch.left == 0) return;
    {
        std::lock_guard lock(mutex_);
        if (stopping_ || reservation_ != reservation) {
            throw std::logic_error("checkpoint worker pool unavailable");
        }
        if (!sizes.empty() && MeasuresOwners()) {
            batch.sizes = &sizes;
            batch.submitted = std::chrono::steady_clock::now();
        }
        for (size_t i = 0; i < entries.size(); ++i) {
            if (!tasks[i]) continue;
            if (batch.sizes) {
                auto& stats = stats_[i];
                stats.queued_bytes += sizes[i].bytes;
                stats.peak_queued_bytes =
                    std::max(stats.peak_queued_bytes, stats.queued_bytes);
            }
            auto& lane = lanes_[i];
            auto& link = lane.tail ? lane.tail->next : lane.head;
            link = lane.tail = &entries[i];
        }
    }
    cv_.notify_all();
    std::unique_lock lock(batch.mutex);
    batch.done.wait(lock, [&] { return batch.left == 0; });
    if (batch.error) {
        std::rethrow_exception(batch.error);
    }
}

void SimpleHACheckpointServePool::Run(size_t index) {
    Lane& lane = lanes_[index];
    while (true) {
        Work work;
        size_t depth = 0;
        bool from_fifo = false;
        {
            std::unique_lock lock(mutex_);
            cv_.wait(lock, [&] {
                return stopping_ || lane.slot.task || lane.head ||
                       (!reservation_ && !queue_.empty());
            });
            if (lane.slot.task) {
                work = std::move(lane.slot);
                lane.slot = {};
            } else if (lane.head) {
                auto* entry = lane.head;
                lane.head = entry->next;
                if (!lane.head) lane.tail = nullptr;
                work.task = std::move(*entry->task);
                work.batch = entry->batch;
                if (work.batch->sizes) {
                    const auto size = (*work.batch->sizes)[index];
                    auto& stats = stats_[index];
                    stats.queued_bytes -= size.bytes;
                    stats.operations += size.operations;
                    ++stats.batches;
                    stats.queue_wait += std::chrono::steady_clock::now() -
                                        work.batch->submitted;
                }
            } else if (!queue_.empty() && !reservation_) {
                work.task = std::move(queue_.front());
                queue_.pop_front();
                depth = queue_.size();
                from_fifo = true;
            } else {
                return;
            }
            lane.busy = true;
        }
        if (from_fifo && on_queue_depth_) {
            on_queue_depth_(depth);
        }
        std::exception_ptr error;
        if (work.batch) {
            try {
                work.task();
            } catch (...) {
                error = std::current_exception();
            }
        } else {
            RunTask(work.task);
        }
        {
            std::lock_guard lock(mutex_);
            lane.busy = false;
        }
        if (work.on_idle) {
            RunTask(work.on_idle);
        }
        if (work.batch) {
            work.batch->Finish(std::move(error));
        }
    }
}

}  // namespace mooncake::ha::simple_ha
