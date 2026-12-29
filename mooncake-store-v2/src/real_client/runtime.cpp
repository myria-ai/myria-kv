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

#include "mooncake_v2/real_client/runtime.h"

#include <glog/logging.h>

#include "transfer_engine.h"

namespace mooncake::v2::real_client {

// ------------------------------------------------------------- IoThreads

IoThreads::IoThreads(size_t count)
    : owned_(std::make_unique<coro_io::io_context_pool>(count)),
      pool_(owned_.get()) {}

// Already running: Start and Stop leave it alone.
IoThreads::IoThreads(coro_io::io_context_pool* external)
    : pool_(external), started_(false) {}

IoThreads::~IoThreads() { Stop(); }

void IoThreads::Start() {
    if (started_ || !owned_) return;
    started_ = true;
    // run() blocks until the pool stops.
    runner_ = std::thread([this] { pool_->run(); });
}

void IoThreads::Stop() {
    if (!started_) return;
    started_ = false;
    // Forced: a coroutine still waiting on a timer would keep run() going.
    // Everything that runs coroutines here stops before this.
    pool_->stop(/*force=*/true);
    if (runner_.joinable()) runner_.join();
}

// ------------------------------------------------------------ WorkerPool

WorkerPool::WorkerPool(size_t threads) {
    for (size_t i = 0; i < threads; ++i) {
        threads_.emplace_back([this] { Loop(); });
    }
}

WorkerPool::~WorkerPool() { Stop(); }

void WorkerPool::Post(std::function<void()> work) {
    {
        std::lock_guard lock(mutex_);
        queue_.push_back(std::move(work));
    }
    cv_.notify_one();
}

void WorkerPool::Stop() {
    {
        std::lock_guard lock(mutex_);
        if (stopping_) return;
        stopping_ = true;
    }
    cv_.notify_all();
    for (auto& t : threads_) t.join();
}

void WorkerPool::Loop() {
    while (true) {
        std::function<void()> work;
        {
            std::unique_lock lock(mutex_);
            cv_.wait(lock, [&] { return stopping_ || !queue_.empty(); });
            if (queue_.empty()) return;  // stopping, nothing left
            work = std::move(queue_.front());
            queue_.pop_front();
        }
        work();
    }
}

// -------------------------------------------------------- TransferPoller

TransferPoller::TransferPoller(TransferEngine* engine) : engine_(engine) {}

TransferPoller::~TransferPoller() { Stop(); }

void TransferPoller::Start() {
    if (thread_.joinable()) return;
    thread_ = std::thread([this] { Loop(); });
}

void TransferPoller::Stop() {
    {
        std::lock_guard lock(mutex_);
        stopping_ = true;
    }
    cv_.notify_all();
    if (thread_.joinable()) thread_.join();
}

void TransferPoller::Watch(BatchId batch, size_t tasks,
                           std::function<void(TransferResult)> done,
                           std::atomic<uint8_t>* ended) {
    in_flight_.fetch_add(1);
    {
        std::lock_guard lock(mutex_);
        incoming_.push_back(Watched{.batch = batch,
                                    .tasks = tasks,
                                    .done = std::move(done),
                                    .ended = ended,
                                    .state = std::vector<uint8_t>(tasks)});
    }
    cv_.notify_one();
}

void TransferPoller::Loop() {
    std::vector<Watched> active;
    while (true) {
        {
            std::unique_lock lock(mutex_);
            // Sleep only with nothing in flight.
            if (active.empty()) {
                cv_.wait(lock, [&] { return stopping_ || !incoming_.empty(); });
            }
            if (stopping_) return;
            for (auto& w : incoming_) active.push_back(std::move(w));
            incoming_.clear();
        }
        for (size_t i = 0; i < active.size();) {
            // Every task, not the batch status: TE marks a task done (what
            // freeBatchID checks) only when that task is queried, and the
            // batch query stops at the first failed one. A batch is over
            // once every task ended; a task seen ended is not asked again.
            Watched& w = active[i];
            bool all_ended = true;
            for (size_t t = w.first_pending; t < w.tasks; ++t) {
                if (w.state[t] != kPending) continue;
                TransferStatus status;
                const Status s = engine_->getTransferStatus(w.batch, t, status);
                uint8_t now = kPending;
                if (!s.ok()) {
                    now = kFailed;  // nothing more to wait for on it
                } else {
                    switch (status.s) {
                        case TransferStatusEnum::COMPLETED:
                            now = kOk;
                            break;
                        case TransferStatusEnum::FAILED:
                        case TransferStatusEnum::TIMEOUT:
                        case TransferStatusEnum::CANCELED:
                        case TransferStatusEnum::INVALID:
                            now = kFailed;
                            break;
                        default:
                            break;
                    }
                }
                if (now == kPending) {
                    if (all_ended) w.first_pending = t;
                    all_ended = false;
                    if (!w.ended) break;  // in order, as before
                    continue;
                }
                w.state[t] = now;
                if (w.ended) w.ended[t].store(now, std::memory_order_relaxed);
            }
            if (!all_ended) {
                ++i;
                continue;
            }
            Watched done = std::move(active[i]);
            active[i] = std::move(active.back());
            active.pop_back();
            in_flight_.fetch_sub(1);
            TransferResult result{.ok = true};
            result.task_ok.reserve(done.tasks);
            for (uint8_t state : done.state) {
                result.task_ok.push_back(state == kOk);
                result.ok &= state == kOk;
            }
            done.done(std::move(result));
        }
        // Back to back while anything is in flight; let other threads run.
        if (!active.empty()) std::this_thread::yield();
    }
}

}  // namespace mooncake::v2::real_client
