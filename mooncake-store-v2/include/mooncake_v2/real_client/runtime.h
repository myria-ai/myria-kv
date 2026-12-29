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

// The real client's threads (real-client.md, 4): IO threads that run every
// coroutine, workers for long data work, and the thread that watches
// transfers in flight. Nothing here blocks an IO thread.
#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <coroutine>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <set>
#include <thread>
#include <utility>
#include <vector>

#include <async_simple/Executor.h>
#include <async_simple/coro/Lazy.h>
#include <ylt/coro_io/coro_io.hpp>
#include <ylt/coro_io/io_context_pool.hpp>

namespace mooncake {
class TransferEngine;
}

namespace mooncake::v2::real_client {

// Resumes the awaiting coroutine on `executor`: `co_await ResumeOn(e)`
// after an awaitable that resumes elsewhere (a local engine callback).
class ResumeOn {
   public:
    explicit ResumeOn(async_simple::Executor* executor) : executor_(executor) {}
    ResumeOn&& coAwait(async_simple::Executor*) && { return std::move(*this); }
    bool await_ready() const noexcept { return false; }
    void await_suspend(std::coroutine_handle<> handle) {
        executor_->schedule([handle] { handle.resume(); });
    }
    void await_resume() const noexcept {}

   private:
    async_simple::Executor* executor_;
};

// Sleeps on one executor that Stop wakes all at once. Executor only.
class Sleeper {
   public:
    explicit Sleeper(coro_io::ExecutorWrapper<>* executor)
        : executor_(executor) {}
    // False once stopped (at once, or when woken by Stop).
    async_simple::coro::Lazy<bool> Sleep(std::chrono::milliseconds d) {
        if (stopped_) co_return false;
        coro_io::period_timer timer(executor_);
        timers_.insert(&timer);
        timer.expires_after(d);
        co_await timer.async_await();
        timers_.erase(&timer);
        co_return !stopped_;
    }
    void Stop() {
        stopped_ = true;
        for (auto* timer : timers_) timer->cancel();
    }
    // Ends the sleeps now; they return true.
    void Wake() {
        for (auto* timer : timers_) timer->cancel();
    }
    bool stopped() const { return stopped_; }

   private:
    coro_io::ExecutorWrapper<>* executor_;
    std::set<coro_io::period_timer*> timers_;
    bool stopped_ = false;
};

// Counts coroutines in flight so that their owner can wait for them.
class InFlight {
   public:
    void Enter() {
        std::lock_guard lock(mutex_);
        ++count_;
    }
    void Leave() {
        std::lock_guard lock(mutex_);
        if (--count_ == 0) cv_.notify_all();
    }
    void WaitIdle() {
        std::unique_lock lock(mutex_);
        cv_.wait(lock, [&] { return count_ == 0; });
    }

   private:
    std::mutex mutex_;
    std::condition_variable cv_;
    size_t count_ = 0;
};

// Set once from any thread, awaited once: `co_await event.Wait()` resumes
// on the awaiting coroutine's executor once Set ran.
class OneShot {
   public:
    void Set() {
        std::coroutine_handle<> handle;
        async_simple::Executor* executor = nullptr;
        {
            std::lock_guard lock(mutex_);
            set_ = true;
            handle = std::exchange(handle_, nullptr);
            executor = std::exchange(executor_, nullptr);
        }
        if (!handle) return;
        if (executor) {
            executor->schedule([handle] { handle.resume(); });
        } else {
            handle.resume();
        }
    }
    class Awaiter {
       public:
        explicit Awaiter(OneShot* event) : event_(event) {}
        // The executor stays on the awaiter until await_suspend hands it
        // over under the lock: Set may run on another thread meanwhile.
        Awaiter&& coAwait(async_simple::Executor* executor) && {
            executor_ = executor;
            return std::move(*this);
        }
        bool await_ready() const noexcept { return false; }
        bool await_suspend(std::coroutine_handle<> handle) {
            std::lock_guard lock(event_->mutex_);
            if (event_->set_) return false;
            event_->handle_ = handle;
            event_->executor_ = executor_;
            return true;
        }
        void await_resume() const noexcept {}

       private:
        OneShot* event_;
        async_simple::Executor* executor_ = nullptr;
    };
    Awaiter Wait() { return Awaiter(this); }

   private:
    std::mutex mutex_;
    bool set_ = false;
    std::coroutine_handle<> handle_;
    async_simple::Executor* executor_ = nullptr;
};

// The IO threads: one asio io_context each. Executor 0 runs the control
// plane (master session, memory segment registration), serially. Owns its
// pool, or uses one that runs already (the RPC server's).
class IoThreads {
   public:
    explicit IoThreads(size_t count);
    explicit IoThreads(coro_io::io_context_pool* external);
    ~IoThreads();  // Stop()
    void Start();
    void Stop();
    size_t size() const { return pool_->pool_size(); }
    coro_io::ExecutorWrapper<>* executor(size_t i) {
        return pool_->get_all_executor()[i % size()].get();
    }
    coro_io::ExecutorWrapper<>* control() { return executor(0); }
    // Round robin.
    coro_io::ExecutorWrapper<>* next() { return pool_->get_executor(); }
    // Which of them `e` is; size() if none.
    size_t IndexOf(const async_simple::Executor* e) {
        for (size_t i = 0; i < size(); ++i) {
            if (executor(i) == e) return i;
        }
        return size();
    }

   private:
    std::unique_ptr<coro_io::io_context_pool> owned_;
    coro_io::io_context_pool* pool_;
    std::thread runner_;
    bool started_ = false;
};

// Fixed threads for long data work (copies, assembling results). Not for
// I/O: the local engine does its own.
class WorkerPool {
   public:
    explicit WorkerPool(size_t threads);
    ~WorkerPool();  // Stop(): runs what is queued, then joins
    void Post(std::function<void()> work);
    void Stop();
    size_t size() const { return threads_.size(); }

    // `co_await workers.Run(f)`: runs f on a worker, resumes the coroutine on
    // its own executor afterwards.
    class RunAwaiter;
    RunAwaiter Run(std::function<void()> work);
    // `co_await workers.RunAll(fs)`: each on a worker, in parallel; resumes
    // once all are done.
    class RunAllAwaiter;
    RunAllAwaiter RunAll(std::vector<std::function<void()>> work);

   private:
    void Loop();
    std::mutex mutex_;
    std::condition_variable cv_;
    std::deque<std::function<void()>> queue_;
    bool stopping_ = false;
    std::vector<std::thread> threads_;
};

class WorkerPool::RunAwaiter {
   public:
    RunAwaiter(WorkerPool* pool, std::function<void()> work)
        : pool_(pool), work_(std::move(work)) {}
    RunAwaiter&& coAwait(async_simple::Executor* executor) && {
        executor_ = executor;
        return std::move(*this);
    }
    bool await_ready() const noexcept { return false; }
    void await_suspend(std::coroutine_handle<> handle) {
        pool_->Post([this, handle] {
            work_();
            if (executor_) {
                executor_->schedule([handle] { handle.resume(); });
            } else {
                handle.resume();
            }
        });
    }
    void await_resume() const noexcept {}

   private:
    WorkerPool* pool_;
    std::function<void()> work_;
    async_simple::Executor* executor_ = nullptr;
};

inline WorkerPool::RunAwaiter WorkerPool::Run(std::function<void()> work) {
    return RunAwaiter(this, std::move(work));
}

class WorkerPool::RunAllAwaiter {
   public:
    RunAllAwaiter(WorkerPool* pool, std::vector<std::function<void()>> work)
        : pool_(pool), work_(std::move(work)) {}
    RunAllAwaiter&& coAwait(async_simple::Executor* executor) && {
        executor_ = executor;
        return std::move(*this);
    }
    bool await_ready() const noexcept { return work_.empty(); }
    void await_suspend(std::coroutine_handle<> handle) {
        left_->store(work_.size());
        for (auto& w : work_) {
            pool_->Post([this, handle, &w] {
                w();
                if (left_->fetch_sub(1) != 1) return;
                if (executor_) {
                    executor_->schedule([handle] { handle.resume(); });
                } else {
                    handle.resume();
                }
            });
        }
    }
    void await_resume() const noexcept {}

   private:
    WorkerPool* pool_;
    std::vector<std::function<void()>> work_;
    async_simple::Executor* executor_ = nullptr;
    // Heap: the awaiter is moved before it suspends.
    std::unique_ptr<std::atomic<size_t>> left_ =
        std::make_unique<std::atomic<size_t>>(0);
};

inline WorkerPool::RunAllAwaiter WorkerPool::RunAll(
    std::vector<std::function<void()>> work) {
    return RunAllAwaiter(this, std::move(work));
}

// How a transfer batch ended: every task, and each one.
struct TransferResult {
    bool ok = false;
    std::vector<bool> task_ok;
};

// One thread that watches the transfer batches in flight (real-client.md,
// 4.2): while there are any it checks them back to back, each check a few
// atomic loads in TE; with none it sleeps until the next is watched.
class TransferPoller {
   public:
    using BatchId = uint64_t;

    explicit TransferPoller(TransferEngine* engine);
    ~TransferPoller();  // Stop()
    void Start();
    // Batches still watched are dropped, their callbacks not called.
    void Stop();

    // Calls `done` on the poller's thread once each of the `tasks` tasks
    // submitted to `batch` ended, failed ones included: freeBatchID then
    // succeeds. `ended`, if given (`tasks` of them, kPending): each task's
    // end as it is seen, every task checked each round, until `done`
    // (without it the tasks are checked in order up to the first not
    // ended).
    static constexpr uint8_t kPending = 0, kOk = 1, kFailed = 2;
    void Watch(BatchId batch, size_t tasks,
               std::function<void(TransferResult)> done,
               std::atomic<uint8_t>* ended = nullptr);

    // `co_await poller.Wait(batch, tasks)`: resumes on the coroutine's
    // executor.
    class WaitAwaiter;
    WaitAwaiter Wait(BatchId batch, size_t tasks,
                     std::atomic<uint8_t>* ended = nullptr);

    // Batches watched now (tests, metrics).
    size_t in_flight() const { return in_flight_.load(); }

   private:
    struct Watched {
        BatchId batch;
        size_t tasks;
        std::function<void(TransferResult)> done;
        std::atomic<uint8_t>* ended = nullptr;
        // Each task's end, once seen; the first not seen ended.
        std::vector<uint8_t> state;
        size_t first_pending = 0;
    };
    void Loop();

    TransferEngine* engine_;
    std::mutex mutex_;
    std::condition_variable cv_;
    std::vector<Watched> incoming_;
    bool stopping_ = false;
    std::atomic<size_t> in_flight_{0};
    std::thread thread_;
};

class TransferPoller::WaitAwaiter {
   public:
    WaitAwaiter(TransferPoller* poller, BatchId batch, size_t tasks,
                std::atomic<uint8_t>* ended)
        : poller_(poller), batch_(batch), tasks_(tasks), ended_(ended) {}
    WaitAwaiter&& coAwait(async_simple::Executor* executor) && {
        executor_ = executor;
        return std::move(*this);
    }
    bool await_ready() const noexcept { return false; }
    void await_suspend(std::coroutine_handle<> handle) {
        poller_->Watch(
            batch_, tasks_,
            [this, handle](TransferResult result) {
                result_ = result;
                if (executor_) {
                    executor_->schedule([handle] { handle.resume(); });
                } else {
                    handle.resume();
                }
            },
            ended_);
    }
    TransferResult await_resume() const noexcept { return result_; }

   private:
    TransferPoller* poller_;
    BatchId batch_;
    size_t tasks_;
    std::atomic<uint8_t>* ended_;
    async_simple::Executor* executor_ = nullptr;
    TransferResult result_;
};

inline TransferPoller::WaitAwaiter TransferPoller::Wait(
    BatchId batch, size_t tasks, std::atomic<uint8_t>* ended) {
    return WaitAwaiter(this, batch, tasks, ended);
}

}  // namespace mooncake::v2::real_client
