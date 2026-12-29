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

// Short-task worker threads of a local engine: stateless data work handed
// over by the IO thread (assembling a bucket, verifying or copying a value,
// decoding meta at Open). A task posts its result back to the IO thread; it
// never touches the engine's metadata. Long work does not belong here: a put
// would queue behind it. See local-engine.md, section 3.3.
#pragma once

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

namespace mooncake::v2::local_engine::detail {

class WorkerPool {
   public:
    using Task = std::function<void()>;

    WorkerPool() = default;
    ~WorkerPool() { Stop(); }
    WorkerPool(const WorkerPool&) = delete;
    WorkerPool& operator=(const WorkerPool&) = delete;

    // With 0 threads, Post runs the task on the calling thread.
    void Start(size_t threads) {
        std::lock_guard lock(mutex_);
        stopping_ = false;
        for (size_t i = 0; i < threads; ++i) {
            threads_.emplace_back([this] { Run(); });
        }
    }
    void Post(Task task) {
        {
            std::lock_guard lock(mutex_);
            if (!threads_.empty()) {
                tasks_.push_back(std::move(task));
                cv_.notify_one();
                return;
            }
        }
        task();
    }
    // Runs the tasks still queued, then stops the threads.
    void Stop() {
        std::vector<std::thread> threads;
        {
            std::lock_guard lock(mutex_);
            stopping_ = true;
            threads.swap(threads_);
        }
        cv_.notify_all();
        for (auto& thread : threads) thread.join();
    }
    size_t size() const {
        std::lock_guard lock(mutex_);
        return threads_.size();
    }

   private:
    void Run() {
        std::unique_lock lock(mutex_);
        while (true) {
            cv_.wait(lock, [this] { return stopping_ || !tasks_.empty(); });
            if (tasks_.empty()) {
                return;  // stopping, and nothing left
            }
            Task task = std::move(tasks_.front());
            tasks_.pop_front();
            lock.unlock();
            task();
            lock.lock();
        }
    }

    mutable std::mutex mutex_;
    std::condition_variable cv_;
    std::deque<Task> tasks_;
    std::vector<std::thread> threads_;
    bool stopping_ = false;
};

}  // namespace mooncake::v2::local_engine::detail
