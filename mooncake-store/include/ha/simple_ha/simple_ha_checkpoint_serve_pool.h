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

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace mooncake::ha::simple_ha {

/**
 * Resident Simple HA worker threads. Each service has independent leader
 * serialization, standby shard and checkpoint segment pools. The standby
 * pool continues to execute ordinary WAL tasks through its shared FIFO.
 * Checkpoint submissions can also address a particular physical worker.
 *
 * A task must not wait for another task of the same pool: with every thread
 * waiting, nothing would run the tasks they wait for. The threads that wait
 * (the fetch dispatcher, a RunAll() caller) stay outside the pool.
 */
class SimpleHACheckpointServePool {
   public:
    using Task = std::function<void()>;
    // Observes the number of queued (not yet started) tasks.
    using QueueDepthFn = std::function<void(size_t)>;

    // `name` labels the pool in its logs.
    SimpleHACheckpointServePool(size_t threads, QueueDepthFn on_queue_depth,
                                std::string name = "checkpoint serve");
    // Runs the tasks already queued, then joins the threads.
    ~SimpleHACheckpointServePool();

    SimpleHACheckpointServePool(const SimpleHACheckpointServePool&) = delete;
    SimpleHACheckpointServePool& operator=(const SimpleHACheckpointServePool&) =
        delete;

    // Queues `task`. False once the pool is stopping; the caller then runs or
    // answers the request itself.
    bool Submit(Task task);

    // Runs every task on the pool and returns once all of them ran: a
    // ParallelRunner. Called on a pool thread (which must not wait for the
    // pool) or once the pool is stopping, it runs them on the calling thread.
    // A task that throws does not stop the others; once all have ended, the
    // first exception is rethrown here.
    void RunAll(std::vector<Task> tasks);

    // Admit one checkpoint shard only if its physical worker is idle.
    // on_idle runs after the lane becomes available, even if the job throws.
    bool TrySubmitTo(size_t owner, Task task, Task on_idle = {});

    struct TaskSize {
        size_t operations = 0;
        size_t bytes = 0;  // Size of the referenced operation array.
    };
    struct OwnerStats {
        size_t operations = 0;
        size_t batches = 0;
        size_t queued_bytes = 0;
        size_t peak_queued_bytes = 0;
        std::chrono::nanoseconds queue_wait{};
    };
    // Optional measurement for the manual checkpoint benchmark.
    void StartOwnerMeasurement();
    bool MeasuresOwners() const {
        return measure_owners_.load(std::memory_order_relaxed);
    }
    std::vector<OwnerStats> GetOwnerStats();

    // Synchronous scatter/gather: tasks[i] runs on physical worker i.
    // Empty tasks are skipped. All accepted tasks finish before an exception
    // is rethrown. Callers must be outside this pool.
    void RunOnOwners(std::vector<Task> tasks,
                     const std::vector<TaskSize>& sizes = {});

    class Reservation {
       public:
        ~Reservation();
        Reservation(const Reservation&) = delete;
        Reservation& operator=(const Reservation&) = delete;
        void RunOnOwners(std::vector<Task> tasks);

       private:
        friend class SimpleHACheckpointServePool;
        explicit Reservation(SimpleHACheckpointServePool& pool) : pool_(pool) {}
        SimpleHACheckpointServePool& pool_;
    };
    // For checkpoint installation. Never wait for a blocked RPC under the
    // sync gate. While reserved, only the holder's local jobs can start.
    std::unique_ptr<Reservation> TryReserveAll();

    // Whether the calling thread is one of the pool's.
    [[nodiscard]] bool OnPoolThread() const;

    [[nodiscard]] size_t threads() const { return threads_.size(); }

   private:
    struct Batch;
    struct Work {
        Task task;
        Task on_idle;
        Batch* batch = nullptr;
    };
    // Batch entries are owned by the synchronous submitter until all workers
    // have replied. Linking them under the pool lock neither copies the tasks
    // nor allocates midway through submission.
    struct Entry {
        Task* task;
        Batch* batch;
        Entry* next = nullptr;
    };
    struct Lane {
        Work slot;
        Entry* head = nullptr;
        Entry* tail = nullptr;
        bool busy = false;
    };
    void Run(size_t index);
    void RunOwnerBatch(std::vector<Task> tasks, const Reservation* reservation,
                       const std::vector<TaskSize>& sizes);
    // Runs `task`, logging what it throws.
    void RunTask(const Task& task) const;
    // RunTask(), keeping the first exception in `failure` (RunAll).
    void RunTaskKeepingFailure(const Task& task,
                               std::exception_ptr& failure) const;

    QueueDepthFn on_queue_depth_;
    const std::string name_;
    std::mutex mutex_;
    std::condition_variable cv_;
    std::deque<Task> queue_;
    bool stopping_{false};
    std::vector<Lane> lanes_;
    const Reservation* reservation_ = nullptr;
    std::atomic<bool> measure_owners_{false};
    std::vector<OwnerStats> stats_;
    std::vector<std::thread> threads_;
};

}  // namespace mooncake::ha::simple_ha
