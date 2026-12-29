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

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <mutex>
#include <set>
#include <stdexcept>
#include <thread>
#include <vector>

namespace mooncake::ha::simple_ha {
namespace {

using Task = SimpleHACheckpointServePool::Task;

TEST(SimpleHACheckpointServePoolTest, RunAllRunsEveryTaskOnThePool) {
    SimpleHACheckpointServePool pool(4, nullptr, "test");
    std::mutex mutex;
    std::set<std::thread::id> threads;
    std::atomic<int> ran{0};
    std::vector<Task> tasks;
    for (int i = 0; i < 100; ++i) {
        tasks.emplace_back([&] {
            {
                std::lock_guard<std::mutex> lock(mutex);
                threads.insert(std::this_thread::get_id());
            }
            EXPECT_TRUE(pool.OnPoolThread());
            ++ran;
        });
    }
    pool.RunAll(std::move(tasks));
    EXPECT_EQ(ran.load(), 100);
    EXPECT_FALSE(threads.contains(std::this_thread::get_id()));
    EXPECT_LE(threads.size(), 4u);
    EXPECT_FALSE(pool.OnPoolThread());
}

// The tasks run at once: each waits until all four started, which only
// returns early if they run on four threads.
TEST(SimpleHACheckpointServePoolTest, RunAllUsesEveryThread) {
    SimpleHACheckpointServePool pool(4, nullptr, "test");
    std::mutex mutex;
    std::condition_variable cv;
    int started = 0;
    bool all_started = false;
    std::vector<Task> tasks;
    for (int i = 0; i < 4; ++i) {
        tasks.emplace_back([&] {
            std::unique_lock<std::mutex> lock(mutex);
            ++started;
            cv.notify_all();
            if (cv.wait_for(lock, std::chrono::seconds(5),
                            [&] { return started == 4; })) {
                all_started = true;
            }
        });
    }
    pool.RunAll(std::move(tasks));
    EXPECT_TRUE(all_started);
}

// A task that waits for the pool would deadlock it: RunAll() called on a
// pool thread runs its tasks there instead.
TEST(SimpleHACheckpointServePoolTest, RunAllOnAPoolThreadRunsInline) {
    SimpleHACheckpointServePool pool(1, nullptr, "test");
    std::atomic<int> ran{0};
    std::vector<Task> outer;
    outer.emplace_back([&] {
        const auto self = std::this_thread::get_id();
        std::vector<Task> inner;
        for (int i = 0; i < 3; ++i) {
            inner.emplace_back([&ran, self] {
                EXPECT_EQ(std::this_thread::get_id(), self);
                ++ran;
            });
        }
        pool.RunAll(std::move(inner));
    });
    pool.RunAll(std::move(outer));
    EXPECT_EQ(ran.load(), 3);
}

// A throwing task does not stop the others; once all have ended, RunAll()
// throws the first exception, as running them one after the other would
// (a WAL replay then pulls its batch again instead of advancing past what
// it did not apply).
TEST(SimpleHACheckpointServePoolTest, RunAllRethrowsOnceEveryTaskEnded) {
    SimpleHACheckpointServePool pool(2, nullptr, "test");
    std::atomic<int> ran{0};
    std::vector<Task> tasks;
    tasks.emplace_back([] { throw std::runtime_error("boom"); });
    tasks.emplace_back([&] { ++ran; });
    tasks.emplace_back([&] { ++ran; });
    EXPECT_THROW(pool.RunAll(std::move(tasks)), std::runtime_error);
    EXPECT_EQ(ran.load(), 2);

    // The same on a pool thread, where the tasks run inline.
    std::atomic<bool> rethrown{false};
    std::vector<Task> outer;
    outer.emplace_back([&] {
        std::vector<Task> inner;
        inner.emplace_back([] { throw std::bad_alloc(); });
        inner.emplace_back([&] { ++ran; });
        try {
            pool.RunAll(std::move(inner));
        } catch (const std::bad_alloc&) {
            rethrown = true;
        }
    });
    pool.RunAll(std::move(outer));
    EXPECT_TRUE(rethrown.load());
    EXPECT_EQ(ran.load(), 3);
}

TEST(SimpleHACheckpointServePoolTest, FixedOwnersAcceptEveryProducer) {
    SimpleHACheckpointServePool shards(2, nullptr);
    SimpleHACheckpointServePool segments(3, nullptr);
    std::thread::id visits[2][3];
    std::vector<Task> producers;
    for (size_t shard = 0; shard < 2; ++shard) {
        producers.emplace_back([&, shard] {
            std::vector<Task> jobs;
            for (size_t owner = 0; owner < 3; ++owner) {
                jobs.emplace_back([&, shard, owner] {
                    visits[shard][owner] = std::this_thread::get_id();
                });
            }
            segments.RunOnOwners(std::move(jobs));
        });
    }
    shards.RunOnOwners(std::move(producers));
    EXPECT_EQ(
        std::set<std::thread::id>(std::begin(visits[0]), std::end(visits[0]))
            .size(),
        3u);
    for (size_t owner = 0; owner < 3; ++owner) {
        EXPECT_EQ(visits[0][owner], visits[1][owner]);
    }
}

TEST(SimpleHACheckpointServePoolTest, MeasuresOnlySubmittedSegmentOperations) {
    SimpleHACheckpointServePool pool(2, nullptr);
    pool.StartOwnerMeasurement();
    pool.RunOnOwners({[] {}, [] {}}, {{3, 24}, {5, 80}});
    pool.RunOnOwners({{}, [] {}}, {{}, {2, 8}});
    auto stats = pool.GetOwnerStats();
    ASSERT_EQ(stats.size(), 2u);
    EXPECT_EQ(stats[0].operations, 3u);
    EXPECT_EQ(stats[1].operations, 7u);
    EXPECT_EQ(stats[1].batches, 2u);
    EXPECT_EQ(stats[1].peak_queued_bytes, 80u);
    EXPECT_EQ(stats[1].queued_bytes, 0u);
}

TEST(SimpleHACheckpointServePoolTest, ReservationRequiresPhysicalIdleWorkers) {
    SimpleHACheckpointServePool pool(2, nullptr);
    std::promise<void> release, idle, fifo;
    auto unblock = release.get_future();
    ASSERT_TRUE(pool.TrySubmitTo(
        1, [&] { unblock.wait(); }, [&] { idle.set_value(); }));
    EXPECT_FALSE(pool.TrySubmitTo(1, [] {}));
    EXPECT_FALSE(pool.TryReserveAll());
    release.set_value();
    idle.get_future().wait();

    auto reserved = pool.TryReserveAll();
    ASSERT_TRUE(reserved);
    EXPECT_FALSE(pool.TrySubmitTo(1, [] {}));
    auto fifo_done = fifo.get_future();
    ASSERT_TRUE(pool.Submit([&] { fifo.set_value(); }));
    bool answered = false;
    EXPECT_THROW(reserved->RunOnOwners({
                     [] { throw std::runtime_error("placement failed"); },
                     [&] { answered = true; },
                 }),
                 std::runtime_error);
    EXPECT_TRUE(answered);  // All siblings have returned before the throw.
    EXPECT_EQ(fifo_done.wait_for(std::chrono::milliseconds(0)),
              std::future_status::timeout);
    reserved.reset();
    EXPECT_EQ(fifo_done.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
}

TEST(SimpleHACheckpointServePoolTest, ReportsTheQueueDepth) {
    std::mutex mutex;
    std::vector<size_t> depths;
    std::condition_variable cv;
    bool release = false;
    {
        SimpleHACheckpointServePool pool(1, [&](size_t depth) {
            std::lock_guard<std::mutex> lock(mutex);
            depths.push_back(depth);
        });
        // The one thread is held, so the next two tasks queue.
        ASSERT_TRUE(pool.Submit([&] {
            std::unique_lock<std::mutex> lock(mutex);
            cv.wait(lock, [&] { return release; });
        }));
        ASSERT_TRUE(pool.Submit([] {}));
        ASSERT_TRUE(pool.Submit([] {}));
        {
            std::lock_guard<std::mutex> lock(mutex);
            release = true;
        }
        cv.notify_all();
    }
    std::lock_guard<std::mutex> lock(mutex);
    ASSERT_FALSE(depths.empty());
    size_t peak = 0;
    for (const size_t depth : depths) {
        peak = std::max(peak, depth);
    }
    EXPECT_GE(peak, 2u);
    EXPECT_EQ(depths.back(), 0u);
}

}  // namespace
}  // namespace mooncake::ha::simple_ha
