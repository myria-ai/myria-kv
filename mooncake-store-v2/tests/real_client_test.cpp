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

// The real client's step 1: its threads, the transfer poller, the reserved
// keys, and the memory segment registered with a (stand-in) master in both
// of the memory engine's forms, across restarts of either side.
#include <unistd.h>

#include <atomic>
#include <condition_variable>
#include <deque>
#include <filesystem>
#include <future>
#include <stdexcept>
#include <thread>

#include <async_simple/coro/SyncAwait.h>
#include <gtest/gtest.h>
#include <ylt/coro_http/coro_http_server.hpp>

#include "dummy/wire.h"
#include "fake_etcd.h"
#include "fake_master.h"
#include "mooncake_v2/local_engine/local_engine_coro.h"
#include "mooncake_v2/master_router/master_router.h"
#include "mooncake_v2/real_client/data_path.h"
#include "mooncake_v2/real_client/disk_tier.h"
#include "mooncake_v2/real_client/peer_leases.h"
#include "mooncake_v2/real_client/real_client.h"
#include "real_client/read_flights.h"
#include "real_client/read_observer.h"
#include "transfer_engine.h"

namespace mooncake::v2::real_client {
namespace {

using namespace std::chrono_literals;
using async_simple::coro::Lazy;
using async_simple::coro::syncAwait;
using testing::FakeEtcd;
using testing::FakeMaster;
namespace le = local_engine;
namespace me = memory_engine;
constexpr uint64_t kMiB = 1ull << 20;

std::unique_ptr<TransferEngine> NewTcpEngine() {
    auto engine = std::make_unique<TransferEngine>(false);
    if (engine->init("P2PHANDSHAKE", "127.0.0.1:12345", "127.0.0.1", 12345) !=
        0) {
        return nullptr;
    }
    if (engine->installTransport("tcp", nullptr) == nullptr) return nullptr;
    return engine;
}

// ------------------------------------------------------------ runtime

TEST(RuntimeTest, WorkerRunsAndResumesOnTheExecutor) {
    IoThreads io(2);
    io.Start();
    WorkerPool workers(2);
    auto* executor = io.executor(1);
    std::thread::id worker_thread, resumed_on, started_on;
    auto task = [&]() -> Lazy<void> {
        started_on = std::this_thread::get_id();
        co_await workers.Run(
            [&] { worker_thread = std::this_thread::get_id(); });
        resumed_on = std::this_thread::get_id();
    };
    syncAwait(task().via(executor));
    EXPECT_NE(worker_thread, started_on);
    EXPECT_EQ(resumed_on, started_on);
    workers.Stop();
    io.Stop();
}

TEST(RuntimeTest, SleeperWakesOnStop) {
    IoThreads io(1);
    io.Start();
    Sleeper sleeper(io.control());
    std::promise<bool> slept;
    auto task = [&]() -> Lazy<void> {
        slept.set_value(co_await sleeper.Sleep(60s));
    };
    task().via(io.control()).start([](auto&&) {});
    std::this_thread::sleep_for(50ms);
    const auto start = std::chrono::steady_clock::now();
    io.control()->schedule([&] { sleeper.Stop(); });
    EXPECT_FALSE(slept.get_future().get());
    EXPECT_LT(std::chrono::steady_clock::now() - start, 5s);
    io.Stop();
}

// Deterministic endpoints of OneShot: Set before co_await resumes inline on
// the executor; co_await before Set stays suspended until Set wakes it back on
// the executor (never on the caller of Set).
TEST(RuntimeTest, OneShotSetBeforeAwaitAndAwaitBeforeSet) {
    IoThreads io(1);
    io.Start();
    auto* executor = io.executor(0);
    std::promise<std::thread::id> io_id_promise;
    executor->schedule(
        [&] { io_id_promise.set_value(std::this_thread::get_id()); });
    const std::thread::id io_thread = io_id_promise.get_future().get();

    auto await_event = [](OneShot* ev, std::thread::id* out) -> Lazy<void> {
        co_await ev->Wait();
        *out = std::this_thread::get_id();
    };

    // Set before await.
    {
        OneShot event;
        event.Set();
        std::thread::id resumed_on{};
        std::promise<void> done;
        await_event(&event, &resumed_on).via(executor).start([&](auto&&) {
            done.set_value();
        });
        done.get_future().wait();
        EXPECT_EQ(resumed_on, io_thread);
    }

    // Await before Set.
    {
        OneShot event;
        std::thread::id resumed_on{};
        std::promise<void> entered, done;
        auto wait_after_enter = [](OneShot* ev, std::promise<void>* entered_p,
                                   std::thread::id* out) -> Lazy<void> {
            entered_p->set_value();
            co_await ev->Wait();
            *out = std::this_thread::get_id();
        };
        auto fut = done.get_future();
        wait_after_enter(&event, &entered, &resumed_on)
            .via(executor)
            .start([&](auto&&) { done.set_value(); });
        entered.get_future().wait();
        EXPECT_EQ(fut.wait_for(10ms), std::future_status::timeout);
        std::thread setter([&] { event.Set(); });
        fut.wait();
        setter.join();
        EXPECT_EQ(resumed_on, io_thread);
    }
    io.Stop();
}

// Set on another thread racing co_await: a persistent setter spins per round
// so Set and await_suspend overlap tightly, and every round waits for both the
// coroutine frame (.start completion) and the setter before destroying locals.
TEST(RuntimeTest, OneShotSetRacingTheAwaitResumesOnTheExecutor) {
    IoThreads io(1);
    io.Start();
    auto* executor = io.executor(0);
    std::promise<std::thread::id> io_id_promise;
    executor->schedule(
        [&] { io_id_promise.set_value(std::this_thread::get_id()); });
    const std::thread::id io_thread = io_id_promise.get_future().get();

    constexpr int kIterations = 5000;
    std::atomic<OneShot*> active{nullptr};
    std::atomic<int> started{0};
    std::atomic<int> set_done{0};
    std::thread setter([&] {
        for (int r = 1; r <= kIterations; ++r) {
            while (started.load(std::memory_order_acquire) < r) {
                std::this_thread::yield();
            }
            active.load(std::memory_order_acquire)->Set();
            set_done.store(r, std::memory_order_release);
        }
    });

    auto task = [](OneShot* ev, std::atomic<int>* started_p, int round,
                   std::thread::id* out) -> Lazy<void> {
        started_p->store(round, std::memory_order_release);
        co_await ev->Wait();
        *out = std::this_thread::get_id();
    };
    for (int r = 1; r <= kIterations; ++r) {
        OneShot event;
        std::thread::id resumed_on{};
        std::promise<void> done;
        active.store(&event, std::memory_order_release);
        task(&event, &started, r, &resumed_on).via(executor).start([&](auto&&) {
            done.set_value();
        });
        done.get_future().wait();
        while (set_done.load(std::memory_order_acquire) < r) {
            std::this_thread::yield();
        }
        // Resumed inline by await_suspend (Set ran first) or scheduled on
        // the executor: either way on the IO thread, never on the setter.
        ASSERT_EQ(resumed_on, io_thread) << "iteration " << r;
    }
    setter.join();
    io.Stop();
}

// ------------------------------------------------- read coalescing observed

// Only the first reader holds an identity in flight, until its guard goes;
// readers meanwhile are told so and hold nothing.
TEST(ReadObserverTest, OnlyTheFirstReaderHoldsAnIdentityInFlight) {
    InflightSet<std::string> set;
    auto [first, first_met] = set.Enter("k");
    EXPECT_FALSE(first_met);
    EXPECT_TRUE(first.leader());
    auto [second, second_met] = set.Enter("k");
    EXPECT_TRUE(second_met);
    EXPECT_FALSE(second.leader());
    auto [follower, follower_met] = set.Enter("k");
    EXPECT_TRUE(follower_met);
    EXPECT_FALSE(follower.leader());
    // The second's read ending changes nothing: the first's goes on.
    second.Release();
    EXPECT_TRUE(set.Enter("k").second);
    // Moved: the moved-from guard takes nothing out, the new one does.
    auto moved = std::move(first);
    first.Release();
    EXPECT_EQ(set.size(), 1u);
    moved.Release();
    EXPECT_EQ(set.size(), 0u);
    // Still holding `follower` does not extend the first leader's window.
    {
        auto [next, next_met] = set.Enter("k");
        EXPECT_FALSE(next_met);
        EXPECT_TRUE(next.leader());
    }
    follower.Release();
    EXPECT_EQ(set.size(), 0u);

    // Move assignment releases the previous identity; self-move is a no-op.
    {
        auto [g1, m1] = set.Enter("k1");
        auto [g2, m2] = set.Enter("k2");
        EXPECT_FALSE(m1);
        EXPECT_FALSE(m2);
        EXPECT_EQ(set.size(), 2u);
        g1 = std::move(g2);
        EXPECT_EQ(set.size(), 1u);
        EXPECT_FALSE(set.Enter("k1").second);
        EXPECT_TRUE(set.Enter("k2").second);
        auto& alias = g1;
        g1 = std::move(alias);
        EXPECT_EQ(set.size(), 1u);
        EXPECT_TRUE(g1.leader());
    }
    EXPECT_EQ(set.size(), 0u);

    // A guard destroyed or released after its InflightSet is a harmless no-op.
    InflightSet<std::string>::Guard stray;
    {
        InflightSet<std::string> gone;
        auto [g, met] = gone.Enter("orphan");
        EXPECT_FALSE(met);
        stray = std::move(g);
    }
    EXPECT_TRUE(stray.leader());
    stray.Release();
    EXPECT_FALSE(stray.leader());
}

// A batch is its values sorted, each length-prefixed: the same values in
// another order are the same batch, keys that join alike are not.
TEST(ReadObserverTest, BatchIdentities) {
    EXPECT_EQ(BatchId(false, {"a", "b"}, {1, 2}),
              BatchId(false, {"b", "a"}, {2, 1}));
    EXPECT_NE(BatchId(false, {"a", "bc"}, {1, 2}),
              BatchId(false, {"ab", "c"}, {1, 2}));
    EXPECT_NE(BatchId(false, {"a"}, {1}), BatchId(false, {"a"}, {2}));
    EXPECT_NE(BatchId(false, {"a"}, {1}), BatchId(true, {"a"}, {1}));
    // Duplicates are preserved, and same-key different-size entries sort by
    // size.
    EXPECT_NE(BatchId(false, {"a", "a"}, {1, 1}), BatchId(false, {"a"}, {1}));
    EXPECT_EQ(BatchId(false, {"a", "a"}, {2, 1}),
              BatchId(false, {"a", "a"}, {1, 2}));
    const std::string with_nul_k("t\0k", 3);
    const std::string with_nul_j("t\0j", 3);
    EXPECT_NE(BatchId(false, {with_nul_k}, {1}), BatchId(false, {"t"}, {1}));
    EXPECT_NE(BatchId(false, {with_nul_k}, {1}),
              BatchId(false, {with_nul_j}, {1}));
}

TEST(ReadObserverTest, CountsByValueAndByBatch) {
    ReadObserver o;
    ObservedReads first;
    auto a = o.Enter(false, {"k1", "k2"}, {10, 20}, first);
    EXPECT_EQ(first.keys, 2u);
    EXPECT_EQ(first.bytes, 30u);
    EXPECT_EQ(first.dup_keys, 0u);
    EXPECT_EQ(first.dup_batch_keys, 0u);
    // The same values in another order: each value and the batch met.
    ObservedReads same;
    auto b = o.Enter(false, {"k2", "k1"}, {20, 10}, same);
    EXPECT_EQ(same.dup_keys, 2u);
    EXPECT_EQ(same.dup_bytes, 30u);
    EXPECT_EQ(same.dup_batch_keys, 2u);
    EXPECT_EQ(same.dup_batch_bytes, 30u);
    // One value more: its values met, not its batch.
    ObservedReads more;
    auto c = o.Enter(false, {"k1", "k2", "k3"}, {10, 20, 30}, more);
    EXPECT_EQ(more.dup_keys, 2u);
    EXPECT_EQ(more.dup_bytes, 30u);
    EXPECT_EQ(more.dup_batch_keys, 0u);
    // Another host's disk, or another size: not the same values.
    ObservedReads remote;
    auto d = o.Enter(true, {"k1", "k2"}, {10, 20}, remote);
    EXPECT_EQ(remote.dup_keys, 0u);
    EXPECT_EQ(remote.dup_batch_keys, 0u);
    ObservedReads resized;
    auto e = o.Enter(false, {"k1"}, {11}, resized);
    EXPECT_EQ(resized.dup_keys, 0u);
    // A value twice in one batch meets its first.
    ObservedReads twice;
    auto f = o.Enter(false, {"k9", "k9"}, {5, 5}, twice);
    EXPECT_EQ(twice.keys, 2u);
    EXPECT_EQ(twice.dup_keys, 1u);
    // Held by the leaders only: k1, k2, k3, remote k1, k2, k1 of 11, k9;
    // the batches of a, c, d, e, f.
    EXPECT_EQ(o.values_in_flight(), 7u);
    EXPECT_EQ(o.batches_in_flight(), 5u);
    // Nothing entered for an empty batch.
    ObservedReads none;
    auto g = o.Enter(false, {}, {}, none);
    EXPECT_EQ(none.keys, 0u);
    EXPECT_EQ(o.batches_in_flight(), 5u);
    a = {};
    b = {};
    c = {};
    d = {};
    e = {};
    f = {};
    EXPECT_EQ(o.values_in_flight(), 0u);
    EXPECT_EQ(o.batches_in_flight(), 0u);
}

// LocalEngine wrapper that holds SubmitGet calls in FIFO order when gated, for
// deterministic overlap and window-boundary assertions.
class GatedLocalEngine : public le::LocalEngine {
   public:
    explicit GatedLocalEngine(std::unique_ptr<le::LocalEngine> inner)
        : inner_(std::move(inner)) {}
    ~GatedLocalEngine() override { ReleaseAll(); }

    void SetGated(bool gated) {
        std::lock_guard lock(mutex_);
        gated_ = gated;
    }
    void SetSubmitGetHook(
        std::function<void(const std::vector<le::GetItem>&)> hook) {
        std::lock_guard lock(mutex_);
        submit_get_hook_ = std::move(hook);
    }
    bool WaitPending(size_t count, std::chrono::milliseconds timeout = 5s) {
        std::unique_lock lock(mutex_);
        return cv_.wait_for(lock, timeout,
                            [&] { return pending_.size() >= count; });
    }
    bool ReleaseOne() {
        Pending p;
        {
            std::lock_guard lock(mutex_);
            if (pending_.empty()) return false;
            p = std::move(pending_.front());
            pending_.pop_front();
        }
        inner_->SubmitGet(std::move(p.items), p.priority,
                          std::move(p.item_done), std::move(p.done));
        return true;
    }
    void ReleaseAll() {
        std::deque<Pending> all;
        {
            std::lock_guard lock(mutex_);
            all.swap(pending_);
        }
        for (auto& p : all) {
            inner_->SubmitGet(std::move(p.items), p.priority,
                              std::move(p.item_done), std::move(p.done));
        }
    }

    tl::expected<void, ErrorCode> Open(
        const le::Options& options, le::EvictionListener* listener) override {
        return inner_->Open(options, listener);
    }
    void Close() override {
        SetGated(false);
        ReleaseAll();
        inner_->Close();
    }
    void SubmitPut(std::vector<le::PutItem> items, le::Priority priority,
                   le::PutDoneWithLocation done) override {
        inner_->SubmitPut(std::move(items), priority, std::move(done));
    }
    void SubmitGet(std::vector<le::GetItem> items, le::Priority priority,
                   le::GetItemDone item_done, le::GetDone done) override {
        submit_get_calls_.fetch_add(1, std::memory_order_relaxed);
        std::function<void(const std::vector<le::GetItem>&)> hook;
        {
            std::lock_guard lock(mutex_);
            hook = submit_get_hook_;
        }
        if (hook) hook(items);
        {
            std::lock_guard lock(mutex_);
            if (gated_) {
                pending_.push_back({std::move(items), priority,
                                    std::move(item_done), std::move(done)});
                cv_.notify_all();
                return;
            }
        }
        inner_->SubmitGet(std::move(items), priority, std::move(item_done),
                          std::move(done));
    }
    size_t submit_get_calls() const {
        return submit_get_calls_.load(std::memory_order_relaxed);
    }
    void SubmitDelete(std::vector<std::string> keys,
                      le::DeleteDone done) override {
        inner_->SubmitDelete(std::move(keys), std::move(done));
    }
    void SubmitScan(le::ScanSink sink, le::ScanDone done) override {
        inner_->SubmitScan(std::move(sink), std::move(done));
    }
    void SubmitClear(le::ClearDone done) override {
        inner_->SubmitClear(std::move(done));
    }
    void SetBucketObserver(le::BucketObserver* observer) override {
        inner_->SetBucketObserver(observer);
    }
    void SubmitListBuckets(le::BucketSink sink,
                           le::ListBucketsDone done) override {
        inner_->SubmitListBuckets(std::move(sink), std::move(done));
    }
    void SubmitReadBucketRange(uint64_t bucket_id, uint32_t seal_tag,
                               std::vector<le::BucketRange> ranges,
                               le::Priority priority,
                               le::ReadBucketRangeDone done) override {
        inner_->SubmitReadBucketRange(bucket_id, seal_tag, std::move(ranges),
                                      priority, std::move(done));
    }
    le::Stats GetStats() const override { return inner_->GetStats(); }
    le::BatchHint GetBatchHint() const override {
        return inner_->GetBatchHint();
    }
    uint64_t ReadCapacity(uint64_t value_size) const override {
        return inner_->ReadCapacity(value_size);
    }
    uint64_t ZeroCopyAlignment() const override {
        return inner_->ZeroCopyAlignment();
    }

   private:
    struct Pending {
        std::vector<le::GetItem> items;
        le::Priority priority = le::Priority::kP0;
        le::GetItemDone item_done;
        le::GetDone done;
    };
    std::unique_ptr<le::LocalEngine> inner_;
    mutable std::mutex mutex_;
    std::condition_variable cv_;
    bool gated_ = false;
    std::function<void(const std::vector<le::GetItem>&)> submit_get_hook_;
    std::deque<Pending> pending_;
    std::atomic<size_t> submit_get_calls_{0};
};

TEST(ReadObserverTest, DataPathLocalDiskDeterministicOverlap) {
    FakeMaster master;
    ASSERT_TRUE(master.Start());
    auto router =
        master_router::MasterRouter::Create(master.address(), "c", 2s);
    ASSERT_TRUE(router);

    auto inner = le::CreateLocalEngine("memory");
    ASSERT_TRUE(inner.has_value());
    GatedLocalEngine engine(std::move(*inner));
    le::Options eo;
    eo.capacity_bytes = 4 * kMiB;
    ASSERT_TRUE(engine.Open(eo, nullptr).has_value());

    const lm::Uuid cid{42, 7};
    std::vector<char> v1(4096, 'A'), v2(8192, 'B');
    auto put = syncAwait(le::Put(engine,
                                 {{.key = DiskTier::StorageKey("default", "k1"),
                                   .value = {{v1.data(), v1.size()}}},
                                  {.key = DiskTier::StorageKey("default", "k2"),
                                   .value = {{v2.data(), v2.size()}}}},
                                 le::Priority::kP1));
    ASSERT_EQ(put[0], ErrorCode::OK);
    ASSERT_EQ(put[1], ErrorCode::OK);

    auto disk_rep = [&](uint64_t id, uint64_t size) {
        return lm::ReplicaDescriptor{
            .id = id,
            .descriptor_variant =
                lm::LocalDiskDescriptor{.client_id = cid,
                                        .object_size = size,
                                        .transport_endpoint = "127.0.0.1:9"},
            .status = lm::ReplicaStatus::COMPLETE};
    };
    master.AddObject("k1", disk_rep(1, v1.size()));
    master.AddObject("k2", disk_rep(2, v2.size()));
    master.AddObject("missing", disk_rep(3, 4096));

    IoThreads io(2);
    io.Start();
    WorkerPool write_workers(1), read_workers(1);
    DataPath::Options opts;
    opts.read_coalesce = ReadCoalesceMode::kObserve;
    DataPath data(opts, &io, &write_workers, &read_workers,
                  /*poller=*/nullptr, /*engine=*/nullptr, router.get(), cid,
                  /*memory=*/nullptr, &engine, /*read_staging=*/nullptr);

    engine.SetGated(true);
    std::vector<char> b1a(4096), b1b(8192), b2a(8192), b2b(4096), b3(4096),
        b4a(4096), b4b(8192);
    std::promise<DataPath::Results<int64_t>> p1, p2, p3, p4;

    // 1. Leader batch {k1, k2}.
    data.Get({"k1", "k2"},
             {{{b1a.data(), b1a.size()}}, {{b1b.data(), b1b.size()}}})
        .via(io.executor(0))
        .start([&](auto&& r) { p1.set_value(std::move(r.value())); });
    ASSERT_TRUE(engine.WaitPending(1));
    auto st = data.GetStats();
    EXPECT_EQ(st.observed_local_disk.keys, 2u);
    EXPECT_EQ(st.observed_local_disk.bytes, 12288u);
    EXPECT_EQ(st.observed_local_disk.dup_keys, 0u);
    EXPECT_EQ(st.observed_local_disk.dup_batch_keys, 0u);
    EXPECT_EQ(st.observed_values_in_flight, 2u);
    EXPECT_EQ(st.observed_batches_in_flight, 1u);

    // 2. Follower batch {k2, k1}: overlaps both values and whole batch.
    data.Get({"k2", "k1"},
             {{{b2a.data(), b2a.size()}}, {{b2b.data(), b2b.size()}}})
        .via(io.executor(1))
        .start([&](auto&& r) { p2.set_value(std::move(r.value())); });
    ASSERT_TRUE(engine.WaitPending(2));
    st = data.GetStats();
    EXPECT_EQ(st.observed_local_disk.keys, 4u);
    EXPECT_EQ(st.observed_local_disk.dup_keys, 2u);
    EXPECT_EQ(st.observed_local_disk.dup_bytes, 12288u);
    EXPECT_EQ(st.observed_local_disk.dup_batch_keys, 2u);
    EXPECT_EQ(st.observed_local_disk.dup_batch_bytes, 12288u);

    // 3. Subset batch {k1}: overlaps value k1, becomes leader of batch {k1}.
    data.Get({"k1"}, {{{b3.data(), b3.size()}}})
        .via(io.executor(0))
        .start([&](auto&& r) { p3.set_value(std::move(r.value())); });
    ASSERT_TRUE(engine.WaitPending(3));
    st = data.GetStats();
    EXPECT_EQ(st.observed_local_disk.keys, 5u);
    EXPECT_EQ(st.observed_local_disk.dup_keys, 3u);
    EXPECT_EQ(st.observed_local_disk.dup_bytes, 16384u);
    EXPECT_EQ(st.observed_local_disk.dup_batch_keys, 2u);
    EXPECT_EQ(st.observed_local_disk.dup_batch_bytes, 12288u);
    EXPECT_EQ(st.observed_values_in_flight, 2u);
    EXPECT_EQ(st.observed_batches_in_flight, 2u);

    // 4. Release leader #1 while followers #2 and #3 stay paused: values k1/k2
    // and batch {k1, k2} leave flight; only #3's batch {k1} remains.
    ASSERT_TRUE(engine.ReleaseOne());
    auto r1 = p1.get_future().get();
    ASSERT_TRUE(r1[0].has_value() && r1[1].has_value());
    EXPECT_EQ(std::memcmp(b1a.data(), v1.data(), v1.size()), 0);
    EXPECT_EQ(std::memcmp(b1b.data(), v2.data(), v2.size()), 0);
    st = data.GetStats();
    EXPECT_EQ(st.observed_values_in_flight, 0u);
    EXPECT_EQ(st.observed_batches_in_flight, 1u);

    // 5. #4 {k1, k2} while #2/#3 are still paused meets no overlap.
    data.Get({"k1", "k2"},
             {{{b4a.data(), b4a.size()}}, {{b4b.data(), b4b.size()}}})
        .via(io.executor(1))
        .start([&](auto&& r) { p4.set_value(std::move(r.value())); });
    ASSERT_TRUE(engine.WaitPending(3));
    st = data.GetStats();
    EXPECT_EQ(st.observed_local_disk.keys, 7u);
    EXPECT_EQ(st.observed_local_disk.dup_keys, 3u);
    EXPECT_EQ(st.observed_local_disk.dup_batch_keys, 2u);

    engine.SetGated(false);
    engine.ReleaseAll();
    auto r2 = p2.get_future().get();
    auto r3 = p3.get_future().get();
    auto r4 = p4.get_future().get();
    ASSERT_TRUE(r2[0].has_value() && r2[1].has_value());
    ASSERT_TRUE(r3[0].has_value());
    ASSERT_TRUE(r4[0].has_value() && r4[1].has_value());
    EXPECT_EQ(std::memcmp(b2a.data(), v2.data(), v2.size()), 0);
    EXPECT_EQ(std::memcmp(b2b.data(), v1.data(), v1.size()), 0);
    EXPECT_EQ(std::memcmp(b3.data(), v1.data(), v1.size()), 0);
    EXPECT_EQ(std::memcmp(b4a.data(), v1.data(), v1.size()), 0);
    EXPECT_EQ(std::memcmp(b4b.data(), v2.data(), v2.size()), 0);
    st = data.GetStats();
    EXPECT_EQ(st.observed_values_in_flight, 0u);
    EXPECT_EQ(st.observed_batches_in_flight, 0u);

    // 6. Missing key leaves nothing in flight.
    std::vector<char> bmiss(4096);
    auto rmiss =
        syncAwait(data.Get({"missing"}, {{{bmiss.data(), bmiss.size()}}})
                      .via(io.executor(0)));
    ASSERT_FALSE(rmiss[0].has_value());
    EXPECT_EQ(rmiss[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    st = data.GetStats();
    EXPECT_EQ(st.observed_local_disk.keys, 8u);
    EXPECT_EQ(st.observed_values_in_flight, 0u);
    EXPECT_EQ(st.observed_batches_in_flight, 0u);

    data.Stop();
    engine.Close();
    router.reset();
    master.Stop();
    read_workers.Stop();
    write_workers.Stop();
    io.Stop();
}

// -------------------------------------------- read coalescing (whole-batch)

TEST(ReadFlightsTest, LeaderAndMultiExecutorWaiters) {
    IoThreads io(3);
    io.Start();
    std::array<std::thread::id, 3> exec_ids{};
    for (size_t i = 0; i < 3; ++i) {
        std::promise<std::thread::id> p;
        io.executor(i)->schedule(
            [&] { p.set_value(std::this_thread::get_id()); });
        exec_ids[i] = p.get_future().get();
    }

    ReadFlights<std::string, int, int*> flights;
    auto leader = flights.Acquire("batch1", nullptr, {"k1", "k2"});
    ASSERT_TRUE(leader.IsLeader());
    EXPECT_EQ(flights.size(), 1u);
    EXPECT_EQ(flights.member_index_size(), 2u);

    std::array<int, 3> targets{0, 0, 0};
    std::array<std::thread::id, 3> resumed{};
    std::array<std::optional<int>, 3> results{};
    std::array<std::promise<void>, 3> done{};
    using Ticket = ReadFlights<std::string, int, int*>::Ticket;
    auto wait_fn = [](Ticket t, std::thread::id* tid,
                      std::optional<int>* out) -> Lazy<void> {
        *out = co_await t.Wait();
        *tid = std::this_thread::get_id();
    };
    for (size_t i = 0; i < 3; ++i) {
        auto w = flights.Acquire("batch1", &targets[i]);
        ASSERT_FALSE(w.IsLeader());
        wait_fn(std::move(w), &resumed[i], &results[i])
            .via(io.executor(i))
            .start([&, i](auto&&) { done[i].set_value(); });
    }
    EXPECT_EQ(flights.waiters_in_flight(), 3u);

    auto payloads = leader.Retire();
    EXPECT_EQ(flights.size(), 0u);
    EXPECT_EQ(flights.member_index_size(), 0u);
    ASSERT_EQ(payloads.size(), 3u);
    // After Retire, a new Acquire becomes a fresh leader.
    auto next_leader = flights.Acquire("batch1", nullptr, {"k1"});
    EXPECT_TRUE(next_leader.IsLeader());
    EXPECT_TRUE(next_leader.Retire().empty());  // empty Retire closes flight
    EXPECT_FALSE(next_leader.IsLeader());
    next_leader.Publish(999);  // no-op
    EXPECT_EQ(flights.size(), 0u);

    for (int* ptr : payloads) *ptr = 77;
    leader.Publish(42);
    for (size_t i = 0; i < 3; ++i) {
        done[i].get_future().wait();
        EXPECT_EQ(resumed[i], exec_ids[i]);
        EXPECT_EQ(results[i], 42);
        EXPECT_EQ(targets[i], 77);
    }
    EXPECT_EQ(flights.waiters_in_flight(), 0u);

    // Leader destroyed without Publish automatically abandons waiters.
    {
        auto w = [&] {
            auto l = flights.Acquire("abandoned", nullptr, {"ka"});
            EXPECT_TRUE(l.IsLeader());
            return flights.Acquire("abandoned", nullptr);
        }();
        auto r = syncAwait(w.Wait().via(io.executor(0)));
        EXPECT_FALSE(r.has_value());
    }
    EXPECT_EQ(flights.size(), 0u);
    EXPECT_EQ(flights.member_index_size(), 0u);
    EXPECT_EQ(flights.waiters_in_flight(), 0u);
    io.Stop();
}

TEST(ReadFlightsTest, DetachMembersAndClear) {
    IoThreads io(1);
    io.Start();
    ReadFlights<std::string, int> flights;

    // DetachMembers: only flights containing a written key are detached;
    // already-joined waiters still get results and old leaders do not erase
    // newly registered leaders.
    auto la = flights.Acquire("ba", {}, {"k1", "k2"});
    auto lb = flights.Acquire("bb", {}, {"k2", "k3"});
    auto lc = flights.Acquire("bc", {}, {"k4"});
    auto wa = flights.Acquire("ba", {});
    flights.DetachMembers([](auto&& detach) {
        std::string key = "k2";
        detach(key);
    });
    EXPECT_EQ(flights.size(), 1u);
    EXPECT_EQ(flights.member_index_size(), 1u);
    // ba and bb are now detached; bc still accepts waiters.
    auto la_new = flights.Acquire("ba", {}, {"k1", "k2"});
    EXPECT_TRUE(la_new.IsLeader());
    auto wc = flights.Acquire("bc", {});
    EXPECT_FALSE(wc.IsLeader());
    la.Publish(1);
    EXPECT_EQ(syncAwait(wa.Wait().via(io.executor(0))), 1);
    EXPECT_EQ(flights.size(), 2u);  // la_new and lc untouched
    auto wa_new = flights.Acquire("ba", {});
    EXPECT_FALSE(wa_new.IsLeader());
    lb.Abandon();
    la_new.Publish(2);
    EXPECT_EQ(syncAwait(wa_new.Wait().via(io.executor(0))), 2);
    lc.Publish(3);
    EXPECT_EQ(syncAwait(wc.Wait().via(io.executor(0))), 3);
    EXPECT_EQ(flights.size(), 0u);
    EXPECT_EQ(flights.member_index_size(), 0u);

    // Clear(): detaches all while keeping already-joined waiters intact.
    auto lx = flights.Acquire("bx", {}, {"kx"});
    auto wx = flights.Acquire("bx", {});
    EXPECT_TRUE(flights.has_indexed_members());
    flights.Clear();
    EXPECT_FALSE(flights.has_indexed_members());
    EXPECT_EQ(flights.size(), 0u);
    EXPECT_EQ(flights.member_index_size(), 0u);
    lx.Publish(9);
    EXPECT_EQ(syncAwait(wx.Wait().via(io.executor(0))), 9);
    EXPECT_EQ(flights.waiters_in_flight(), 0u);

    // DetachMembers(): skips callback when empty; detaches 0-waiter leaders
    // under one lock when indexed.
    bool callback_ran = false;
    flights.DetachMembers([&](auto&&) { callback_ran = true; });
    EXPECT_FALSE(callback_ran);

    auto lm1 = flights.Acquire("bm1", {}, {"km1", "km2"});
    auto lm2 = flights.Acquire("bm2", {}, {"km3"});
    EXPECT_EQ(flights.waiters_in_flight(), 0u);
    EXPECT_TRUE(flights.has_indexed_members());
    flights.DetachMembers([&](auto&& detach) {
        callback_ran = true;
        std::string buf;
        for (const char* k : {"km1", "km3", "km_missing"}) {
            buf = k;
            detach(buf);
        }
    });
    EXPECT_TRUE(callback_ran);
    EXPECT_FALSE(flights.has_indexed_members());
    EXPECT_EQ(flights.size(), 0u);
    auto lm1_new = flights.Acquire("bm1", {}, {"km1", "km2"});
    EXPECT_TRUE(lm1_new.IsLeader());
    lm1.Abandon();
    lm2.Abandon();
    lm1_new.Abandon();
    EXPECT_FALSE(flights.has_indexed_members());
    io.Stop();
}

struct CountingThrowHash {
    static inline std::atomic<int> b1_remaining{0};
    size_t operator()(const std::string& s) const {
        if (s == "b1") {
            int r = b1_remaining.load(std::memory_order_relaxed);
            if (r > 0 && b1_remaining.fetch_sub(1) == 1) {
                throw std::bad_alloc();
            }
        }
        return std::hash<std::string>{}(s);
    }
};

TEST(ReadFlightsTest, AcquireExceptionRollsBackMemberIndex) {
    // Seed an entry so active is non-empty (ensuring active.find() hashes "b1"
    // once and active.emplace() hashes "b1" a second time, after by_member has
    // already been populated).
    ReadFlights<std::string, int, std::monostate, CountingThrowHash> throwing;
    CountingThrowHash::b1_remaining.store(0);
    auto seed = throwing.Acquire("seed", {}, {});
    CountingThrowHash::b1_remaining.store(2);
    EXPECT_THROW(throwing.Acquire("b1", {}, {"k1", "k2"}), std::bad_alloc);
    EXPECT_EQ(throwing.size(), 1u);  // only seed remains
    EXPECT_EQ(throwing.member_index_size(), 0u);
    EXPECT_FALSE(throwing.has_indexed_members());
    // Must not touch any dangling Flight* in by_member.
    throwing.DetachMembers([](auto&& detach) {
        std::string key = "k1";
        detach(key);
    });
    CountingThrowHash::b1_remaining.store(0);
    auto l = throwing.Acquire("b1", {}, {"k1", "k2"});
    EXPECT_TRUE(l.IsLeader());
    EXPECT_TRUE(throwing.has_indexed_members());
    l.Abandon();
    seed.Abandon();
    EXPECT_FALSE(throwing.has_indexed_members());
    EXPECT_EQ(throwing.size(), 0u);
}

TEST(ReadFlightsTest, LeaveBeforeAfterRetireAndCrossJoinCleanup) {
    IoThreads io(2);
    io.Start();
    using Flights = ReadFlights<std::string, int, int*>;
    Flights flights;

    // 1. Leave before Retire withdraws immediately; payload not taken and
    // poisoned buffer stays untouched when leader completes.
    std::vector<char> buf_left(16, 0), buf_stay(16, 0);
    auto l = flights.Acquire("k", nullptr);
    auto w_left = flights.Acquire("k", reinterpret_cast<int*>(buf_left.data()));
    auto w_stay = flights.Acquire("k", reinterpret_cast<int*>(buf_stay.data()));
    syncAwait(w_left.Leave().via(io.executor(0)));
    std::memset(buf_left.data(), 0xdd, buf_left.size());
    auto taken = l.Retire();
    ASSERT_EQ(taken.size(), 1u);
    EXPECT_EQ(taken[0], reinterpret_cast<int*>(buf_stay.data()));

    // 2. Leave AFTER Retire (kTaken) blocks until leader calls Publish/Abandon.
    std::promise<void> leave_done;
    auto leave_fut = leave_done.get_future();
    auto do_leave = [](Flights::Ticket t) -> Lazy<void> { co_await t.Leave(); };
    do_leave(std::move(w_stay)).via(io.executor(1)).start([&](auto&&) {
        leave_done.set_value();
    });
    EXPECT_EQ(leave_fut.wait_for(15ms), std::future_status::timeout);
    *taken[0] = 55;
    l.Publish(1);
    leave_fut.wait();
    EXPECT_EQ(*reinterpret_cast<int*>(buf_stay.data()), 55);
    for (char c : buf_left) EXPECT_EQ(c, '\xdd');
    std::memset(buf_stay.data(), 0xee, buf_stay.size());
    EXPECT_EQ(flights.waiters_in_flight(), 0u);

    // 3. Leader throws after Retire and before Publish: destructor abandons
    // both Wait() and Leave() waiters.
    {
        int s1 = 0, s2 = 0;
        Flights::Ticket w_wait, w_leave;
        try {
            auto lt = flights.Acquire("throw_after_retire", nullptr, {"kt"});
            w_wait = flights.Acquire("throw_after_retire", &s1);
            w_leave = flights.Acquire("throw_after_retire", &s2);
            EXPECT_EQ(lt.Retire().size(), 2u);
            throw std::runtime_error("boom between retire and publish");
        } catch (const std::runtime_error&) {
        }
        EXPECT_FALSE(syncAwait(w_wait.Wait().via(io.executor(0))).has_value());
        syncAwait(w_leave.Leave().via(io.executor(1)));
        EXPECT_EQ(flights.size(), 0u);
        EXPECT_EQ(flights.member_index_size(), 0u);
        EXPECT_EQ(flights.waiters_in_flight(), 0u);
    }

    // 4. Tickets outliving ReadFlights still wake cleanly.
    {
        std::optional<Flights::Ticket> tl, tw;
        {
            Flights tmp;
            tl = tmp.Acquire("orphan", nullptr);
            tw = tmp.Acquire("orphan", nullptr);
        }
        tl->Publish(123);
        EXPECT_EQ(syncAwait(tw->Wait().via(io.executor(0))), 123);
    }

    // 5. Cross-join cleanup after both leaders Retire: Abandon first, then
    // Leave, must never deadlock (read-coalescing.md 5.5).
    {
        auto la = flights.Acquire("A", nullptr);
        auto lb = flights.Acquire("B", nullptr);
        auto wb = flights.Acquire("B", nullptr);  // held by batch 1
        auto wa = flights.Acquire("A", nullptr);  // held by batch 2
        EXPECT_EQ(la.Retire().size(), 1u);
        EXPECT_EQ(lb.Retire().size(), 1u);
        std::promise<void> d1, d2;
        auto cleanup = [](Flights::Ticket lead,
                          Flights::Ticket wait) -> Lazy<void> {
            lead.Abandon();
            co_await wait.Leave();
        };
        cleanup(std::move(la), std::move(wb))
            .via(io.executor(0))
            .start([&](auto&&) { d1.set_value(); });
        cleanup(std::move(lb), std::move(wa))
            .via(io.executor(1))
            .start([&](auto&&) { d2.set_value(); });
        ASSERT_EQ(d1.get_future().wait_for(5s), std::future_status::ready);
        ASSERT_EQ(d2.get_future().wait_for(5s), std::future_status::ready);
    }
    EXPECT_EQ(flights.size(), 0u);
    EXPECT_EQ(flights.waiters_in_flight(), 0u);
    io.Stop();
}

TEST(ReadCoalesceTest, LocalDiskWholeBatchCoalescingAndEdgeCases) {
    FakeMaster master;
    ASSERT_TRUE(master.Start());
    auto router =
        master_router::MasterRouter::Create(master.address(), "c", 2s);
    ASSERT_TRUE(router);

    auto inner = le::CreateLocalEngine("memory");
    ASSERT_TRUE(inner.has_value());
    GatedLocalEngine engine(std::move(*inner));
    le::Options eo;
    eo.capacity_bytes = 4 * kMiB;
    ASSERT_TRUE(engine.Open(eo, nullptr).has_value());

    const lm::Uuid cid{42, 9};
    std::vector<char> v1(4096), v2(8192), v3(2048);
    for (size_t i = 0; i < v1.size(); ++i)
        v1[i] = static_cast<char>((i * 7) & 0xff);
    for (size_t i = 0; i < v2.size(); ++i)
        v2[i] = static_cast<char>((i * 13 + 3) & 0xff);
    for (size_t i = 0; i < v3.size(); ++i)
        v3[i] = static_cast<char>((i * 5 + 1) & 0xff);
    auto put = syncAwait(le::Put(engine,
                                 {{.key = DiskTier::StorageKey("default", "k1"),
                                   .value = {{v1.data(), v1.size()}},
                                   .meta = {}},
                                  {.key = DiskTier::StorageKey("default", "k2"),
                                   .value = {{v2.data(), v2.size()}},
                                   .meta = {}},
                                  {.key = DiskTier::StorageKey("default", "k3"),
                                   .value = {{v3.data(), v3.size()}},
                                   .meta = {}}},
                                 le::Priority::kP1));
    for (auto ec : put) ASSERT_EQ(ec, ErrorCode::OK);

    auto disk_rep = [&](uint64_t id, uint64_t size) {
        return lm::ReplicaDescriptor{
            .id = id,
            .descriptor_variant =
                lm::LocalDiskDescriptor{.client_id = cid,
                                        .object_size = size,
                                        .transport_endpoint = "127.0.0.1:9"},
            .status = lm::ReplicaStatus::COMPLETE};
    };
    master.AddObject("k1", disk_rep(1, v1.size()));
    master.AddObject("k2", disk_rep(2, v2.size()));
    master.AddObject("k3", disk_rep(3, v3.size()));
    master.AddObject("missing", disk_rep(4, 4096));

    IoThreads io(2);
    io.Start();
    WorkerPool write_workers(1), read_workers(2);
    ClientMetrics metrics;
    DataPath::Options opts;
    opts.read_coalesce = ReadCoalesceMode::kOn;
    opts.metrics = &metrics;
    DataPath data(opts, &io, &write_workers, &read_workers,
                  /*poller=*/nullptr, /*engine=*/nullptr, router.get(), cid,
                  /*memory=*/nullptr, &engine, /*read_staging=*/nullptr);
    EXPECT_TRUE(metrics.get_coalesced.on);
    EXPECT_FALSE(metrics.get_observed.on);

    // 1. Three concurrent reads of {k1, k2}: reversed order, multi-part
    // unaligned slices, and oversized buffer with canary byte 0xCC.
    engine.SetGated(true);
    std::vector<char> l_k1(4096, 0), l_k2(8192, 0);
    std::vector<char> w1_k2_a(3000, 0), w1_k2_b(5192 + 64, '\xcc');
    std::vector<char> w1_k1_a(1000, 0), w1_k1_b(3096 + 32, '\xcc');
    std::vector<char> w2_k1(4096, 0), w2_k2(8192, 0);
    std::promise<DataPath::Results<int64_t>> p1, p2, p3;

    data.Get({"k1", "k2"},
             {{{l_k1.data(), l_k1.size()}}, {{l_k2.data(), l_k2.size()}}})
        .via(io.executor(0))
        .start([&](auto&& r) { p1.set_value(std::move(r.value())); });
    ASSERT_TRUE(engine.WaitPending(1));

    data.Get({"k2", "k1"}, {{{w1_k2_a.data(), w1_k2_a.size()},
                             {w1_k2_b.data(), w1_k2_b.size()}},
                            {{w1_k1_a.data(), w1_k1_a.size()},
                             {w1_k1_b.data(), w1_k1_b.size()}}})
        .via(io.executor(1))
        .start([&](auto&& r) { p2.set_value(std::move(r.value())); });
    data.Get({"k1", "k2"},
             {{{w2_k1.data(), w2_k1.size()}}, {{w2_k2.data(), w2_k2.size()}}})
        .via(io.executor(0))
        .start([&](auto&& r) { p3.set_value(std::move(r.value())); });
    ASSERT_TRUE(master.WaitFor(
        [&] { return data.GetStats().coalesce_waiters_in_flight == 2u; }));
    EXPECT_EQ(engine.submit_get_calls(), 1u);

    // Subset {k1} does NOT join whole-batch {k1, k2}.
    std::vector<char> sub_k1(4096, 0);
    std::promise<DataPath::Results<int64_t>> psub;
    data.Get({"k1"}, {{{sub_k1.data(), sub_k1.size()}}})
        .via(io.executor(1))
        .start([&](auto&& r) { psub.set_value(std::move(r.value())); });
    ASSERT_TRUE(engine.WaitPending(2));
    EXPECT_EQ(engine.submit_get_calls(), 2u);

    ASSERT_TRUE(engine.ReleaseOne());  // releases leader {k1, k2}
    auto r1 = p1.get_future().get();
    auto r2 = p2.get_future().get();
    auto r3 = p3.get_future().get();
    ASSERT_TRUE(r1[0] && r1[1] && r2[0] && r2[1] && r3[0] && r3[1]);
    EXPECT_EQ(std::memcmp(l_k1.data(), v1.data(), v1.size()), 0);
    EXPECT_EQ(std::memcmp(l_k2.data(), v2.data(), v2.size()), 0);
    EXPECT_EQ(std::memcmp(w1_k2_a.data(), v2.data(), 3000), 0);
    EXPECT_EQ(std::memcmp(w1_k2_b.data(), v2.data() + 3000, 5192), 0);
    EXPECT_EQ(w1_k2_b[5192], '\xcc');  // trailing canary untouched
    EXPECT_EQ(std::memcmp(w1_k1_a.data(), v1.data(), 1000), 0);
    EXPECT_EQ(std::memcmp(w1_k1_b.data(), v1.data() + 1000, 3096), 0);
    EXPECT_EQ(w1_k1_b[3096], '\xcc');
    EXPECT_EQ(std::memcmp(w2_k1.data(), v1.data(), v1.size()), 0);
    EXPECT_EQ(std::memcmp(w2_k2.data(), v2.data(), v2.size()), 0);

    ASSERT_TRUE(engine.ReleaseOne());  // releases subset {k1}
    auto rsub = psub.get_future().get();
    ASSERT_TRUE(rsub[0]);
    EXPECT_EQ(std::memcmp(sub_k1.data(), v1.data(), v1.size()), 0);

    auto st = data.GetStats();
    EXPECT_EQ(st.disk_reads, 3u);  // 2 for {k1,k2} + 1 for {k1}
    EXPECT_EQ(st.gets, 7u);
    EXPECT_EQ(st.coalesced_local_disk_keys, 4u);
    EXPECT_EQ(st.coalesced_local_disk_bytes, 2u * 12288u);
    EXPECT_EQ(st.local_copy_bytes, 2u * 12288u);
    EXPECT_EQ(metrics.transfer_read_bytes.load(), 0u);
    EXPECT_EQ(
        metrics.get_keys[static_cast<size_t>(GetSource::kSsdLocal)].load(), 7u);
    EXPECT_EQ(st.coalesce_flights_in_flight, 0u);
    EXPECT_EQ(st.coalesce_waiters_in_flight, 0u);

    // 2. Duplicate keys inside one batch coalesce cleanly.
    const size_t calls_before_dup = engine.submit_get_calls();
    std::vector<char> da0(4096), da1(4096), db0(4096), db1(4096);
    std::promise<DataPath::Results<int64_t>> pda, pdb;
    data.Get({"k1", "k1"}, {{{da0.data(), 4096}}, {{da1.data(), 4096}}})
        .via(io.executor(0))
        .start([&](auto&& r) { pda.set_value(std::move(r.value())); });
    ASSERT_TRUE(engine.WaitPending(1));
    data.Get({"k1", "k1"}, {{{db0.data(), 4096}}, {{db1.data(), 4096}}})
        .via(io.executor(1))
        .start([&](auto&& r) { pdb.set_value(std::move(r.value())); });
    ASSERT_TRUE(master.WaitFor(
        [&] { return data.GetStats().coalesce_waiters_in_flight == 1u; }));
    EXPECT_EQ(engine.submit_get_calls(), calls_before_dup + 1);
    engine.ReleaseAll();
    auto rda = pda.get_future().get();
    auto rdb = pdb.get_future().get();
    ASSERT_TRUE(rda[0] && rda[1] && rdb[0] && rdb[1]);
    EXPECT_EQ(std::memcmp(db0.data(), v1.data(), 4096), 0);
    EXPECT_EQ(std::memcmp(db1.data(), v1.data(), 4096), 0);

    // 3. Leader failure abandons -> waiter falls back without double-counting.
    const uint64_t gets_before_fb = data.GetStats().gets;
    const uint64_t misses_before_fb = data.GetStats().get_misses;
    std::vector<char> fa0(4096), fa1(4096), fb0(4096), fb1(4096);
    std::promise<DataPath::Results<int64_t>> pfa, pfb;
    data.Get({"k1", "missing"}, {{{fa0.data(), 4096}}, {{fa1.data(), 4096}}})
        .via(io.executor(0))
        .start([&](auto&& r) { pfa.set_value(std::move(r.value())); });
    ASSERT_TRUE(engine.WaitPending(1));
    data.Get({"k1", "missing"}, {{{fb0.data(), 4096}}, {{fb1.data(), 4096}}})
        .via(io.executor(1))
        .start([&](auto&& r) { pfb.set_value(std::move(r.value())); });
    ASSERT_TRUE(master.WaitFor(
        [&] { return data.GetStats().coalesce_waiters_in_flight == 1u; }));
    engine.SetGated(false);
    engine.ReleaseAll();
    auto rfa = pfa.get_future().get();
    auto rfb = pfb.get_future().get();
    ASSERT_TRUE(rfa[0]);
    ASSERT_FALSE(rfa[1]);
    EXPECT_EQ(rfa[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    ASSERT_TRUE(rfb[0]);
    ASSERT_FALSE(rfb[1]);
    EXPECT_EQ(rfb[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(std::memcmp(fb0.data(), v1.data(), 4096), 0);
    st = data.GetStats();
    EXPECT_EQ(st.gets, gets_before_fb + 4u);
    EXPECT_EQ(st.get_misses, misses_before_fb + 2u);
    EXPECT_EQ(st.coalesce_fallbacks, 2u);
    EXPECT_EQ(st.coalesce_skipped_fallback, 2u);
    EXPECT_EQ(st.coalesce_flights_in_flight, 0u);

    // 4. Put invalidates only overlapping batch; unrelated batch stays joined.
    engine.SetGated(true);
    std::vector<char> ia1(4096), ia2(8192), ib1(4096), ib2(8192), ic1(4096),
        ic2(8192), i3a(2048), i3b(2048);
    std::promise<DataPath::Results<int64_t>> pia, pib, pic, pi3a, pi3b;
    data.Get({"k1", "k2"}, {{{ia1.data(), 4096}}, {{ia2.data(), 8192}}})
        .via(io.executor(0))
        .start([&](auto&& r) { pia.set_value(std::move(r.value())); });
    data.Get({"k3"}, {{{i3a.data(), 2048}}})
        .via(io.executor(0))
        .start([&](auto&& r) { pi3a.set_value(std::move(r.value())); });
    ASSERT_TRUE(engine.WaitPending(2));
    // pib joins pia before Put.
    data.Get({"k1", "k2"}, {{{ib1.data(), 4096}}, {{ib2.data(), 8192}}})
        .via(io.executor(1))
        .start([&](auto&& r) { pib.set_value(std::move(r.value())); });
    ASSERT_TRUE(master.WaitFor(
        [&] { return data.GetStats().coalesce_waiters_in_flight == 1u; }));
    // Put on k1 detaches {k1, k2} without touching {k3}.
    std::vector<char> dummy_put(16, 'x');
    (void)syncAwait(data.Put({"k1"}, {{{dummy_put.data(), dummy_put.size()}}},
                             lm::ReplicateConfig{})
                        .via(io.executor(1)));
    EXPECT_EQ(data.GetStats().coalesce_flights_in_flight, 1u);
    // pic becomes a new leader for {k1, k2}; pi3b still joins {k3}.
    data.Get({"k1", "k2"}, {{{ic1.data(), 4096}}, {{ic2.data(), 8192}}})
        .via(io.executor(1))
        .start([&](auto&& r) { pic.set_value(std::move(r.value())); });
    ASSERT_TRUE(engine.WaitPending(3));
    data.Get({"k3"}, {{{i3b.data(), 2048}}})
        .via(io.executor(1))
        .start([&](auto&& r) { pi3b.set_value(std::move(r.value())); });
    ASSERT_TRUE(master.WaitFor(
        [&] { return data.GetStats().coalesce_waiters_in_flight == 2u; }));

    // 5. ClearReadFlights detaches active flights while waiters finish cleanly.
    data.ClearReadFlights();
    EXPECT_EQ(data.GetStats().coalesce_flights_in_flight, 0u);
    engine.SetGated(false);
    engine.ReleaseAll();
    ASSERT_TRUE(pia.get_future().get()[0]);
    ASSERT_TRUE(pib.get_future().get()[0]);
    ASSERT_TRUE(pic.get_future().get()[0]);
    ASSERT_TRUE(pi3a.get_future().get()[0]);
    ASSERT_TRUE(pi3b.get_future().get()[0]);
    EXPECT_EQ(std::memcmp(i3b.data(), v3.data(), v3.size()), 0);
    st = data.GetStats();
    EXPECT_EQ(st.coalesce_flights_in_flight, 0u);
    EXPECT_EQ(st.coalesce_waiters_in_flight, 0u);

    data.Stop();
    engine.Close();
    router.reset();
    master.Stop();
    read_workers.Stop();
    write_workers.Stop();
    io.Stop();
}

TEST(ReadCoalesceTest, ExceptionUnwindAndStopWithInFlightWaiters) {
    FakeMaster master;
    ASSERT_TRUE(master.Start());
    auto router =
        master_router::MasterRouter::Create(master.address(), "c", 2s);
    ASSERT_TRUE(router);

    auto inner = le::CreateLocalEngine("memory");
    ASSERT_TRUE(inner.has_value());
    GatedLocalEngine engine(std::move(*inner));
    le::Options eo;
    eo.capacity_bytes = 4 * kMiB;
    ASSERT_TRUE(engine.Open(eo, nullptr).has_value());

    const lm::Uuid cid{43, 11};
    const lm::Uuid remote_cid{98, 11};
    const std::string self_ep = "127.0.0.1:9";
    std::vector<char> v1(4096), vrem(4096);
    for (size_t i = 0; i < v1.size(); ++i) {
        v1[i] = static_cast<char>((i * 11 + 5) & 0xff);
        vrem[i] = static_cast<char>((i * 3 + 1) & 0xff);
    }
    const std::string sk1 = DiskTier::StorageKey("default", "k1");
    auto put = syncAwait(le::Put(
        engine, {{.key = sk1, .value = {{v1.data(), v1.size()}}, .meta = {}}},
        le::Priority::kP1));
    ASSERT_EQ(put.size(), 1u);
    ASSERT_EQ(put[0], ErrorCode::OK);

    // Gated remote SSD peer for k_rem: pauses Push until released, then writes
    // vrem directly into the caller's destination buffer.
    struct GatedPushPeer : mooncake::RealClient::PeerBackend {
        std::vector<char> value;
        std::atomic<OneShot*> gate{nullptr};
        std::atomic<int> calls{0};
        Lazy<lm::BatchGetIntoOffloadObjectV2Response> Push(
            std::vector<std::string>, std::vector<int64_t>, std::string,
            std::vector<std::vector<lm::OffloadDestinationSlice>> destinations,
            lm::Uuid id, lm::OffloadDestinationVersion) override {
            calls.fetch_add(1, std::memory_order_acq_rel);
            if (auto* g = gate.load(std::memory_order_acquire)) {
                co_await g->Wait();
            }
            if (!destinations.empty() && !destinations[0].empty()) {
                std::memcpy(reinterpret_cast<char*>(destinations[0][0].pointer),
                            value.data(),
                            std::min(value.size(), destinations[0][0].size));
            }
            co_return lm::BatchGetIntoOffloadObjectV2Response{
                .error_code = static_cast<int32_t>(ErrorCode::OK),
                .operation_id = id,
                .status = lm::RemoteRestoreStatus::SUCCEEDED};
        }
        lm::QueryRemoteRestoreResponse Fence(const lm::Uuid&) override {
            return {};
        }
        Lazy<tl::expected<lm::BatchGetOffloadObjectResponse, ErrorCode>> Pull(
            std::vector<std::string>, std::vector<int64_t>) override {
            co_return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        }
        bool Release(uint64_t) override { return true; }
    };
    GatedPushPeer peer;
    peer.value = vrem;
    mooncake::RealClient stub;
    stub.SetPeerBackend(&peer);
    coro_rpc::coro_rpc_server peer_srv(1, 0);
    peer_srv.register_handler<
        &mooncake::RealClient::get_offload_capabilities,
        &mooncake::RealClient::batch_get_into_offload_object_v3,
        &mooncake::RealClient::batch_get_into_offload_object_v2>(&stub);
    ASSERT_FALSE(peer_srv.async_start().hasResult());
    const std::string remote_ep =
        "127.0.0.1:" + std::to_string(peer_srv.port());

    master.AddObject(
        "k1", lm::ReplicaDescriptor{
                  .id = 1,
                  .descriptor_variant =
                      lm::LocalDiskDescriptor{.client_id = cid,
                                              .object_size = v1.size(),
                                              .transport_endpoint = self_ep},
                  .status = lm::ReplicaStatus::COMPLETE});
    master.AddObject(
        "k_rem", lm::ReplicaDescriptor{.id = 2,
                                       .descriptor_variant =
                                           lm::LocalDiskDescriptor{
                                               .client_id = remote_cid,
                                               .object_size = vrem.size(),
                                               .transport_endpoint = remote_ep},
                                       .status = lm::ReplicaStatus::COMPLETE});

    auto te = NewTcpEngine();
    ASSERT_TRUE(te);
    IoThreads io(2);
    io.Start();
    WorkerPool write_workers(1), read_workers(1);
    ClientMetrics metrics;
    DataPath::Options opts;
    opts.read_coalesce = ReadCoalesceMode::kOn;
    opts.metrics = &metrics;
    DataPath data(opts, &io, &write_workers, &read_workers,
                  /*poller=*/nullptr, te.get(), router.get(), cid,
                  /*memory=*/nullptr, &engine, /*read_staging=*/nullptr);

    auto start_get = [&](size_t exec_idx, std::vector<std::string> keys,
                         std::vector<std::vector<DataPath::Part>> parts,
                         std::promise<DataPath::Results<int64_t>>& out) {
        data.Get(std::move(keys), std::move(parts))
            .via(io.executor(exec_idx))
            .start([&out](auto&& r) {
                if (r.hasError()) {
                    out.set_exception(r.getException());
                } else {
                    out.set_value(std::move(r.value()));
                }
            });
    };

    // 1. Leader throws in SubmitGet while a waiter has joined: leader's catch
    // abandons the flight and waiter falls back cleanly.
    {
        std::promise<void> leader_entered, let_leader_throw;
        auto throw_fut = let_leader_throw.get_future().share();
        std::atomic<bool> tripped{false};
        engine.SetSubmitGetHook([&](const std::vector<le::GetItem>&) {
            if (!tripped.exchange(true)) {
                leader_entered.set_value();
                throw_fut.wait();
                throw std::runtime_error("leader submit fail");
            }
        });
        std::vector<char> lb(4096, 0), wb(4096, 0);
        std::promise<DataPath::Results<int64_t>> pl, pw;
        start_get(0, {"k1"}, {{{lb.data(), lb.size()}}}, pl);
        ASSERT_EQ(leader_entered.get_future().wait_for(5s),
                  std::future_status::ready);
        start_get(1, {"k1"}, {{{wb.data(), wb.size()}}}, pw);
        ASSERT_TRUE(master.WaitFor(
            [&] { return data.GetStats().coalesce_waiters_in_flight == 1u; }));
        let_leader_throw.set_value();

        EXPECT_THROW(pl.get_future().get(), std::runtime_error);
        auto rw = pw.get_future().get();
        ASSERT_TRUE(rw[0].has_value());
        EXPECT_EQ(std::memcmp(wb.data(), v1.data(), v1.size()), 0);
        engine.SetSubmitGetHook(nullptr);
        const auto st = data.GetStats();
        EXPECT_EQ(st.coalesce_fallbacks, 1u);
        EXPECT_EQ(st.coalesce_skipped_fallback, 1u);
        EXPECT_EQ(st.coalesce_flights_in_flight, 0u);
        EXPECT_EQ(st.coalesce_waiters_in_flight, 0u);
    }

    // 2. Waiter throws BEFORE leader Retires: Leave withdraws immediately and
    // poisoned waiter buffer is never touched when leader completes.
    {
        OneShot gate;
        peer.gate.store(&gate, std::memory_order_release);
        std::vector<char> lb(4096, 0), wb_rem(4096, 0), wb_k1(4096, 0);
        std::promise<DataPath::Results<int64_t>> pl, pw;
        start_get(0, {"k_rem"}, {{{lb.data(), lb.size()}}}, pl);
        ASSERT_TRUE(master.WaitFor(
            [&] { return peer.calls.load(std::memory_order_acquire) == 1; }));

        engine.SetSubmitGetHook([&](const std::vector<le::GetItem>& items) {
            if (items.size() == 1 && items[0].key == sk1) {
                throw std::runtime_error("waiter fail before retire");
            }
        });
        start_get(
            1, {"k_rem", "k1"},
            {{{wb_rem.data(), wb_rem.size()}}, {{wb_k1.data(), wb_k1.size()}}},
            pw);
        auto wf = pw.get_future();
        ASSERT_EQ(wf.wait_for(5s), std::future_status::ready);
        EXPECT_THROW(wf.get(), std::runtime_error);

        // Poison immediately while leader is still gated at the remote peer.
        std::memset(wb_rem.data(), 0xdd, wb_rem.size());
        engine.SetSubmitGetHook(nullptr);
        gate.Set();
        auto rl = pl.get_future().get();
        ASSERT_TRUE(rl[0].has_value());
        EXPECT_EQ(std::memcmp(lb.data(), vrem.data(), vrem.size()), 0);
        for (char c : wb_rem) EXPECT_EQ(c, '\xdd');
        peer.gate.store(nullptr, std::memory_order_release);
        EXPECT_EQ(data.GetStats().coalesce_flights_in_flight, 0u);
        EXPECT_EQ(data.GetStats().coalesce_waiters_in_flight, 0u);
    }

    // 3. Waiter throws AFTER leader Retires (copy paused on the single read
    // worker): Leave blocks until leader finishes copying and calls Publish, so
    // caller buffer is never written after Get throws.
    {
        OneShot gate;
        peer.gate.store(&gate, std::memory_order_release);
        std::vector<char> lb(4096, 0), wb_k1(4096, 0);
        auto wb_rem = std::make_unique<char[]>(4096);
        std::memset(wb_rem.get(), 0, 4096);
        std::promise<DataPath::Results<int64_t>> pl, pw;
        start_get(0, {"k_rem"}, {{{lb.data(), lb.size()}}}, pl);
        ASSERT_TRUE(master.WaitFor(
            [&] { return peer.calls.load(std::memory_order_acquire) == 2; }));

        std::promise<void> waiter_in_submit, let_waiter_throw;
        auto waiter_throw_fut = let_waiter_throw.get_future().share();
        engine.SetSubmitGetHook([&](const std::vector<le::GetItem>& items) {
            if (items.size() == 1 && items[0].key == sk1) {
                waiter_in_submit.set_value();
                waiter_throw_fut.wait();
                throw std::runtime_error("waiter fail after retire");
            }
        });
        start_get(1, {"k_rem", "k1"},
                  {{{wb_rem.get(), 4096}}, {{wb_k1.data(), wb_k1.size()}}}, pw);
        ASSERT_EQ(waiter_in_submit.get_future().wait_for(5s),
                  std::future_status::ready);
        // Leader holds the remote k_rem flight and waiter holds a local k1
        // flight while waiting on k_rem.
        ASSERT_EQ(data.GetStats().coalesce_flights_in_flight, 2u);
        ASSERT_EQ(data.GetStats().coalesce_waiters_in_flight, 1u);

        // Hold the sole read worker so leader pauses right after Retire().
        std::promise<void> worker_busy, release_worker;
        auto worker_fut = release_worker.get_future().share();
        read_workers.Post([&] {
            worker_busy.set_value();
            worker_fut.wait();
        });
        ASSERT_EQ(worker_busy.get_future().wait_for(5s),
                  std::future_status::ready);

        gate.Set();  // release leader's k_rem read
        const bool leader_retired = master.WaitFor(
            [&] { return data.GetStats().coalesce_flights_in_flight == 1u; });
        EXPECT_TRUE(leader_retired);
        EXPECT_EQ(data.GetStats().coalesce_waiters_in_flight, 1u);

        // Now throw on the waiter: it abandons its local k1 flight but must NOT
        // unwind until leader finishes copying k_rem.
        let_waiter_throw.set_value();
        auto wf = pw.get_future();
        EXPECT_EQ(wf.wait_for(30ms), std::future_status::timeout);
        EXPECT_EQ(data.GetStats().coalesce_flights_in_flight, 0u);

        release_worker.set_value();
        ASSERT_EQ(wf.wait_for(5s), std::future_status::ready);
        EXPECT_THROW(wf.get(), std::runtime_error);
        EXPECT_EQ(std::memcmp(wb_rem.get(), vrem.data(), vrem.size()), 0);
        std::memset(wb_rem.get(), 0xee, 4096);
        wb_rem.reset();
        auto rl = pl.get_future().get();
        ASSERT_TRUE(rl[0].has_value());
        EXPECT_EQ(std::memcmp(lb.data(), vrem.data(), vrem.size()), 0);
        engine.SetSubmitGetHook(nullptr);
        peer.gate.store(nullptr, std::memory_order_release);
        EXPECT_EQ(data.GetStats().coalesce_flights_in_flight, 0u);
        EXPECT_EQ(data.GetStats().coalesce_waiters_in_flight, 0u);
    }

    // 4. DataPath::Stop() with in-flight leader and waiter detaches the active
    // table while letting already-joined reads drain cleanly.
    {
        engine.SetGated(true);
        std::vector<char> lb(4096, 0), wb(4096, 0);
        std::promise<DataPath::Results<int64_t>> pl, pw;
        start_get(0, {"k1"}, {{{lb.data(), lb.size()}}}, pl);
        ASSERT_TRUE(engine.WaitPending(1));
        start_get(1, {"k1"}, {{{wb.data(), wb.size()}}}, pw);
        ASSERT_TRUE(master.WaitFor(
            [&] { return data.GetStats().coalesce_waiters_in_flight == 1u; }));

        data.Stop();
        EXPECT_EQ(data.GetStats().coalesce_flights_in_flight, 0u);
        EXPECT_EQ(data.GetStats().coalesce_waiters_in_flight, 1u);

        engine.SetGated(false);
        engine.ReleaseAll();
        auto rl = pl.get_future().get();
        auto rw = pw.get_future().get();
        ASSERT_TRUE(rl[0].has_value() && rw[0].has_value());
        EXPECT_EQ(std::memcmp(wb.data(), v1.data(), v1.size()), 0);
        EXPECT_EQ(data.GetStats().coalesce_waiters_in_flight, 0u);
    }

    peer_srv.stop();
    engine.Close();
    router.reset();
    master.Stop();
    read_workers.Stop();
    write_workers.Stop();
    io.Stop();
}

TEST(ReadCoalesceTest, HealthyEcFirstReadCoalesces) {
    FakeMaster master;
    master.ec_rpcs = true;
    ASSERT_TRUE(master.Start());
    auto router =
        master_router::MasterRouter::Create(master.address(), "c", 2s);
    ASSERT_TRUE(router);

    auto inner = le::CreateLocalEngine("memory");
    ASSERT_TRUE(inner.has_value());
    GatedLocalEngine engine(std::move(*inner));
    le::Options eo;
    eo.capacity_bytes = 4 * kMiB;
    ASSERT_TRUE(engine.Open(eo, nullptr).has_value());

    const lm::Uuid cid{45, 13};
    const std::string self_ep = "127.0.0.1:9";
    std::vector<char> v1(4096), vec(6144);
    for (size_t i = 0; i < v1.size(); ++i) {
        v1[i] = static_cast<char>((i * 11 + 5) & 0xff);
    }
    for (size_t i = 0; i < vec.size(); ++i) {
        vec[i] = static_cast<char>((i * 7 + 3) & 0xff);
    }
    auto put =
        syncAwait(le::Put(engine,
                          {{.key = DiskTier::StorageKey("default", "k1"),
                            .value = {{v1.data(), v1.size()}},
                            .meta = {}},
                           {.key = DiskTier::StorageKey("default", "k_ec"),
                            .value = {{vec.data(), vec.size()}},
                            .meta = {}}},
                          le::Priority::kP1));
    for (auto ec : put) ASSERT_EQ(ec, ErrorCode::OK);

    auto disk_rep = [&](uint64_t id, uint64_t size) {
        return lm::ReplicaDescriptor{
            .id = id,
            .descriptor_variant =
                lm::LocalDiskDescriptor{.client_id = cid,
                                        .object_size = size,
                                        .transport_endpoint = self_ep},
            .status = lm::ReplicaStatus::COMPLETE};
    };
    master.AddObject("k1", disk_rep(1, v1.size()));
    master.AddObject("k_ec", disk_rep(2, vec.size()));
    master.SetEcStripe(
        1,
        {{.endpoint = self_ep, .bucket_id = 1, .body_len = vec.size()},
         {.endpoint = "127.0.0.1:10", .bucket_id = 2, .body_len = vec.size()}});
    master.SetEcLocation("k_ec", self_ep, 1, 0);

    auto te = NewTcpEngine();
    ASSERT_TRUE(te);
    IoThreads io(2);
    io.Start();
    WorkerPool write_workers(1), read_workers(1);
    ClientMetrics metrics;
    DataPath::Options opts;
    opts.read_coalesce = ReadCoalesceMode::kOn;
    opts.metrics = &metrics;
    DataPath data(opts, &io, &write_workers, &read_workers,
                  /*poller=*/nullptr, te.get(), router.get(), cid,
                  /*memory=*/nullptr, &engine, /*read_staging=*/nullptr);
    ASSERT_TRUE(data.PrepareEcReads(self_ep, 256 * 1024));
    data.SetEcReads(true);

    engine.SetGated(true);
    std::vector<char> l_k1(v1.size(), 0), l_ec(vec.size(), 0);
    std::vector<char> w_ec(vec.size(), 0), w_k1(v1.size(), 0);
    std::promise<DataPath::Results<int64_t>> pl, pw;
    data.Get({"k1", "k_ec"},
             {{{l_k1.data(), l_k1.size()}}, {{l_ec.data(), l_ec.size()}}})
        .via(io.executor(0))
        .start([&](auto&& r) { pl.set_value(std::move(r.value())); });
    ASSERT_TRUE(engine.WaitPending(1));

    // Reversed order still joins the same whole-batch flight, including k_ec.
    data.Get({"k_ec", "k1"},
             {{{w_ec.data(), w_ec.size()}}, {{w_k1.data(), w_k1.size()}}})
        .via(io.executor(1))
        .start([&](auto&& r) { pw.set_value(std::move(r.value())); });
    ASSERT_TRUE(master.WaitFor(
        [&] { return data.GetStats().coalesce_waiters_in_flight == 1u; }));
    EXPECT_EQ(engine.submit_get_calls(), 1u);

    engine.SetGated(false);
    engine.ReleaseAll();
    auto rl = pl.get_future().get();
    auto rw = pw.get_future().get();
    ASSERT_TRUE(rl[0].has_value() && rl[1].has_value());
    ASSERT_TRUE(rw[0].has_value() && rw[1].has_value());
    EXPECT_EQ(std::memcmp(l_k1.data(), v1.data(), v1.size()), 0);
    EXPECT_EQ(std::memcmp(l_ec.data(), vec.data(), vec.size()), 0);
    EXPECT_EQ(std::memcmp(w_ec.data(), vec.data(), vec.size()), 0);
    EXPECT_EQ(std::memcmp(w_k1.data(), v1.data(), v1.size()), 0);

    const auto st = data.GetStats();
    EXPECT_EQ(st.coalesced_local_disk_keys, 2u);
    EXPECT_EQ(st.coalesced_local_disk_bytes, v1.size() + vec.size());
    EXPECT_EQ(st.coalesce_skipped_ec, 0u);
    EXPECT_EQ(st.coalesce_flights_in_flight, 0u);
    EXPECT_EQ(st.coalesce_waiters_in_flight, 0u);

    data.Stop();
    engine.Close();
    router.reset();
    master.Stop();
    read_workers.Stop();
    write_workers.Stop();
    io.Stop();
}

TEST(ReadCoalesceTest, WaiterSourceLatencyUsesPublishTimeNotSlowSibling) {
    FakeMaster master;
    ASSERT_TRUE(master.Start());
    auto router =
        master_router::MasterRouter::Create(master.address(), "c", 2s);
    ASSERT_TRUE(router);

    auto inner = le::CreateLocalEngine("memory");
    ASSERT_TRUE(inner.has_value());
    GatedLocalEngine engine(std::move(*inner));
    le::Options eo;
    eo.capacity_bytes = 4 * kMiB;
    ASSERT_TRUE(engine.Open(eo, nullptr).has_value());

    const lm::Uuid cid{44, 12};
    const lm::Uuid remote_cid{99, 12};
    std::vector<char> v1(4096);
    for (size_t i = 0; i < v1.size(); ++i) {
        v1[i] = static_cast<char>((i * 9 + 7) & 0xff);
    }
    auto put = syncAwait(le::Put(engine,
                                 {{.key = DiskTier::StorageKey("default", "k1"),
                                   .value = {{v1.data(), v1.size()}},
                                   .meta = {}}},
                                 le::Priority::kP1));
    ASSERT_EQ(put.size(), 1u);
    ASSERT_EQ(put[0], ErrorCode::OK);

    // Slow remote peer for k_rem: blocks Pull until released so the waiter's
    // non-coalesced read(t) finishes long after its coalesced ssd_local k1.
    struct SlowPullPeer : mooncake::RealClient::PeerBackend {
        OneShot gate;
        std::atomic<bool> entered{false};
        Lazy<lm::BatchGetIntoOffloadObjectV2Response> Push(
            std::vector<std::string>, std::vector<int64_t>, std::string,
            std::vector<std::vector<lm::OffloadDestinationSlice>>, lm::Uuid id,
            lm::OffloadDestinationVersion) override {
            co_return lm::BatchGetIntoOffloadObjectV2Response{
                .error_code = static_cast<int32_t>(ErrorCode::OBJECT_NOT_FOUND),
                .operation_id = id,
                .status = lm::RemoteRestoreStatus::FAILED};
        }
        lm::QueryRemoteRestoreResponse Fence(const lm::Uuid&) override {
            return {};
        }
        Lazy<tl::expected<lm::BatchGetOffloadObjectResponse, ErrorCode>> Pull(
            std::vector<std::string>, std::vector<int64_t>) override {
            entered.store(true, std::memory_order_release);
            co_await gate.Wait();
            co_return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        }
        bool Release(uint64_t) override { return true; }
    };
    SlowPullPeer slow_peer;
    mooncake::RealClient stub;
    stub.SetPeerBackend(&slow_peer);
    coro_rpc::coro_rpc_server peer_srv(1, 0);
    peer_srv.register_handler<&mooncake::RealClient::batch_get_offload_object,
                              &mooncake::RealClient::release_offload_buffer>(
        &stub);
    ASSERT_FALSE(peer_srv.async_start().hasResult());
    const std::string remote_ep =
        "127.0.0.1:" + std::to_string(peer_srv.port());

    master.AddObject("k1", lm::ReplicaDescriptor{
                               .id = 1,
                               .descriptor_variant =
                                   lm::LocalDiskDescriptor{
                                       .client_id = cid,
                                       .object_size = v1.size(),
                                       .transport_endpoint = "127.0.0.1:9"},
                               .status = lm::ReplicaStatus::COMPLETE});
    master.AddObject(
        "k_rem", lm::ReplicaDescriptor{.id = 2,
                                       .descriptor_variant =
                                           lm::LocalDiskDescriptor{
                                               .client_id = remote_cid,
                                               .object_size = 4096,
                                               .transport_endpoint = remote_ep},
                                       .status = lm::ReplicaStatus::COMPLETE});

    IoThreads io(2);
    io.Start();
    WorkerPool write_workers(1), read_workers(1);
    ClientMetrics metrics;
    DataPath::Options opts;
    opts.remote_push = false;
    opts.backup_read = false;
    opts.read_coalesce = ReadCoalesceMode::kOn;
    opts.metrics = &metrics;
    DataPath data(opts, &io, &write_workers, &read_workers,
                  /*poller=*/nullptr, /*engine=*/nullptr, router.get(), cid,
                  /*memory=*/nullptr, &engine, /*read_staging=*/nullptr);

    engine.SetGated(true);
    std::vector<char> lb(4096, 0), wb1(4096, 0), wbr(4096, 0);
    std::promise<DataPath::Results<int64_t>> pl, pw;
    data.Get({"k1"}, {{{lb.data(), lb.size()}}})
        .via(io.executor(0))
        .start([&](auto&& r) { pl.set_value(std::move(r.value())); });
    ASSERT_TRUE(engine.WaitPending(1));

    // Waiter joins k1 (ssd_local) and concurrently starts slow k_rem pull.
    data.Get({"k1", "k_rem"},
             {{{wb1.data(), wb1.size()}}, {{wbr.data(), wbr.size()}}})
        .via(io.executor(1))
        .start([&](auto&& r) { pw.set_value(std::move(r.value())); });
    ASSERT_TRUE(master.WaitFor([&] {
        return data.GetStats().coalesce_waiters_in_flight == 1u &&
               slow_peer.entered.load(std::memory_order_acquire);
    }));

    // Release local disk: leader publishes k1 in ~1 ms while waiter stays
    // blocked on k_rem for >=80 ms.
    engine.SetGated(false);
    engine.ReleaseAll();
    auto rl = pl.get_future().get();
    ASSERT_TRUE(rl[0].has_value());
    std::this_thread::sleep_for(80ms);
    slow_peer.gate.Set();

    auto rw = pw.get_future().get();
    ASSERT_TRUE(rw[0].has_value());
    EXPECT_EQ(std::memcmp(wb1.data(), v1.data(), v1.size()), 0);

    const auto batch_snap = metrics.batch_get_us.Get();
    const auto ssd_local_snap =
        metrics.batch_get_source_us[static_cast<size_t>(GetSource::kSsdLocal)]
            .Get();
    EXPECT_EQ(batch_snap.count, 2u);
    EXPECT_GE(batch_snap.sum, 80000u);  // waiter genuinely waited >=80 ms
    EXPECT_EQ(ssd_local_snap.count, 2u);
    // Neither leader nor waiter ssd_local part absorbed the 80 ms k_rem wait.
    EXPECT_LT(ssd_local_snap.sum, batch_snap.sum / 2);

    data.Stop();
    peer_srv.stop();
    engine.Close();
    router.reset();
    master.Stop();
    read_workers.Stop();
    write_workers.Stop();
    io.Stop();
}

TEST(ReadCoalesceTest, RemoveAllDetachesFlightsRegisteredDuringRpc) {
    struct GatedRemoveAllMaster : FakeMaster {
        std::atomic<bool> in_remove_all{false};
        std::atomic<bool> release_remove_all{false};
        long RemoveAll(bool force, const std::string& tenant) override {
            in_remove_all.store(true, std::memory_order_release);
            while (!release_remove_all.load(std::memory_order_acquire)) {
                std::this_thread::sleep_for(2ms);
            }
            return FakeMaster::RemoveAll(force, tenant);
        }
    };

    GatedRemoveAllMaster master;
    ASSERT_TRUE(master.Start(/*port=*/0, /*threads=*/2));
    auto router =
        master_router::MasterRouter::Create(master.address(), "c", 2s);
    ASSERT_TRUE(router);
    const lm::Uuid cid{11, 22};

    auto inner = le::CreateLocalEngine("memory");
    ASSERT_TRUE(inner.has_value());
    GatedLocalEngine engine(std::move(*inner));
    le::Options eo;
    eo.capacity_bytes = 4 * kMiB;
    ASSERT_TRUE(engine.Open(eo, nullptr).has_value());

    std::vector<char> v1(4096, 'A');
    std::vector<char> v2(4096, 'B');
    const std::string sk1 = DiskTier::StorageKey("default", "k1");
    auto put1 = syncAwait(le::Put(
        engine, {{.key = sk1, .value = {{v1.data(), v1.size()}}, .meta = {}}},
        le::Priority::kP1));
    ASSERT_EQ(put1.size(), 1u);
    ASSERT_EQ(put1[0], ErrorCode::OK);
    master.AddObject("k1", lm::ReplicaDescriptor{
                               .id = 1,
                               .descriptor_variant =
                                   lm::LocalDiskDescriptor{
                                       .client_id = cid,
                                       .object_size = v1.size(),
                                       .transport_endpoint = "127.0.0.1:9"},
                               .status = lm::ReplicaStatus::COMPLETE});

    IoThreads io(2);
    io.Start();
    WorkerPool write_workers(1), read_workers(1);
    ClientMetrics metrics;
    DataPath::Options opts;
    opts.read_coalesce = ReadCoalesceMode::kOn;
    opts.metrics = &metrics;
    DataPath data(opts, &io, &write_workers, &read_workers,
                  /*poller=*/nullptr, /*engine=*/nullptr, router.get(), cid,
                  /*memory=*/nullptr, &engine, /*read_staging=*/nullptr);

    // 1. Start RemoveAll: entry ClearReadFlights() runs, then RPC blocks.
    std::promise<tl::expected<int64_t, ErrorCode>> pr;
    data.RemoveAll(/*force=*/true).via(io.executor(0)).start([&](auto&& r) {
        pr.set_value(std::move(r.value()));
    });
    ASSERT_TRUE(master.WaitFor(
        [&] { return master.in_remove_all.load(std::memory_order_acquire); }));

    // 2. While RemoveAll RPC is in flight, a concurrent Get registers a leader
    //    flight for the pre-removal value v1.
    engine.SetGated(true);
    std::vector<char> b_old(4096, 0);
    std::promise<DataPath::Results<int64_t>> p_old;
    data.Get({"k1"}, {{{b_old.data(), b_old.size()}}})
        .via(io.executor(1))
        .start([&](auto&& r) { p_old.set_value(std::move(r.value())); });
    ASSERT_TRUE(engine.WaitPending(1));
    EXPECT_EQ(data.GetStats().coalesce_flights_in_flight, 1u);

    // 3. Finish RemoveAll: exit ClearReadFlights() must detach the flight
    //    registered during the RPC so subsequent Gets cannot join stale v1.
    master.release_remove_all.store(true, std::memory_order_release);
    auto rr = pr.get_future().get();
    ASSERT_TRUE(rr.has_value());
    EXPECT_EQ(data.GetStats().coalesce_flights_in_flight, 0u);

    // 4. Re-add k1 with same size (v2) and issue a new Get: must not join the
    //    old in-flight leader still gated on v1.
    ASSERT_EQ(syncAwait(le::Clear(engine)), ErrorCode::OK);
    auto put2 = syncAwait(le::Put(
        engine, {{.key = sk1, .value = {{v2.data(), v2.size()}}, .meta = {}}},
        le::Priority::kP1));
    ASSERT_EQ(put2.size(), 1u);
    ASSERT_EQ(put2[0], ErrorCode::OK);
    master.AddObject("k1", lm::ReplicaDescriptor{
                               .id = 2,
                               .descriptor_variant =
                                   lm::LocalDiskDescriptor{
                                       .client_id = cid,
                                       .object_size = v2.size(),
                                       .transport_endpoint = "127.0.0.1:9"},
                               .status = lm::ReplicaStatus::COMPLETE});
    engine.SetGated(false);
    std::vector<char> b_new(4096, 0);
    std::promise<DataPath::Results<int64_t>> p_new;
    data.Get({"k1"}, {{{b_new.data(), b_new.size()}}})
        .via(io.executor(0))
        .start([&](auto&& r) { p_new.set_value(std::move(r.value())); });
    auto r_new = p_new.get_future().get();
    ASSERT_TRUE(r_new[0].has_value());
    EXPECT_EQ(std::memcmp(b_new.data(), v2.data(), v2.size()), 0);
    EXPECT_EQ(data.GetStats().coalesce_waiters_in_flight, 0u);

    // 5. Release old leader cleanly.
    engine.ReleaseAll();
    auto r_old = p_old.get_future().get();
    ASSERT_TRUE(r_old[0].has_value());

    data.Stop();
    engine.Close();
    router.reset();
    master.Stop();
    read_workers.Stop();
    write_workers.Stop();
    io.Stop();
}

TEST(ReadCoalesceTest, StripFanOutMultiWaiterAndBoundarySizes) {
    FakeMaster master;
    ASSERT_TRUE(master.Start());
    auto router =
        master_router::MasterRouter::Create(master.address(), "c", 2s);
    ASSERT_TRUE(router);

    auto inner = le::CreateLocalEngine("memory");
    ASSERT_TRUE(inner.has_value());
    GatedLocalEngine engine(std::move(*inner));
    le::Options eo;
    eo.capacity_bytes = 16 * kMiB;
    ASSERT_TRUE(engine.Open(eo, nullptr).has_value());

    const lm::Uuid cid{44, 19};
    struct KeySpec {
        std::string name;
        size_t size;
        std::vector<char> data;
    };
    std::vector<KeySpec> specs = {
        {"k_small", 16 * 1024, {}},    // < 256 KiB
        {"k_exact", 256 * 1024, {}},   // == 256 KiB strip boundary
        {"k_two", 326 * 1024, {}},     // 256 KiB + 70 KiB (2 strips)
        {"k_exact2", 512 * 1024, {}},  // 2 * 256 KiB
        {"k_multi", 600 * 1024, {}},   // 256 + 256 + 88 KiB (3 strips)
        {"k_mixed", 300 * 1024, {}},   // mixed single-part + multi-part waiter
    };
    std::vector<le::PutItem> puts;
    for (size_t k = 0; k < specs.size(); ++k) {
        specs[k].data.resize(specs[k].size);
        for (size_t i = 0; i < specs[k].size; ++i) {
            specs[k].data[i] =
                static_cast<char>((i * 31 + k * 17 + (i >> 8)) & 0xff);
        }
        puts.push_back({.key = DiskTier::StorageKey("default", specs[k].name),
                        .value = {{specs[k].data.data(), specs[k].size}},
                        .meta = {}});
        master.AddObject(
            specs[k].name,
            lm::ReplicaDescriptor{.id = k + 1,
                                  .descriptor_variant =
                                      lm::LocalDiskDescriptor{
                                          .client_id = cid,
                                          .object_size = specs[k].size,
                                          .transport_endpoint = "127.0.0.1:9"},
                                  .status = lm::ReplicaStatus::COMPLETE});
    }
    auto put_res =
        syncAwait(le::Put(engine, std::move(puts), le::Priority::kP1));
    for (auto ec : put_res) ASSERT_EQ(ec, ErrorCode::OK);

    IoThreads io(2);
    io.Start();
    WorkerPool write_workers(1), read_workers(1), copy_workers(3);
    ClientMetrics metrics;
    DataPath::Options opts;
    opts.read_coalesce = ReadCoalesceMode::kOn;
    opts.metrics = &metrics;
    DataPath data(opts, &io, &write_workers, &read_workers,
                  /*poller=*/nullptr, /*engine=*/nullptr, router.get(), cid,
                  /*memory=*/nullptr, &engine, /*read_staging=*/nullptr,
                  &copy_workers);

    // 1. Multi-waiter (5 waiters + 1 leader) across all 6 sizes, with trailing
    // canaries, reversed key order, one multi-part waiter on k_mixed, and one
    // waiter sharing leader's exact dst==src pointer on k_small and k_two.
    constexpr size_t kCanary = 64;
    constexpr size_t kWaiters = 5;
    std::vector<std::string> fwd_keys, rev_keys;
    uint64_t batch_bytes = 0;
    for (const auto& s : specs) {
        fwd_keys.push_back(s.name);
        batch_bytes += s.size;
    }
    rev_keys.assign(fwd_keys.rbegin(), fwd_keys.rend());

    std::vector<std::vector<char>> leader_bufs(specs.size());
    std::vector<std::vector<DataPath::Part>> leader_parts(specs.size());
    for (size_t k = 0; k < specs.size(); ++k) {
        leader_bufs[k].assign(specs[k].size + kCanary, '\xcc');
        leader_parts[k] = {{leader_bufs[k].data(), leader_bufs[k].size()}};
    }

    struct WaiterState {
        bool reversed = false;
        std::vector<std::vector<char>> bufs;
        std::vector<char> mixed_part_a, mixed_part_b;
        std::vector<std::vector<DataPath::Part>> parts;
        std::promise<DataPath::Results<int64_t>> promise;
    };
    std::vector<WaiterState> waiters(kWaiters);
    constexpr size_t kMixedSplit = 100003;
    for (size_t w = 0; w < kWaiters; ++w) {
        waiters[w].reversed = (w % 2 == 1);
        waiters[w].bufs.resize(specs.size());
        waiters[w].parts.resize(specs.size());
        for (size_t pos = 0; pos < specs.size(); ++pos) {
            const size_t k =
                waiters[w].reversed ? (specs.size() - 1 - pos) : pos;
            if (w == 0 && k == 5) {
                waiters[w].mixed_part_a.assign(kMixedSplit, '\xcc');
                waiters[w].mixed_part_b.assign(
                    specs[k].size - kMixedSplit + kCanary, '\xcc');
                waiters[w].parts[pos] = {{waiters[w].mixed_part_a.data(),
                                          waiters[w].mixed_part_a.size()},
                                         {waiters[w].mixed_part_b.data(),
                                          waiters[w].mixed_part_b.size()}};
            } else if (w == kWaiters - 1 && (k == 0 || k == 2)) {
                // Identical dst==src: skipped by copy_key and excluded from
                // local_copy_bytes.
                waiters[w].parts[pos] = {
                    {leader_bufs[k].data(), leader_bufs[k].size()}};
            } else {
                waiters[w].bufs[k].assign(specs[k].size + kCanary, '\xcc');
                waiters[w].parts[pos] = {
                    {waiters[w].bufs[k].data(), waiters[w].bufs[k].size()}};
            }
        }
    }

    engine.SetGated(true);
    std::promise<DataPath::Results<int64_t>> p_leader;
    data.Get(fwd_keys, leader_parts).via(io.executor(0)).start([&](auto&& r) {
        p_leader.set_value(std::move(r.value()));
    });
    ASSERT_TRUE(engine.WaitPending(1));

    for (size_t w = 0; w < kWaiters; ++w) {
        data.Get(waiters[w].reversed ? rev_keys : fwd_keys, waiters[w].parts)
            .via(io.executor(w % 2))
            .start([&, w](auto&& r) {
                waiters[w].promise.set_value(std::move(r.value()));
            });
    }
    ASSERT_TRUE(master.WaitFor([&] {
        return data.GetStats().coalesce_waiters_in_flight == kWaiters;
    }));
    EXPECT_EQ(engine.submit_get_calls(), 1u);

    engine.ReleaseAll();
    auto r_leader = p_leader.get_future().get();
    for (size_t k = 0; k < specs.size(); ++k) {
        ASSERT_TRUE(r_leader[k].has_value());
        EXPECT_EQ(*r_leader[k], static_cast<int64_t>(specs[k].size));
        EXPECT_EQ(std::memcmp(leader_bufs[k].data(), specs[k].data.data(),
                              specs[k].size),
                  0);
        for (size_t c = 0; c < kCanary; ++c) {
            EXPECT_EQ(leader_bufs[k][specs[k].size + c], '\xcc');
        }
    }
    for (size_t w = 0; w < kWaiters; ++w) {
        auto rw = waiters[w].promise.get_future().get();
        for (size_t pos = 0; pos < specs.size(); ++pos) {
            const size_t k =
                waiters[w].reversed ? (specs.size() - 1 - pos) : pos;
            ASSERT_TRUE(rw[pos].has_value());
            EXPECT_EQ(*rw[pos], static_cast<int64_t>(specs[k].size));
            if (w == 0 && k == 5) {
                EXPECT_EQ(std::memcmp(waiters[w].mixed_part_a.data(),
                                      specs[k].data.data(), kMixedSplit),
                          0);
                EXPECT_EQ(std::memcmp(waiters[w].mixed_part_b.data(),
                                      specs[k].data.data() + kMixedSplit,
                                      specs[k].size - kMixedSplit),
                          0);
                for (size_t c = 0; c < kCanary; ++c) {
                    EXPECT_EQ(
                        waiters[w]
                            .mixed_part_b[specs[k].size - kMixedSplit + c],
                        '\xcc');
                }
            } else if (w == kWaiters - 1 && (k == 0 || k == 2)) {
                EXPECT_EQ(std::memcmp(leader_bufs[k].data(),
                                      specs[k].data.data(), specs[k].size),
                          0);
            } else {
                EXPECT_EQ(std::memcmp(waiters[w].bufs[k].data(),
                                      specs[k].data.data(), specs[k].size),
                          0);
                for (size_t c = 0; c < kCanary; ++c) {
                    EXPECT_EQ(waiters[w].bufs[k][specs[k].size + c], '\xcc');
                }
            }
        }
    }
    const auto st1 = data.GetStats();
    EXPECT_EQ(st1.disk_reads, specs.size());
    EXPECT_EQ(st1.coalesced_local_disk_keys, kWaiters * specs.size());
    EXPECT_EQ(st1.local_copy_bytes,
              kWaiters * batch_bytes - specs[0].size - specs[2].size);
    EXPECT_EQ(st1.coalesce_flights_in_flight, 0u);
    EXPECT_EQ(st1.coalesce_waiters_in_flight, 0u);

    // 2. Single waiter (> 256 KiB) takes the whole-key single-memmove path.
    {
        const auto& big = specs[4];  // k_multi, 600 KiB
        std::vector<char> lb(big.size + kCanary, '\xcc');
        std::vector<char> wb(big.size + kCanary, '\xcc');
        std::promise<DataPath::Results<int64_t>> pl, pw;
        data.Get({big.name}, {{{lb.data(), lb.size()}}})
            .via(io.executor(0))
            .start([&](auto&& r) { pl.set_value(std::move(r.value())); });
        ASSERT_TRUE(engine.WaitPending(1));
        data.Get({big.name}, {{{wb.data(), wb.size()}}})
            .via(io.executor(1))
            .start([&](auto&& r) { pw.set_value(std::move(r.value())); });
        ASSERT_TRUE(master.WaitFor(
            [&] { return data.GetStats().coalesce_waiters_in_flight == 1u; }));
        engine.ReleaseAll();
        ASSERT_TRUE(pl.get_future().get()[0].has_value());
        ASSERT_TRUE(pw.get_future().get()[0].has_value());
        EXPECT_EQ(std::memcmp(wb.data(), big.data.data(), big.size), 0);
        for (size_t c = 0; c < kCanary; ++c) {
            EXPECT_EQ(wb[big.size + c], '\xcc');
        }
    }

    // 3. Multi-waiter (> 256 KiB) with partially overlapping dst = src + 100:
    // waiter 0 shares dst==src (skipped) while waiter 1 overlaps src, forcing
    // the overlap guard to fall back to whole-slice memmove rather than
    // corrupting later strips in a forward 256 KiB strip loop.
    {
        constexpr size_t kOverlapOff = 100;
        const auto& big = specs[4];  // k_multi, 600 KiB
        std::vector<char> shared(big.size + kOverlapOff + kCanary, '\xcc');
        std::promise<DataPath::Results<int64_t>> pl, pw0, pw1;
        data.Get({big.name}, {{{shared.data(), big.size}}})
            .via(io.executor(0))
            .start([&](auto&& r) { pl.set_value(std::move(r.value())); });
        ASSERT_TRUE(engine.WaitPending(1));
        data.Get({big.name}, {{{shared.data(), big.size}}})
            .via(io.executor(1))
            .start([&](auto&& r) { pw0.set_value(std::move(r.value())); });
        data.Get({big.name}, {{{shared.data() + kOverlapOff, big.size}}})
            .via(io.executor(1))
            .start([&](auto&& r) { pw1.set_value(std::move(r.value())); });
        ASSERT_TRUE(master.WaitFor(
            [&] { return data.GetStats().coalesce_waiters_in_flight == 2u; }));
        engine.ReleaseAll();
        ASSERT_TRUE(pl.get_future().get()[0].has_value());
        ASSERT_TRUE(pw0.get_future().get()[0].has_value());
        ASSERT_TRUE(pw1.get_future().get()[0].has_value());
        EXPECT_EQ(
            std::memcmp(shared.data() + kOverlapOff, big.data.data(), big.size),
            0);
        for (size_t c = 0; c < kCanary; ++c) {
            EXPECT_EQ(shared[big.size + kOverlapOff + c], '\xcc');
        }
    }

    // 4. Inline fallback (coalesce_copy_workers.size() == 0) with multi-waiter
    // > 256 KiB strip fan-out.
    {
        WorkerPool inline_copy(0);
        DataPath inline_data(opts, &io, &write_workers, &read_workers,
                             /*poller=*/nullptr, /*engine=*/nullptr,
                             router.get(), cid, /*memory=*/nullptr, &engine,
                             /*read_staging=*/nullptr, &inline_copy);
        const std::vector<std::string> keys = {"k_two", "k_multi"};
        std::vector<char> l0(specs[2].size, 0), l1(specs[4].size, 0);
        std::vector<char> w0a(specs[2].size, 0), w1a(specs[4].size, 0);
        std::vector<char> w0b(specs[2].size, 0), w1b(specs[4].size, 0);
        std::promise<DataPath::Results<int64_t>> pl, pa, pb;
        inline_data
            .Get(keys, {{{l0.data(), l0.size()}}, {{l1.data(), l1.size()}}})
            .via(io.executor(0))
            .start([&](auto&& r) { pl.set_value(std::move(r.value())); });
        ASSERT_TRUE(engine.WaitPending(1));
        inline_data
            .Get(keys, {{{w0a.data(), w0a.size()}}, {{w1a.data(), w1a.size()}}})
            .via(io.executor(1))
            .start([&](auto&& r) { pa.set_value(std::move(r.value())); });
        inline_data
            .Get(keys, {{{w0b.data(), w0b.size()}}, {{w1b.data(), w1b.size()}}})
            .via(io.executor(0))
            .start([&](auto&& r) { pb.set_value(std::move(r.value())); });
        ASSERT_TRUE(master.WaitFor([&] {
            return inline_data.GetStats().coalesce_waiters_in_flight == 2u;
        }));
        engine.ReleaseAll();
        ASSERT_TRUE(pl.get_future().get()[0].has_value());
        ASSERT_TRUE(pa.get_future().get()[0].has_value());
        ASSERT_TRUE(pb.get_future().get()[0].has_value());
        EXPECT_EQ(std::memcmp(w0a.data(), specs[2].data.data(), specs[2].size),
                  0);
        EXPECT_EQ(std::memcmp(w1a.data(), specs[4].data.data(), specs[4].size),
                  0);
        EXPECT_EQ(std::memcmp(w0b.data(), specs[2].data.data(), specs[2].size),
                  0);
        EXPECT_EQ(std::memcmp(w1b.data(), specs[4].data.data(), specs[4].size),
                  0);
        EXPECT_EQ(inline_data.GetStats().local_copy_bytes,
                  2u * (specs[2].size + specs[4].size));
        inline_data.Stop();
    }

    data.Stop();
    engine.Close();
    router.reset();
    master.Stop();
    copy_workers.Stop();
    read_workers.Stop();
    write_workers.Stop();
    io.Stop();
}

TEST(ReadCoalesceTest, DedicatedCopyPoolIsolatedFromReadWorkers) {
    FakeMaster master;
    ASSERT_TRUE(master.Start());
    auto router =
        master_router::MasterRouter::Create(master.address(), "c", 2s);
    ASSERT_TRUE(router);

    auto inner = le::CreateLocalEngine("memory");
    ASSERT_TRUE(inner.has_value());
    GatedLocalEngine engine(std::move(*inner));
    le::Options eo;
    eo.capacity_bytes = 8 * kMiB;
    ASSERT_TRUE(engine.Open(eo, nullptr).has_value());

    const lm::Uuid cid{45, 29};
    std::vector<char> v1(300 * 1024), v2(16 * 1024);
    for (size_t i = 0; i < v1.size(); ++i)
        v1[i] = static_cast<char>((i * 19 + 7) & 0xff);
    for (size_t i = 0; i < v2.size(); ++i)
        v2[i] = static_cast<char>((i * 23 + 3) & 0xff);
    auto put = syncAwait(le::Put(engine,
                                 {{.key = DiskTier::StorageKey("default", "k1"),
                                   .value = {{v1.data(), v1.size()}},
                                   .meta = {}},
                                  {.key = DiskTier::StorageKey("default", "k2"),
                                   .value = {{v2.data(), v2.size()}},
                                   .meta = {}}},
                                 le::Priority::kP1));
    for (auto ec : put) ASSERT_EQ(ec, ErrorCode::OK);
    auto rep = [&](uint64_t id, size_t size) {
        return lm::ReplicaDescriptor{
            .id = id,
            .descriptor_variant =
                lm::LocalDiskDescriptor{.client_id = cid,
                                        .object_size = size,
                                        .transport_endpoint = "127.0.0.1:9"},
            .status = lm::ReplicaStatus::COMPLETE};
    };
    master.AddObject("k1", rep(1, v1.size()));
    master.AddObject("k2", rep(2, v2.size()));

    IoThreads io(2);
    io.Start();
    WorkerPool write_workers(1), read_workers(1), copy_workers(2);
    DataPath::Options opts;
    opts.read_coalesce = ReadCoalesceMode::kOn;
    DataPath data(opts, &io, &write_workers, &read_workers,
                  /*poller=*/nullptr, /*engine=*/nullptr, router.get(), cid,
                  /*memory=*/nullptr, &engine, /*read_staging=*/nullptr,
                  &copy_workers);

    // 1. Block the sole read_workers thread: coalesced fan-out copy must still
    // finish on copy_workers without waiting for read_workers.
    {
        std::promise<void> rw_busy, rw_release;
        auto rw_fut = rw_release.get_future().share();
        read_workers.Post([&] {
            rw_busy.set_value();
            rw_fut.wait();
        });
        ASSERT_EQ(rw_busy.get_future().wait_for(5s), std::future_status::ready);

        engine.SetGated(true);
        std::vector<char> l1(v1.size(), 0), l2(v2.size(), 0);
        std::vector<char> w1a(v1.size(), 0), w2a(v2.size(), 0);
        std::vector<char> w1b(v1.size(), 0), w2b(v2.size(), 0);
        std::promise<DataPath::Results<int64_t>> pl, pa, pb;
        data.Get({"k1", "k2"},
                 {{{l1.data(), l1.size()}}, {{l2.data(), l2.size()}}})
            .via(io.executor(0))
            .start([&](auto&& r) { pl.set_value(std::move(r.value())); });
        ASSERT_TRUE(engine.WaitPending(1));
        data.Get({"k1", "k2"},
                 {{{w1a.data(), w1a.size()}}, {{w2a.data(), w2a.size()}}})
            .via(io.executor(1))
            .start([&](auto&& r) { pa.set_value(std::move(r.value())); });
        data.Get({"k1", "k2"},
                 {{{w1b.data(), w1b.size()}}, {{w2b.data(), w2b.size()}}})
            .via(io.executor(0))
            .start([&](auto&& r) { pb.set_value(std::move(r.value())); });
        ASSERT_TRUE(master.WaitFor(
            [&] { return data.GetStats().coalesce_waiters_in_flight == 2u; }));

        engine.ReleaseAll();
        auto fl = pl.get_future();
        auto fa = pa.get_future();
        auto fb = pb.get_future();
        ASSERT_EQ(fl.wait_for(5s), std::future_status::ready);
        ASSERT_EQ(fa.wait_for(5s), std::future_status::ready);
        ASSERT_EQ(fb.wait_for(5s), std::future_status::ready);
        ASSERT_TRUE(fl.get()[0].has_value());
        ASSERT_TRUE(fa.get()[0].has_value());
        ASSERT_TRUE(fb.get()[0].has_value());
        EXPECT_EQ(std::memcmp(w1a.data(), v1.data(), v1.size()), 0);
        EXPECT_EQ(std::memcmp(w2a.data(), v2.data(), v2.size()), 0);
        EXPECT_EQ(std::memcmp(w1b.data(), v1.data(), v1.size()), 0);
        EXPECT_EQ(std::memcmp(w2b.data(), v2.data(), v2.size()), 0);

        rw_release.set_value();
    }

    // 2. Block all copy_workers threads: coalesced fan-out pauses in
    // copy_workers (proving it runs there), while a solo multi-part Get that
    // copies out of read staging on read_workers still completes immediately.
    {
        std::promise<void> c0_busy, c1_busy, c_release;
        auto c_fut = c_release.get_future().share();
        copy_workers.Post([&] {
            c0_busy.set_value();
            c_fut.wait();
        });
        copy_workers.Post([&] {
            c1_busy.set_value();
            c_fut.wait();
        });
        ASSERT_EQ(c0_busy.get_future().wait_for(5s), std::future_status::ready);
        ASSERT_EQ(c1_busy.get_future().wait_for(5s), std::future_status::ready);

        engine.SetGated(true);
        std::vector<char> l1(v1.size(), 0), w1(v1.size(), 0);
        std::promise<DataPath::Results<int64_t>> pl, pw;
        data.Get({"k1"}, {{{l1.data(), l1.size()}}})
            .via(io.executor(0))
            .start([&](auto&& r) { pl.set_value(std::move(r.value())); });
        ASSERT_TRUE(engine.WaitPending(1));
        data.Get({"k1"}, {{{w1.data(), w1.size()}}})
            .via(io.executor(1))
            .start([&](auto&& r) { pw.set_value(std::move(r.value())); });
        ASSERT_TRUE(master.WaitFor(
            [&] { return data.GetStats().coalesce_waiters_in_flight == 1u; }));

        engine.SetGated(false);
        engine.ReleaseAll();
        ASSERT_TRUE(master.WaitFor(
            [&] { return data.GetStats().coalesce_flights_in_flight == 0u; }));
        auto fl = pl.get_future();
        auto fw = pw.get_future();
        EXPECT_EQ(fl.wait_for(30ms), std::future_status::timeout);
        EXPECT_EQ(fw.wait_for(30ms), std::future_status::timeout);

        // Solo multi-part Get uses read_workers for staging copy; must not
        // block behind copy_workers.
        std::vector<char> p_a(5000, 0), p_b(v2.size() - 5000, 0);
        std::promise<DataPath::Results<int64_t>> p_solo;
        data.Get({"k2"}, {{{p_a.data(), p_a.size()}, {p_b.data(), p_b.size()}}})
            .via(io.executor(0))
            .start([&](auto&& r) { p_solo.set_value(std::move(r.value())); });
        auto f_solo = p_solo.get_future();
        ASSERT_EQ(f_solo.wait_for(5s), std::future_status::ready);
        ASSERT_TRUE(f_solo.get()[0].has_value());
        EXPECT_EQ(std::memcmp(p_a.data(), v2.data(), p_a.size()), 0);
        EXPECT_EQ(std::memcmp(p_b.data(), v2.data() + p_a.size(), p_b.size()),
                  0);

        c_release.set_value();
        ASSERT_EQ(fl.wait_for(5s), std::future_status::ready);
        ASSERT_EQ(fw.wait_for(5s), std::future_status::ready);
        ASSERT_TRUE(fl.get()[0].has_value());
        ASSERT_TRUE(fw.get()[0].has_value());
        EXPECT_EQ(std::memcmp(w1.data(), v1.data(), v1.size()), 0);
    }

    data.Stop();
    engine.Close();
    router.reset();
    master.Stop();
    copy_workers.Stop();
    read_workers.Stop();
    write_workers.Stop();
    io.Stop();
}

// Two TCP TE instances: the poller reports a write and a read done, and a
// transfer to memory nobody registered failed.
TEST(TransferPollerTest, ReportsCompletionAndFailure) {
    auto local = NewTcpEngine();
    auto remote = NewTcpEngine();
    ASSERT_TRUE(local && remote);
    std::vector<char> src(4 * kMiB, 'a'), dst(4 * kMiB, 0);
    ASSERT_EQ(local->registerLocalMemory(src.data(), src.size(),
                                         kWildcardLocation, true, true),
              0);
    ASSERT_EQ(remote->registerLocalMemory(dst.data(), dst.size(),
                                          kWildcardLocation, true, true),
              0);
    const SegmentHandle target =
        local->openSegment(remote->getLocalIpAndPort());
    ASSERT_NE(target, static_cast<SegmentHandle>(-1));

    IoThreads io(1);
    io.Start();
    TransferPoller poller(local.get());
    poller.Start();

    auto transfer = [&](uint64_t remote_addr,
                        size_t length) -> Lazy<TransferResult> {
        const BatchID batch = local->allocateBatchID(2);
        std::vector<TransferRequest> requests(2);
        for (size_t i = 0; i < 2; ++i) {
            requests[i].opcode = TransferRequest::WRITE;
            requests[i].source = src.data() + i * length;
            requests[i].target_id = target;
            requests[i].target_offset = remote_addr + i * length;
            requests[i].length = length;
        }
        if (!local->submitTransfer(batch, requests).ok()) {
            co_return TransferResult{.ok = false, .task_ok = {}};
        }
        auto result = co_await poller.Wait(batch, requests.size());
        // Every task ended, failed ones too: the batch can be freed.
        EXPECT_TRUE(local->freeBatchID(batch).ok());
        co_return result;
    };
    auto ok = syncAwait(transfer(reinterpret_cast<uint64_t>(dst.data()), kMiB)
                            .via(io.control()));
    EXPECT_TRUE(ok.ok);
    EXPECT_EQ(std::string(dst.data(), 4), "aaaa");
    EXPECT_EQ(dst[2 * kMiB - 1], 'a');
    EXPECT_EQ(poller.in_flight(), 0u);

    auto bad = syncAwait(transfer(0x10, kMiB).via(io.control()));
    EXPECT_FALSE(bad.ok);

    // Each task's end as it is seen: one good and one bad in a batch.
    auto mixed = [&]() -> Lazy<std::pair<TransferResult, std::vector<int>>> {
        const BatchID batch = local->allocateBatchID(2);
        std::vector<TransferRequest> requests(2);
        for (size_t i = 0; i < 2; ++i) {
            requests[i].opcode = TransferRequest::WRITE;
            requests[i].source = src.data();
            requests[i].target_id = target;
            requests[i].target_offset =
                i == 0 ? reinterpret_cast<uint64_t>(dst.data()) : 0x10;
            requests[i].length = kMiB;
        }
        EXPECT_TRUE(local->submitTransfer(batch, requests).ok());
        std::atomic<uint8_t> ended[2] = {TransferPoller::kPending,
                                         TransferPoller::kPending};
        auto result = co_await poller.Wait(batch, 2, ended);
        EXPECT_TRUE(local->freeBatchID(batch).ok());
        co_return std::pair{result,
                            std::vector<int>{ended[0].load(), ended[1].load()}};
    };
    auto [result, ended] = syncAwait(mixed().via(io.control()));
    EXPECT_FALSE(result.ok);
    EXPECT_EQ(result.task_ok, (std::vector<bool>{true, false}));
    EXPECT_EQ(ended, (std::vector<int>{TransferPoller::kOk,
                                       TransferPoller::kFailed}));

    poller.Stop();
    io.Stop();
    remote->unregisterLocalMemory(dst.data());
    local->unregisterLocalMemory(src.data());
}

// ------------------------------------------------------- peer leases

TEST(PeerLeasesTest, DownUntilUpAndForgottenWhenNoLongerAsked) {
    PeerLeases leases(50ms, 200ms);
    EXPECT_EQ(leases.Admit("a"), PeerLeases::Admission::kGo);
    auto found = leases.Down("a");
    EXPECT_TRUE(found.tripped);
    EXPECT_TRUE(found.start_prober);
    // Down again while its prober runs: no second prober, no second trip.
    found = leases.Down("a");
    EXPECT_FALSE(found.tripped);
    EXPECT_FALSE(found.start_prober);
    EXPECT_EQ(leases.Admit("a"), PeerLeases::Admission::kRefused);
    // Past down_for with a prober: still refused; it decides.
    std::this_thread::sleep_for(80ms);
    EXPECT_EQ(leases.Admit("a"), PeerLeases::Admission::kRefused);
    EXPECT_TRUE(leases.KeepProbing("a", false));
    EXPECT_TRUE(leases.Up("a").has_value());
    EXPECT_EQ(leases.Admit("a"), PeerLeases::Admission::kGo);
    EXPECT_FALSE(leases.KeepProbing("a", false));  // up: the prober ends
    // Without a prober, past down_for: the first to come probes.
    leases.Down("b");
    leases.ProberEnded("b");
    std::this_thread::sleep_for(80ms);
    EXPECT_EQ(leases.Admit("b"), PeerLeases::Admission::kProbeFirst);
    EXPECT_EQ(leases.Admit("b"), PeerLeases::Admission::kRefused);
    // Asked about: kept. Renewals by the prober do not count as asked.
    leases.Down("c");
    for (int i = 0; i < 4; ++i) {
        std::this_thread::sleep_for(80ms);
        EXPECT_EQ(leases.Admit("c"), PeerLeases::Admission::kRefused);
        EXPECT_TRUE(leases.KeepProbing("c", false));
        leases.Down("c", /*failure=*/false);
    }
    bool forgotten = false;
    for (int i = 0; i < 4; ++i) {
        std::this_thread::sleep_for(80ms);
        if (!leases.KeepProbing("c", false, &forgotten)) break;
        leases.Down("c", /*failure=*/false);
    }
    EXPECT_TRUE(forgotten);
    EXPECT_EQ(leases.Admit("c"), PeerLeases::Admission::kGo);
    const auto s = leases.GetStats();
    EXPECT_EQ(s.trips, 3u);
    EXPECT_EQ(s.releases, 1u);
    EXPECT_EQ(s.forgotten, 1u);
    EXPECT_EQ(s.down, 1u);  // b
}

// Choosing a replica asks IsDown (cross-host-replica.md 4.2): it says what
// Admit would, but counts nothing as refused and never takes the probe.
TEST(PeerLeasesTest, IsDownNeitherRefusesNorTakesTheProbe) {
    PeerLeases leases(50ms, 200ms);
    EXPECT_FALSE(leases.IsDown("a"));  // never down
    leases.Down("a");
    EXPECT_TRUE(leases.IsDown("a"));
    EXPECT_TRUE(leases.IsDown("a"));
    EXPECT_EQ(leases.GetStats().refused, 0u);
    // Its lease over and no prober: not down for IsDown, and the probe is
    // still there for the first Admit to take.
    leases.ProberEnded("a");
    std::this_thread::sleep_for(80ms);
    EXPECT_FALSE(leases.IsDown("a"));
    EXPECT_EQ(leases.Admit("a"), PeerLeases::Admission::kProbeFirst);
    EXPECT_TRUE(leases.IsDown("a"));  // probing now
    EXPECT_EQ(leases.GetStats().refused, 0u);
    EXPECT_TRUE(leases.Up("a").has_value());
    EXPECT_FALSE(leases.IsDown("a"));
    // It counts as asked about: a peer IsDown is asked of is kept.
    leases.Down("b");
    for (int i = 0; i < 4; ++i) {
        std::this_thread::sleep_for(80ms);
        EXPECT_TRUE(leases.IsDown("b"));
        EXPECT_TRUE(leases.KeepProbing("b", false));
        leases.Down("b", /*failure=*/false);
    }
    EXPECT_EQ(leases.GetStats().forgotten, 0u);
    EXPECT_EQ(leases.GetStats().refused, 0u);
}

// ------------------------------------------------------- reserved keys

class TempDir {
   public:
    TempDir() {
        char tmpl[] = "/tmp/rc_test_XXXXXX";
        path = mkdtemp(tmpl);
    }
    ~TempDir() { std::filesystem::remove_all(path); }
    std::string path;
};

le::Options BucketOptions(const std::string& path) {
    le::Options options;
    options.path = path;
    options.capacity_bytes = 64 * kMiB;
    options.direct_io = false;  // /tmp may be tmpfs
    options.sq_poll_idle_ms = 0;
    options.worker_threads = 1;
    return options;
}

TEST(ReservedKeysTest, InstanceIdAndSegmentsSurviveAReopen) {
    TempDir dir;
    IoThreads io(1);
    io.Start();
    legacy_master::Uuid first;
    for (int round = 0; round < 2; ++round) {
        auto engine = le::CreateLocalEngine("bucket");
        ASSERT_TRUE(engine);
        ASSERT_TRUE((*engine)->Open(BucketOptions(dir.path), nullptr));
        ReservedKeys keys(engine->get(), io.control());
        auto id = syncAwait(keys.LoadOrCreateInstanceId().via(io.control()));
        ASSERT_TRUE(id);
        auto segments = syncAwait(keys.LoadMemorySegments().via(io.control()));
        ASSERT_TRUE(segments);
        if (round == 0) {
            first = *id;
            EXPECT_TRUE(segments->empty());
            EXPECT_EQ(syncAwait(keys.SaveMemorySegments({{1, 2}, {3, 4}})
                                    .via(io.control())),
                      ErrorCode::OK);
        } else {
            EXPECT_EQ(*id, first);
            ASSERT_EQ(segments->size(), 2u);
            EXPECT_EQ((*segments)[1], legacy_master::Uuid(3, 4));
        }
        // Reserved keys stay out of a scan's way: they are never evicted.
        EXPECT_EQ((*engine)->GetStats().forever_bytes > 0, true);
        (*engine)->Close();
    }
    io.Stop();
}

// ------------------------------------------- the memory segment, phase 1

class RealClientTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() { te_ = NewTcpEngine().release(); }
    static void TearDownTestSuite() {
        delete te_;
        te_ = nullptr;
    }
    void SetUp() override {
        ASSERT_NE(te_, nullptr);
        ASSERT_TRUE(master_.Start());
        socket_ =
            "/tmp/rc_sock_" + std::to_string(getpid()) + "_" +
            ::testing::UnitTest::GetInstance()->current_test_info()->name();
    }
    void TearDown() override {
        ::unlink(socket_.c_str());
        master_.Stop();
    }

    RealClient::Options ClientOptions() {
        RealClient::Options options;
        options.master_server_address = master_.address();
        options.local_hostname = "10.0.0.1:12345";
        options.memory_engine_socket = socket_;
        options.local_engine_type = "bucket";
        options.local_engine = BucketOptions(dir_.path);
        options.retire_after = 300ms;
        options.ping_interval = 50ms;
        options.transfer_engine = te_;
        options.rpc_port = 0;
        options.ipc_socket_name = "rc_" + socket_.substr(5);
        options.disk_tier = false;  // real_client_data_test.cpp, DiskTierTest
        return options;
    }
    me::Options EngineOptions() {
        return me::Options{.size_bytes = 8 * kMiB,
                           .numa_nodes = {me::kNoNumaBinding},
                           .transfer_engine = te_,
                           .protocol = "tcp"};
    }
    static legacy_master::Uuid IdOf(const me::MemoryEngine& engine) {
        return {engine.segment().segment_id.high,
                engine.segment().segment_id.low};
    }

    static TransferEngine* te_;
    FakeMaster master_;
    TempDir dir_;
    std::string socket_;
};

TransferEngine* RealClientTest::te_ = nullptr;

TEST_F(RealClientTest, StandaloneEngineIsMountedWithItsTe) {
    RealClient client;
    ASSERT_TRUE(client.Start(ClientOptions()));
    me::MemoryEngine engine;
    me::SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(socket_));
    ASSERT_TRUE(engine.Open(EngineOptions(), &registrar));

    const auto id = IdOf(engine);
    auto mounted = master_.GetSegment(id);
    ASSERT_TRUE(mounted);
    EXPECT_EQ(mounted->base, engine.segment().base);
    EXPECT_EQ(mounted->size, engine.segment().size);
    EXPECT_EQ(mounted->te_endpoint, te_->getLocalIpAndPort());
    EXPECT_EQ(mounted->protocol, "tcp");
    EXPECT_EQ(mounted->name, "10.0.0.1:12345");
    EXPECT_EQ(mounted->host_id, "10.0.0.1");
    EXPECT_EQ(*master_.Owner(id), client.client_id());
    ASSERT_TRUE(client.memory()->segment());
    EXPECT_EQ(client.memory()->segment()->info.segment_id,
              engine.segment().segment_id);

    // The heartbeat goes on and the master knows the client: no remount
    // after the mount (one, empty, at the first ping, as with 1.x).
    const auto remounts = master_.Count("ReMountSegment");
    const auto pings = client.session()->GetState().pings;
    ASSERT_TRUE(master_.WaitFor(
        [&] { return client.session()->GetState().pings > pings + 2; }));
    EXPECT_EQ(master_.Count("ReMountSegment"), remounts);
    EXPECT_LE(remounts, 1u);

    engine.Close(200ms);
    EXPECT_FALSE(master_.HasSegment(id));
    EXPECT_EQ(master_.Calls("GracefulUnmountSegment").at(0).grace_ms, 200u);
    registrar.Stop();
}

TEST_F(RealClientTest, MasterForgettingTheClientGetsARemount) {
    RealClient client;
    ASSERT_TRUE(client.Start(ClientOptions()));
    me::MemoryEngine engine;
    me::SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(socket_));
    ASSERT_TRUE(engine.Open(EngineOptions(), &registrar));
    master_.ForgetClients();  // TTL expired, or a new leader
    ASSERT_TRUE(
        master_.WaitFor([&] { return master_.HasSegment(IdOf(engine)); }));
    auto remounts = master_.Calls("ReMountSegment");
    ASSERT_FALSE(remounts.empty());
    ASSERT_EQ(remounts.back().segments.size(), 1u);
    EXPECT_EQ(remounts.back().segments[0].id, IdOf(engine));
    engine.Close(0ms);
    registrar.Stop();
}

TEST_F(RealClientTest, MountWaitsForAMasterThatIsDown) {
    master_.mount_error = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    RealClient client;
    ASSERT_TRUE(client.Start(ClientOptions()));
    me::MemoryEngine engine;
    me::SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(socket_));
    auto opened = std::async(std::launch::async, [&] {
        return engine.Open(EngineOptions(), &registrar).has_value();
    });
    ASSERT_TRUE(
        master_.WaitFor([&] { return master_.Count("MountSegment") >= 2; }));
    EXPECT_EQ(opened.wait_for(0ms), std::future_status::timeout);
    master_.mount_error = ErrorCode::OK;
    EXPECT_TRUE(opened.get());
    EXPECT_TRUE(master_.HasSegment(IdOf(engine)));
    EXPECT_GE(client.memory()->GetStats().mount_retries, 1u);
    engine.Close(0ms);
    registrar.Stop();
}

TEST_F(RealClientTest, RefusedMountFailsTheEngine) {
    master_.mount_error = ErrorCode::INVALID_PARAMS;
    RealClient client;
    ASSERT_TRUE(client.Start(ClientOptions()));
    me::MemoryEngine engine;
    me::SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(socket_));
    auto opened = engine.Open(EngineOptions(), &registrar);
    ASSERT_FALSE(opened);
    EXPECT_EQ(opened.error(), ErrorCode::INVALID_PARAMS);
    registrar.Stop();
}

// The real client restarts; the engine keeps its segment, the master keeps
// it under the same client id, nothing is unmounted.
TEST_F(RealClientTest, RealClientRestartKeepsTheSegment) {
    me::MemoryEngine engine;
    me::SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(socket_));
    legacy_master::Uuid client_id;
    {
        RealClient client;
        ASSERT_TRUE(client.Start(ClientOptions()));
        client_id = client.client_id();
        ASSERT_TRUE(engine.Open(EngineOptions(), &registrar));
    }  // stops: the engine's connection drops
    const auto id = IdOf(engine);
    EXPECT_TRUE(master_.HasSegment(id));

    RealClient again;
    ASSERT_TRUE(again.Start(ClientOptions()));
    EXPECT_EQ(again.client_id(), client_id);
    ASSERT_TRUE(
        master_.WaitFor([&] { return again.memory()->segment().has_value(); }));
    std::this_thread::sleep_for(500ms);  // past retire_after
    EXPECT_TRUE(master_.HasSegment(id));
    EXPECT_EQ(master_.Count("UnmountSegment"), 0u);
    EXPECT_EQ(*master_.Owner(id), client_id);
    engine.Close(0ms);
    registrar.Stop();
}

// Both restart: the old segment's memory is gone, so it is unmounted once
// the new engine registers its new segment.
TEST_F(RealClientTest, EngineRestartedMeanwhileRetiresTheOldSegment) {
    legacy_master::Uuid old_id;
    {
        me::MemoryEngine engine;
        me::SocketRegistrar registrar(&engine);
        ASSERT_TRUE(registrar.Start(socket_));
        RealClient client;
        ASSERT_TRUE(client.Start(ClientOptions()));
        ASSERT_TRUE(engine.Open(EngineOptions(), &registrar));
        old_id = IdOf(engine);
        // The real client goes first; the engine then dies without
        // anyone to tell (kill -9 of both).
        client.Stop();
        registrar.Stop();
        engine.Close(0ms);  // its Unregister fails: nobody there
    }
    EXPECT_TRUE(master_.HasSegment(old_id));

    RealClient client;
    ASSERT_TRUE(client.Start(ClientOptions()));
    me::MemoryEngine engine;
    me::SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(socket_));
    ASSERT_TRUE(engine.Open(EngineOptions(), &registrar));
    EXPECT_FALSE(master_.HasSegment(old_id));
    EXPECT_TRUE(master_.HasSegment(IdOf(engine)));
    EXPECT_EQ(client.memory()->GetStats().retired, 1u);
    engine.Close(0ms);
    registrar.Stop();
}

// Both restart, and the engine does not come back in time.
TEST_F(RealClientTest, EngineNotBackInTimeRetiresTheOldSegment) {
    legacy_master::Uuid old_id;
    {
        me::MemoryEngine engine;
        me::SocketRegistrar registrar(&engine);
        ASSERT_TRUE(registrar.Start(socket_));
        RealClient client;
        ASSERT_TRUE(client.Start(ClientOptions()));
        ASSERT_TRUE(engine.Open(EngineOptions(), &registrar));
        old_id = IdOf(engine);
        client.Stop();
        registrar.Stop();
        engine.Close(0ms);
    }
    RealClient client;
    ASSERT_TRUE(client.Start(ClientOptions()));
    ASSERT_TRUE(master_.WaitFor([&] { return !master_.HasSegment(old_id); }));
    EXPECT_EQ(client.memory()->GetStats().retired, 1u);
}

// The engine dies (kill -9): the segment is unmounted at once, and the
// restarted engine's new one mounted.
TEST_F(RealClientTest, EngineLossUnmountsAtOnce) {
    RealClient client;
    ASSERT_TRUE(client.Start(ClientOptions()));
    legacy_master::Uuid old_id;
    {
        me::MemoryEngine engine;
        me::SocketRegistrar registrar(&engine);
        ASSERT_TRUE(registrar.Start(socket_));
        ASSERT_TRUE(engine.Open(EngineOptions(), &registrar));
        old_id = IdOf(engine);
        registrar.Stop();  // the socket closes as when the process dies
        ASSERT_TRUE(
            master_.WaitFor([&] { return !master_.HasSegment(old_id); }));
        EXPECT_EQ(client.memory()->GetStats().lost, 1u);
        EXPECT_FALSE(client.memory()->segment());
        engine.Close(0ms);
    }
    me::MemoryEngine engine;
    me::SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(socket_));
    ASSERT_TRUE(engine.Open(EngineOptions(), &registrar));
    EXPECT_TRUE(master_.HasSegment(IdOf(engine)));
    engine.Close(0ms);
    registrar.Stop();
}

// The engine dying while a copy within this host reads its memory: the
// host lets go of the mapping only once the copy is done.
TEST_F(RealClientTest, EngineLossWaitsForLocalCopies) {
    RealClient client;
    ASSERT_TRUE(client.Start(ClientOptions()));
    me::MemoryEngine engine;
    me::SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(socket_));
    ASSERT_TRUE(engine.Open(EngineOptions(), &registrar));
    auto copying = client.memory()->local();  // a copy in flight
    ASSERT_TRUE(copying);
    registrar.Stop();  // the engine dies
    std::this_thread::sleep_for(300ms);
    EXPECT_EQ(client.memory()->GetStats().lost, 0u);  // still waiting
    EXPECT_FALSE(client.memory()->local());           // no new copies
    copying.reset();
    ASSERT_TRUE(
        master_.WaitFor([&] { return client.memory()->GetStats().lost == 1; }));
    engine.Close(0ms);
}

TEST_F(RealClientTest, InProcessEngineIsMountedAndUnmountedAtStop) {
    auto options = ClientOptions();
    options.memory_engine_socket.clear();
    options.in_process_memory = EngineOptions();
    options.memory_grace = 100ms;
    legacy_master::Uuid id;
    {
        RealClient client;
        ASSERT_TRUE(client.Start(options));
        const auto hosted = client.memory()->segment();  // a copy
        ASSERT_TRUE(hosted);
        id = {hosted->info.segment_id.high, hosted->info.segment_id.low};
        EXPECT_TRUE(master_.HasSegment(id));
    }
    EXPECT_FALSE(master_.HasSegment(id));
    EXPECT_EQ(master_.Calls("GracefulUnmountSegment").at(0).grace_ms, 100u);
}

// A master reached through etcd moves (a failover) and the old one goes
// away: the client follows master-router to the new leader and remounts
// there.
TEST_F(RealClientTest, FailoverFollowsTheLeader) {
    FakeMaster second;
    ASSERT_TRUE(second.Start());
    FakeEtcd etcd;
    ASSERT_TRUE(etcd.started());
    etcd.Put("mooncake-store/mooncake_cluster/master_view", master_.address());
    auto options = ClientOptions();
    options.master_server_address = etcd.address();
    RealClient client;
    ASSERT_TRUE(client.Start(options));
    me::MemoryEngine engine;
    me::SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(socket_));
    ASSERT_TRUE(engine.Open(EngineOptions(), &registrar));
    EXPECT_TRUE(master_.HasSegment(IdOf(engine)));

    // As Simple HA: the old view goes with its lease, the new leader puts
    // its own.
    master_.Stop();
    etcd.Delete("mooncake-store/mooncake_cluster/master_view");
    etcd.Put("mooncake-store/mooncake_cluster/master_view", second.address());
    ASSERT_TRUE(
        second.WaitFor([&] { return second.HasSegment(IdOf(engine)); }));
    EXPECT_EQ(client.session()->GetState().master_address, second.address());
    EXPECT_GE(second.Count("ReMountSegment"), 1u);
    engine.Close(0ms);
    registrar.Stop();
}

// A new leader is followed at once, not after pings fail: here the old
// leader still answers them (as one that lost its lease but not its
// process may, for a while).
TEST_F(RealClientTest, ANewLeaderIsFollowedWithoutWaitingForPingsToFail) {
    FakeMaster second;
    ASSERT_TRUE(second.Start());
    FakeEtcd etcd;
    ASSERT_TRUE(etcd.started());
    etcd.Put("mooncake-store/c1/master_view", master_.address());
    auto options = ClientOptions();
    options.master_server_address = etcd.address();
    options.cluster_id = "c1";
    options.ping_interval = 1s;  // a ping's failure would take seconds
    RealClient client;
    ASSERT_TRUE(client.Start(options));
    me::MemoryEngine engine;
    me::SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(socket_));
    ASSERT_TRUE(engine.Open(EngineOptions(), &registrar));
    ASSERT_TRUE(master_.HasSegment(IdOf(engine)));

    const auto start = std::chrono::steady_clock::now();
    etcd.Put("mooncake-store/c1/master_view", second.address());
    ASSERT_TRUE(
        second.WaitFor([&] { return second.HasSegment(IdOf(engine)); }));
    EXPECT_LT(std::chrono::steady_clock::now() - start, 500ms);
    const auto s = client.session()->GetState();
    EXPECT_EQ(s.master_address, second.address());
    EXPECT_EQ(s.ping_failures, 0u);
    EXPECT_EQ(s.leader_changes, 1u);
    const std::string text = client.RenderMetrics();
    const size_t at =
        text.find("\nmooncake_client_master_leader_changes_total{");
    ASSERT_NE(at, std::string::npos) << text;
    EXPECT_EQ(text.substr(text.find('}', at) + 1, 3), " 1\n");
    EXPECT_NE(text.find("mooncake_master_router_ready{"), std::string::npos);
    engine.Close(0ms);
    registrar.Stop();
}

// The old leader gone silent, as a crashed master is while its process
// tears down (seconds for a big one) or a host cut off: the ping waiting on
// it (5 s) is given up at once for the new leader, and the wake that came
// meanwhile is not lost (the test env, 2026-11-18: 2.6-3.1 s).
TEST_F(RealClientTest, AFrozenLeaderIsLeftAtOnce) {
    FakeMaster second;
    ASSERT_TRUE(second.Start());
    FakeEtcd etcd;
    ASSERT_TRUE(etcd.started());
    etcd.Put("mooncake-store/c1/master_view", master_.address());
    auto options = ClientOptions();
    options.master_server_address = etcd.address();
    options.cluster_id = "c1";
    options.ping_interval = 1s;
    RealClient client;
    ASSERT_TRUE(client.Start(options));
    me::MemoryEngine engine;
    me::SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(socket_));
    ASSERT_TRUE(engine.Open(EngineOptions(), &registrar));
    ASSERT_TRUE(master_.HasSegment(IdOf(engine)));

    master_.frozen = true;
    // A ping held by it.
    ASSERT_TRUE(master_.WaitFor([&] { return master_.held.load() > 0; }, 3s));
    const auto start = std::chrono::steady_clock::now();
    etcd.Delete("mooncake-store/c1/master_view");
    etcd.Put("mooncake-store/c1/master_view", second.address());
    ASSERT_TRUE(
        second.WaitFor([&] { return second.HasSegment(IdOf(engine)); }));
    EXPECT_LT(std::chrono::steady_clock::now() - start, 500ms);
    EXPECT_EQ(client.session()->GetState().master_address, second.address());
    master_.frozen = false;
    engine.Close(0ms);
    registrar.Stop();
}

// Its memory registers with its own cluster (--cluster_id, as 1.x), a
// member of the root's vnode table on an etcd of its own, not with the
// root (--root_cluster_id).
TEST_F(RealClientTest, RegistersWithItsHomeCluster) {
    FakeMaster home;
    ASSERT_TRUE(home.Start());
    FakeEtcd root, member;
    ASSERT_TRUE(root.started() && member.started());
    root.Put("mooncake-store/A/master_view", master_.address());
    member.Put("mooncake-store/B/master_view", home.address());
    root.Put("mooncake-store/A/vnode_table",
             "{\"version\":1,\"masters\":{\"A\":\"" + root.address() +
                 "\",\"B\":\"" + member.address() +
                 "\"},\"vnodes\":[{\"from\":0,\"to\":4095,\"master\":"
                 "\"A\"}]}");
    auto options = ClientOptions();
    options.master_server_address = member.address();
    options.cluster_id = "B";
    options.root_master_address = root.address();
    options.root_cluster_id = "A";
    RealClient client;
    ASSERT_TRUE(client.Start(options));
    me::MemoryEngine engine;
    me::SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(socket_));
    ASSERT_TRUE(engine.Open(EngineOptions(), &registrar));
    EXPECT_TRUE(home.HasSegment(IdOf(engine)));
    EXPECT_FALSE(master_.HasSegment(IdOf(engine)));
    EXPECT_EQ(client.session()->home_cluster_id(), "B");
    // The table copied to its home cluster's etcd (after up to 10 s).
    ASSERT_TRUE(master_.WaitFor(
        [&] { return !member.Get("mooncake-store/B/vnode_table").empty(); },
        15s));
    engine.Close(0ms);
    registrar.Stop();
}

// A member cluster deployed before the root's table: its clients register
// its master on the root's etcd for the table's tool (master-router.md
// 3.1), and what the host gives registers with it already; no key goes to
// it until the table gives it vnodes.
TEST_F(RealClientTest, AMemberRegistersItsMasterBeforeTheTable) {
    FakeMaster home;
    ASSERT_TRUE(home.Start());
    FakeEtcd root, member;
    ASSERT_TRUE(root.started() && member.started());
    root.Put("mooncake-store/A/master_view", master_.address());
    member.Put("mooncake-store/B/master_view", home.address());
    auto options = ClientOptions();
    options.master_server_address = member.address();
    options.cluster_id = "B";
    options.root_master_address = root.address();
    options.root_cluster_id = "A";
    RealClient client;
    ASSERT_TRUE(client.Start(options));
    EXPECT_EQ(root.Get("mooncake-store/A/masters/B"), member.address());
    me::MemoryEngine engine;
    me::SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(socket_));
    ASSERT_TRUE(engine.Open(EngineOptions(), &registrar));
    EXPECT_TRUE(home.HasSegment(IdOf(engine)));
    EXPECT_FALSE(master_.HasSegment(IdOf(engine)));
    engine.Close(0ms);
    registrar.Stop();
}

// ------------------------------------------- the cluster of what it gives

// The root A's table with B on an etcd of its own; this host's disk and
// memory engine (in its own process) register with its cluster, kept in
// the local engine across restarts (architecture.md 6.3).
class HomeClusterTest : public RealClientTest {
   protected:
    void SetUp() override {
        RealClientTest::SetUp();
        ASSERT_TRUE(home_.Start());
        ASSERT_TRUE(root_.started() && member_.started());
        root_.Put("mooncake-store/A/master_view", master_.address());
        member_.Put("mooncake-store/B/master_view", home_.address());
        root_.Put("mooncake-store/A/vnode_table",
                  "{\"version\":1,\"masters\":{\"A\":\"" + root_.address() +
                      "\",\"B\":\"" + member_.address() +
                      "\"},\"vnodes\":[{\"from\":0,\"to\":4095,\"master\":"
                      "\"A\"}]}");
    }
    // This host in `cluster` (its master `address`, else its etcd here).
    RealClient::Options Options(const std::string& cluster,
                                std::string address = "") {
        auto options = ClientOptions();
        options.master_server_address = !address.empty() ? address
                                        : cluster == "A" ? root_.address()
                                        : cluster == "B" ? member_.address()
                                                         : "etcd://127.0.0.1:1";
        options.cluster_id = cluster;
        options.root_master_address = root_.address();
        options.root_cluster_id = "A";
        return options;
    }
    // The cluster a start in `cluster` registers with; "" if refused.
    std::string StartInCluster(const std::string& cluster,
                               std::string address = "") {
        RealClient client;
        auto started = client.Start(Options(cluster, std::move(address)));
        if (!started) {
            EXPECT_EQ(started.error(), ErrorCode::INVALID_PARAMS);
            return "";
        }
        return client.session()->home_cluster_id();
    }
    FakeMaster home_;
    FakeEtcd root_, member_;
};

TEST_F(HomeClusterTest, TheClusterIsKeptWithTheDisk) {
    EXPECT_EQ(StartInCluster("B"), "B");
    // Moved to another after a restart: refused, as its master would write
    // over what B's has.
    EXPECT_EQ(StartInCluster("A"), "");
    EXPECT_EQ(StartInCluster("B"), "B");
}

TEST_F(HomeClusterTest, TheRootsOwnHostsAreInTheRoot) {
    EXPECT_EQ(StartInCluster("A"), "A");
    EXPECT_EQ(StartInCluster("B"), "");
    EXPECT_EQ(StartInCluster("A"), "A");
}

// The table is out without C: C's clients start and wait as a candidate
// (master-router.md 3.2), not registered, until the tool adds C.
TEST_F(HomeClusterTest, AClusterAfterThePublishedTableWaitsAsACandidate) {
    EXPECT_EQ(StartInCluster("C"), "C");
    EXPECT_EQ(root_.Get("mooncake-store/A/masters/C"), "");
    EXPECT_EQ(root_.Get("mooncake-store/A/candidates/C"), "etcd://127.0.0.1:1");
    // Its next start: waiting still.
    EXPECT_EQ(StartInCluster("C"), "C");
}

// A candidate's memory registers with its own master from the start; no
// key goes to it until the tool gives it vnodes, then they do, with no
// restart.
TEST_F(RealClientTest, ACandidatesMemoryRegistersWithItsOwnMaster) {
    FakeMaster home;
    ASSERT_TRUE(home.Start());
    FakeEtcd root, member;
    ASSERT_TRUE(root.started() && member.started());
    root.Put("mooncake-store/A/master_view", master_.address());
    member.Put("mooncake-store/C/master_view", home.address());
    root.Put("mooncake-store/A/vnode_table",
             "{\"version\":1,\"masters\":{\"A\":\"" + root.address() +
                 "\"},\"vnodes\":[{\"from\":0,\"to\":4095,\"master\":\"A\"}]}");
    auto options = ClientOptions();
    options.master_server_address = member.address();
    options.cluster_id = "C";
    options.root_master_address = root.address();
    options.root_cluster_id = "A";
    RealClient client;
    ASSERT_TRUE(client.Start(options));
    EXPECT_EQ(root.Get("mooncake-store/A/candidates/C"), member.address());
    me::MemoryEngine engine;
    me::SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(socket_));
    ASSERT_TRUE(engine.Open(EngineOptions(), &registrar));
    EXPECT_TRUE(home.HasSegment(IdOf(engine)));
    EXPECT_FALSE(master_.HasSegment(IdOf(engine)));
    EXPECT_EQ(client.router()->Lookup("k")->cluster_id, "A");
    // Added: every vnode moved to C, A's previous.
    root.Put("mooncake-store/A/vnode_table",
             "{\"version\":2,\"masters\":{\"A\":\"" + root.address() +
                 "\",\"C\":\"" + member.address() +
                 "\"},\"vnodes\":[{\"from\":0,\"to\":4095,\"master\":\"C\","
                 "\"previous\":\"A\"}]}");
    ASSERT_TRUE(home.WaitFor(
        [&] { return client.router()->GetStats().table_version == 2; }));
    EXPECT_EQ(client.router()->Lookup("k")->cluster_id, "C");
    EXPECT_EQ(client.router()->Lookup("k")->leader, home.address());
    engine.Close(0ms);
    registrar.Stop();
}

// The root's own hosts start whatever the registry says (today's
// single-cluster deployments): another address registered for it, or its
// etcd away on a first start.
TEST_F(HomeClusterTest, TheRootsHostsStartWhateverTheRegistrySays) {
    root_.Put("mooncake-store/A/masters/A", "etcd://10.9.9.9:2379");
    EXPECT_EQ(StartInCluster("A"), "A");
    EXPECT_EQ(root_.Get("mooncake-store/A/masters/A"), "etcd://10.9.9.9:2379");
}

TEST_F(HomeClusterTest, TheRootsHostsStartWithItsEtcdAway) {
    auto options = ClientOptions();
    options.master_server_address = "etcd://127.0.0.1:1";
    options.cluster_id = "Z";
    options.router_wait = 200ms;
    RealClient client;
    EXPECT_TRUE(client.Start(options));
}

// A member under the root's id (copied, or both left to the default) would
// take itself for the root, on its own: refused. The root's own hosts may
// name its etcd as root in another order or form.
TEST_F(HomeClusterTest, AMemberUnderTheRootsIdIsRefused) {
    EXPECT_EQ(StartInCluster("A", member_.address()), "");
    EXPECT_EQ(root_.Get("mooncake-store/A/masters/A"), "");
    const std::string spelled =
        "etcd://http://" + root_.address().substr(7) + "/";
    RealClient client;
    ASSERT_TRUE(client.Start(Options("A", spelled)));
    EXPECT_EQ(client.session()->home_cluster_id(), "A");
    // The table's A is this etcd: taken, ready.
    EXPECT_TRUE(client.router()->GetStats().ready);
    EXPECT_EQ(client.router()->GetStats().table_version, 1);
}

// A member's root flags naming no cluster there (a wrong id, a wrong
// etcd): refused, nothing registered.
TEST_F(HomeClusterTest, AWrongRootIsRefused) {
    auto options = Options("B");
    options.root_cluster_id = "Z";
    options.router_wait = 300ms;
    RealClient client;
    auto started = client.Start(options);
    ASSERT_FALSE(started);
    EXPECT_EQ(started.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(root_.Get("mooncake-store/Z/masters/B"), "");
    options = Options("B");
    options.root_master_address = member_.address();
    options.router_wait = 300ms;
    started = client.Start(options);
    ASSERT_FALSE(started);
    EXPECT_EQ(started.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(member_.Get("mooncake-store/A/masters/B"), "");
}

// B registered (or in the table) at one address, a client giving another:
// a second cluster under the id, or a wrong address; refused.
TEST_F(HomeClusterTest, AnotherAddressForARegisteredClusterIsRefused) {
    EXPECT_EQ(StartInCluster("B", "etcd://10.9.9.9:2379"), "");
    root_.Put("mooncake-store/A/masters/D", "etcd://10.0.4.1:2379");
    EXPECT_EQ(StartInCluster("D", "etcd://10.0.4.2:2379"), "");
}

// A new leader not listening yet, as 1.x's Simple HA leader for a moment
// after it put its master_view (~250 ms in the test env, 2026-11-19): waited
// for, and remounted at once, no ping failing (three would take seconds
// more: 3.3 s in the test env).
TEST_F(RealClientTest, ANewLeaderNotListeningYetIsWaitedFor) {
    FakeMaster second;
    ASSERT_TRUE(second.Start());
    const std::string address = second.address();
    const auto port = static_cast<unsigned short>(
        std::stoi(address.substr(address.rfind(':') + 1)));
    second.Stop();
    FakeEtcd etcd;
    ASSERT_TRUE(etcd.started());
    etcd.Put("mooncake-store/c1/master_view", master_.address());
    auto options = ClientOptions();
    options.master_server_address = etcd.address();
    options.cluster_id = "c1";
    options.ping_interval = 1s;
    RealClient client;
    ASSERT_TRUE(client.Start(options));
    me::MemoryEngine engine;
    me::SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(socket_));
    ASSERT_TRUE(engine.Open(EngineOptions(), &registrar));
    ASSERT_TRUE(master_.HasSegment(IdOf(engine)));

    const auto start = std::chrono::steady_clock::now();
    etcd.Put("mooncake-store/c1/master_view", address);
    std::this_thread::sleep_for(300ms);
    ASSERT_TRUE(second.Start(port));
    ASSERT_TRUE(
        second.WaitFor([&] { return second.HasSegment(IdOf(engine)); }));
    EXPECT_LT(std::chrono::steady_clock::now() - start, 1s);
    const auto s = client.session()->GetState();
    EXPECT_EQ(s.master_address, address);
    EXPECT_EQ(s.ping_failures, 0u);
    EXPECT_EQ(s.leader_changes, 1u);
    engine.Close(0ms);
    registrar.Stop();
}

}  // namespace
}  // namespace mooncake::v2::real_client
