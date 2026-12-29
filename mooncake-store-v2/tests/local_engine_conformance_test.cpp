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

// Rules every LocalEngine implementation must keep. Each implementation is
// added to kEngineTypes and runs the whole suite. Most tests use the
// coroutine adapter, as the real client will; a few use the callbacks
// directly.
#include <gtest/gtest.h>
#include <poll.h>

#include <async_simple/coro/Lazy.h>
#include <stdlib.h>

#include <filesystem>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <functional>
#include <map>
#include <set>
#include <mutex>
#include <optional>
#include <ostream>
#include <string>
#include <thread>
#include <vector>

#include "mooncake_v2/local_engine/eviction_idle.h"
#include "mooncake_v2/local_engine/local_engine.h"
#include "mooncake_v2/local_engine/local_engine_coro.h"

namespace mooncake::v2::local_engine {
namespace {

using namespace std::chrono_literals;
using async_simple::coro::Lazy;

// Answers notices at once with `result`, or holds them for the test.
class TestListener : public EvictionListener {
   public:
    void OnEvicting(std::vector<ObjectInfo> items, EvictDone done) override {
        ErrorCode result;
        {
            std::lock_guard lock(mutex_);
            for (auto& item : items) {
                offered_.push_back(item);
            }
            if (hold_) {
                held_.push_back(std::move(done));
                return;
            }
            result = result_;
        }
        done(result);
    }

    void SetResult(ErrorCode result) {
        std::lock_guard lock(mutex_);
        result_ = result;
    }
    void SetHold(bool hold) {
        std::lock_guard lock(mutex_);
        hold_ = hold;
    }
    size_t HeldCount() {
        std::lock_guard lock(mutex_);
        return held_.size();
    }
    // Answers the oldest held notice.
    void Answer(ErrorCode result) {
        EvictDone done;
        {
            std::lock_guard lock(mutex_);
            ASSERT_FALSE(held_.empty());
            done = std::move(held_.front());
            held_.erase(held_.begin());
        }
        done(result);
    }
    std::vector<EvictDone> TakeHeld() {
        std::lock_guard lock(mutex_);
        return std::exchange(held_, {});
    }
    std::vector<ObjectInfo> Offered() {
        std::lock_guard lock(mutex_);
        return offered_;
    }

   private:
    std::mutex mutex_;
    ErrorCode result_ = ErrorCode::OK;
    bool hold_ = false;
    std::vector<EvictDone> held_;
    std::vector<ObjectInfo> offered_;
};

// A result set by a callback on an engine thread and read by the test.
template <typename T>
class Outcome {
   public:
    void Set(T value) {
        std::lock_guard lock(mutex_);
        value_ = std::move(value);
    }
    bool has_value() const {
        std::lock_guard lock(mutex_);
        return value_.has_value();
    }
    std::optional<T> Get() const {
        std::lock_guard lock(mutex_);
        return value_;
    }
    friend bool operator==(const Outcome& outcome, const T& value) {
        return outcome.Get() == value;
    }
    friend void PrintTo(const Outcome& outcome, std::ostream* os) {
        auto value = outcome.Get();
        if (value) {
            *os << *value;
        } else {
            *os << "(not yet)";
        }
    }

   private:
    mutable std::mutex mutex_;
    std::optional<T> value_;
};

// Strings appended by callbacks on an engine thread.
class Log {
   public:
    void Add(std::string entry) {
        std::lock_guard lock(mutex_);
        entries_.push_back(std::move(entry));
    }
    std::vector<std::string> Get() const {
        std::lock_guard lock(mutex_);
        return entries_;
    }
    size_t size() const {
        std::lock_guard lock(mutex_);
        return entries_.size();
    }

   private:
    mutable std::mutex mutex_;
    std::vector<std::string> entries_;
};

// Bucket events, as an engine's IO thread tells them.
class BucketEvents : public BucketObserver {
   public:
    void OnSealed(const BucketInfo& bucket) override {
        std::lock_guard lock(mutex_);
        sealed_.push_back(bucket);
    }
    void OnGone(uint64_t bucket_id) override {
        std::lock_guard lock(mutex_);
        gone_.push_back(bucket_id);
    }
    std::vector<BucketInfo> sealed() const {
        std::lock_guard lock(mutex_);
        return sealed_;
    }
    std::vector<uint64_t> gone() const {
        std::lock_guard lock(mutex_);
        return gone_;
    }

   private:
    mutable std::mutex mutex_;
    std::vector<BucketInfo> sealed_;
    std::vector<uint64_t> gone_;
};

class LocalEngineConformanceTest
    : public ::testing::TestWithParam<std::string> {
   protected:
    static constexpr uint64_t kCapacity = 1000;

    void SetUp() override { OpenEngine(); }

    // Opens a fresh engine; `adjust` changes the default options.
    void OpenEngine(std::function<void(Options&)> adjust = nullptr) {
        if (engine_) {
            engine_->Close();
            engine_.reset();
        }
        if (!dir_.empty()) {
            std::filesystem::remove_all(dir_);
            dir_.clear();
        }
        auto created = CreateLocalEngine(GetParam());
        ASSERT_TRUE(created.has_value());
        engine_ = std::move(created.value());
        Options options;
        options.capacity_bytes = kCapacity;
        options.high_watermark = 1.0;
        options.low_watermark = 1.0;
        options.forever_bytes_limit = 300;
        options.clock = [this] { return now_.load(); };
        if (GetParam() == "bucket") {
            char dir[] = "/tmp/local_engine_test.XXXXXX";
            ASSERT_NE(::mkdtemp(dir), nullptr);
            dir_ = dir;
            options.path = dir_;
        }
        if (adjust) {
            adjust(options);
        }
        ASSERT_TRUE(engine_->Open(options, &listener_).has_value());
    }

    void TearDown() override {
        if (engine_) {
            engine_->Close();
            engine_.reset();
        }
        if (!dir_.empty()) {
            std::filesystem::remove_all(dir_);
        }
    }

    // Waits until `lazy` finishes; its result is set on an engine thread.
    template <typename T>
    T Run(Lazy<T> lazy) {
        std::mutex mutex;
        std::condition_variable cv;
        std::optional<T> out;
        std::move(lazy).start([&](async_simple::Try<T> result) {
            std::lock_guard lock(mutex);
            out = std::move(result.value());
            cv.notify_all();
        });
        std::unique_lock lock(mutex);
        cv.wait_for(lock, 10s, [&] { return out.has_value(); });
        EXPECT_TRUE(out.has_value()) << "did not finish";
        return out ? std::move(*out) : T{};
    }

    // Waits until `done` holds, at most 10 s.
    static bool WaitFor(const std::function<bool()>& done) {
        const auto deadline = std::chrono::steady_clock::now() + 10s;
        while (!done()) {
            if (std::chrono::steady_clock::now() > deadline) return false;
            std::this_thread::sleep_for(1ms);
        }
        return true;
    }
    // Lets the engine run a while, before checking that something did not
    // happen.
    static void Settle() { std::this_thread::sleep_for(50ms); }
    bool WaitForHeld(size_t n) {
        return WaitFor([&] { return listener_.HeldCount() == n; });
    }

    // `value` must stay alive until the put finishes.
    static PutItem Item(const std::string& key, const std::string& value,
                        Ttl ttl = kTtlAuto, const std::string& meta = "") {
        PutItem item{.key = key, .meta = meta, .ttl = ttl};
        if (!value.empty()) {
            item.value.push_back(
                Slice{const_cast<char*>(value.data()), value.size()});
        }
        return item;
    }

    ErrorCode Put(const std::string& key, const std::string& value,
                  Ttl ttl = kTtlAuto, const std::string& meta = "") {
        std::vector<PutItem> items;
        items.push_back(Item(key, value, ttl, meta));
        return Run(local_engine::Put(*engine_, std::move(items))).at(0);
    }

    // The value as the engine reports where it is in a buffer of `size`.
    std::pair<ErrorCode, std::string> Get(const std::string& key, size_t size) {
        std::string buffer(size, '\0');
        std::vector<GetItem> items{
            {.key = key, .dest = Slice{buffer.data(), buffer.size()}}};
        auto got =
            Run(local_engine::GetItems(*engine_, std::move(items))).at(0);
        if (got.result != ErrorCode::OK) return {got.result, buffer};
        EXPECT_GE(static_cast<char*>(got.value.ptr), buffer.data());
        EXPECT_LE(static_cast<char*>(got.value.ptr) + got.value.size,
                  buffer.data() + buffer.size());
        return {got.result,
                std::string(static_cast<char*>(got.value.ptr), got.value.size)};
    }

    std::vector<ObjectInfo> Scan() {
        auto all = Run(ScanAll(*engine_));
        EXPECT_TRUE(all.has_value());
        return all ? *all : std::vector<ObjectInfo>{};
    }

    // Submits a put without waiting; `*result` is set when it finishes.
    void SubmitPut(const std::string& key, const std::string& value,
                   Outcome<ErrorCode>* result) {
        std::vector<PutItem> items;
        items.push_back(Item(key, value));
        engine_->SubmitPut(std::move(items), Priority::kP1,
                           [result](std::vector<ErrorCode> results) {
                               result->Set(results.at(0));
                           });
    }

    void Advance(std::chrono::seconds delta) {
        now_.store(now_.load() + delta);
    }

    std::atomic<std::chrono::system_clock::time_point> now_{
        std::chrono::system_clock::time_point{} + 1000h};
    TestListener listener_;
    // Valid until the engine is closed, as SetBucketObserver requires.
    BucketEvents events_;
    std::unique_ptr<LocalEngine> engine_;
    std::string dir_;
};

TEST_P(LocalEngineConformanceTest, PutThenGetReturnsTheValue) {
    const std::string part1 = "hello ", part2 = "world";
    std::vector<PutItem> items(1);
    items[0].key = "k";
    items[0].value = {Slice{const_cast<char*>(part1.data()), part1.size()},
                      Slice{const_cast<char*>(part2.data()), part2.size()}};
    ASSERT_EQ(Run(local_engine::Put(*engine_, std::move(items))).at(0),
              ErrorCode::OK);
    auto [result, value] = Get("k", 11);
    EXPECT_EQ(result, ErrorCode::OK);
    EXPECT_EQ(value, "hello world");
}

TEST_P(LocalEngineConformanceTest, CallbacksRunOnAnEngineThread) {
    const std::string value = "v";
    Outcome<std::thread::id> thread;
    std::vector<PutItem> items;
    items.push_back(Item("k", value));
    engine_->SubmitPut(std::move(items), Priority::kP1,
                       [&](std::vector<ErrorCode>) {
                           thread.Set(std::this_thread::get_id());
                       });
    ASSERT_TRUE(WaitFor([&] { return thread.has_value(); }));
    EXPECT_NE(*thread.Get(), std::this_thread::get_id());
}

TEST_P(LocalEngineConformanceTest, CallbacksMaySubmit) {
    const std::string value = "v";
    Outcome<ErrorCode> read;
    std::string buffer(1, '\0');
    std::vector<PutItem> items;
    items.push_back(Item("k", value));
    engine_->SubmitPut(
        std::move(items), Priority::kP1, [&](std::vector<ErrorCode>) {
            engine_->SubmitGet(
                {{.key = "k", .dest = {buffer.data(), 1}}}, Priority::kP0,
                [&](size_t, ErrorCode r, Slice) { read.Set(r); }, [] {});
        });
    ASSERT_TRUE(WaitFor([&] { return read.has_value(); }));
    EXPECT_EQ(read, ErrorCode::OK);
    EXPECT_EQ(buffer, value);
}

TEST_P(LocalEngineConformanceTest, NoticesComeOffTheIoThread) {
    if (GetParam() != "bucket") {
        GTEST_SKIP() << "only \"bucket\" has a reclaim thread";
    }
    // Eviction notices go out on the reclaim thread, not on the IO thread
    // that runs request callbacks.
    class ThreadListener : public EvictionListener {
       public:
        void OnEvicting(std::vector<ObjectInfo>, EvictDone done) override {
            thread.Set(std::this_thread::get_id());
            done(ErrorCode::OK);
        }
        Outcome<std::thread::id> thread;
    };
    ThreadListener listener;
    engine_->Close();
    engine_ = std::move(CreateLocalEngine(GetParam()).value());
    Options options;
    options.path = dir_;
    options.capacity_bytes = kCapacity;
    ASSERT_TRUE(engine_->Open(options, &listener).has_value());
    Outcome<std::thread::id> io_thread;
    const std::string a(600, 'a'), b(600, 'b');
    std::vector<PutItem> items;
    items.push_back(Item("a", a));
    engine_->SubmitPut(std::move(items), Priority::kP1,
                       [&](std::vector<ErrorCode>) {
                           io_thread.Set(std::this_thread::get_id());
                       });
    ASSERT_TRUE(WaitFor([&] { return io_thread.has_value(); }));
    ASSERT_EQ(Put("b", b), ErrorCode::OK);  // evicts "a"
    ASSERT_TRUE(WaitFor([&] { return listener.thread.has_value(); }));
    EXPECT_NE(*listener.thread.Get(), *io_thread.Get());
    engine_->Close();
}

TEST_P(LocalEngineConformanceTest, MissingKeyIsNotFound) {
    EXPECT_EQ(Get("absent", 4).first, ErrorCode::OBJECT_NOT_FOUND);
}

TEST_P(LocalEngineConformanceTest, ShortBufferIsRejectedLongerIsFine) {
    ASSERT_EQ(Put("k", "abcd"), ErrorCode::OK);
    EXPECT_EQ(Get("k", 3).first, ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(Get("k", 5), std::make_pair(ErrorCode::OK, std::string("abcd")));
    EXPECT_EQ(Get("k", engine_->ReadCapacity(4)),
              std::make_pair(ErrorCode::OK, std::string("abcd")));
}

TEST_P(LocalEngineConformanceTest, GetReportsEachItem) {
    ASSERT_EQ(Put("a", "1"), ErrorCode::OK);
    std::string buf_a(1, '\0'), buf_b(1, '\0');
    std::vector<GetItem> items{{.key = "a", .dest = {buf_a.data(), 1}},
                               {.key = "b", .dest = {buf_b.data(), 1}}};
    std::map<size_t, ErrorCode> per_item;  // written before `done` is set
    std::atomic<bool> done{false};
    engine_->SubmitGet(
        std::move(items), Priority::kP0,
        [&](size_t index, ErrorCode result, Slice) {
            EXPECT_FALSE(done.load()) << "item reported after done";
            per_item[index] = result;
        },
        [&] { done.store(true); });
    ASSERT_TRUE(WaitFor([&] { return done.load(); }));
    EXPECT_EQ(per_item,
              (std::map<size_t, ErrorCode>{{0, ErrorCode::OK},
                                           {1, ErrorCode::OBJECT_NOT_FOUND}}));
}

TEST_P(LocalEngineConformanceTest, OverwriteReplacesValueMetaAndTtl) {
    ASSERT_EQ(Put("k", "old", kTtlAuto, "m1"), ErrorCode::OK);
    ASSERT_EQ(Put("k", "newer", 5min, "m2"), ErrorCode::OK);
    EXPECT_EQ(Get("k", 5).second, "newer");
    auto all = Scan();
    ASSERT_EQ(all.size(), 1u);
    EXPECT_EQ(all[0].meta, "m2");
    EXPECT_EQ(all[0].ttl, Ttl(5min));
    EXPECT_EQ(all[0].size, 5u);
    EXPECT_EQ(engine_->GetStats().used_bytes, 5u);
}

TEST_P(LocalEngineConformanceTest, MetaTooLongIsRejected) {
    EXPECT_EQ(Put("k", "v", kTtlAuto, std::string(kMaxMetaBytes + 1, 'm')),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(Put("k", "v", kTtlAuto, std::string(kMaxMetaBytes, 'm')),
              ErrorCode::OK);
}

TEST_P(LocalEngineConformanceTest, DeleteIsIdempotentAndNotOffered) {
    ASSERT_EQ(Put("k", "v"), ErrorCode::OK);
    auto results = Run(Delete(*engine_, {"k", "absent"}));
    EXPECT_EQ(results, (std::vector<ErrorCode>{ErrorCode::OK, ErrorCode::OK}));
    EXPECT_EQ(Get("k", 1).first, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_TRUE(listener_.Offered().empty());
}

// A scan driven batch by batch: the sink keeps each next() for the test.
class PacedScan {
   public:
    explicit PacedScan(LocalEngine& engine) {
        engine.SubmitScan(
            [this](std::vector<ObjectInfo> batch, ScanNext next) {
                std::lock_guard lock(mutex_);
                sizes_.push_back(batch.size());
                for (auto& info : batch) keys_.insert(info.key);
                next_ = std::move(next);
            },
            [this](ErrorCode result) { done.Set(result); });
    }
    size_t batches() const {
        std::lock_guard lock(mutex_);
        return sizes_.size();
    }
    // Calls the last batch's next().
    void Next(bool more) {
        ScanNext next;
        {
            std::lock_guard lock(mutex_);
            next = std::exchange(next_, nullptr);
        }
        ASSERT_TRUE(next);
        next(more);
    }
    std::vector<size_t> sizes() const {
        std::lock_guard lock(mutex_);
        return sizes_;
    }
    std::set<std::string> keys() const {
        std::lock_guard lock(mutex_);
        return keys_;
    }
    Outcome<ErrorCode> done;

   private:
    mutable std::mutex mutex_;
    std::vector<size_t> sizes_;
    std::set<std::string> keys_;
    ScanNext next_;
};

TEST_P(LocalEngineConformanceTest, ScanHandsOutABatchPerNext) {
    // More than two batches of keys, with empty values.
    constexpr size_t kKeys = 2500;
    std::vector<PutItem> items;
    for (size_t i = 0; i < kKeys; ++i) {
        items.push_back(Item("k" + std::to_string(i), ""));
    }
    for (auto r : Run(local_engine::Put(*engine_, std::move(items)))) {
        ASSERT_EQ(r, ErrorCode::OK);
    }
    PacedScan scan(*engine_);
    ASSERT_TRUE(WaitFor([&] { return scan.batches() == 1; }));
    // Nothing more until next().
    Settle();
    EXPECT_EQ(scan.batches(), 1u);
    EXPECT_FALSE(scan.done.has_value());
    for (size_t n = 1; !scan.done.has_value(); ++n) {
        scan.Next(true);
        ASSERT_TRUE(WaitFor(
            [&] { return scan.batches() == n + 1 || scan.done.has_value(); }));
    }
    EXPECT_EQ(scan.done, ErrorCode::OK);
    size_t total = 0;
    for (size_t size : scan.sizes()) {
        EXPECT_GT(size, 0u);
        EXPECT_LE(size, 1024u);
        total += size;
    }
    EXPECT_EQ(total, kKeys);
    EXPECT_EQ(scan.keys().size(), kKeys);
}

TEST_P(LocalEngineConformanceTest, ScanStopsWhenTold) {
    constexpr size_t kKeys = 2500;
    std::vector<PutItem> items;
    for (size_t i = 0; i < kKeys; ++i) {
        items.push_back(Item("k" + std::to_string(i), ""));
    }
    for (auto r : Run(local_engine::Put(*engine_, std::move(items)))) {
        ASSERT_EQ(r, ErrorCode::OK);
    }
    PacedScan scan(*engine_);
    ASSERT_TRUE(WaitFor([&] { return scan.batches() == 1; }));
    scan.Next(false);
    ASSERT_TRUE(WaitFor([&] { return scan.done.has_value(); }));
    EXPECT_EQ(scan.done, ErrorCode::OK);
    Settle();
    EXPECT_EQ(scan.batches(), 1u);
    // The engine goes on as before.
    EXPECT_EQ(Scan().size(), kKeys);
}

TEST_P(LocalEngineConformanceTest, CloseEndsAScanWaitingForNext) {
    for (int i = 0; i < 3; ++i) {
        ASSERT_EQ(Put("k" + std::to_string(i), "v"), ErrorCode::OK);
    }
    PacedScan scan(*engine_);
    ASSERT_TRUE(WaitFor([&] { return scan.batches() == 1; }));
    // The only batch is out: the scan ends with next(), which never comes.
    engine_->Close();
    ASSERT_TRUE(scan.done.has_value());
    EXPECT_EQ(scan.done, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    scan.Next(true);  // too late: ignored
}

TEST_P(LocalEngineConformanceTest, ScanReturnsMetaAndTtl) {
    ASSERT_EQ(Put("a", "1", kTtlAuto, "va"), ErrorCode::OK);
    ASSERT_EQ(Put("b", "22", 5min, "vb"), ErrorCode::OK);
    ASSERT_EQ(Put("c", "333", kTtlForever, "vc"), ErrorCode::OK);
    std::map<std::string, ObjectInfo> by_key;
    for (auto& info : Scan()) by_key[info.key] = info;
    ASSERT_EQ(by_key.size(), 3u);
    EXPECT_EQ(by_key["a"].meta, "va");
    EXPECT_EQ(by_key["a"].ttl, kTtlAuto);
    EXPECT_EQ(by_key["b"].size, 2u);
    EXPECT_EQ(by_key["b"].protected_until, now_.load() + 5min);
    EXPECT_EQ(by_key["c"].ttl, kTtlForever);
    EXPECT_EQ(by_key["c"].protected_until,
              std::chrono::system_clock::time_point::max());
}

TEST_P(LocalEngineConformanceTest, EvictionWaitsForTheAnswer) {
    const std::string old_value(600, 'o'), new_value(600, 'n');
    ASSERT_EQ(Put("old", old_value), ErrorCode::OK);
    listener_.SetHold(true);
    Outcome<ErrorCode> put;
    SubmitPut("new", new_value, &put);
    ASSERT_TRUE(WaitForHeld(1));
    EXPECT_FALSE(put.has_value());
    // Still readable while the master has not answered.
    EXPECT_EQ(Get("old", 600).first, ErrorCode::OK);
    listener_.Answer(ErrorCode::OK);
    ASSERT_TRUE(WaitFor([&] { return put.has_value(); }));
    EXPECT_EQ(put, ErrorCode::OK);
    EXPECT_EQ(Get("old", 600).first, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(Get("new", 600).first, ErrorCode::OK);
    EXPECT_EQ(engine_->GetStats().evictions, 1u);
    EXPECT_EQ(engine_->GetStats().evicted_values, 1u);
}

TEST_P(LocalEngineConformanceTest, RefusedNoticeKeepsKeysReadable) {
    const std::string old_value(600, 'o'), new_value(600, 'n');
    ASSERT_EQ(Put("old", old_value), ErrorCode::OK);
    listener_.SetResult(ErrorCode::RPC_FAIL);
    EXPECT_EQ(Put("new", new_value), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_EQ(Get("old", 600).first, ErrorCode::OK);
    EXPECT_EQ(engine_->GetStats().refused_evictions, 1u);
    EXPECT_EQ(engine_->GetStats().evictions, 0u);
    // Once the master answers again the eviction goes through ("bucket"
    // waits a while after a refusal before it tries again).
    listener_.SetResult(ErrorCode::OK);
    EXPECT_TRUE(
        WaitFor([&] { return Put("new", new_value) == ErrorCode::OK; }));
    EXPECT_EQ(Get("old", 600).first, ErrorCode::OBJECT_NOT_FOUND);
}

TEST_P(LocalEngineConformanceTest, AnswerMayComeFromAnotherThread) {
    const std::string old_value(600, 'o'), new_value(600, 'n');
    ASSERT_EQ(Put("old", old_value), ErrorCode::OK);
    listener_.SetHold(true);
    Outcome<ErrorCode> put;
    SubmitPut("new", new_value, &put);
    ASSERT_TRUE(WaitForHeld(1));
    std::thread([this] { listener_.Answer(ErrorCode::OK); }).join();
    ASSERT_TRUE(WaitFor([&] { return put.has_value(); }));
    EXPECT_EQ(put, ErrorCode::OK);
}

TEST_P(LocalEngineConformanceTest, DeleteDuringNoticeIsSafe) {
    const std::string old_value(600, 'o'), new_value(600, 'n');
    ASSERT_EQ(Put("old", old_value), ErrorCode::OK);
    listener_.SetHold(true);
    Outcome<ErrorCode> put;
    SubmitPut("new", new_value, &put);
    ASSERT_TRUE(WaitForHeld(1));
    // Deletes are not held back by the pending notice.
    EXPECT_EQ(Run(Delete(*engine_, {"old"})).at(0), ErrorCode::OK);
    listener_.Answer(ErrorCode::OK);
    ASSERT_TRUE(WaitFor([&] { return put.has_value(); }));
    EXPECT_EQ(put, ErrorCode::OK);
    EXPECT_EQ(engine_->GetStats().used_bytes, 600u);
    EXPECT_EQ(engine_->GetStats().object_count, 1u);
}

TEST_P(LocalEngineConformanceTest, PutWithRoomDoesNotWaitForEviction) {
    const std::string old_value(600, 'o'), big(600, 'b'), small(10, 's');
    ASSERT_EQ(Put("old", old_value), ErrorCode::OK);
    listener_.SetHold(true);
    Log order;
    std::vector<PutItem> first, second;
    first.push_back(Item("big", big));
    second.push_back(Item("small", small));
    engine_->SubmitPut(std::move(first), Priority::kP1,
                       [&](std::vector<ErrorCode>) { order.Add("big"); });
    engine_->SubmitPut(std::move(second), Priority::kP1,
                       [&](std::vector<ErrorCode>) { order.Add("small"); });
    // The small one fits and goes ahead of the one that needs room.
    ASSERT_TRUE(WaitFor([&] { return order.size() == 1; }));
    ASSERT_TRUE(WaitForHeld(1));
    EXPECT_EQ(order.Get(), (std::vector<std::string>{"small"}));
    listener_.Answer(ErrorCode::OK);
    ASSERT_TRUE(WaitFor([&] { return order.size() == 2; }));
    EXPECT_EQ(order.Get(), (std::vector<std::string>{"small", "big"}));
}

TEST_P(LocalEngineConformanceTest, LastSubmittedPutOfAKeyWins) {
    const std::string old_value(600, 'o'), first(600, 'f'), second(10, 's');
    ASSERT_EQ(Put("old", old_value), ErrorCode::OK);
    listener_.SetHold(true);
    Outcome<ErrorCode> first_result, second_result;
    // The first needs room and waits; the second fits and finishes first.
    SubmitPut("k", first, &first_result);
    SubmitPut("k", second, &second_result);
    ASSERT_TRUE(WaitFor([&] { return second_result.has_value(); }));
    ASSERT_TRUE(WaitForHeld(1));
    EXPECT_FALSE(first_result.has_value());
    EXPECT_EQ(second_result, ErrorCode::OK);
    EXPECT_EQ(Get("k", 10).second, second);
    listener_.Answer(ErrorCode::OK);
    ASSERT_TRUE(WaitFor([&] { return first_result.has_value(); }));
    EXPECT_EQ(first_result, ErrorCode::OK);
    // Finishing later, the first does not replace the second.
    EXPECT_EQ(Get("k", 10).second, second);
    EXPECT_EQ(Get("k", 600).second, second);
    EXPECT_EQ(engine_->GetStats().used_bytes, 10u);
    EXPECT_EQ(engine_->GetStats().object_count, 1u);
}

TEST_P(LocalEngineConformanceTest, DeleteAfterAPendingPutWins) {
    const std::string old_value(600, 'o'), value(600, 'v');
    ASSERT_EQ(Put("old", old_value), ErrorCode::OK);
    listener_.SetHold(true);
    Outcome<ErrorCode> put;
    SubmitPut("k", value, &put);  // waits for room
    ASSERT_TRUE(WaitForHeld(1));
    ASSERT_FALSE(put.has_value());
    EXPECT_EQ(Run(Delete(*engine_, {"k"})).at(0), ErrorCode::OK);
    listener_.Answer(ErrorCode::OK);
    ASSERT_TRUE(WaitFor([&] { return put.has_value(); }));
    // Submitted before the delete, the put does not bring the key back.
    EXPECT_EQ(put, ErrorCode::OK);
    EXPECT_EQ(Get("k", 600).first, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(engine_->GetStats().object_count, 0u);
    // A put submitted after the delete stays.
    ASSERT_EQ(Put("k", value), ErrorCode::OK);
    EXPECT_EQ(Get("k", 600).second, value);
}

TEST_P(LocalEngineConformanceTest, ClearAfterAPendingPutWins) {
    const std::string old_value(600, 'o'), value(600, 'v');
    ASSERT_EQ(Put("old", old_value), ErrorCode::OK);
    listener_.SetHold(true);
    Outcome<ErrorCode> put;
    SubmitPut("k", value, &put);
    ASSERT_TRUE(WaitForHeld(1));
    ASSERT_FALSE(put.has_value());
    EXPECT_EQ(Run(Clear(*engine_)), ErrorCode::OK);
    listener_.Answer(ErrorCode::OK);
    ASSERT_TRUE(WaitFor([&] { return put.has_value(); }));
    EXPECT_EQ(put, ErrorCode::OK);
    EXPECT_EQ(Get("k", 600).first, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(engine_->GetStats().used_bytes, 0u);
}

TEST_P(LocalEngineConformanceTest, ReadsIntoAlignedBuffers) {
    OpenEngine([](Options& o) { o.capacity_bytes = 1 << 20; });
    // Sizes around the 4 KiB block, read into block-aligned destinations
    // (O_DIRECT engines read straight into those) and odd ones.
    const std::vector<size_t> sizes = {1, 4095, 4096, 4097, 8192, 12345};
    std::vector<std::string> values;
    std::vector<PutItem> items;
    for (size_t i = 0; i < sizes.size(); ++i) {
        values.emplace_back(sizes[i], static_cast<char>('a' + i));
    }
    for (size_t i = 0; i < sizes.size(); ++i) {
        items.push_back(Item("k" + std::to_string(i), values[i]));
    }
    for (auto r : Run(local_engine::Put(*engine_, std::move(items)))) {
        ASSERT_EQ(r, ErrorCode::OK);
    }
    for (size_t offset : {0, 1}) {
        for (size_t i = 0; i < sizes.size(); ++i) {
            void* raw = nullptr;
            ASSERT_EQ(::posix_memalign(&raw, 4096, 16384 + 4096), 0);
            std::unique_ptr<char, decltype(&std::free)> buffer(
                static_cast<char*>(raw), &std::free);
            char* dest = buffer.get() + offset;
            std::memset(dest, 0, sizes[i]);
            std::vector<GetItem> get{{.key = "k" + std::to_string(i),
                                      .dest = Slice{dest, sizes[i]}}};
            ASSERT_EQ(Run(local_engine::Get(*engine_, std::move(get))).at(0),
                      ErrorCode::OK);
            EXPECT_EQ(std::string(dest, sizes[i]), values[i])
                << "size " << sizes[i] << " offset " << offset;
        }
    }
}

TEST_P(LocalEngineConformanceTest, ForeverValuesAreNeverEvicted) {
    const std::string meta(200, 'm'), a(700, 'a'), b(700, 'b'), c(900, 'c');
    ASSERT_EQ(Put("meta", meta, kTtlForever), ErrorCode::OK);
    ASSERT_EQ(Put("a", a), ErrorCode::OK);
    // Needs 700 bytes: only "a" may go, so it fits.
    ASSERT_EQ(Put("b", b), ErrorCode::OK);
    // Needs 900 bytes: "b" is not enough and "meta" may not go.
    EXPECT_EQ(Put("c", c), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_EQ(Get("meta", 200).first, ErrorCode::OK);
    for (const auto& offered : listener_.Offered()) {
        EXPECT_NE(offered.key, "meta");
    }
}

TEST_P(LocalEngineConformanceTest, ForeverValuesAreCapped) {
    const std::string v200(200, 'x'), v101(101, 'x'), v300(300, 'x');
    ASSERT_EQ(Put("m1", v200, kTtlForever), ErrorCode::OK);
    EXPECT_EQ(Put("m2", v101, kTtlForever), ErrorCode::NO_AVAILABLE_HANDLE);
    // Rewriting the same key counts only the new size.
    EXPECT_EQ(Put("m1", v300, kTtlForever), ErrorCode::OK);
    EXPECT_EQ(engine_->GetStats().forever_bytes, 300u);
}

TEST_P(LocalEngineConformanceTest, ProtectedValuesGoOnlyWhenNothingElseCan) {
    const std::string p(400, 'p'), q(400, 'q'), x(400, 'x'), y(1000, 'y');
    ASSERT_EQ(Put("protected", p, 5min), ErrorCode::OK);
    ASSERT_EQ(Put("plain", q), ErrorCode::OK);
    // Needs 300 bytes: the unprotected value goes, the protected one stays,
    // although it is older.
    ASSERT_EQ(Put("x", x), ErrorCode::OK);
    EXPECT_EQ(Get("protected", 400).first, ErrorCode::OK);
    EXPECT_EQ(Get("plain", 400).first, ErrorCode::OBJECT_NOT_FOUND);
    // Needs 1000 bytes: "x" is not enough, so the protected value goes too.
    ASSERT_EQ(Put("y", y), ErrorCode::OK);
    EXPECT_EQ(Get("protected", 400).first, ErrorCode::OBJECT_NOT_FOUND);
}

TEST_P(LocalEngineConformanceTest, ProtectionEndsAfterTtl) {
    const std::string p(400, 'p'), q(400, 'q'), x(400, 'x');
    ASSERT_EQ(Put("protected", p, 5min), ErrorCode::OK);
    ASSERT_EQ(Put("plain", q), ErrorCode::OK);
    Advance(6min);
    // Both are unprotected now, so the older one goes first.
    ASSERT_EQ(Put("x", x), ErrorCode::OK);
    EXPECT_EQ(Get("protected", 400).first, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(Get("plain", 400).first, ErrorCode::OK);
}

TEST_P(LocalEngineConformanceTest, WatermarkEvictionGoesDownToLow) {
    // 4-byte values, puts of 100: the 23rd put takes usage above high
    // (9000 bytes), and going down to low (3000) takes more than one
    // eviction of kEvictChunkKeys (1024) keys.
    OpenEngine([](Options& options) {
        options.capacity_bytes = 10000;
        options.high_watermark = 0.9;
        options.low_watermark = 0.3;
    });
    const std::string value(4, 'v');
    auto put_batch = [&](int batch) {
        std::vector<PutItem> items;
        for (int i = 0; i < 100; ++i) {
            items.push_back(Item(
                "k" + std::to_string(batch) + "-" + std::to_string(i), value));
        }
        for (ErrorCode result :
             Run(local_engine::Put(*engine_, std::move(items)))) {
            ASSERT_EQ(result, ErrorCode::OK);
        }
    };
    for (int batch = 0; batch < 23; ++batch) {
        put_batch(batch);
    }
    ASSERT_TRUE(WaitFor([&] { return engine_->GetStats().used_bytes <= 3000; }))
        << "stopped at " << engine_->GetStats().used_bytes << " bytes";
    Settle();
    const Stats stats = engine_->GetStats();
    EXPECT_LE(stats.used_bytes, 3000u);
    EXPECT_GT(stats.used_bytes, 2000u);  // not much further than low
    EXPECT_GT(stats.evictions, 1u);
    // Between low and high: no eviction until usage goes above high again.
    put_batch(23);
    Settle();
    EXPECT_EQ(engine_->GetStats().evictions, stats.evictions);
}

TEST_P(LocalEngineConformanceTest, ClearDeletesEverything) {
    ASSERT_EQ(Put("a", "1"), ErrorCode::OK);
    ASSERT_EQ(Put("m", "2", kTtlForever), ErrorCode::OK);
    ASSERT_EQ(Run(Clear(*engine_)), ErrorCode::OK);
    EXPECT_TRUE(Scan().empty());
    EXPECT_EQ(engine_->GetStats().used_bytes, 0u);
    EXPECT_TRUE(listener_.Offered().empty());
}

TEST_P(LocalEngineConformanceTest, ValueLargerThanCapacityIsRejected) {
    const std::string big(kCapacity + 1, 'b');
    EXPECT_EQ(Put("big", big), ErrorCode::NO_AVAILABLE_HANDLE);
}

TEST_P(LocalEngineConformanceTest, CloseFailsWhatIsPending) {
    const std::string old_value(600, 'o'), new_value(600, 'n'), q(600, 'q');
    ASSERT_EQ(Put("old", old_value), ErrorCode::OK);
    listener_.SetHold(true);
    Outcome<ErrorCode> waiting_put, queued_put;
    SubmitPut("new", new_value, &waiting_put);
    ASSERT_TRUE(WaitForHeld(1));
    // Also needs room, so it waits too.
    SubmitPut("queued", q, &queued_put);
    Settle();
    engine_->Close();
    EXPECT_EQ(waiting_put, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(queued_put, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    // A late answer, even after the engine is gone, is ignored.
    auto held = listener_.TakeHeld();
    engine_.reset();
    for (auto& done : held) done(ErrorCode::OK);
}

TEST_P(LocalEngineConformanceTest, SubmitAfterCloseFailsAtOnce) {
    engine_->Close();
    Outcome<ErrorCode> put;
    const std::string value = "v";
    SubmitPut("k", value, &put);
    EXPECT_EQ(put, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST_P(LocalEngineConformanceTest, ManySubmitters) {
    constexpr int kThreads = 4, kPerThread = 200;
    const std::string value(50, 'v');
    std::atomic<int> finished{0};
    std::vector<std::thread> submitters;
    for (int t = 0; t < kThreads; ++t) {
        submitters.emplace_back([&, t] {
            for (int i = 0; i < kPerThread; ++i) {
                std::vector<PutItem> items;
                items.push_back(Item(
                    "k" + std::to_string(t) + "_" + std::to_string(i), value));
                engine_->SubmitPut(std::move(items), Priority::kP1,
                                   [&](std::vector<ErrorCode>) { ++finished; });
            }
        });
    }
    for (auto& thread : submitters) thread.join();
    // Generous: under ThreadSanitizer the bucket engine needs about 5 s for
    // these 800 one-key buckets, each synced to disk.
    const auto deadline = std::chrono::steady_clock::now() + 30s;
    while (finished.load() < kThreads * kPerThread &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(10ms);
    }
    EXPECT_EQ(finished.load(), kThreads * kPerThread);
    auto stats = engine_->GetStats();
    EXPECT_LE(stats.used_bytes, kCapacity);
    EXPECT_EQ(stats.used_bytes, stats.object_count * 50);
}

TEST_P(LocalEngineConformanceTest, LastAccessFollowsWritesAndReads) {
    const auto written_at = now_.load();
    ASSERT_EQ(Put("k", "v"), ErrorCode::OK);
    auto info = Scan().at(0);
    EXPECT_EQ(info.last_access, written_at);
    EXPECT_FALSE(info.read_since_write);
    Advance(30s);
    ASSERT_EQ(Get("k", 1).first, ErrorCode::OK);
    info = Scan().at(0);
    EXPECT_EQ(info.last_access, written_at + 30s);
    EXPECT_TRUE(info.read_since_write);
    // A rewrite starts over.
    Advance(10s);
    ASSERT_EQ(Put("k", "w"), ErrorCode::OK);
    info = Scan().at(0);
    EXPECT_EQ(info.last_access, written_at + 40s);
    EXPECT_FALSE(info.read_since_write);
}

TEST_P(LocalEngineConformanceTest, NoticeCarriesIdleTime) {
    const std::string a(600, 'a'), b(600, 'b');
    ASSERT_EQ(Put("a", a), ErrorCode::OK);
    Advance(20s);
    ASSERT_EQ(Get("a", 600).first, ErrorCode::OK);
    Advance(100s);
    ASSERT_EQ(Put("b", b), ErrorCode::OK);
    auto offered = listener_.Offered();
    ASSERT_EQ(offered.size(), 1u);
    EvictionIdleSummary summary;
    summary.Add(offered, now_.load());
    EXPECT_EQ(summary.known_keys, 1u);
    EXPECT_EQ(summary.idle_max_s, 100);
    EXPECT_EQ(summary.never_read_keys, 0u);
}

TEST_P(LocalEngineConformanceTest, LruEvictsTheLeastRecentlyRead) {
    OpenEngine([](Options& o) { o.eviction_order = EvictionOrder::kLru; });
    const std::string a(400, 'a'), b(400, 'b'), c(400, 'c');
    ASSERT_EQ(Put("a", a), ErrorCode::OK);
    Advance(1s);
    ASSERT_EQ(Put("b", b), ErrorCode::OK);
    Advance(1s);
    ASSERT_EQ(Get("a", 400).first, ErrorCode::OK);
    // "b" is now the least recently used, although "a" is older.
    ASSERT_EQ(Put("c", c), ErrorCode::OK);
    EXPECT_EQ(Get("a", 400).first, ErrorCode::OK);
    EXPECT_EQ(Get("b", 400).first, ErrorCode::OBJECT_NOT_FOUND);
}

TEST_P(LocalEngineConformanceTest, FifoIgnoresReads) {
    const std::string a(400, 'a'), b(400, 'b'), c(400, 'c');
    ASSERT_EQ(Put("a", a), ErrorCode::OK);
    Advance(1s);
    ASSERT_EQ(Put("b", b), ErrorCode::OK);
    ASSERT_EQ(Get("a", 400).first, ErrorCode::OK);
    ASSERT_EQ(Put("c", c), ErrorCode::OK);
    EXPECT_EQ(Get("a", 400).first, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(Get("b", 400).first, ErrorCode::OK);
}

// A put says where each value went, and a scan says the same; an earlier
// item of a key the put writes again leaves nothing, so it went nowhere.
// Engines that place values ("bucket") list the buckets, tell of them, and
// read a value back from where it went; the others place none and tell,
// list and read nothing.
TEST_P(LocalEngineConformanceTest, PutsAndScansSayWhereValuesAre) {
    engine_->SetBucketObserver(&events_);
    const std::string a = "first", b = "second", a2 = "first again";
    std::vector<PutItem> items;
    items.push_back(Item("a", a));
    items.push_back(Item("b", b));
    items.push_back(Item("a", a2));
    auto put = Run(PutWithLocations(*engine_, std::move(items)));
    ASSERT_EQ(put.results, std::vector<ErrorCode>(3, ErrorCode::OK));
    ASSERT_EQ(put.locations.size(), 3u);
    EXPECT_EQ(put.locations[0], Location{});
    std::map<std::string, Location> where = {{"b", put.locations[1]},
                                             {"a", put.locations[2]}};
    for (const auto& info : Scan()) {
        EXPECT_EQ((Location{info.bucket_id, info.offset}), where.at(info.key))
            << info.key;
    }
    auto buckets = Run(ListBuckets(*engine_));
    ASSERT_TRUE(buckets.has_value());
    if (GetParam() == "memory") {
        EXPECT_EQ(where["a"], Location{});
        EXPECT_EQ(where["b"], Location{});
        EXPECT_TRUE(buckets->empty());
        std::string out(1, '\0');
        EXPECT_EQ(Run(ReadBucketRange(*engine_, 1, 0, {{0, {out.data(), 1}}})),
                  ErrorCode::NOT_SUPPORTED);
        EXPECT_TRUE(events_.sealed().empty());
        return;
    }
    // One bucket, told of before the put reported, and listed.
    ASSERT_NE(where["a"].bucket_id, 0u);
    EXPECT_EQ(where["b"].bucket_id, where["a"].bucket_id);
    ASSERT_EQ(buckets->size(), 1u);
    EXPECT_EQ(events_.sealed(), *buckets);
    const BucketInfo& bucket = buckets->front();
    EXPECT_EQ(bucket.bucket_id, where["a"].bucket_id);
    EXPECT_EQ(bucket.seal_time, now_.load());
    for (const auto& [key, value] :
         {std::pair{std::string("a"), a2}, std::pair{std::string("b"), b}}) {
        std::string out(value.size(), '\0');
        EXPECT_EQ(Run(ReadBucketRange(
                      *engine_, bucket.bucket_id, bucket.seal_tag,
                      {{where[key].offset, {out.data(), out.size()}}})),
                  ErrorCode::OK);
        EXPECT_EQ(out, value) << key;
    }
    // Deleting both removes the bucket.
    ASSERT_EQ(Run(Delete(*engine_, {"a", "b"})),
              std::vector<ErrorCode>(2, ErrorCode::OK));
    EXPECT_EQ(events_.gone(), std::vector<uint64_t>{bucket.bucket_id});
}

TEST_P(LocalEngineConformanceTest, BucketCallsAfterCloseFailAtOnce) {
    engine_->Close();
    Outcome<ErrorCode> listed, read;
    engine_->SubmitListBuckets(
        [](std::vector<BucketInfo>, ScanNext next) { next(true); },
        [&](ErrorCode result) { listed.Set(result); });
    std::string out(1, '\0');
    engine_->SubmitReadBucketRange(1, 0, {{0, {out.data(), 1}}}, Priority::kP0,
                                   [&](ErrorCode result) { read.Set(result); });
    EXPECT_EQ(listed, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(read, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

const std::vector<std::string> kEngineTypes = {"memory", "bucket"};

INSTANTIATE_TEST_SUITE_P(AllEngines, LocalEngineConformanceTest,
                         ::testing::ValuesIn(kEngineTypes));

TEST(LocalEngineFactoryTest, UnknownTypeIsInvalid) {
    auto created = CreateLocalEngine("no-such-engine");
    ASSERT_FALSE(created.has_value());
    EXPECT_EQ(created.error(), ErrorCode::INVALID_PARAMS);
}

}  // namespace
}  // namespace mooncake::v2::local_engine
