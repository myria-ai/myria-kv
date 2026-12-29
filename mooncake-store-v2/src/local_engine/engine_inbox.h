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

// What every LocalEngine implementation shares: the request types, the
// inbox through which Submit* calls and eviction answers reach the engine's
// IO thread, and the IO thread itself.
#pragma once

#include <sys/eventfd.h>
#include <unistd.h>

#include <poll.h>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <functional>
#include <thread>
#include <memory>
#include <mutex>
#include <variant>

#include "mooncake_v2/local_engine/local_engine.h"

namespace mooncake::v2::local_engine::detail {

struct PutRequest {
    std::vector<PutItem> items;
    PutDoneWithLocation done;
    Priority priority = Priority::kP0;
    // What the engine worked out on the submitting thread, if anything.
    std::shared_ptr<const void> prepared;
};
struct GetRequest {
    std::vector<GetItem> items;
    GetItemDone item_done;
    GetDone done;
    Priority priority = Priority::kP0;
    // When it was submitted; set by engines that report the queue wait.
    std::chrono::steady_clock::time_point submitted;
    // The keys' hashes, computed on the submitting thread; empty if not.
    std::vector<size_t> hashes;
};
struct DeleteRequest {
    std::vector<std::string> keys;
    DeleteDone done;
    // As GetRequest::hashes.
    std::vector<size_t> hashes;
};
struct ScanRequest {
    ScanSink sink;
    ScanDone done;
};
struct ClearRequest {
    ClearDone done;
};
struct ListBucketsRequest {
    BucketSink sink;
    ListBucketsDone done;
};
struct ReadBucketRangeRequest {
    uint64_t bucket_id = 0;
    uint32_t seal_tag = 0;
    std::vector<BucketRange> ranges;
    Priority priority = Priority::kP0;
    ReadBucketRangeDone done;
};
struct EvictAnswer {
    uint64_t eviction_id = 0;
    ErrorCode result = ErrorCode::OK;
    // "bucket": the keys noticed and their buckets, to purge; and the
    // buckets whose meta region could not be read, their keys not noticed.
    std::vector<std::pair<std::string, uint64_t>> keys;
    std::vector<uint64_t> unread;
    // "bucket": the buckets the listener kept (OnEvictingGroups), and how
    // long ago their most recent access was; their keys are not in `keys`.
    std::vector<std::pair<uint64_t, std::chrono::milliseconds>> kept;
};
// Work for the IO thread to resume: what a worker thread finished.
struct TaskDone {
    std::function<void()> run;
};

using Event = std::variant<PutRequest, GetRequest, DeleteRequest, ScanRequest,
                           ClearRequest, ListBucketsRequest,
                           ReadBucketRangeRequest, EvictAnswer, TaskDone>;

// Finishes a request that will not run, with `result` for every item.
inline void Fail(Event& event, ErrorCode result) {
    std::visit(
        [result](auto& request) {
            using T = std::decay_t<decltype(request)>;
            if constexpr (std::is_same_v<T, PutRequest>) {
                request.done(
                    std::vector<ErrorCode>(request.items.size(), result),
                    std::vector<Location>(request.items.size()));
            } else if constexpr (std::is_same_v<T, GetRequest>) {
                if (request.item_done) {
                    for (size_t i = 0; i < request.items.size(); ++i) {
                        request.item_done(i, result, Slice{});
                    }
                }
                request.done();
            } else if constexpr (std::is_same_v<T, DeleteRequest>) {
                request.done(
                    std::vector<ErrorCode>(request.keys.size(), result));
            } else if constexpr (std::is_same_v<T, ScanRequest> ||
                                 std::is_same_v<T, ClearRequest> ||
                                 std::is_same_v<T, ListBucketsRequest> ||
                                 std::is_same_v<T, ReadBucketRangeRequest>) {
                request.done(result);
            } else if constexpr (std::is_same_v<T, TaskDone>) {
                request.run();  // engines run these before failing the rest
            }
        },
        event);
}

// Shared with the answers to eviction notices, which may come from any
// thread and after the engine is gone. The eventfd also wakes the IO thread
// for I/O completions when the engine registers it with its ring.
class Inbox {
   public:
    Inbox() : fd_(::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)) {}
    ~Inbox() {
        if (fd_ >= 0) {
            ::close(fd_);
        }
    }
    Inbox(const Inbox&) = delete;
    Inbox& operator=(const Inbox&) = delete;

    int fd() const { return fd_; }

    void Open() {
        std::lock_guard lock(mutex_);
        closed_ = false;
    }
    // Stops accepting events and returns the ones not yet taken.
    std::deque<Event> Close() {
        std::lock_guard lock(mutex_);
        closed_ = true;
        return std::exchange(events_, {});
    }

    // Queues the event; when closed, fails it on the calling thread.
    void Submit(Event event) {
        if (!Push(event)) {
            Fail(event, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
    }
    // False if closed; the event is then left with the caller.
    bool Push(Event& event) {
        {
            std::lock_guard lock(mutex_);
            if (closed_) {
                return false;
            }
            events_.push_back(std::move(event));
        }
        Signal();
        return true;
    }

    // Takes at most `max` events. `*more` tells whether any are left.
    std::vector<Event> Take(size_t max, bool* more) {
        std::vector<Event> taken;
        std::lock_guard lock(mutex_);
        const size_t count = std::min(max, events_.size());
        taken.reserve(count);
        for (size_t i = 0; i < count; ++i) {
            taken.push_back(std::move(events_.front()));
            events_.pop_front();
        }
        *more = !events_.empty();
        return taken;
    }
    bool Empty() {
        std::lock_guard lock(mutex_);
        return events_.empty();
    }

    void Signal() const {
        const uint64_t one = 1;
        [[maybe_unused]] ssize_t written = ::write(fd_, &one, sizeof(one));
    }
    void ClearSignal() const {
        uint64_t counter;
        [[maybe_unused]] ssize_t read = ::read(fd_, &counter, sizeof(counter));
    }

   private:
    const int fd_;
    std::mutex mutex_;
    bool closed_ = true;
    std::deque<Event> events_;
};

// An answer callback that routes `result` back to the IO thread, and is
// dropped once the engine is gone.
inline EvictDone MakeEvictDone(const std::shared_ptr<Inbox>& inbox,
                               uint64_t eviction_id) {
    std::weak_ptr<Inbox> weak = inbox;
    return [weak, eviction_id](ErrorCode result) {
        if (auto inbox = weak.lock()) {
            Event answer =
                EvictAnswer{.eviction_id = eviction_id, .result = result};
            inbox->Push(answer);
        }
    };
}

// The engine's IO thread: runs `init`, then, if it returned true, calls
// `poll_once` until stopped, waiting on `fd` whenever it found nothing to do.
// Engine state built in `init` is allocated by this thread, as is what it
// allocates later: with glibc, memory freed on a thread is reused by
// allocations on the same thread's arena, so state built on another thread
// and replaced here over time would not give its memory back.
class IoThread {
   public:
    ~IoThread() { Stop(); }

    void Start(int fd, std::function<size_t()> poll_once,
               std::function<bool()> init = nullptr) {
        stop_.store(false, std::memory_order_relaxed);
        thread_ = std::thread([this, fd, poll_once = std::move(poll_once),
                               init = std::move(init)] {
            if (init && !init()) {
                return;
            }
            pollfd p{.fd = fd, .events = POLLIN};
            while (!stop_.load(std::memory_order_acquire)) {
                if (poll_once() == 0) {
                    ::poll(&p, 1, 100);
                }
            }
        });
    }
    // Stops it and waits for it; `wake` makes the fd readable. Not from the
    // IO thread itself.
    void Stop(const std::function<void()>& wake = nullptr) {
        if (!thread_.joinable()) {
            return;
        }
        if (OnThread()) {
            std::fprintf(stderr,
                         "local engine: Close called from its own callback\n");
            std::abort();
        }
        stop_.store(true, std::memory_order_release);
        if (wake) wake();
        thread_.join();
    }
    bool OnThread() const {
        return thread_.joinable() &&
               std::this_thread::get_id() == thread_.get_id();
    }

   private:
    std::thread thread_;
    std::atomic<bool> stop_{false};
};

}  // namespace mooncake::v2::local_engine::detail
