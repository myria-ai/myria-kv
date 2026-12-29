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

// Coroutine adapter for LocalEngine: `co_await Put(engine, items)` in place
// of SubmitPut and a callback. The coroutine resumes on the engine's IO
// thread, inside the callback, without going through an executor; a caller
// with heavy work to do after it hands that to an executor of its own.
#pragma once

#include <coroutine>
#include <utility>
#include <vector>

#include <async_simple/coro/Lazy.h>

#include "mooncake_v2/local_engine/local_engine.h"

namespace mooncake::v2::local_engine {
namespace detail {

// Starts `submit` with a callback that stores the result and resumes the
// awaiting coroutine.
template <typename Result, typename Submit>
class SubmitAwaiter {
   public:
    explicit SubmitAwaiter(Submit submit) : submit_(std::move(submit)) {}

    // Lazy routes a plain awaiter through its executor; resuming inline is
    // what we want, so hand the awaiter back as is.
    SubmitAwaiter&& coAwait(async_simple::Executor*) && {
        return std::move(*this);
    }

    bool await_ready() const noexcept { return false; }
    void await_suspend(std::coroutine_handle<> handle) {
        submit_([this, handle](Result result) {
            result_ = std::move(result);
            handle.resume();
        });
    }
    Result await_resume() { return std::move(result_); }

   private:
    Submit submit_;
    Result result_{};
};

template <typename Result, typename Submit>
auto MakeAwaiter(Submit submit) {
    return SubmitAwaiter<Result, Submit>(std::move(submit));
}

}  // namespace detail

// `priority`: as LocalEngine::SubmitPut and SubmitGet.
inline async_simple::coro::Lazy<std::vector<ErrorCode>> Put(
    LocalEngine& engine, std::vector<PutItem> items,
    Priority priority = Priority::kP0) {
    co_return co_await detail::MakeAwaiter<std::vector<ErrorCode>>(
        [&engine, priority, items = std::move(items)](auto done) mutable {
            engine.SubmitPut(std::move(items), priority, std::move(done));
        });
}

// The results of a put, and where each item's value went
// (PutDoneWithLocation).
struct PutOutcome {
    std::vector<ErrorCode> results;
    std::vector<Location> locations;
};
inline async_simple::coro::Lazy<PutOutcome> PutWithLocations(
    LocalEngine& engine, std::vector<PutItem> items,
    Priority priority = Priority::kP0) {
    co_return co_await detail::MakeAwaiter<PutOutcome>(
        [&engine, priority, items = std::move(items)](auto done) mutable {
            engine.SubmitPut(
                std::move(items), priority,
                PutDoneWithLocation(
                    [done = std::move(done)](std::vector<ErrorCode> results,
                                             std::vector<Location> locations) {
                        done(PutOutcome{.results = std::move(results),
                                        .locations = std::move(locations)});
                    }));
        });
}

// One result per item.
inline async_simple::coro::Lazy<std::vector<ErrorCode>> Get(
    LocalEngine& engine, std::vector<GetItem> items,
    Priority priority = Priority::kP0) {
    const size_t count = items.size();
    co_return co_await detail::MakeAwaiter<std::vector<ErrorCode>>(
        [&engine, count, priority,
         items = std::move(items)](auto done) mutable {
            auto results = std::make_shared<std::vector<ErrorCode>>(
                count, ErrorCode::INTERNAL_ERROR);
            engine.SubmitGet(
                std::move(items), priority,
                [results](size_t index, ErrorCode result, Slice) {
                    (*results)[index] = result;
                },
                [results, done = std::move(done)]() mutable {
                    done(std::move(*results));
                });
        });
}

// One result per item, with where the value is in the item's dest.
struct GotItem {
    ErrorCode result = ErrorCode::INTERNAL_ERROR;
    Slice value;
};
inline async_simple::coro::Lazy<std::vector<GotItem>> GetItems(
    LocalEngine& engine, std::vector<GetItem> items,
    Priority priority = Priority::kP0) {
    const size_t count = items.size();
    co_return co_await detail::MakeAwaiter<std::vector<GotItem>>(
        [&engine, count, priority,
         items = std::move(items)](auto done) mutable {
            auto results = std::make_shared<std::vector<GotItem>>(count);
            engine.SubmitGet(
                std::move(items), priority,
                [results](size_t index, ErrorCode result, Slice value) {
                    (*results)[index] = GotItem{result, value};
                },
                [results, done = std::move(done)]() mutable {
                    done(std::move(*results));
                });
        });
}

inline async_simple::coro::Lazy<std::vector<ErrorCode>> Delete(
    LocalEngine& engine, std::vector<std::string> keys) {
    co_return co_await detail::MakeAwaiter<std::vector<ErrorCode>>(
        [&engine, keys = std::move(keys)](auto done) mutable {
            engine.SubmitDelete(std::move(keys), std::move(done));
        });
}

// Every key, collected into one vector.
inline async_simple::coro::Lazy<
    tl::expected<std::vector<ObjectInfo>, ErrorCode>>
ScanAll(LocalEngine& engine) {
    auto all = std::make_shared<std::vector<ObjectInfo>>();
    const ErrorCode result =
        co_await detail::MakeAwaiter<ErrorCode>([&engine, all](auto done) {
            engine.SubmitScan(
                [all](std::vector<ObjectInfo> batch, ScanNext next) {
                    all->insert(all->end(),
                                std::make_move_iterator(batch.begin()),
                                std::make_move_iterator(batch.end()));
                    next(true);
                },
                std::move(done));
        });
    if (result != ErrorCode::OK) {
        co_return tl::make_unexpected(result);
    }
    co_return std::move(*all);
}

inline async_simple::coro::Lazy<ErrorCode> Clear(LocalEngine& engine) {
    co_return co_await detail::MakeAwaiter<ErrorCode>(
        [&engine](auto done) { engine.SubmitClear(std::move(done)); });
}

// Every bucket, collected into one vector (SubmitListBuckets).
inline async_simple::coro::Lazy<
    tl::expected<std::vector<BucketInfo>, ErrorCode>>
ListBuckets(LocalEngine& engine) {
    auto all = std::make_shared<std::vector<BucketInfo>>();
    const ErrorCode result =
        co_await detail::MakeAwaiter<ErrorCode>([&engine, all](auto done) {
            engine.SubmitListBuckets(
                [all](std::vector<BucketInfo> page, ScanNext next) {
                    all->insert(all->end(), page.begin(), page.end());
                    next(true);
                },
                std::move(done));
        });
    if (result != ErrorCode::OK) {
        co_return tl::make_unexpected(result);
    }
    co_return std::move(*all);
}

// `priority`: as LocalEngine::SubmitReadBucketRange.
inline async_simple::coro::Lazy<ErrorCode> ReadBucketRange(
    LocalEngine& engine, uint64_t bucket_id, uint32_t seal_tag,
    std::vector<BucketRange> ranges, Priority priority = Priority::kP0) {
    co_return co_await detail::MakeAwaiter<ErrorCode>(
        [&engine, bucket_id, seal_tag, priority,
         ranges = std::move(ranges)](auto done) mutable {
            engine.SubmitReadBucketRange(bucket_id, seal_tag, std::move(ranges),
                                         priority, std::move(done));
        });
}

}  // namespace mooncake::v2::local_engine
