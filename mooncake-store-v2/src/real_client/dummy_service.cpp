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

#include "real_client/dummy_service.h"

#include <glog/logging.h>

#include "transfer_engine.h"

namespace mooncake::v2::real_client {

using async_simple::coro::Lazy;
using ErrorCode = mooncake::v2::ErrorCode;

tl::expected<lm::PingResponse, ErrorCode> DummyService::Ping(const Uuid& id) {
    registry_->Touch(id);
    // OK whatever the masters do: the dummy client's memory is mapped here,
    // not registered with them, so nothing of it is to be done again. 1.x
    // answers UNDEFINED while its master is not reached, and the dummy
    // client then fails all its calls while it registers its memory again
    // and pings, every 2 s, until OK: a failover cost seconds of failures
    // (real-client.md 9 item 12). A master away fails the calls that need
    // it, and /health tells.
    return lm::PingResponse{.view_version_id = 0,
                            .client_status = lm::ClientStatus::OK};
}

void DummyService::Done(bool read, std::string_view op, uint64_t bytes,
                        std::chrono::steady_clock::time_point start) {
    auto& o = (read ? metrics_->read_ops : metrics_->write_ops).At(op);
    o.count.fetch_add(1, std::memory_order_relaxed);
    o.bytes.fetch_add(bytes, std::memory_order_relaxed);
    o.latency_us.Observe(Since(start).count());
}

DummyService::Translated DummyService::Translate(
    const Uuid& id, const std::vector<std::vector<uint64_t>>& addrs,
    const std::vector<std::vector<size_t>>& sizes, size_t keys) {
    Translated out;
    out.parts.resize(keys);
    out.errors.resize(keys);
    if (addrs.size() != keys || sizes.size() != keys) {
        out.errors.assign(keys, ErrorCode::INVALID_PARAMS);
        return out;
    }
    for (size_t i = 0; i < keys; ++i) {
        if (addrs[i].size() != sizes[i].size()) {
            out.errors[i] = ErrorCode::INVALID_PARAMS;
            continue;
        }
        for (size_t j = 0; j < addrs[i].size(); ++j) {
            auto view = registry_->Translate(id, addrs[i][j], sizes[i][j]);
            if (!view) {
                LOG(ERROR) << "real client: dummy client " << lm::ToString(id)
                           << " address " << addrs[i][j] << " (+" << sizes[i][j]
                           << ") is not in its registered memory";
                out.errors[i] = view.error();
                out.parts[i].clear();
                break;
            }
            out.parts[i].push_back({view->ptr, sizes[i][j]});
            out.views.push_back(std::move(*view));
        }
    }
    return out;
}

Lazy<DummyService::Results<void>> DummyService::BatchPut(
    std::vector<std::string> keys, std::vector<std::vector<uint64_t>> addrs,
    std::vector<std::vector<size_t>> sizes, ReplicateConfig config, Uuid id) {
    const auto start = std::chrono::steady_clock::now();
    const size_t n = keys.size();
    Translated t = Translate(id, addrs, sizes, n);
    Results<void> results(n);
    std::vector<std::string> run_keys;
    std::vector<std::vector<DataPath::Part>> run_parts;
    std::vector<size_t> index;
    for (size_t i = 0; i < n; ++i) {
        if (t.errors[i]) {
            results[i] = tl::make_unexpected(*t.errors[i]);
            continue;
        }
        run_keys.push_back(std::move(keys[i]));
        run_parts.push_back(std::move(t.parts[i]));
        index.push_back(i);
    }
    if (!run_keys.empty()) {
        auto done = co_await data_->Put(
            std::move(run_keys), std::move(run_parts), std::move(config));
        for (size_t j = 0; j < index.size(); ++j) {
            results[index[j]] = std::move(done[j]);
        }
    }
    uint64_t bytes = 0;
    for (size_t i = 0; i < n; ++i) {
        if (!results[i] || i >= sizes.size()) continue;
        for (size_t s : sizes[i]) bytes += s;
    }
    Done(/*read=*/false, "batch_put_from", bytes, start);
    co_return results;
}

Lazy<DummyService::Results<int64_t>> DummyService::BatchGet(
    std::vector<std::string> keys, std::vector<std::vector<uint64_t>> addrs,
    std::vector<std::vector<size_t>> sizes, Uuid id) {
    const auto start = std::chrono::steady_clock::now();
    const size_t n = keys.size();
    Translated t = Translate(id, addrs, sizes, n);
    Results<int64_t> results(n);
    std::vector<std::string> run_keys;
    std::vector<std::vector<DataPath::Part>> run_parts;
    std::vector<size_t> index;
    for (size_t i = 0; i < n; ++i) {
        if (t.errors[i]) {
            results[i] = tl::make_unexpected(*t.errors[i]);
            continue;
        }
        run_keys.push_back(std::move(keys[i]));
        run_parts.push_back(std::move(t.parts[i]));
        index.push_back(i);
    }
    if (!run_keys.empty()) {
        auto done =
            co_await data_->Get(std::move(run_keys), std::move(run_parts));
        for (size_t j = 0; j < index.size(); ++j) {
            results[index[j]] = std::move(done[j]);
        }
    }
    uint64_t bytes = 0;
    for (const auto& r : results) {
        if (r && *r > 0) bytes += static_cast<uint64_t>(*r);
    }
    Done(/*read=*/true, "batch_get_into", bytes, start);
    co_return results;
}

Lazy<tl::expected<void, ErrorCode>> DummyService::Put(std::string key,
                                                      std::string value,
                                                      ReplicateConfig config,
                                                      Uuid id) {
    (void)id;
    const auto start = std::chrono::steady_clock::now();
    if (value.empty()) co_return tl::expected<void, ErrorCode>{};  // as 1.x
    // The value came in the request, not in registered memory: register it
    // for the transfer (1.x copied it into a registered buffer). Rare: sglang
    // puts this way only to warm up.
    int registered = -1;
    co_await workers_->Run([&] {
        registered = engine_->registerLocalMemory(value.data(), value.size(),
                                                  "*", false, false);
    });
    if (registered != 0) {
        co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    std::vector<std::string> keys{std::move(key)};
    std::vector<std::vector<DataPath::Part>> parts{
        {DataPath::Part{value.data(), value.size()}}};
    auto results = co_await data_->Put(std::move(keys), std::move(parts),
                                       std::move(config), /*single=*/true);
    co_await workers_->Run(
        [&] { engine_->unregisterLocalMemory(value.data(), false); });
    Done(/*read=*/false, "put", results.at(0) ? value.size() : 0, start);
    co_return std::move(results.at(0));
}

Lazy<tl::expected<std::tuple<uint64_t, size_t>, ErrorCode>>
DummyService::Acquire(std::string key, Uuid id) {
    const auto start = std::chrono::steady_clock::now();
    auto size = co_await data_->Size(key);
    if (!size) co_return tl::make_unexpected(size.error());
    auto block = registry_->Allocate(id, *size);
    if (!block) co_return tl::make_unexpected(block.error());
    auto& [view, dummy_addr] = *block;
    std::vector<std::string> keys{std::move(key)};
    std::vector<std::vector<DataPath::Part>> parts{
        {DataPath::Part{view.ptr, *size}}};
    auto got =
        co_await data_->Get(std::move(keys), std::move(parts), /*single=*/true);
    if (!got[0]) {
        registry_->Free(id, dummy_addr);
        Done(/*read=*/true, "get_buffer", 0, start);
        co_return tl::make_unexpected(got[0].error());
    }
    Done(/*read=*/true, "get_buffer", static_cast<uint64_t>(*got[0]), start);
    co_return std::make_tuple(dummy_addr, static_cast<size_t>(*got[0]));
}

tl::expected<void, ErrorCode> DummyService::Release(uint64_t addr, Uuid id) {
    const ErrorCode freed = registry_->Free(id, addr);
    if (freed != ErrorCode::OK) return tl::make_unexpected(freed);
    return {};
}

Lazy<DummyService::Results<bool>> DummyService::Exist(
    std::vector<std::string> keys) {
    co_return co_await data_->Exist(std::move(keys));
}

Lazy<tl::expected<int64_t, ErrorCode>> DummyService::RemoveAll(bool force) {
    co_return co_await data_->RemoveAll(force);
}

tl::expected<void, ErrorCode> DummyService::UnmapAll(Uuid id) {
    registry_->UnmapAll(id);
    return {};
}

tl::expected<void, ErrorCode> DummyService::Unmap(uint64_t base, Uuid id) {
    const ErrorCode unmapped = registry_->Unmap(id, base);
    if (unmapped != ErrorCode::OK) return tl::make_unexpected(unmapped);
    return {};
}

}  // namespace mooncake::v2::real_client
