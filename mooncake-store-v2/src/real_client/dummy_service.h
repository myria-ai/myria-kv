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

// Serves today's dummy client (real-client.md 3.1): the backend of the
// mooncake::RealClient stub (dummy/wire.h). Translates the dummy client's
// addresses through ShmRegistry and runs the data path.
#pragma once

#include <atomic>
#include <memory>

#include "dummy/wire.h"
#include "mooncake_v2/real_client/client_metrics.h"
#include "mooncake_v2/real_client/data_path.h"
#include "mooncake_v2/real_client/master_session.h"
#include "mooncake_v2/real_client/shm_registry.h"
#include "mooncake_v2/real_client/runtime.h"

namespace mooncake {
class TransferEngine;
}

namespace mooncake::v2::real_client {

class DummyService : public mooncake::RealClient::Backend {
   public:
    using Uuid = mooncake::RealClient::Uuid;
    using ReplicateConfig = mooncake::RealClient::ReplicateConfig;
    using PingResponse = mooncake::RealClient::PingResponse;
    template <typename T>
    using Results = mooncake::RealClient::Results<T>;

    // `metrics`: where each call is recorded, end to end.
    DummyService(DataPath* data, ShmRegistry* registry, WorkerPool* workers,
                 TransferEngine* engine, ClientMetrics* metrics)
        : data_(data),
          registry_(registry),
          workers_(workers),
          engine_(engine),
          metrics_(metrics) {}

    tl::expected<PingResponse, ErrorCode> Ping(const Uuid& id) override;
    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> Put(
        std::string key, std::string value, ReplicateConfig config,
        Uuid id) override;
    async_simple::coro::Lazy<Results<void>> BatchPut(
        std::vector<std::string> keys, std::vector<std::vector<uint64_t>> addrs,
        std::vector<std::vector<size_t>> sizes, ReplicateConfig config,
        Uuid id) override;
    async_simple::coro::Lazy<Results<int64_t>> BatchGet(
        std::vector<std::string> keys, std::vector<std::vector<uint64_t>> addrs,
        std::vector<std::vector<size_t>> sizes, Uuid id) override;
    async_simple::coro::Lazy<
        tl::expected<std::tuple<uint64_t, size_t>, ErrorCode>>
    Acquire(std::string key, Uuid id) override;
    tl::expected<void, ErrorCode> Release(uint64_t addr, Uuid id) override;
    async_simple::coro::Lazy<Results<bool>> Exist(
        std::vector<std::string> keys) override;
    async_simple::coro::Lazy<tl::expected<int64_t, ErrorCode>> RemoveAll(
        bool force) override;
    tl::expected<void, ErrorCode> UnmapAll(Uuid id) override;
    tl::expected<void, ErrorCode> Unmap(uint64_t base, Uuid id) override;

   private:
    // The parts of each key, translated; failures per key. `views` keeps
    // the mappings alive.
    struct Translated {
        std::vector<std::vector<DataPath::Part>> parts;
        std::vector<ShmRegistry::View> views;
        std::vector<std::optional<ErrorCode>> errors;
    };
    Translated Translate(const Uuid& id,
                         const std::vector<std::vector<uint64_t>>& addrs,
                         const std::vector<std::vector<size_t>>& sizes,
                         size_t keys);

    // A call done: 1.x's mooncake_transfer_{read,write}_operation_*.
    void Done(bool read, std::string_view op, uint64_t bytes,
              std::chrono::steady_clock::time_point start);

    DataPath* data_;
    ShmRegistry* registry_;
    WorkerPool* workers_;
    TransferEngine* engine_;
    ClientMetrics* metrics_;
};

}  // namespace mooncake::v2::real_client
