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

// What the real client keeps across its restarts, as never-evicted keys
// in the local engine's reserved key space (architecture.md 6.3,
// real-client.md 6.3): the instance id (phase 1: today's client_id), the
// memory segments it mounted, and the cluster its disk and memory are
// registered with. Data keys are "tenant\0key" with a non-empty
// tenant, so keys starting with two NULs never meet them.
#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <async_simple/coro/Lazy.h>
#include <ylt/coro_io/io_context_pool.hpp>
#include <ylt/util/tl/expected.hpp>

#include "mooncake_v2/common/error_code.h"
#include "mooncake_v2/legacy_master/master_client.h"
#include "mooncake_v2/local_engine/local_engine.h"

namespace mooncake::v2::real_client {

inline constexpr std::string_view kReservedKeyPrefix{"\0\0mooncake_v2/", 14};

// Every method on `executor`, where it resumes after the engine's
// callbacks.
class ReservedKeys {
   public:
    ReservedKeys(local_engine::LocalEngine* engine,
                 coro_io::ExecutorWrapper<>* executor)
        : engine_(engine), executor_(executor) {}

    // The instance id, created and stored on the first start.
    async_simple::coro::Lazy<tl::expected<legacy_master::Uuid, ErrorCode>>
    LoadOrCreateInstanceId();
    // It was there: this process goes on with the id of the one before.
    bool instance_id_reused() const { return instance_id_reused_; }

    // The memory segments this instance had mounted; empty if none.
    async_simple::coro::Lazy<
        tl::expected<std::vector<legacy_master::Uuid>, ErrorCode>>
    LoadMemorySegments();
    async_simple::coro::Lazy<ErrorCode> SaveMemorySegments(
        std::vector<legacy_master::Uuid> ids);

    // Whether the master had every key of the disk registered (the last
    // rescan finished, or none was needed): a restart that finds the
    // registration kept skips the rescan only then. False if never saved.
    async_simple::coro::Lazy<tl::expected<bool, ErrorCode>>
    LoadDiskRegistered();
    async_simple::coro::Lazy<ErrorCode> SaveDiskRegistered(bool complete);

    // The cluster this host's disk and memory engine's segment were
    // registered with (architecture.md 6.3); nullopt if never saved.
    async_simple::coro::Lazy<
        tl::expected<std::optional<std::string>, ErrorCode>>
    LoadHomeCluster();
    async_simple::coro::Lazy<ErrorCode> SaveHomeCluster(std::string id);

    static std::string Key(std::string_view name) {
        return std::string(kReservedKeyPrefix) + std::string(name);
    }

   private:
    // The value of `key`: nullopt if absent.
    async_simple::coro::Lazy<
        tl::expected<std::optional<std::string>, ErrorCode>>
    Load(const std::string& key);
    async_simple::coro::Lazy<ErrorCode> Store(const std::string& key,
                                              std::string value);

    local_engine::LocalEngine* engine_;
    coro_io::ExecutorWrapper<>* executor_;
    bool instance_id_reused_ = false;
};

}  // namespace mooncake::v2::real_client
