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

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>

#include <ylt/coro_rpc/coro_rpc_server.hpp>

namespace mooncake::ha::simple_ha {

/**
 * An RPC listener that can be opened and closed repeatedly.
 *
 * A coro_rpc_server cannot be started again once stopped, so every Start()
 * creates a new server, sets it up through the caller's callback (transport
 * options and handler registration) and listens; Stop() closes the listener
 * and its connections. A Simple HA master opens its client RPC port on one of
 * these only while it serves, so a standby has no client RPC listener, as
 * with the existing HA.
 */
class SimpleHARpcListener {
   public:
    struct Options {
        size_t thread_num{1};
        std::string address;
        uint16_t port{0};
        std::chrono::steady_clock::duration conn_timeout{};
        bool tcp_no_delay{true};
    };
    using SetupFn = std::function<void(coro_rpc::coro_rpc_server&)>;

    SimpleHARpcListener(std::string name, Options options, SetupFn setup);
    ~SimpleHARpcListener();

    SimpleHARpcListener(const SimpleHARpcListener&) = delete;
    SimpleHARpcListener& operator=(const SimpleHARpcListener&) = delete;

    // Opens the listener. Returns false when it cannot listen (for example
    // the port is in use). A no-op returning true while open.
    bool Start();
    // Closes the listener and its connections. A no-op while closed.
    void Stop();
    [[nodiscard]] bool listening() const;
    // True when the open listener quit without Stop(), for example on an I/O
    // error.
    [[nodiscard]] bool exited() const;

   private:
    const std::string name_;
    const Options options_;
    const SetupFn setup_;

    mutable std::mutex mutex_;
    std::unique_ptr<coro_rpc::coro_rpc_server> server_;
    std::optional<async_simple::Future<coro_rpc::err_code>> done_;
};

}  // namespace mooncake::ha::simple_ha
