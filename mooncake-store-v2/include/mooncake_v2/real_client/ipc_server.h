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

// Where dummy clients hand their shared memory to the real client
// (real-client.md 3.1): a unix socket in the abstract namespace, named as
// 1.x's python binding expects, "@mooncake_client_<rpc port>.sock". One
// thread of its own: mapping a segment and registering it with TE blocks
// (pinning gigabytes), so it stays off the IO threads. It also releases
// the mappings dropped since (ShmRegistry::ReleaseRetired).
#pragma once

#include <atomic>
#include <string>
#include <thread>

#include <ylt/util/tl/expected.hpp>

#include "mooncake_v2/common/error_code.h"
#include "mooncake_v2/real_client/shm_registry.h"

namespace mooncake::v2::real_client {

class IpcServer {
   public:
    explicit IpcServer(ShmRegistry* registry) : registry_(registry) {}
    ~IpcServer();  // Stop()

    // The name 1.x gives the socket for a real client on `rpc_port`.
    static std::string SocketName(int rpc_port) {
        return "@mooncake_client_" + std::to_string(rpc_port) + ".sock";
    }

    // Listens on the abstract socket `name` (as 1.x: '\0' then the name).
    tl::expected<void, ErrorCode> Start(const std::string& name);
    void Stop();

   private:
    void Run();
    void Serve(int conn);

    ShmRegistry* registry_;
    int listen_fd_ = -1;
    int wake_fd_ = -1;
    std::thread thread_;
};

}  // namespace mooncake::v2::real_client
