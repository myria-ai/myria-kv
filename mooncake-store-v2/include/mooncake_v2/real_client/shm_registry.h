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

// The dummy clients' shared memory as this real client sees it (real-
// client.md 3.1): each segment a dummy client hands over is mapped here and
// registered with the real client's TE, so that transfers read and write it
// directly. Addresses the dummy client sends are its own; Translate turns
// them into ours.
//
// A mapping stays alive while a request uses it (shared_ptr), and is only
// unregistered and unmapped by ReleaseRetired, off the IO threads: TE
// unregistering gigabytes takes milliseconds.
#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "mooncake_v2/common/error_code.h"
#include "mooncake_v2/legacy_master/wire_types.h"

namespace mooncake {
class TransferEngine;
}

namespace mooncake::v2::real_client {

class ShmRegistry {
   public:
    using Uuid = legacy_master::Uuid;

    // One dummy client segment, mapped here.
    struct Mapping {
        Uuid client_id{0, 0};
        uint64_t dummy_base = 0;
        size_t size = 0;
        char* local = nullptr;
        bool is_local_buffer = false;
        // The local buffer's blocks handed out by Allocate, first fit:
        // offset to size. Under ShmRegistry::mutex_.
        std::map<uint64_t, size_t> blocks;
    };
    // A dummy address range, translated; keeps the mapping alive.
    struct View {
        std::shared_ptr<Mapping> mapping;
        char* ptr = nullptr;
    };

    explicit ShmRegistry(TransferEngine* engine) : engine_(engine) {}
    // Releases every mapping, in use or not: after the IO threads stopped.
    ~ShmRegistry();

    // Maps `fd` (taken over: closed here) and registers it with TE. Blocks:
    // from the IPC thread. A segment already mapped is OK (a dummy client
    // registering again after a real client restart or a ping failure).
    ErrorCode Map(int fd, Uuid client, uint64_t dummy_base, size_t size,
                  bool is_local_buffer);

    // The range [addr, addr + size) of `client`, within one mapping.
    tl::expected<View, ErrorCode> Translate(const Uuid& client, uint64_t addr,
                                            size_t size) const;

    // A block of `size` bytes in the client's local buffer, and its dummy
    // address; freed by Free.
    tl::expected<std::pair<View, uint64_t>, ErrorCode> Allocate(
        const Uuid& client, size_t size);
    ErrorCode Free(const Uuid& client, uint64_t dummy_addr);

    // Drops one segment, or all of a client's.
    ErrorCode Unmap(const Uuid& client, uint64_t dummy_base);
    void UnmapAll(const Uuid& client);

    // Liveness: a client not seen for `ttl` loses its mappings (1.x: 60 s).
    void Touch(const Uuid& client);
    // Clients unmapped.
    size_t ExpireIdle(std::chrono::seconds ttl);

    // Unregisters and unmaps the mappings dropped and no longer in use.
    // Blocks: from the IPC thread. With `wait`, until every one is.
    void ReleaseRetired(bool wait = false);

    // Segments registered with TE so far: a push's destinations are among
    // them (lm::OffloadDestinationVersion). Any thread.
    uint64_t registered() const {
        return registered_.load(std::memory_order_acquire);
    }

    struct Stats {
        size_t clients = 0;
        size_t mappings = 0;
        uint64_t mapped_bytes = 0;
        size_t retired = 0;  // dropped, not released yet
    };
    Stats GetStats() const;

   private:
    void Retire(std::shared_ptr<Mapping> m);  // under mutex_
    void Release(Mapping& m);

    TransferEngine* engine_;
    std::atomic<uint64_t> registered_{0};
    mutable std::mutex mutex_;
    struct Client {
        std::vector<std::shared_ptr<Mapping>> mappings;
        std::chrono::steady_clock::time_point last_seen;
    };
    std::map<Uuid, Client> clients_;
    std::vector<std::shared_ptr<Mapping>> retired_;
};

}  // namespace mooncake::v2::real_client
