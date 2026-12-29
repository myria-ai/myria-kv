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

// The real client's side of the memory engine in phase 1 (real-client.md
// 6.1): it registers the engine's segment with today's master on the
// engine's behalf, through the real client's MasterSession and client id.
//
// Across real client restarts (same client id, kept in ReservedKeys): the
// segments the last process mounted are loaded at Start. The engine
// registering one of them again keeps it; any other is unmounted once the
// engine registers a different segment (it restarted too: that memory is
// gone), or `retire_after` after Start if the engine has not registered by
// then. As 1.x's UnmountRetiredMemorySegments, but the engine outlives the
// real client.
#pragma once

#include <atomic>
#include <chrono>
#include <mutex>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <async_simple/coro/Lazy.h>
#include <async_simple/coro/Mutex.h>

#include "mooncake_v2/memory_engine/segment_host.h"
#include "mooncake_v2/real_client/master_session.h"
#include "mooncake_v2/real_client/reserved_keys.h"
#include "mooncake_v2/real_client/runtime.h"

namespace mooncake::v2::real_client {

// The memory engine's segment as the data path uses it for copies within
// this host (real-client.md 5.2): replicas whose endpoint is `te_endpoint`
// are at local_base + (address - base). Holding it keeps the mapping in
// place: the host waits for every holder before the engine's memory goes.
struct LocalSegment {
    std::string te_endpoint;
    uint64_t base = 0;
    uint64_t size = 0;
    char* local_base = nullptr;

    // The local address of [address, address + length), or null.
    char* At(uint64_t address, uint64_t length) const {
        if (address < base || length > size || address - base > size - length) {
            return nullptr;
        }
        return local_base + (address - base);
    }
};

class MemorySegmentHost : public memory_engine::SegmentHost {
   public:
    struct Options {
        // The mount's Segment.name, and its host_id (without the port), as
        // 1.x's local_hostname.
        std::string local_hostname;
        std::chrono::milliseconds retire_after{10000};
        // A mount the master could not take (unreachable, failing over) is
        // tried again, this far apart, doubling; the engine waits.
        std::chrono::milliseconds retry_min{200};
        std::chrono::milliseconds retry_max{5000};
        // How much past the engine's grace an unregister may take: the
        // engine gives up 5 s past it (memory_engine::kUnregisterMargin).
        std::chrono::milliseconds unregister_margin{4000};
    };

    // `keys` may be null: nothing is kept across restarts.
    MemorySegmentHost(Options options, MasterSession* session,
                      ReservedKeys* keys, coro_io::ExecutorWrapper<>* control);
    ~MemorySegmentHost() override;  // Stop()

    // Loads the segments the last process mounted and starts the clock on
    // them. Before the engine may connect.
    void Start();
    // Ends retries and waits for every call in flight. Before the session
    // stops; not on the control executor; once (later calls return).
    void Stop();

    void OnRegister(const memory_engine::HostedSegment& segment,
                    std::function<void(ErrorCode)> done) override;
    void OnUnregister(std::chrono::milliseconds grace,
                      std::function<void(ErrorCode)> done) override;
    void OnLost() override;

    // The segment registered now, if any.
    std::optional<memory_engine::HostedSegment> segment() const;
    // For copies within this host; null while none is registered. Any
    // thread.
    std::shared_ptr<const LocalSegment> local() const;

    struct Stats {
        uint64_t registered = 0;  // registrations the master took
        uint64_t mount_retries = 0;
        uint64_t retired = 0;  // earlier segments unmounted
        uint64_t lost = 0;
    };
    Stats GetStats() const;

   private:
    // Each runs on the control executor, counted in in_flight_.
    async_simple::coro::Lazy<void> Load();
    async_simple::coro::Lazy<void> Register(
        memory_engine::HostedSegment seg, uint64_t generation,
        std::function<void(ErrorCode)> done);
    async_simple::coro::Lazy<void> Unregister(
        std::chrono::milliseconds grace, std::weak_ptr<const LocalSegment> view,
        std::function<void(ErrorCode)> done);
    async_simple::coro::Lazy<void> Lose(uint64_t generation);
    async_simple::coro::Lazy<void> RetireAfterTimeout();
    async_simple::coro::Lazy<void> UnmountRetired(
        std::optional<legacy_master::Uuid> keep);
    async_simple::coro::Lazy<void> Save(std::vector<legacy_master::Uuid> ids);
    void Spawn(async_simple::coro::Lazy<void> task);
    // Stops handing out the local view and returns it, to be drained.
    std::weak_ptr<const LocalSegment> Retract();

    Options options_;
    MasterSession* session_;
    ReservedKeys* keys_;
    coro_io::ExecutorWrapper<>* control_;
    Sleeper sleeper_;
    InFlight in_flight_;

    // Serializes Load, Register, Unregister, Lose and the retirement: they
    // all change retired_ across suspensions.
    async_simple::coro::Mutex ops_mutex_;
    // Control executor only, under ops_mutex_.
    std::vector<legacy_master::Uuid> retired_;
    bool stopping_ = false;
    std::atomic<bool> stop_called_{false};

    mutable std::mutex mutex_;  // guards the state below
    std::optional<memory_engine::HostedSegment> segment_;
    std::shared_ptr<const LocalSegment> local_;
    // Bumped by each OnRegister and OnLost: older work gives up.
    uint64_t generation_ = 0;
    Stats stats_;
};

}  // namespace mooncake::v2::real_client
