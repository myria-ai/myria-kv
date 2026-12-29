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

// The real client's registration with today's master (phase 1,
// real-client.md 6.1), for what this host gives the cluster (its memory
// engine's segment, its disk): none without either. One client id, a heartbeat
// every second, the segments it keeps mounted, remounted when the master asks
// (NEED_REMOUNT: TTL expired, a new leader) and after a failover. Its master is
// its home cluster's leader, as master-router follows it (master-router.md 6):
// a new leader is connected to at once, and waited for while it does not
// listen yet (lm::MasterClient::kNewLeaderWait); pings failing
// max_ping_failures times in a row look the leader up again too. Runs on one
// executor (the control IO thread); every method is called there but
// LeaderChanged.
#pragma once

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include <async_simple/coro/Lazy.h>
#include <async_simple/coro/Mutex.h>
#include <ylt/coro_io/io_context_pool.hpp>
#include <ylt/util/tl/expected.hpp>

#include "mooncake_v2/common/error_code.h"
#include "mooncake_v2/legacy_master/master_client.h"
#include "mooncake_v2/master_router/master_router.h"
#include "mooncake_v2/real_client/runtime.h"

namespace mooncake::v2::real_client {

namespace lm = legacy_master;

class MasterSession {
   public:
    struct Options {
        // Where its master is; outlives the session.
        master_router::MasterRouter* router = nullptr;
        // The cluster it registers with; empty: the root.
        std::string home_cluster_id;
        lm::Uuid client_id;
        // As 1.x's storage heartbeat.
        std::chrono::milliseconds ping_interval{1000};
        int max_ping_failures = 3;  // then find the leader again
        // Told of every master call of the session, and of the other
        // master clients given it (rpc_observer()); may be null.
        lm::RpcObserver* rpc_observer = nullptr;
        // Called on the executor each time it connected to its master
        // anew (a failover, a restart where it was): other connections to
        // it may be dead too.
        std::function<void()> on_reconnect;
    };

    MasterSession(Options options, coro_io::ExecutorWrapper<>* executor);
    ~MasterSession();

    // Starts the heartbeat, which finds the master: a master not reachable
    // yet is retried by it. Fails only without a router.
    tl::expected<void, ErrorCode> Start();
    // master-router's callback (any thread; until the router is
    // destroyed, before Stop): a leader of the home cluster other than the
    // one connected to is connected to at once.
    void LeaderChanged(const master_router::Route& route);
    // Stops the heartbeat and waits for it. From any thread but the
    // executor's.
    void Stop();

    const lm::Uuid& client_id() const { return options_.client_id; }
    const std::string& home_cluster_id() const { return home_; }
    lm::RpcObserver* rpc_observer() const { return options_.rpc_observer; }

    // Mounts a segment and keeps it mounted. SEGMENT_ALREADY_EXISTS counts
    // as success: the master has it under this client id (1.x does the
    // same).
    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> Mount(
        lm::Segment segment);
    // No longer kept mounted; the master unmounts it now. SEGMENT_NOT_FOUND
    // counts as success.
    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> Unmount(
        lm::Uuid segment_id);
    // No longer kept mounted; the master stops allocating on it now and
    // unmounts it `grace` later. Returns once the master no longer has it,
    // or `deadline` passed (RPC_TIMEOUT).
    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> GracefulUnmount(
        lm::Uuid segment_id, std::chrono::milliseconds grace,
        std::chrono::steady_clock::time_point deadline);

    // Heartbeat state, for tests and metrics.
    struct State {
        bool connected = false;
        std::string master_address;
        uint64_t pings = 0;
        uint64_t ping_failures = 0;
        uint64_t remounts = 0;
        uint64_t reconnects = 0;
        // Reconnects because master-router told of a new leader.
        uint64_t leader_changes = 0;
        // The last heartbeat reached the master (1.x's is_ping_healthy).
        bool healthy = false;
    };
    // Any thread.
    State GetState() const {
        std::lock_guard lock(state_mutex_);
        return state_;
    }

   private:
    async_simple::coro::Lazy<void> Heartbeat();
    async_simple::coro::Lazy<void> Reconnect();
    async_simple::coro::Lazy<void> Remount();
    async_simple::coro::Lazy<bool> Sleep(std::chrono::milliseconds d);

    Options options_;
    coro_io::ExecutorWrapper<>* executor_;
    std::string home_;
    lm::MasterClient client_;
    // A new leader told (LeaderChanged); the one connected to, by address
    // and version (a key overwritten keeps its version).
    std::atomic<bool> leader_changed_{false};
    std::string leader_;           // on the executor
    int64_t leader_version_ = -1;  // on the executor
    // Held across a mount, an unmount and a whole remount, so that a
    // remount does not bring back a segment unmounted meanwhile (as 1.x's
    // mounted_segments_mutex_).
    async_simple::coro::Mutex mount_mutex_;
    std::map<lm::Uuid, lm::Segment> mounted_;
    mutable std::mutex state_mutex_;
    State state_;  // guarded by state_mutex_
    Sleeper sleeper_;
    std::atomic<bool> stopping_{false};
    std::promise<void> stopped_;
    bool started_ = false;
};

}  // namespace mooncake::v2::real_client
