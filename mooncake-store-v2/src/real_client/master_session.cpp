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

#include "mooncake_v2/real_client/master_session.h"

#include <glog/logging.h>

namespace mooncake::v2::real_client {

using async_simple::coro::Lazy;

MasterSession::MasterSession(Options options,
                             coro_io::ExecutorWrapper<>* executor)
    : options_(std::move(options)),
      executor_(executor),
      client_(options_.client_id, executor),
      sleeper_(executor) {
    client_.set_observer(options_.rpc_observer);
}

MasterSession::~MasterSession() { Stop(); }

tl::expected<void, ErrorCode> MasterSession::Start() {
    if (started_ || !options_.router) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    home_ = options_.home_cluster_id.empty()
                ? options_.router->root_cluster_id()
                : options_.home_cluster_id;
    started_ = true;
    LOG(INFO) << "real client: client id " << lm::ToString(client_id())
              << ", home cluster " << home_;
    Heartbeat().via(executor_).start([this](auto&&) { stopped_.set_value(); });
    return {};
}

void MasterSession::LeaderChanged(const master_router::Route& route) {
    if (route.cluster_id != home_ || route.leader.empty()) return;
    leader_changed_.store(true);
    // Before Stop (the router goes first): Stop's own task runs after this.
    executor_->schedule(
        [this, leader = route.leader, version = route.leader_version] {
            // Not the one connected to: what is in flight to it (a ping
            // waiting on a leader gone silent, 5 s) fails now. The old leader
            // stopped serving before its lease ran out, so before this one
            // was elected: nothing on it can succeed.
            if (leader != leader_ || version != leader_version_)
                client_.Close();
            sleeper_.Wake();
        });
}

void MasterSession::Stop() {
    if (!started_) return;
    started_ = false;
    executor_->schedule([this] {
        stopping_.store(true);
        sleeper_.Stop();
        client_.Close();  // a new leader waited for is given up
    });
    stopped_.get_future().wait();
}

Lazy<bool> MasterSession::Sleep(std::chrono::milliseconds d) {
    co_return co_await sleeper_.Sleep(d);
}

Lazy<void> MasterSession::Reconnect() {
    auto route = options_.router->Get(home_);
    {
        std::lock_guard lock(state_mutex_);
        ++state_.reconnects;
        state_.connected = false;
    }
    if (!route || route->leader.empty()) {
        LOG(WARNING) << "real client: no master of cluster " << home_
                     << " found: "
                     << (route ? "no leader now"
                               : master_router::ToString(route.error()));
        co_return;
    }
    // Another leader than before (a failover, the first): it may not
    // listen yet (Simple HA says who leads first), and is waited for.
    const bool new_leader = route->leader != leader_ ||
                            route->leader_version != leader_version_;
    leader_ = route->leader;
    leader_version_ = route->leader_version;
    if (co_await client_.Connect(route->leader, /*force=*/true,
                                 new_leader
                                     ? lm::MasterClient::kNewLeaderWait
                                     : std::chrono::milliseconds(0)) !=
        ErrorCode::OK) {
        co_return;
    }
    LOG(INFO) << "real client: connected to master " << route->leader
              << " (cluster " << home_ << ", leader version "
              << route->leader_version << ")";
    {
        std::lock_guard lock(state_mutex_);
        state_.connected = true;
        state_.master_address = route->leader;
    }
    if (options_.on_reconnect) options_.on_reconnect();
}

Lazy<void> MasterSession::Remount() {
    auto lock = co_await mount_mutex_.coScopedLock();
    std::vector<lm::Segment> segments;
    for (const auto& [id, segment] : mounted_) segments.push_back(segment);
    // An empty remount still makes the master know the client again.
    auto result = co_await client_.ReMountSegment(std::move(segments));
    if (!result) {
        LOG(WARNING) << "real client: remount failed: "
                     << toString(result.error());
        co_return;
    }
    LOG(INFO) << "real client: remounted " << mounted_.size() << " segment(s)";
    std::lock_guard state_lock(state_mutex_);
    ++state_.remounts;
}

Lazy<void> MasterSession::Heartbeat() {
    co_await Reconnect();
    int failures = 0;
    while (!stopping_.load()) {
        if (leader_changed_.exchange(false)) {
            auto route = options_.router->Get(home_);
            if (route && !route->leader.empty() &&
                (route->leader != leader_ ||
                 route->leader_version != leader_version_)) {
                LOG(INFO) << "real client: cluster " << home_
                          << " has a new leader, " << route->leader;
                {
                    std::lock_guard lock(state_mutex_);
                    ++state_.leader_changes;
                }
                failures = 0;
                co_await Reconnect();
            }
        }
        auto ping = co_await client_.Ping();
        {
            std::lock_guard lock(state_mutex_);
            ++state_.pings;
            if (!ping) ++state_.ping_failures;
            state_.healthy = ping.has_value();
        }
        if (ping) {
            failures = 0;
            if (ping->client_status == lm::ClientStatus::NEED_REMOUNT) {
                // In line: the heartbeat waits for the remount, as nothing
                // else needs it meanwhile (1.x ran it on another thread so
                // its blocking ping loop went on).
                co_await Remount();
            }
        } else if (++failures >= options_.max_ping_failures) {
            LOG(WARNING) << "real client: " << failures
                         << " pings failed, finding the master again";
            failures = 0;
            co_await Reconnect();
            // A new leader does not know us: its first ping answers
            // NEED_REMOUNT.
            continue;
        }
        // Told of a new leader meanwhile (the wake came while not asleep).
        if (leader_changed_.load()) continue;
        if (!co_await Sleep(options_.ping_interval)) break;
    }
}

Lazy<tl::expected<void, ErrorCode>> MasterSession::Mount(lm::Segment segment) {
    auto lock = co_await mount_mutex_.coScopedLock();
    auto result = co_await client_.MountSegment(segment);
    if (!result && result.error() != ErrorCode::SEGMENT_ALREADY_EXISTS) {
        co_return result;
    }
    mounted_[segment.id] = std::move(segment);
    co_return tl::expected<void, ErrorCode>{};
}

Lazy<tl::expected<void, ErrorCode>> MasterSession::Unmount(
    lm::Uuid segment_id) {
    auto lock = co_await mount_mutex_.coScopedLock();
    mounted_.erase(segment_id);
    auto result = co_await client_.UnmountSegment(segment_id);
    if (!result && result.error() == ErrorCode::SEGMENT_NOT_FOUND) {
        co_return tl::expected<void, ErrorCode>{};
    }
    co_return result;
}

Lazy<tl::expected<void, ErrorCode>> MasterSession::GracefulUnmount(
    lm::Uuid segment_id, std::chrono::milliseconds grace,
    std::chrono::steady_clock::time_point deadline) {
    {
        auto lock = co_await mount_mutex_.coScopedLock();
        mounted_.erase(segment_id);
        if (grace.count() <= 0) {
            auto result = co_await client_.UnmountSegment(segment_id);
            if (!result && result.error() == ErrorCode::SEGMENT_NOT_FOUND) {
                co_return tl::expected<void, ErrorCode>{};
            }
            co_return result;
        }
        auto result = co_await client_.GracefulUnmountSegment(
            segment_id, static_cast<uint64_t>(grace.count()));
        if (!result) {
            if (result.error() == ErrorCode::SEGMENT_NOT_FOUND) {
                co_return tl::expected<void, ErrorCode>{};
            }
            co_return result;
        }
    }
    // The master unmounts it at the end of the grace period; wait for that,
    // then check, as 1.x's OnGracefulUnmountTimer.
    co_await Sleep(grace);
    while (true) {
        auto status = co_await client_.QuerySegmentStatusById(segment_id);
        if ((!status && status.error() == ErrorCode::SEGMENT_NOT_FOUND) ||
            (status && *status == lm::SegmentStatus::UNDEFINED)) {
            co_return tl::expected<void, ErrorCode>{};
        }
        if (std::chrono::steady_clock::now() >= deadline ||
            !co_await Sleep(std::chrono::milliseconds(200))) {
            co_return tl::make_unexpected(ErrorCode::RPC_TIMEOUT);
        }
    }
}

}  // namespace mooncake::v2::real_client
