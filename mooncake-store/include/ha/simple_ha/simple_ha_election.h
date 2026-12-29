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

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "ha/leadership/leader_coordinator.h"
#include "ha/simple_ha/simple_ha_config.h"
#include "types.h"

namespace mooncake::ha::simple_ha {

// Another master of the cluster, as its presence key describes it.
struct SimpleHAPeerPresence {
    // Client RPC address: the key name and the leader key value it writes.
    std::string address;
    // Replication endpoint its probe, checkpoint and WAL pull RPCs listen on.
    std::string replication_address;
};

/**
 * Election/presence backend used by the M4 role controller.
 *
 * Production uses SimpleHACoordinatorElectionBackend, built by
 * MakeSimpleHAElectionBackend(); tests can provide a fake backend.
 */
class SimpleHAElectionBackend {
   public:
    virtual ~SimpleHAElectionBackend() = default;

    virtual ErrorCode EnsurePresence() = 0;
    virtual void StopPresence() = 0;
    [[nodiscard]] virtual bool PresenceHealthy() const = 0;
    // How long this process's presence key has existed without a break, as
    // etcd confirms it now; nullopt when it does not exist (for instance it
    // expired during an etcd outage) or etcd cannot confirm it. The role
    // controller campaigns only once it covers one presence TTL.
    [[nodiscard]] virtual std::optional<std::chrono::milliseconds>
    PresenceRegisteredFor() const = 0;
    // The other masters with a presence key, sorted by address; empty when
    // none is alive. An error means presence could not be read (the caller
    // must not treat it as absent).
    [[nodiscard]] virtual tl::expected<std::vector<SimpleHAPeerPresence>,
                                       ErrorCode>
    ListPeers() const = 0;

    // Returns true when the leader key was acquired, false when another node
    // holds it, or an error for backend failures.
    virtual tl::expected<bool, ErrorCode> TryAcquireLeadership(
        const std::string& local_address) = 0;
    virtual void ReleaseLeadership() = 0;
    [[nodiscard]] virtual bool LeaderLeaseHealthy() const = 0;
    [[nodiscard]] virtual std::chrono::steady_clock::time_point ServeUntil()
        const = 0;

    // Empty when no leader key exists / the read failed.
    virtual std::optional<std::string> ReadLeaderAddress() const = 0;
    // The leader key with its view version, for the admin plane. Backends
    // that only know the address report version 0.
    virtual std::optional<MasterView> ReadLeaderView() const {
        auto address = ReadLeaderAddress();
        if (!address.has_value()) {
            return std::nullopt;
        }
        return MasterView{*address, 0};
    }
    // Waits until the leader key's view version differs from `known` (or the
    // key appeared or disappeared) or `timeout` passed. Returns false when
    // the backend cannot wait, so the caller sleeps instead.
    virtual bool WaitForLeaderChange(const std::optional<MasterView>& known,
                                     std::chrono::milliseconds timeout) {
        (void)known;
        (void)timeout;
        return false;
    }
};

/**
 * Per-process presence key on etcd: `/simple_ha/<cluster>/presence/<addr>`
 * holding the replication endpoint, under its own lease (TTL
 * `SimpleHAConfig::presence_ttl_ms()`). The masters find each other through
 * these keys: a promoting master probes the peer at the endpoint, and a
 * standby syncs from the leader's.
 *
 * The key must stay registered while the process is alive, otherwise a
 * promoting peer finds no peer and fails open without probing. Any etcd user in
 * the process can reset the shared store client, which cancels every
 * keepalive in the process (the existing HA's etcd coordinator does so on
 * errors), so the keepalive loop resumes the same lease while etcd still has
 * it and registers a new lease otherwise.
 */
class SimpleHAEtcdPresence {
   public:
    SimpleHAEtcdPresence(std::string etcd_endpoints, std::string cluster_id,
                         std::string local_address,
                         std::string replication_address, uint32_t ttl_ms);
    ~SimpleHAEtcdPresence();

    SimpleHAEtcdPresence(const SimpleHAEtcdPresence&) = delete;
    SimpleHAEtcdPresence& operator=(const SimpleHAEtcdPresence&) = delete;

    ErrorCode Start();
    void Stop();
    [[nodiscard]] bool Healthy() const { return registered_.load(); }
    // Time since the current key was created, while its lease is alive
    // (asked from etcd: the keepalive loop notices an expiry only once etcd
    // answers again); nullopt otherwise. A key kept through a store client
    // reset keeps its creation time.
    [[nodiscard]] std::optional<std::chrono::milliseconds> RegisteredFor()
        const;
    [[nodiscard]] tl::expected<std::vector<SimpleHAPeerPresence>, ErrorCode>
    ListPeers() const;

    static std::string MakeKey(const std::string& cluster_id,
                               const std::string& address);
    // The peer described by a presence key of the cluster: `key` minus the
    // prefix is its address, `value` its replication endpoint. A master of
    // the first Simple HA release stores its address as the value; its
    // replication endpoint is then the address with the port + 1, the
    // default of that release.
    static std::optional<SimpleHAPeerPresence> ParsePresence(
        const std::string& cluster_id, const std::string& key,
        const std::string& value);
    static int LeaseTtlSeconds(uint32_t ttl_ms);

   private:
    // Grants a lease and creates the key, retrying while a previous lease of
    // the same address still holds the key, until `deadline` or Stop().
    ErrorCode Register(std::chrono::steady_clock::time_point deadline);
    void KeepAliveLoop();
    // Waits up to `duration`; returns false once Stop() was requested.
    bool WaitUnlessStopped(std::chrono::milliseconds duration);

    const std::string etcd_endpoints_;
    const std::string cluster_id_;
    const std::string key_;
    const std::string local_address_;
    const std::string replication_address_;
    const int ttl_seconds_;

    mutable std::mutex mutex_;
    std::condition_variable cv_;
    std::atomic<bool> running_{false};
    std::atomic<bool> registered_{false};
    std::atomic<bool> loop_exited_{true};
    EtcdLeaseId lease_id_{0};  // guarded by mutex_
    // When the key of lease_id_ was created; guarded by mutex_.
    std::chrono::steady_clock::time_point registered_since_{};
    std::thread thread_;
};

/**
 * Adapter that runs the Simple HA election on the existing HA's
 * `ha::LeaderCoordinator` (etcd / redis / k8s), so the leader key is the
 * master_view key HA-aware clients already follow.
 *
 * Serve deadline (invariant 09): a background thread renews the lease once
 * every min(K, 250ms) (`RenewLeaseOnce`), which reports how long the lease
 * stays valid from before the call, and sets
 *   serve_until = query_start + remaining - (lease_ttl - D),
 * i.e. the last confirmed renewal + D, where query_start is taken before the
 * renewal is sent. A backend's lease cannot expire before query_start +
 * remaining, so serve_until stays lease_ttl - D ahead of the expiry. A failed
 * renewal does not refresh serve_until, so the node stops serving at most D
 * after the last renewal it could confirm. Backends without a one-shot
 * renewal report the remaining lease (`GetLeaseRemaining`) instead.
 *
 * Presence keys exist only on etcd: without them ListPeers() reports an
 * error, which the role controller treats as "maybe alive" and bounds with
 * simple_ha_presence_max_wait_ms.
 */
class SimpleHACoordinatorElectionBackend final
    : public SimpleHAElectionBackend {
   public:
    using Clock = std::chrono::steady_clock;

    SimpleHACoordinatorElectionBackend(
        const SimpleHAConfig& config,
        std::unique_ptr<LeaderCoordinator> coordinator,
        std::unique_ptr<SimpleHAEtcdPresence> presence);
    ~SimpleHACoordinatorElectionBackend() override;

    SimpleHACoordinatorElectionBackend(
        const SimpleHACoordinatorElectionBackend&) = delete;
    SimpleHACoordinatorElectionBackend& operator=(
        const SimpleHACoordinatorElectionBackend&) = delete;

    ErrorCode EnsurePresence() override;
    void StopPresence() override;
    [[nodiscard]] bool PresenceHealthy() const override;
    // The maximum without a presence key: there is nothing to wait for.
    [[nodiscard]] std::optional<std::chrono::milliseconds>
    PresenceRegisteredFor() const override;
    [[nodiscard]] tl::expected<std::vector<SimpleHAPeerPresence>, ErrorCode>
    ListPeers() const override;

    tl::expected<bool, ErrorCode> TryAcquireLeadership(
        const std::string& local_address) override;
    void ReleaseLeadership() override;
    [[nodiscard]] bool LeaderLeaseHealthy() const override;
    [[nodiscard]] Clock::time_point ServeUntil() const override;
    [[nodiscard]] std::optional<std::string> ReadLeaderAddress() const override;
    [[nodiscard]] std::optional<MasterView> ReadLeaderView() const override;
    bool WaitForLeaderChange(const std::optional<MasterView>& known,
                             std::chrono::milliseconds timeout) override;

   private:
    void DeadlineLoop(LeadershipSession session);
    // Serve window granted by a lease with `remaining` validity left.
    std::chrono::milliseconds ServeWindow(
        std::chrono::milliseconds lease_ttl,
        std::chrono::milliseconds remaining) const;
    void OnLeadershipLost(LeadershipLossReason reason);
    void SetServeUntil(Clock::time_point deadline);
    // Sets serve_until to the deadline of the latest successful lease query,
    // unless leadership was lost.
    void UpdateServeUntil(Clock::time_point deadline);

    const std::chrono::milliseconds serve_deadline_;
    const std::chrono::milliseconds refresh_interval_;

    // Touched by the coordinator's loss callback, so these must outlive
    // coordinator_ (declared, and therefore destroyed, after it is gone).
    std::atomic<bool> leader_active_{false};
    std::atomic<bool> leader_lost_{false};
    mutable std::mutex deadline_mutex_;
    std::condition_variable deadline_cv_;
    Clock::time_point serve_until_{};

    // Serializes calls into the coordinator; never held by its callbacks.
    mutable std::mutex coordinator_mutex_;
    std::unique_ptr<LeaderCoordinator> coordinator_;
    std::unique_ptr<SimpleHAEtcdPresence> presence_;

    // Serializes acquire / release.
    std::mutex leader_mutex_;
    std::optional<LeadershipSession> session_;
    std::unique_ptr<LeadershipMonitorHandle> monitor_;
    std::thread deadline_thread_;
};

/**
 * Builds the production election backend from the HA backend settings:
 * `ha::CreateLeaderCoordinator` with the Simple HA lease TTL, plus the etcd
 * presence key when the backend is etcd.
 */
tl::expected<std::shared_ptr<SimpleHAElectionBackend>, ErrorCode>
MakeSimpleHAElectionBackend(const SimpleHAConfig& config);

}  // namespace mooncake::ha::simple_ha
