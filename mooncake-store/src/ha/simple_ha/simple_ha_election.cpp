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

#include "ha/simple_ha/simple_ha_election.h"

#include <glog/logging.h>

#include <algorithm>
#include <charconv>
#include <string_view>
#include <utility>

#include "etcd_helper.h"
#include "ha/kv/etcd_ha_kv_backend.h"
#include "ha/leadership/leader_coordinator_factory.h"

namespace mooncake::ha::simple_ha {
namespace {

constexpr const char* kSimpleHAKeyPrefix = "/simple_ha/";

// Upper bound of the serve-deadline refresh interval. Each refresh renews the
// lease and moves serve_until to just under D past it, so a refresh interval
// well below D keeps the window close to D at all times.
constexpr auto kMaxLeaseRefreshInterval = std::chrono::milliseconds(250);

// How long one refresh waits for etcd to confirm the renewal. While etcd
// elects a new leader, a renewal sent to a follower is held until the new
// leader answers it, and the answer still counts from when it was sent, so
// the wait must not be too short. It is also not too long, so a renewal stuck
// on a dead connection gives way to a new one, and so it bounds how long
// ReleaseLeadership waits for the refresh thread.
constexpr auto kLeaseRenewTimeout = std::chrono::milliseconds(1000);

// How long presence registration waits for a previous lease of the same
// address (e.g. a restarted process) to release the key.
constexpr auto kPresenceRegisterWait = std::chrono::seconds(5);
constexpr auto kPresenceRetryInterval = std::chrono::milliseconds(200);
constexpr auto kPresenceResumeDelay = std::chrono::milliseconds(100);
constexpr auto kPresenceStopPoll = std::chrono::milliseconds(500);
constexpr int kKeepAliveReadyTimeoutMs = 1000;

}  // namespace

// -- SimpleHAEtcdPresence ---------------------------------------------------

SimpleHAEtcdPresence::SimpleHAEtcdPresence(std::string etcd_endpoints,
                                           std::string cluster_id,
                                           std::string local_address,
                                           std::string replication_address,
                                           uint32_t ttl_ms)
    : etcd_endpoints_(std::move(etcd_endpoints)),
      cluster_id_(std::move(cluster_id)),
      key_(MakeKey(cluster_id_, local_address)),
      local_address_(std::move(local_address)),
      replication_address_(std::move(replication_address)),
      ttl_seconds_(LeaseTtlSeconds(ttl_ms)) {}

SimpleHAEtcdPresence::~SimpleHAEtcdPresence() { Stop(); }

std::string SimpleHAEtcdPresence::MakeKey(const std::string& cluster_id,
                                          const std::string& address) {
    return std::string(kSimpleHAKeyPrefix) + cluster_id + "/presence/" +
           address;
}

std::optional<SimpleHAPeerPresence> SimpleHAEtcdPresence::ParsePresence(
    const std::string& cluster_id, const std::string& key,
    const std::string& value) {
    const std::string prefix = MakeKey(cluster_id, "");
    if (key.size() <= prefix.size() ||
        key.compare(0, prefix.size(), prefix) != 0) {
        return std::nullopt;
    }
    SimpleHAPeerPresence peer;
    peer.address = key.substr(prefix.size());
    if (value != peer.address) {
        peer.replication_address = value;
        return peer;
    }
    const auto colon = peer.address.rfind(':');
    if (colon == std::string::npos) {
        return std::nullopt;
    }
    const std::string_view digits =
        std::string_view(peer.address).substr(colon + 1);
    uint32_t port = 0;
    const auto [end, error] =
        std::from_chars(digits.data(), digits.data() + digits.size(), port);
    if (error != std::errc() || end != digits.data() + digits.size() ||
        port == 0 || port >= 65535) {
        return std::nullopt;
    }
    peer.replication_address =
        peer.address.substr(0, colon + 1) + std::to_string(port + 1);
    return peer;
}

int SimpleHAEtcdPresence::LeaseTtlSeconds(uint32_t ttl_ms) {
    return static_cast<int>(std::max<uint32_t>((ttl_ms + 999) / 1000, 1));
}

bool SimpleHAEtcdPresence::WaitUnlessStopped(
    std::chrono::milliseconds duration) {
    std::unique_lock<std::mutex> lock(mutex_);
    cv_.wait_for(lock, duration, [this] { return !running_.load(); });
    return running_.load();
}

ErrorCode SimpleHAEtcdPresence::Start() {
    if (running_.load()) {
        return ErrorCode::OK;
    }
    ErrorCode err = EtcdHelper::ConnectToEtcdStoreClient(etcd_endpoints_);
    if (err != ErrorCode::OK) {
        return err;
    }
    running_.store(true);
    err = Register(std::chrono::steady_clock::now() + kPresenceRegisterWait);
    if (err != ErrorCode::OK) {
        running_.store(false);
        return err;
    }
    EtcdLeaseId lease_id = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        lease_id = lease_id_;
    }
    loop_exited_.store(false);
    thread_ = std::thread([this] { KeepAliveLoop(); });
    EtcdHelper::WaitKeepAliveReady(lease_id, kKeepAliveReadyTimeoutMs);
    LOG(INFO) << "simple_ha: presence key registered: key=" << key_
              << ", lease=" << lease_id;
    return ErrorCode::OK;
}

ErrorCode SimpleHAEtcdPresence::Register(
    std::chrono::steady_clock::time_point deadline) {
    EtcdLeaseId lease_id = 0;
    while (true) {
        // A fresh lease per attempt: the key of a previous process on this
        // address (restarted after a crash) lives until its lease expires, as
        // long as the TTL of a lease granted here, which is not kept alive
        // while waiting and would expire first.
        ErrorCode err = EtcdHelper::GrantLease(ttl_seconds_, lease_id);
        if (err != ErrorCode::OK) {
            return err;
        }
        EtcdRevisionId revision = 0;
        err = EtcdHelper::CreateWithLease(
            key_.c_str(), key_.size(), replication_address_.c_str(),
            replication_address_.size(), lease_id, revision);
        if (err == ErrorCode::OK) {
            break;
        }
        EtcdHelper::RevokeLease(lease_id);
        if (err == ErrorCode::ETCD_TRANSACTION_FAIL &&
            std::chrono::steady_clock::now() < deadline &&
            WaitUnlessStopped(kPresenceRetryInterval)) {
            continue;
        }
        return err;
    }
    {
        std::lock_guard<std::mutex> lock(mutex_);
        lease_id_ = lease_id;
        registered_since_ = std::chrono::steady_clock::now();
    }
    registered_.store(true);
    return ErrorCode::OK;
}

std::optional<std::chrono::milliseconds> SimpleHAEtcdPresence::RegisteredFor()
    const {
    EtcdLeaseId lease_id = 0;
    std::chrono::steady_clock::time_point since;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        lease_id = lease_id_;
        since = registered_since_;
    }
    if (lease_id == 0 || !registered_.load()) {
        return std::nullopt;
    }
    int64_t ttl_seconds = -1;
    if (EtcdHelper::GetLeaseTTL(lease_id, ttl_seconds) != ErrorCode::OK ||
        ttl_seconds <= 0) {
        return std::nullopt;
    }
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - since);
}

void SimpleHAEtcdPresence::KeepAliveLoop() {
    while (running_.load()) {
        EtcdLeaseId lease_id = 0;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            lease_id = lease_id_;
        }
        if (lease_id == 0) {
            // The previous lease expired; its key went with it.
            const ErrorCode err = Register(std::chrono::steady_clock::now() +
                                           kPresenceRegisterWait);
            if (err == ErrorCode::OK) {
                LOG(WARNING)
                    << "simple_ha: presence key re-registered: key=" << key_;
            } else if (running_.load()) {
                LOG(ERROR) << "simple_ha: failed to re-register presence key="
                           << key_ << ", err=" << toString(err);
                WaitUnlessStopped(kPresenceRetryInterval);
            }
            continue;
        }

        const ErrorCode err = EtcdHelper::KeepAlive(lease_id);
        if (!running_.load()) {
            break;
        }
        LOG(WARNING) << "simple_ha: presence keepalive ended, lease="
                     << lease_id << ", err=" << toString(err) << "; resuming";
        // A store client reset cancels every keepalive in the process but
        // leaves the lease on the server: resume it while etcd still has it.
        int64_t ttl_seconds = -1;
        if (EtcdHelper::GetLeaseTTL(lease_id, ttl_seconds) == ErrorCode::OK &&
            ttl_seconds <= 0) {
            registered_.store(false);
            std::lock_guard<std::mutex> lock(mutex_);
            lease_id_ = 0;
        }
        WaitUnlessStopped(kPresenceResumeDelay);
    }
    loop_exited_.store(true);
    cv_.notify_all();
}

void SimpleHAEtcdPresence::Stop() {
    if (!running_.exchange(false)) {
        if (thread_.joinable()) {
            thread_.join();
        }
        return;
    }
    cv_.notify_all();
    // The loop may be about to restart a keepalive; cancel until it exits.
    while (!loop_exited_.load()) {
        EtcdLeaseId lease_id = 0;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            lease_id = lease_id_;
        }
        if (lease_id != 0) {
            EtcdHelper::CancelKeepAlive(lease_id);
        }
        std::unique_lock<std::mutex> lock(mutex_);
        cv_.wait_for(lock, kPresenceStopPoll,
                     [this] { return loop_exited_.load(); });
    }
    if (thread_.joinable()) {
        thread_.join();
    }
    EtcdLeaseId lease_id = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        lease_id = lease_id_;
        lease_id_ = 0;
    }
    registered_.store(false);
    if (lease_id != 0) {
        // Drops the key now instead of after the TTL.
        EtcdHelper::RevokeLease(lease_id);
    }
}

tl::expected<std::vector<SimpleHAPeerPresence>, ErrorCode>
SimpleHAEtcdPresence::ListPeers() const {
    const std::string prefix = MakeKey(cluster_id_, "");
    // Every key with the prefix sorts before the prefix with its last
    // character, '/', incremented.
    std::string end = prefix;
    end.back() = static_cast<char>(end.back() + 1);
    std::vector<KvPair> kvs;
    const ErrorCode err = EtcdHaKvBackend().Range(prefix, end, 0, kvs);
    if (err != ErrorCode::OK) {
        LOG(WARNING) << "simple_ha: failed to list the presence keys under "
                     << prefix << ", err=" << toString(err);
        return tl::make_unexpected(err);
    }
    std::vector<SimpleHAPeerPresence> peers;
    for (const auto& kv : kvs) {
        auto peer = ParsePresence(cluster_id_, kv.key, kv.value);
        if (!peer.has_value()) {
            LOG(WARNING) << "simple_ha: ignoring presence key=" << kv.key
                         << " with value=" << kv.value;
            continue;
        }
        if (peer->address != local_address_) {
            peers.push_back(std::move(*peer));
        }
    }
    return peers;
}

// -- SimpleHACoordinatorElectionBackend -------------------------------------

SimpleHACoordinatorElectionBackend::SimpleHACoordinatorElectionBackend(
    const SimpleHAConfig& config,
    std::unique_ptr<LeaderCoordinator> coordinator,
    std::unique_ptr<SimpleHAEtcdPresence> presence)
    : serve_deadline_(std::chrono::milliseconds(
          std::max<uint32_t>(config.serve_deadline_ms, 1))),
      refresh_interval_(std::min<std::chrono::milliseconds>(
          std::chrono::milliseconds(
              std::max<uint32_t>(config.keepalive_interval_ms, 1)),
          kMaxLeaseRefreshInterval)),
      coordinator_(std::move(coordinator)),
      presence_(std::move(presence)) {}

SimpleHACoordinatorElectionBackend::~SimpleHACoordinatorElectionBackend() {
    ReleaseLeadership();
    StopPresence();
}

ErrorCode SimpleHACoordinatorElectionBackend::EnsurePresence() {
    return presence_ != nullptr ? presence_->Start() : ErrorCode::OK;
}

void SimpleHACoordinatorElectionBackend::StopPresence() {
    if (presence_ != nullptr) {
        presence_->Stop();
    }
}

bool SimpleHACoordinatorElectionBackend::PresenceHealthy() const {
    return presence_ != nullptr && presence_->Healthy();
}

std::optional<std::chrono::milliseconds>
SimpleHACoordinatorElectionBackend::PresenceRegisteredFor() const {
    if (presence_ == nullptr) {
        return std::chrono::milliseconds::max();
    }
    return presence_->RegisteredFor();
}

tl::expected<std::vector<SimpleHAPeerPresence>, ErrorCode>
SimpleHACoordinatorElectionBackend::ListPeers() const {
    if (presence_ == nullptr) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return presence_->ListPeers();
}

std::chrono::milliseconds SimpleHACoordinatorElectionBackend::ServeWindow(
    std::chrono::milliseconds lease_ttl,
    std::chrono::milliseconds remaining) const {
    // remaining = lease_ttl - (time since the last renewal), so what is left
    // of D since that renewal is remaining - (lease_ttl - D).
    const auto margin = lease_ttl > serve_deadline_
                            ? lease_ttl - serve_deadline_
                            : std::chrono::milliseconds::zero();
    return std::clamp(remaining - margin, std::chrono::milliseconds::zero(),
                      serve_deadline_);
}

void SimpleHACoordinatorElectionBackend::SetServeUntil(
    Clock::time_point deadline) {
    std::lock_guard<std::mutex> lock(deadline_mutex_);
    serve_until_ = deadline;
}

void SimpleHACoordinatorElectionBackend::UpdateServeUntil(
    Clock::time_point deadline) {
    std::lock_guard<std::mutex> lock(deadline_mutex_);
    if (leader_lost_.load()) {
        return;
    }
    // Always the latest answer: a backend that reports less remaining lease
    // must shorten the window, not be overridden by an older, later deadline.
    serve_until_ = deadline;
}

void SimpleHACoordinatorElectionBackend::OnLeadershipLost(
    LeadershipLossReason reason) {
    leader_lost_.store(true);
    SetServeUntil(Clock::now());
    LOG(WARNING) << "simple_ha: leadership lost, reason="
                 << LeadershipLossReasonToString(reason);
}

tl::expected<bool, ErrorCode>
SimpleHACoordinatorElectionBackend::TryAcquireLeadership(
    const std::string& local_address) {
    std::lock_guard<std::mutex> lock(leader_mutex_);
    if (leader_active_.load()) {
        return true;
    }

    std::unique_lock<std::mutex> coordinator_lock(coordinator_mutex_);
    auto acquire = coordinator_->TryAcquireLeadership(local_address);
    if (!acquire) {
        return tl::make_unexpected(acquire.error());
    }
    if (acquire->status != AcquireLeadershipStatus::ACQUIRED ||
        !acquire->session.has_value()) {
        return false;
    }
    const LeadershipSession session = std::move(*acquire->session);
    auto give_up = [&](tl::expected<bool, ErrorCode> result) {
        const ErrorCode err = coordinator_->ReleaseLeadership(session);
        if (err != ErrorCode::OK) {
            LOG(WARNING) << "simple_ha: failed to release leadership after a "
                            "failed acquisition: "
                         << toString(err);
        }
        return result;
    };

    // Start background renewal and loss monitoring. A loss reported from here
    // on must stick, so the flags are reset first.
    leader_lost_.store(false);
    SetServeUntil(Clock::now());
    auto renewed = coordinator_->RenewLeadership(session);
    if (!renewed) {
        return give_up(tl::make_unexpected(renewed.error()));
    }
    if (!*renewed) {
        return give_up(false);
    }
    auto monitor = coordinator_->StartLeadershipMonitor(
        session,
        [this](LeadershipLossReason reason) { OnLeadershipLost(reason); });
    if (!monitor) {
        return give_up(tl::make_unexpected(monitor.error()));
    }
    // The serve deadline is derived from the lease a renewal grants, so the
    // backend has to report it.
    const auto query_start = Clock::now();
    auto remaining = coordinator_->RenewLeaseOnce(session, kLeaseRenewTimeout);
    if (!remaining) {
        LOG(ERROR) << "simple_ha: cannot renew the leader lease, which the "
                      "serve deadline is derived from: "
                   << toString(remaining.error());
        (*monitor)->Stop();
        return give_up(tl::make_unexpected(remaining.error()));
    }
    coordinator_lock.unlock();

    monitor_ = std::move(*monitor);
    session_ = session;
    UpdateServeUntil(query_start + ServeWindow(session.lease_ttl, *remaining));
    leader_active_.store(true);
    deadline_thread_ = std::thread([this, session] { DeadlineLoop(session); });
    LOG(INFO) << "simple_ha: leadership acquired, leader=" << local_address
              << ", view_version=" << session.view.view_version
              << ", lease_ttl_ms=" << session.lease_ttl.count();
    return true;
}

void SimpleHACoordinatorElectionBackend::DeadlineLoop(
    LeadershipSession session) {
    while (true) {
        {
            std::unique_lock<std::mutex> lock(deadline_mutex_);
            deadline_cv_.wait_for(lock, refresh_interval_,
                                  [this] { return !leader_active_.load(); });
            if (!leader_active_.load()) {
                return;
            }
        }
        // Taken before the renewal is sent: the server resets the lease
        // expiry when it receives it, which cannot be earlier.
        const auto query_start = Clock::now();
        tl::expected<std::chrono::milliseconds, ErrorCode> remaining;
        {
            std::lock_guard<std::mutex> lock(coordinator_mutex_);
            remaining =
                coordinator_->RenewLeaseOnce(session, kLeaseRenewTimeout);
        }
        if (!remaining) {
            // Not refreshed: the serve deadline runs out on its own.
            LOG_EVERY_N(WARNING, 20)
                << "simple_ha: failed to renew the leader lease: "
                << toString(remaining.error());
            continue;
        }
        if (*remaining <= std::chrono::milliseconds::zero()) {
            if (!leader_lost_.exchange(true)) {
                LOG(WARNING) << "simple_ha: leader lease expired";
            }
            SetServeUntil(Clock::now());
            continue;
        }
        UpdateServeUntil(query_start +
                         ServeWindow(session.lease_ttl, *remaining));
    }
}

void SimpleHACoordinatorElectionBackend::ReleaseLeadership() {
    std::lock_guard<std::mutex> lock(leader_mutex_);
    {
        // Cleared under the mutex the deadline thread waits on, so its wakeup
        // cannot be missed between the predicate check and the wait.
        std::lock_guard<std::mutex> deadline_lock(deadline_mutex_);
        if (!leader_active_.exchange(false)) {
            return;
        }
        serve_until_ = Clock::now();
    }
    deadline_cv_.notify_all();
    if (deadline_thread_.joinable()) {
        deadline_thread_.join();
    }

    std::lock_guard<std::mutex> coordinator_lock(coordinator_mutex_);
    if (monitor_ != nullptr) {
        monitor_->Stop();
        monitor_.reset();
    }
    if (!session_.has_value()) {
        return;
    }
    const ErrorCode err = coordinator_->ReleaseLeadership(*session_);
    if (err == ErrorCode::OK) {
        LOG(INFO) << "simple_ha: leadership released, view_version="
                  << session_->view.view_version;
    } else {
        LOG(WARNING) << "simple_ha: failed to release leadership ("
                     << toString(err) << "); the lease expires within "
                     << session_->lease_ttl.count() << "ms";
    }
    session_.reset();
}

bool SimpleHACoordinatorElectionBackend::LeaderLeaseHealthy() const {
    return leader_active_.load() && !leader_lost_.load() &&
           Clock::now() < ServeUntil();
}

SimpleHACoordinatorElectionBackend::Clock::time_point
SimpleHACoordinatorElectionBackend::ServeUntil() const {
    std::lock_guard<std::mutex> lock(deadline_mutex_);
    return serve_until_;
}

std::optional<std::string>
SimpleHACoordinatorElectionBackend::ReadLeaderAddress() const {
    auto view = ReadLeaderView();
    if (!view.has_value()) {
        return std::nullopt;
    }
    return view->leader_address;
}

bool SimpleHACoordinatorElectionBackend::WaitForLeaderChange(
    const std::optional<MasterView>& known, std::chrono::milliseconds timeout) {
    std::optional<ViewVersionId> known_version;
    if (known.has_value()) {
        known_version = known->view_version;
    }
    // The existing HA's view wait: an etcd watch on the leader key; the redis
    // and k8s coordinators poll it every 200ms. Only the role controller
    // thread waits, which the etcd coordinator's one-waiter-per-key watch
    // requires.
    std::lock_guard<std::mutex> lock(coordinator_mutex_);
    return coordinator_->WaitForViewChange(known_version, timeout).has_value();
}

std::optional<MasterView> SimpleHACoordinatorElectionBackend::ReadLeaderView()
    const {
    std::lock_guard<std::mutex> lock(coordinator_mutex_);
    auto view = coordinator_->ReadCurrentView();
    if (!view || !view->has_value()) {
        return std::nullopt;
    }
    return **view;
}

tl::expected<std::shared_ptr<SimpleHAElectionBackend>, ErrorCode>
MakeSimpleHAElectionBackend(const SimpleHAConfig& config) {
    const auto type = ParseHABackendType(config.ha_backend_type);
    if (!type.has_value()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const ErrorCode availability = ValidateHABackendAvailability(*type);
    if (availability != ErrorCode::OK) {
        LOG(ERROR) << "simple_ha: ha_backend_type " << config.ha_backend_type
                   << " is not available in this build";
        return tl::make_unexpected(availability);
    }
    const HABackendSpec spec{
        .type = *type,
        .connstring = config.ha_backend_connstring,
        .cluster_namespace = config.cluster_id,
        .lease_ttl = std::chrono::milliseconds(config.lease_ttl_ms),
    };
    auto coordinator = CreateLeaderCoordinator(spec);
    if (!coordinator) {
        return tl::make_unexpected(coordinator.error());
    }
    std::unique_ptr<SimpleHAEtcdPresence> presence;
    if (*type == HABackendType::ETCD) {
        presence = std::make_unique<SimpleHAEtcdPresence>(
            spec.connstring, config.cluster_id, config.local_address,
            config.LocalReplicationAddress(), config.presence_ttl_ms());
    }
    return std::shared_ptr<SimpleHAElectionBackend>(
        std::make_shared<SimpleHACoordinatorElectionBackend>(
            config, std::move(coordinator.value()), std::move(presence)));
}

}  // namespace mooncake::ha::simple_ha
