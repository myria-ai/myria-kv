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

#include "ha/simple_ha/simple_ha_config.h"

#include <cctype>
#include <limits>
#include <optional>

#include "ha/ha_types.h"

namespace mooncake::ha::simple_ha {
namespace {

constexpr uint32_t kMaxFailoverBudgetLeaseTtlMs = 4000;

bool IsDigits(std::string_view value) {
    if (value.empty()) {
        return false;
    }
    for (char c : value) {
        if (c < '0' || c > '9') {
            return false;
        }
    }
    return true;
}

// Accepts "host:port" and "[ipv6]:port". The host part is intentionally kept
// opaque: master RPC addressing already supports host names.
bool IsValidRpcAddress(std::string_view address) {
    if (address.empty()) {
        return false;
    }
    for (unsigned char c : address) {
        if (std::isspace(c)) {
            return false;
        }
    }

    std::string_view host;
    std::string_view port;
    if (address.front() == '[') {
        const auto closing = address.find(']');
        if (closing == std::string_view::npos ||
            closing + 1 >= address.size() ||
            address[closing + 1] != ':') {
            return false;
        }
        host = address.substr(1, closing - 1);
        port = address.substr(closing + 2);
    } else {
        const auto separator = address.rfind(':');
        if (separator == std::string_view::npos) {
            return false;
        }
        host = address.substr(0, separator);
        port = address.substr(separator + 1);
    }

    if (host.empty() || host == "0.0.0.0" || host == "::") {
        return false;
    }
    if (!IsDigits(port) || port.size() > 5) {
        return false;
    }
    uint32_t port_number = 0;
    for (char c : port) {
        port_number = port_number * 10 + static_cast<uint32_t>(c - '0');
    }
    return port_number > 0 && port_number <= 65535;
}

// Host part of a "host:port" or "[ipv6]:port" address, brackets kept.
std::string_view RpcAddressHost(std::string_view address) {
    if (!address.empty() && address.front() == '[') {
        const auto closing = address.find(']');
        return closing == std::string_view::npos
                   ? std::string_view{}
                   : address.substr(0, closing + 1);
    }
    const auto separator = address.rfind(':');
    return separator == std::string_view::npos ? std::string_view{}
                                               : address.substr(0, separator);
}

tl::expected<void, std::string> ValidateRpcAddress(const char* field,
                                                   const std::string& value) {
    if (value.empty()) {
        return tl::make_unexpected(std::string(field) + " must be set");
    }
    if (!IsValidRpcAddress(value)) {
        return tl::make_unexpected(std::string(field) +
                                   " must be a valid host:port address, got '" +
                                   value + "'");
    }
    return {};
}

}  // namespace

std::string SimpleHAConfig::LocalReplicationAddress() const {
    if (!replication_address.empty()) {
        return replication_address;
    }
    return std::string(RpcAddressHost(local_address)) + ":" +
           std::to_string(replication_port);
}

void ApplySimpleHAReplicationDefaults(SimpleHAConfig& config,
                                      uint32_t rpc_port) {
    if (config.replication_port == 0) {
        config.replication_port = rpc_port + 1;
    }
}

SimpleHAModeDecision DecideSimpleHAMode(bool enable_ha,
                                        const SimpleHAConfig& config,
                                        bool oplog_enabled,
                                        bool snapshot_enabled,
                                        const std::string& memory_allocator,
                                        bool etcd_built) {
    SimpleHAModeDecision decision;
    if (!config.enable || !enable_ha) {
        return decision;
    }
    const auto backend_type = ParseHABackendType(config.ha_backend_type);
    if (oplog_enabled) {
        decision.fallback_reason =
            "enable_oplog selects the existing HA's OpLog replication";
    } else if (snapshot_enabled) {
        decision.fallback_reason =
            "enable_snapshot / enable_snapshot_restore select the existing "
            "HA's snapshot backup and restore, which Simple HA does not run";
    } else if (memory_allocator != "offset") {
        decision.fallback_reason =
            "Simple HA needs memory_allocator=offset, got " + memory_allocator;
    } else if (!backend_type.has_value() ||
               *backend_type != HABackendType::ETCD) {
        decision.fallback_reason =
            "Simple HA finds its peer through etcd presence keys, but "
            "ha_backend_type is '" +
            config.ha_backend_type + "'";
    } else if (!etcd_built) {
        decision.fallback_reason =
            "this build has no etcd support (STORE_USE_ETCD)";
    } else {
        decision.use_simple_ha = true;
    }
    return decision;
}

tl::expected<void, std::string> ValidateSimpleHAConfig(
    const SimpleHAConfig& config) {
    if (!config.enable) {
        return {};
    }

    auto local = ValidateRpcAddress("simple_ha_local_address",
                                    config.local_address);
    if (!local) {
        return local;
    }
    if (config.replication_port == 0 || config.replication_port > 65535) {
        return tl::make_unexpected(
            "simple_ha_replication_port must be a port in 1..65535 (it "
            "defaults to rpc_port + 1), got " +
            std::to_string(config.replication_port));
    }
    if (!config.replication_address.empty()) {
        auto replication = ValidateRpcAddress("simple_ha_replication_address",
                                              config.replication_address);
        if (!replication) {
            return replication;
        }
    }
    if (config.LocalReplicationAddress() == config.local_address) {
        return tl::make_unexpected(
            "the replication endpoint and simple_ha_local_address are both " +
            config.local_address +
            "; set simple_ha_replication_port to another port");
    }
    const auto backend_type = ParseHABackendType(config.ha_backend_type);
    if (!backend_type.has_value() || *backend_type != HABackendType::ETCD) {
        return tl::make_unexpected(
            "Simple HA finds its peer through etcd presence keys and needs "
            "ha_backend_type=etcd, got '" +
            config.ha_backend_type + "'");
    }
    if (config.ha_backend_connstring.empty()) {
        return tl::make_unexpected(
            "ha_backend_connstring (or etcd_endpoints) must be set for Simple "
            "HA");
    }
    if (config.cluster_id.empty()) {
        return tl::make_unexpected("cluster_id must be set for Simple HA");
    }
    if (config.wal_slots == 0) {
        return tl::make_unexpected(
            "simple_ha_wal_slots must be greater than 0");
    }
    if (config.pull_interval_ms == 0) {
        return tl::make_unexpected(
            "simple_ha_pull_interval_ms must be greater than 0");
    }
    if (config.pull_max_entries == 0 ||
        config.pull_max_entries > kMaxPullMaxEntries) {
        return tl::make_unexpected(
            "simple_ha_pull_max_entries must be within 1.." +
            std::to_string(kMaxPullMaxEntries));
    }
    if (config.keepalive_interval_ms == 0) {
        return tl::make_unexpected(
            "simple_ha_keepalive_interval_ms must be greater than 0");
    }
    if (config.lease_ttl_ms == 0) {
        return tl::make_unexpected(
            "simple_ha_lease_ttl_ms must be greater than 0");
    }
    if (config.lease_ttl_ms > kMaxFailoverBudgetLeaseTtlMs) {
        return tl::make_unexpected(
            "simple_ha_lease_ttl_ms must be <= 4000 to meet the Simple HA "
            "failover budget; the existing HA's 5s is not sufficient");
    }

    const uint64_t twice_keepalive =
        static_cast<uint64_t>(config.keepalive_interval_ms) * 2;
    if (twice_keepalive >= config.serve_deadline_ms ||
        config.serve_deadline_ms >= config.lease_ttl_ms) {
        return tl::make_unexpected(
            "failover budget requires 2 * simple_ha_keepalive_interval_ms < "
            "simple_ha_serve_deadline_ms < simple_ha_lease_ttl_ms");
    }
    if (config.serve_deadline_ms < 3000 || config.serve_deadline_ms > 3200) {
        return tl::make_unexpected(
            "simple_ha_serve_deadline_ms must be within 3000..3200 to meet "
            "the failover budget");
    }
    if (config.pull_interval_ms >= config.lease_ttl_ms) {
        return tl::make_unexpected(
            "simple_ha_pull_interval_ms must be less than "
            "simple_ha_lease_ttl_ms");
    }
    if (config.checkpoint_session_timeout_ms == 0) {
        return tl::make_unexpected(
            "simple_ha_checkpoint_session_timeout_ms must be greater than 0");
    }
    if (config.checkpoint_shard_worker_num == 0 ||
        config.checkpoint_shard_worker_num > kMaxCheckpointSyncWorkers) {
        return tl::make_unexpected(
            "simple_ha_checkpoint_shard_worker_num must be within 1.." +
            std::to_string(kMaxCheckpointSyncWorkers));
    }
    if (config.checkpoint_segment_worker_num == 0 ||
        config.checkpoint_segment_worker_num > kMaxCheckpointSyncWorkers) {
        return tl::make_unexpected(
            "simple_ha_checkpoint_segment_worker_num must be within 1.." +
            std::to_string(kMaxCheckpointSyncWorkers));
    }
    if (config.probe_timeout_ms == 0) {
        return tl::make_unexpected(
            "simple_ha_probe_timeout_ms must be greater than 0");
    }
    if (config.probe_attempts == 0) {
        return tl::make_unexpected(
            "simple_ha_probe_attempts must be greater than 0");
    }

    if (config.presence_max_wait_ms != 0 &&
        config.presence_max_wait_ms <
            static_cast<uint64_t>(config.probe_timeout_ms) *
                config.probe_attempts) {
        return tl::make_unexpected(
            "simple_ha_presence_max_wait_ms must be 0 (unbounded) or at "
            "least probe_timeout_ms * probe_attempts");
    }

    return {};
}

tl::expected<void, std::string> ValidateSimpleHACompatibility(
    const SimpleHAConfig& config, bool legacy_ha_enabled, bool oplog_enabled,
    const std::string& memory_allocator) {
    if (!config.enable) {
        return {};
    }
    if (legacy_ha_enabled) {
        return tl::make_unexpected(
            "Simple HA replaces the existing HA and cannot run with it");
    }
    if (oplog_enabled) {
        return tl::make_unexpected(
            "enable_simple_ha cannot be combined with enable_oplog");
    }
    if (memory_allocator != "offset") {
        return tl::make_unexpected(
            "enable_simple_ha requires memory_allocator=offset, got " +
            memory_allocator);
    }
    return {};
}

}  // namespace mooncake::ha::simple_ha
