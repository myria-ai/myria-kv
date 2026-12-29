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

#include <gtest/gtest.h>

namespace mooncake::ha::simple_ha {
namespace {

SimpleHAConfig ValidConfig() {
    SimpleHAConfig config;
    config.enable = true;
    config.local_address = "10.0.0.1:50051";
    config.replication_port = 50061;
    config.ha_backend_connstring = "http://127.0.0.1:2379";
    config.cluster_id = "simple-ha-test";
    return config;
}

// No peer is configured and the defaults meet the failover budget, so a
// master needs only the HA backend settings it already has.
TEST(SimpleHAConfigTest, DefaultsNeedNoPeerSettings) {
    SimpleHAConfig config;
    config.enable = true;
    config.local_address = "10.0.0.1:50051";
    config.ha_backend_connstring = "http://127.0.0.1:2379";
    config.cluster_id = "simple-ha-test";
    EXPECT_EQ(config.lease_ttl_ms, 4000u);
    EXPECT_EQ(config.presence_max_wait_ms, 5000u);
    ApplySimpleHAReplicationDefaults(config, 50051);
    EXPECT_EQ(config.replication_port, 50052u);
    EXPECT_EQ(config.LocalReplicationAddress(), "10.0.0.1:50052");
    EXPECT_TRUE(ValidateSimpleHAConfig(config).has_value());
}

TEST(SimpleHAConfigTest, RejectsOutOfRangeReplicationPort) {
    auto config = ValidConfig();
    config.replication_port = 0;
    EXPECT_FALSE(ValidateSimpleHAConfig(config).has_value());
    config.replication_port = 65536;
    EXPECT_FALSE(ValidateSimpleHAConfig(config).has_value());

    // The default of the highest RPC port is out of range too.
    config = ValidConfig();
    config.replication_port = 0;
    ApplySimpleHAReplicationDefaults(config, 65535);
    EXPECT_FALSE(ValidateSimpleHAConfig(config).has_value());
}

// The node publishes the host of its client RPC address with the
// replication port, or an explicit replication address (NAT, a proxy).
TEST(SimpleHAConfigTest, PublishesItsReplicationAddress) {
    auto config = ValidConfig();
    ApplySimpleHAReplicationDefaults(config, 50051);
    EXPECT_EQ(config.replication_port, 50061u);
    EXPECT_EQ(config.LocalReplicationAddress(), "10.0.0.1:50061");

    config.local_address = "[fd00::1]:50051";
    EXPECT_EQ(config.LocalReplicationAddress(), "[fd00::1]:50061");
    EXPECT_TRUE(ValidateSimpleHAConfig(config).has_value());

    config.replication_address = "10.0.1.1:60000";
    EXPECT_EQ(config.LocalReplicationAddress(), "10.0.1.1:60000");
    EXPECT_TRUE(ValidateSimpleHAConfig(config).has_value());

    config.replication_address = "not-an-address";
    EXPECT_FALSE(ValidateSimpleHAConfig(config).has_value());
}

TEST(SimpleHAConfigTest, RejectsReplicationOnTheClientRpcAddress) {
    auto config = ValidConfig();
    config.replication_port = 50051;
    EXPECT_FALSE(ValidateSimpleHAConfig(config).has_value());

    config = ValidConfig();
    config.replication_address = config.local_address;
    EXPECT_FALSE(ValidateSimpleHAConfig(config).has_value());
}

TEST(SimpleHAConfigTest, DisabledConfigSkipsValidation) {
    SimpleHAConfig config;
    config.lease_ttl_ms = 60000;
    config.wal_slots = 0;
    EXPECT_TRUE(ValidateSimpleHAConfig(config).has_value());
}

TEST(SimpleHAConfigTest, ValidConfigPasses) {
    EXPECT_TRUE(ValidateSimpleHAConfig(ValidConfig()).has_value());
}

TEST(SimpleHAConfigTest, InvalidShardWorkerCountReportsConfigName) {
    auto config = ValidConfig();
    config.checkpoint_shard_worker_num = 0;
    auto result = ValidateSimpleHAConfig(config);
    ASSERT_FALSE(result.has_value());
    EXPECT_NE(result.error().find("simple_ha_checkpoint_shard_worker_num"),
              std::string::npos);
}

TEST(SimpleHAConfigTest, CheckpointSegmentWorkerBounds) {
    auto config = ValidConfig();
    for (uint32_t count : {1u, kMaxCheckpointSyncWorkers}) {
        config.checkpoint_segment_worker_num = count;
        EXPECT_TRUE(ValidateSimpleHAConfig(config).has_value());
    }
    for (uint32_t count : {0u, kMaxCheckpointSyncWorkers + 1}) {
        config.checkpoint_segment_worker_num = count;
        auto result = ValidateSimpleHAConfig(config);
        ASSERT_FALSE(result.has_value());
        EXPECT_NE(
            result.error().find("simple_ha_checkpoint_segment_worker_num"),
            std::string::npos);
    }
}

TEST(SimpleHAConfigTest, RequiresLocalAddress) {
    auto config = ValidConfig();
    config.local_address.clear();
    EXPECT_FALSE(ValidateSimpleHAConfig(config).has_value());
}

TEST(SimpleHAConfigTest, RejectsInvalidAddresses) {
    for (const char* invalid : {"host", "host:", ":50051", "host:0",
                                "host:65536", "host:abc", "host :50051",
                                "0.0.0.0:50051", "[::]:50051"}) {
        auto config = ValidConfig();
        config.local_address = invalid;
        EXPECT_FALSE(ValidateSimpleHAConfig(config).has_value())
            << "expected invalid address: " << invalid;
    }
}

TEST(SimpleHAConfigTest, AcceptsIpv6Address) {
    auto config = ValidConfig();
    config.local_address = "[::1]:50051";
    EXPECT_TRUE(ValidateSimpleHAConfig(config).has_value());
}

// The masters find each other through presence keys, which only etcd has.
TEST(SimpleHAConfigTest, RequiresEtcdBackendWithConnstring) {
    for (const char* backend : {"redis", "k8s", "zookeeper"}) {
        auto config = ValidConfig();
        config.ha_backend_type = backend;
        EXPECT_FALSE(ValidateSimpleHAConfig(config).has_value()) << backend;
    }

    auto config = ValidConfig();
    config.ha_backend_connstring.clear();
    EXPECT_FALSE(ValidateSimpleHAConfig(config).has_value());
}

// A bounded wait for a live but unreachable peer covers at least one round
// of probes (probe_timeout_ms * probe_attempts); 0 is the unbounded default.
TEST(SimpleHAConfigTest, RejectsPresenceCapShorterThanTheProbes) {
    auto config = ValidConfig();
    config.probe_timeout_ms = 200;
    config.probe_attempts = 2;
    config.presence_max_wait_ms = 399;
    auto result = ValidateSimpleHAConfig(config);
    ASSERT_FALSE(result.has_value());
    EXPECT_NE(result.error().find("simple_ha_presence_max_wait_ms"),
              std::string::npos);

    config.presence_max_wait_ms = 400;
    EXPECT_TRUE(ValidateSimpleHAConfig(config).has_value());
    config.probe_attempts = 3;
    EXPECT_FALSE(ValidateSimpleHAConfig(config).has_value());

    config.presence_max_wait_ms = 0;
    EXPECT_TRUE(ValidateSimpleHAConfig(config).has_value());
}

// The existing HA's 5s lease does not meet the failover budget.
TEST(SimpleHAConfigTest, RejectsFiveSecondLeaseTtl) {
    auto config = ValidConfig();
    config.lease_ttl_ms = 5000;
    auto result = ValidateSimpleHAConfig(config);
    ASSERT_FALSE(result.has_value());
    EXPECT_NE(result.error().find("4000"), std::string::npos);
}

TEST(SimpleHAConfigTest, EnforcesFailoverBudget) {
    auto config = ValidConfig();

    config.keepalive_interval_ms = 2000;  // 2K == D
    EXPECT_FALSE(ValidateSimpleHAConfig(config).has_value());

    config = ValidConfig();
    config.serve_deadline_ms = 4000;  // D == T
    EXPECT_FALSE(ValidateSimpleHAConfig(config).has_value());

    config = ValidConfig();
    config.serve_deadline_ms = 2000;  // 2K == D
    EXPECT_FALSE(ValidateSimpleHAConfig(config).has_value());

    config = ValidConfig();
    config.serve_deadline_ms = 2999;
    EXPECT_FALSE(ValidateSimpleHAConfig(config).has_value());

    config = ValidConfig();
    config.serve_deadline_ms = 3201;
    EXPECT_FALSE(ValidateSimpleHAConfig(config).has_value());

    config = ValidConfig();
    config.serve_deadline_ms = 3000;
    EXPECT_TRUE(ValidateSimpleHAConfig(config).has_value());

    config = ValidConfig();
    config.serve_deadline_ms = 3200;
    EXPECT_TRUE(ValidateSimpleHAConfig(config).has_value());
}

TEST(SimpleHAConfigTest, RejectsZeroSizedValues) {
    auto config = ValidConfig();
    config.wal_slots = 0;
    EXPECT_FALSE(ValidateSimpleHAConfig(config).has_value());

    config = ValidConfig();
    config.pull_interval_ms = 0;
    EXPECT_FALSE(ValidateSimpleHAConfig(config).has_value());

    config = ValidConfig();
    config.checkpoint_session_timeout_ms = 0;
    EXPECT_FALSE(ValidateSimpleHAConfig(config).has_value());
}

// The standby's pull batch: 131072 by default, as older versions use, and
// at most kMaxPullMaxEntries.
TEST(SimpleHAConfigTest, BoundsThePullBatch) {
    auto config = ValidConfig();
    EXPECT_EQ(config.pull_max_entries, 131072u);
    EXPECT_TRUE(ValidateSimpleHAConfig(config).has_value());
    config.pull_max_entries = 1;
    EXPECT_TRUE(ValidateSimpleHAConfig(config).has_value());
    config.pull_max_entries = kMaxPullMaxEntries;
    EXPECT_TRUE(ValidateSimpleHAConfig(config).has_value());
    config.pull_max_entries = kMaxPullMaxEntries + 1;
    EXPECT_FALSE(ValidateSimpleHAConfig(config).has_value());
    config.pull_max_entries = 0;
    EXPECT_FALSE(ValidateSimpleHAConfig(config).has_value());
}

TEST(SimpleHAConfigTest, DerivesPresenceTtl) {
    SimpleHAConfig config;
    config.lease_ttl_ms = 4000;
    EXPECT_EQ(config.presence_ttl_ms(), 2000u);

    config.lease_ttl_ms = 2000;
    EXPECT_EQ(config.presence_ttl_ms(), 1000u);

    config.lease_ttl_ms = 1000;
    EXPECT_EQ(config.presence_ttl_ms(), 1000u);

    config.lease_ttl_ms = 20000;
    EXPECT_EQ(config.presence_ttl_ms(), 4000u);
}

TEST(SimpleHAConfigTest, CompatibilityRejectsLegacyHaAndOplog) {
    auto config = ValidConfig();
    EXPECT_TRUE(ValidateSimpleHACompatibility(config, false, false, "offset")
                    .has_value());
    EXPECT_FALSE(ValidateSimpleHACompatibility(config, true, false, "offset")
                     .has_value());
    EXPECT_FALSE(ValidateSimpleHACompatibility(config, false, true, "offset")
                     .has_value());

    config.enable = false;
    EXPECT_TRUE(ValidateSimpleHACompatibility(config, true, true, "offset")
                    .has_value());
}

// The standby places replicated buffers at their addresses, which only the
// offset allocator supports.
TEST(SimpleHAConfigTest, CompatibilityRequiresOffsetAllocator) {
    auto config = ValidConfig();
    const auto cachelib =
        ValidateSimpleHACompatibility(config, false, false, "cachelib");
    ASSERT_FALSE(cachelib.has_value());
    EXPECT_NE(cachelib.error().find("memory_allocator=offset"),
              std::string::npos);

    config.enable = false;
    EXPECT_TRUE(ValidateSimpleHACompatibility(config, false, false, "cachelib")
                    .has_value());
}

// A master started with enable_ha runs Simple HA by default, so a deployment
// of the existing HA switches to it without a configuration change; without
// enable_ha it runs without HA as before.
TEST(SimpleHAConfigTest, EnableHaRunsSimpleHaByDefault) {
    SimpleHAConfig config;
    config.enable = true;  // enable_simple_ha, true by default
    auto decision =
        DecideSimpleHAMode(true, config, false, false, "offset", true);
    EXPECT_TRUE(decision.use_simple_ha);
    EXPECT_TRUE(decision.fallback_reason.empty());

    decision = DecideSimpleHAMode(false, config, false, false, "offset", true);
    EXPECT_FALSE(decision.use_simple_ha);
    EXPECT_TRUE(decision.fallback_reason.empty());

    config.enable = false;
    decision = DecideSimpleHAMode(true, config, false, false, "offset", true);
    EXPECT_FALSE(decision.use_simple_ha);
    EXPECT_TRUE(decision.fallback_reason.empty());
}

// A configuration that needs the existing HA keeps it, with the reason.
TEST(SimpleHAConfigTest, EnableHaKeepsTheExistingHaWhenNeeded) {
    SimpleHAConfig config;
    config.enable = true;
    const auto reason = [&](bool oplog, bool snapshot,
                            const std::string& allocator, bool etcd_built) {
        const auto decision = DecideSimpleHAMode(true, config, oplog, snapshot,
                                                 allocator, etcd_built);
        EXPECT_FALSE(decision.use_simple_ha);
        return decision.fallback_reason;
    };
    EXPECT_NE(reason(true, false, "offset", true).find("enable_oplog"),
              std::string::npos);
    // Simple HA runs MasterService on both nodes from startup: with snapshots
    // the standby would write snapshots of its empty serving state too.
    EXPECT_NE(reason(false, true, "offset", true).find("enable_snapshot"),
              std::string::npos);
    EXPECT_NE(reason(false, false, "cachelib", true).find("memory_allocator"),
              std::string::npos);
    EXPECT_NE(reason(false, false, "offset", false).find("STORE_USE_ETCD"),
              std::string::npos);
    config.ha_backend_type = "redis";
    EXPECT_NE(reason(false, false, "offset", true).find("ha_backend_type"),
              std::string::npos);
}

// Simple HA runs only with enable_ha: enable_simple_ha alone (the first
// release's configuration, whose peer address flags are removed) does not.
TEST(SimpleHAConfigTest, EnableSimpleHaAloneDoesNotRunSimpleHa) {
    SimpleHAConfig config;
    config.enable = true;
    EXPECT_FALSE(DecideSimpleHAMode(false, config, false, false, "offset", true)
                     .use_simple_ha);
    EXPECT_TRUE(DecideSimpleHAMode(true, config, false, false, "offset", true)
                    .use_simple_ha);
    config.enable = false;
    EXPECT_FALSE(DecideSimpleHAMode(true, config, false, false, "offset", true)
                     .use_simple_ha);
}

}  // namespace
}  // namespace mooncake::ha::simple_ha
