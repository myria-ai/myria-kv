#include "master_config.h"

#include <gtest/gtest.h>

namespace mooncake::test {

TEST(MasterServiceConfigTest, OplogBatchMaxEntriesDefaultsTo1024) {
    MasterConfig master_config;
    EXPECT_EQ(1024u, master_config.oplog_batch_max_entries);

    MasterServiceConfig service_config;
    EXPECT_EQ(1024u, service_config.oplog_batch_max_entries);
}

TEST(MasterServiceConfigTest, OplogIsDisabledByDefault) {
    MasterConfig master_config;
    EXPECT_FALSE(master_config.enable_oplog);

    MasterServiceConfig service_config;
    EXPECT_FALSE(service_config.enable_oplog);
}

// SSD eviction keeps a bucket read elsewhere unless --evict_disk_if_idle=false.
TEST(MasterServiceConfigTest, EvictDiskIfIdleIsOnByDefault) {
    MasterConfig master_config;
    EXPECT_TRUE(master_config.evict_disk_if_idle);
    MasterServiceSupervisorConfig supervisor_config(master_config);
    EXPECT_TRUE(supervisor_config.evict_disk_if_idle);
    MasterServiceConfig service_config;
    EXPECT_TRUE(service_config.evict_disk_if_idle);
    EXPECT_TRUE(MasterServiceConfig::builder().build().evict_disk_if_idle);
}

TEST(MasterServiceConfigTest, EvictDiskIfIdleOffPropagatesToServingConfig) {
    MasterConfig master_config{};
    master_config.evict_disk_if_idle = false;
    MasterServiceSupervisorConfig supervisor_config(master_config);
    WrappedMasterServiceConfig wrapped_config(supervisor_config, 1);
    MasterServiceConfig service_config(wrapped_config);
    EXPECT_FALSE(supervisor_config.evict_disk_if_idle);
    EXPECT_FALSE(wrapped_config.evict_disk_if_idle);
    EXPECT_FALSE(service_config.evict_disk_if_idle);
    EXPECT_FALSE(
        MasterServiceConfig(WrappedMasterServiceConfig(master_config, 1))
            .evict_disk_if_idle);
}

TEST(MasterServiceConfigTest, OplogBuilderOverrideIsRespected) {
    auto config = MasterServiceConfig::builder().set_enable_oplog(true).build();

    EXPECT_TRUE(config.enable_oplog);
}

TEST(MasterServiceConfigTest, BatchExistSettingsDefaults) {
    MasterConfig master_config;
    EXPECT_EQ(512u, master_config.batch_exist_max_inline_keys);
    EXPECT_EQ(1000u, master_config.batch_exist_queue_timeout_ms);
    WrappedMasterServiceConfig wrapped_config;
    EXPECT_EQ(512u, wrapped_config.batch_exist_max_inline_keys);
    EXPECT_EQ(1000u, wrapped_config.batch_exist_queue_timeout_ms);
}

// The non-HA and Simple HA masters build the serving config from MasterConfig,
// the existing HA through MasterServiceSupervisorConfig.
TEST(MasterServiceConfigTest, BatchExistSettingsPropagateToServingConfig) {
    MasterConfig master_config{};
    master_config.batch_exist_max_inline_keys = 0;
    master_config.batch_exist_queue_timeout_ms = 250;
    MasterServiceSupervisorConfig supervisor_config(master_config);
    EXPECT_EQ(0u, supervisor_config.batch_exist_max_inline_keys);
    EXPECT_EQ(250u, supervisor_config.batch_exist_queue_timeout_ms);
    for (const auto& wrapped_config :
         {WrappedMasterServiceConfig(master_config, 1),
          WrappedMasterServiceConfig(supervisor_config, 1)}) {
        EXPECT_EQ(0u, wrapped_config.batch_exist_max_inline_keys);
        EXPECT_EQ(250u, wrapped_config.batch_exist_queue_timeout_ms);
    }
}

TEST(MasterServiceConfigTest, OplogEnablementPropagatesToServingConfig) {
    MasterConfig master_config{};
    master_config.enable_oplog = true;
    MasterServiceSupervisorConfig supervisor_config(master_config);

    WrappedMasterServiceConfig wrapped_config(supervisor_config, 1);
    MasterServiceConfig service_config(wrapped_config);

    EXPECT_TRUE(supervisor_config.enable_oplog);
    EXPECT_TRUE(wrapped_config.enable_oplog);
    EXPECT_TRUE(service_config.enable_oplog);
}

TEST(MasterServiceConfigTest, OplogBatchMaxEntriesBuilderOverrideRespected) {
    auto config =
        MasterServiceConfig::builder().set_oplog_batch_max_entries(17).build();

    EXPECT_EQ(17u, config.oplog_batch_max_entries);
}

// The master sets simple_ha.enable at startup (enable_ha with
// enable_simple_ha); a MasterConfig built in code runs without Simple HA.
TEST(MasterServiceConfigTest, SimpleHaConfigDefaults) {
    MasterConfig master_config;
    EXPECT_FALSE(master_config.simple_ha.enable);
    EXPECT_EQ(4000u, master_config.simple_ha.lease_ttl_ms);
    EXPECT_EQ(1000u, master_config.simple_ha.pull_interval_ms);
    EXPECT_EQ(31'457'280u, master_config.simple_ha.wal_slots);
    EXPECT_EQ(30'000u, master_config.simple_ha.checkpoint_session_timeout_ms);
    EXPECT_EQ(5000u, master_config.simple_ha.presence_max_wait_ms);
    EXPECT_EQ(32u, master_config.simple_ha.checkpoint_shard_worker_num);
    EXPECT_EQ(2u, master_config.simple_ha.checkpoint_segment_worker_num);

    MasterServiceConfig service_config;
    EXPECT_EQ(32u, service_config.simple_ha_checkpoint_shard_worker_num);
    EXPECT_EQ(2u, service_config.simple_ha_checkpoint_segment_worker_num);
    auto built = MasterServiceConfig::builder().build();
    EXPECT_EQ(32u, built.simple_ha_checkpoint_shard_worker_num);
    EXPECT_EQ(2u, built.simple_ha_checkpoint_segment_worker_num);
}

TEST(MasterServiceConfigTest, CheckpointWorkerCountsPropagateIndependently) {
    MasterConfig master{};
    master.simple_ha.checkpoint_shard_worker_num = 7;
    master.simple_ha.checkpoint_segment_worker_num = 3;
    MasterServiceSupervisorConfig supervisor(master);
    WrappedMasterServiceConfig wrapped(supervisor, 1);
    MasterServiceConfig service(wrapped);
    EXPECT_EQ(7u, service.simple_ha_checkpoint_shard_worker_num);
    EXPECT_EQ(3u, service.simple_ha_checkpoint_segment_worker_num);
    EXPECT_EQ(3u, MasterServiceConfig(WrappedMasterServiceConfig(master, 1))
                      .simple_ha_checkpoint_segment_worker_num);
    EXPECT_EQ(9u, MasterServiceConfig::builder()
                      .set_simple_ha_checkpoint_segment_worker_num(9)
                      .build()
                      .simple_ha_checkpoint_segment_worker_num);
}

TEST(MasterServiceConfigTest, SimpleHaConfigPropagatesToSupervisor) {
    MasterConfig master_config{};
    master_config.simple_ha.enable = true;
    master_config.simple_ha.local_address = "10.0.0.1:50051";
    master_config.simple_ha.replication_address = "10.0.0.1:50052";
    master_config.simple_ha.lease_ttl_ms = 4000;

    MasterServiceSupervisorConfig supervisor_config(master_config);

    EXPECT_TRUE(supervisor_config.simple_ha.enable);
    EXPECT_EQ(supervisor_config.simple_ha.local_address, "10.0.0.1:50051");
    EXPECT_EQ(supervisor_config.simple_ha.replication_address,
              "10.0.0.1:50052");
    EXPECT_EQ(supervisor_config.simple_ha.lease_ttl_ms, 4000u);
}

// mem1_ssd_ecN (erasure-coding.md 10): N and the EC flags reach the
// serving config, through the HA supervisor or not; the defaults otherwise.
TEST(MasterServiceConfigTest, EcSettingsPropagateToServingConfig) {
    MasterConfig master_config{};
    master_config.cross_host_replica_mode = "mem1_ssd_ec4";
    master_config.ec_min_stripe_width = 3;
    master_config.ec_rebuild_read_bytes_per_host = 100ULL << 20;
    master_config.client_delist_s = 600;
    master_config.ec_fault_domain = "process";
    MasterServiceSupervisorConfig supervisor_config(master_config);
    WrappedMasterServiceConfig wrapped_config(supervisor_config, 1);
    for (const MasterServiceConfig& service_config :
         {MasterServiceConfig(wrapped_config),
          MasterServiceConfig(WrappedMasterServiceConfig(master_config, 1))}) {
        EXPECT_EQ(service_config.cross_host_replica_mode,
                  CrossHostReplicaMode::MEM1_SSD_EC);
        EXPECT_EQ(service_config.ec_max_stripe_width, 4u);
        EXPECT_EQ(service_config.ec_min_stripe_width, 3u);
        EXPECT_EQ(service_config.ec_rebuild_read_bytes_per_host, 100ULL << 20);
        EXPECT_EQ(service_config.client_delist_s, 600u);
        EXPECT_EQ(service_config.ec_fault_domain, EcFaultDomain::PROCESS);
    }

    auto built =
        MasterServiceConfig::builder()
            .set_cross_host_replica_mode(CrossHostReplicaMode::MEM1_SSD_EC)
            .set_ec_max_stripe_width(8)
            .set_ec_min_stripe_width(1)
            .set_ec_rebuild_read_bytes_per_host(1ULL << 20)
            .set_client_delist_s(60)
            .set_ec_fault_domain(EcFaultDomain::PROCESS)
            .build();
    EXPECT_EQ(built.ec_max_stripe_width, 8u);
    EXPECT_EQ(built.ec_min_stripe_width, 1u);
    EXPECT_EQ(built.ec_rebuild_read_bytes_per_host, 1ULL << 20);
    EXPECT_EQ(built.client_delist_s, 60u);
    EXPECT_EQ(built.ec_fault_domain, EcFaultDomain::PROCESS);

    MasterConfig defaults{};
    EXPECT_EQ(defaults.cross_host_replica_mode, "off");
    EXPECT_EQ(defaults.ec_min_stripe_width, 2u);
    EXPECT_EQ(defaults.ec_rebuild_read_bytes_per_host, 200ULL << 20);
    EXPECT_EQ(defaults.client_delist_s, 86400u);
    EXPECT_EQ(defaults.ec_fault_domain, "host");
    const MasterServiceSupervisorConfig default_supervisor(defaults);
    EXPECT_EQ(default_supervisor.cross_host_replica_mode,
              CrossHostReplicaMode::OFF);
    EXPECT_EQ(default_supervisor.ec_fault_domain, EcFaultDomain::HOST);
    MasterServiceConfig default_service;
    EXPECT_EQ(default_service.cross_host_replica_mode,
              CrossHostReplicaMode::OFF);
    EXPECT_EQ(default_service.ec_max_stripe_width, 6u);
    EXPECT_EQ(default_service.ec_min_stripe_width, 2u);
}

// An ill-formed mem1_ssd_ecN or EC flag fails the startup (the configs
// refuse it as main() does); an unknown mode still falls back to off.
TEST(MasterServiceConfigTest, InvalidEcSettingsAreRefused) {
    for (const char* mode : {"mem1_ssd_ec1", "mem1_ssd_ec17", "mem1_ssd_ecx"}) {
        MasterConfig master_config{};
        master_config.cross_host_replica_mode = mode;
        EXPECT_THROW(MasterServiceSupervisorConfig{master_config},
                     std::invalid_argument)
            << mode;
        EXPECT_THROW(WrappedMasterServiceConfig(master_config, 1),
                     std::invalid_argument)
            << mode;
    }
    MasterConfig bad_domain{};
    bad_domain.ec_fault_domain = "rack";
    EXPECT_THROW(MasterServiceSupervisorConfig{bad_domain},
                 std::invalid_argument);
    MasterConfig bad_width{};
    bad_width.cross_host_replica_mode = "mem1_ssd_ec4";
    bad_width.ec_min_stripe_width = 5;
    EXPECT_THROW(WrappedMasterServiceConfig(bad_width, 1),
                 std::invalid_argument);

    MasterConfig unknown{};
    unknown.cross_host_replica_mode = "mem3_ssd3";
    EXPECT_EQ(MasterServiceSupervisorConfig(unknown).cross_host_replica_mode,
              CrossHostReplicaMode::OFF);
}

}  // namespace mooncake::test
