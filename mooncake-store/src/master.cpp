#include <gflags/gflags.h>
#include <glog/logging.h>

#include <atomic>  // For std::atomic
#include <chrono>  // For std::chrono
#include <csignal>
#include <cstdlib>  // For std::getenv
#include <fstream>  // For std::ifstream
#include <memory>   // For std::unique_ptr
#include <string>
#include <thread>  // For std::thread
#include <json/json.h>
#include <ylt/coro_rpc/coro_rpc_server.hpp>
#include <ylt/easylog/record.hpp>

#include "default_config.h"
#include "duration_utils.h"
#include "ha/leadership/master_service_supervisor.h"
#include "ha/simple_ha/simple_ha_node.h"
#include "ha/simple_ha/simple_ha_rpc_listener.h"

#include "http_metadata_server.h"
#include "master_admin_service.h"
#include "rpc_service.h"
#include "types.h"
#include "unknown_flags.h"
#include "utils.h"

#include "master_config.h"
#include "version.h"

using namespace coro_rpc;
using namespace async_simple;
using namespace async_simple::coro;

static_assert(mooncake::DEFAULT_DEFAULT_KV_LEASE_TTL == 10000,
              "Update kDefaultKvLeaseTtlFlagValue when "
              "DEFAULT_DEFAULT_KV_LEASE_TTL changes");
static_assert(mooncake::DEFAULT_KV_SOFT_PIN_TTL_MS == 30 * 60 * 1000,
              "Update kDefaultKvSoftPinTtlFlagValue when "
              "DEFAULT_KV_SOFT_PIN_TTL_MS changes");
static_assert(mooncake::DEFAULT_MAX_KV_SOFT_PIN_TTL_MS == 24 * 60 * 60 * 1000,
              "Update kDefaultMaxKvSoftPinTtlFlagValue when "
              "DEFAULT_MAX_KV_SOFT_PIN_TTL_MS changes");

constexpr char kDefaultKvLeaseTtlFlagValue[] = "10000";
constexpr char kDefaultKvSoftPinTtlFlagValue[] = "1800000";
constexpr char kDefaultMaxKvSoftPinTtlFlagValue[] = "86400000";

namespace {

bool ValidateDurationFlag(const char* flagname, const std::string& value) {
    uint64_t parsed_value = 0;
    std::string error;
    if (!mooncake::ParseDurationMs(value, &parsed_value, &error)) {
        LOG(ERROR) << "Invalid value for --" << flagname << ": " << value
                   << ". " << error;
        return false;
    }
    return true;
}

uint64_t ParseDurationFlagOrDie(const char* flag_name,
                                const std::string& value) {
    uint64_t parsed_value = 0;
    std::string error;
    if (!mooncake::ParseDurationMs(value, &parsed_value, &error)) {
        LOG(FATAL) << "Invalid value for --" << flag_name << ": " << value
                   << ". " << error;
    }
    return parsed_value;
}

// Derive the metadata server address for cleanup when it is deployed
// separately. Priority: MOONCAKE_TE_META_DATA_SERVER, then the
// "metadata_server" field of MOONCAKE_CONFIG_PATH. Returns "" if none found;
// the caller validates the scheme (only http(s) is supported).
std::string ResolveMetadataServerForCleanup() {
    if (const char* env = std::getenv("MOONCAKE_TE_META_DATA_SERVER")) {
        std::string value(env);
        // P2PHANDSHAKE has no central metadata server, nothing to clean up.
        if (!value.empty() && value != "P2PHANDSHAKE") {
            return value;
        }
    }

    if (const char* cfg = std::getenv("MOONCAKE_CONFIG_PATH")) {
        if (cfg[0] != '\0') {
            try {
                std::ifstream fin(cfg);
                if (fin) {
                    Json::CharReaderBuilder builder;
                    Json::Value root;
                    std::string errs;
                    if (Json::parseFromStream(builder, fin, &root, &errs) &&
                        root.isMember("metadata_server") &&
                        root["metadata_server"].isString()) {
                        return root["metadata_server"].asString();
                    }
                    if (!errs.empty()) {
                        LOG(WARNING) << "Failed to parse MOONCAKE_CONFIG_PATH ("
                                     << cfg << "): " << errs;
                    }
                } else {
                    LOG(WARNING) << "Cannot open MOONCAKE_CONFIG_PATH (" << cfg
                                 << "): file does not exist or is not readable";
                }
            } catch (const std::exception& e) {
                LOG(WARNING) << "Error reading MOONCAKE_CONFIG_PATH (" << cfg
                             << "): " << e.what();
            }
        }
    }

    return {};
}

}  // namespace

DEFINE_string(config_path, "", "master service config file path");
DEFINE_int32(port, 50051,
             "Port for master service to listen on (deprecated, use rpc_port)");
DEFINE_int32(
    max_threads, 16,
    "Maximum number of threads to use (deprecated, use rpc_thread_num)");
DEFINE_bool(enable_metric_reporting, true, "Enable periodic metric reporting");
DEFINE_int32(metrics_port, 9003, "Port for HTTP metrics server to listen on");
DEFINE_string(metrics_host, "0.0.0.0",
              "Address for the HTTP metrics/admin server to listen on. "
              "Use \"::\" to listen on IPv6 (and IPv4 on dual-stack hosts)");
DEFINE_string(default_kv_lease_ttl, kDefaultKvLeaseTtlFlagValue,
              "Default lease time for kv objects. Supports raw milliseconds "
              "or duration strings with ms, s, m, or h suffixes");
DEFINE_string(default_kv_soft_pin_ttl, kDefaultKvSoftPinTtlFlagValue,
              "Default soft pin TTL for kv objects. Supports raw milliseconds "
              "or duration strings with ms, s, m, or h suffixes");
DEFINE_string(max_kv_soft_pin_ttl, kDefaultMaxKvSoftPinTtlFlagValue,
              "Maximum request-level soft pin TTL for kv objects. Supports "
              "raw milliseconds or duration strings with ms, s, m, or h "
              "suffixes");
DEFINE_bool(allow_evict_soft_pinned_objects,
            mooncake::DEFAULT_ALLOW_EVICT_SOFT_PINNED_OBJECTS,
            "Whether to allow eviction of soft pinned objects during eviction");
DEFINE_validator(default_kv_lease_ttl, ValidateDurationFlag);
DEFINE_validator(default_kv_soft_pin_ttl, ValidateDurationFlag);
DEFINE_validator(max_kv_soft_pin_ttl, ValidateDurationFlag);
DEFINE_double(eviction_ratio, mooncake::DEFAULT_EVICTION_RATIO,
              "Ratio of objects to evict when Memory space is full");
DEFINE_double(eviction_high_watermark_ratio,
              mooncake::DEFAULT_EVICTION_HIGH_WATERMARK_RATIO,
              "Ratio of high watermark trigger eviction in Memory");
DEFINE_double(nof_eviction_ratio, mooncake::DEFAULT_NOF_EVICTION_RATIO,
              "Ratio of objects to evict when NoF SSD space is full");
DEFINE_double(nof_eviction_high_watermark_ratio,
              mooncake::DEFAULT_NOF_EVICTION_HIGH_WATERMARK_RATIO,
              "Ratio of high watermark trigger eviction in NoF SSD");
// RPC server configuration parameters (new, preferred)
// TODO: deprecate port and max_threads in the future
DEFINE_int32(rpc_thread_num, 0,
             "Number of threads for RPC server (0 = use max_threads, preferred "
             "over max_threads)");
DEFINE_int32(
    rpc_port, 0,
    "Port for RPC server to listen on (0 = use port, preferred over port)");
DEFINE_string(rpc_address, "0.0.0.0",
              "Address for RPC server to bind to, required in HA mode");
DEFINE_string(rpc_interface, "",
              "Network interface name for RPC server address resolution. "
              "When set, its IPv4 address overrides rpc_address");
DEFINE_int32(rpc_conn_timeout_seconds, 0,
             "Connection timeout in seconds (0 = no timeout)");
DEFINE_bool(rpc_enable_tcp_no_delay, true,
            "Enable TCP_NODELAY for RPC connections");
DEFINE_uint32(
    batch_exist_max_inline_keys, mooncake::kDefaultBatchExistMaxInlineKeys,
    "Maximum number of keys handled on the RPC thread by BatchExistKey. "
    "Larger requests run on background workers (0 = all nonempty requests)");
DEFINE_uint32(batch_exist_queue_timeout_ms,
              mooncake::kDefaultBatchExistQueueTimeoutMs,
              "A BatchExistKey request queued for the background workers "
              "longer than this is answered TASK_PENDING_LIMIT_EXCEEDED "
              "without a lookup (0 = no limit)");
DEFINE_validator(eviction_ratio, [](const char* flagname, double value) {
    if (value < 0.0 || value > 1.0) {
        LOG(FATAL) << "Mem eviction ratio must be between 0.0 and 1.0";
        return false;
    }
    return true;
});
DEFINE_validator(nof_eviction_ratio, [](const char* flagname, double value) {
    if (value < 0.0 || value > 1.0) {
        LOG(FATAL) << "NoF eviction ratio must be between 0.0 and 1.0";
        return false;
    }
    return true;
});
DEFINE_bool(enable_ha, false,
            "Enable high availability using the configured HA backend");
DEFINE_bool(enable_simple_ha, true,
            "Run --enable_ha masters with Simple HA, which replicates the "
            "metadata to the standby, instead of the existing HA");
DEFINE_string(simple_ha_local_address, "",
              "RPC address (host:port) this master publishes in the leader "
              "key and its Simple HA presence key. Defaults to "
              "rpc_address:rpc_port");
DEFINE_uint32(simple_ha_replication_port, 0,
              "Port of the Simple HA replication listener (peer probe, "
              "checkpoint and WAL pull), open in both roles; the RPC port "
              "listens only while this master serves. 0 uses rpc_port + 1 "
              "(set explicitly, e.g. 50061, when co-located with "
              "mooncake_client on default port 50052)");
DEFINE_string(simple_ha_replication_address, "",
              "Replication endpoint (host:port) this master publishes in its "
              "Simple HA presence key for the peer. Defaults to the host of "
              "--simple_ha_local_address with --simple_ha_replication_port");
DEFINE_uint32(simple_ha_pull_interval_ms, 1000,
              "Simple HA standby WAL pull interval in milliseconds");
DEFINE_uint32(simple_ha_pull_max_entries, 131072,
              "WAL entries a Simple HA standby asks for in one pull (1.."
              "1048576). A leader of an older version caps a pull at 131072");
DEFINE_uint64(simple_ha_wal_slots, 31457280,
              "Number of entries in the Simple HA in-memory WAL ring");
DEFINE_uint64(simple_ha_wal_max_bytes, 0,
              "Optional byte ceiling for the Simple HA in-memory WAL ring "
              "(0 = unlimited bytes, bounded only by simple_ha_wal_slots)");
DEFINE_uint32(simple_ha_lease_ttl_ms, 4000,
              "Simple HA leader lease TTL in milliseconds. Must be <= 4000 "
              "(4s) to meet the failover budget");
DEFINE_uint32(simple_ha_keepalive_interval_ms, 1000,
              "Simple HA leader lease keepalive interval in milliseconds");
DEFINE_uint32(simple_ha_serve_deadline_ms, 3100,
              "Simple HA local serve deadline in milliseconds after the last "
              "successful lease renewal");
DEFINE_uint32(simple_ha_checkpoint_session_timeout_ms, 30000,
              "Simple HA checkpoint session idle timeout in milliseconds");
DEFINE_uint32(simple_ha_checkpoint_shard_worker_num,
              mooncake::ha::simple_ha::kDefaultCheckpointShardWorkers,
              "Simple HA checkpoint sync concurrency: shards a standby pulls "
              "at once, and threads a leader serializes shards with");
DEFINE_uint32(simple_ha_checkpoint_sync_worker_num,
              mooncake::ha::simple_ha::kDefaultCheckpointShardWorkers,
              "Deprecated alias of --simple_ha_checkpoint_shard_worker_num");
DEFINE_uint32(simple_ha_checkpoint_segment_worker_num,
              mooncake::ha::simple_ha::kDefaultCheckpointSegmentWorkers,
              "Standby worker threads owning segments during Simple HA "
              "checkpoint merges (1..256)");
DEFINE_uint32(simple_ha_checkpoint_pull_rate_mb, 5120,
              "Bandwidth limit of a Simple HA standby's checkpoint pulls in "
              "MiB/s (1 MiB = 1048576 bytes), shared by all its workers; the "
              "default 5120 is 5 GiB/s. 0 = unlimited");
DEFINE_uint32(simple_ha_restored_client_grace_ms, 60000,
              "How long after a Simple HA promotion a restored client that "
              "has not remounted is kept alive without a ping, in "
              "milliseconds (0 = the normal client TTL)");
DEFINE_uint32(simple_ha_presence_max_wait_ms, 5000,
              "Maximum wait for a live but unreachable Simple HA peer, and "
              "for a leader after resigning to it, in milliseconds, before "
              "failing open degraded (0 = wait indefinitely)");
DEFINE_uint32(simple_ha_probe_timeout_ms, 200,
              "Timeout of a single Simple HA peer probe in milliseconds");
DEFINE_uint32(simple_ha_probe_attempts, 2,
              "Number of Simple HA peer probes during promotion");
DEFINE_bool(enable_offload, false, "Enable offload availability");
DEFINE_bool(offload_on_evict, false,
            "Defer LOCAL_DISK offload to eviction time instead of PutEnd");
DEFINE_string(
    skip_offload_key_suffixes, mooncake::kDefaultSkipOffloadKeySuffixes,
    "Comma-separated key suffixes: a key ending in any of them never "
    "offloads to the local disk; it lives only in the memory tier, like "
    "an object under enable_offload=false, and goes away when its last "
    "memory replica is evicted. Empty by default (disabled); for hybrid "
    "sliding-window attention models, set e.g. \"_swa,_swa_k,_swa_v\" to "
    "keep SWA pools in DRAM. Under mem1_ssd2 a skip key gets no cross-host "
    "second memory replica either, since nothing would ever offload that "
    "one. No effect without enable_offload. Copies already on the disk "
    "from before it was turned on stay until the disk evicts them.");
DEFINE_bool(enable_global_lru_eviction, true,
            "Memory eviction by lease over all the metadata shards: each "
            "object map keeps its memory objects in lease order (a read whose "
            "lease moves into a later 10 s cell moves the object to the tail, "
            "under a leaf lock taken under the shard's shared lock), and a "
            "task evicts from the list whose head is oldest, across the "
            "shards. Off: every shard frees the same share");
DEFINE_uint32(memory_eviction_batch_window_sec, 10,
              "With --enable_global_lru_eviction: a task evicts from one "
              "memory list up to the next list's head plus this many seconds "
              "in one lock of its shard. Below 10 the order is no more exact "
              "(the lists are in order within 10 s), only the locks more; far "
              "above 10 a lock is held longer");
DEFINE_uint32(memory_eviction_threads, 16,
              "With --enable_global_lru_eviction: workers a round of memory "
              "eviction spreads its object maps over, by shard (1-64; 1 with "
              "the OpLog). A task's time goes down about as their count, its "
              "order and each lock's length do not change");
DEFINE_uint32(memory_eviction_max_objects_per_lock, 256,
              "With --enable_global_lru_eviction: objects of one memory list "
              "a lock of its shard walks at most in a round (0: no limit). "
              "Objects written in a burst share a window; without a limit one "
              "lock evicts them all");
DEFINE_bool(offload_force_evict, false,
            "Force-evict objects exceeding offload cap without disk offload");
DEFINE_bool(evict_disk_if_idle, true,
            "BatchEvictDiskReplicaIfIdle keeps a client's group of disk "
            "replicas (a bucket) when one of its keys was accessed within the "
            "idle time the client asks for. Off: every group is evicted, and "
            "those it would have kept are only counted");
DEFINE_uint64(offloading_queue_limit, 50000,
              "Maximum number of objects allowed in the offloading queue per "
              "local disk segment. Increase to allow more objects to be "
              "offloaded to SSD before force-eviction kicks in");
DEFINE_validator(offloading_queue_limit, [](const char* flagname,
                                            uint64_t value) {
    // Zero would cause PushOffloadingQueue to always return
    // KEYS_ULTRA_LIMIT, disabling offload entirely. The upper
    // bound (1e8) keeps `offloading_queue_limit_ *
    // offload_cap_ratio_` well within signed long range to
    // avoid overflow when computing offload_cap in
    // BatchEvict / EvictTenantMemoryForQuota.
    if (value == 0) {
        LOG(FATAL) << "offloading_queue_limit must be greater than 0";
        return false;
    }
    if (value > 100'000'000ULL) {
        LOG(FATAL) << "offloading_queue_limit must be <= "
                      "100000000 to avoid overflow";
        return false;
    }
    return true;
});
DEFINE_uint64(mem1_ssd2_drop_queue_limit, 1000000,
              "mem1_ssd2: second memory replicas waiting to be dropped (each "
              "for default_kv_lease_ttl after its offload), at most; one "
              "more stays in memory until evicted. Size it to several times "
              "the peak puts per second times default_kv_lease_ttl");
DEFINE_double(offload_cap_ratio, 0.5,
              "Per-cycle offload cap as a fraction of offloading_queue_limit. "
              "Controls how many objects can be queued for offload in a single "
              "eviction cycle before falling back to force-evict");
DEFINE_validator(offload_cap_ratio, [](const char* flagname, double value) {
    if (value < 0.0 || value > 1.0) {
        LOG(FATAL) << "offload_cap_ratio must be between 0.0 and 1.0";
        return false;
    }
    return true;
});
DEFINE_bool(promotion_on_hit, false,
            "Promote LOCAL_DISK-only keys to MEMORY on read access (mirror of "
            "offload_on_evict)");
DEFINE_uint32(promotion_admission_threshold, 2,
              "Min CountMinSketch count for a key before promotion fires "
              "(set 1 to disable second-touch gating)");
DEFINE_uint32(promotion_queue_limit, 50000,
              "Max in-flight promotion tasks across all shards");
DEFINE_double(eviction_low_watermark_ratio, -1.0,
              "A memory eviction task is sized to bring the memory usage "
              "down to this ratio, in one pass over the metadata shards. A "
              "negative value derives it as eviction_high_watermark_ratio - "
              "eviction_ratio");
DEFINE_uint32(mem_evict_shards_per_round, 64,
              "Metadata shards the memory eviction task processes per "
              "eviction loop (1-1024)");
DEFINE_uint32(unmount_cleanup_shards_per_round, 2,
              "Metadata shards the eviction thread sweeps per eviction loop "
              "for the segments and local disks being unmounted (1-1024)");
DEFINE_uint32(promotion_max_per_heartbeat, 1,
              "Max promotion tasks returned to a single client per "
              "PromotionObjectHeartbeat call. Each task is a synchronous "
              "SSD-read + RDMA-write on the client; serializing them avoids "
              "blocking past the client-liveness window. Default 1 is "
              "conservative.");
DEFINE_string(dynamic_replication_mode, "off",
              "Dynamic MEMORY replica fanout mode: off, observe, or enforce");
DEFINE_uint32(dynamic_replication_heat_window_seconds, 10,
              "Heat observation window for dynamic MEMORY replication");
DEFINE_double(
    dynamic_replication_admission_qps_threshold, 0.8,
    "Per-key access frequency threshold for dynamic MEMORY replication");
DEFINE_uint64(
    dynamic_replication_max_memory_replicas, 2,
    "Maximum MEMORY replicas allowed for one dynamically replicated key");
DEFINE_bool(enable_kv_events, false,
            "Enable RFC #1527 KV cache event publisher over ZMQ");
DEFINE_string(kv_events_bind_endpoint, "",
              "ZMQ PUB bind endpoint for KV events, e.g. tcp://0.0.0.0:5557");
DEFINE_string(kv_events_model_name, "",
              "Deprecated: not emitted on events; use indexer POST /register");
DEFINE_string(kv_events_backend_id, "",
              "backend_id for published KV events (cache owner identity)");
DEFINE_string(kv_events_tenant_id, "default",
              "Deprecated: tenant_id comes from each object on events");
DEFINE_string(kv_events_additional_salt, "",
              "Deprecated: not emitted on events; use indexer POST /register");
DEFINE_string(kv_events_lora_name, "",
              "Deprecated: not emitted on events (no LoRA context in master)");
DEFINE_uint32(kv_events_block_size, 0,
              "Deprecated: not emitted on events; use indexer POST /register");
DEFINE_uint32(kv_events_dp_rank, 0,
              "Deprecated: not emitted on events; use indexer POST /register");
DEFINE_bool(kv_events_emit_legacy_compat, true,
            "Include vLLM/SGLang-compatible type/block_hashes fields");
DEFINE_bool(kv_events_emit_object_key, true,
            "Include Mooncake object_key in published KV events");
DEFINE_uint32(kv_events_queue_capacity, 65536,
              "Maximum pending KV events; oldest events are dropped when "
              "the queue is full (0 = unbounded)");
DEFINE_string(ha_backend_type, "etcd",
              "HA backend type, e.g. etcd | redis | k8s");
DEFINE_string(ha_backend_connstring, "",
              "HA backend connection string. If unset, only backend_type=etcd "
              "falls back to etcd_endpoints for backward compatibility");
DEFINE_string(
    etcd_endpoints, "",
    "Endpoints of ETCD server, separated by semicolon, required in HA mode");
DEFINE_int64(
    client_ttl, mooncake::DEFAULT_CLIENT_LIVE_TTL_SEC,
    "Seconds a client stays considered alive after the last heartbeat. "
    "If this TTL elapses without a refresh, the master treats the "
    "client as disconnected and may unmount its segments");
DEFINE_uint64(client_delist_s, mooncake::kDefaultClientDelistSec,
              "Seconds after client_ttl until an expired client's disk "
              "registrations are removed (0: at client_ttl)");
DEFINE_uint64(client_heartbeat_lost_ms, mooncake::kDefaultClientHeartbeatLostMs,
              "Milliseconds without a client heartbeat after which the client "
              "is sub-healthy: its memory segments take no new allocation. "
              "Judged once per client monitor round (1 s). At or past "
              "client_ttl the client expires first, so sub-healthy fencing "
              "then never applies (0 is invalid)");
DEFINE_int64(nof_heartbeat_interval_sec,
             mooncake::DEFAULT_NOF_HEARTBEAT_INTERVAL_SEC,
             "How often master probes each mounted NoF segment");
DEFINE_uint32(nof_heartbeat_probe_timeout_ms,
              mooncake::DEFAULT_NOF_HEARTBEAT_PROBE_TIMEOUT_MS,
              "Timeout in milliseconds for a single NoF heartbeat probe");
DEFINE_uint32(
    nof_heartbeat_failures_threshold,
    mooncake::DEFAULT_NOF_HEARTBEAT_FAILURES_THRESHOLD,
    "Consecutive NoF heartbeat failures required before unmounting a NoF "
    "segment");

DEFINE_string(root_fs_dir, mooncake::DEFAULT_ROOT_FS_DIR,
              "Root directory for storage backend, used in HA mode");
DEFINE_int64(global_file_segment_size,
             mooncake::DEFAULT_GLOBAL_FILE_SEGMENT_SIZE,
             "Size of global NFS/3FS segment in bytes");
DEFINE_string(cluster_id, mooncake::DEFAULT_CLUSTER_ID,
              "Cluster ID for the master service, used for kvcache persistence "
              "in HA mode");

// OpLog store configuration
DEFINE_bool(enable_oplog, false,
            "Enable HA metadata replication through batch-record OpLog");
DEFINE_int32(oplog_poll_interval_ms, 1000,
             "Batch-record standby poll interval.");
DEFINE_uint32(oplog_batch_max_entries, 1024,
              "Maximum number of committed/reserved entries in the open "
              "batch-record OpLog waiting batch.");
DEFINE_uint32(batch_oplog_retry_timeout_sec, 180,
              "Maximum time to retry transient batch OpLog standby errors.");

DEFINE_string(memory_allocator, "offset",
              "Memory allocator for global segments, cachelib | offset");
DEFINE_string(
    allocation_strategy, "random",
    "Allocation strategy for segments, random | free_ratio_first | cxl | "
    "ssd_free_ratio_first | local_first");
DEFINE_string(
    cross_host_replica_mode, "off",
    "Cross-host redundancy for puts of one memory replica: off (default) | "
    "mem2_ssd2 (two memory replicas, both offloaded) | mem1_ssd2 (as "
    "mem2_ssd2, with the second memory replica dropped once offloaded) | "
    "mem1_ssd_ecN (one replica; the SSD tier protected by XOR "
    "stripes of up to N buckets on different hosts, N 2..16, e.g. "
    "mem1_ssd_ec6). No effect with cxl, without enable_offload, or with "
    "offload_on_evict; mem1_ssd2 runs as mem2_ssd2 and mem1_ssd_ecN as off "
    "with enable_oplog.");
DEFINE_uint32(ec_min_stripe_width, mooncake::kDefaultEcMinStripeWidth,
              "mem1_ssd_ecN: the data buckets of a stripe formed after "
              "waiting, at least (1..N; 1 lets a two-host test cluster "
              "mirror its buckets)");
DEFINE_uint64(ec_rebuild_read_bytes_per_host,
              mooncake::kDefaultEcRebuildReadBytesPerHost,
              "mem1_ssd_ecN: the disk read bandwidth each member host spends "
              "on rebuilding the buckets of a failed host, bytes per second");
DEFINE_string(ec_fault_domain, "host",
              "mem1_ssd_ecN: what the buckets of a stripe differ in: host "
              "(the client's IP) | process (its IP and port, for several "
              "clients on one test host)");
DEFINE_bool(enable_http_metadata_server, false,
            "Enable HTTP metadata server instead of etcd");
DEFINE_int32(http_metadata_server_port, 8080,
             "Port for HTTP metadata server to listen on");
DEFINE_string(http_metadata_server_host, "0.0.0.0",
              "Host for HTTP metadata server to bind to");
DEFINE_bool(
    enable_metadata_cleanup_on_timeout, false,
    "Enable cleanup of HTTP metadata (mooncake/ram/*, mooncake/rpc_meta/*) "
    "when client heartbeat times out. Works in two modes: (1) co-located "
    "(enable_http_metadata_server=true) via in-process removal, or "
    "(2) separately-deployed metadata server via async HTTP DELETE.");

DEFINE_string(pod_name, "",
              "Pod name for K8s label-based routing (default: $POD_NAME)");
DEFINE_string(pod_namespace, "",
              "Pod namespace for K8s label-based routing "
              "(default: $POD_NAMESPACE)");

DEFINE_uint64(put_start_discard_timeout_sec,
              mooncake::DEFAULT_PUT_START_DISCARD_TIMEOUT,
              "Timeout for discarding uncompleted PutStart operations");
DEFINE_uint64(put_start_release_timeout_sec,
              mooncake::DEFAULT_PUT_START_RELEASE_TIMEOUT,
              "Timeout for releasing space allocated in uncompleted PutStart "
              "operations");
DEFINE_bool(enable_disk_eviction, true,
            "Enable disk eviction feature for storage backend (default: true)");
DEFINE_uint64(
    quota_bytes, 0,
    "Quota for storage backend in bytes (0 = use default 90% of capacity)");
DEFINE_bool(enable_multi_tenants, false,
            "Enable strict multi-tenant namespace and quota admission");
DEFINE_string(tenant_quota_connector_type, "file",
              "Tenant quota policy connector type");
DEFINE_string(tenant_quota_connector_uri, "",
              "Tenant quota policy connector URI");

// Snapshot related configuration flags (migrated from global_flags)
DEFINE_string(snapshot_backup_dir, "",
              "Optional local directory for snapshot and restore backup. "
              "If empty, local backup is disabled");
DEFINE_bool(enable_snapshot_restore, false, "enable restore from snapshot");
DEFINE_bool(enable_snapshot, false, "Enable periodic snapshot of master data");
DEFINE_uint64(snapshot_interval_seconds,
              mooncake::DEFAULT_SNAPSHOT_INTERVAL_SEC,
              "Interval in second between periodic snapshots of master data");
DEFINE_uint64(snapshot_child_timeout_seconds,
              mooncake::DEFAULT_SNAPSHOT_CHILD_TIMEOUT_SEC,
              "Timeout for snapshot child process in seconds");
DEFINE_uint32(snapshot_retention_count,
              mooncake::DEFAULT_SNAPSHOT_RETENTION_COUNT,
              "Number of recent snapshots to keep (older snapshots will be "
              "automatically deleted)");
DEFINE_string(snapshot_object_store_type, "",
              "Snapshot object store type: 'local' for local filesystem, "
              "'s3' for S3 storage");
DEFINE_string(snapshot_payload_store_type, "",
              "Deprecated alias of --snapshot_object_store_type");
DEFINE_string(snapshot_payload_backend_type, "",
              "Deprecated alias of --snapshot_object_store_type");
DEFINE_string(snapshot_catalog_store_type, "",
              "Snapshot catalog store type: ''/'embedded' or 'redis' "
              "('payload' is kept as a deprecated alias)");
DEFINE_string(snapshot_catalog_backend_type, "",
              "Deprecated alias of --snapshot_catalog_store_type");
DEFINE_string(snapshot_catalog_store_connstring, "",
              "Optional connection string for snapshot catalog store");
DEFINE_string(snapshot_catalog_backend_connstring, "",
              "Deprecated alias of --snapshot_catalog_store_connstring");
// Task manager configuration
DEFINE_uint32(max_total_finished_tasks, 10000,
              "Maximum number of finished tasks to keep in memory");
DEFINE_uint32(max_total_pending_tasks, 10000,
              "Maximum number of pending tasks to keep in memory");
DEFINE_uint32(max_total_processing_tasks, 10000,
              "Maximum number of processing tasks to keep in memory");
DEFINE_uint64(pending_task_timeout_sec, 300,
              "Timeout in seconds for pending tasks (0 = no timeout)");
DEFINE_uint64(processing_task_timeout_sec, 300,
              "Timeout in seconds for processing tasks (0 = no timeout)");
DEFINE_uint32(max_retry_attempts, 10,
              "Maximum number of retry attempts for failed tasks");

DEFINE_string(cxl_path, mooncake::DEFAULT_CXL_PATH,
              "DAX device path for CXL memory");
DEFINE_uint64(cxl_size, mooncake::DEFAULT_CXL_SIZE, "CXL memory size in bytes");
DEFINE_bool(enable_cxl, false, "Whether to enable CXL memory support");

namespace {

std::string ResolveHABackendConnstring(
    const mooncake::MasterConfig& master_config) {
    return mooncake::ResolveConfiguredHABackendConnstring(
        master_config.ha_backend_type, master_config.ha_backend_connstring,
        master_config.etcd_endpoints);
}

void ResolveRpcAddressFromInterfaceOrDie(
    mooncake::MasterConfig& master_config) {
    if (master_config.rpc_interface.empty()) {
        return;
    }

    if (!master_config.rpc_address.empty() &&
        master_config.rpc_address != "0.0.0.0") {
        LOG(WARNING) << "rpc_interface is set. Overriding rpc_address="
                     << master_config.rpc_address;
    }

    auto resolved_address =
        mooncake::GetInterfaceIPv4Address(master_config.rpc_interface);
    if (!resolved_address) {
        LOG(FATAL) << "Failed to resolve rpc_interface="
                   << master_config.rpc_interface << ": "
                   << resolved_address.error();
    }

    master_config.rpc_address = resolved_address.value();
    LOG(INFO) << "Resolved rpc_interface=" << master_config.rpc_interface
              << " to rpc_address=" << master_config.rpc_address;
}

}  // namespace

void FinalizeSimpleHAConfig(mooncake::MasterConfig& master_config) {
    auto& simple_ha = master_config.simple_ha;
    // Simple HA elects through the existing HA backend settings.
    simple_ha.ha_backend_type = master_config.ha_backend_type;
    simple_ha.ha_backend_connstring = ResolveHABackendConnstring(master_config);
    if (simple_ha.cluster_id.empty()) {
        simple_ha.cluster_id = master_config.cluster_id;
    }
#ifdef STORE_USE_ETCD
    constexpr bool kEtcdBuilt = true;
#else
    constexpr bool kEtcdBuilt = false;
#endif
    // simple_ha.enable holds enable_simple_ha (true by default) until here.
    const auto decision = mooncake::ha::simple_ha::DecideSimpleHAMode(
        master_config.enable_ha, simple_ha, master_config.enable_oplog,
        master_config.enable_snapshot || master_config.enable_snapshot_restore,
        master_config.memory_allocator, kEtcdBuilt);
    simple_ha.enable = decision.use_simple_ha;
    if (!decision.fallback_reason.empty()) {
        LOG(WARNING) << "Simple HA is not used: " << decision.fallback_reason
                     << (master_config.enable_ha
                             ? "; this master runs the existing HA"
                             : "");
    }
    if (!simple_ha.enable) {
        return;
    }
    // Simple HA replaces the existing HA: the rest of the startup sees a
    // Simple HA master, whose MasterService runs without the existing HA.
    master_config.enable_ha = false;
    if (simple_ha.local_address.empty()) {
        simple_ha.local_address = master_config.rpc_address + ":" +
                                  std::to_string(master_config.rpc_port);
    }
    mooncake::ha::simple_ha::ApplySimpleHAReplicationDefaults(
        simple_ha, master_config.rpc_port);
}

void InitMasterConf(const mooncake::DefaultConfig& default_config,
                    mooncake::MasterConfig& master_config) {
    // Initialize the master service configuration from the default config
    default_config.GetBool("enable_cxl", &master_config.enable_cxl,
                           FLAGS_enable_cxl);
    default_config.GetString("cxl_path", &master_config.cxl_path,
                             FLAGS_cxl_path);
    default_config.GetUInt64("cxl_size", &master_config.cxl_size,
                             FLAGS_cxl_size);
    default_config.GetBool("enable_metric_reporting",
                           &master_config.enable_metric_reporting,
                           FLAGS_enable_metric_reporting);
    default_config.GetUInt32("metrics_port", &master_config.metrics_port,
                             FLAGS_metrics_port);
    default_config.GetString("metrics_host", &master_config.metrics_host,
                             FLAGS_metrics_host);
    default_config.GetUInt32("rpc_port", &master_config.rpc_port,
                             FLAGS_rpc_port);
    default_config.GetUInt32("rpc_thread_num", &master_config.rpc_thread_num,
                             FLAGS_rpc_thread_num);
    default_config.GetString("rpc_address", &master_config.rpc_address,
                             FLAGS_rpc_address);
    default_config.GetString("rpc_interface", &master_config.rpc_interface,
                             FLAGS_rpc_interface);
    default_config.GetInt32("rpc_conn_timeout_seconds",
                            &master_config.rpc_conn_timeout_seconds,
                            FLAGS_rpc_conn_timeout_seconds);
    default_config.GetBool("rpc_enable_tcp_no_delay",
                           &master_config.rpc_enable_tcp_no_delay,
                           FLAGS_rpc_enable_tcp_no_delay);
    default_config.GetUInt32("batch_exist_max_inline_keys",
                             &master_config.batch_exist_max_inline_keys,
                             FLAGS_batch_exist_max_inline_keys);
    default_config.GetUInt32("batch_exist_queue_timeout_ms",
                             &master_config.batch_exist_queue_timeout_ms,
                             FLAGS_batch_exist_queue_timeout_ms);
    default_config.GetDurationMs("default_kv_lease_ttl",
                                 &master_config.default_kv_lease_ttl,
                                 mooncake::DEFAULT_DEFAULT_KV_LEASE_TTL);
    default_config.GetDurationMs("default_kv_soft_pin_ttl",
                                 &master_config.default_kv_soft_pin_ttl,
                                 mooncake::DEFAULT_KV_SOFT_PIN_TTL_MS);
    default_config.GetDurationMs("max_kv_soft_pin_ttl",
                                 &master_config.max_kv_soft_pin_ttl,
                                 mooncake::DEFAULT_MAX_KV_SOFT_PIN_TTL_MS);
    default_config.GetBool("allow_evict_soft_pinned_objects",
                           &master_config.allow_evict_soft_pinned_objects,
                           FLAGS_allow_evict_soft_pinned_objects);
    default_config.GetDouble("eviction_ratio", &master_config.eviction_ratio,
                             FLAGS_eviction_ratio);
    default_config.GetDouble("eviction_high_watermark_ratio",
                             &master_config.eviction_high_watermark_ratio,
                             FLAGS_eviction_high_watermark_ratio);
    default_config.GetDouble("nof_eviction_ratio",
                             &master_config.nof_eviction_ratio,
                             FLAGS_nof_eviction_ratio);
    default_config.GetDouble("nof_eviction_high_watermark_ratio",
                             &master_config.nof_eviction_high_watermark_ratio,
                             FLAGS_nof_eviction_high_watermark_ratio);
    default_config.GetInt64("client_live_ttl_sec",
                            &master_config.client_live_ttl_sec,
                            FLAGS_client_ttl);
    default_config.GetUInt64("client_delist_s", &master_config.client_delist_s,
                             FLAGS_client_delist_s);
    default_config.GetUInt64("client_heartbeat_lost_ms",
                             &master_config.client_heartbeat_lost_ms,
                             FLAGS_client_heartbeat_lost_ms);
    default_config.GetInt64("nof_heartbeat_interval_sec",
                            &master_config.nof_heartbeat_interval_sec,
                            FLAGS_nof_heartbeat_interval_sec);
    default_config.GetUInt32("nof_heartbeat_probe_timeout_ms",
                             &master_config.nof_heartbeat_probe_timeout_ms,
                             FLAGS_nof_heartbeat_probe_timeout_ms);
    default_config.GetUInt32("nof_heartbeat_failures_threshold",
                             &master_config.nof_heartbeat_failures_threshold,
                             FLAGS_nof_heartbeat_failures_threshold);

    default_config.GetBool("enable_ha", &master_config.enable_ha,
                           FLAGS_enable_ha);
    default_config.GetBool("enable_simple_ha", &master_config.simple_ha.enable,
                           FLAGS_enable_simple_ha);
    default_config.GetString("simple_ha_local_address",
                             &master_config.simple_ha.local_address,
                             FLAGS_simple_ha_local_address);
    default_config.GetUInt32("simple_ha_replication_port",
                             &master_config.simple_ha.replication_port,
                             FLAGS_simple_ha_replication_port);
    default_config.GetString("simple_ha_replication_address",
                             &master_config.simple_ha.replication_address,
                             FLAGS_simple_ha_replication_address);
    default_config.GetUInt32("simple_ha_pull_interval_ms",
                             &master_config.simple_ha.pull_interval_ms,
                             FLAGS_simple_ha_pull_interval_ms);
    default_config.GetUInt32("simple_ha_pull_max_entries",
                             &master_config.simple_ha.pull_max_entries,
                             FLAGS_simple_ha_pull_max_entries);
    default_config.GetUInt64("simple_ha_wal_slots",
                             &master_config.simple_ha.wal_slots,
                             FLAGS_simple_ha_wal_slots);
    default_config.GetUInt64("simple_ha_wal_max_bytes",
                             &master_config.simple_ha.wal_max_bytes,
                             FLAGS_simple_ha_wal_max_bytes);
    default_config.GetUInt32("simple_ha_lease_ttl_ms",
                             &master_config.simple_ha.lease_ttl_ms,
                             FLAGS_simple_ha_lease_ttl_ms);
    default_config.GetUInt32("simple_ha_keepalive_interval_ms",
                             &master_config.simple_ha.keepalive_interval_ms,
                             FLAGS_simple_ha_keepalive_interval_ms);
    default_config.GetUInt32("simple_ha_serve_deadline_ms",
                             &master_config.simple_ha.serve_deadline_ms,
                             FLAGS_simple_ha_serve_deadline_ms);
    default_config.GetUInt32(
        "simple_ha_checkpoint_session_timeout_ms",
        &master_config.simple_ha.checkpoint_session_timeout_ms,
        FLAGS_simple_ha_checkpoint_session_timeout_ms);
    default_config.GetUInt32("simple_ha_restored_client_grace_ms",
                             &master_config.simple_ha.restored_client_grace_ms,
                             FLAGS_simple_ha_restored_client_grace_ms);
    default_config.GetUInt32(
        "simple_ha_checkpoint_segment_worker_num",
        &master_config.simple_ha.checkpoint_segment_worker_num,
        FLAGS_simple_ha_checkpoint_segment_worker_num);
    default_config.GetUInt32("simple_ha_checkpoint_pull_rate_mb",
                             &master_config.simple_ha.checkpoint_pull_rate_mb,
                             FLAGS_simple_ha_checkpoint_pull_rate_mb);
    default_config.GetUInt32("simple_ha_presence_max_wait_ms",
                             &master_config.simple_ha.presence_max_wait_ms,
                             FLAGS_simple_ha_presence_max_wait_ms);
    default_config.GetUInt32("simple_ha_probe_timeout_ms",
                             &master_config.simple_ha.probe_timeout_ms,
                             FLAGS_simple_ha_probe_timeout_ms);
    default_config.GetUInt32("simple_ha_probe_attempts",
                             &master_config.simple_ha.probe_attempts,
                             FLAGS_simple_ha_probe_attempts);
    default_config.GetBool("enable_offload", &master_config.enable_offload,
                           FLAGS_enable_offload);
    default_config.GetBool("offload_on_evict", &master_config.offload_on_evict,
                           FLAGS_offload_on_evict);
    default_config.GetString("skip_offload_key_suffixes",
                             &master_config.skip_offload_key_suffixes,
                             FLAGS_skip_offload_key_suffixes);
    default_config.GetBool("enable_global_lru_eviction",
                           &master_config.enable_global_lru_eviction,
                           FLAGS_enable_global_lru_eviction);
    default_config.GetUInt32("memory_eviction_batch_window_sec",
                             &master_config.memory_eviction_batch_window_sec,
                             FLAGS_memory_eviction_batch_window_sec);
    default_config.GetUInt32("memory_eviction_threads",
                             &master_config.memory_eviction_threads,
                             FLAGS_memory_eviction_threads);
    default_config.GetUInt32(
        "memory_eviction_max_objects_per_lock",
        &master_config.memory_eviction_max_objects_per_lock,
        FLAGS_memory_eviction_max_objects_per_lock);
    default_config.GetBool("offload_force_evict",
                           &master_config.offload_force_evict,
                           FLAGS_offload_force_evict);
    default_config.GetBool("evict_disk_if_idle",
                           &master_config.evict_disk_if_idle,
                           FLAGS_evict_disk_if_idle);
    {
        uint64_t tmp_offloading_queue_limit = FLAGS_offloading_queue_limit;
        default_config.GetUInt64("offloading_queue_limit",
                                 &tmp_offloading_queue_limit,
                                 FLAGS_offloading_queue_limit);
        master_config.offloading_queue_limit =
            static_cast<size_t>(tmp_offloading_queue_limit);
    }
    {
        uint64_t tmp_drop_queue_limit = FLAGS_mem1_ssd2_drop_queue_limit;
        default_config.GetUInt64("mem1_ssd2_drop_queue_limit",
                                 &tmp_drop_queue_limit,
                                 FLAGS_mem1_ssd2_drop_queue_limit);
        master_config.mem1_ssd2_drop_queue_limit =
            static_cast<size_t>(tmp_drop_queue_limit);
    }
    default_config.GetDouble("offload_cap_ratio",
                             &master_config.offload_cap_ratio,
                             FLAGS_offload_cap_ratio);
    default_config.GetBool("promotion_on_hit", &master_config.promotion_on_hit,
                           FLAGS_promotion_on_hit);
    default_config.GetUInt32("promotion_admission_threshold",
                             &master_config.promotion_admission_threshold,
                             FLAGS_promotion_admission_threshold);
    default_config.GetUInt32("promotion_queue_limit",
                             &master_config.promotion_queue_limit,
                             FLAGS_promotion_queue_limit);
    default_config.GetDouble("eviction_low_watermark_ratio",
                             &master_config.eviction_low_watermark_ratio,
                             FLAGS_eviction_low_watermark_ratio);
    default_config.GetUInt32("mem_evict_shards_per_round",
                             &master_config.mem_evict_shards_per_round,
                             FLAGS_mem_evict_shards_per_round);
    default_config.GetUInt32("unmount_cleanup_shards_per_round",
                             &master_config.unmount_cleanup_shards_per_round,
                             FLAGS_unmount_cleanup_shards_per_round);
    default_config.GetUInt32("promotion_max_per_heartbeat",
                             &master_config.promotion_max_per_heartbeat,
                             FLAGS_promotion_max_per_heartbeat);
    default_config.GetString("dynamic_replication_mode",
                             &master_config.dynamic_replication_mode,
                             FLAGS_dynamic_replication_mode);
    default_config.GetUInt32(
        "dynamic_replication_heat_window_seconds",
        &master_config.dynamic_replication_heat_window_seconds,
        FLAGS_dynamic_replication_heat_window_seconds);
    default_config.GetDouble(
        "dynamic_replication_admission_qps_threshold",
        &master_config.dynamic_replication_admission_qps_threshold,
        FLAGS_dynamic_replication_admission_qps_threshold);
    {
        uint64_t tmp_dynamic_replication_max_memory_replicas =
            FLAGS_dynamic_replication_max_memory_replicas;
        default_config.GetUInt64("dynamic_replication_max_memory_replicas",
                                 &tmp_dynamic_replication_max_memory_replicas,
                                 FLAGS_dynamic_replication_max_memory_replicas);
        master_config.dynamic_replication_max_memory_replicas =
            static_cast<size_t>(tmp_dynamic_replication_max_memory_replicas);
    }
    default_config.GetBool("enable_kv_events", &master_config.enable_kv_events,
                           FLAGS_enable_kv_events);
    default_config.GetString("kv_events_bind_endpoint",
                             &master_config.kv_events_bind_endpoint,
                             FLAGS_kv_events_bind_endpoint);
    default_config.GetString("kv_events_model_name",
                             &master_config.kv_events_model_name,
                             FLAGS_kv_events_model_name);
    default_config.GetString("kv_events_backend_id",
                             &master_config.kv_events_backend_id,
                             FLAGS_kv_events_backend_id);
    default_config.GetString("kv_events_tenant_id",
                             &master_config.kv_events_tenant_id,
                             FLAGS_kv_events_tenant_id);
    default_config.GetString("kv_events_additional_salt",
                             &master_config.kv_events_additional_salt,
                             FLAGS_kv_events_additional_salt);
    default_config.GetString("kv_events_lora_name",
                             &master_config.kv_events_lora_name,
                             FLAGS_kv_events_lora_name);
    default_config.GetUInt32("kv_events_block_size",
                             &master_config.kv_events_block_size,
                             FLAGS_kv_events_block_size);
    default_config.GetUInt32("kv_events_dp_rank",
                             &master_config.kv_events_dp_rank,
                             FLAGS_kv_events_dp_rank);
    default_config.GetBool("kv_events_emit_legacy_compat",
                           &master_config.kv_events_emit_legacy_compat,
                           FLAGS_kv_events_emit_legacy_compat);
    default_config.GetBool("kv_events_emit_object_key",
                           &master_config.kv_events_emit_object_key,
                           FLAGS_kv_events_emit_object_key);
    default_config.GetUInt32("kv_events_queue_capacity",
                             &master_config.kv_events_queue_capacity,
                             FLAGS_kv_events_queue_capacity);
    default_config.GetString("ha_backend_type", &master_config.ha_backend_type,
                             FLAGS_ha_backend_type);
    default_config.GetString("ha_backend_connstring",
                             &master_config.ha_backend_connstring,
                             FLAGS_ha_backend_connstring);
    default_config.GetString("etcd_endpoints", &master_config.etcd_endpoints,
                             FLAGS_etcd_endpoints);
    default_config.GetString("cluster_id", &master_config.cluster_id,
                             FLAGS_cluster_id);
    default_config.GetBool("enable_oplog", &master_config.enable_oplog,
                           FLAGS_enable_oplog);
    default_config.GetInt32("oplog_poll_interval_ms",
                            &master_config.oplog_poll_interval_ms,
                            FLAGS_oplog_poll_interval_ms);
    default_config.GetUInt32("oplog_batch_max_entries",
                             &master_config.oplog_batch_max_entries,
                             FLAGS_oplog_batch_max_entries);
    default_config.GetUInt32("batch_oplog_retry_timeout_sec",
                             &master_config.batch_oplog_retry_timeout_sec,
                             FLAGS_batch_oplog_retry_timeout_sec);
    default_config.GetString("root_fs_dir", &master_config.root_fs_dir,
                             FLAGS_root_fs_dir);
    default_config.GetInt64("global_file_segment_size",
                            &master_config.global_file_segment_size,
                            FLAGS_global_file_segment_size);
    default_config.GetString("memory_allocator",
                             &master_config.memory_allocator,
                             FLAGS_memory_allocator);
    default_config.GetString("allocation_strategy",
                             &master_config.allocation_strategy,
                             FLAGS_allocation_strategy);
    default_config.GetString("cross_host_replica_mode",
                             &master_config.cross_host_replica_mode,
                             FLAGS_cross_host_replica_mode);
    default_config.GetUInt32("ec_min_stripe_width",
                             &master_config.ec_min_stripe_width,
                             FLAGS_ec_min_stripe_width);
    default_config.GetUInt64("ec_rebuild_read_bytes_per_host",
                             &master_config.ec_rebuild_read_bytes_per_host,
                             FLAGS_ec_rebuild_read_bytes_per_host);
    default_config.GetString("ec_fault_domain", &master_config.ec_fault_domain,
                             FLAGS_ec_fault_domain);
    default_config.GetBool("enable_http_metadata_server",
                           &master_config.enable_http_metadata_server,
                           FLAGS_enable_http_metadata_server);
    default_config.GetUInt32("http_metadata_server_port",
                             &master_config.http_metadata_server_port,
                             FLAGS_http_metadata_server_port);
    default_config.GetString("http_metadata_server_host",
                             &master_config.http_metadata_server_host,
                             FLAGS_http_metadata_server_host);
    default_config.GetString("pod_name", &master_config.pod_name,
                             FLAGS_pod_name);
    default_config.GetString("pod_namespace", &master_config.pod_namespace,
                             FLAGS_pod_namespace);
    default_config.GetBool("enable_metadata_cleanup_on_timeout",
                           &master_config.enable_metadata_cleanup_on_timeout,
                           FLAGS_enable_metadata_cleanup_on_timeout);
    default_config.GetUInt64("put_start_discard_timeout_sec",
                             &master_config.put_start_discard_timeout_sec,
                             FLAGS_put_start_discard_timeout_sec);
    default_config.GetUInt64("put_start_release_timeout_sec",
                             &master_config.put_start_release_timeout_sec,
                             FLAGS_put_start_release_timeout_sec);
    default_config.GetBool("enable_disk_eviction",
                           &master_config.enable_disk_eviction,
                           FLAGS_enable_disk_eviction);
    default_config.GetUInt64("quota_bytes", &master_config.quota_bytes,
                             FLAGS_quota_bytes);
    default_config.GetBool("enable_multi_tenants",
                           &master_config.enable_multi_tenants,
                           FLAGS_enable_multi_tenants);
    default_config.GetString("tenant_quota_connector_type",
                             &master_config.tenant_quota_connector_type,
                             FLAGS_tenant_quota_connector_type);
    default_config.GetString("tenant_quota_connector_uri",
                             &master_config.tenant_quota_connector_uri,
                             FLAGS_tenant_quota_connector_uri);

    default_config.GetString("snapshot_backup_dir",
                             &master_config.snapshot_backup_dir,
                             FLAGS_snapshot_backup_dir);
    default_config.GetBool("enable_snapshot_restore",
                           &master_config.enable_snapshot_restore,
                           FLAGS_enable_snapshot_restore);
    default_config.GetBool("enable_snapshot", &master_config.enable_snapshot,
                           FLAGS_enable_snapshot);
    default_config.GetUInt64("snapshot_interval_seconds",
                             &master_config.snapshot_interval_seconds,
                             FLAGS_snapshot_interval_seconds);
    default_config.GetUInt64("snapshot_child_timeout_seconds",
                             &master_config.snapshot_child_timeout_seconds,
                             FLAGS_snapshot_child_timeout_seconds);
    default_config.GetUInt32("snapshot_retention_count",
                             &master_config.snapshot_retention_count,
                             FLAGS_snapshot_retention_count);
    default_config.GetString("snapshot_object_store_type",
                             &master_config.snapshot_object_store_type,
                             FLAGS_snapshot_object_store_type);
    if (master_config.snapshot_object_store_type.empty()) {
        default_config.GetString("snapshot_payload_store_type",
                                 &master_config.snapshot_object_store_type,
                                 master_config.snapshot_object_store_type);
    }
    if (master_config.snapshot_object_store_type.empty()) {
        default_config.GetString("snapshot_payload_backend_type",
                                 &master_config.snapshot_object_store_type,
                                 master_config.snapshot_object_store_type);
    }
    default_config.GetString("snapshot_catalog_store_type",
                             &master_config.snapshot_catalog_store_type,
                             FLAGS_snapshot_catalog_store_type);
    if (master_config.snapshot_catalog_store_type.empty()) {
        default_config.GetString("snapshot_catalog_backend_type",
                                 &master_config.snapshot_catalog_store_type,
                                 master_config.snapshot_catalog_store_type);
    }
    default_config.GetString("snapshot_catalog_store_connstring",
                             &master_config.snapshot_catalog_store_connstring,
                             FLAGS_snapshot_catalog_store_connstring);
    if (master_config.snapshot_catalog_store_connstring.empty()) {
        default_config.GetString(
            "snapshot_catalog_backend_connstring",
            &master_config.snapshot_catalog_store_connstring,
            master_config.snapshot_catalog_store_connstring);
    }
    default_config.GetUInt32("max_total_finished_tasks",
                             &master_config.max_total_finished_tasks,
                             FLAGS_max_total_finished_tasks);
    default_config.GetUInt32("max_total_pending_tasks",
                             &master_config.max_total_pending_tasks,
                             FLAGS_max_total_pending_tasks);
    default_config.GetUInt32("max_total_processing_tasks",
                             &master_config.max_total_processing_tasks,
                             FLAGS_max_total_processing_tasks);
    default_config.GetUInt64("pending_task_timeout_sec",
                             &master_config.pending_task_timeout_sec,
                             FLAGS_pending_task_timeout_sec);
    default_config.GetUInt64("processing_task_timeout_sec",
                             &master_config.processing_task_timeout_sec,
                             FLAGS_processing_task_timeout_sec);
    default_config.GetUInt32("max_retry_attempts",
                             &master_config.max_retry_attempts,
                             FLAGS_max_retry_attempts);
}

void LoadConfigFromCmdline(mooncake::MasterConfig& master_config,
                           const mooncake::DefaultConfig* file_config) {
    const bool conf_set = file_config != nullptr;
    if (FLAGS_max_threads != 16) {  // 16 is the default value
        LOG(WARNING) << "max_threads is deprecated, use rpc_thread_num instead";
    }
    if (FLAGS_port != 50051) {  // 50051 is the default value
        LOG(WARNING) << "port is deprecated, use rpc_port instead";
    }
    int server_thread_num =
        std::min(FLAGS_max_threads,
                 static_cast<int>(std::thread::hardware_concurrency()));

    // Handle backward compatibility for RPC configuration
    // Determine RPC server thread number with compatibility warnings
    // TODO: remove this in the future
    size_t rpc_thread_num;
    if (FLAGS_rpc_thread_num > 0) {
        rpc_thread_num = static_cast<size_t>(FLAGS_rpc_thread_num);
        if (FLAGS_max_threads != 16) {  // 16 is the default value
            LOG(WARNING) << "Both rpc_thread_num and max_threads are set. "
                         << "Using rpc_thread_num=" << FLAGS_rpc_thread_num
                         << ". Please migrate to use rpc_thread_num only.";
        }
        master_config.rpc_thread_num = rpc_thread_num;
    } else {
        if (!conf_set) {
            master_config.rpc_thread_num = server_thread_num;
        }
    }

    // Determine RPC server port with compatibility warnings
    int rpc_port;
    if (FLAGS_rpc_port > 0) {
        rpc_port = FLAGS_rpc_port;
        if (FLAGS_port != 50051) {  // 50051 is the default value
            LOG(WARNING) << "Both rpc_port and port are set. "
                         << "Using rpc_port=" << FLAGS_rpc_port
                         << ". Please migrate to use rpc_port only.";
        }
        master_config.rpc_port = rpc_port;
    } else {
        if (!conf_set) {
            master_config.rpc_port = FLAGS_port;
        }
    }

    google::CommandLineFlagInfo info;
    if ((google::GetCommandLineFlagInfo("enable_cxl", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.enable_cxl = FLAGS_enable_cxl;
    }
    if ((google::GetCommandLineFlagInfo("cxl_path", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.cxl_path = FLAGS_cxl_path;
    }
    if ((google::GetCommandLineFlagInfo("cxl_size", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.cxl_size = FLAGS_cxl_size;
    }
    if ((google::GetCommandLineFlagInfo("rpc_address", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.rpc_address = FLAGS_rpc_address;
    }
    if ((google::GetCommandLineFlagInfo("rpc_interface", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.rpc_interface = FLAGS_rpc_interface;
    }
    if ((google::GetCommandLineFlagInfo("rpc_conn_timeout_seconds", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.rpc_conn_timeout_seconds = FLAGS_rpc_conn_timeout_seconds;
    }
    if ((google::GetCommandLineFlagInfo("rpc_enable_tcp_no_delay", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.rpc_enable_tcp_no_delay = FLAGS_rpc_enable_tcp_no_delay;
    }
    if ((google::GetCommandLineFlagInfo("batch_exist_max_inline_keys", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.batch_exist_max_inline_keys =
            FLAGS_batch_exist_max_inline_keys;
    }
    if ((google::GetCommandLineFlagInfo("batch_exist_queue_timeout_ms",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.batch_exist_queue_timeout_ms =
            FLAGS_batch_exist_queue_timeout_ms;
    }
    if ((google::GetCommandLineFlagInfo("enable_metric_reporting", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.enable_metric_reporting = FLAGS_enable_metric_reporting;
    }
    if ((google::GetCommandLineFlagInfo("metrics_port", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.metrics_port = FLAGS_metrics_port;
    }
    if ((google::GetCommandLineFlagInfo("metrics_host", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.metrics_host = FLAGS_metrics_host;
    }
    if ((google::GetCommandLineFlagInfo("default_kv_lease_ttl", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.default_kv_lease_ttl = ParseDurationFlagOrDie(
            "default_kv_lease_ttl", FLAGS_default_kv_lease_ttl);
    }
    if ((google::GetCommandLineFlagInfo("default_kv_soft_pin_ttl", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.default_kv_soft_pin_ttl = ParseDurationFlagOrDie(
            "default_kv_soft_pin_ttl", FLAGS_default_kv_soft_pin_ttl);
    }
    if ((google::GetCommandLineFlagInfo("max_kv_soft_pin_ttl", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.max_kv_soft_pin_ttl = ParseDurationFlagOrDie(
            "max_kv_soft_pin_ttl", FLAGS_max_kv_soft_pin_ttl);
    }
    if ((google::GetCommandLineFlagInfo("allow_evict_soft_pinned_objects",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.allow_evict_soft_pinned_objects =
            FLAGS_allow_evict_soft_pinned_objects;
    }
    if ((google::GetCommandLineFlagInfo("eviction_ratio", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.eviction_ratio = FLAGS_eviction_ratio;
    }
    if ((google::GetCommandLineFlagInfo("eviction_high_watermark_ratio",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.eviction_high_watermark_ratio =
            FLAGS_eviction_high_watermark_ratio;
    }
    if ((google::GetCommandLineFlagInfo("nof_eviction_ratio", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.nof_eviction_ratio = FLAGS_nof_eviction_ratio;
    }
    if ((google::GetCommandLineFlagInfo("nof_eviction_high_watermark_ratio",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.nof_eviction_high_watermark_ratio =
            FLAGS_nof_eviction_high_watermark_ratio;
    }
    if ((google::GetCommandLineFlagInfo("enable_ha", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.enable_ha = FLAGS_enable_ha;
    }
    if ((google::GetCommandLineFlagInfo("enable_simple_ha", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.simple_ha.enable = FLAGS_enable_simple_ha;
    }
    if ((google::GetCommandLineFlagInfo("simple_ha_local_address", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.simple_ha.local_address = FLAGS_simple_ha_local_address;
    }
    if ((google::GetCommandLineFlagInfo("simple_ha_replication_port", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.simple_ha.replication_port =
            FLAGS_simple_ha_replication_port;
    }
    if ((google::GetCommandLineFlagInfo("simple_ha_replication_address",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.simple_ha.replication_address =
            FLAGS_simple_ha_replication_address;
    }
    if ((google::GetCommandLineFlagInfo("simple_ha_pull_interval_ms", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.simple_ha.pull_interval_ms =
            FLAGS_simple_ha_pull_interval_ms;
    }
    if ((google::GetCommandLineFlagInfo("simple_ha_pull_max_entries", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.simple_ha.pull_max_entries =
            FLAGS_simple_ha_pull_max_entries;
    }
    if ((google::GetCommandLineFlagInfo("simple_ha_wal_slots", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.simple_ha.wal_slots = FLAGS_simple_ha_wal_slots;
    }
    if ((google::GetCommandLineFlagInfo("simple_ha_wal_max_bytes", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.simple_ha.wal_max_bytes = FLAGS_simple_ha_wal_max_bytes;
    }
    if ((google::GetCommandLineFlagInfo("simple_ha_lease_ttl_ms", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.simple_ha.lease_ttl_ms = FLAGS_simple_ha_lease_ttl_ms;
    }
    if ((google::GetCommandLineFlagInfo("simple_ha_keepalive_interval_ms",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.simple_ha.keepalive_interval_ms =
            FLAGS_simple_ha_keepalive_interval_ms;
    }
    if ((google::GetCommandLineFlagInfo("simple_ha_serve_deadline_ms", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.simple_ha.serve_deadline_ms =
            FLAGS_simple_ha_serve_deadline_ms;
    }
    if ((google::GetCommandLineFlagInfo(
             "simple_ha_checkpoint_session_timeout_ms", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.simple_ha.checkpoint_session_timeout_ms =
            FLAGS_simple_ha_checkpoint_session_timeout_ms;
    }
    if ((google::GetCommandLineFlagInfo("simple_ha_restored_client_grace_ms",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.simple_ha.restored_client_grace_ms =
            FLAGS_simple_ha_restored_client_grace_ms;
    }
    if (google::GetCommandLineFlagInfo("simple_ha_checkpoint_shard_worker_num",
                                       &info) &&
        !info.is_default) {
        master_config.simple_ha.checkpoint_shard_worker_num =
            FLAGS_simple_ha_checkpoint_shard_worker_num;
    } else if (google::GetCommandLineFlagInfo(
                   "simple_ha_checkpoint_sync_worker_num", &info) &&
               !info.is_default) {
        master_config.simple_ha.checkpoint_shard_worker_num =
            FLAGS_simple_ha_checkpoint_sync_worker_num;
    } else if (file_config) {
        // Read only the winning key: a stale legacy value can be ignored.
        const char* key =
            file_config->Contains("simple_ha_checkpoint_shard_worker_num")
                ? "simple_ha_checkpoint_shard_worker_num"
                : "simple_ha_checkpoint_sync_worker_num";
        file_config->GetUInt32(
            key, &master_config.simple_ha.checkpoint_shard_worker_num,
            FLAGS_simple_ha_checkpoint_shard_worker_num);
    }
    if ((google::GetCommandLineFlagInfo(
             "simple_ha_checkpoint_segment_worker_num", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.simple_ha.checkpoint_segment_worker_num =
            FLAGS_simple_ha_checkpoint_segment_worker_num;
    }
    if ((google::GetCommandLineFlagInfo("simple_ha_checkpoint_pull_rate_mb",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.simple_ha.checkpoint_pull_rate_mb =
            FLAGS_simple_ha_checkpoint_pull_rate_mb;
    }
    if ((google::GetCommandLineFlagInfo("simple_ha_presence_max_wait_ms",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.simple_ha.presence_max_wait_ms =
            FLAGS_simple_ha_presence_max_wait_ms;
    }
    if ((google::GetCommandLineFlagInfo("simple_ha_probe_timeout_ms", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.simple_ha.probe_timeout_ms =
            FLAGS_simple_ha_probe_timeout_ms;
    }
    if ((google::GetCommandLineFlagInfo("simple_ha_probe_attempts", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.simple_ha.probe_attempts = FLAGS_simple_ha_probe_attempts;
    }
    if ((google::GetCommandLineFlagInfo("enable_offload", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.enable_offload = FLAGS_enable_offload;
    }
    if ((google::GetCommandLineFlagInfo("offload_on_evict", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.offload_on_evict = FLAGS_offload_on_evict;
    }
    if ((google::GetCommandLineFlagInfo("skip_offload_key_suffixes", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.skip_offload_key_suffixes =
            FLAGS_skip_offload_key_suffixes;
    }
    if ((google::GetCommandLineFlagInfo("enable_global_lru_eviction", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.enable_global_lru_eviction =
            FLAGS_enable_global_lru_eviction;
    }
    if ((google::GetCommandLineFlagInfo("memory_eviction_batch_window_sec",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.memory_eviction_batch_window_sec =
            FLAGS_memory_eviction_batch_window_sec;
    }
    if ((google::GetCommandLineFlagInfo("memory_eviction_threads", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.memory_eviction_threads = FLAGS_memory_eviction_threads;
    }
    if ((google::GetCommandLineFlagInfo("memory_eviction_max_objects_per_lock",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.memory_eviction_max_objects_per_lock =
            FLAGS_memory_eviction_max_objects_per_lock;
    }
    if ((google::GetCommandLineFlagInfo("offload_force_evict", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.offload_force_evict = FLAGS_offload_force_evict;
    }
    if ((google::GetCommandLineFlagInfo("evict_disk_if_idle", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.evict_disk_if_idle = FLAGS_evict_disk_if_idle;
    }
    if ((google::GetCommandLineFlagInfo("offloading_queue_limit", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.offloading_queue_limit =
            static_cast<size_t>(FLAGS_offloading_queue_limit);
    }
    if ((google::GetCommandLineFlagInfo("mem1_ssd2_drop_queue_limit", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.mem1_ssd2_drop_queue_limit =
            static_cast<size_t>(FLAGS_mem1_ssd2_drop_queue_limit);
    }
    if ((google::GetCommandLineFlagInfo("offload_cap_ratio", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.offload_cap_ratio = FLAGS_offload_cap_ratio;
    }
    if ((google::GetCommandLineFlagInfo("promotion_on_hit", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.promotion_on_hit = FLAGS_promotion_on_hit;
    }
    if ((google::GetCommandLineFlagInfo("promotion_admission_threshold",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.promotion_admission_threshold =
            FLAGS_promotion_admission_threshold;
    }
    if ((google::GetCommandLineFlagInfo("promotion_queue_limit", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.promotion_queue_limit = FLAGS_promotion_queue_limit;
    }
    if ((google::GetCommandLineFlagInfo("eviction_low_watermark_ratio",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.eviction_low_watermark_ratio =
            FLAGS_eviction_low_watermark_ratio;
    }
    if ((google::GetCommandLineFlagInfo("mem_evict_shards_per_round", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.mem_evict_shards_per_round =
            FLAGS_mem_evict_shards_per_round;
    }
    if ((google::GetCommandLineFlagInfo("unmount_cleanup_shards_per_round",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.unmount_cleanup_shards_per_round =
            FLAGS_unmount_cleanup_shards_per_round;
    }
    if ((google::GetCommandLineFlagInfo("promotion_max_per_heartbeat", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.promotion_max_per_heartbeat =
            FLAGS_promotion_max_per_heartbeat;
    }
    if ((google::GetCommandLineFlagInfo("dynamic_replication_mode", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.dynamic_replication_mode = FLAGS_dynamic_replication_mode;
    }
    if ((google::GetCommandLineFlagInfo(
             "dynamic_replication_heat_window_seconds", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.dynamic_replication_heat_window_seconds =
            FLAGS_dynamic_replication_heat_window_seconds;
    }
    if ((google::GetCommandLineFlagInfo(
             "dynamic_replication_admission_qps_threshold", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.dynamic_replication_admission_qps_threshold =
            FLAGS_dynamic_replication_admission_qps_threshold;
    }
    if ((google::GetCommandLineFlagInfo(
             "dynamic_replication_max_memory_replicas", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.dynamic_replication_max_memory_replicas =
            static_cast<size_t>(FLAGS_dynamic_replication_max_memory_replicas);
    }
    if ((google::GetCommandLineFlagInfo("enable_kv_events", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.enable_kv_events = FLAGS_enable_kv_events;
    }
    if ((google::GetCommandLineFlagInfo("kv_events_bind_endpoint", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.kv_events_bind_endpoint = FLAGS_kv_events_bind_endpoint;
    }
    if ((google::GetCommandLineFlagInfo("kv_events_model_name", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.kv_events_model_name = FLAGS_kv_events_model_name;
    }
    if ((google::GetCommandLineFlagInfo("kv_events_backend_id", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.kv_events_backend_id = FLAGS_kv_events_backend_id;
    }
    if ((google::GetCommandLineFlagInfo("kv_events_tenant_id", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.kv_events_tenant_id = FLAGS_kv_events_tenant_id;
    }
    if ((google::GetCommandLineFlagInfo("kv_events_additional_salt", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.kv_events_additional_salt =
            FLAGS_kv_events_additional_salt;
    }
    if ((google::GetCommandLineFlagInfo("kv_events_lora_name", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.kv_events_lora_name = FLAGS_kv_events_lora_name;
    }
    if ((google::GetCommandLineFlagInfo("kv_events_block_size", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.kv_events_block_size = FLAGS_kv_events_block_size;
    }
    if ((google::GetCommandLineFlagInfo("kv_events_dp_rank", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.kv_events_dp_rank = FLAGS_kv_events_dp_rank;
    }
    if ((google::GetCommandLineFlagInfo("kv_events_emit_legacy_compat",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.kv_events_emit_legacy_compat =
            FLAGS_kv_events_emit_legacy_compat;
    }
    if ((google::GetCommandLineFlagInfo("kv_events_emit_object_key", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.kv_events_emit_object_key =
            FLAGS_kv_events_emit_object_key;
    }
    if ((google::GetCommandLineFlagInfo("kv_events_queue_capacity", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.kv_events_queue_capacity = FLAGS_kv_events_queue_capacity;
    }
    // Clamp promotion_admission_threshold into the sketch counter's
    // representable range. The CountMinSketch uses 8-bit saturating
    // counters (max 255) so any threshold beyond that would silently
    // make the gate unreachable; clamping at parse time fails loudly and
    // gives the gate a stable contract to compare uint8_t against.
    if (master_config.promotion_admission_threshold > 255) {
        LOG(WARNING) << "promotion_admission_threshold="
                     << master_config.promotion_admission_threshold
                     << " exceeds the CountMinSketch counter max (255). "
                     << "Clamping to 255. Lower the configured value to "
                     << "silence this warning.";
        master_config.promotion_admission_threshold = 255;
    }
    if (master_config.dynamic_replication_mode != "off" &&
        master_config.dynamic_replication_mode != "observe" &&
        master_config.dynamic_replication_mode != "enforce") {
        LOG(FATAL)
            << "dynamic_replication_mode must be one of off, observe, enforce";
    }
    if (master_config.dynamic_replication_heat_window_seconds == 0) {
        LOG(WARNING)
            << "dynamic_replication_heat_window_seconds=0; clamping to 1";
        master_config.dynamic_replication_heat_window_seconds = 1;
    }
    if (master_config.dynamic_replication_admission_qps_threshold <= 0.0) {
        LOG(FATAL) << "dynamic_replication_admission_qps_threshold must be > 0";
    }
    if (master_config.dynamic_replication_max_memory_replicas == 0) {
        LOG(WARNING)
            << "dynamic_replication_max_memory_replicas=0; clamping to 1";
        master_config.dynamic_replication_max_memory_replicas = 1;
    }
    if ((google::GetCommandLineFlagInfo("ha_backend_type", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.ha_backend_type = FLAGS_ha_backend_type;
    }
    if ((google::GetCommandLineFlagInfo("ha_backend_connstring", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.ha_backend_connstring = FLAGS_ha_backend_connstring;
    }
    if ((google::GetCommandLineFlagInfo("etcd_endpoints", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.etcd_endpoints = FLAGS_etcd_endpoints;
    }
    if ((google::GetCommandLineFlagInfo("client_ttl", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.client_live_ttl_sec = FLAGS_client_ttl;
    }
    if ((google::GetCommandLineFlagInfo("client_delist_s", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.client_delist_s = FLAGS_client_delist_s;
    }
    if ((google::GetCommandLineFlagInfo("client_heartbeat_lost_ms", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.client_heartbeat_lost_ms = FLAGS_client_heartbeat_lost_ms;
    }
    if ((google::GetCommandLineFlagInfo("nof_heartbeat_interval_sec", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.nof_heartbeat_interval_sec =
            FLAGS_nof_heartbeat_interval_sec;
    }
    if ((google::GetCommandLineFlagInfo("nof_heartbeat_probe_timeout_ms",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.nof_heartbeat_probe_timeout_ms =
            FLAGS_nof_heartbeat_probe_timeout_ms;
    }
    if ((google::GetCommandLineFlagInfo("nof_heartbeat_failures_threshold",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.nof_heartbeat_failures_threshold =
            FLAGS_nof_heartbeat_failures_threshold;
    }
    if ((google::GetCommandLineFlagInfo("cluster_id", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.cluster_id = FLAGS_cluster_id;
    }
    if ((google::GetCommandLineFlagInfo("enable_oplog", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.enable_oplog = FLAGS_enable_oplog;
    }
    if ((google::GetCommandLineFlagInfo("oplog_poll_interval_ms", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.oplog_poll_interval_ms = FLAGS_oplog_poll_interval_ms;
    }
    if ((google::GetCommandLineFlagInfo("oplog_batch_max_entries", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.oplog_batch_max_entries = FLAGS_oplog_batch_max_entries;
    }
    if ((google::GetCommandLineFlagInfo("batch_oplog_retry_timeout_sec",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.batch_oplog_retry_timeout_sec =
            FLAGS_batch_oplog_retry_timeout_sec;
    }
    if ((google::GetCommandLineFlagInfo("root_fs_dir", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.root_fs_dir = FLAGS_root_fs_dir;
    }
    if ((google::GetCommandLineFlagInfo("global_file_segment_size", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.global_file_segment_size = FLAGS_global_file_segment_size;
    }
    if ((google::GetCommandLineFlagInfo("memory_allocator", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.memory_allocator = FLAGS_memory_allocator;
    }
    if ((google::GetCommandLineFlagInfo("allocation_strategy", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.allocation_strategy = FLAGS_allocation_strategy;
    }
    if ((google::GetCommandLineFlagInfo("cross_host_replica_mode", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.cross_host_replica_mode = FLAGS_cross_host_replica_mode;
    }
    if ((google::GetCommandLineFlagInfo("ec_min_stripe_width", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.ec_min_stripe_width = FLAGS_ec_min_stripe_width;
    }
    if ((google::GetCommandLineFlagInfo("ec_rebuild_read_bytes_per_host",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.ec_rebuild_read_bytes_per_host =
            FLAGS_ec_rebuild_read_bytes_per_host;
    }
    if ((google::GetCommandLineFlagInfo("ec_fault_domain", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.ec_fault_domain = FLAGS_ec_fault_domain;
    }
    if ((google::GetCommandLineFlagInfo("enable_http_metadata_server", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.enable_http_metadata_server =
            FLAGS_enable_http_metadata_server;
    }
    if ((google::GetCommandLineFlagInfo("http_metadata_server_port", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.http_metadata_server_port =
            FLAGS_http_metadata_server_port;
    }
    if ((google::GetCommandLineFlagInfo("http_metadata_server_host", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.http_metadata_server_host =
            FLAGS_http_metadata_server_host;
    }
    if ((google::GetCommandLineFlagInfo("pod_name", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.pod_name = FLAGS_pod_name;
    }
    if ((google::GetCommandLineFlagInfo("pod_namespace", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.pod_namespace = FLAGS_pod_namespace;
    }
    if ((google::GetCommandLineFlagInfo("enable_metadata_cleanup_on_timeout",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.enable_metadata_cleanup_on_timeout =
            FLAGS_enable_metadata_cleanup_on_timeout;
    }
    if ((google::GetCommandLineFlagInfo("put_start_discard_timeout_sec",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.put_start_discard_timeout_sec =
            FLAGS_put_start_discard_timeout_sec;
    }
    if ((google::GetCommandLineFlagInfo("put_start_release_timeout_sec",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.put_start_release_timeout_sec =
            FLAGS_put_start_release_timeout_sec;
    }
    if ((google::GetCommandLineFlagInfo("enable_disk_eviction", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.enable_disk_eviction = FLAGS_enable_disk_eviction;
    }
    if ((google::GetCommandLineFlagInfo("quota_bytes", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.quota_bytes = FLAGS_quota_bytes;
    }
    if ((google::GetCommandLineFlagInfo("enable_multi_tenants", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.enable_multi_tenants = FLAGS_enable_multi_tenants;
    }
    if ((google::GetCommandLineFlagInfo("tenant_quota_connector_type", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.tenant_quota_connector_type =
            FLAGS_tenant_quota_connector_type;
    }
    if ((google::GetCommandLineFlagInfo("tenant_quota_connector_uri", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.tenant_quota_connector_uri =
            FLAGS_tenant_quota_connector_uri;
    }
    if ((google::GetCommandLineFlagInfo("max_total_finished_tasks", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.max_total_finished_tasks = FLAGS_max_total_finished_tasks;
    }
    if ((google::GetCommandLineFlagInfo("max_total_pending_tasks", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.max_total_pending_tasks = FLAGS_max_total_pending_tasks;
    }
    if ((google::GetCommandLineFlagInfo("max_total_processing_tasks", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.max_total_processing_tasks =
            FLAGS_max_total_processing_tasks;
    }
    if ((google::GetCommandLineFlagInfo("pending_task_timeout_sec", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.pending_task_timeout_sec = FLAGS_pending_task_timeout_sec;
    }
    if ((google::GetCommandLineFlagInfo("processing_task_timeout_sec", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.processing_task_timeout_sec =
            FLAGS_processing_task_timeout_sec;
    }
    if ((google::GetCommandLineFlagInfo("max_retry_attempts", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.max_retry_attempts = FLAGS_max_retry_attempts;
    }
    if ((google::GetCommandLineFlagInfo("enable_snapshot", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.enable_snapshot = FLAGS_enable_snapshot;
    }
    if ((google::GetCommandLineFlagInfo("enable_snapshot_restore", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.enable_snapshot_restore = FLAGS_enable_snapshot_restore;
    }
    if ((google::GetCommandLineFlagInfo("snapshot_interval_seconds", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.snapshot_interval_seconds =
            FLAGS_snapshot_interval_seconds;
    }
    if ((google::GetCommandLineFlagInfo("snapshot_child_timeout_seconds",
                                        &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.snapshot_child_timeout_seconds =
            FLAGS_snapshot_child_timeout_seconds;
    }
    if ((google::GetCommandLineFlagInfo("snapshot_retention_count", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.snapshot_retention_count = FLAGS_snapshot_retention_count;
    }
    if ((google::GetCommandLineFlagInfo("snapshot_backup_dir", &info) &&
         !info.is_default) ||
        !conf_set) {
        master_config.snapshot_backup_dir = FLAGS_snapshot_backup_dir;
    }
    bool use_snapshot_object_store_flag = false;
    bool use_snapshot_payload_store_flag = false;
    bool use_snapshot_payload_backend_flag = false;
    if (google::GetCommandLineFlagInfo("snapshot_object_store_type", &info) &&
        !info.is_default) {
        use_snapshot_object_store_flag = true;
    }
    if (google::GetCommandLineFlagInfo("snapshot_payload_store_type", &info) &&
        !info.is_default) {
        use_snapshot_payload_store_flag = true;
    }
    if (google::GetCommandLineFlagInfo("snapshot_payload_backend_type",
                                       &info) &&
        !info.is_default) {
        use_snapshot_payload_backend_flag = true;
    }
    if (use_snapshot_object_store_flag) {
        master_config.snapshot_object_store_type =
            FLAGS_snapshot_object_store_type;
    } else if (use_snapshot_payload_store_flag) {
        LOG(WARNING) << "--snapshot_payload_store_type is deprecated; use "
                     << "--snapshot_object_store_type instead";
        master_config.snapshot_object_store_type =
            FLAGS_snapshot_payload_store_type;
    } else if (use_snapshot_payload_backend_flag) {
        LOG(WARNING) << "--snapshot_payload_backend_type is deprecated; use "
                     << "--snapshot_object_store_type instead";
        master_config.snapshot_object_store_type =
            FLAGS_snapshot_payload_backend_type;
    } else if (!conf_set) {
        master_config.snapshot_object_store_type =
            FLAGS_snapshot_object_store_type;
    }
    bool use_snapshot_catalog_store_flag = false;
    bool use_snapshot_catalog_backend_flag = false;
    if (google::GetCommandLineFlagInfo("snapshot_catalog_store_type", &info) &&
        !info.is_default) {
        use_snapshot_catalog_store_flag = true;
    }
    if (google::GetCommandLineFlagInfo("snapshot_catalog_backend_type",
                                       &info) &&
        !info.is_default) {
        use_snapshot_catalog_backend_flag = true;
    }
    if (use_snapshot_catalog_store_flag) {
        master_config.snapshot_catalog_store_type =
            FLAGS_snapshot_catalog_store_type;
    } else if (use_snapshot_catalog_backend_flag) {
        LOG(WARNING) << "--snapshot_catalog_backend_type is deprecated; use "
                     << "--snapshot_catalog_store_type instead";
        master_config.snapshot_catalog_store_type =
            FLAGS_snapshot_catalog_backend_type;
    } else if (!conf_set) {
        master_config.snapshot_catalog_store_type =
            FLAGS_snapshot_catalog_store_type;
    }
    bool use_snapshot_catalog_store_connstring_flag = false;
    bool use_snapshot_catalog_backend_connstring_flag = false;
    if (google::GetCommandLineFlagInfo("snapshot_catalog_store_connstring",
                                       &info) &&
        !info.is_default) {
        use_snapshot_catalog_store_connstring_flag = true;
    }
    if (google::GetCommandLineFlagInfo("snapshot_catalog_backend_connstring",
                                       &info) &&
        !info.is_default) {
        use_snapshot_catalog_backend_connstring_flag = true;
    }
    if (use_snapshot_catalog_store_connstring_flag) {
        master_config.snapshot_catalog_store_connstring =
            FLAGS_snapshot_catalog_store_connstring;
    } else if (use_snapshot_catalog_backend_connstring_flag) {
        LOG(WARNING)
            << "--snapshot_catalog_backend_connstring is deprecated; use "
            << "--snapshot_catalog_store_connstring instead";
        master_config.snapshot_catalog_store_connstring =
            FLAGS_snapshot_catalog_backend_connstring;
    } else if (!conf_set) {
        master_config.snapshot_catalog_store_connstring =
            FLAGS_snapshot_catalog_store_connstring;
    }
}

// Function to start HTTP metadata server
std::unique_ptr<mooncake::HttpMetadataServer> StartHttpMetadataServer(
    int port, const std::string& host) {
    LOG(INFO) << "Starting C++ HTTP metadata server on " << host << ":" << port;

    try {
        auto server =
            std::make_unique<mooncake::HttpMetadataServer>(port, host);
        server->start();

        // Check if server started successfully
        if (server->is_running()) {
            LOG(INFO) << "C++ HTTP metadata server started successfully";
            return server;
        } else {
            LOG(ERROR) << "Failed to start C++ HTTP metadata server";
            return nullptr;
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to start C++ HTTP metadata server: " << e.what();
        return nullptr;
    }
}

namespace {

// A Simple HA master. The replication listener (peer probe, checkpoint and
// WAL pull) is open in both roles and the client RPC listener only while this
// node serves, so a standby has no client RPC listener, as with the existing
// HA.
int RunSimpleHAMaster(const mooncake::MasterConfig& master_config,
                      mooncake::HttpMetadataServer* metadata_server_ptr,
                      const std::string& http_metadata_remote_url) {
    using mooncake::ha::MasterRuntimeState;
    using mooncake::ha::simple_ha::SimpleHARpcListener;

    // version is not used without the existing HA, just pass a dummy value
    mooncake::ViewVersionId version = 0;
    auto wrapped_master_service =
        std::make_shared<mooncake::WrappedMasterService>(
            mooncake::WrappedMasterServiceConfig(master_config, version),
            metadata_server_ptr, http_metadata_remote_url);
    mooncake::MasterAdminServer admin_server(
        static_cast<uint16_t>(master_config.metrics_port),
        master_config.enable_metric_reporting, master_config.metrics_host);
    if (!admin_server.Start()) {
        LOG(ERROR) << "Failed to start master admin server";
        return 1;
    }
    admin_server.SetServiceDelegate(wrapped_master_service);
    // The admin plane serves only while this node leads, as it does for the
    // existing HA.
    admin_server.SetRuntimeState(MasterRuntimeState::kStandby);
    admin_server.SetServiceAvailable(false);

    SimpleHARpcListener::Options options;
    options.thread_num = master_config.rpc_thread_num;
    options.address = master_config.rpc_address;
    options.port = static_cast<uint16_t>(master_config.rpc_port);
    options.conn_timeout =
        std::chrono::seconds(master_config.rpc_conn_timeout_seconds);
    options.tcp_no_delay = master_config.rpc_enable_tcp_no_delay;
    const char* protocol = std::getenv("MC_RPC_PROTOCOL");
    const bool rdma = protocol && std::string_view(protocol) == "rdma";
    SimpleHARpcListener client_listener(
        "client RPC", options,
        [&wrapped_master_service, rdma](coro_rpc::coro_rpc_server& server) {
            if (rdma) {
                server.init_ibv();
            }
            mooncake::RegisterClientRpcService(server, *wrapped_master_service);
        });
    // TCP only: the peer's probe and sync clients connect over TCP.
    options.port =
        static_cast<uint16_t>(master_config.simple_ha.replication_port);
    SimpleHARpcListener replication_listener(
        "replication", options,
        [&wrapped_master_service](coro_rpc::coro_rpc_server& server) {
            mooncake::RegisterSimpleHAReplicationRpcService(
                server, *wrapped_master_service);
        });
    if (!replication_listener.Start()) {
        return 1;
    }

    std::atomic<bool> client_listener_failed{false};
    // Declared after the listeners and admin_server so it is destroyed first:
    // its listener uses them.
    auto simple_ha_node =
        std::make_unique<mooncake::ha::simple_ha::SimpleHANode>(
            master_config.simple_ha,
            wrapped_master_service->GetMasterService());
    auto on_serving_change = [&](bool serving) {
        if (serving) {
            wrapped_master_service->AcceptBatchExistRequests();
        }
        if (serving && !client_listener.Start()) {
            // As with the existing HA, a master that cannot open its RPC port
            // exits.
            client_listener_failed.store(true);
            return;
        }
        if (!serving) {
            // The queued requests that carry their keys hold connections of
            // the listener: answer them before it goes.
            wrapped_master_service->GetMasterService().RefuseKeyedRequests();
            wrapped_master_service->RefuseBatchExistRequests();
            client_listener.Stop();
        }
        admin_server.SetServiceAvailable(serving);
    };
    simple_ha_node->SetServingStateListener(std::move(on_serving_change));
    // /ha_status, /role and /health report the Simple HA state with the
    // existing HA states (serving, candidate, catching_up, standby).
    simple_ha_node->SetRuntimeStateListener(
        [&admin_server](MasterRuntimeState state) {
            admin_server.SetRuntimeState(state);
        });
    // /leader and /health report the observed leader, as with the existing HA.
    simple_ha_node->SetLeaderViewListener(
        [&admin_server](const std::optional<mooncake::ha::MasterView>& view) {
            admin_server.SetObservedLeader(view);
        });
    if (!simple_ha_node->Start()) {
        LOG(FATAL) << "Failed to start Simple HA node";
        return 1;
    }

    static std::atomic<bool> shutdown_requested{false};
    auto signal_handler = [](int /* signum */) {
        shutdown_requested.store(true);
    };
    std::signal(SIGINT, signal_handler);
    std::signal(SIGTERM, signal_handler);

    bool listener_exited = false;
    while (!shutdown_requested.load() && !client_listener_failed.load()) {
        if (replication_listener.exited() || client_listener.exited()) {
            listener_exited = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    // Stops serving, which closes the client RPC listener, and releases
    // leadership to the peer.
    simple_ha_node->Stop();
    // Normally done as serving stops; again for a listener that quit while
    // serving. The queued requests hold connections of the listener.
    wrapped_master_service->RefuseBatchExistRequests();
    client_listener.Stop();
    replication_listener.Stop();

    if (client_listener_failed.load()) {
        LOG(ERROR) << "Failed to open the client RPC listener";
        return 1;
    }
    if (listener_exited) {
        LOG(ERROR) << "Master RPC listener stopped";
        return 1;
    }
    LOG(INFO) << "Shutdown signal received, exiting gracefully";
    return 0;
}

}  // namespace

int main(int argc, char* argv[]) {
    mooncake::init_ylt_log_level();
    // Initialize gflags
    gflags::SetVersionString(mooncake::MOONCAKE_DISPLAY_VERSION);
    // An unknown flag (one of another version): logged below, not fatal.
    const auto unknown_flags = mooncake::DropUnknownFlags(&argc, argv);
    gflags::ParseCommandLineFlags(&argc, &argv, true);

    if (!FLAGS_log_dir.empty()) {
        google::InitGoogleLogging(argv[0]);
        // Merge all master logs into a single journal file in --log_dir,
        // reusing glog: every record is already written to its own severity
        // file and all lower ones, so the INFO sink is a complete journal.
        // Disable the higher-severity files so everything lands in one file.
        const std::string log_base = FLAGS_log_dir + "/mooncake_master.";
        google::SetLogDestination(google::GLOG_INFO, log_base.c_str());
        google::SetLogDestination(google::GLOG_WARNING, "");
        google::SetLogDestination(google::GLOG_ERROR, "");
        google::SetLogDestination(google::GLOG_FATAL, "");
        google::SetLogSymlink(google::GLOG_INFO, "mooncake_master");
    }
    LOG(INFO) << "mooncake_master version "
              << mooncake::MOONCAKE_DISPLAY_VERSION << ", commit "
              << mooncake::MOONCAKE_GIT_COMMIT;
    for (const auto& flag : unknown_flags) {
        // The first Simple HA release's peer address flags are gone: such a
        // command line (often without --enable_ha) would otherwise start
        // with no HA at all.
        const std::string name = mooncake::UnknownFlagName(flag);
        if (name == "simple_ha_peer_address" ||
            name == "simple_ha_peer_replication_address") {
            LOG(FATAL) << "--" << name
                       << " was removed: the Simple HA peer is found through "
                          "its etcd presence key. Remove it, and set "
                          "--enable_ha=true to run Simple HA";
            return 1;
        }
        LOG(WARNING) << "Unknown flag " << flag << ", ignored";
    }

    // Initialize the master configuration
    mooncake::MasterConfig master_config;
    std::string conf_path = FLAGS_config_path;
    // memory_numa_nodes from the config file, if set there.
    std::optional<std::string> file_memory_numa_nodes;
    if (!conf_path.empty()) {
        mooncake::DefaultConfig default_config;
        default_config.SetPath(conf_path);
        try {
            default_config.Load();
        } catch (const std::exception& e) {
            LOG(FATAL) << "Failed to initialize default config: " << e.what();
            return 1;
        }
        if (default_config.Contains("memory_numa_nodes")) {
            std::string value;
            default_config.GetString("memory_numa_nodes", &value, "");
            file_memory_numa_nodes = std::move(value);
        }
        InitMasterConf(default_config, master_config);
        // The first Simple HA release's peer address keys are gone: such a
        // configuration (often without enable_ha) would otherwise start with
        // no HA at all. Rejected, as on the command line.
        for (const char* removed :
             {"simple_ha_peer_address", "simple_ha_peer_replication_address"}) {
            if (default_config.Contains(removed)) {
                LOG(FATAL) << conf_path << " sets " << removed
                           << ", which was removed: the Simple HA peer is "
                              "found through its etcd presence key. Remove it, "
                              "and set enable_ha: true to run Simple HA";
                return 1;
            }
        }
        LoadConfigFromCmdline(master_config, &default_config);
        for (const auto& key : default_config.UnreadKeys()) {
            LOG(WARNING) << conf_path << ": unknown config " << key
                         << ", ignored";
        }
    } else {
        LoadConfigFromCmdline(master_config, nullptr);
    }
    // Explicit flag > config file > MC_STORE_MEMORY_NUMA_NODES > default.
    // Before any service thread starts, so that every thread inherits it.
    if (!mooncake::ApplyProcessMemoryNumaPolicy(mooncake::GetMemoryNumaSetting(
            file_memory_numa_nodes, conf_path))) {
        LOG(FATAL) << "Invalid NUMA memory policy setting";
        return 1;
    }
    ResolveRpcAddressFromInterfaceOrDie(master_config);
    FinalizeSimpleHAConfig(master_config);
    {
        auto simple_ha_compatibility =
            mooncake::ha::simple_ha::ValidateSimpleHACompatibility(
                master_config.simple_ha, master_config.enable_ha,
                master_config.enable_oplog, master_config.memory_allocator);
        if (!simple_ha_compatibility) {
            LOG(FATAL) << simple_ha_compatibility.error();
            return 1;
        }
        auto simple_ha_validation =
            mooncake::ha::simple_ha::ValidateSimpleHAConfig(
                master_config.simple_ha);
        if (!simple_ha_validation) {
            LOG(FATAL) << simple_ha_validation.error();
            return 1;
        }
        if (master_config.simple_ha.enable) {
            const uint32_t replication_port =
                master_config.simple_ha.replication_port;
            if (replication_port == master_config.rpc_port ||
                replication_port == master_config.metrics_port) {
                LOG(FATAL) << "simple_ha_replication_port " << replication_port
                           << " must differ from rpc_port and metrics_port "
                              "(it defaults to rpc_port + 1); set it "
                              "explicitly";
                return 1;
            }
            LOG(INFO) << "Simple HA enabled: local_address="
                      << master_config.simple_ha.local_address
                      << ", replication_address="
                      << master_config.simple_ha.LocalReplicationAddress()
                      << ", cluster_id=" << master_config.simple_ha.cluster_id
                      << ", wal_slots=" << master_config.simple_ha.wal_slots
                      << ", wal_max_bytes="
                      << master_config.simple_ha.wal_max_bytes;
        }
    }

    // Fall back to environment variables for pod identity (K8s Downward API)
    if (master_config.pod_name.empty()) {
        const char* env = std::getenv("POD_NAME");
        if (env) master_config.pod_name = env;
    }
    if (master_config.pod_namespace.empty()) {
        const char* env = std::getenv("POD_NAMESPACE");
        if (env) master_config.pod_namespace = env;
    }

    const std::string ha_backend_connstring =
        ResolveHABackendConnstring(master_config);
    if (master_config.enable_ha && ha_backend_connstring.empty()) {
        LOG(FATAL) << "HA backend connection string must be set when "
                   << "enable_ha is true, backend_type="
                   << master_config.ha_backend_type
                   << ". Only backend_type=etcd may fall back to "
                   << "etcd_endpoints";
        return 1;
    }
    if (master_config.enable_oplog && !master_config.enable_ha) {
        LOG(FATAL) << "enable_oplog requires enable_ha=true";
        return 1;
    }
    if (master_config.enable_oplog && master_config.ha_backend_type != "etcd") {
        LOG(FATAL) << "enable_oplog currently requires ha_backend_type=etcd";
        return 1;
    }
    if (!master_config.enable_ha && !master_config.simple_ha.enable &&
        (!ha_backend_connstring.empty() ||
         !master_config.etcd_endpoints.empty())) {
        LOG(WARNING)
            << "HA backend connection string is set but will not be used in "
            << "non-HA mode";
    }
    if (!master_config.ha_backend_connstring.empty() &&
        !master_config.etcd_endpoints.empty() &&
        master_config.ha_backend_connstring != master_config.etcd_endpoints) {
        LOG(WARNING) << "Both ha_backend_connstring and etcd_endpoints are "
                     << "set. Using ha_backend_connstring="
                     << master_config.ha_backend_connstring
                     << " for HA coordinator setup";
    }
    if (master_config.memory_allocator != "cachelib" &&
        master_config.memory_allocator != "offset") {
        LOG(FATAL) << "Invalid memory allocator: "
                   << master_config.memory_allocator
                   << ", must be 'cachelib' or 'offset'";
        return 1;
    }
    // A configuration error, not an unmet condition of the mode: the
    // service would otherwise run without it.
    if (auto ec_error = mooncake::CheckEcConfig(master_config)) {
        LOG(FATAL) << "Invalid EC configuration: " << *ec_error;
        return 1;
    }
    // client-state.md 3.1: a client expires before it can be called
    // sub-healthy at or past client_ttl, so the threshold must sit below it.
    // 0 would fence every client at the first monitor round without a ping.
    if (master_config.client_heartbeat_lost_ms == 0) {
        LOG(FATAL) << "client_heartbeat_lost_ms must be > 0: to turn "
                      "sub-healthy fencing off, set it at or above client_ttl ("
                   << master_config.client_live_ttl_sec << " s)";
        return 1;
    }
    if (master_config.client_live_ttl_sec > 0 &&
        master_config.client_heartbeat_lost_ms >=
            static_cast<uint64_t>(master_config.client_live_ttl_sec) * 1000) {
        LOG(WARNING)
            << "client_heartbeat_lost_ms="
            << master_config.client_heartbeat_lost_ms
            << " >= client_ttl=" << master_config.client_live_ttl_sec
            << " s: a client expires before it can be sub-healthy, so no "
               "memory segment is ever fenced (sub-healthy fencing off)";
    }

    const char* value = std::getenv("MC_RPC_PROTOCOL");
    std::string protocol = "tcp";
    if (value && std::string_view(value) == "rdma") {
        protocol = "rdma";
    }

    // enable_metadata_cleanup_on_timeout requires a reachable HTTP metadata
    // server. Two topologies are supported:
    //   1) Co-located: enable_http_metadata_server=true -> the master cleans
    //      up via the in-process server (no network overhead).
    //   2) Separately deployed: the master derives the metadata server address
    //      from the cluster's existing configuration
    //      (MOONCAKE_TE_META_DATA_SERVER, or MOONCAKE_CONFIG_PATH json's
    //      "metadata_server") and cleans up via HTTP DELETE. Only http(s)
    //      endpoints are supported for now (etcd/redis left for future work).
    // If neither is available, cleanup is disabled with a warning so the main
    // process is never affected.
    std::string http_metadata_remote_url;
    if (master_config.enable_metadata_cleanup_on_timeout &&
        !master_config.enable_http_metadata_server) {
        std::string derived = ResolveMetadataServerForCleanup();
        if (derived.rfind("http://", 0) == 0 ||
            derived.rfind("https://", 0) == 0) {
            http_metadata_remote_url = std::move(derived);
            LOG(INFO) << "enable_metadata_cleanup_on_timeout: HTTP metadata "
                         "server is deployed separately; cleanup will target "
                      << http_metadata_remote_url;
        } else {
            LOG(WARNING)
                << "enable_metadata_cleanup_on_timeout is set to true but "
                   "enable_http_metadata_server is false and no HTTP metadata "
                   "server address could be derived from the cluster config "
                   "(set "
                   "MOONCAKE_TE_META_DATA_SERVER=http://host:port/metadata "
                   "or MOONCAKE_CONFIG_PATH). Disabling metadata cleanup on "
                   "timeout.";
            master_config.enable_metadata_cleanup_on_timeout = false;
        }
    }

    LOG(INFO)
        << "Master service started on port " << master_config.rpc_port
        << ", max_threads=" << master_config.rpc_thread_num
        << ", enable_metric_reporting=" << master_config.enable_metric_reporting
        << ", metrics_port=" << master_config.metrics_port
        << ", metrics_host=" << master_config.metrics_host
        << ", default_kv_lease_ttl=" << master_config.default_kv_lease_ttl
        << ", default_kv_soft_pin_ttl=" << master_config.default_kv_soft_pin_ttl
        << ", max_kv_soft_pin_ttl=" << master_config.max_kv_soft_pin_ttl
        << ", allow_evict_soft_pinned_objects="
        << master_config.allow_evict_soft_pinned_objects
        << ", eviction_ratio=" << master_config.eviction_ratio
        << ", eviction_high_watermark_ratio="
        << master_config.eviction_high_watermark_ratio
        << ", eviction_low_watermark_ratio="
        << master_config.eviction_low_watermark_ratio
        << ", mem_evict_shards_per_round="
        << master_config.mem_evict_shards_per_round
        << ", unmount_cleanup_shards_per_round="
        << master_config.unmount_cleanup_shards_per_round
        << ", enable_ha=" << master_config.enable_ha
        << ", simple_ha=" << master_config.simple_ha.enable
        << ", enable_oplog=" << master_config.enable_oplog
        << ", enable_offload=" << master_config.enable_offload
        << ", enable_kv_events=" << master_config.enable_kv_events
        << ", kv_events_bind_endpoint=" << master_config.kv_events_bind_endpoint
        << ", kv_events_backend_id=" << master_config.kv_events_backend_id
        << ", offload_on_evict=" << master_config.offload_on_evict
        << ", skip_offload_key_suffixes="
        << master_config.skip_offload_key_suffixes
        << ", enable_global_lru_eviction="
        << master_config.enable_global_lru_eviction
        << ", memory_eviction_batch_window_sec="
        << master_config.memory_eviction_batch_window_sec
        << ", memory_eviction_threads=" << master_config.memory_eviction_threads
        << ", memory_eviction_max_objects_per_lock="
        << master_config.memory_eviction_max_objects_per_lock
        << ", cross_host_replica_mode=" << master_config.cross_host_replica_mode
        << ", ec_min_stripe_width=" << master_config.ec_min_stripe_width
        << ", ec_rebuild_read_bytes_per_host="
        << master_config.ec_rebuild_read_bytes_per_host
        << ", ec_fault_domain=" << master_config.ec_fault_domain
        << ", offload_force_evict=" << master_config.offload_force_evict
        << ", evict_disk_if_idle=" << master_config.evict_disk_if_idle
        << ", offloading_queue_limit=" << master_config.offloading_queue_limit
        << ", mem1_ssd2_drop_queue_limit="
        << master_config.mem1_ssd2_drop_queue_limit
        << ", offload_cap_ratio=" << master_config.offload_cap_ratio
        << ", ha_backend_type=" << master_config.ha_backend_type
        << ", ha_backend_connstring=" << ha_backend_connstring
        << ", etcd_endpoints=" << master_config.etcd_endpoints
        << ", client_ttl=" << master_config.client_live_ttl_sec
        << ", client_delist_s=" << master_config.client_delist_s
        << ", client_heartbeat_lost_ms="
        << master_config.client_heartbeat_lost_ms
        << ", rpc_thread_num=" << master_config.rpc_thread_num
        << ", rpc_port=" << master_config.rpc_port
        << ", rpc_address=" << master_config.rpc_address
        << ", rpc_interface=" << master_config.rpc_interface
        << ", rpc_conn_timeout_seconds="
        << master_config.rpc_conn_timeout_seconds
        << ", rpc_enable_tcp_no_delay=" << master_config.rpc_enable_tcp_no_delay
        << ", batch_exist_max_inline_keys="
        << master_config.batch_exist_max_inline_keys
        << ", batch_exist_queue_timeout_ms="
        << master_config.batch_exist_queue_timeout_ms
        << ", rpc protocol=" << protocol
        << ", cluster_id=" << master_config.cluster_id
        << ", root_fs_dir=" << master_config.root_fs_dir
        << ", global_file_segment_size="
        << master_config.global_file_segment_size
        << ", memory_allocator=" << master_config.memory_allocator
        << ", enable_http_metadata_server="
        << master_config.enable_http_metadata_server
        << ", http_metadata_server_port="
        << master_config.http_metadata_server_port
        << ", http_metadata_server_host="
        << master_config.http_metadata_server_host
        << ", enable_metadata_cleanup_on_timeout="
        << master_config.enable_metadata_cleanup_on_timeout
        << ", put_start_discard_timeout_sec="
        << master_config.put_start_discard_timeout_sec
        << ", put_start_release_timeout_sec="
        << master_config.put_start_release_timeout_sec
        << ", max_total_finished_tasks="
        << master_config.max_total_finished_tasks
        << ", max_total_pending_tasks=" << master_config.max_total_pending_tasks
        << ", max_total_processing_tasks="
        << master_config.max_total_processing_tasks
        << ", pending_task_timeout_sec="
        << master_config.pending_task_timeout_sec
        << ", processing_task_timeout_sec="
        << master_config.processing_task_timeout_sec
        << ", enable_snapshot=" << master_config.enable_snapshot
        << ", enable_snapshot_restore=" << master_config.enable_snapshot_restore
        << ", snapshot_interval_seconds="
        << master_config.snapshot_interval_seconds
        << ", snapshot_backup_dir=" << master_config.snapshot_backup_dir
        << ", snapshot_object_store_type="
        << master_config.snapshot_object_store_type
        << ", snapshot_catalog_store_type="
        << master_config.snapshot_catalog_store_type
        << ", snapshot_retention_count="
        << master_config.snapshot_retention_count
        << ", max_retry_attempts=" << master_config.max_retry_attempts
        << ", enable_cxl=" << master_config.enable_cxl
        << ", cxl_path=" << master_config.cxl_path
        << ", cxl_size=" << master_config.cxl_size;

    // Start HTTP metadata server if enabled
    std::unique_ptr<mooncake::HttpMetadataServer> http_metadata_server;
    if (master_config.enable_http_metadata_server) {
        http_metadata_server =
            StartHttpMetadataServer(master_config.http_metadata_server_port,
                                    master_config.http_metadata_server_host);

        if (!http_metadata_server) {
            LOG(FATAL) << "Failed to start HTTP metadata server";
            return 1;
        }

        // Give the server some time to start
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    // Metadata cleanup on client timeout (used by both the HA and non-HA
    // paths): prefer the co-located in-process server, else the separate URL.
    mooncake::HttpMetadataServer* metadata_server_ptr = nullptr;
    if (master_config.enable_metadata_cleanup_on_timeout &&
        master_config.enable_http_metadata_server) {
        metadata_server_ptr = http_metadata_server.get();
    }

    if (master_config.enable_ha) {
        mooncake::MasterServiceSupervisorConfig supervisor_config{
            master_config};
        supervisor_config.http_metadata_server = metadata_server_ptr;
        supervisor_config.http_metadata_remote_url = http_metadata_remote_url;
        mooncake::ha::MasterServiceSupervisor supervisor(supervisor_config);
        return supervisor.Start();
    } else if (master_config.simple_ha.enable) {
        return RunSimpleHAMaster(master_config, metadata_server_ptr,
                                 http_metadata_remote_url);
    } else {
        // version is not used in non-HA mode, just pass a dummy value
        mooncake::ViewVersionId version = 0;
        coro_rpc::coro_rpc_server server(
            master_config.rpc_thread_num, master_config.rpc_port,
            master_config.rpc_address,
            std::chrono::seconds(master_config.rpc_conn_timeout_seconds),
            master_config.rpc_enable_tcp_no_delay);
        const char* value = std::getenv("MC_RPC_PROTOCOL");
        if (value && std::string_view(value) == "rdma") {
            server.init_ibv();
        }
        auto wrapped_master_service =
            std::make_shared<mooncake::WrappedMasterService>(
                mooncake::WrappedMasterServiceConfig(master_config, version),
                metadata_server_ptr, http_metadata_remote_url);
        mooncake::MasterAdminServer admin_server(
            static_cast<uint16_t>(master_config.metrics_port),
            master_config.enable_metric_reporting, master_config.metrics_host);
        if (!admin_server.Start()) {
            LOG(ERROR) << "Failed to start master admin server";
            return 1;
        }
        admin_server.SetRuntimeState(
            mooncake::ha::MasterRuntimeState::kServing);
        admin_server.SetServiceDelegate(wrapped_master_service);
        admin_server.SetServiceAvailable(true);

        mooncake::RegisterRpcService(server, *wrapped_master_service);

        static std::atomic<bool> shutdown_requested{false};
        auto signal_handler = [](int /* signum */) {
            shutdown_requested.store(true);
        };
        std::signal(SIGINT, signal_handler);
        std::signal(SIGTERM, signal_handler);

        int server_result = 0;
        std::atomic<bool> server_done{false};
        std::thread server_thread([&server, &server_result, &server_done]() {
            server_result = server.start();
            server_done.store(true);
        });

        while (!shutdown_requested.load() && !server_done.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }

        server.stop();
        server_thread.join();

        if (shutdown_requested.load()) {
            LOG(INFO) << "Shutdown signal received, exiting gracefully";
            return 0;
        }
        return server_result;
    }
}
