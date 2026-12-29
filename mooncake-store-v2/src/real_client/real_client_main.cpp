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

// mooncake_client_v2: the 2.0 real client (real-client.md). It registers
// the memory engine's segment and the local engine (--local_engine_path,
// this host's SSD tier) with today's master and serves today's dummy
// clients (sglang) on --port. The memory engine runs in this process, with
// a segment of --global_segment_size as 1.x's (the default, and what goes
// to prod first), or in its own process (--memory_engine_socket, which it
// connects to); that one keeps its segment, and the master its
// registration, until this real client is back (same client id, kept under
// --local_engine_path). 1.x's command line and environment run as they are:
// 1.x's SSD tier settings are taken from its variables when their flags are
// not given, the rest of 1.x's flags and variables are logged and ignored
// (real-client.md 3.5).
// SIGTERM or SIGINT: stop.
#include <signal.h>
#include <unistd.h>

#include <cstdlib>

#include <cstdio>
#include <string>
#include <tuple>
#include <vector>

#include <gflags/gflags.h>
#include <glog/logging.h>

#include "mooncake_v2/common/version.h"
#include "mooncake_v2/common/ylt_log.h"
#include "mooncake_v2/legacy_master/master_client.h"
#include "mooncake_v2/real_client/command_line.h"
#include "mooncake_v2/real_client/real_client.h"
#include "common.h"  // transfer engine: getHostNameWithoutPort
#include "config.h"  // transfer engine: globalConfig
#include "transfer_engine.h"

DEFINE_string(master_server_address, "",
              "This host's cluster's master, as 1.x: host:port, or "
              "etcd://ep1,ep2 for its Simple HA leader");
DEFINE_string(cluster_id, "",
              "This host's cluster (its etcd namespace); empty: "
              "$MC_STORE_CLUSTER_ID or mooncake_cluster, as 1.x");
DEFINE_string(root_master_address, "",
              "The root cluster's etcd (etcd://ep1,ep2), which holds the "
              "vnode table, when this cluster is a member of another's "
              "(master-router.md 2); empty: this cluster is the root");
DEFINE_string(root_cluster_id, "",
              "The root cluster's id, with --root_master_address");
DEFINE_string(host, "", "This host as peers reach it (1.x local_hostname)");
DEFINE_int32(port, 50052, "Port dummy clients call (1.x --port)");
DEFINE_string(tenant_id, "default", "Tenant of the objects (1.x --tenant_id)");
DEFINE_string(memory_engine_socket, "",
              "Unix socket the memory engine (its own process) connects to");
DEFINE_string(global_segment_size, "4 GB",
              "The memory engine in this process (unless "
              "--memory_engine_socket): its segment's size, as 1.x writes it "
              "(\"4 GB\", \"512MB\", bytes)");
DEFINE_string(numa_nodes, "", "In-process memory engine: NUMA nodes");
DEFINE_string(protocol, "rdma", "Transfers: rdma or tcp");
DEFINE_string(device_names, "", "RDMA devices, comma separated");
DEFINE_uint64(grace_ms, 2000,
              "In-process memory engine: how long the master gets at exit");
DEFINE_string(local_engine_path, "",
              "Local engine directory: the instance id and the SSD data; "
              "empty: in memory, a new client id at every start, no SSD tier");
DEFINE_uint64(local_engine_capacity_gb, 1, "Local engine capacity in GiB");
DEFINE_string(local_engine_eviction_order, "lru",
              "Which buckets the local engine evicts first: lru (oldest read "
              "or write of any of their values, as 1.x in prod) or fifo "
              "(oldest write) (local-engine.md 3)");
DEFINE_double(local_engine_high_watermark, 0.9,
              "Local engine: eviction starts once the values held are over "
              "this fraction of the capacity (local-engine.md 3)");
DEFINE_double(local_engine_low_watermark, 0.8,
              "Local engine: an eviction goes on down to this fraction of "
              "the capacity; at most --local_engine_high_watermark. The "
              "closer to it, the fuller the disk stays and the less each "
              "eviction takes");
DEFINE_uint64(local_engine_bucket_max_mb, 128,
              "Local engine: most MiB of values in one bucket file "
              "(local-engine.md 4.2)");
DEFINE_uint64(local_engine_bucket_max_keys, 250,
              "Local engine: most values in one bucket file. Buckets are "
              "evicted and kept by lru whole; those on disk keep their size");
DEFINE_bool(enable_offloading, true,
            "Take the master's offload tasks (1.x enable_offloading)");
DEFINE_uint32(offload_heartbeat_s, 10,
              "Disk tier heartbeat: offload, promotion, remove-all (1.x)");
DEFINE_bool(remote_push, true,
            "Reads of other hosts' disks: ask the owner to push the values "
            "into our memory when it can; false always pulls (as 1.x by "
            "default)");
DEFINE_string(read_coalesce, "on",
              "Coalescing this host's concurrent SSD reads "
              "(mooncake-2.0/read-coalescing.md 3.4, 3.5): off, observe "
              "(count overlap only), or on (whole-batch coalescing, default)");
#ifdef MOONCAKE_ENABLE_TEST_FAILPOINTS
DEFINE_string(peer_clock_skew_for_testing, "",
              "Tests only: <ms>[@<s>] added to the wall clock of pushed "
              "reads' deadlines (mooncake-2.0/push-deadline.md), from s "
              "seconds after the start on (0 without @); nothing else sees "
              "it. Empty: none");
#endif
DEFINE_uint64(staging_mb, 256,
              "Buffer that other hosts' reads of this disk are read into");
DEFINE_string(local_engine_weights, "16,4,1",
              "Disk shares of foreground reads, offload and promotion while "
              "all wait (local-engine.md 3.4)");
DEFINE_uint64(local_engine_inflight_cost_mb, 32,
              "Disk I/O in flight, in MiB of cost: an I/O costs its bytes "
              "plus 170 KiB (local-engine.md 3.4)");
DEFINE_bool(enable_http_server, false,
            "Serve /metrics and /health on --http_port (1.x)");
DEFINE_int32(http_port, 9300, "Port of /metrics and /health (1.x)");
DEFINE_uint32(io_threads, 4, "IO threads (every coroutine)");
DEFINE_uint32(worker_threads, 8,
              "Write worker threads: a put's copies, TE handshakes and "
              "registrations");
DEFINE_uint32(read_worker_threads, 8,
              "Read worker threads: the copies of gets, never behind a write");
DEFINE_uint32(
    coalesce_copy_worker_threads, 8,
    "Dedicated worker threads for SSD read-coalescing fan-out copies when "
    "--read_coalesce=on (0: copy inline)");

namespace rc = mooncake::v2::real_client;
namespace me = mooncake::v2::memory_engine;
namespace le = mooncake::v2::local_engine;

namespace {

std::vector<std::string> Split(const std::string& s) {
    std::vector<std::string> out;
    size_t start = 0;
    while (start <= s.size()) {
        const size_t comma = s.find(',', start);
        std::string part =
            s.substr(start, comma == std::string::npos ? std::string::npos
                                                       : comma - start);
        if (!part.empty()) out.push_back(std::move(part));
        if (comma == std::string::npos) break;
        start = comma + 1;
    }
    return out;
}

}  // namespace

int main(int argc, char** argv) {
    mooncake::v2::ConfigureYltLog();  // before any coro_rpc / coro_http
    gflags::SetVersionString(mooncake::v2::DisplayVersion());
    // Known 1.x flags that Store v2 no longer reads (--threads,
    // --metadata_server, ...): logged and ignored; genuinely misspelled flags
    // remain in argv so gflags fails fast.
    const auto legacy = rc::DropUnknownFlags(&argc, argv);
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    google::InitGoogleLogging(argv[0]);
    FLAGS_logtostderr = true;
    LOG(INFO) << "mooncake_client_v2 version " << mooncake::v2::DisplayVersion()
              << ", commit " << mooncake::v2::GitCommit();
    for (const auto& flag : legacy) {
        LOG(WARNING) << "real client: legacy 1.x flag " << flag
                     << " is ignored by Store v2";
    }
    for (const auto& var : rc::IgnoredEnvironment(environ)) {
        LOG(WARNING) << "real client: " << var << " is 1.x's, not read by 2.0";
    }
    // 1.x's SSD tier settings, where 1.x deployments put them (the path set
    // per instance): taken when the flag is not given (real-client.md 3.5).
    const rc::OneXDiskEnvironment one_x = rc::ReadOneXDiskEnvironment(environ);
    for (const auto& var : one_x.bad) {
        LOG(WARNING) << "real client: " << var << " is not usable, not taken";
    }
    auto given = [](const char* flag) {
        return !gflags::GetCommandLineFlagInfoOrDie(flag).is_default;
    };
    std::string local_engine_path = FLAGS_local_engine_path;
    if (!given("local_engine_path") && one_x.path) {
        local_engine_path = *one_x.path;
        LOG(INFO) << "real client: SSD tier at " << local_engine_path
                  << " (MOONCAKE_OFFLOAD_FILE_STORAGE_PATH, as 1.x)";
    }
    uint64_t local_engine_capacity = FLAGS_local_engine_capacity_gb << 30;
    if (!given("local_engine_capacity_gb") && one_x.capacity_bytes) {
        local_engine_capacity = *one_x.capacity_bytes;
        LOG(INFO) << "real client: SSD tier of " << local_engine_capacity
                  << " bytes (1.x's MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES "
                     "and MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE, the smaller)";
    }
    uint32_t offload_heartbeat_s = FLAGS_offload_heartbeat_s;
    if (!given("offload_heartbeat_s") && one_x.heartbeat_s) {
        offload_heartbeat_s = *one_x.heartbeat_s;
        LOG(INFO) << "real client: offload heartbeat every "
                  << offload_heartbeat_s
                  << " s (MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS, as 1.x)";
    }
    const auto segment_size = rc::ParseByteSize(FLAGS_global_segment_size);
    if (FLAGS_master_server_address.empty() || FLAGS_host.empty()) {
        LOG(ERROR) << "--master_server_address and --host are required";
        return 2;
    }
    const bool in_process = FLAGS_memory_engine_socket.empty();
    if (in_process && !segment_size) {
        LOG(ERROR) << "--global_segment_size: not a size: \""
                   << FLAGS_global_segment_size << "\"";
        return 2;
    }
    // 0, as 1.x: this host gives no memory (architecture.md 6.1).
    const bool memory = !in_process || *segment_size > 0;
    if (!in_process &&
        !gflags::GetCommandLineFlagInfoOrDie("global_segment_size")
             .is_default) {
        LOG(WARNING) << "real client: --global_segment_size ignored: the "
                        "memory engine runs in its own process "
                        "(--memory_engine_socket) and sizes its segment";
    }

    sigset_t stop;
    sigemptyset(&stop);
    sigaddset(&stop, SIGTERM);
    sigaddset(&stop, SIGINT);
    pthread_sigmask(SIG_BLOCK, &stop, nullptr);

    rc::RealClient::Options options;
    options.master_server_address = FLAGS_master_server_address;
    options.cluster_id = FLAGS_cluster_id;
    options.root_master_address = FLAGS_root_master_address;
    options.root_cluster_id = FLAGS_root_cluster_id;
    options.local_hostname = FLAGS_host;
    options.memory_engine_socket = FLAGS_memory_engine_socket;
    options.rpc_port = FLAGS_port;
    options.tenant_id = FLAGS_tenant_id;
    options.memory_grace = std::chrono::milliseconds(FLAGS_grace_ms);
    options.io_threads = FLAGS_io_threads;
    options.http_port = FLAGS_enable_http_server ? FLAGS_http_port : -1;
    options.worker_threads = FLAGS_worker_threads;
    options.read_worker_threads = FLAGS_read_worker_threads;
    options.coalesce_copy_worker_threads = FLAGS_coalesce_copy_worker_threads;
    if (local_engine_path.empty()) {
        if (memory) {
            LOG(WARNING)
                << "real client: no SSD tier (neither --local_engine_path "
                   "nor MOONCAKE_OFFLOAD_FILE_STORAGE_PATH): the client id "
                   "changes at every start, so a restart loses the memory "
                   "segment";
        }
        options.local_engine_type = "none";
        options.disk_tier = false;
    } else {
        options.local_engine_type = "bucket";
        options.local_engine.path = local_engine_path;
    }
    options.local_engine.capacity_bytes = local_engine_capacity;
    if (FLAGS_local_engine_eviction_order == "lru") {
        options.local_engine.eviction_order = le::EvictionOrder::kLru;
    } else if (FLAGS_local_engine_eviction_order == "fifo") {
        options.local_engine.eviction_order = le::EvictionOrder::kFifo;
    } else {
        LOG(ERROR) << "--local_engine_eviction_order: lru or fifo, not '"
                   << FLAGS_local_engine_eviction_order << "'";
        return 2;
    }
    // Checked here, with the reason: the engine's Open only says
    // INVALID_PARAMS.
    if (!(FLAGS_local_engine_low_watermark > 0 &&
          FLAGS_local_engine_low_watermark <=
              FLAGS_local_engine_high_watermark &&
          FLAGS_local_engine_high_watermark <= 1)) {
        LOG(ERROR) << "--local_engine_high_watermark, "
                      "--local_engine_low_watermark: 0 < low <= high <= 1, "
                      "not high "
                   << FLAGS_local_engine_high_watermark << ", low "
                   << FLAGS_local_engine_low_watermark;
        return 2;
    }
    options.local_engine.high_watermark = FLAGS_local_engine_high_watermark;
    options.local_engine.low_watermark = FLAGS_local_engine_low_watermark;
    if (FLAGS_local_engine_bucket_max_mb == 0 ||
        FLAGS_local_engine_bucket_max_keys == 0) {
        LOG(ERROR) << "--local_engine_bucket_max_mb, "
                      "--local_engine_bucket_max_keys: at least 1";
        return 2;
    }
    options.local_engine.bucket_max_bytes = FLAGS_local_engine_bucket_max_mb
                                            << 20;
    options.local_engine.bucket_max_keys = FLAGS_local_engine_bucket_max_keys;
    {
        const auto weights = Split(FLAGS_local_engine_weights);
        if (weights.size() != options.local_engine.priority_weights.size()) {
            LOG(ERROR) << "--local_engine_weights: one per priority";
            return 2;
        }
        for (size_t i = 0; i < weights.size(); ++i) {
            options.local_engine.priority_weights[i] =
                static_cast<uint32_t>(std::stoul(weights[i]));
        }
    }
    if (FLAGS_local_engine_inflight_cost_mb == 0) {
        LOG(ERROR) << "--local_engine_inflight_cost_mb: at least 1";
        return 2;
    }
    options.local_engine.disk_inflight_cost =
        FLAGS_local_engine_inflight_cost_mb << 20;
    options.disk.enable_offloading = FLAGS_enable_offloading;
    options.remote_push = FLAGS_remote_push;
    {
        const auto parsed = rc::ParseReadCoalesce(FLAGS_read_coalesce);
        if (!parsed) {
            LOG(ERROR) << "--read_coalesce: off, observe, or on, not "
                       << FLAGS_read_coalesce;
            return 2;
        }
        options.read_coalesce = *parsed;
    }
#ifdef MOONCAKE_ENABLE_TEST_FAILPOINTS
    {
        const auto skew =
            rc::PushClock::ParseSkew(FLAGS_peer_clock_skew_for_testing);
        if (!skew) {
            LOG(ERROR) << "--peer_clock_skew_for_testing: <ms>[@<s>], not "
                       << FLAGS_peer_clock_skew_for_testing;
            return 2;
        }
        options.peer_clock_skew = *skew;
        if (skew->ms != 0) {
            LOG(WARNING) << "real client: testing: " << skew->ms
                         << " ms added to the clock of pushes' deadlines "
                            "from "
                         << skew->after_s << " s on";
        }
    }
#endif
    {
        // 1.x's Backup Read settings (mooncake-2.0/cross-host-replica.md
        // 4.4): by --remote_push, a pulled read is also asked elsewhere when
        // slow; a pushed one only when it failed.
        const auto backup = rc::ReadBackupReadEnvironment(environ);
        for (const auto& var : backup.bad) {
            LOG(WARNING) << "real client: " << var
                         << " is not usable, not taken";
        }
        options.backup_read = backup.enabled;
        options.backup_read_threshold =
            std::chrono::milliseconds(backup.threshold_ms);
        LOG(INFO) << "real client: Backup Read "
                  << (!backup.enabled ? "off"
                      : FLAGS_remote_push
                          ? "on failure (pushed reads)"
                          : "on failure and after " +
                                std::to_string(backup.threshold_ms) +
                                " ms (pulled reads)");
        if (backup.enabled && FLAGS_remote_push && backup.threshold_set) {
            LOG(INFO)
                << "real client: MOONCAKE_OFFLOAD_BACKUP_READ_THRESHOLD_MS "
                   "applies to pulled reads only (--remote_push=false)";
        }
    }
    options.staging_bytes = FLAGS_staging_mb << 20;
    options.disk.heartbeat_interval = std::chrono::seconds(offload_heartbeat_s);

    // A peer that is gone (powered off, cut off): with TE's defaults every
    // transfer to it pays a handshake timeout (5 s) and none is paused.
    // Here a connection to it gets 1 s, and after one fails transfers to it
    // fail at once for 10 s, as calls to its real client do
    // (real-client.md 9.8). TE's variables still override.
    {
        auto& config = mooncake::globalConfig();  // reads TE's variables
        if (!std::getenv("MC_HANDSHAKE_CONNECT_TIMEOUT")) {
            config.handshake_connect_timeout = 1;
        }
        if (!std::getenv("MC_CONN_PAUSE_TTL_MS")) {
            config.conn_pause_ttl_ms = 10000;
        }
    }
    // This process's TE: the data path's transfers, the dummy clients'
    // memory, and an in-process memory engine's segment (memory-engine.md
    // 4.2).
    auto te = std::make_unique<mooncake::TransferEngine>(false);
    if (FLAGS_protocol == "rdma") {
        te->getLocalTopology()->discover(Split(FLAGS_device_names));
    }
    const std::string te_host = mooncake::getHostNameWithoutPort(FLAGS_host);
    if (te->init("P2PHANDSHAKE", te_host + ":12345", te_host, 12345) != 0 ||
        te->installTransport(FLAGS_protocol, nullptr) == nullptr) {
        LOG(ERROR) << "real client: transfer engine setup failed";
        return 1;
    }
    options.transfer_engine = te.get();
    if (in_process && memory) {
        std::vector<int> nodes;
        for (const auto& n : Split(FLAGS_numa_nodes)) {
            nodes.push_back(std::stoi(n));
        }
        options.in_process_memory = me::Options{.size_bytes = *segment_size,
                                                .numa_nodes = nodes,
                                                .transfer_engine = te.get(),
                                                .protocol = FLAGS_protocol};
    }

    rc::RealClient client;
    if (auto started = client.Start(options); !started) {
        LOG(ERROR) << "real client: start failed: "
                   << mooncake::v2::toString(started.error());
        return 1;
    }
    LOG(INFO) << "real client: running, client id "
              << mooncake::v2::legacy_master::ToString(client.client_id());
    int signal = 0;
    sigwait(&stop, &signal);
    LOG(INFO) << "real client: signal " << signal << ", stopping";
    client.Stop();
    return 0;
}
