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

// mooncake_memory_engine_v2: the memory engine in a process of its own
// (memory-engine.md, 4.4). It holds the global segment and its TE
// registration across real client restarts. It connects to the real
// client's --socket (reconnecting while the real client is down, as a dummy
// client does) and hands it the segment's memfds; the real client registers
// the segment with the master (phase 1). SIGTERM or SIGINT: unregister
// through the real client, wait --grace_ms, free the memory, exit.
// --metrics_port: GET /metrics and /health there, from the start.
#include <signal.h>

#include <atomic>
#include <chrono>
#include <future>
#include <thread>
#include <cstdio>
#include <string>
#include <vector>

#include <gflags/gflags.h>
#include <glog/logging.h>

#include "mooncake_v2/common/metrics_server.h"
#include "mooncake_v2/common/prometheus.h"
#include "mooncake_v2/common/version.h"
#include "mooncake_v2/common/ylt_log.h"
#include "mooncake_v2/memory_engine/memory_engine.h"
#include "mooncake_v2/memory_engine/metrics.h"
#include "mooncake_v2/memory_engine/segment_host.h"
#include "transfer_engine.h"

DEFINE_uint64(size_gb, 0, "Global segment size in GiB");
DEFINE_string(numa_nodes, "",
              "NUMA nodes to split the segment across, comma separated; "
              "empty: every usable node; -1: not bound");
DEFINE_string(protocol, "rdma", "rdma or tcp");
DEFINE_string(device_names, "", "RDMA devices to use, comma separated");
DEFINE_string(host, "", "Address peers reach this host's TE at");
DEFINE_string(socket, "", "Unix socket the real client listens on");
DEFINE_uint64(grace_ms, 2000,
              "On exit, how long the master gets to stop using the segment");
DEFINE_uint32(metrics_port, 0,
              "Port for GET /metrics and /health on every address; 0: none");

namespace me = mooncake::v2::memory_engine;

namespace {

std::vector<std::string> Split(const std::string& s) {
    std::vector<std::string> out;
    size_t start = 0;
    while (start <= s.size()) {
        const size_t comma = s.find(',', start);
        const std::string part =
            s.substr(start, comma == std::string::npos ? std::string::npos
                                                       : comma - start);
        if (!part.empty()) out.push_back(part);
        if (comma == std::string::npos) break;
        start = comma + 1;
    }
    return out;
}

}  // namespace

int main(int argc, char** argv) {
    mooncake::v2::ConfigureYltLog();  // before any coro_rpc / coro_http
    gflags::SetVersionString(mooncake::v2::DisplayVersion());
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    google::InitGoogleLogging(argv[0]);
    FLAGS_logtostderr = true;
    LOG(INFO) << "mooncake_memory_engine_v2 version "
              << mooncake::v2::DisplayVersion() << ", commit "
              << mooncake::v2::GitCommit();
    if (FLAGS_size_gb == 0 || FLAGS_socket.empty() || FLAGS_host.empty() ||
        (FLAGS_protocol == "rdma" && FLAGS_device_names.empty())) {
        LOG(ERROR) << "--size_gb, --socket and --host are required, and "
                      "--device_names with rdma";
        return 2;
    }
    std::vector<int> nodes;
    for (const auto& n : Split(FLAGS_numa_nodes)) nodes.push_back(std::stoi(n));

    // Block the stop signals in every thread; the main thread waits for one.
    sigset_t stop;
    sigemptyset(&stop);
    sigaddset(&stop, SIGTERM);
    sigaddset(&stop, SIGINT);
    pthread_sigmask(SIG_BLOCK, &stop, nullptr);

    mooncake::TransferEngine te(false);
    if (FLAGS_protocol == "rdma") {
        te.getLocalTopology()->discover(Split(FLAGS_device_names));
    }
    if (te.init("P2PHANDSHAKE", FLAGS_host + ":12345", FLAGS_host, 12345) !=
            0 ||
        te.installTransport(FLAGS_protocol, nullptr) == nullptr) {
        LOG(ERROR) << "memory engine: transfer engine setup failed";
        return 1;
    }

    me::MemoryEngine engine;
    me::SocketRegistrar registrar(&engine);
    if (!registrar.Start(FLAGS_socket)) return 1;
    mooncake::v2::MetricsServer metrics;
    if (FLAGS_metrics_port > 0) {
        if (FLAGS_metrics_port > 65535 ||
            !metrics.Start(
                "memory engine", static_cast<uint16_t>(FLAGS_metrics_port),
                [&] {
                    const me::RegistrarStats registrar_stats =
                        registrar.GetStats();
                    mooncake::v2::prom::Writer w;
                    mooncake::v2::prom::BuildInfo(w);
                    return w.Take() + me::RenderMetrics(engine.GetStats(),
                                                        &registrar_stats);
                },
                [&] { return me::Health(engine.GetStats()); })) {
            LOG(ERROR) << "memory engine: bad --metrics_port "
                       << FLAGS_metrics_port;
            return 1;
        }
    }
    // A stop signal while Open still waits for a real client stops the
    // registrar, which fails the registration and so Open.
    std::atomic<bool> opened{false};
    std::promise<int> signalled;
    std::thread signals([&] {
        int signal = 0;
        sigwait(&stop, &signal);
        if (!opened.load()) registrar.Stop();
        signalled.set_value(signal);
    });
    LOG(INFO) << "memory engine: registering through the real client at "
              << FLAGS_socket;
    // Open returns once a real client has registered the segment.
    auto result = engine.Open(me::Options{.size_bytes = FLAGS_size_gb << 30,
                                          .numa_nodes = nodes,
                                          .transfer_engine = &te,
                                          .protocol = FLAGS_protocol},
                              &registrar);
    if (!result) {
        LOG(ERROR) << "memory engine: open failed: "
                   << mooncake::v2::toString(result.error());
        registrar.Stop();
        pthread_kill(signals.native_handle(), SIGTERM);
        signals.join();
        return 1;
    }
    opened.store(true);
    const int signal = signalled.get_future().get();
    signals.join();
    LOG(INFO) << "memory engine: signal " << signal << ", closing";
    engine.Close(std::chrono::milliseconds(FLAGS_grace_ms));
    registrar.Stop();
    metrics.Stop();
    return 0;
}
