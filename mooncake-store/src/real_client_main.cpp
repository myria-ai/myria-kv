#include <gflags/gflags.h>
#include <csignal>
#include <cstdlib>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "client_service.h"
#include "common.h"
#include "config.h"
#include "real_client.h"
#include "real_client_rpc.h"
#include "unknown_flags.h"
#include "version.h"

using namespace mooncake;

DEFINE_string(host, "0.0.0.0", "Local hostname");
DEFINE_string(metadata_server, "http://127.0.0.1:8080/metadata",
              "Metadata server connection string");
DEFINE_string(device_names, "", "Device names");
DEFINE_string(master_server_address, "127.0.0.1:50051",
              "Master server address");
DEFINE_string(protocol, "tcp", "Protocol");
DEFINE_int32(port, 50052, "Real Client service port");
DEFINE_string(global_segment_size, "4 GB", "Size of global segment");
DEFINE_string(local_buffer_size, "0", "Size of local buffer (e.g., 16MB, 1GB)");
DEFINE_int32(threads, 1, "Number of threads for client service");
DEFINE_string(tenant_id, "default", "Tenant identifier");
DEFINE_bool(enable_offload, false, "Enable offload availability");
DEFINE_bool(start_offload_rpc_server, true,
            "Expose TCP RPC for disk-tier reads "
            "(batch_get_offload_object / release_offload_buffer). "
            "Effective only when --enable_offload is true. "
            "Disable for a write-only owner.");
DEFINE_int32(offload_rpc_port, 0,
             "Port of the offload RPC server. 0 lets the OS pick one. A fixed "
             "port keeps the SSD objects this client registered readable "
             "across a restart; pick one outside the OS ephemeral range, the "
             "transfer engine ranges and the other ports of this host. Falls "
             "back to an OS-picked port when it cannot be bound");
DECLARE_bool(enable_http_server);
DECLARE_int32(http_port);

int main(int argc, char *argv[]) {
    // Attention !!!
    // Initialization of ResourceTracker must be the most earliest.
    // Otherwise, the main thread will not apply signal mask before other
    // spawning threads, leading to missing signal processing.
    mooncake::ResourceTracker::getInstance();

    gflags::SetVersionString(mooncake::MOONCAKE_DISPLAY_VERSION);
    // An unknown flag (one of another version): logged below, not fatal.
    const auto unknown_flags = mooncake::DropUnknownFlags(&argc, argv);
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    if (!FLAGS_log_dir.empty()) {
        google::InitGoogleLogging(argv[0]);
    }
    LOG(INFO) << "mooncake_client version "
              << mooncake::MOONCAKE_DISPLAY_VERSION << ", commit "
              << mooncake::MOONCAKE_GIT_COMMIT;
    for (const auto &flag : unknown_flags) {
        LOG(WARNING) << "Unknown flag " << flag << ", ignored";
    }

    // Before the client starts its threads, so that they all inherit it.
    if (!mooncake::ApplyProcessMemoryNumaPolicy(
            mooncake::GetMemoryNumaSetting())) {
        LOG(FATAL) << "Invalid NUMA memory policy setting";
        return -1;
    }

    // A peer that is gone (powered off, cut off): with the transfer engine's
    // defaults every transfer to it pays a handshake connect timeout (5 s) on
    // a posting worker, which delays the other peers' transfers queued on that
    // worker. The store stops handing transfers to such a peer to the
    // transfer engine once one fails (SegmentHealth); here the transfers
    // already handed over get a 3 s handshake connect, which rides out one
    // lost SYN (Linux retransmits it after 1 s) so that a live peer is not
    // taken for a gone one. After a connection to a peer is torn down,
    // connecting to it again fails at once for 3 s, as long as the store's
    // probe period, so that a peer the store's probe finds back is not
    // refused by the engine. The transfer engine's variables still
    // override.
    {
        auto &config = globalConfig();  // reads the transfer engine's variables
        if (!std::getenv("MC_HANDSHAKE_CONNECT_TIMEOUT")) {
            config.handshake_connect_timeout = 3;
        }
        if (!std::getenv("MC_CONN_PAUSE_TTL_MS")) {
            config.conn_pause_ttl_ms = 3000;
        }
        LOG(INFO) << "transfer engine handshake_connect_timeout="
                  << config.handshake_connect_timeout
                  << "s conn_pause_ttl_ms=" << config.conn_pause_ttl_ms;
    }

    size_t global_segment_size = string_to_byte_size(FLAGS_global_segment_size);
    size_t local_buffer_size = string_to_byte_size(FLAGS_local_buffer_size);
#ifdef USE_ASCEND_DIRECT
    // just set to true, does not affect GPU process.
    globalConfig().ascend_agent_mode = true;
#endif

    auto client_inst = RealClient::create();
    auto res = client_inst->setup_internal(
        FLAGS_host, FLAGS_metadata_server, global_segment_size,
        local_buffer_size, FLAGS_protocol, FLAGS_device_names,
        FLAGS_master_server_address, nullptr,
        "@mooncake_client_" + std::to_string(FLAGS_port) + ".sock", FLAGS_port,
        FLAGS_enable_offload, FLAGS_start_offload_rpc_server, "",
        FLAGS_tenant_id, FLAGS_enable_http_server, FLAGS_http_port,
        FLAGS_offload_rpc_port);
    if (!res) {
        LOG(FATAL) << "Failed to setup client: " << toString(res.error());
        return -1;
    }

    if (client_inst->start_dummy_client_monitor()) {
        LOG(FATAL) << "Failed to start dummy client monitor thread";
        return -1;
    }

    auto rpc_bind_host = getHostNameWithoutPort(FLAGS_host);
    coro_rpc::coro_rpc_server server(FLAGS_threads, FLAGS_port, rpc_bind_host);
    RegisterRealClientRpcService(server, *client_inst);

    LOG(INFO) << "Starting real client service on " << rpc_bind_host << ":"
              << FLAGS_port;

    return server.start();
}
