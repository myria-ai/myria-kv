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

// The 2.0 real client (real-client.md): its threads, its session with
// today's master, the memory engine's segment registered through it,
// today's dummy clients served over memory replicas and this host's disk,
// and the disk tier (offload, eviction, rescan, promotion).
#pragma once

#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>

#include <ylt/coro_rpc/coro_rpc_server.hpp>
#include <ylt/util/tl/expected.hpp>

#include "mooncake_v2/common/error_code.h"
#include "mooncake_v2/common/metrics_server.h"
#include "mooncake_v2/local_engine/local_engine.h"
#include "mooncake_v2/master_router/master_router.h"
#include "mooncake_v2/memory_engine/memory_engine.h"
#include "mooncake_v2/memory_engine/segment_host.h"
#include "mooncake_v2/real_client/client_metrics.h"
#include "mooncake_v2/real_client/data_path.h"
#include "mooncake_v2/real_client/disk_tier.h"
#include "mooncake_v2/real_client/ec_agent.h"
#include "mooncake_v2/real_client/ipc_server.h"
#include "mooncake_v2/real_client/master_session.h"
#include "mooncake_v2/real_client/shm_registry.h"
#include "mooncake_v2/real_client/memory_segment_host.h"
#include "mooncake_v2/real_client/reserved_keys.h"
#include "mooncake_v2/real_client/runtime.h"

namespace mooncake {
class RealClient;  // the 1.x service the dummy clients call (dummy/wire.h)
class TransferEngine;
}  // namespace mooncake

namespace mooncake::v2::real_client {

class DummyService;
class RemoteReadService;
class StagingPool;

class RealClient {
   public:
    struct Options {
        // This host's cluster, as 1.x (master-router.md 2): its master,
        // host:port or etcd://..., and its etcd namespace (empty: 1.x's).
        // What this host gives (memory, disk) registers with it, and the
        // real client registers the master on the root's etcd for the
        // vnode table. The real client itself belongs to no cluster
        // (architecture.md 6.1): with neither memory nor disk it registers
        // nothing, and this is only where it finds the masters.
        std::string master_server_address;
        std::string cluster_id;
        // The root cluster holding the vnode table, when this one is a
        // member of another's; empty: this cluster is the root.
        std::string root_master_address;
        std::string root_cluster_id;
        // How long Start waits for master-router's first reads.
        std::chrono::milliseconds router_wait{3000};
        // This host as peers and the master know it (1.x local_hostname):
        // the memory segment's name, and its host id.
        std::string local_hostname;

        // The memory engine in its own process: the socket it connects to.
        std::string memory_engine_socket;
        // Or in this process: its options (transfer_engine set). Neither:
        // no memory of this host's is given to the cluster.
        std::optional<memory_engine::Options> in_process_memory;
        // In this process: how long the master gets at exit.
        std::chrono::milliseconds memory_grace{2000};

        // Where the instance id is kept, and the SSD data; "none" (or
        // empty): no local engine, the instance id new each start, and no
        // disk tier.
        std::string local_engine_type = "bucket";
        local_engine::Options local_engine;
        // The local engine as this host's LOCAL_DISK segment (real-
        // client.md 6.2): offload, eviction notices, rescan, promotion.
        // Off: it only keeps the instance id.
        bool disk_tier = true;
        DiskTier::Options disk;
        // With the disk tier on a "bucket" local engine: erasure coding's
        // part (erasure-coding.md), on while the master says so; its
        // endpoint is the disk tier's. Tests shorten its intervals.
        EcAgent::Options ec;
        // With the disk tier: what other hosts' reads of this disk are read
        // into (real-client.md 3.3), registered with TE and the local
        // engine. Bounds the reads served at once.
        size_t staging_bytes = size_t{256} << 20;
        // Headroom in `staging_` reserved for P0 foreground remote reads so
        // low-priority background reads/promotions cannot exhaust it. Unset:
        // half of `staging_bytes`.
        std::optional<size_t> staging_p0_reserve_bytes;
        // With the disk tier: what this host's reads of this disk are read
        // into when the caller's buffer cannot take them in place, then
        // copied out on a read worker (DataPath); a fixed buffer of the local
        // engine. A get that needs more than is free waits for it.
        size_t read_staging_bytes = size_t{256} << 20;
        // Headroom in `read_staging_` reserved for P0 local disk reads. Unset:
        // half of `read_staging_bytes`.
        std::optional<size_t> read_staging_p0_reserve_bytes;
        // Other hosts' disks: asked to push values when they can; false
        // pulls, as a 1.x reader that does not push (tests).
        bool remote_push = true;
        // DataPath::Options::backup_read, backup_read_threshold (1.x's
        // MOONCAKE_OFFLOAD_BACKUP_READ and _THRESHOLD_MS).
        bool backup_read = true;
        std::chrono::milliseconds backup_read_threshold{1000};
        // SSD read coalescing (mooncake-2.0/read-coalescing.md 3.4, 3.5) for
        // this host's gets: off, observe, or whole-batch on (default).
        ReadCoalesceMode read_coalesce = ReadCoalesceMode::kOn;
        // DataPath::Options::peer_down_for, peer_probe_every,
        // peer_forget_after (tests shorten them).
        std::chrono::milliseconds peer_down_for{10000};
        std::chrono::milliseconds peer_probe_every{2000};
        std::chrono::milliseconds peer_forget_after{300000};
        // Tests (--peer_clock_skew_for_testing): added to the wall clock of
        // pushes' deadlines on their owners' clocks, as a reader and as an
        // owner (mooncake-2.0/push-deadline.md), and to nothing else.
        PushClock::Skew peer_clock_skew;

        // This process's TE: the data path's transfers, the dummy clients'
        // memory, and an in-process memory engine's segment. Must outlive
        // the client.
        TransferEngine* transfer_engine = nullptr;
        // Where dummy clients call (1.x --port); 0: any free port (tests).
        int rpc_port = 50052;
        // The abstract unix socket where they hand over their memory; empty:
        // 1.x's name for the RPC port.
        std::string ipc_socket_name;
        std::string tenant_id = "default";
        // A dummy client silent this long loses its memory mappings (1.x).
        std::chrono::seconds dummy_ttl{60};

        // /metrics and /health (1.x --http_port, as 1.x serves them); -1:
        // none; 0: any free port (tests).
        int http_port = -1;
        size_t io_threads = 4;
        // Write workers: a put's copies, TE handshakes and registrations.
        size_t worker_threads = 8;
        // Read workers: the copies of a get, out of this host's memory
        // engine and out of the read staging, and the sorting by master of
        // the keys of a get, an exist or a size: never behind a write.
        size_t read_worker_threads = 8;
        // Dedicated worker threads for read-coalescing leader-to-waiters
        // fan-out copies when read_coalesce == kOn, independent of
        // read_worker_threads (0: copy inline; ignored unless kOn).
        size_t coalesce_copy_worker_threads = 8;
        std::chrono::milliseconds retire_after{10000};
        std::chrono::milliseconds ping_interval{1000};
    };

    RealClient();
    ~RealClient();  // Stop()

    // Starts everything; with an in-process memory engine, returns once its
    // segment is registered. Not from an IO thread.
    tl::expected<void, ErrorCode> Start(Options options);
    void Stop();

    const legacy_master::Uuid& client_id() const { return client_id_; }
    // Null when this host gives neither memory nor disk.
    MasterSession* session() { return session_.get(); }
    master_router::MasterRouter* router() { return router_.get(); }
    MemorySegmentHost* memory() { return memory_.get(); }
    DataPath* data() { return data_.get(); }
    // Dedicated pool for read-coalescing leader-to-waiters fan-out copies
    // (non-null only with read_coalesce == kOn).
    WorkerPool* coalesce_copy_workers() { return coalesce_copy_workers_.get(); }
    IoThreads* io() { return io_.get(); }
    DiskTier* disk() { return disk_.get(); }
    // Null without the disk tier on a "bucket" local engine.
    EcAgent* ec() { return ec_.get(); }
    RemoteReadService* remote_read() { return remote_read_.get(); }
    // The staging buffer's free bytes (tests); 0 without one.
    size_t staging_free_bytes() const;
    // The read staging's (tests); 0 without one.
    size_t read_staging_free_bytes() const;
    local_engine::LocalEngine* local_engine() { return local_engine_.get(); }
    ShmRegistry* registry() { return registry_.get(); }
    int rpc_port() const;
    const std::string& ipc_socket_name() const { return ipc_name_; }
    // The metrics server's port; 0 without one.
    int http_port() const;

    // What /metrics and /health answer (real-client.md 10); any thread
    // while running.
    std::string RenderMetrics() const;
    std::pair<bool, std::string> Health() const;
    // GET /router: master-router's view; with ?key=, that key's route.
    std::pair<bool, std::string> RouterPage(const std::string& route_key) const;
    ClientMetrics* metrics() { return metrics_.get(); }
    // The wall clock of pushes' deadlines (tests skew it).
    PushClock* push_clock() { return &push_clock_; }

   private:
    // Registered: the heartbeat reaches the home master; else master-router
    // found the masters. What /health tells (a dummy client's ping is
    // answered OK whatever the masters do: DummyService::Ping).
    bool MastersReachable() const;
    // This host's cluster (`home`, --cluster_id), what its memory and disk
    // register with: refused if the local engine recorded another; its
    // master registered on the root's etcd (master-router.md 3.1); then
    // recorded.
    ErrorCode JoinHomeCluster(const std::string& home, const std::string& root,
                              const std::string& root_id);
    async_simple::coro::Lazy<void> ExpireDummyClients();

    // The local engine's eviction notices, to the disk tier once it runs;
    // refused before (the engine backs off and asks again).
    class EvictionRelay : public local_engine::EvictionListener {
       public:
        void OnEvicting(std::vector<local_engine::ObjectInfo> items,
                        local_engine::EvictDone done) override;
        void OnEvictingGroups(std::vector<local_engine::ObjectInfo> items,
                              std::vector<uint32_t> group_sizes,
                              std::chrono::milliseconds min_idle,
                              local_engine::EvictGroupsDone done) override;
        void Set(DiskTier* tier);

       private:
        std::mutex mutex_;
        DiskTier* tier_ = nullptr;
    };

    Options options_;
    PushClock push_clock_;  // outlives the data path and remote reads
    std::unique_ptr<ClientMetrics> metrics_;
    std::string metric_labels_;
    std::unique_ptr<MetricsServer> http_;
    std::unique_ptr<coro_rpc::coro_rpc_server> server_;
    std::unique_ptr<mooncake::RealClient> stub_;
    std::unique_ptr<IoThreads> io_;
    std::unique_ptr<WorkerPool> workers_;  // write workers
    std::unique_ptr<WorkerPool> read_workers_;
    std::unique_ptr<WorkerPool> coalesce_copy_workers_;
    EvictionRelay relay_;
    std::unique_ptr<local_engine::LocalEngine> local_engine_;
    std::unique_ptr<ReservedKeys> keys_;
    legacy_master::Uuid client_id_{0, 0};
    std::unique_ptr<master_router::MasterRouter> router_;
    // Set while the session is up: the router's callback goes to it, under
    // the mutex (Stop waits for a callback in flight).
    std::mutex session_for_router_mutex_;
    MasterSession* session_for_router_ = nullptr;
    DataPath* data_for_router_ = nullptr;  // as session_for_router_
    DiskTier* disk_for_router_ = nullptr;  // as session_for_router_
    EcAgent* ec_for_router_ = nullptr;     // as session_for_router_
    std::unique_ptr<MasterSession> session_;
    std::unique_ptr<MemorySegmentHost> memory_;
    std::unique_ptr<memory_engine::MemoryEngineListener> listener_;
    std::unique_ptr<memory_engine::MemoryEngine> engine_;
    std::unique_ptr<memory_engine::InProcessRegistrar> registrar_;
    std::unique_ptr<TransferPoller> poller_;
    std::unique_ptr<ShmRegistry> registry_;
    std::unique_ptr<DataPath> data_;
    std::unique_ptr<DiskTier> disk_;
    std::unique_ptr<EcAgent> ec_;
    std::unique_ptr<StagingPool> staging_;
    bool staging_registered_ = false;
    std::unique_ptr<StagingPool> read_staging_;
    std::unique_ptr<RemoteReadService> remote_read_;
    std::unique_ptr<DummyService> dummy_;
    std::unique_ptr<IpcServer> ipc_;
    std::string ipc_name_;
    std::unique_ptr<Sleeper> monitor_sleeper_;
    InFlight monitor_;
    bool started_ = false;
};

}  // namespace mooncake::v2::real_client
