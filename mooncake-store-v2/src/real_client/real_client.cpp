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

#include "mooncake_v2/real_client/real_client.h"

#include <algorithm>
#include <array>
#include <cstdlib>
#include <future>

#include <async_simple/coro/SyncAwait.h>
#include <glog/logging.h>

#include "dummy/wire.h"
#include "mooncake_v2/common/prometheus.h"
#include "mooncake_v2/memory_engine/metrics.h"
#include "real_client/dummy_service.h"
#include "real_client/remote_read.h"
#include "common.h"  // transfer engine: getHostNameWithoutPort
#include "transfer_engine.h"

namespace mooncake::v2::real_client {

void RealClient::EvictionRelay::OnEvicting(
    std::vector<local_engine::ObjectInfo> items, local_engine::EvictDone done) {
    std::lock_guard lock(mutex_);
    if (!tier_) {
        done(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        return;
    }
    tier_->OnEvicting(std::move(items), std::move(done));
}

void RealClient::EvictionRelay::OnEvictingGroups(
    std::vector<local_engine::ObjectInfo> items,
    std::vector<uint32_t> group_sizes, std::chrono::milliseconds min_idle,
    local_engine::EvictGroupsDone done) {
    std::lock_guard lock(mutex_);
    if (!tier_) {
        done(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, {});
        return;
    }
    tier_->OnEvictingGroups(std::move(items), std::move(group_sizes), min_idle,
                            std::move(done));
}

void RealClient::EvictionRelay::Set(DiskTier* tier) {
    std::lock_guard lock(mutex_);
    tier_ = tier;
}

RealClient::RealClient() = default;

RealClient::~RealClient() { Stop(); }

tl::expected<void, ErrorCode> RealClient::Start(Options options) {
    if (started_) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    if (options.local_hostname.empty() || options.transfer_engine == nullptr ||
        (!options.memory_engine_socket.empty() &&
         options.in_process_memory.has_value())) {
        LOG(ERROR) << "real client: needs local_hostname and a transfer "
                      "engine, and the memory engine either in its own "
                      "process or in this one";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    options_ = std::move(options);
    started_ = true;
    push_clock_.SetSkew(options_.peer_clock_skew);
    metrics_ = std::make_unique<ClientMetrics>();
    {
        // As 1.x: client_mode, and cluster_id when there is one.
        metric_labels_ = prom::Writer::Label("client_mode", "real");
        std::string cluster = options_.cluster_id;
        if (cluster.empty()) {
            const char* env = std::getenv("MC_STORE_CLUSTER_ID");
            if (env) cluster = env;
        }
        if (!cluster.empty()) {
            metric_labels_ += "," + prom::Writer::Label("cluster_id", cluster);
        }
    }

    // The dummy clients' RPC server; its threads are the IO threads
    // (real-client.md 4.1). Calls fail as unavailable until the end of
    // Start.
    server_ = std::make_unique<coro_rpc::coro_rpc_server>(
        options_.io_threads, static_cast<unsigned short>(options_.rpc_port));
    stub_ = std::make_unique<mooncake::RealClient>();
    server_->register_handler<
        &mooncake::RealClient::service_ready_internal,
        &mooncake::RealClient::ping, &mooncake::RealClient::put_dummy_helper,
        &mooncake::RealClient::batch_put_from_dummy_helper,
        &mooncake::RealClient::batch_put_from_multi_buffers_dummy_helper,
        &mooncake::RealClient::batch_get_into_dummy_helper,
        &mooncake::RealClient::batch_get_into_multi_buffers_dummy_helper,
        &mooncake::RealClient::acquire_buffer_dummy,
        &mooncake::RealClient::release_buffer_dummy,
        &mooncake::RealClient::isExist_internal,
        &mooncake::RealClient::batchIsExist_internal,
        &mooncake::RealClient::removeAll_internal,
        &mooncake::RealClient::unmap_shm_internal,
        &mooncake::RealClient::unregister_shm_buffer_internal,
        // Other real clients reading this host's disk (3.3).
        &mooncake::RealClient::get_offload_capabilities,
        &mooncake::RealClient::batch_get_into_offload_object_v5,
        &mooncake::RealClient::batch_get_into_offload_object_v4,
        &mooncake::RealClient::peer_clock,
        &mooncake::RealClient::batch_get_into_offload_object_v3,
        &mooncake::RealClient::batch_get_into_offload_object_v2,
        &mooncake::RealClient::batch_get_into_offload_object,
        &mooncake::RealClient::fence_remote_restore,
        &mooncake::RealClient::batch_get_offload_object_v2,
        &mooncake::RealClient::batch_get_offload_object,
        &mooncake::RealClient::release_offload_buffer,
        // Erasure coding: other hosts reading this host's buckets.
        &mooncake::RealClient::batch_read_bucket_ranges>(stub_.get());
    if (auto started = server_->async_start(); started.hasResult()) {
        LOG(ERROR) << "real client: cannot serve on port " << options_.rpc_port
                   << ": " << started.value().message();
        server_.reset();
        Stop();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    io_ = std::make_unique<IoThreads>(&server_->get_io_context_pool());
    workers_ = std::make_unique<WorkerPool>(options_.worker_threads);
    read_workers_ = std::make_unique<WorkerPool>(options_.read_worker_threads);
    if (options_.read_coalesce == ReadCoalesceMode::kOn) {
        coalesce_copy_workers_ =
            std::make_unique<WorkerPool>(options_.coalesce_copy_worker_threads);
    }

    // What this host gives the cluster (architecture.md 6.1): its memory
    // engine's segment, its disk. Without either the real client only
    // reads and writes, registering nothing, with no master session.
    const bool gives = options_.disk_tier ||
                       !options_.memory_engine_socket.empty() ||
                       options_.in_process_memory.has_value();
    const bool no_local_engine = options_.local_engine_type.empty() ||
                                 options_.local_engine_type == "none";
    if (no_local_engine && options_.disk_tier) {
        LOG(ERROR) << "real client: the disk tier needs a local engine";
        Stop();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!no_local_engine) {
        auto engine =
            local_engine::CreateLocalEngine(options_.local_engine_type);
        if (!engine) {
            Stop();
            return tl::make_unexpected(engine.error());
        }
        local_engine_ = std::move(*engine);
    }
    if (options_.disk_tier) {
        // Other hosts' reads of this disk land here: the engine reads into
        // it without pinning pages per I/O, TE sends from it.
        const size_t staging_reserve = options_.staging_p0_reserve_bytes.value_or(
            options_.staging_bytes / 2);
        staging_ =
            std::make_unique<StagingPool>(options_.staging_bytes, staging_reserve);
        if (!staging_->ok()) {
            Stop();
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        options_.local_engine.fixed_buffers.push_back(
            local_engine::Slice{staging_->base(), staging_->size()});
        // This host's reads of it that the caller's buffer cannot take in
        // place land here, then are copied out.
        const size_t read_staging_reserve =
            options_.read_staging_p0_reserve_bytes.value_or(
                options_.read_staging_bytes / 2);
        read_staging_ = std::make_unique<StagingPool>(
            options_.read_staging_bytes, read_staging_reserve);
        if (!read_staging_->ok()) {
            Stop();
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        options_.local_engine.fixed_buffers.push_back(
            local_engine::Slice{read_staging_->base(), read_staging_->size()});
    }
    if (local_engine_) {
        if (auto opened = local_engine_->Open(options_.local_engine, &relay_);
            !opened) {
            LOG(ERROR) << "real client: cannot open the local engine at '"
                       << options_.local_engine.path
                       << "': " << toString(opened.error());
            local_engine_.reset();
            Stop();
            return tl::make_unexpected(opened.error());
        }
        LOG(INFO) << "real client: local engine at "
                  << options_.local_engine.path << ", direct I/O alignment "
                  << local_engine_->ZeroCopyAlignment() << ", eviction order "
                  << (options_.local_engine.eviction_order ==
                              local_engine::EvictionOrder::kLru
                          ? "lru"
                          : "fifo")
                  << ", watermarks " << options_.local_engine.high_watermark
                  << " / " << options_.local_engine.low_watermark
                  << ", buckets of at most "
                  << (options_.local_engine.bucket_max_bytes >> 20)
                  << " MiB and " << options_.local_engine.bucket_max_keys
                  << " keys";
        keys_ =
            std::make_unique<ReservedKeys>(local_engine_.get(), io_->control());
        auto id = async_simple::coro::syncAwait(
            keys_->LoadOrCreateInstanceId().via(io_->control()));
        if (!id) {
            Stop();
            return tl::make_unexpected(id.error());
        }
        client_id_ = *id;
        metrics_->client_id_reused = keys_->instance_id_reused();
    } else {
        // Nowhere to keep it: a new one each start.
        client_id_ = legacy_master::NewUuid();
    }

    // This host's cluster and the root (master-router.md 2): as 1.x, the
    // cluster given is this host's; a member of another's table names its
    // root apart. No root given: this cluster is the root.
    const std::string own_id =
        master_router::RootClusterId(options_.cluster_id);
    std::string root = options_.master_server_address;
    std::string root_id = own_id;
    if (!options_.root_cluster_id.empty() ||
        !options_.root_master_address.empty()) {
        if (options_.root_cluster_id.empty() ||
            options_.root_master_address.empty()) {
            LOG(ERROR) << "real client: --root_master_address and "
                          "--root_cluster_id go together";
            Stop();
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (options_.root_cluster_id != own_id) {
            root = options_.root_master_address;
            root_id = options_.root_cluster_id;
        } else if (!master_router::SameEtcd(options_.root_master_address,
                                            options_.master_server_address)) {
            // The root's id on another etcd: a member under the root's id
            // (copied, or both left to the default) would take itself for
            // the root and be on its own, unsaid.
            const char* from =
                !options_.cluster_id.empty() ? "--cluster_id"
                : std::getenv("MC_STORE_CLUSTER_ID") &&
                        *std::getenv("MC_STORE_CLUSTER_ID")
                    ? "$MC_STORE_CLUSTER_ID"
                    : "the default: neither --cluster_id nor "
                      "MC_STORE_CLUSTER_ID given";
            LOG(ERROR) << "real client: this host's cluster id '" << own_id
                       << "' (" << from
                       << ") is the root's (--root_cluster_id), but "
                          "--root_master_address="
                       << options_.root_master_address
                       << " is not its --master_server_address="
                       << options_.master_server_address
                       << ". A member cluster needs an id of its own (as its "
                          "master's --cluster_id); on the root's own hosts "
                          "leave --root_master_address and --root_cluster_id "
                          "out, or give the etcd as --master_server_address "
                          "does";
            Stop();
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }

    // The cluster what this host gives registers with (architecture.md
    // 6.3), its master registered for the vnode table: none without
    // anything to give.
    std::string home;
    if (gives) {
        if (ErrorCode joined = JoinHomeCluster(own_id, root, root_id);
            joined != ErrorCode::OK) {
            Stop();
            return tl::make_unexpected(joined);
        }
        home = own_id;
    }

    // Where the masters are (master-router.md): the root's table, and each
    // cluster's leader followed.
    router_ = master_router::MasterRouter::Create(
        root, root_id, options_.router_wait,
        [this](const master_router::Route& route) {
            std::lock_guard lock(session_for_router_mutex_);
            if (session_for_router_) session_for_router_->LeaderChanged(route);
            if (data_for_router_) data_for_router_->LeaderChanged(route);
            if (disk_for_router_) disk_for_router_->LeaderChanged(route);
            if (ec_for_router_) ec_for_router_->LeaderChanged(route);
        },
        // The home cluster followed in the table or not (registered, no
        // vnodes yet); each new table copied to its etcd if older there: a
        // member can stand in as the root (master-router.md 5).
        {.home_cluster_id = home,
         .home_address = home.empty() ? "" : options_.master_server_address});
    if (!router_) {
        Stop();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    // The data path, and the dummy clients' memory.
    poller_ = std::make_unique<TransferPoller>(options_.transfer_engine);
    poller_->Start();
    registry_ = std::make_unique<ShmRegistry>(options_.transfer_engine);
    if (gives) {
        session_ = std::make_unique<MasterSession>(
            MasterSession::Options{
                .router = router_.get(),
                .home_cluster_id = home,
                .client_id = client_id_,
                .ping_interval = options_.ping_interval,
                .rpc_observer = metrics_.get(),
                // Its heartbeat sees a master gone and back where it was
                // first: the data path's connections to it go too.
                .on_reconnect =
                    [this] {
                        if (data_) data_->MastersMayHaveGone();
                    }},
            io_->control());
        memory_ = std::make_unique<MemorySegmentHost>(
            MemorySegmentHost::Options{
                .local_hostname = options_.local_hostname,
                .retire_after = options_.retire_after},
            session_.get(), keys_.get(), io_->control());
    }
    data_ = std::make_unique<DataPath>(
        DataPath::Options{
            .tenant_id = options_.tenant_id,
            .host_id = legacy_master::HostIdOf(options_.local_hostname),
            .remote_push = options_.remote_push,
            .backup_read = options_.backup_read,
            .backup_read_threshold = options_.backup_read_threshold,
            .read_coalesce = options_.read_coalesce,
            .metrics = metrics_.get(),
            .peer_down_for = options_.peer_down_for,
            .peer_probe_every = options_.peer_probe_every,
            .peer_forget_after = options_.peer_forget_after,
            .registered = [r = registry_.get()] { return r->registered(); },
            .clock = &push_clock_},
        io_.get(), workers_.get(), read_workers_.get(), poller_.get(),
        options_.transfer_engine, router_.get(), client_id_, memory_.get(),
        options_.disk_tier ? local_engine_.get() : nullptr, read_staging_.get(),
        coalesce_copy_workers_.get());
    {
        std::lock_guard lock(session_for_router_mutex_);
        data_for_router_ = data_.get();
    }
    if (session_) {
        if (auto started = session_->Start(); !started) {
            memory_.reset();
            session_.reset();
            Stop();
            return started;
        }
        {
            std::lock_guard lock(session_for_router_mutex_);
            session_for_router_ = session_.get();
        }
        memory_->Start();
    } else {
        LOG(INFO) << "real client: no memory engine and no disk tier: "
                     "registering nothing with any master";
    }
    if (options_.disk_tier) {
        DiskTier::Options d = options_.disk;
        d.metrics = metrics_.get();
        if (d.endpoint.empty()) {
            // Where other real clients read this disk: this RPC server, on
            // the host name (1.x: local_rpc_addr, the offload RPC server's).
            d.endpoint = getHostNameWithoutPort(options_.local_hostname) + ":" +
                         std::to_string(server_->port());
        }
        if (d.memory_segment_name.empty()) {
            d.memory_segment_name = options_.local_hostname;
        }
        if (d.capacity_bytes == 0) {
            d.capacity_bytes = options_.local_engine.capacity_bytes;
        }
        // Erasure coding needs buckets: not with the "memory" engine
        // (erasure-coding.md L8). It asks the master whether EC is on, and
        // does nothing else while it is not.
        if (options_.local_engine_type == "bucket") {
            EcAgent::Options e = options_.ec;
            e.endpoint = d.endpoint;
            ec_ = std::make_unique<EcAgent>(
                std::move(e), session_.get(), local_engine_.get(), data_.get(),
                options_.transfer_engine, workers_.get(), io_->control());
        }
        // Register the staging buffer with TE before DiskTier starts so
        // batched promotion can issue TE RemoteTransfer from staging_ safely.
        if (options_.transfer_engine->registerLocalMemory(
                staging_->base(), staging_->size(), "*", true, true) != 0) {
            LOG(ERROR) << "real client: cannot register the staging buffer "
                          "with TE";
            Stop();
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        staging_registered_ = true;
        disk_ = std::make_unique<DiskTier>(
            std::move(d), session_.get(), memory_.get(), local_engine_.get(),
            keys_.get(), data_.get(), io_->control(), staging_.get(),
            workers_.get());
        disk_->SetEc(ec_.get());
        relay_.Set(disk_.get());
        disk_->Start();
        {
            std::lock_guard lock(session_for_router_mutex_);
            disk_for_router_ = disk_.get();
        }

        remote_read_ = std::make_unique<RemoteReadService>(
            local_engine_.get(), staging_.get(), data_.get(),
            options_.transfer_engine->getLocalIpAndPort(), io_->control(),
            metrics_.get(), &push_clock_);
        remote_read_->Start();
        stub_->SetPeerBackend(remote_read_.get());
        if (ec_) {
            ec_->Start();
            std::lock_guard lock(session_for_router_mutex_);
            ec_for_router_ = ec_.get();
        }
    }
    dummy_ = std::make_unique<DummyService>(data_.get(), registry_.get(),
                                            workers_.get(),
                                            options_.transfer_engine,
                                            metrics_.get());
    ipc_ = std::make_unique<IpcServer>(registry_.get());
    ipc_name_ = options_.ipc_socket_name.empty()
                    ? IpcServer::SocketName(server_->port())
                    : options_.ipc_socket_name;
    if (auto listened = ipc_->Start(ipc_name_); !listened) {
        Stop();
        return listened;
    }
    monitor_sleeper_ = std::make_unique<Sleeper>(io_->control());
    monitor_.Enter();
    ExpireDummyClients().via(io_->control()).start([this](auto&&) {
        monitor_.Leave();
    });
    stub_->SetBackend(dummy_.get());
    LOG(INFO) << "real client: serving dummy clients on port "
              << server_->port();

    if (!options_.memory_engine_socket.empty()) {
        listener_ = std::make_unique<memory_engine::MemoryEngineListener>();
        if (auto listened =
                listener_->Listen(options_.memory_engine_socket, memory_.get());
            !listened) {
            listener_.reset();
            Stop();
            return listened;
        }
        LOG(INFO) << "real client: waiting for the memory engine on "
                  << options_.memory_engine_socket;
    } else if (options_.in_process_memory) {
        engine_ = std::make_unique<memory_engine::MemoryEngine>();
        registrar_ = std::make_unique<memory_engine::InProcessRegistrar>(
            memory_.get(), engine_.get());
        if (auto opened =
                engine_->Open(*options_.in_process_memory, registrar_.get());
            !opened) {
            engine_.reset();
            Stop();
            return opened;
        }
    }
    if (options_.http_port >= 0) {
        // As 1.x: without it the client runs on, unwatched.
        http_ = std::make_unique<MetricsServer>();
        // What this client routes by (master-router.md 4.3).
        http_->AddPage("/router", [this](const MetricsServer::Query& query) {
            return RouterPage(query("key"));
        });
        if (options_.http_port > 65535 ||
            !http_->Start(
                "real client", static_cast<uint16_t>(options_.http_port),
                [this] { return RenderMetrics(); },
                [this] { return Health(); })) {
            LOG(ERROR) << "real client: no metrics: cannot serve HTTP on port "
                       << options_.http_port;
            http_.reset();
        }
    }
    return {};
}

int RealClient::http_port() const { return http_ ? http_->port() : 0; }

bool RealClient::MastersReachable() const {
    // Registered: its heartbeat reached the home master (1.x). Else the
    // masters found (master-router read the table and the leaders).
    if (session_) return session_->GetState().healthy;
    return router_ && router_->GetStats().ready;
}

ErrorCode RealClient::JoinHomeCluster(const std::string& home,
                                      const std::string& root,
                                      const std::string& root_id) {
    // What outlives this process here: the disk's data; a memory engine
    // in its own process, its segment. Registered with another cluster
    // after a restart, the master that has them would read them on, the
    // other would write over them (architecture.md 6.3).
    const bool lasting =
        options_.disk_tier || !options_.memory_engine_socket.empty();
    std::optional<std::string> was;
    if (lasting && keys_) {
        auto recorded = async_simple::coro::syncAwait(
            keys_->LoadHomeCluster().via(io_->control()));
        if (!recorded) {
            LOG(ERROR) << "real client: cannot read the cluster this host is "
                          "registered with: "
                       << toString(recorded.error());
            return recorded.error();
        }
        was = std::move(*recorded);
        if (was && *was != home) {
            LOG(ERROR) << "real client: this host's disk and memory are "
                          "registered with cluster '"
                       << *was << "' (kept in the local engine at '"
                       << options_.local_engine.path
                       << "'), not --cluster_id=" << home
                       << ". Give --cluster_id=" << *was
                       << " (and its master), or clear the local engine to "
                          "move the host to cluster "
                       << home;
            return ErrorCode::INVALID_PARAMS;
        }
    }

    // Its master on the root's etcd, for the table's tool (master-router.md
    // 3.1): put if absent, never over another, never once the table is out.
    using R = master_router::Registration::Result;
    const auto reg = master_router::RegisterMaster(
        root, root_id, home, options_.master_server_address,
        options_.router_wait);
    // The root's own hosts never join a table, and their start does not
    // hang on the registry (today's single-cluster deployments: a first
    // start with etcd away, --master_server_address written anew): said,
    // and on. A member's is refused.
    const bool member = home != root_id;
    const char* const refused = member ? "" : "; this is the root, going on";
    switch (reg.result) {
        case R::kRegistered:
        case R::kAlready:
        case R::kInTable:
            LOG(INFO) << "real client: master of cluster " << home << " ("
                      << options_.master_server_address << ") on root "
                      << root_id
                      << "'s etcd: " << master_router::ToString(reg.result);
            break;
        case R::kBadRoot:
            if (!member) break;  // one master, no table to be in
            LOG(ERROR) << "real client: the root cluster " << root_id << " at '"
                       << root << "' has no etcd: a vnode table needs one";
            return ErrorCode::INVALID_PARAMS;
        case R::kOtherAddress:
            LOG_IF(ERROR, member) << "real client: cluster " << home
                                  << "'s master is registered on root "
                                  << root_id << "'s etcd as '" << reg.there
                                  << "', not --master_server_address="
                                  << options_.master_server_address
                                  << ": another cluster with this id, or a "
                                     "wrong address";
            LOG_IF(WARNING, !member)
                << "real client: this root cluster's master is registered as '"
                << reg.there << "', not --master_server_address="
                << options_.master_server_address
                << " (the registration is left as it is)" << refused;
            if (member) return ErrorCode::INVALID_PARAMS;
            break;
        case R::kCandidate:
            // Its memory and disk register with its master all the same;
            // no key is placed on it until the tool adds it (master-router.md
            // 3.2).
            LOG(WARNING) << "real client: root " << root_id
                         << "'s vnode table is out without cluster " << home
                         << ": registered as a candidate, waiting for "
                            "mooncake_vnode_table --add="
                         << home << "; no key is placed on it until then";
            break;
        case R::kNoRoot:
            // Members only: a wrong root (its id or its etcd).
            LOG(ERROR) << "real client: root " << root_id << "'s etcd ("
                       << root << ") has no cluster " << root_id
                       << " (no vnode table, no registration of its master, "
                          "no master view): check --root_master_address and "
                          "--root_cluster_id (as the root's master's "
                          "--cluster_id); cluster "
                       << home << "'s master not registered";
            return ErrorCode::INVALID_PARAMS;
        case R::kNoAnswer:
            if (member && !was) {
                LOG(ERROR) << "real client: root " << root_id << "'s etcd ("
                           << root << ") did not answer in "
                           << options_.router_wait.count() << " ms: cluster "
                           << home << "'s master not registered";
                return ErrorCode::ETCD_OPERATION_ERROR;
            }
            // Registered before (kept with the disk), or the root: going
            // on, as with the root's etcd gone for a while.
            LOG(WARNING) << "real client: root " << root_id
                         << "'s etcd did not answer; cluster " << home
                         << "'s master not registered now"
                         << (member ? " (registered before), going on"
                                    : refused);
            break;
    }

    if (lasting && keys_ && !was) {
        const ErrorCode saved = async_simple::coro::syncAwait(
            keys_->SaveHomeCluster(home).via(io_->control()));
        if (saved != ErrorCode::OK) {
            LOG(ERROR) << "real client: cannot record the cluster this host "
                          "is registered with: "
                       << toString(saved);
            return saved;
        }
    }
    LOG(INFO) << "real client: this host's disk and memory register with "
                 "cluster "
              << home;
    return ErrorCode::OK;
}

std::pair<bool, std::string> RealClient::Health() const {
    // 1.x's codes (pyclient.h HealthCheckStatus) and body.
    int code = 0;
    const char* status = "healthy";
    if (!started_ || !router_) {
        code = 1;
        status = "not_initialized";
    } else if (!MastersReachable()) {
        code = 2;
        status = "master_unreachable";
    }
    return {code == 0, std::string("{\"status\":\"") + status +
                           "\",\"code\":" + std::to_string(code) + "}"};
}

std::pair<bool, std::string> RealClient::RouterPage(
    const std::string& route_key) const {
    if (!router_) return {false, "{\"error\":\"not started\"}"};
    auto page = route_key.empty()
                    ? master_router::RouterPage(*router_)
                    : master_router::RouterPage(*router_, route_key);
    return {page.ok, std::move(page.json)};
}

std::string RealClient::RenderMetrics() const {
    prom::Writer w(metric_labels_);
    prom::BuildInfo(w);
    if (metrics_) Render(w, *metrics_);
    if (session_) {
        const auto s = session_->GetState();
        w.Gauge("mooncake_client_master_connected",
                "1 while the last heartbeat reached the master", s.healthy);
        w.Counter("mooncake_client_master_pings_total",
                  "Heartbeats sent to the master", s.pings);
        w.Counter("mooncake_client_master_ping_failures_total",
                  "Heartbeats that failed", s.ping_failures);
        w.Counter("mooncake_client_master_reconnects_total",
                  "Times the master was found again (a failover, a restart)",
                  s.reconnects);
        w.Counter("mooncake_client_master_leader_changes_total",
                  "Of them, because master-router told of a new leader",
                  s.leader_changes);
        w.Counter("mooncake_client_master_remounts_total",
                  "Times the segments were mounted again for the master",
                  s.remounts);
    }
    if (data_) {
        // Several masters (master-router.md 6).
        const auto d = data_->GetStats();
        w.Counter("mooncake_client_split_batches_total",
                  "Batches split over more than one master", d.split_batches);
        // By what asked (op: get, exist, size): a get and the exist
        // before it ask for the same key.
        const auto by_op = [&](const char* name, const char* help,
                               uint64_t DataPath::Stats::Previous::*field) {
            w.Header(name, "counter", help);
            for (size_t op = 0; op < DataPath::kPreviousOps; ++op) {
                w.Sample(name, d.previous_by_op[op].*field,
                         prom::Writer::Label(
                             "op", DataPath::ToString(
                                       static_cast<DataPath::PreviousOp>(op))));
            }
        };
        by_op("mooncake_client_previous_lookups_total",
              "Keys asked at the cluster their vnode was on (a scaling's "
              "transition): not found at the new one",
              &DataPath::Stats::Previous::lookups);
        by_op("mooncake_client_previous_hits_total", "Of them, found there",
              &DataPath::Stats::Previous::hits);
        by_op("mooncake_client_previous_failures_total",
              "Of them, not answered there (misses)",
              &DataPath::Stats::Previous::failures);
        w.Counter("mooncake_client_get_keys_from_previous_total",
                  "Keys gets read that were found at the cluster their vnode "
                  "was on, not at the new one: of the hits of "
                  "mooncake_client_get_keys_total",
                  d.get_keys_from_previous);
        w.Counter("mooncake_client_disk_read_bytes_total",
                  "Bytes gets read from this host's disk", d.disk_read_bytes);
        w.Counter("mooncake_client_disk_read_staged_bytes_total",
                  "Of them, read into the read staging and copied out: the "
                  "caller's buffer could not take the read in place",
                  d.disk_staged_bytes);
        w.Counter("mooncake_client_disk_read_low_priority_staging_rejects_total",
                  "Low-priority local disk read batches rejected by the read "
                  "staging P0 reserve",
                  d.low_priority_staging_rejects);
        w.Counter("mooncake_client_keys_without_master_total",
                  "Keys failed at once: their master had no leader, or could "
                  "not be connected to",
                  d.keys_without_master);
        // Reads of other hosts' disks (real-client.md 9 item 10).
        w.Counter("mooncake_remote_ssd_read_resends_total",
                  "Calls to other hosts' real clients sent again on a new "
                  "connection, the old one closed by the other end",
                  d.remote_resends);
        // Pushes with deadlines on their owners' clocks (push-deadline.md).
        w.Header("mooncake_client_push_clock_state", "gauge",
                 "Owners read from that take a push's deadline on their own "
                 "clock, by the state of this host's estimate of it (pushed to "
                 "while stable)");
        for (size_t k = 0; k < PeerClocks::kStates; ++k) {
            w.Sample("mooncake_client_push_clock_state", d.clocks.owners[k],
                     prom::Writer::Label(
                         "state", PeerClocks::ToString(
                                      static_cast<PeerClocks::State>(k))));
        }
        w.Header("mooncake_client_push_fallback_pulls_total", "counter",
                 "Owner groups of gets (one per owner per get) pulled instead "
                 "of pushed: the owner's clock not known yet, not known well "
                 "enough (or this host's clock stepped), the estimate stale "
                 "(no sample taken for long, or too little time left for the "
                 "owner), or the owner refusing as its clock stepped");
        w.Sample("mooncake_client_push_fallback_pulls_total",
                 d.push_fallback_unknown,
                 prom::Writer::Label("reason", "clock_unknown"));
        w.Sample("mooncake_client_push_fallback_pulls_total",
                 d.push_fallback_unstable,
                 prom::Writer::Label("reason", "clock_unstable"));
        w.Sample("mooncake_client_push_fallback_pulls_total",
                 d.push_fallback_stale,
                 prom::Writer::Label("reason", "clock_stale"));
        w.Sample("mooncake_client_push_fallback_pulls_total",
                 d.push_fallback_owner_stepped,
                 prom::Writer::Label("reason", "owner_clock_stepped"));
        w.Counter("mooncake_client_push_gave_up_total",
                  "Pushes given up on, their outcome unknown "
                  "kPushReleaseAfter after they were sent",
                  d.push_gave_up);
        w.Counter("mooncake_client_push_clock_samples_total",
                  "Samples of owners' clocks answered", d.clocks.samples);
        w.Counter("mooncake_client_push_clock_failed_samples_total",
                  "Samples of owners' clocks not answered",
                  d.clocks.failed_samples);
        w.Counter("mooncake_client_push_clock_discarded_samples_total",
                  "Samples of owners' clocks answered but not taken: their "
                  "round trip too long",
                  d.clocks.discarded_samples);
        w.Counter("mooncake_client_push_clock_local_steps_total",
                  "Steps of this host's wall clock seen", d.clocks.local_steps);
    }
    if (memory_) {
        const auto m = memory_->GetStats();
        w.Gauge("mooncake_client_memory_segment_registered",
                "1 while the memory engine's segment is registered",
                memory_->segment().has_value());
        w.Counter("mooncake_client_memory_segment_registrations_total",
                  "Registrations of the memory engine's segment the master "
                  "took",
                  m.registered);
        w.Counter("mooncake_client_memory_segment_mount_retries_total",
                  "Mounts retried", m.mount_retries);
        w.Counter("mooncake_client_memory_segment_lost_total",
                  "Times the memory engine went away", m.lost);
    }
    if (registry_) {
        const auto r = registry_->GetStats();
        w.Gauge("mooncake_client_dummy_clients",
                "Dummy clients with memory mapped", r.clients);
        w.Gauge("mooncake_client_shm_mappings",
                "Dummy clients' shared memory mapped", r.mappings);
        w.Gauge("mooncake_client_shm_mapped_bytes", "Their bytes",
                r.mapped_bytes);
    }
    if (disk_) {
        const auto d = disk_->GetStats();
        w.Gauge("mooncake_ssd_registered",
                "1 while the master has this host's disk", d.registered);
        w.Counter("mooncake_ssd_heartbeats_total",
                  "Disk heartbeats (offload, promotion, remove-all)",
                  d.heartbeats);
        w.Counter("mooncake_ssd_heartbeat_failures_total",
                  "Disk heartbeats that failed", d.heartbeat_failures);
        w.Counter("mooncake_ssd_offload_tasks_total",
                  "Offload tasks taken from the master", d.offload_tasks);
        w.Counter("mooncake_ssd_offload_failures_total",
                  "Offload tasks not written (answered with data_size < 0)",
                  d.offload_failures);
        w.Counter("mooncake_ssd_eviction_notices_total",
                  "Eviction notices of the local engine told to the master",
                  d.eviction_notices);
        w.Counter("mooncake_ssd_evicted_keys_total",
                  "Keys in them", d.evicted_keys);
        // As 1.x (#30), its names, types and buckets: its panels read them,
        // and sum 1.x's and 2.0's by `le`. Exported at 0 from the start, so
        // that the first eviction counts in rate(); the extremes once set.
        w.Header("mooncake_ssd_evicted_key_idle_seconds", "histogram",
                 "Seconds from an evicted SSD key's last access (read, or "
                 "its write) to its eviction. Keys loaded at startup and not "
                 "read since are left out");
        w.HistogramSamples("mooncake_ssd_evicted_key_idle_seconds",
                           disk_->evicted_idle_s());
        if (d.evicted_idle_max_s >= 0) {
            w.Gauge("mooncake_ssd_evicted_key_idle_max_seconds",
                    "Largest idle seconds among the keys of the latest SSD "
                    "eviction round",
                    d.evicted_idle_max_s);
            w.Gauge("mooncake_ssd_evicted_key_idle_min_seconds",
                    "Smallest idle seconds among the keys of the latest SSD "
                    "eviction round",
                    d.evicted_idle_min_s);
        }
        w.Counter("mooncake_ssd_evicted_keys_never_read_total",
                  "Evicted SSD keys never read between their write and their "
                  "eviction",
                  d.evicted_never_read);
        w.Counter("mooncake_ssd_evicted_keys_no_access_record_total",
                  "Evicted SSD keys loaded at startup and not read since, "
                  "whose last access is unknown",
                  d.evicted_no_access_record);
        w.Counter("mooncake_ssd_eviction_refused_total",
                  "Eviction notices the master answered with an error",
                  d.refused_notices);
        w.Counter("mooncake_ssd_late_evictions_total",
                  "Keys evicted while being registered, told after",
                  d.late_evictions);
        w.Gauge("mooncake_ssd_evict_if_idle",
                "Whether the master has BatchEvictDiskReplicaIfIdle: -1 not "
                "known yet, 0 no, 1 yes",
                d.evict_if_idle);
        w.Counter("mooncake_ssd_if_idle_notices_total",
                  "Eviction notices sent as BatchEvictDiskReplicaIfIdle",
                  d.if_idle_notices);
        w.Counter("mooncake_ssd_if_idle_kept_groups_total",
                  "Buckets of them the master kept: read where this disk "
                  "did not see, after the next bucket to go",
                  d.if_idle_kept_groups);
        w.Counter("mooncake_ssd_if_idle_kept_keys_total",
                  "Keys of those buckets", d.if_idle_kept_keys);
        w.Counter("mooncake_ssd_rescans_total", "Rescans of the disk",
                  d.rescans);
        w.Counter("mooncake_ssd_rescanned_keys_total",
                  "Keys registered by rescans", d.rescanned_keys);
        w.Gauge("mooncake_ssd_rescan_running", "1 while a rescan runs",
                d.rescan_running);
        w.Counter("mooncake_ssd_remove_alls_total",
                  "Remove-all requests of the master done", d.remove_alls);
        w.Counter("mooncake_ssd_promotions_total",
                  "Values promoted from this disk to memory", d.promotions);
        w.Counter("mooncake_ssd_promotion_failures_total",
                  "Promotions that failed", d.promotion_failures);
        w.Counter("mooncake_ssd_promotion_batches_total",
                  "Batches executed by the disk tier promotion path",
                  d.promotion_batches);
        w.Counter("mooncake_ssd_promotion_bytes_total",
                  "Bytes promoted from this disk to memory", d.promotion_bytes);
        w.Counter("mooncake_ssd_promotion_staging_rejects_total",
                  "Promotion batches rejected by low-priority staging reserve",
                  d.promotion_staging_rejects);
        w.Gauge("mooncake_ssd_batch_promotion_rpc",
                "Whether the master has BatchPromotion*: -1 unknown, 0 no, "
                "1 yes",
                d.batch_promotion_rpc);
    }
    if (ec_) {
        // Erasure coding (erasure-coding.md): the state alone while it has
        // never been on.
        const auto e = ec_->GetStats();
        w.Gauge("mooncake_ec_active",
                "Erasure coding: -1 not known yet, 0 off (the master does not "
                "have it, or has it off), 1 on",
                e.state);
        if (e.ever_active) {
            w.Gauge("mooncake_ec_outbox_events",
                    "Bucket events not taken by the master yet", e.outbox);
            w.Counter("mooncake_ec_outbox_overflows_total",
                      "Times the outbox overflowed, a full report then",
                      e.outbox_overflows);
            w.Counter("mooncake_ec_full_reports_total",
                      "Full reports of this disk's buckets the master took",
                      e.full_reports);
            w.Counter("mooncake_ec_heartbeats_total",
                      "EcHeartbeats sent, the pages of full reports included",
                      e.heartbeats);
            w.Counter("mooncake_ec_heartbeat_failures_total",
                      "EcHeartbeats not taken", e.heartbeat_failures);
            w.Counter("mooncake_ec_events_sent_total",
                      "Bucket events (sealed, gone) the master took",
                      e.events_sent);
            w.Counter("mooncake_ec_epoch_changes_total",
                      "New BucketManager epochs seen (a new leader, a restart)",
                      e.epoch_changes);
            static constexpr std::array<const char*, 5> kTypes = {
                "other", "encode", "rebuild", "delete_parity", "delete_bucket"};
            const auto by_type = [&](const char* name, const char* help,
                                     const std::array<uint64_t, 5>& n) {
                w.Header(name, "counter", help);
                for (size_t t = 0; t < kTypes.size(); ++t) {
                    w.Sample(name, n[t],
                             prom::Writer::Label("type", kTypes[t]));
                }
            };
            by_type("mooncake_ec_tasks_received_total",
                    "Tasks the master gave, by type", e.tasks_received);
            by_type("mooncake_ec_tasks_done_total", "Tasks done, by type",
                    e.tasks_done);
            by_type("mooncake_ec_tasks_failed_total",
                    "Tasks that failed, by type", e.tasks_failed);
            w.Counter("mooncake_ec_tasks_dropped_total",
                      "Tasks not run: given before the first full report, of "
                      "an epoch over, or EC off",
                      e.tasks_dropped);
            w.Counter("mooncake_ec_encode_read_bytes_total",
                      "Bytes of other hosts' buckets read to encode",
                      e.encode_read_bytes);
            w.Counter("mooncake_ec_parity_written_bytes_total",
                      "Bytes of parity written to this disk", e.parity_bytes);
            w.Counter("mooncake_ec_encode_dropped_members_total",
                      "Members left out of stripes encoded: gone, or failing",
                      e.dropped_members);
            if (data_) {
                // EC's buffers other hosts write into (receive chunks,
                // decode staging), kept out of use after a read of them
                // gave up without its owner saying it was done.
                const auto q = data_->GetEcQuarantine();
                w.Gauge("mooncake_ec_quarantined_bytes",
                        "Bytes of EC's buffers kept out of use: another host "
                        "may still write into them for a read given up on",
                        q.bytes);
                w.Counter("mooncake_ec_quarantines_total",
                          "Bucket range reads whose buffer was kept out of "
                          "use, their owner not saying it was done",
                          q.quarantined);
                w.Counter("mooncake_ec_quarantine_releases_total",
                          "Of them, given back: their owner said so later",
                          q.released);
            }
            w.Gauge("mooncake_ec_parity_buckets", "Parity buckets on this disk",
                    e.parities);
            w.Counter("mooncake_ec_parities_deleted_total",
                      "Parity buckets deleted: asked by the master, of an "
                      "epoch over, or EC off",
                      e.parities_deleted);
            w.Counter("mooncake_ec_stripe_idle_asks_total",
                      "Stripes of parity buckets about to be evicted asked of "
                      "the master (EcStripeIdle)",
                      e.stripe_idle_stripes);
            w.Counter("mooncake_ec_stripe_idle_failures_total",
                      "EcStripeIdle calls that failed (their parity buckets "
                      "evicted, but the degraded stripes')",
                      e.stripe_idle_failures);
            w.Counter("mooncake_ec_stripe_idle_kept_total",
                      "Parity buckets kept, their stripes' members read more "
                      "recently than the engine would keep",
                      e.stripe_idle_kept);
            // Degraded stripes and rebuilds (erasure-coding.md 7.3, 7.4,
            // 15.8).
            w.Gauge("mooncake_ec_degraded_stripes",
                    "Stripes of this disk's parities the master has "
                    "degraded, as it last said",
                    e.degraded);
            w.Counter("mooncake_ec_degraded_parities_kept_total",
                      "Parity buckets kept from eviction, their stripes "
                      "degraded (to be rebuilt from them)",
                      e.degraded_kept);
            w.Counter("mooncake_ec_rebuild_tasks_total",
                      "Rebuilds of a stripe's member run on this host, its "
                      "parity's",
                      e.rebuilds);
            w.Counter("mooncake_ec_rebuild_ok_total", "Rebuilds done",
                      e.tasks_done[lm::kEcTaskRebuild]);
            w.Counter("mooncake_ec_rebuild_failed_total", "Rebuilds failed",
                      e.tasks_failed[lm::kEcTaskRebuild]);
            w.Counter("mooncake_ec_rebuild_read_bytes_total",
                      "Bytes read to rebuild: the parity's on this disk, the "
                      "other members' on theirs",
                      e.rebuild_read_bytes);
            w.Counter("mooncake_ec_rebuild_keys_total",
                      "Values rebuilt, written to this disk", e.rebuild_keys);
            w.Counter("mooncake_ec_rebuild_bytes_total", "Their bytes",
                      e.rebuild_bytes);
            w.Counter("mooncake_ec_rebuild_crc_dropped_keys_total",
                      "Values rebuilt not as their records say (crc), not "
                      "written",
                      e.rebuild_crc_dropped);
            static constexpr std::array<const char*, 4> kReplaced = {
                "other", "replaced", "already_here", "gone"};
            w.Header("mooncake_ec_rebuild_replace_results_total", "counter",
                     "ReplaceLocalDisk's answers for the values rebuilt, by "
                     "kind (gone: deleted here)");
            for (size_t r = 0; r < kReplaced.size(); ++r) {
                w.Sample("mooncake_ec_rebuild_replace_results_total",
                         e.replace_results[r],
                         prom::Writer::Label("result", kReplaced[r]));
            }
            if (remote_read_) {
                const auto r = remote_read_->GetStats();
                w.Header("mooncake_ec_range_serve_total", "counter",
                         "Reads of this disk's bucket ranges for other hosts, "
                         "by how they ended");
                w.Sample("mooncake_ec_range_serve_total",
                         r.range_reads - r.range_read_failures,
                         prom::Writer::Label("result", "ok"));
                w.Sample("mooncake_ec_range_serve_total", r.range_read_failures,
                         prom::Writer::Label("result", "failed"));
                w.Counter("mooncake_ec_range_serve_bytes_total",
                          "Their bytes written", r.range_bytes);
                w.Counter("mooncake_ec_range_serve_deadline_misses_total",
                          "Their ranges not written: past the deadline",
                          r.range_deadline_misses);
            }
            // Decode reads (erasure-coding.md 5, 15.4).
            if (data_) {
                const auto d = data_->GetStats();
                w.Counter("mooncake_ec_decode_reads_total",
                          "Decode reads: rounds of gets decoding values "
                          "whose host or disk failed",
                          d.ec_decode_reads);
                w.Counter("mooncake_ec_decode_keys_total",
                          "Values they decoded or tried to", d.ec_decode_keys);
                w.Counter("mooncake_ec_decode_ok_total", "Of them, decoded",
                          d.ec_decode_ok);
                w.Counter("mooncake_ec_decode_failed_total",
                          "Of them, not decoded (misses): their stripe gone, "
                          "another of its hosts down, or past the deadline",
                          d.ec_decode_failed);
                w.Counter("mooncake_ec_decode_direct_keys_total",
                          "Of them, decoded without a first read: their "
                          "host known down",
                          d.ec_decode_direct);
                w.Counter("mooncake_ec_decode_reselected_keys_total",
                          "Values of stripes read from another host's "
                          "replica rather than decoded, their first read "
                          "failed",
                          d.ec_decode_reselected);
                w.Counter("mooncake_ec_decode_waves_total",
                          "Waves of decode reads: their values in turn, "
                          "the decode staging too small for all at once",
                          d.ec_decode_waves);
                w.Counter("mooncake_ec_decode_read_bytes_total",
                          "Bytes of bucket ranges read to decode",
                          d.ec_decode_bytes);
                w.Counter("mooncake_ec_list_unsupported_total",
                          "Masters found without BatchGetReplicaListEc "
                          "(asked BatchGetReplicaList instead)",
                          d.ec_list_unsupported);
                w.Histogram("mooncake_ec_decode_latency_us",
                            "Decode reads, from their start until their "
                            "values are in the caller's buffers, their waits "
                            "for the decode staging included (us)",
                            metrics_->ec_decode_us);
                w.Histogram("mooncake_ec_decode_staging_wait_us",
                            "Waits of decode reads for room in the decode "
                            "staging (us)",
                            metrics_->ec_decode_staging_wait_us);
                const auto staging = data_->GetEcStaging();
                w.Gauge("mooncake_ec_decode_staging_bytes",
                        "The buffer other hosts write decode reads into",
                        staging.bytes);
                w.Gauge("mooncake_ec_decode_staging_free_bytes",
                        "Its free bytes", staging.free_bytes);
                w.Gauge("mooncake_ec_decode_staging_waiters",
                        "Decode reads waiting for room in it", staging.waiters);
            }
        }
    }
    if (data_) {
        // Leases on other hosts found unreachable (real-client.md 9.8), by
        // what of theirs is read: the disk (by its real client) or the
        // memory (by TE).
        const auto d = data_->GetStats();
        const std::string disk = prom::Writer::Label("of", "disk"),
                          memory = prom::Writer::Label("of", "memory");
        const auto both = [&](const char* name, const char* type,
                              const char* help, uint64_t of_disk,
                              uint64_t of_memory) {
            w.Header(name, type, help);
            w.Sample(name, of_disk, disk);
            w.Sample(name, of_memory, memory);
        };
        both("mooncake_peer_lease_down", "gauge",
             "Other hosts whose reads fail at once now", d.peers_down,
             d.memory_peers_down);
        both("mooncake_peer_lease_trips_total", "counter",
             "Times another host was found unreachable",
             d.peers_found_unreachable, d.memory_peers_found_unreachable);
        both("mooncake_peer_lease_releases_total", "counter",
             "Times one was reachable again", d.peers_back,
             d.memory_peers_back);
        both("mooncake_peer_lease_forgotten_total", "counter",
             "Times one down was forgotten, no read asking for it",
             d.peers_forgotten, d.memory_peers_forgotten);
        // Refused by a lease, by what was asked: a disk's reads (calls to
        // its real client), a memory's gets and puts; and their keys,
        // failed at once (gets as failures, puts revoked).
        const std::string get = prom::Writer::Label("op", "get"),
                          put = prom::Writer::Label("op", "put");
        w.Header("mooncake_peer_lease_refused_total", "counter",
                 "Requests to another host down failed at once, by what of "
                 "it and the operation");
        w.Sample("mooncake_peer_lease_refused_total", d.peer_calls_refused,
                 disk + "," + get);
        w.Sample("mooncake_peer_lease_refused_total", d.memory_reads_refused,
                 memory + "," + get);
        w.Sample("mooncake_peer_lease_refused_total", d.memory_writes_refused,
                 memory + "," + put);
        w.Header("mooncake_peer_lease_refused_keys_total", "counter",
                 "Their keys");
        w.Sample("mooncake_peer_lease_refused_keys_total", d.peer_keys_refused,
                 disk + "," + get);
        w.Sample("mooncake_peer_lease_refused_keys_total",
                 d.memory_read_keys_refused, memory + "," + get);
        w.Sample("mooncake_peer_lease_refused_keys_total",
                 d.memory_write_keys_refused, memory + "," + put);
        both("mooncake_peer_lease_probes_total", "counter",
             "Probes of one down: an empty call; a TCP connection to its TE",
             d.peer_probes, d.memory_probes);
        both("mooncake_peer_lease_probes_answered_total", "counter",
             "Those answered", d.peer_probes_answered,
             d.memory_probes_answered);
        // Cross-host replicas (mooncake-2.0/cross-host-replica.md), under
        // 1.x's names.
        w.Counter("client_replica_breaker_reselected_total",
                  "Reads that took another replica because the owner of the "
                  "one they would have taken is found unreachable or has "
                  "lost its heartbeat with the master",
                  d.replicas_reselected);
        w.Counter("client_offload_backup_read_on_failure_total",
                  "LOCAL_DISK reads sent to a second replica because the read "
                  "from the first failed",
                  d.backup_reads_on_failure);
        w.Counter("client_offload_backup_read_on_slow_total",
                  "LOCAL_DISK reads sent to a second replica because the "
                  "first phase from the first had not answered within the "
                  "threshold",
                  d.backup_reads_on_slow);
        w.Counter("client_offload_backup_read_won_total",
                  "LOCAL_DISK reads read from the second replica",
                  d.backup_reads_won);
        w.Counter("mooncake_client_partial_puts_total",
                  "Puts of cross-host replicas committed with some of their "
                  "replicas only, the others failed",
                  d.partial_puts);
    }
    if (remote_read_) {
        const auto r = remote_read_->GetStats();
        w.Header("mooncake_remote_ssd_serve_total", "counter",
                 "Reads of this disk for other hosts, by how and how they "
                 "ended");
        const std::string push = prom::Writer::Label("mode", "push"),
                          pull = prom::Writer::Label("mode", "pull");
        const std::string ok = prom::Writer::Label("result", "ok"),
                          failed = prom::Writer::Label("result", "failed");
        w.Sample("mooncake_remote_ssd_serve_total",
                 r.pushes - r.push_failures, push + "," + ok);
        w.Sample("mooncake_remote_ssd_serve_total", r.push_failures,
                 push + "," + failed);
        w.Sample("mooncake_remote_ssd_serve_total", r.pulls - r.pull_failures,
                 pull + "," + ok);
        w.Sample("mooncake_remote_ssd_serve_total", r.pull_failures,
                 pull + "," + failed);
        w.Header("mooncake_remote_ssd_serve_bytes_total", "counter",
                 "Their bytes");
        w.Sample("mooncake_remote_ssd_serve_bytes_total", r.pushed_bytes, push);
        w.Sample("mooncake_remote_ssd_serve_bytes_total", r.pulled_bytes, pull);
        w.Counter("mooncake_remote_ssd_serve_pulls_expired_total",
                  "Pulled values the reader did not release in time",
                  r.pulls_expired);
        w.Counter("mooncake_remote_ssd_serve_fences_total",
                  "Fences of pushes asked by readers", r.fences);
        w.Counter("mooncake_remote_ssd_serve_refreshes_total",
                  "Readers' memory descriptions fetched again before a push, "
                  "as they had registered more",
                  r.destination_refreshes);
        w.Header("mooncake_client_push_owner_deadline_refused_total", "counter",
                 "Pushes with the reader's deadline on this host's clock (v4) "
                 "not written. reason=deadline: groups (of up to 16 values "
                 "and 8 MiB) past their deadline, the reader's or this "
                 "host's; reason=clock_stepped: whole pushes refused as this "
                 "host's clock stepped");
        w.Sample("mooncake_client_push_owner_deadline_refused_total",
                 r.owner_deadline_misses,
                 prom::Writer::Label("reason", "deadline"));
        w.Sample("mooncake_client_push_owner_deadline_refused_total",
                 r.clock_step_refusals,
                 prom::Writer::Label("reason", "clock_stepped"));
        w.Counter("mooncake_client_push_owner_clock_steps_total",
                  "Steps of this host's wall clock seen by the pushes and "
                  "clock samples it served",
                  r.clock_steps);
        w.Counter("mooncake_remote_ssd_serve_low_priority_staging_rejects_total",
                  "Low-priority remote SSD reads rejected by the staging P0 "
                  "reserve",
                  r.low_priority_staging_rejects);
    }
    if (staging_) {
        w.Gauge("mooncake_staging_bytes",
                "The buffer other hosts' reads of this disk are read into",
                staging_->size());
        w.Gauge("mooncake_staging_free_bytes", "Its free bytes",
                staging_->free_bytes());
        w.Gauge("mooncake_staging_p0_reserve_bytes",
                "Bytes reserved for P0 foreground reads",
                staging_->reserved_bytes());
        w.Gauge("mooncake_staging_waiters", "Reads waiting for room in it",
                staging_->waiters());
    }
    if (read_staging_) {
        w.Gauge("mooncake_read_staging_bytes",
                "The buffer this host's reads of this disk are read into when "
                "the caller's buffer cannot take them in place",
                read_staging_->size());
        w.Gauge("mooncake_read_staging_free_bytes", "Its free bytes",
                read_staging_->free_bytes());
        w.Gauge("mooncake_read_staging_p0_reserve_bytes",
                "Bytes reserved for P0 foreground local disk reads",
                read_staging_->reserved_bytes());
        w.Gauge("mooncake_read_staging_waiters", "Gets waiting for room in it",
                read_staging_->waiters());
    }
    if (router_) router_->RenderMetrics(w);
    if (local_engine_) Render(w, local_engine_->GetStats());
    std::string text = w.Take();
    // In this process: the memory engine's own (memory-engine.md 4.5).
    if (engine_) text += memory_engine::RenderMetrics(engine_->GetStats());
    return text;
}

size_t RealClient::staging_free_bytes() const {
    return staging_ ? staging_->free_bytes() : 0;
}

size_t RealClient::read_staging_free_bytes() const {
    return read_staging_ ? read_staging_->free_bytes() : 0;
}

int RealClient::rpc_port() const { return server_ ? server_->port() : 0; }

async_simple::coro::Lazy<void> RealClient::ExpireDummyClients() {
    const auto every = std::min<std::chrono::milliseconds>(
        std::chrono::seconds(5), options_.dummy_ttl / 2);
    while (co_await monitor_sleeper_->Sleep(every)) {
        registry_->ExpireIdle(options_.dummy_ttl);
    }
}

void RealClient::Stop() {
    if (!started_) return;
    // Nothing is scraped from here on: it reads every part.
    if (http_) http_->Stop();
    http_.reset();
    started_ = false;
    // New dummy calls fail from now on.
    if (stub_) stub_->SetBackend(nullptr);
    // Other hosts' reads first: they read the disk and write over TE.
    if (stub_) stub_->SetPeerBackend(nullptr);
    if (remote_read_) {
        remote_read_->Stop();
        const auto r = remote_read_->GetStats();
        LOG(INFO) << "real client: remote reads served: " << r.pushes
                  << " pushes (" << r.push_failures << " failed, "
                  << r.pushed_bytes << " bytes), " << r.pulls << " pulls ("
                  << r.pull_failures << " failed, " << r.pulled_bytes
                  << " bytes, " << r.pulls_expired << " expired), " << r.fences
                  << " fences";
    }
    // Erasure coding first: its tasks read other hosts' buckets through the
    // data path; the disk tier's notices ask through it.
    {
        std::lock_guard lock(session_for_router_mutex_);
        ec_for_router_ = nullptr;
    }
    if (ec_) ec_->Stop();
    // The disk tier: its notices and offloads use the session.
    relay_.Set(nullptr);
    {
        std::lock_guard lock(session_for_router_mutex_);
        disk_for_router_ = nullptr;
    }
    if (disk_) {
        disk_->Stop();
        const DiskTier::Stats d = disk_->GetStats();
        LOG(INFO) << "real client: disk tier: " << d.offloaded << " offloaded ("
                  << d.offload_failures << " failed), " << d.evicted_keys
                  << " evicted in " << d.eviction_notices << " notices ("
                  << d.refused_notices << " refused), " << d.rescans
                  << " rescans of " << d.rescanned_keys << " keys, "
                  << d.promotions << " promotions";
    }
    {
        std::lock_guard lock(session_for_router_mutex_);
        data_for_router_ = nullptr;
    }
    if (data_) {
        data_->Stop();  // its watches of calls to other real clients
        const DataPath::Stats d = data_->GetStats();
        LOG(INFO) << "real client: data path: " << d.puts << " puts ("
                  << d.put_failures << " failed), " << d.gets << " gets ("
                  << d.get_failures << " failed, " << d.get_misses
                  << " missed), " << d.disk_reads << " reads of this disk, "
                  << d.remote_disk_reads << " batches from other disks ("
                  << d.remote_pushes << " pushed, " << d.remote_pulls
                  << " pulled, " << d.remote_fences << " fenced, "
                  << d.remote_disk_failures << " failed, "
                  << d.remote_disk_bytes << " bytes), " << d.local_copy_bytes
                  << " bytes copied in this host, " << d.transfer_bytes
                  << " bytes transferred";
    }
    if (monitor_sleeper_) {
        std::promise<void> stopped;
        io_->control()->schedule([&] {
            monitor_sleeper_->Stop();
            stopped.set_value();
        });
        stopped.get_future().wait();
        monitor_.WaitIdle();
    }
    // In this process the memory goes with us: unregister it first. In its
    // own process it stays, and so does its registration (same client id).
    if (engine_) engine_->Close(options_.memory_grace);
    if (listener_) listener_->Close();
    if (memory_) memory_->Stop();
    // No callback reaches the session from here on; the router itself
    // goes last: the session and the data path look up in it until the
    // IO threads stop.
    {
        std::lock_guard lock(session_for_router_mutex_);
        session_for_router_ = nullptr;
    }
    if (session_) session_->Stop();
    // Transfers in flight are dropped, their coroutines not resumed; then
    // the IO threads stop.
    if (ipc_) ipc_->Stop();
    if (poller_) poller_->Stop();
    if (workers_) workers_->Stop();
    if (read_workers_) read_workers_->Stop();
    if (coalesce_copy_workers_) coalesce_copy_workers_->Stop();
    if (server_) server_->stop();
    engine_.reset();
    registrar_.reset();
    listener_.reset();
    memory_.reset();
    session_.reset();
    keys_.reset();
    if (local_engine_) local_engine_->Close();
    local_engine_.reset();
    ipc_.reset();
    remote_read_.reset();
    if (staging_registered_) {
        options_.transfer_engine->unregisterLocalMemory(staging_->base());
        staging_registered_ = false;
    }
    staging_.reset();  // after the engine closed: it was a fixed buffer of it
    read_staging_.reset();  // as staging_
    disk_.reset();
    ec_.reset();  // after the engine closed: it was its bucket observer
    dummy_.reset();
    data_.reset();
    registry_.reset();
    poller_.reset();
    monitor_sleeper_.reset();
    workers_.reset();
    read_workers_.reset();
    coalesce_copy_workers_.reset();
    io_.reset();
    router_.reset();
    stub_.reset();
    server_.reset();
    metrics_.reset();
}

}  // namespace mooncake::v2::real_client
