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

#include "mooncake_v2/real_client/data_path.h"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <exception>
#include <future>
#include <optional>
#include <thread>
#include <tuple>

#include <stdlib.h>

#include <async_simple/Executor.h>
#include <async_simple/coro/Collect.h>
#include <async_simple/coro/Mutex.h>
#include <glog/logging.h>
#include <ylt/coro_io/coro_io.hpp>
#include <ylt/coro_rpc/coro_rpc_client.hpp>

#include "dummy/wire.h"
#include "real_client/data_path_ec.h"
#include "real_client/read_flights.h"
#include "real_client/read_observer.h"
#include "real_client/remote_read.h"
#include "real_client/staging_pool.h"

#include "config.h"  // transfer engine: globalConfig
#include "transfer_engine.h"
#include "transfer_metadata.h"

namespace mooncake::v2::real_client {

using async_simple::coro::Lazy;

namespace {

// Reads of another host's memory in one get, none ended this long: the host is
// down for the reads after (real-client.md 9.8). A read of a live one takes
// milliseconds; TE takes seconds to fail one of a host gone.
constexpr std::chrono::milliseconds kMemoryStallAfter{2000};

// A batch this small is sorted by master on the IO thread (a hash and a
// lookup a key: well under a microsecond each); a bigger one on a worker.
constexpr size_t kSortInline = 16;
// A master not connected to: its keys fail at once this long after, the
// leader unchanged, not waiting for a connection each.
constexpr std::chrono::milliseconds kMasterRetryAfter{1000};

uint64_t RoundUp(uint64_t n, uint64_t unit) {
    return (n + unit - 1) / unit * unit;
}

template <typename V>
std::vector<V> Pick(const std::vector<V>& all, const std::vector<size_t>& at) {
    std::vector<V> out;
    out.reserve(at.size());
    for (size_t i : at) out.push_back(all[i]);
    return out;
}

// Strip size for key-major multi-waiter read-coalescing fan-out: keeps the hot
// source strip resident in per-core L2 across waiters without splitting values
// up to 256 KiB.
constexpr size_t kCoalesceCopyStripBytes = 256 * 1024;

// Appends contiguous (dst, src, length) byte slices copying `size` bytes
// from `src` parts into `dst` parts; skips identical addresses.
void AppendPartCopies(
    const std::vector<DataPath::Part>& src,
    const std::vector<DataPath::Part>& dst, uint64_t size,
    std::vector<std::tuple<char*, const char*, size_t>>& out) {
    size_t si = 0, di = 0;
    size_t so = 0, doff = 0;
    uint64_t left = size;
    while (left > 0 && si < src.size() && di < dst.size()) {
        const size_t savail = src[si].size - so;
        const size_t davail = dst[di].size - doff;
        if (savail == 0) {
            ++si;
            so = 0;
            continue;
        }
        if (davail == 0) {
            ++di;
            doff = 0;
            continue;
        }
        const size_t len = static_cast<size_t>(
            std::min<uint64_t>(left, std::min(savail, davail)));
        char* d = dst[di].ptr + doff;
        const char* s = src[si].ptr + so;
        if (d != s) out.emplace_back(d, s, len);
        so += len;
        doff += len;
        left -= len;
    }
}

// A coroutine run beside the caller's on `executor`, awaited with Wait(),
// and not under a collectAll: a coroutine under one has the collectAll's
// cancellation slot, and async_simple chains a handler to that slot at each
// collectAll the coroutine awaits, leaking the one before (Slot::
// chainedSignal stores without freeing). A decode awaits one each wave.
class Beside {
   public:
    Beside(Lazy<void> lazy, async_simple::Executor* executor) {
        std::move(lazy).via(executor).start([this](auto&&) { done_.Set(); });
    }
    Beside(const Beside&) = delete;
    Beside& operator=(const Beside&) = delete;
    OneShot::Awaiter Wait() { return done_.Wait(); }

   private:
    OneShot done_;
};

// A put that commits the memory replicas it wrote (1.x's
// IsCrossHostPartialPut): given more of them than it asked for, and only
// them (mooncake-2.0/cross-host-replica.md 4.3).
bool PartialPut(const lm::ReplicateConfig& config,
                const std::vector<lm::ReplicaDescriptor>& replicas) {
    if (config.nof_replica_num != 0 || config.dfs_replica_num != 0) {
        return false;
    }
    size_t memory = 0;
    for (const auto& r : replicas) {
        if (!r.memory()) return false;
        ++memory;
    }
    return memory > config.replica_num;
}

}  // namespace

struct DataPath::Channel {
    explicit Channel(coro_io::ExecutorWrapper<>* e)
        : executor(e), sleeper(e), clock_sleeper(e) {}
    coro_io::ExecutorWrapper<>* executor;
    // The watches of this thread's calls to other real clients (Watch),
    // and on the first thread the probers of hosts down (Reprobe,
    // ReprobeMemory); stopped by DataPath::Stop.
    Sleeper sleeper;
    // On the first thread, the sampler of owners' clocks (SampleClocks):
    // woken for a new owner; stopped with the other.
    Sleeper clock_sleeper;
    InFlight watches;
    // Other real clients, by their RPC address: reads of their disks.
    struct Peer {
        std::shared_ptr<coro_rpc::coro_rpc_client> rpc;
        bool connected = false;
        // The peer's health epoch when this connected: a newer one means it
        // was found unreachable since, and a new connection is made.
        uint64_t epoch = 0;
        // Which connection `rpc` is: one more each new one.
        uint64_t connection = 0;
        // PushCapabilities, as answered on this connection.
        std::optional<uint64_t> capabilities;
        async_simple::coro::Mutex connect_mutex;
    };
    std::map<std::string, std::unique_ptr<Peer>> peers;
    // Each cluster's master, by cluster id, as master-router finds it:
    // connected to the first time it is needed, again on a new leader.
    struct Master {
        Master(const lm::Uuid& id, coro_io::ExecutorWrapper<>* e)
            : client(id, e) {}
        lm::MasterClient client;
        int64_t leader_version = 0;  // of the leader connected to
        // DataPath::masters_gone_ when it connected: a newer one means it
        // may have gone (a restart at the same address), and it is
        // connected to again.
        uint64_t gone = 0;
        // The last connection that failed: to which leader, when.
        std::string failed_leader;
        std::chrono::steady_clock::time_point failed_at{};
    };
    std::map<std::string, std::unique_ptr<Master>> masters;
};

// Which master each key of a batch goes to.
struct DataPath::Split {
    // The clusters the keys are on (by first key), then those only some
    // were on (a scaling's transition).
    std::vector<std::string> clusters;
    // Each key's index into `clusters`, and each cluster's keys; both
    // empty with one cluster: the batch goes whole.
    std::vector<uint32_t> of;
    std::vector<std::vector<size_t>> keys;
    // Each key's previous cluster, into `clusters`, while its vnode is
    // moving (master-router.md 3.2), else kNoPrevious; empty: none moves.
    std::vector<uint32_t> previous;
};

// Whole-batch single-flight registry for DataPath::Get (read-coalescing.md
// 3.5): keyed by BatchId, indexed by member storage_key for Put invalidation.
struct DataPath::BatchFlights {
    struct Payload {
        // Waiter's caller-owned parts in canonical BatchOrder order.
        std::vector<std::vector<Part>> items;
    };
    struct Published {
        GetSource source = GetSource::kSsdLocal;
        // When the leader finished copying into waiters' parts, so a waiter
        // whose non-coalesced reads (e.g. memory_remote) took longer still
        // attributes this source's completion to when the data arrived.
        std::chrono::steady_clock::time_point done_at{};
    };
    using Table = ReadFlights<std::string, Published, Payload>;
    Table table;
};

// Values read from another host's disk, in one call to its real client.
struct DataPath::RemoteRead {
    std::string endpoint;  // the owner's RPC address
    std::vector<size_t> keys;
    std::vector<std::string> storage_keys;
    std::vector<int64_t> sizes;
    std::vector<std::vector<Part>> parts;
    // Each key's backup (BackupOwner) for a HedgedPull, empty: none. Only
    // with remote_push off and Backup Read on.
    std::vector<std::string> backups;
};

// The data moves of one call.
struct DataPath::Transfers {
    struct Copy {
        char* dst;
        const char* src;
        size_t size;
    };
    // Copies within this host, and the key of each; into a replica (a put)
    // or out of one.
    std::vector<Copy> copies;
    bool copies_write = false;
    // Memory replicas: counted as 1.x's mooncake_transfer_*_bytes. Not
    // other hosts' disks (pulled or pushed): they have their own.
    bool memory_replicas = true;
    // I/O and staging priority for SSD reads; non-kP0 reads do not block P0
    // staging or pollute foreground get/SSD SLI metrics.
    local_engine::Priority disk_priority = local_engine::Priority::kP0;
    std::vector<size_t> copy_key;
    // TE requests, and the key of each.
    std::vector<TransferRequest> requests;
    std::vector<size_t> request_key;
    // For a get: the TE address of each segment read (by its handle), whose
    // lease its reads renew or end (DataPath::Run); and the thread's
    // channel, to time them on.
    std::map<uint64_t, std::string> memory_peers;
    Channel* channel = nullptr;
    // Reads from this host's disk: a value into its parts.
    struct DiskRead {
        size_t key = 0;
        std::string storage_key;
        std::vector<Part> parts;
        uint64_t size = 0;
        // When the parts cannot take the read in place (several, too short,
        // or not aligned for the engine): read into `staged`, a piece of
        // the batch's block of the read staging, or without one into
        // `staging`; then copied out on a read worker.
        char* staged = nullptr;
        std::unique_ptr<char, decltype(&::free)> staging{nullptr, &::free};
        local_engine::Slice value;
        ErrorCode result = ErrorCode::INTERNAL_ERROR;
    };
    std::vector<DiskRead> disk_reads;
    // Observing coalescing: disk_reads in flight, until they are in their
    // parts.
    ReadObserver::Batch disk_observed;
    // Coalescing on: awaited right after disk_reads are in their parts and
    // read staging is freed, before recording disk_done.
    std::function<Lazy<void>()> disk_on_done;
    // Reads from other hosts' disks, one group per host.
    std::map<std::string, RemoteRead> remote_reads;
    // Observing coalescing: each remote_reads owner group in flight, kept
    // outside RemoteRead so HedgedPull can copy RemoteRead.
    std::map<std::string, ReadObserver::Batch> remote_observed;
    // Per key: one of its moves failed; why, for a disk read.
    std::vector<bool> failed;
    std::vector<std::optional<ErrorCode>> disk_error;
    // For a put: its replicas, the keys' in order ("slots"); which failed;
    // each TE request's (a copy does not fail). A put given more memory
    // replicas than it asked for commits those written (cross-host
    // replicas, 4.3).
    std::vector<bool> slot_failed;
    std::vector<size_t> request_slot;
    // For a get: the keys whose read of another host's disk failed so that
    // a read of another replica may make up for it (remote_push on, 4.4.2).
    std::vector<bool> retry;
    // When each kind of move was done, if there were any: the copies, the
    // TE requests, this host's disk, other hosts' disks (a batch get times
    // its sources by them).
    using Clock = std::chrono::steady_clock;
    Clock::time_point copies_done{}, requests_done{}, disk_done{},
        remote_done{};
};

DataPath::DataPath(Options options, IoThreads* io, WorkerPool* write_workers,
                   WorkerPool* read_workers, TransferPoller* poller,
                   TransferEngine* engine,
                   const master_router::MasterRouter* router,
                   lm::Uuid client_id, MemorySegmentHost* memory,
                   local_engine::LocalEngine* disk, StagingPool* read_staging,
                   WorkerPool* coalesce_copy_workers)
    : options_(std::move(options)),
      own_metrics_(options_.metrics ? nullptr
                                    : std::make_unique<ClientMetrics>()),
      metrics_(options_.metrics ? options_.metrics : own_metrics_.get()),
      io_(io),
      write_workers_(write_workers),
      read_workers_(read_workers),
      coalesce_copy_workers_(coalesce_copy_workers ? coalesce_copy_workers
                                                   : read_workers),
      poller_(poller),
      engine_(engine),
      router_(router),
      client_id_(client_id),
      memory_(memory),
      disk_(disk),
      read_staging_(read_staging),
      observer_(options_.read_coalesce == ReadCoalesceMode::kObserve
                    ? std::make_unique<ReadObserver>()
                    : nullptr),
      flights_(options_.read_coalesce == ReadCoalesceMode::kOn
                   ? std::make_unique<BatchFlights>()
                   : nullptr),
      te_endpoint_(engine ? engine->getLocalIpAndPort() : ""),
      incarnation_(lm::NewUuid()),
      disk_leases_(options_.peer_down_for, options_.peer_forget_after),
      memory_leases_(options_.peer_down_for, options_.peer_forget_after),
      clock_(options_.clock ? options_.clock : &system_clock_) {
    for (size_t i = 0; i < io_->size(); ++i) {
        channels_.push_back(std::make_unique<Channel>(io_->executor(i)));
    }
    if (observer_) metrics_->get_observed.on = true;
    if (flights_) metrics_->get_coalesced.on = true;
}

void DataPath::ClearReadFlights() {
    if (flights_) flights_->table.Clear();
}

void DataPath::MastersMayHaveGone() {
    masters_gone_.fetch_add(1);
    // A master without BatchGetReplicaListEc may be back as one with it.
    if (any_ec_list_missing_.load(std::memory_order_acquire)) {
        std::lock_guard lock(ec_mutex_);
        ec_list_missing_.clear();
    }
}

void DataPath::LeaderChanged(const master_router::Route& route) {
    if (route.leader.empty() || stopped_.load()) return;
    if (any_ec_list_missing_.load(std::memory_order_acquire)) {
        std::lock_guard lock(ec_mutex_);
        ec_list_missing_.erase(route.leader);  // another process there
    }
    for (auto& channel : channels_) {
        Channel* c = channel.get();
        c->executor->schedule([c, id = route.cluster_id, leader = route.leader,
                               version = route.leader_version] {
            auto it = c->masters.find(id);
            if (it == c->masters.end()) return;
            Channel::Master& m = *it->second;
            if (m.client.address() == leader && m.leader_version == version) {
                return;
            }
            // The next call connects to the new one (MasterFor).
            m.client.Close();
        });
    }
}

// Stop ran (RealClient::Stop), with the IO threads still running. The
// decode staging's registration ends here: nothing writes into it after.
DataPath::~DataPath() {
    if (ec_staging_ && engine_) {
        engine_->unregisterLocalMemory(ec_staging_->base());
    }
}

void DataPath::Stop() {
    if (stopped_.exchange(true)) return;
    ClearReadFlights();
    for (auto& channel : channels_) {
        std::promise<void> woken;
        channel->executor->schedule([&] {
            channel->sleeper.Stop();
            channel->clock_sleeper.Stop();
            woken.set_value();
        });
        woken.get_future().wait();
        channel->watches.WaitIdle();
    }
}

Lazy<DataPath::Channel*> DataPath::ChannelHere() {
    auto* executor = co_await async_simple::CurrentExecutor{};
    const size_t i = io_->IndexOf(executor);
    if (i == io_->size()) {
        LOG(DFATAL) << "real client: data path called off the IO threads";
        co_return nullptr;
    }
    co_return channels_[i].get();
}

Lazy<DataPath::Split> DataPath::SplitByMaster(
    const std::vector<std::string>& keys, WorkerPool* workers) {
    const auto* router = router_;
    Split split;
    // One master for every vnode (no table): nothing to sort.
    if (auto only = router->OnlyCluster()) {
        split.clusters.push_back(std::move(only->cluster_id));
        co_return split;
    }
    auto sort = [&] {
        auto sorted = router->Sort(keys);
        if (!sorted || sorted->clusters.size() <= 1) {
            // Not ready: the root's, failed as it has no leader yet. (A key
            // moving has two: one alone has none.)
            split.clusters.push_back(sorted && !sorted->clusters.empty()
                                         ? sorted->clusters[0].cluster_id
                                         : router->root_cluster_id());
            return;
        }
        for (auto& c : sorted->clusters) {
            split.clusters.push_back(std::move(c.cluster_id));
        }
        split.of = std::move(sorted->of);
        split.previous = std::move(sorted->previous);
        split.keys.resize(split.clusters.size());
        for (size_t i = 0; i < split.of.size(); ++i) {
            split.keys[split.of[i]].push_back(i);
        }
    };
    if (keys.size() <= kSortInline) {
        sort();
    } else {
        co_await workers->Run(sort);
    }
    const size_t on = std::count_if(split.keys.begin(), split.keys.end(),
                                    [](const auto& k) { return !k.empty(); });
    if (on > 1) ++counters_.split_batches;
    co_return split;
}

const char* DataPath::ToString(PreviousOp op) {
    switch (op) {
        case PreviousOp::kGet:
            return "get";
        case PreviousOp::kExist:
            return "exist";
        case PreviousOp::kSize:
            return "size";
    }
    return "?";
}

template <typename T, typename Missed, typename Call>
Lazy<void> DataPath::AskPrevious(Channel* channel, const Split& split,
                                 Results<T>& results, Missed missed, Call call,
                                 PreviousOp op,
                                 std::vector<bool>* found_there) {
    if (split.previous.empty()) co_return;
    const size_t n = results.size();
    std::vector<size_t> again;
    for (size_t i = 0; i < n; ++i) {
        if (split.previous[i] != master_router::MasterRouter::kNoPrevious &&
            missed(results[i])) {
            again.push_back(i);
        }
    }
    if (again.empty()) co_return;
    auto& counts = counters_.previous[static_cast<size_t>(op)];
    counts.lookups += again.size();
    // The same clusters, each key at its previous one.
    Split before;
    before.clusters = split.clusters;
    before.of.assign(n, 0);
    before.keys.resize(split.clusters.size());
    for (size_t i : again) {
        before.of[i] = split.previous[i];
        before.keys[split.previous[i]].push_back(i);
    }
    auto answers =
        co_await ByMaster<T>(channel, before, n, &again, std::move(call));
    for (size_t j = 0; j < again.size(); ++j) {
        auto& a = answers[j];
        if (a && !missed(a)) {
            results[again[j]] = std::move(a);
            if (found_there) (*found_there)[again[j]] = true;
            ++counts.hits;
        } else if (!a && !missed(a)) {
            // Not reachable, or failed: the miss stands.
            ++counts.failures;
        }
    }
}

Lazy<lm::MasterClient*> DataPath::MasterFor(Channel* channel,
                                            const std::string& cluster_id) {
    auto route = router_->Get(cluster_id);
    if (!route || route->leader.empty()) co_return nullptr;
    auto& slot = channel->masters[cluster_id];
    if (!slot) {
        slot = std::make_unique<Channel::Master>(client_id_, channel->executor);
        slot->client.set_observer(options_.metrics);
    }
    Channel::Master* other = slot.get();
    // A new leader, the same address restarted (a new version), or one
    // that may have gone (MastersMayHaveGone): connected to anew, at once.
    const uint64_t gone = masters_gone_.load();
    const bool moved = other->leader_version != route->leader_version ||
                       other->client.address() != route->leader ||
                       other->gone != gone;
    if (moved) other->failed_leader.clear();
    if (!moved && other->client.connected()) co_return &other->client;
    if (other->failed_leader == route->leader &&
        std::chrono::steady_clock::now() - other->failed_at <
            kMasterRetryAfter) {
        co_return nullptr;
    }
    // Taken as the one connected to before the connection is up: another
    // call on this thread meanwhile waits for this connection (Connect's
    // lock), not replacing it. A new leader may not listen yet (Simple HA
    // says who leads first): waited for, the calls holding, rather than
    // failing them for kMasterRetryAfter.
    other->leader_version = route->leader_version;
    other->gone = gone;
    const ErrorCode connected = co_await other->client.Connect(
        route->leader, /*force=*/moved,
        moved ? lm::MasterClient::kNewLeaderWait
              : std::chrono::milliseconds(0));
    if (connected != ErrorCode::OK) {
        LOG_EVERY_N(WARNING, 100)
            << "real client: cannot connect to cluster " << cluster_id
            << "'s master " << route->leader << ": " << toString(connected);
        other->failed_leader = route->leader;
        other->failed_at = std::chrono::steady_clock::now();
        co_return nullptr;
    }
    other->failed_leader.clear();
    co_return &other->client;
}

template <typename T, typename Call>
Lazy<void> DataPath::AtMaster(Channel* channel, const std::string& cluster_id,
                              const std::vector<size_t>* keys,
                              const std::vector<size_t>* slots, Call* call,
                              Results<T>* out) {
    lm::MasterClient* master = co_await MasterFor(channel, cluster_id);
    Results<T> answers;
    if (master) answers = co_await (*call)(*master, keys);
    if (!master || answers.size() != keys->size()) {
        if (!master) counters_.keys_without_master += keys->size();
        for (size_t j = 0; j < keys->size(); ++j) {
            (*out)[(*slots)[j]] = tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        co_return;
    }
    for (size_t j = 0; j < keys->size(); ++j) {
        (*out)[(*slots)[j]] = std::move(answers[j]);
    }
}

template <typename T, typename Call>
Lazy<DataPath::Results<T>> DataPath::ByMaster(Channel* channel,
                                              const Split& split, size_t n,
                                              const std::vector<size_t>* only,
                                              Call call) {
    const size_t m = only ? only->size() : n;
    if (split.of.empty()) {
        // One master: the call as it was before there were more.
        lm::MasterClient* master =
            co_await MasterFor(channel, split.clusters[0]);
        if (!master) {
            counters_.keys_without_master += m;
            co_return Results<T>(m, tl::make_unexpected(ErrorCode::RPC_FAIL));
        }
        co_return co_await call(*master, only);
    }
    // Each master's keys, and where their answers go.
    std::vector<std::vector<size_t>> own_keys, own_slots;
    const std::vector<std::vector<size_t>>* keys = &split.keys;
    const std::vector<std::vector<size_t>>* slots = &split.keys;
    if (only) {
        own_keys.resize(split.clusters.size());
        own_slots.resize(split.clusters.size());
        for (size_t j = 0; j < only->size(); ++j) {
            const uint32_t c = split.of[(*only)[j]];
            own_keys[c].push_back((*only)[j]);
            own_slots[c].push_back(j);
        }
        keys = &own_keys;
        slots = &own_slots;
    }
    Results<T> out(m);
    std::vector<Lazy<void>> calls;
    for (size_t c = 0; c < split.clusters.size(); ++c) {
        if ((*keys)[c].empty()) continue;
        calls.push_back(AtMaster<T>(channel, split.clusters[c], &(*keys)[c],
                                    &(*slots)[c], &call, &out));
    }
    co_await async_simple::coro::collectAll(std::move(calls));
    co_return out;
}

Lazy<tl::expected<int64_t, ErrorCode>> DataPath::RemoveAllAt(
    Channel* channel, std::string cluster_id, bool force) {
    lm::MasterClient* master = co_await MasterFor(channel, cluster_id);
    if (!master) co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    auto removed = co_await master->RemoveAll(force, options_.tenant_id);
    if (!removed) co_return removed;
    // 1.x answers an error as a negative count.
    if (*removed < 0) {
        co_return tl::make_unexpected(static_cast<ErrorCode>(*removed));
    }
    co_return removed;
}

Lazy<tl::expected<uint64_t, ErrorCode>> DataPath::OpenSegment(
    const std::string& endpoint) {
    {
        std::lock_guard lock(segments_mutex_);
        auto it = segments_.find(endpoint);
        if (it != segments_.end()) co_return it->second;
    }
    // A handshake with the peer the first time: off the IO thread.
    SegmentHandle handle = static_cast<SegmentHandle>(-1);
    co_await write_workers_->Run(
        [&] { handle = engine_->openSegment(endpoint); });
    if (handle == static_cast<SegmentHandle>(-1)) {
        LOG(WARNING) << "real client: cannot open TE segment " << endpoint;
        co_return tl::make_unexpected(ErrorCode::TRANSFER_FAIL);
    }
    std::lock_guard lock(segments_mutex_);
    segments_.emplace(endpoint, handle);
    co_return handle;
}

Lazy<bool> DataPath::RefreshSegment(const std::string& endpoint) {
    auto handle = co_await OpenSegment(endpoint);
    if (!handle) co_return false;
    // As TE does for an address its copy does not have: the peer asked
    // again (a handshake), off the IO thread.
    bool fetched = false;
    co_await write_workers_->Run([&] {
        fetched = engine_->getMetadata()->getSegmentDescByID(
                      static_cast<SegmentHandle>(*handle),
                      /*force_update=*/true) != nullptr;
    });
    if (!fetched) {
        LOG(WARNING) << "real client: cannot fetch the TE segment description "
                        "of "
                     << endpoint << " again";
    }
    co_return fetched;
}

Lazy<void> DataPath::Run(Transfers& t) {
    std::optional<BatchID> batch;
    if (!t.requests.empty()) {
        batch = engine_->allocateBatchID(t.requests.size());
        const Status submitted = engine_->submitTransfer(*batch, t.requests);
        if (!submitted.ok()) {
            LOG(WARNING) << "real client: submitting " << t.requests.size()
                         << " transfers failed: " << submitted.ToString();
        }
        uint64_t read = 0, written = 0;
        for (const auto& r : t.requests) {
            (r.opcode == TransferRequest::WRITE ? written : read) += r.length;
        }
        counters_.transfer_bytes += read + written;
        if (t.memory_replicas) {
            if (t.disk_priority == local_engine::Priority::kP0) {
                metrics_->transfer_read_bytes += read;
            }
            metrics_->transfer_write_bytes += written;
        }
    }
    // The copies (spread over the workers by bytes), the TE requests and the
    // disk reads at once, each noting when it is done: a batch get times its
    // sources by that.
    auto copies = [&]() -> Lazy<void> {
        WorkerPool* workers = t.copies_write ? write_workers_ : read_workers_;
        const size_t groups = std::min(workers->size(), t.copies.size());
        uint64_t total = 0;
        for (const auto& c : t.copies) total += c.size;
        const uint64_t per_group = (total + groups - 1) / groups;
        std::vector<std::function<void()>> work;
        size_t begin = 0;
        while (begin < t.copies.size()) {
            size_t end = begin;
            uint64_t bytes = 0;
            while (end < t.copies.size() &&
                   (bytes < per_group || end == begin)) {
                bytes += t.copies[end++].size;
            }
            work.push_back([&t, begin, end] {
                for (size_t i = begin; i < end; ++i) {
                    std::memcpy(t.copies[i].dst, t.copies[i].src,
                                t.copies[i].size);
                }
            });
            begin = end;
        }
        co_await workers->RunAll(std::move(work));
        counters_.local_copy_bytes += total;
        if (t.copies_write || t.disk_priority == local_engine::Priority::kP0) {
            (t.copies_write ? metrics_->transfer_write_bytes
                            : metrics_->transfer_read_bytes) += total;
        }
        t.copies_done = Transfers::Clock::now();
    };
    auto requests = [&]() -> Lazy<void> {
        // Every task is waited for, failed ones too: then the batch frees.
        TransferResult result;
        if (t.memory_peers.empty()) {
            result = co_await poller_->Wait(*batch, t.requests.size());
        } else {
            // A get: each segment's reads, as they end, tell whether its
            // host answers (NoteMemoryPeers).
            auto ended = std::make_unique<std::atomic<uint8_t>[]>(
                t.requests.size());
            bool over = false;
            coro_io::period_timer timer(t.channel->executor);
            auto wait = [&]() -> Lazy<void> {
                result = co_await poller_->Wait(*batch, t.requests.size(),
                                                ended.get());
                over = true;
                timer.cancel();
            };
            auto stall = [&]() -> Lazy<void> {
                timer.expires_after(kMemoryStallAfter);
                co_await timer.async_await();
                if (!over) NoteStalledPeers(t, ended.get());
            };
            std::vector<Lazy<void>> both;
            both.push_back(wait());
            both.push_back(stall());
            co_await async_simple::coro::collectAll(std::move(both));
            NoteMemoryPeers(t, result);
        }
        for (size_t i = 0; i < t.requests.size(); ++i) {
            if (i >= result.task_ok.size() || !result.task_ok[i]) {
                t.failed[t.request_key[i]] = true;
                if (!t.request_slot.empty()) {
                    t.slot_failed[t.request_slot[i]] = true;
                }
            }
        }
        t.requests_done = Transfers::Clock::now();
        if (!engine_->freeBatchID(*batch).ok()) {
            LOG(WARNING) << "real client: freeing a transfer batch failed";
        }
    };
    // This host's disk, at kP0 (local-engine.md 3.0, GetItem): a value is
    // read straight into its part when that is one, at an address aligned to
    // the engine's zero-copy alignment, and holds the value's blocks; any
    // other into a piece of the batch's block of the read staging, aligned,
    // then copied to its parts on a read worker. Never into memory the
    // engine would copy through itself, on its own workers.
    auto disk = [&]() -> Lazy<void> {
        struct ReleaseObserved {
            ReadObserver::Batch* batch;
            ~ReleaseObserved() { *batch = {}; }
        } release_observed{&t.disk_observed};
        const auto disk_start = std::chrono::steady_clock::now();
        const uint64_t align = disk_->ZeroCopyAlignment();
        auto in_place = [&](const Transfers::DiskRead& r) {
            if (r.parts.size() != 1) return false;
            // An engine that always copies: into the part, as it may.
            if (align == 0) return r.parts[0].size >= r.size;
            return reinterpret_cast<uintptr_t>(r.parts[0].ptr) % align == 0 &&
                   r.parts[0].size >= RoundUp(r.size, align);
        };
        uint64_t staged_bytes = 0;
        for (const auto& r : t.disk_reads) {
            if (!in_place(r)) {
                staged_bytes +=
                    RoundUp(disk_->ReadCapacity(r.size), StagingPool::kUnit);
            }
        }
        StagingPool::Block block;
        bool staged_rejected = false;
        const bool low_priority =
            t.disk_priority != local_engine::Priority::kP0;
        if (staged_bytes > 0 && read_staging_ != nullptr) {
            if (low_priority) {
                block = read_staging_->TryAcquireLowPriority(staged_bytes);
                if (!block.ptr) {
                    staged_rejected = true;
                    ++counters_.low_priority_staging_rejects;
                }
            } else if (staged_bytes <= read_staging_->size()) {
                block = co_await read_staging_->Acquire(staged_bytes);
            }
        }
        std::vector<local_engine::GetItem> items;
        std::vector<size_t> submitted;
        items.reserve(t.disk_reads.size());
        submitted.reserve(t.disk_reads.size());
        uint64_t at = 0;
        for (size_t idx = 0; idx < t.disk_reads.size(); ++idx) {
            auto& r = t.disk_reads[idx];
            local_engine::Slice dest;
            if (in_place(r)) {
                dest = {r.parts[0].ptr, r.parts[0].size};
            } else if (staged_rejected) {
                r.result = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
                continue;
            } else {
                const uint64_t capacity = disk_->ReadCapacity(r.size);
                if (block.ptr != nullptr) {
                    r.staged = block.ptr + at;
                    at += RoundUp(capacity, StagingPool::kUnit);
                } else {
                    // Without a read staging (tests), or a batch larger
                    // than all of it.
                    r.staging.reset(static_cast<char*>(::aligned_alloc(
                        StagingPool::kUnit,
                        RoundUp(capacity, StagingPool::kUnit))));
                    r.staged = r.staging.get();
                }
                dest = {r.staged, capacity};
            }
            items.push_back({.key = r.storage_key, .dest = dest});
            submitted.push_back(idx);
        }
        std::chrono::microseconds disk_took{0};
        if (!items.empty()) {
            OneShot disk_done;
            disk_->SubmitGet(
                std::move(items), t.disk_priority,
                [&t, &submitted](size_t i, ErrorCode result,
                                 local_engine::Slice value) {
                    auto& r = t.disk_reads[submitted[i]];
                    r.result = result;
                    r.value = value;
                },
                [&disk_done, &disk_took, disk_start] {
                    disk_took = Since(disk_start);
                    disk_done.Set();
                });
            co_await disk_done.Wait();
        }
        // Out of the staging, or to the start of the part when the engine
        // read the blocks around the value: on the read workers.
        std::vector<std::function<void()>> moves;
        uint64_t read_values = 0, read_bytes = 0;
        for (auto& r : t.disk_reads) {
            ++counters_.disk_reads;
            if (r.result != ErrorCode::OK || r.value.size != r.size) {
                if (r.result == ErrorCode::OK)
                    r.result = ErrorCode::INTERNAL_ERROR;
                if (low_priority &&
                    r.result == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS) {
                    VLOG(1) << "real client: low-priority local disk read "
                               "rejected by read_staging P0 reserve";
                } else if (r.result != ErrorCode::OBJECT_NOT_FOUND) {
                    ++counters_.disk_read_failures;
                    LOG(WARNING) << "real client: reading a value from this "
                                    "host's disk failed: "
                                 << toString(r.result);
                }
                t.failed[r.key] = true;
                t.disk_error[r.key] = r.result;
                continue;
            }
            counters_.disk_read_bytes += r.size;
            ++read_values;
            read_bytes += r.size;
            const char* from = static_cast<const char*>(r.value.ptr);
            if (r.staged != nullptr) {
                counters_.disk_staged_bytes += r.size;
                moves.push_back([&r, from] {
                    uint64_t at = 0;
                    for (const auto& p : r.parts) {
                        if (at == r.size) break;
                        const uint64_t n =
                            std::min<uint64_t>(p.size, r.size - at);
                        std::memcpy(p.ptr, from + at, n);
                        at += n;
                    }
                });
            } else if (from != r.parts[0].ptr) {
                moves.push_back(
                    [&r, from] { std::memmove(r.parts[0].ptr, from, r.size); });
            }
        }
        // This disk's batch, as 1.x's BatchLoad: the values read. Isolated from
        // low-priority background reads so foreground SSD SLIs stay clean.
        if (!low_priority && !submitted.empty()) {
            metrics_->ssd_read_ops += read_values;
            metrics_->ssd_read_bytes += read_bytes;
            metrics_->ssd_read_us.Observe(disk_took.count());
        }
        co_await read_workers_->RunAll(std::move(moves));
        if (block.ptr != nullptr) read_staging_->Free(block);
        t.disk_observed = {};
        if (t.disk_on_done) co_await t.disk_on_done();
        t.disk_done = Transfers::Clock::now();
    };
    // The disk reads first: the local engine queues them and reads while
    // the rest goes on.
    std::vector<Lazy<void>> parts;
    if (!t.disk_reads.empty()) parts.push_back(disk());
    if (!t.copies.empty()) parts.push_back(copies());
    if (batch) parts.push_back(requests());
    if (parts.size() == 1) {
        co_await std::move(parts[0]);
    } else if (!parts.empty()) {
        co_await async_simple::coro::collectAll(std::move(parts));
    }
}

bool DataPath::OnThisDisk(const lm::ReplicaDescriptor& r) const {
    const lm::LocalDiskDescriptor* d = r.local_disk();
    return disk_ != nullptr && d != nullptr &&
           r.status == lm::ReplicaStatus::COMPLETE &&
           d->client_id == client_id_;
}

template <typename Usable>
const lm::ReplicaDescriptor* DataPath::ChooseIf(
    const lm::GetReplicaListResponse& list, const LocalSegment* local,
    Usable usable) const {
    // As 1.x's SelectBestReplica: a replica in this host first, then the
    // first remote memory replica, then this host's disk, then another
    // host's.
    const auto& replicas = list.replicas;
    const lm::ReplicaDescriptor* remote = nullptr;
    const lm::ReplicaDescriptor* disk = nullptr;
    const lm::ReplicaDescriptor* remote_disk = nullptr;
    for (size_t i = 0; i < replicas.size(); ++i) {
        const auto& r = replicas[i];
        if (r.status != lm::ReplicaStatus::COMPLETE || !usable(i)) continue;
        const lm::MemoryDescriptor* m = r.memory();
        if (!m) {
            if (!disk && OnThisDisk(r)) disk = &r;
            if (!remote_disk && r.local_disk() && !OnThisDisk(r)) {
                remote_disk = &r;
            }
            continue;
        }
        if (local &&
            m->buffer_descriptor.transport_endpoint_ == local->te_endpoint) {
            return &r;
        }
        if (!remote) remote = &r;
    }
    if (remote) return remote;
    return disk ? disk : remote_disk;
}

bool DataPath::Unreadable(const lm::GetReplicaListResponse& list, size_t i,
                          const LocalSegment* local) {
    // Lost by the master: this host's replicas too (this client lost it).
    if (list.HeartbeatLostMs(i) > 0) return true;
    const auto& r = list.replicas[i];
    if (const lm::MemoryDescriptor* m = r.memory()) {
        const std::string& at = m->buffer_descriptor.transport_endpoint_;
        return !(local && at == local->te_endpoint) &&
               memory_leases_.IsDown(at);
    }
    if (const lm::LocalDiskDescriptor* d = r.local_disk()) {
        return !OnThisDisk(r) && disk_leases_.IsDown(d->transport_endpoint);
    }
    return false;
}

const lm::ReplicaDescriptor* DataPath::Choose(
    const lm::GetReplicaListResponse& list, const LocalSegment* local) {
    const lm::ReplicaDescriptor* plain =
        ChooseIf(list, local, [](size_t) { return true; });
    if (!plain) return nullptr;
    // As 1.x's SelectAvoiding: another replica, of another host or kind,
    // while one will do; none will: the plain choice (it fails at once if
    // its owner's lease holds).
    std::vector<bool> unreadable(list.replicas.size());
    bool any = false;
    for (size_t i = 0; i < list.replicas.size(); ++i) {
        unreadable[i] = Unreadable(list, i, local);
        any |= unreadable[i];
    }
    if (!any || !unreadable[plain - list.replicas.data()]) return plain;
    const lm::ReplicaDescriptor* other =
        ChooseIf(list, local, [&](size_t i) { return !unreadable[i]; });
    if (!other) return plain;
    ++counters_.replicas_reselected;
    return other;
}

std::string DataPath::BackupOwner(const lm::GetReplicaListResponse& list,
                                  const std::string& owner,
                                  const LocalSegment* local) {
    for (size_t i = 0; i < list.replicas.size(); ++i) {
        const auto& r = list.replicas[i];
        const lm::LocalDiskDescriptor* d = r.local_disk();
        if (!d || r.status != lm::ReplicaStatus::COMPLETE || OnThisDisk(r) ||
            d->transport_endpoint == owner || Unreadable(list, i, local)) {
            continue;
        }
        return d->transport_endpoint;
    }
    return {};
}

Lazy<DataPath::Results<void>> DataPath::Put(
    std::vector<std::string> keys, std::vector<std::vector<Part>> parts,
    lm::ReplicateConfig config, bool single) {
    const size_t n = keys.size();
    Results<void> results(n);
    counters_.puts += n;
    if (parts.size() != n || config.prefer_alloc_in_same_node) {
        // As 1.x: prefer_alloc_in_same_node is not supported for a put.
        counters_.put_failures += n;
        co_return Results<void>(n,
                                tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    }
    if (flights_) {
        flights_->table.DetachMembers([&](auto&& detach) {
            std::string sk;
            for (const auto& k : keys) {
                sk.clear();
                sk.reserve(options_.tenant_id.size() + 1 + k.size());
                sk.append(options_.tenant_id);
                sk.push_back('\0');
                sk.append(k);
                detach(sk);
            }
        });
    }
    if (!options_.host_id.empty()) config.host_id = options_.host_id;
    std::vector<uint64_t> sizes(n, 0);
    for (size_t i = 0; i < n; ++i) {
        for (const auto& p : parts[i]) sizes[i] += p.size;
    }
    Channel* channel = co_await ChannelHere();
    if (!channel) {
        co_return Results<void>(n,
                                tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
    }
    // Each key's master: its start, end or revoke all go there, whatever
    // the table says meanwhile.
    const Split split = co_await SplitByMaster(keys, write_workers_);
    auto starts = co_await ByMaster<lm::MasterClient::ReplicaList>(
        channel, split, n, nullptr,
        [&](lm::MasterClient& master, const std::vector<size_t>* at)
            -> Lazy<Results<lm::MasterClient::ReplicaList>> {
            if (!at) {
                co_return co_await master.BatchPutStart(keys, sizes, config,
                                                        options_.tenant_id);
            }
            co_return co_await master.BatchPutStart(
                Pick(keys, *at), Pick(sizes, *at), config, options_.tenant_id);
        });

    const auto local = memory_ ? memory_->local() : nullptr;
    Transfers t;
    t.failed.assign(n, false);
    t.copies_write = true;
    t.channel = channel;
    // The hosts whose memory this put writes, and whether it may: one found
    // unreachable a moment ago fails its keys at once, not given to TE, so
    // that the rest of the batch does not wait for it (real-client.md 9.8).
    std::map<std::string, bool> admitted_peers;
    std::vector<bool> started(n, false);
    // A key given more memory replicas than it asked for (a cross-host
    // second one, mooncake-2.0/cross-host-replica.md 4.3): each written,
    // one failing does not fail the others, and the put ends with those
    // written; else as before, all or none. Its replicas' slots.
    std::vector<bool> partial(n, false);
    std::vector<std::pair<size_t, size_t>> slots(n, {0, 0});  // first, count
    std::vector<uint64_t> slot_id;
    for (size_t i = 0; i < n; ++i) {
        if (!starts[i]) {
            if (starts[i].error() != ErrorCode::OBJECT_ALREADY_EXISTS) {
                results[i] = tl::make_unexpected(starts[i].error());
            }
            continue;
        }
        started[i] = true;
        partial[i] = PartialPut(config, *starts[i]);
        slots[i].first = slot_id.size();
        size_t memory_replicas = 0;
        for (const auto& replica : *starts[i]) {
            const lm::MemoryDescriptor* m = replica.memory();
            if (!m) {
                // NoF, DFS, disk at put: not in 2.0's scope.
                LOG(ERROR) << "real client: put " << keys[i]
                           << " got a replica that is not in memory";
                results[i] = tl::make_unexpected(ErrorCode::INVALID_REPLICA);
                t.failed[i] = true;
                break;
            }
            ++memory_replicas;
            const auto& to = m->buffer_descriptor;
            if (to.size_ < sizes[i]) {
                results[i] = tl::make_unexpected(ErrorCode::INVALID_REPLICA);
                t.failed[i] = true;
                break;
            }
            const size_t slot = slot_id.size();
            slot_id.push_back(replica.id);
            t.slot_failed.push_back(false);
            ++slots[i].second;
            char* here = local && to.transport_endpoint_ == local->te_endpoint
                             ? local->At(to.buffer_address_, sizes[i])
                             : nullptr;
            std::optional<uint64_t> handle;
            if (!here) {
                const std::string& peer = to.transport_endpoint_;
                auto admitted = admitted_peers.find(peer);
                if (admitted == admitted_peers.end()) {
                    const bool go = memory_leases_.Admit(peer) !=
                                    PeerLeases::Admission::kRefused;
                    if (!go) ++counters_.memory_writes_refused;
                    admitted = admitted_peers.emplace(peer, go).first;
                }
                std::optional<ErrorCode> failed;
                if (!admitted->second) {
                    ++counters_.memory_write_keys_refused;
                    failed = ErrorCode::TRANSFER_FAIL;
                } else {
                    auto opened = co_await OpenSegment(peer);
                    if (!opened) {
                        MemoryUnreachable(peer, "its TE handshake failed");
                        admitted->second = false;
                        failed = opened.error();
                    } else {
                        handle = *opened;
                        t.memory_peers.emplace(*handle, peer);
                    }
                }
                if (failed) {
                    if (partial[i]) {
                        // This replica only: the others are still written.
                        t.slot_failed[slot] = true;
                        continue;
                    }
                    results[i] = tl::make_unexpected(*failed);
                    t.failed[i] = true;
                    break;
                }
            }
            uint64_t offset = 0;
            for (const auto& p : parts[i]) {
                if (p.size == 0) continue;
                if (here) {
                    t.copies.push_back({here + offset, p.ptr, p.size});
                    t.copy_key.push_back(i);
                } else {
                    TransferRequest r;
                    r.opcode = TransferRequest::WRITE;
                    r.source = p.ptr;
                    r.target_id = *handle;
                    r.target_offset = to.buffer_address_ + offset;
                    r.length = p.size;
                    t.requests.push_back(r);
                    t.request_key.push_back(i);
                    t.request_slot.push_back(slot);
                }
                offset += p.size;
            }
        }
        if (!t.failed[i] && memory_replicas == 0) {
            results[i] = tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
            t.failed[i] = true;
        }
    }
    // A key that failed before its moves started has none to run; but one
    // that failed after some (a second replica refused) has: they go, and
    // the key is revoked.
    const auto moves_start = std::chrono::steady_clock::now();
    co_await Run(t);
    (single ? metrics_->put_us : metrics_->batch_put_us)
        .Observe(Since(moves_start).count());

    // Each partial key's outcome, by replica id: what the master commits.
    std::vector<lm::ReplicaWriteOutcome> outcome(n);
    std::vector<size_t> end_index, revoke_index;
    for (size_t i = 0; i < n; ++i) {
        if (!started[i]) continue;
        if (partial[i] && results[i]) {
            for (size_t s = slots[i].first;
                 s < slots[i].first + slots[i].second; ++s) {
                (t.slot_failed[s] ? outcome[i].failed : outcome[i].succeeded)
                    .push_back(slot_id[s]);
            }
            if (!outcome[i].succeeded.empty()) {
                if (!outcome[i].failed.empty()) ++counters_.partial_puts;
                end_index.push_back(i);
                continue;
            }
            results[i] = tl::make_unexpected(ErrorCode::TRANSFER_FAIL);
            revoke_index.push_back(i);
            continue;
        }
        if (t.failed[i]) {
            if (results[i]) {
                results[i] = tl::make_unexpected(ErrorCode::TRANSFER_FAIL);
            }
            revoke_index.push_back(i);
        } else {
            end_index.push_back(i);
        }
    }
    if (!end_index.empty()) {
        auto ended = co_await ByMaster<void>(
            channel, split, n, &end_index,
            [&](lm::MasterClient& master,
                const std::vector<size_t>* at) -> Lazy<Results<void>> {
                std::vector<lm::ObjectMeta> objects;
                objects.reserve(at->size());
                for (size_t i : *at) {
                    lm::ObjectMeta meta{.key = keys[i],
                                        .object_checksum = std::nullopt};
                    if (partial[i]) meta.replica_outcome = outcome[i];
                    objects.push_back(std::move(meta));
                }
                co_return co_await master.BatchPutEnd(std::move(objects),
                                                      lm::ReplicaType::ALL,
                                                      options_.tenant_id);
            });
        for (size_t j = 0; j < end_index.size(); ++j) {
            if (!ended[j]) {
                // As 1.x: failed, not revoked (the master drops a put not
                // ended after put_start_discard_timeout).
                results[end_index[j]] = tl::make_unexpected(ended[j].error());
            }
        }
        if (flights_) {
            flights_->table.DetachMembers([&](auto&& detach) {
                std::string sk;
                for (size_t j = 0; j < end_index.size(); ++j) {
                    if (!ended[j]) continue;
                    const std::string& k = keys[end_index[j]];
                    sk.clear();
                    sk.reserve(options_.tenant_id.size() + 1 + k.size());
                    sk.append(options_.tenant_id);
                    sk.push_back('\0');
                    sk.append(k);
                    detach(sk);
                }
            });
        }
    }
    if (!revoke_index.empty()) {
        auto revoked = co_await ByMaster<void>(
            channel, split, n, &revoke_index,
            [&](lm::MasterClient& master,
                const std::vector<size_t>* at) -> Lazy<Results<void>> {
                co_return co_await master.BatchPutRevoke(
                    Pick(keys, *at), lm::ReplicaType::ALL, options_.tenant_id);
            });
        for (size_t j = 0; j < revoked.size(); ++j) {
            if (!revoked[j]) {
                LOG(WARNING) << "real client: revoking the put of "
                             << keys[revoke_index[j]]
                             << " failed: " << toString(revoked[j].error());
            }
        }
    }
    for (const auto& r : results) {
        if (!r) ++counters_.put_failures;
    }
    co_return results;
}

Lazy<DataPath::Results<int64_t>> DataPath::Get(
    std::vector<std::string> keys, std::vector<std::vector<Part>> parts,
    bool single, local_engine::Priority priority) {
    co_return co_await GetImpl(std::move(keys), std::move(parts), single,
                               /*allow_coalesce=*/true, /*count_stats=*/true,
                               priority);
}

Lazy<DataPath::Results<int64_t>> DataPath::GetImpl(
    std::vector<std::string> keys, std::vector<std::vector<Part>> parts,
    bool single, bool allow_coalesce, bool count_stats,
    local_engine::Priority priority, std::vector<GetSource>* out_sources,
    std::vector<bool>* out_from_previous) {
    const bool foreground = priority == local_engine::Priority::kP0;
    const size_t n = keys.size();
    if (count_stats) counters_.gets += n;
    if (parts.size() != n) {
        if (count_stats) counters_.get_failures += n;
        co_return Results<int64_t>(
            n, tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    }
    Results<int64_t> results(n);
    Channel* channel = co_await ChannelHere();
    if (!channel) {
        co_return Results<int64_t>(
            n, tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
    }
    const auto start = std::chrono::steady_clock::now();
    const Split split = co_await SplitByMaster(keys, read_workers_);
    auto list = [&](lm::MasterClient& master, const std::vector<size_t>* at)
        -> Lazy<Results<lm::GetReplicaListResponse>> {
        co_return co_await master.BatchGetReplicaList(
            at ? Pick(keys, *at) : keys, options_.tenant_id);
    };
    // Erasure coding on (erasure-coding.md 5.1): the first query says too
    // where each value on SSD lies and its bucket's stripe. Off: as before,
    // none of what follows of it.
    std::unique_ptr<EcGet> ec;
    if (ec_reads()) ec = std::make_unique<EcGet>(n);
    auto list_ec = [&](lm::MasterClient& master, const std::vector<size_t>* at)
        -> Lazy<Results<lm::GetReplicaListResponse>> {
        co_return co_await ListWithStripes(master, at ? Pick(keys, *at) : keys,
                                           at, *ec);
    };
    auto lists = ec ? co_await ByMaster<lm::GetReplicaListResponse>(
                          channel, split, n, nullptr, list_ec)
                    : co_await ByMaster<lm::GetReplicaListResponse>(
                          channel, split, n, nullptr, list);
    // Moving vnodes' keys not at their new cluster: at the one they were
    // on (master-router.md 3.2), after it.
    std::vector<bool> from_previous(n, false);
    const auto missed =
        [](const tl::expected<lm::GetReplicaListResponse, ErrorCode>& r) {
            return !r && r.error() == ErrorCode::OBJECT_NOT_FOUND;
        };
    if (ec) {
        co_await AskPrevious<lm::GetReplicaListResponse>(
            channel, split, lists, missed, list_ec, PreviousOp::kGet,
            &from_previous);
    } else {
        co_await AskPrevious<lm::GetReplicaListResponse>(
            channel, split, lists, missed, list, PreviousOp::kGet,
            &from_previous);
    }

    const auto local = memory_ ? memory_->local() : nullptr;
    std::vector<std::chrono::steady_clock::time_point> lease_end(n);
    // Where each key is read from, if it is; for one read from another
    // host's disk, that host's real client.
    std::vector<GetSource> source(n, GetSource::kError);
    std::vector<std::string> disk_owner(n);
    auto ready = [&](Transfers& t) {
        t.failed.assign(n, false);
        t.disk_error.assign(n, std::nullopt);
        t.retry.assign(n, false);
        t.channel = channel;
        t.disk_priority = priority;
    };
    // Key i's read from one of `listed`'s replicas, into t; `admitted`: the
    // hosts whose memory t reads, and whether it may. `exclude`: a read of
    // another host's disk again (4.4.2), from any replica but those of that
    // host's real client and those Unreadable; none: false, nothing done.
    // `pick`: the replica to read, chosen by the caller (erasure coding);
    // with `exclude`, a read again (no backups asked).
    auto plan = [&](size_t i, const lm::GetReplicaListResponse& listed,
                    Transfers& t, std::map<std::string, bool>& admitted,
                    std::chrono::steady_clock::time_point asked,
                    const std::string* exclude,
                    const lm::ReplicaDescriptor* pick = nullptr) -> Lazy<bool> {
        const lm::ReplicaDescriptor* replica = pick;
        if (!replica && exclude) {
            replica = ChooseIf(listed, local.get(), [&](size_t j) {
                const lm::LocalDiskDescriptor* d =
                    listed.replicas[j].local_disk();
                return !(d && d->transport_endpoint == *exclude) &&
                       !Unreadable(listed, j, local.get());
            });
            if (!replica) co_return false;
        } else if (!replica) {
            replica = Choose(listed, local.get());
        }
        if (!replica) {
            bool on_ssd = false;
            for (const auto& r : listed.replicas) {
                on_ssd |= r.status == lm::ReplicaStatus::COMPLETE;
            }
            if (on_ssd) {
                // Only where this client does not read (NoF, DFS).
                ++counters_.ssd_only_misses;
                results[i] = tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
            } else {
                results[i] = tl::make_unexpected(ErrorCode::INVALID_REPLICA);
            }
            co_return true;
        }
        const uint64_t total = replica->memory()
                                   ? replica->memory()->buffer_descriptor.size_
                                   : replica->local_disk()->object_size;
        uint64_t capacity = 0;
        for (const auto& p : parts[i]) capacity += p.size;
        if (capacity < total) {
            LOG(ERROR) << "real client: get " << keys[i] << ": buffer of "
                       << capacity << " bytes for " << total;
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            co_return true;
        }
        lease_end[i] = asked + std::chrono::milliseconds(listed.lease_ttl_ms);
        if (!replica->memory() && !OnThisDisk(*replica)) {
            // On another host's disk: asked of its real client.
            results[i] = static_cast<int64_t>(total);
            source[i] = GetSource::kSsdRemote;
            if (total == 0) co_return true;
            const std::string& owner =
                replica->local_disk()->transport_endpoint;
            disk_owner[i] = owner;
            auto& group = t.remote_reads[owner];
            group.endpoint = owner;
            group.keys.push_back(i);
            group.storage_keys.push_back(options_.tenant_id + '\0' + keys[i]);
            group.sizes.push_back(static_cast<int64_t>(total));
            group.parts.push_back(parts[i]);
            // Pulled: where else to ask, if it is slow or fails (4.4.1).
            group.backups.push_back(
                !options_.remote_push && options_.backup_read && !exclude
                    ? BackupOwner(listed, owner, local.get())
                    : std::string());
            co_return true;
        }
        if (!replica->memory()) {
            // On this host's disk.
            results[i] = static_cast<int64_t>(total);
            source[i] = GetSource::kSsdLocal;
            if (total == 0) co_return true;
            Transfers::DiskRead read;
            read.key = i;
            read.storage_key = options_.tenant_id;
            read.storage_key.push_back('\0');
            read.storage_key += keys[i];
            read.parts = parts[i];
            read.size = total;
            t.disk_reads.push_back(std::move(read));
            co_return true;
        }
        const auto& from = replica->memory()->buffer_descriptor;
        const char* here =
            local && from.transport_endpoint_ == local->te_endpoint
                ? local->At(from.buffer_address_, total)
                : nullptr;
        source[i] = here ? GetSource::kMemoryLocal : GetSource::kMemoryRemote;
        std::optional<uint64_t> handle;
        if (!here && total > 0) {
            const std::string& peer = from.transport_endpoint_;
            // Its host found unreachable a moment ago: failed at once, not
            // given to TE (real-client.md 9.8). Asked once per get.
            auto it = admitted.find(peer);
            if (it == admitted.end()) {
                const bool go = memory_leases_.Admit(peer) !=
                                PeerLeases::Admission::kRefused;
                if (!go) ++counters_.memory_reads_refused;
                it = admitted.emplace(peer, go).first;
            }
            if (!it->second) {
                ++counters_.memory_read_keys_refused;
                results[i] = tl::make_unexpected(ErrorCode::TRANSFER_FAIL);
                co_return true;
            }
            auto opened = co_await OpenSegment(peer);
            if (!opened) {
                MemoryUnreachable(peer, "its TE handshake failed");
                it->second = false;
                results[i] = tl::make_unexpected(opened.error());
                co_return true;
            }
            handle = *opened;
            t.memory_peers.emplace(*handle, peer);
        }
        uint64_t offset = 0;
        for (const auto& p : parts[i]) {
            if (offset == total) break;
            const uint64_t length = std::min<uint64_t>(p.size, total - offset);
            if (length == 0) continue;
            if (here) {
                t.copies.push_back({p.ptr, here + offset, length});
                t.copy_key.push_back(i);
            } else {
                TransferRequest r;
                r.opcode = TransferRequest::READ;
                r.source = p.ptr;
                r.target_id = *handle;
                r.target_offset = from.buffer_address_ + offset;
                r.length = length;
                t.requests.push_back(r);
                t.request_key.push_back(i);
            }
            offset += length;
        }
        results[i] = static_cast<int64_t>(total);
        co_return true;
    };
    using FlightTicket = BatchFlights::Table::Ticket;
    struct LeaderItem {
        size_t key = 0;
        uint64_t size = 0;
        std::vector<Part> parts;
    };
    struct LeaderBatch {
        FlightTicket ticket;
        GetSource source = GetSource::kSsdLocal;
        std::vector<LeaderItem> items;
    };
    struct WaiterBatch {
        FlightTicket ticket;
        GetSource source = GetSource::kSsdLocal;
        std::vector<size_t> keys;
        uint64_t bytes = 0;
    };
    std::optional<LeaderBatch> local_leader;
    std::map<std::string, LeaderBatch> remote_leaders;
    std::vector<WaiterBatch> waiting;
    std::vector<bool> coalesced_ok(n, false);

    Transfers t;
    ready(t);

    // Whole-batch leader publication (read-coalescing.md 3.5, 5.3): all items
    // succeeded within lease -> Retire, fan out each key in 256 KiB strips to
    // waiters via dynamic work-stealing on coalesce_copy_workers_, Publish;
    // otherwise Abandon so waiters reread uncoalesced.
    auto publish_leader = [&](LeaderBatch& leader) -> Lazy<void> {
        if (!leader.ticket.IsLeader()) co_return;
        // If anything throws between Retire() and Publish() (even inside
        // collectAll), wake waiters immediately instead of blocking on peers.
        struct AbandonOnExit {
            LeaderBatch& leader;
            ~AbandonOnExit() { leader.ticket.Abandon(); }
        } abandon_guard{leader};
        const auto now = std::chrono::steady_clock::now();
        for (const auto& item : leader.items) {
            if (!results[item.key] || t.failed[item.key] ||
                now >= lease_end[item.key]) {
                leader.ticket.Abandon();
                co_return;
            }
        }
        auto waiters = leader.ticket.Retire();
        if (waiters.empty()) co_return;
        const auto copy_start = std::chrono::steady_clock::now();
        auto copy_key = [&](size_t m) -> uint64_t {
            const auto& src_parts = leader.items[m].parts;
            const uint64_t size = leader.items[m].size;
            if (size == 0) return 0;

            bool fast = src_parts.size() == 1 && src_parts[0].size >= size;
            const char* src = fast ? src_parts[0].ptr : nullptr;
            const uintptr_t src_addr = reinterpret_cast<uintptr_t>(src);
            if (fast) {
                for (const auto& w : waiters) {
                    const auto& dst_parts = w.items[m];
                    if (dst_parts.size() != 1 || dst_parts[0].size < size) {
                        fast = false;
                        break;
                    }
                    const uintptr_t dst_addr =
                        reinterpret_cast<uintptr_t>(dst_parts[0].ptr);
                    if (dst_addr != src_addr && dst_addr < src_addr + size &&
                        src_addr < dst_addr + size) {
                        fast = false;
                        break;
                    }
                }
            }

            uint64_t copied = 0;
            if (fast) {
                if (waiters.size() == 1 || size <= kCoalesceCopyStripBytes) {
                    for (const auto& w : waiters) {
                        char* dst = w.items[m][0].ptr;
                        if (dst == src) continue;
                        std::memmove(dst, src, static_cast<size_t>(size));
                        copied += size;
                    }
                } else {
                    for (uint64_t off = 0; off < size;
                         off += kCoalesceCopyStripBytes) {
                        const size_t len =
                            static_cast<size_t>(std::min<uint64_t>(
                                kCoalesceCopyStripBytes, size - off));
                        const char* s = src + off;
                        for (const auto& w : waiters) {
                            char* d = w.items[m][0].ptr;
                            if (d == src) continue;
                            std::memmove(d + off, s, len);
                            copied += len;
                        }
                    }
                }
                return copied;
            }

            std::vector<std::tuple<char*, const char*, size_t>> slices;
            for (const auto& w : waiters) {
                slices.clear();
                AppendPartCopies(src_parts, w.items[m], size, slices);
                for (const auto& [d, s, len] : slices) {
                    std::memmove(d, s, len);
                    copied += len;
                }
            }
            return copied;
        };

        const size_t nkeys = leader.items.size();
        uint64_t copied = 0;
        if (nkeys > 0) {
            if (coalesce_copy_workers_->size() == 0) {
                for (size_t m = 0; m < nkeys; ++m) {
                    copied += copy_key(m);
                }
            } else {
                const size_t groups =
                    std::min(coalesce_copy_workers_->size(), nkeys);
                std::atomic<size_t> next_key{0};
                std::atomic<uint64_t> total_bytes{0};
                std::vector<std::function<void()>> work;
                work.reserve(groups);
                for (size_t g = 0; g < groups; ++g) {
                    work.push_back([&copy_key, &next_key, &total_bytes, nkeys] {
                        uint64_t local_bytes = 0;
                        for (size_t m = next_key.fetch_add(
                                 1, std::memory_order_relaxed);
                             m < nkeys; m = next_key.fetch_add(
                                            1, std::memory_order_relaxed)) {
                            local_bytes += copy_key(m);
                        }
                        if (local_bytes > 0) {
                            total_bytes.fetch_add(local_bytes,
                                                  std::memory_order_relaxed);
                        }
                    });
                }
                co_await coalesce_copy_workers_->RunAll(std::move(work));
                copied = total_bytes.load(std::memory_order_relaxed);
            }
            if (copied > 0) counters_.local_copy_bytes += copied;
        }
        const auto published_at = Transfers::Clock::now();
        metrics_->get_coalesced.copy_us.Observe(
            std::chrono::duration_cast<std::chrono::microseconds>(published_at -
                                                                  copy_start)
                .count());
        leader.ticket.Publish({leader.source, published_at});
    };

    // tr's moves: the copies, the TE requests, this host's disk and every
    // other host's at once.
    auto read = [&](Transfers& tr, bool is_primary = false) -> Lazy<void> {
        if (tr.remote_reads.empty()) {
            co_await Run(tr);
            co_return;
        }
        auto remote = [&]() -> Lazy<void> {
            // A group's read ended: release observe guard or publish flight.
            auto one = [&](RemoteRead& group, ReadObserver::Batch* observed,
                           LeaderBatch* leader) -> Lazy<void> {
                struct ReleaseObserved {
                    ReadObserver::Batch* batch;
                    LeaderBatch* leader;
                    ~ReleaseObserved() {
                        if (batch) *batch = {};
                        if (leader) leader->ticket.Abandon();
                    }
                } release{observed, leader};
                co_await ReadRemoteDisk(channel, group, tr);
                if (leader) co_await publish_leader(*leader);
            };
            std::vector<Lazy<void>> owners;
            for (auto& [owner, group] : tr.remote_reads) {
                auto oit = tr.remote_observed.find(owner);
                auto lit = is_primary ? remote_leaders.find(owner)
                                      : remote_leaders.end();
                owners.push_back(one(
                    group,
                    oit == tr.remote_observed.end() ? nullptr : &oit->second,
                    lit == remote_leaders.end() ? nullptr : &lit->second));
            }
            co_await async_simple::coro::collectAll(std::move(owners));
            tr.remote_done = Transfers::Clock::now();
        };
        std::vector<Lazy<void>> all;
        all.push_back(Run(tr));
        all.push_back(remote());
        co_await async_simple::coro::collectAll(std::move(all));
    };

    {
        std::map<std::string, bool> admitted;
        for (size_t i = 0; i < n; ++i) {
            if (!lists[i]) {
                results[i] = tl::make_unexpected(lists[i].error());
                continue;
            }
            if (ec) {
                // A key of a stripe whose host is known down: decoded,
                // not read first (5.2).
                uint64_t capacity = 0;
                for (const auto& p : parts[i]) capacity += p.size;
                const lm::ReplicaDescriptor* replica =
                    ChooseEc(i, *lists[i], local.get(), capacity, *ec);
                if (ec->direct[i]) {
                    results[i] = static_cast<int64_t>(ec->prot[i]->size);
                    continue;
                }
                co_await plan(i, *lists[i], t, admitted, start, nullptr,
                              replica);
                continue;
            }
            co_await plan(i, *lists[i], t, admitted, start, nullptr);
        }
    }
    // Captured before flight registration so a leader publishing before the
    // waiter finishes planning other owners never precedes moves_start.
    const auto moves_start = Transfers::Clock::now();
    std::exception_ptr pending_err;
    try {
        // Low-priority background reads (e.g. Promote) stay out of foreground
        // read-coalescing flights and metrics to avoid priority inversion.
        const bool track_coalesce =
            foreground && (observer_ != nullptr || flights_ != nullptr);
        if (track_coalesce) {
            uint64_t direct_ssd_skipped = 0;
            for (size_t i = 0; ec && i < n; ++i) {
                // Direct EC decode skips plan() and never enters Transfers;
                // count only keys whose chosen primary replica is SSD (not
                // memory). Healthy EC keys (ec->prot[i] && !ec->direct[i])
                // enter Transfers and participate in read coalescing.
                if (ec->direct[i] && ec->chosen[i] &&
                    ec->chosen[i]->local_disk()) {
                    ++direct_ssd_skipped;
                }
            }
            if (allow_coalesce && observer_) {
                ObserveReads(t);
            } else if (allow_coalesce && flights_) {
                // Whole-batch registration shared by local SSD and each remote
                // owner group (includes healthy EC first reads; direct EC
                // decode keys never enter Transfers).
                auto register_batch =
                    [&](GetSource src,
                        const std::vector<std::string_view>& bkeys,
                        const std::vector<uint64_t>& bsizes, auto&& key_at,
                        auto&& parts_at) -> std::optional<LeaderBatch> {
                    const auto order = BatchOrder(bkeys, bsizes);
                    const std::string id = BatchId(src == GetSource::kSsdRemote,
                                                   bkeys, bsizes, order);
                    BatchFlights::Payload payload;
                    payload.items.reserve(order.size());
                    for (size_t pos : order) {
                        payload.items.push_back(parts_at(pos));
                    }
                    auto ticket =
                        flights_->table.Acquire(id, std::move(payload), bkeys);
                    if (ticket.IsLeader()) {
                        LeaderBatch lb;
                        lb.ticket = std::move(ticket);
                        lb.source = src;
                        lb.items.reserve(order.size());
                        for (size_t pos : order) {
                            lb.items.push_back(
                                {key_at(pos), bsizes[pos], parts_at(pos)});
                        }
                        return lb;
                    }
                    WaiterBatch wb;
                    wb.ticket = std::move(ticket);
                    wb.source = src;
                    wb.keys.reserve(bkeys.size());
                    for (size_t j = 0; j < bkeys.size(); ++j) {
                        wb.keys.push_back(key_at(j));
                        wb.bytes += bsizes[j];
                    }
                    waiting.push_back(std::move(wb));
                    return std::nullopt;
                };
                if (!t.disk_reads.empty()) {
                    std::vector<std::string_view> bkeys;
                    std::vector<uint64_t> bsizes;
                    bkeys.reserve(t.disk_reads.size());
                    bsizes.reserve(t.disk_reads.size());
                    for (const auto& r : t.disk_reads) {
                        bkeys.push_back(r.storage_key);
                        bsizes.push_back(r.size);
                    }
                    if (auto lb = register_batch(
                            GetSource::kSsdLocal, bkeys, bsizes,
                            [&](size_t j) { return t.disk_reads[j].key; },
                            [&](size_t j) -> const std::vector<Part>& {
                                return t.disk_reads[j].parts;
                            })) {
                        local_leader.emplace(std::move(*lb));
                        t.disk_on_done = [&]() -> Lazy<void> {
                            co_await publish_leader(*local_leader);
                        };
                    } else {
                        t.disk_reads.clear();
                    }
                }
                for (auto it = t.remote_reads.begin();
                     it != t.remote_reads.end();) {
                    auto& g = it->second;
                    if (g.keys.empty()) {
                        ++it;
                        continue;
                    }
                    std::vector<std::string_view> bkeys;
                    std::vector<uint64_t> bsizes;
                    bkeys.reserve(g.keys.size());
                    bsizes.reserve(g.keys.size());
                    for (size_t j = 0; j < g.keys.size(); ++j) {
                        bkeys.push_back(g.storage_keys[j]);
                        bsizes.push_back(static_cast<uint64_t>(g.sizes[j]));
                    }
                    if (auto lb = register_batch(
                            GetSource::kSsdRemote, bkeys, bsizes,
                            [&](size_t j) { return g.keys[j]; },
                            [&](size_t j) -> const std::vector<Part>& {
                                return g.parts[j];
                            })) {
                        remote_leaders.emplace(it->first, std::move(*lb));
                        ++it;
                    } else {
                        it = t.remote_reads.erase(it);
                    }
                }
            } else if (!allow_coalesce && flights_) {
                if (const uint64_t fb_skipped = SsdReads(t); fb_skipped > 0) {
                    metrics_->Skip(ClientMetrics::Skipped::kFallback,
                                   fb_skipped);
                }
            }
            if (direct_ssd_skipped > 0) {
                metrics_->Skip(ClientMetrics::Skipped::kEc, direct_ssd_skipped);
            }
        }
        // Erasure coding: the keys of stripes whose host is known down decoded
        // beside the first reads, not after them (5.2).
        std::vector<DecodeJob> direct;
        if (ec) {
            for (size_t i = 0; i < n; ++i) {
                if (ec->direct[i]) {
                    direct.push_back(PlanDecode(i, *ec->prot[i], parts[i]));
                }
            }
            counters_.ec_decode_direct += direct.size();
        }
        // A decode's outcome: the value read (no lease needed), or a miss.
        auto decoded = [&](const std::vector<DecodeJob>& jobs) {
            for (const DecodeJob& job : jobs) {
                const size_t i = job.key;
                if (job.result != ErrorCode::OK) {
                    results[i] =
                        tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                    continue;
                }
                results[i] = static_cast<int64_t>(job.size);
                t.failed[i] = false;
                t.disk_error[i].reset();
                source[i] = GetSource::kSsdRemote;
                ec->decoded[i] = true;
            }
        };
        if (direct.empty()) {
            co_await read(t, /*is_primary=*/true);
        } else {
            Beside decoding(Decode(direct), channel->executor);
            std::exception_ptr err;
            try {
                co_await read(t, /*is_primary=*/true);
            } catch (...) {
                err = std::current_exception();
            }
            co_await decoding.Wait();
            if (err) std::rethrow_exception(err);
            decoded(direct);
        }
        // Ensure all leader flights are settled before waiting on any waiter
        // batch (read-coalescing.md 5.5: prevents cross-batch wait cycles).
        if (local_leader) local_leader->ticket.Abandon();
        for (auto& [owner, lb] : remote_leaders) lb.ticket.Abandon();

        // Wait on joined batches and collect abandoned ones for direct reread.
        std::vector<size_t> fallback_keys;
        auto bump_done = [](Transfers::Clock::time_point& slot,
                            Transfers::Clock::time_point at) {
            if (slot == Transfers::Clock::time_point{} || at > slot) slot = at;
        };
        for (auto& wb : waiting) {
            auto got = co_await wb.ticket.Wait();
            if (got) {
                const auto done_at = std::max(got->done_at, moves_start);
                const size_t at = (got->source == GetSource::kSsdLocal) ? 0 : 1;
                metrics_->get_coalesced.Add(at, wb.keys.size(), wb.bytes);
                bump_done(at == 0 ? t.disk_done : t.remote_done, done_at);
                for (size_t idx : wb.keys) {
                    source[idx] = got->source;
                    coalesced_ok[idx] = true;
                }
            } else {
                metrics_->get_coalesced.fallbacks.fetch_add(
                    wb.keys.size(), std::memory_order_relaxed);
                fallback_keys.insert(fallback_keys.end(), wb.keys.begin(),
                                     wb.keys.end());
            }
        }
        if (!fallback_keys.empty()) {
            std::vector<GetSource> fb_sources;
            std::vector<bool> fb_prev;
            auto fb_res = co_await GetImpl(
                Pick(keys, fallback_keys), Pick(parts, fallback_keys),
                /*single=*/false, /*allow_coalesce=*/false,
                /*count_stats=*/false, priority, &fb_sources, &fb_prev);
            const auto fb_done = Transfers::Clock::now();
            for (size_t j = 0; j < fallback_keys.size(); ++j) {
                const size_t idx = fallback_keys[j];
                results[idx] = std::move(fb_res[j]);
                t.failed[idx] = false;
                t.disk_error[idx].reset();
                coalesced_ok[idx] = true;
                if (j < fb_sources.size()) {
                    source[idx] = fb_sources[j];
                    if (results[idx]) {
                        switch (fb_sources[j]) {
                            case GetSource::kMemoryLocal:
                                bump_done(t.copies_done, fb_done);
                                break;
                            case GetSource::kMemoryRemote:
                                bump_done(t.requests_done, fb_done);
                                break;
                            case GetSource::kSsdLocal:
                                bump_done(t.disk_done, fb_done);
                                break;
                            case GetSource::kSsdRemote:
                                bump_done(t.remote_done, fb_done);
                                break;
                            default:
                                break;
                        }
                    }
                }
                if (j < fb_prev.size()) from_previous[idx] = fb_prev[j];
            }
        }
        // Backup Read after a failure (remote_push on, 4.4.2): the keys whose
        // read of another host's disk failed, listed again (the first lease
        // may be all but over: a push takes up to lm::kPushReleaseAfter), each
        // read once more from a replica not at that host's real client. The
        // owner writes nothing into their parts by now: ReadRemoteDisk returns
        // once it cannot. Not the keys of stripes (5.2): ec_round's.
        std::vector<size_t> again;
        for (size_t i = 0; i < n; ++i) {
            if (results[i] && t.failed[i] && t.retry[i] &&
                !(ec && ec->prot[i])) {
                again.push_back(i);
            }
        }
        auto backup = [&]() -> Lazy<void> {
            const auto asked = std::chrono::steady_clock::now();
            Results<lm::GetReplicaListResponse> relisted(
                n, tl::make_unexpected(ErrorCode::INVALID_PARAMS));
            auto fresh = co_await ByMaster<lm::GetReplicaListResponse>(
                channel, split, n, &again, list);
            for (size_t j = 0; j < again.size(); ++j) {
                relisted[again[j]] = std::move(fresh[j]);
            }
            std::vector<bool> again_from_previous(n, false);
            co_await AskPrevious<lm::GetReplicaListResponse>(
                channel, split, relisted, missed, list, PreviousOp::kGet,
                &again_from_previous);
            Transfers t2;
            ready(t2);
            std::vector<size_t> planned;
            {
                std::map<std::string, bool> admitted;
                for (size_t i : again) {
                    if (!relisted[i]) continue;  // the first failure stands
                    const std::string failed_at = disk_owner[i];
                    if (co_await plan(i, *relisted[i], t2, admitted, asked,
                                      &failed_at)) {
                        planned.push_back(i);
                    }
                }
            }
            if (track_coalesce) {
                if (const uint64_t ssd = SsdReads(t2); ssd > 0) {
                    metrics_->Skip(ClientMetrics::Skipped::kBackupRead, ssd);
                }
            }
            if (!planned.empty()) {
                counters_.backup_reads_on_failure += planned.size();
                co_await read(t2);
                for (size_t i : planned) {
                    if (!results[i]) continue;  // failed before reading
                    if (t2.failed[i]) {
                        t.disk_error[i] = t2.disk_error[i];
                        continue;
                    }
                    t.failed[i] = false;
                    t.disk_error[i].reset();
                    from_previous[i] = again_from_previous[i];
                    ++counters_.backup_reads_won;
                }
            }
        };
        // Erasure coding (erasure-coding.md 5.2, 15.4 D1, D2, D6): the keys of
        // a stripe whose first read failed as a failing host or disk fails it
        // (R4), a read of a disk replica or of memory on the host of the disk
        // replica, read from another host's replica of this listing if there is
        // one (4.2; not listed again), else decoded. One round: a value not
        // decoded is a miss.
        auto ec_round = [&]() -> Lazy<void> {
            Transfers t3;
            ready(t3);
            std::vector<size_t> reread;
            std::vector<DecodeJob> jobs;
            {
                std::map<std::string, bool> admitted;
                for (size_t i = 0; i < n; ++i) {
                    if (!ec->prot[i] || ec->direct[i] || coalesced_ok[i]) {
                        continue;
                    }
                    const lm::GetReplicaListResponse& listed = *lists[i];
                    const EcProtected& p = *ec->prot[i];
                    const lm::ReplicaDescriptor* failed = ec->chosen[i];
                    ErrorCode error = ErrorCode::OK;
                    if (!results[i]) {
                        error = results[i].error();  // memory refused, say
                    } else if (t.failed[i]) {
                        error =
                            t.disk_error[i].value_or(ErrorCode::TRANSFER_FAIL);
                    }
                    if (!failed || error == ErrorCode::OK ||
                        !DecodeSignal(error)) {
                        continue;
                    }
                    // Memory elsewhere than the disk replica's host: as before.
                    const std::string failed_host(HostOf(*failed));
                    if (!failed->local_disk() &&
                        failed_host != HostOf(listed.replicas[p.replica])) {
                        continue;
                    }
                    const lm::ReplicaDescriptor* other =
                        ChooseIf(listed, local.get(), [&](size_t j) {
                            const lm::ReplicaDescriptor& r = listed.replicas[j];
                            return &r != failed && HostOf(r) != failed_host &&
                                   !Unreadable(listed, j, local.get());
                        });
                    if (other) {
                        if (co_await plan(i, listed, t3, admitted, start,
                                          &failed_host, other)) {
                            reread.push_back(i);
                        }
                        continue;
                    }
                    uint64_t capacity = 0;
                    for (const auto& part : parts[i]) capacity += part.size;
                    if (capacity < p.size) continue;  // the first error stands
                    jobs.push_back(PlanDecode(i, p, parts[i]));
                }
            }
            std::optional<Beside> decoding;
            if (!jobs.empty()) {
                decoding.emplace(Decode(jobs), channel->executor);
            }
            std::exception_ptr err;
            try {
                if (track_coalesce) {
                    if (const uint64_t ssd = SsdReads(t3); ssd > 0) {
                        metrics_->Skip(ClientMetrics::Skipped::kEc, ssd);
                    }
                }
                if (!reread.empty()) {
                    counters_.ec_decode_reselected += reread.size();
                    co_await read(t3);
                }
            } catch (...) {
                err = std::current_exception();
            }
            if (decoding) co_await decoding->Wait();
            if (err) std::rethrow_exception(err);
            for (size_t i : reread) {
                if (!results[i]) continue;  // failed before reading
                if (t3.failed[i]) {
                    t.failed[i] = true;
                    t.disk_error[i] = t3.disk_error[i];
                    continue;
                }
                t.failed[i] = false;
                t.disk_error[i].reset();
            }
            decoded(jobs);
        };
        // A key of a stripe whose first read failed: ec_round's (beside the
        // backup round, which goes as without EC). None (the usual): nothing
        // more than without EC.
        bool second = false;
        for (size_t i = 0; ec && !second && i < n; ++i) {
            second = ec->prot[i] && !ec->direct[i] && !coalesced_ok[i] &&
                     (!results[i] || t.failed[i]);
        }
        if (second) {
            Beside after_failures(ec_round(), channel->executor);
            std::exception_ptr err;
            try {
                if (!again.empty()) co_await backup();
            } catch (...) {
                err = std::current_exception();
            }
            co_await after_failures.Wait();
            if (err) std::rethrow_exception(err);
        } else if (!again.empty()) {
            co_await backup();
        }
    } catch (...) {
        pending_err = std::current_exception();
    }
    // Unified cleanup (read-coalescing.md 5.5): synchronously Abandon all
    // unpublished leaders FIRST, then Leave all remaining waiters so no leader
    // can write into caller parts after Get returns or throws.
    if (local_leader) local_leader->ticket.Abandon();
    for (auto& [owner, lb] : remote_leaders) lb.ticket.Abandon();
    for (auto& wb : waiting) co_await wb.ticket.Leave();
    if (pending_err) std::rethrow_exception(pending_err);

    if (count_stats && foreground) {
        (single ? metrics_->get_us : metrics_->batch_get_us)
            .Observe(Since(moves_start).count());
        if (!single) {
            // Each source's part of the batch, for those it read from.
            const std::pair<GetSource, Transfers::Clock::time_point> sources[] =
                {{GetSource::kMemoryLocal, t.copies_done},
                 {GetSource::kMemoryRemote, t.requests_done},
                 {GetSource::kSsdLocal, t.disk_done},
                 {GetSource::kSsdRemote, t.remote_done}};
            for (const auto& [from, done] : sources) {
                if (done == Transfers::Clock::time_point{}) continue;
                const auto took =
                    done > moves_start
                        ? std::chrono::duration_cast<std::chrono::microseconds>(
                              done - moves_start)
                        : std::chrono::microseconds{0};
                metrics_->BatchGetPart(from, took);
            }
        }
    }

    // As 1.x: a read that outlived its lease may have read a replica the
    // master freed meanwhile.
    const auto now = std::chrono::steady_clock::now();
    for (size_t i = 0; i < n; ++i) {
        if (!results[i]) {
            if (count_stats) {
                if (results[i].error() == ErrorCode::OBJECT_NOT_FOUND) {
                    ++counters_.get_misses;
                    if (foreground) metrics_->Got(GetSource::kMiss);
                } else {
                    ++counters_.get_failures;
                    if (foreground) metrics_->Got(GetSource::kError);
                }
            }
            continue;
        }
        if (t.failed[i]) {
            // Evicted from this host's disk since the master listed it:
            // not found, as it is now.
            if (t.disk_error[i] == ErrorCode::OBJECT_NOT_FOUND) {
                results[i] = tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                if (count_stats) {
                    ++counters_.get_misses;
                    if (foreground) metrics_->Got(GetSource::kMiss);
                }
                continue;
            }
            results[i] = tl::make_unexpected(
                t.disk_error[i] ? *t.disk_error[i] : ErrorCode::TRANSFER_FAIL);
            if (count_stats) {
                ++counters_.get_failures;
                if (foreground) metrics_->Got(GetSource::kError);
            }
        } else if (now >= lease_end[i] && !coalesced_ok[i] &&
                   !(ec && ec->decoded[i])) {
            // (A value decoded needs no lease; a coalesced value passed its
            // leader's lease check before copy, read-coalescing.md 5.4.)
            LOG(WARNING) << "real client: lease of " << keys[i]
                         << " expired before its read completed";
            results[i] = tl::make_unexpected(ErrorCode::LEASE_EXPIRED);
            if (count_stats) {
                ++counters_.get_failures;
                if (foreground) metrics_->Got(GetSource::kError);
            }
        } else if (count_stats) {
            if (foreground) metrics_->Got(source[i]);
            if (from_previous[i]) ++counters_.get_keys_from_previous;
        }
    }
    if (out_sources) *out_sources = std::move(source);
    if (out_from_previous) *out_from_previous = std::move(from_previous);
    co_return results;
}

Lazy<tl::expected<uint64_t, ErrorCode>> DataPath::Size(std::string key) {
    Channel* channel = co_await ChannelHere();
    if (!channel) co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    // As a get of one key: its vnode's cluster, then, while it moves, the
    // one it was on.
    std::vector<std::string> keys{std::move(key)};
    const Split split = co_await SplitByMaster(keys, read_workers_);
    auto list = [&](lm::MasterClient& master, const std::vector<size_t>* at)
        -> Lazy<Results<lm::GetReplicaListResponse>> {
        co_return co_await master.BatchGetReplicaList(
            at ? Pick(keys, *at) : keys, options_.tenant_id);
    };
    auto lists = co_await ByMaster<lm::GetReplicaListResponse>(
        channel, split, 1, nullptr, list);
    co_await AskPrevious<lm::GetReplicaListResponse>(
        channel, split, lists,
        [](const tl::expected<lm::GetReplicaListResponse, ErrorCode>& r) {
            return !r && r.error() == ErrorCode::OBJECT_NOT_FOUND;
        },
        list, PreviousOp::kSize);
    if (!lists[0]) co_return tl::make_unexpected(lists[0].error());
    const auto local = memory_ ? memory_->local() : nullptr;
    const lm::ReplicaDescriptor* replica = Choose(*lists[0], local.get());
    if (!replica) co_return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    if (!replica->memory()) co_return replica->local_disk()->object_size;
    co_return replica->memory()->buffer_descriptor.size_;
}

Lazy<DataPath::Results<bool>> DataPath::Exist(std::vector<std::string> keys) {
    Channel* channel = co_await ChannelHere();
    if (!channel) {
        co_return Results<bool>(keys.size(),
                                tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
    }
    const Split split = co_await SplitByMaster(keys, read_workers_);
    // `at` is null only with one cluster and none moving: no second round
    // after the keys are moved.
    auto exist = [&](lm::MasterClient& master,
                     const std::vector<size_t>* at) -> Lazy<Results<bool>> {
        co_return co_await master.BatchExistKey(
            at ? Pick(keys, *at) : std::move(keys), options_.tenant_id);
    };
    auto found =
        co_await ByMaster<bool>(channel, split, keys.size(), nullptr, exist);
    co_await AskPrevious<bool>(
        channel, split, found,
        [](const tl::expected<bool, ErrorCode>& r) { return r && !*r; }, exist,
        PreviousOp::kExist);
    co_return found;
}

Lazy<tl::expected<int64_t, ErrorCode>> DataPath::RemoveAll(bool force) {
    ClearReadFlights();
    // Also clear on exit so flights registered concurrently while RemoveAll
    // RPCs were in flight cannot be joined by subsequent Gets.
    struct ClearOnExit {
        DataPath* self;
        ~ClearOnExit() { self->ClearReadFlights(); }
    } clear_after{this};
    Channel* channel = co_await ChannelHere();
    if (!channel) co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    // Every master's (architecture.md 4.3); not ready, the home's.
    std::vector<std::string> clusters;
    for (auto& r : router_->List()) {
        clusters.push_back(std::move(r.cluster_id));
    }
    if (clusters.empty()) clusters.push_back(router_->root_cluster_id());
    if (clusters.size() == 1) {
        co_return co_await RemoveAllAt(channel, clusters[0], force);
    }
    std::vector<Lazy<tl::expected<int64_t, ErrorCode>>> calls;
    for (const auto& c : clusters)
        calls.push_back(RemoveAllAt(channel, c, force));
    auto answers = co_await async_simple::coro::collectAll(std::move(calls));
    // The objects removed by all; an error if any master failed, the rest
    // removed all the same.
    int64_t removed = 0;
    std::optional<ErrorCode> error;
    for (size_t i = 0; i < answers.size(); ++i) {
        auto& a = answers[i].value();
        if (a) {
            removed += *a;
            continue;
        }
        LOG(WARNING) << "real client: removing all on cluster " << clusters[i]
                     << "'s master failed: " << toString(a.error());
        if (!error) error = a.error();
    }
    if (error) co_return tl::make_unexpected(*error);
    co_return removed;
}

Lazy<ErrorCode> DataPath::WriteReplica(const lm::BufferDescriptor& to,
                                       char* src, uint64_t size) {
    if (to.size_ < size) co_return ErrorCode::INVALID_REPLICA;
    if (size == 0) co_return ErrorCode::OK;
    const auto local = memory_ ? memory_->local() : nullptr;
    if (char* here = local && to.transport_endpoint_ == local->te_endpoint
                         ? local->At(to.buffer_address_, size)
                         : nullptr) {
        co_await write_workers_->Run([&] { std::memcpy(here, src, size); });
        counters_.local_copy_bytes += size;
        metrics_->transfer_write_bytes += size;
        co_return ErrorCode::OK;
    }
    auto handle = co_await OpenSegment(to.transport_endpoint_);
    if (!handle) co_return handle.error();
    int registered = -1;
    co_await write_workers_->Run([&] {
        registered = engine_->registerLocalMemory(src, size, "*", false, false);
    });
    if (registered != 0) co_return ErrorCode::INTERNAL_ERROR;
    Transfers t;
    t.failed.assign(1, false);
    TransferRequest r;
    r.opcode = TransferRequest::WRITE;
    r.source = src;
    r.target_id = *handle;
    r.target_offset = to.buffer_address_;
    r.length = size;
    t.requests.push_back(r);
    t.request_key.push_back(0);
    co_await Run(t);
    co_await write_workers_->Run(
        [&] { engine_->unregisterLocalMemory(src, false); });
    co_return t.failed[0] ? ErrorCode::TRANSFER_FAIL : ErrorCode::OK;
}

Lazy<ErrorCode> DataPath::RemoteTransfer(bool write,
                                         const std::string& endpoint,
                                         std::vector<Move> moves,
                                         bool no_retry) {
    if (moves.empty()) co_return ErrorCode::OK;
    auto handle = co_await OpenSegment(endpoint);
    if (!handle) co_return handle.error();
    Transfers t;
    t.failed.assign(1, false);
    t.memory_replicas = false;
    for (const auto& m : moves) {
        TransferRequest r;
        r.opcode = write ? TransferRequest::WRITE : TransferRequest::READ;
        r.source = m.local;
        r.target_id = *handle;
        r.target_offset = m.remote;
        r.length = m.length;
        // TE fails a slice that has used up its retries.
        if (no_retry) r.advise_retry_cnt = mooncake::globalConfig().retry_cnt;
        t.requests.push_back(r);
        t.request_key.push_back(0);
    }
    co_await Run(t);
    co_return t.failed[0] ? ErrorCode::TRANSFER_FAIL : ErrorCode::OK;
}

// ------------------------------------------------- other hosts' disks

namespace {

constexpr std::chrono::milliseconds kPeerConnectTimeout{1000};
// A long call unanswered this long: the peer is asked something it answers
// at once, given kProbeTimeout to; again every kProbeAfter.
constexpr std::chrono::milliseconds kProbeAfter{2000};
constexpr std::chrono::milliseconds kProbeTimeout{1000};
constexpr std::chrono::milliseconds kPeerShortTimeout{5000};
// A pull waits for the owner's disk and network: a large batch, a busy disk.
constexpr std::chrono::milliseconds kPeerReadTimeout{60000};

}  // namespace

bool DataPath::StartProber(Lazy<void> probe) {
    Channel* channel = channels_.front().get();
    // Entered before stopped_ is read: Stop sets it, then waits for these.
    channel->watches.Enter();
    if (stopped_) {
        channel->watches.Leave();
        return false;
    }
    std::move(probe).via(channel->executor).start([channel](auto&&) {
        channel->watches.Leave();
    });
    return true;
}

Lazy<bool> DataPath::Ask(Channel* channel, const std::string& endpoint) {
    ++counters_.peer_probes;
    auto rpc = std::make_shared<coro_rpc::coro_rpc_client>(channel->executor);
    bool answered = false;
    if (!co_await rpc->connect(endpoint, kPeerConnectTimeout)) {
        coro_rpc::request_config_t config{};
        config.request_timeout_duration = kProbeTimeout;
        auto sent =
            co_await rpc
                ->send_request<&mooncake::RealClient::get_offload_capabilities>(
                    std::move(config));
        answered = (co_await std::move(sent)).has_value();
    }
    rpc->close();
    if (answered) ++counters_.peer_probes_answered;
    co_return answered;
}

Lazy<bool> DataPath::Probe(Channel* channel, std::string endpoint) {
    const bool answered = co_await Ask(channel, endpoint);
    if (answered) {
        PeerAnswered(endpoint);
    } else {
        PeerUnreachable(endpoint, "a probe went unanswered");
    }
    co_return answered;
}

Lazy<void> DataPath::Reprobe(Channel* channel, std::string endpoint) {
    while (co_await channel->sleeper.Sleep(options_.peer_probe_every)) {
        bool forgotten = false;
        if (!disk_leases_.KeepProbing(endpoint, stopped_, &forgotten)) {
            if (forgotten) {
                LOG(INFO) << "real client: the real client at " << endpoint
                          << " is forgotten: down, and no read asked for it "
                             "in "
                          << options_.peer_forget_after.count() << " ms";
            }
            co_return;
        }
        if (co_await Ask(channel, endpoint)) {
            PeerAnswered(endpoint);
        } else {
            disk_leases_.Down(endpoint, /*failure=*/false);  // renewed
        }
    }
    disk_leases_.ProberEnded(endpoint);  // stopped: kProbeFirst after it
}

void DataPath::PeerAnswered(const std::string& endpoint) {
    if (const auto was = disk_leases_.Up(endpoint)) {
        LOG(INFO) << "real client: the real client at " << endpoint
                  << " answers again, after " << was->count()
                  << " ms; reads of its disk go on";
    }
}

void DataPath::PeerUnreachable(const std::string& endpoint,
                               std::string_view why) {
    const auto found = disk_leases_.Down(endpoint);
    if (found.tripped) {
        LOG(WARNING) << "real client: the real client at " << endpoint
                     << " is unreachable (" << why
                     << "); reads of its disk fail at once until a probe, "
                        "every "
                     << options_.peer_probe_every.count()
                     << " ms, is answered";
    }
    if (found.start_prober &&
        !StartProber(Reprobe(channels_.front().get(), endpoint))) {
        disk_leases_.ProberEnded(endpoint);
    }
}

// ------------------------------------------------- other hosts' memory

void DataPath::MemoryUnreachable(const std::string& te_endpoint,
                                 std::string_view why) {
    const auto found = memory_leases_.Down(te_endpoint);
    if (found.tripped) {
        LOG(WARNING) << "real client: the memory at " << te_endpoint
                     << " is unreachable (" << why
                     << "); reads of it fail at once until its TE port "
                        "takes a connection, probed every "
                     << options_.peer_probe_every.count() << " ms";
    }
    if (found.start_prober &&
        !StartProber(ReprobeMemory(channels_.front().get(), te_endpoint))) {
        memory_leases_.ProberEnded(te_endpoint);
    }
}

void DataPath::MemoryAnswered(const std::string& te_endpoint,
                              std::string_view how) {
    if (const auto was = memory_leases_.Up(te_endpoint)) {
        LOG(INFO) << "real client: the memory at " << te_endpoint
                  << " is reachable again (" << how << "), after "
                  << was->count() << " ms; reads of it go on";
    }
}

Lazy<void> DataPath::ReprobeMemory(Channel* channel, std::string te_endpoint) {
    while (co_await channel->sleeper.Sleep(options_.peer_probe_every)) {
        bool forgotten = false;
        if (!memory_leases_.KeepProbing(te_endpoint, stopped_, &forgotten)) {
            if (forgotten) {
                LOG(INFO) << "real client: the memory at " << te_endpoint
                          << " is forgotten: down, and no read asked for it "
                             "in "
                          << options_.peer_forget_after.count() << " ms";
            }
            co_return;
        }
        // Not before TE's own pause after the last failed read is over:
        // the first read would fail in TE at once (and each connection
        // here is a warning in the peer's TE log).
        const std::chrono::milliseconds te_pause{
            mooncake::globalConfig().conn_pause_ttl_ms};
        if (std::chrono::steady_clock::now() -
                memory_leases_.LastFailure(te_endpoint) <
            te_pause) {
            continue;
        }
        ++counters_.memory_probes;
        // A connection taken, nothing sent: the handshake port listens.
        // Not RDMA itself: the first read after tells (and puts it down
        // again if it fails).
        coro_rpc::coro_rpc_client rpc(channel->executor);
        const bool taken = !co_await rpc.connect(te_endpoint, kProbeTimeout);
        rpc.close();
        if (!taken) {
            memory_leases_.Down(te_endpoint, /*failure=*/false);  // renewed
            continue;
        }
        ++counters_.memory_probes_answered;
        MemoryAnswered(te_endpoint, "its TE port takes connections");
    }
    memory_leases_.ProberEnded(te_endpoint);
}

void DataPath::NoteStalledPeers(const Transfers& t,
                                const std::atomic<uint8_t>* ended) {
    // A host none of whose reads ended well yet, some still on: gone (cut
    // off, powered off) as far as the reads after can tell; TE takes
    // seconds more to say so. Its reads in flight go on.
    std::map<uint64_t, std::pair<bool, bool>> seen;  // handle → ok, pending
    for (size_t i = 0; i < t.requests.size(); ++i) {
        auto& [ok, pending] = seen[t.requests[i].target_id];
        const uint8_t state = ended[i].load(std::memory_order_relaxed);
        ok |= state == TransferPoller::kOk;
        pending |= state == TransferPoller::kPending;
    }
    const auto since = std::chrono::steady_clock::now() - kMemoryStallAfter;
    for (const auto& [handle, s] : seen) {
        if (s.first || !s.second) continue;
        auto it = t.memory_peers.find(handle);
        if (it == t.memory_peers.end()) continue;
        StartProber(CheckStalled(t.channel, it->second, since));
    }
}

Lazy<void> DataPath::CheckStalled(Channel* channel, std::string te_endpoint,
                                  std::chrono::steady_clock::time_point since) {
    ++counters_.memory_probes;
    coro_rpc::coro_rpc_client rpc(channel->executor);
    const bool taken = !co_await rpc.connect(te_endpoint, kProbeTimeout);
    rpc.close();
    if (taken) {
        ++counters_.memory_probes_answered;
        co_return;  // slow, not gone: TE tells
    }
    if (memory_leases_.LastOk(te_endpoint) > since) co_return;
    MemoryUnreachable(te_endpoint,
                      "no read of it ended in " +
                          std::to_string(kMemoryStallAfter.count()) +
                          " ms and its TE port takes no connection");
}

void DataPath::NoteMemoryPeers(const Transfers& t,
                               const TransferResult& result) {
    std::map<uint64_t, std::pair<size_t, size_t>> seen;  // handle → ok, all
    for (size_t i = 0; i < t.requests.size(); ++i) {
        auto& [ok, all] = seen[t.requests[i].target_id];
        ok += i < result.task_ok.size() && result.task_ok[i];
        ++all;
    }
    for (const auto& [handle, s] : seen) {
        auto it = t.memory_peers.find(handle);
        if (it == t.memory_peers.end()) continue;
        if (s.first > 0) {
            // Answered: a read is the best probe.
            MemoryAnswered(it->second, "a read of it succeeded");
        } else {
            MemoryUnreachable(it->second, "its reads failed in TE");
        }
    }
}

template <auto func, typename R, typename... Args>
Lazy<tl::expected<R, ErrorCode>> DataPath::CallPeer(Channel* channel,
                                                    const std::string& endpoint,
                                                    PeerCall call,
                                                    Args... args) {
    for (int attempt = 1;; ++attempt) {
        if (call.sent) *call.sent = false;
        uint64_t epoch = 0;
        const auto admission = disk_leases_.Admit(endpoint, &epoch);
        if (admission == PeerLeases::Admission::kProbeFirst) {
            // Its lease over with no prober (stopping): this call probes it
            // first, and goes on if it is back.
            if (!co_await Probe(channel, endpoint)) {
                co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
            }
            disk_leases_.Admit(endpoint, &epoch);  // the epoch it is back at
        } else if (admission == PeerLeases::Admission::kRefused) {
            co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        auto& slot = channel->peers[endpoint];
        if (!slot) slot = std::make_unique<Channel::Peer>();
        Channel::Peer* peer = slot.get();
        bool reused = true;  // a connection made before this call
        {
            auto lock = co_await peer->connect_mutex.coScopedLock();
            if (peer->connected && peer->epoch != epoch) {
                // Found unreachable since this connected (maybe through
                // another thread's connection): this one may be as dead.
                peer->rpc->close();
                peer->connected = false;
            }
            if (!peer->connected) {
                reused = false;
                peer->rpc = std::make_shared<coro_rpc::coro_rpc_client>(
                    channel->executor);
                ++peer->connection;
                peer->capabilities.reset();
                const auto ec =
                    co_await peer->rpc->connect(endpoint, kPeerConnectTimeout);
                if (ec) {
                    LOG(WARNING) << "real client: cannot connect to the real "
                                    "client at "
                                 << endpoint << ": " << ec.message();
                    PeerUnreachable(endpoint, "cannot connect");
                    co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
                }
                peer->connected = true;
                peer->epoch = epoch;
            }
        }
        auto rpc = peer->rpc;
        const uint64_t connection = peer->connection;
        coro_rpc::request_config_t config{};
        config.request_timeout_duration = call.timeout;
        const auto start = std::chrono::steady_clock::now();
        auto sent =
            co_await rpc->send_request<func>(std::move(config), args...);
        if (call.sent) *call.sent = true;
        std::shared_ptr<std::atomic<bool>> answered;
        if (call.watch && !stopped_) {
            answered = std::make_shared<std::atomic<bool>>(false);
            channel->watches.Enter();
            Watch(channel, endpoint, rpc, answered)
                .via(channel->executor)
                .start([channel](auto&&) { channel->watches.Leave(); });
        }
        auto result = co_await std::move(sent);
        if (answered) answered->store(true);
        {
            const std::string_view name = coro_rpc::get_func_name<func>();
            const size_t colon = name.rfind(':');
            metrics_->OnPeerRpc(
                colon == std::string_view::npos ? name : name.substr(colon + 1),
                Since(start), result.has_value());
        }
        if (result) {
            PeerAnswered(endpoint);
            if (call.connection) *call.connection = connection;
            co_return std::move(result->result());
        }
        LOG(WARNING) << "real client: " << coro_rpc::get_func_name<func>()
                     << " at " << endpoint << " failed: " << result.error().msg;
        const auto code = result.error().code;
        const bool timed_out = code == coro_rpc::errc::timed_out;
        if (timed_out) PeerUnreachable(endpoint, "a call timed out");
        // Its real client up but not serving reads (starting: its disk not
        // open yet; stopping): reads of it fail at once, as of one
        // unreachable, until a probe is answered, once it serves.
        if (code.val() == mooncake::RealClient::kNotServingPeers) {
            PeerUnreachable(endpoint, "not serving reads now");
        }
        // A connection that did not answer in time may be dead: not used
        // again.
        if (peer->rpc == rpc) {
            if (timed_out) rpc->close();
            peer->connected = false;
        }
        // The connection had been closed by the other end before (it
        // restarted: TCP said so only now): once more on a new one. Not
        // after a timeout, nor once a probe found it gone (its lease
        // refuses the next attempt).
        const bool closed = code == coro_rpc::errc::io_error ||
                            code == coro_rpc::errc::not_connected;
        if (call.resend && reused && closed && attempt == 1 && !stopped_) {
            ++counters_.remote_resends;
            LOG(INFO) << "real client: sending it to " << endpoint
                      << " again, on a new connection";
            continue;
        }
        co_return tl::make_unexpected(timed_out ? ErrorCode::RPC_TIMEOUT
                                                : ErrorCode::RPC_FAIL);
    }
}

Lazy<void> DataPath::Watch(Channel* channel, std::string endpoint,
                           std::shared_ptr<coro_rpc::coro_rpc_client> rpc,
                           std::shared_ptr<std::atomic<bool>> answered) {
    while (co_await channel->sleeper.Sleep(kProbeAfter)) {
        if (answered->load()) co_return;
        coro_rpc::request_config_t config{};
        config.request_timeout_duration = kProbeTimeout;
        auto sent =
            co_await rpc
                ->send_request<&mooncake::RealClient::get_offload_capabilities>(
                    std::move(config));
        auto probed = co_await std::move(sent);
        if (answered->load()) co_return;
        // Not serving reads now is an answer: it is stopping, and may
        // still be writing for the call.
        if (!probed && probed.error().code.val() !=
                           mooncake::RealClient::kNotServingPeers) {
            LOG(WARNING) << "real client: " << endpoint
                         << " did not answer a probe in "
                         << kProbeTimeout.count()
                         << " ms while a call to it was waiting: "
                         << probed.error().msg;
            PeerUnreachable(endpoint,
                            "a probe went unanswered while a call waited");
            rpc->close();  // ends the call it watched
            co_return;
        }
    }
}

Lazy<uint64_t> DataPath::PeerCapabilities(Channel* channel,
                                          const std::string& endpoint,
                                          bool* fetched) {
    if (fetched) *fetched = false;
    // Known for this connection: the owner's process, which a restart (to
    // another version, maybe) or a failed call replaces.
    if (auto it = channel->peers.find(endpoint);
        it != channel->peers.end() && it->second->connected &&
        it->second->capabilities) {
        co_return *it->second->capabilities;
    }
    uint64_t connection = 0;
    auto caps =
        co_await CallPeer<&mooncake::RealClient::get_offload_capabilities,
                          lm::OffloadCapabilitiesResponse>(
            channel, endpoint,
            {.timeout = kProbeTimeout,  // answered at once
             .connection = &connection});
    // Not kept: asked again next time (an owner not serving yet fails it).
    if (!caps) co_return 0;
    if (fetched) *fetched = true;
    // Nothing at all: a 2.0 owner from before 2026-11-19 not serving yet
    // (1.x's says bit 0); not kept either.
    const bool keep = caps->capabilities != 0;
    // The connection it came on, unless another replaced it meanwhile.
    if (auto it = channel->peers.find(endpoint);
        keep && it != channel->peers.end() && it->second->connected &&
        it->second->connection == connection) {
        it->second->capabilities = caps->capabilities;
    }
    co_return caps->capabilities;
}

Lazy<uint64_t> DataPath::PushCapabilities(Channel* channel,
                                          const std::string& endpoint) {
    if (!options_.remote_push) co_return 0;
    bool fetched = false;
    const uint64_t raw = co_await PeerCapabilities(channel, endpoint, &fetched);
    if (raw == 0) co_return 0;
    // Pushed to only by an owner that bounds its writes in time: else a
    // reader whose owner went silent cannot tell when its buffers are safe
    // (a 1.x owner pushes, but does not bound them).
    constexpr uint64_t kNeeded = lm::kOffloadCapabilityPipelinedRemoteRead |
                                 lm::kOffloadCapabilityPushDeadline;
    const bool pushes = (raw & kNeeded) == kNeeded;
    if (fetched && !pushes) {
        LOG(INFO) << "real client: " << endpoint
                  << " does not push remote reads within a deadline; "
                     "pulling from it";
    }
    co_return pushes ? raw : 0;
}

void DataPath::ObserveReads(Transfers& t) {
    std::vector<std::string_view> keys;
    std::vector<uint64_t> sizes;
    keys.reserve(t.disk_reads.size());
    sizes.reserve(t.disk_reads.size());
    for (const auto& r : t.disk_reads) {
        keys.push_back(r.storage_key);
        sizes.push_back(r.size);
    }
    ObservedReads here;
    t.disk_observed = observer_->Enter(false, keys, sizes, here);
    metrics_->get_observed.Add(0, here);
    for (auto& [owner, g] : t.remote_reads) {
        keys.clear();
        sizes.clear();
        for (size_t j = 0; j < g.keys.size(); ++j) {
            keys.push_back(g.storage_keys[j]);
            sizes.push_back(static_cast<uint64_t>(g.sizes[j]));
        }
        ObservedReads there;
        t.remote_observed.emplace(owner,
                                  observer_->Enter(true, keys, sizes, there));
        metrics_->get_observed.Add(1, there);
    }
}

uint64_t DataPath::SsdReads(const Transfers& t) {
    uint64_t n = t.disk_reads.size();
    for (const auto& [owner, g] : t.remote_reads) n += g.keys.size();
    return n;
}

Lazy<void> DataPath::ReadRemoteDisk(Channel* channel, RemoteRead& g,
                                    Transfers& t) {
    // Pulled, with somewhere else to ask: Backup Read as 1.x's (4.4.1).
    if (std::any_of(g.backups.begin(), g.backups.end(),
                    [](const std::string& b) { return !b.empty(); })) {
        co_await HedgedPull(channel, g, t);
        co_return;
    }
    // A failed read the get may make up for from another replica (4.4.2):
    // with pushes, but not after a push fell back to a pull (that was
    // already a second try at the owner).
    const bool retry = options_.remote_push && options_.backup_read;
    // Its owner found unreachable a moment ago: its keys fail at once,
    // nothing asked of it (real-client.md 9.8).
    if (disk_leases_.Refuse(g.endpoint)) {
        counters_.peer_keys_refused += g.keys.size();
        for (size_t k : g.keys) {
            t.failed[k] = true;
            t.disk_error[k] = ErrorCode::RPC_FAIL;
            if (!t.retry.empty()) t.retry[k] = retry;
        }
        co_return;
    }
    uint64_t bytes = 0;
    for (int64_t s : g.sizes) bytes += static_cast<uint64_t>(s);
    const auto start = std::chrono::steady_clock::now();
    ErrorCode error = ErrorCode::OK;
    bool done = false;
    const uint64_t caps = co_await PushCapabilities(channel, g.endpoint);
    bool pushed_tried = caps != 0;
    // An owner that takes a deadline on its own clock (v4,
    // mooncake-2.0/push-deadline.md): pushed to only while its clock is
    // known against ours, else pulled from, as one that does not push.
    const bool v4 = (caps & lm::kOffloadCapabilityPushOwnerDeadline) != 0;
    if (v4) {
        const auto state = UseClock(g.endpoint);
        if (state != PeerClocks::State::kStable) {
            ++(state == PeerClocks::State::kUnknown
                   ? counters_.push_fallback_unknown
                   : counters_.push_fallback_unstable);
            pushed_tried = false;
        }
    }
    if (pushed_tried) {
        // Push: the owner writes the values into our memory (the dummy
        // client's, registered with our TE) and answers once it is done.
        std::vector<std::vector<lm::OffloadDestinationSlice>> destinations;
        for (const auto& parts : g.parts) {
            std::vector<lm::OffloadDestinationSlice> slices;
            for (const auto& p : parts) {
                slices.push_back({.pointer = reinterpret_cast<uint64_t>(p.ptr),
                                  .size = p.size});
            }
            destinations.push_back(std::move(slices));
        }
        // What they are among: an owner that takes v3 fetches what its TE
        // knows of our memory again when we registered more since it last
        // did, rather than write with an old rkey (real-client.md 9 item 6).
        const bool v3 = (caps & lm::kOffloadCapabilityPushRefresh) != 0;
        const lm::OffloadDestinationVersion version{
            .incarnation = incarnation_,
            .registered = options_.registered ? options_.registered() : 0};
        lm::RemoteRestoreStatus status = lm::RemoteRestoreStatus::UNKNOWN;
        bool clock_lost = false;  // ours stepped: not sent
        for (int attempt = 1;; ++attempt) {
            const lm::Uuid id = lm::NewUuid();
            bool sent = false;
            // The owner writes nothing lm::kPushReleaseAfter after this: no
            // answer is waited for longer.
            const auto release_at =
                std::chrono::steady_clock::now() + lm::kPushReleaseAfter;
            const PeerCall call{.timeout = lm::kPushReleaseAfter,
                                .watch = true,
                                .sent = &sent,
                                .resend = false};
            tl::expected<lm::BatchGetIntoOffloadObjectV2Response, ErrorCode>
                pushed = tl::make_unexpected(ErrorCode::RPC_FAIL);
            std::optional<int64_t> deadline;
            if (v4) {
                // Its writes started by kPushWriteDeadline after now, on
                // its clock: then they end by release_at.
                PeerClocks::NoDeadline why = PeerClocks::NoDeadline::kUnstable;
                deadline =
                    clocks_.Deadline(g.endpoint, clock_->WallUs(),
                                     std::chrono::steady_clock::now(), &why);
                if (!deadline) {
                    // Not known well enough any more (this host's clock
                    // stepped, the estimate stale): pulled.
                    ++(why == PeerClocks::NoDeadline::kStale
                           ? counters_.push_fallback_stale
                           : counters_.push_fallback_unstable);
                    clock_lost = true;
                    status = lm::RemoteRestoreStatus::FAILED;
                    error = ErrorCode::CLOCK_STEPPED;
                    break;
                }
                const bool v5 =
                    t.disk_priority != local_engine::Priority::kP0 &&
                    (caps & lm::kOffloadCapabilityReadPriority) != 0;
                tl::expected<lm::BatchGetIntoOffloadObjectV4Response, ErrorCode>
                    got = tl::make_unexpected(ErrorCode::RPC_FAIL);
                if (v5) {
                    got = co_await CallPeer<
                        &mooncake::RealClient::batch_get_into_offload_object_v5,
                        lm::BatchGetIntoOffloadObjectV4Response>(
                        channel, g.endpoint, call,
                        lm::BatchGetIntoOffloadObjectV5Request{
                            .keys = g.storage_keys,
                            .sizes = g.sizes,
                            .destination_endpoint = te_endpoint_,
                            .destinations = destinations,
                            .operation_id = id,
                            .destination_version = version,
                            .deadline_owner_us = *deadline,
                            .priority = static_cast<uint8_t>(t.disk_priority)});
                } else {
                    got = co_await CallPeer<
                        &mooncake::RealClient::batch_get_into_offload_object_v4,
                        lm::BatchGetIntoOffloadObjectV4Response>(
                        channel, g.endpoint, call,
                        lm::BatchGetIntoOffloadObjectV4Request{
                            .keys = g.storage_keys,
                            .sizes = g.sizes,
                            .destination_endpoint = te_endpoint_,
                            .destinations = destinations,
                            .operation_id = id,
                            .destination_version = version,
                            .deadline_owner_us = *deadline});
                }
                if (got) {
                    pushed = lm::BatchGetIntoOffloadObjectV2Response{
                        .error_code = got->error_code,
                        .operation_id = got->operation_id,
                        .status = got->status};
                } else {
                    pushed = tl::make_unexpected(got.error());
                }
            } else if (v3) {
                pushed = co_await CallPeer<
                    &mooncake::RealClient::batch_get_into_offload_object_v3,
                    lm::BatchGetIntoOffloadObjectV2Response>(
                    channel, g.endpoint, call, g.storage_keys, g.sizes,
                    te_endpoint_, destinations, id, version);
            } else {
                pushed = co_await CallPeer<
                    &mooncake::RealClient::batch_get_into_offload_object_v2,
                    lm::BatchGetIntoOffloadObjectV2Response>(
                    channel, g.endpoint, call, g.storage_keys, g.sizes,
                    te_endpoint_, destinations, id);
            }
            status = lm::RemoteRestoreStatus::UNKNOWN;
            error = ErrorCode::OK;
            if (pushed) {
                status = pushed->status;
                error = static_cast<ErrorCode>(pushed->error_code);
            } else if (!sent) {
                // It reached nobody (the owner unreachable): nothing to
                // fence.
                status = lm::RemoteRestoreStatus::FAILED;
                error = pushed.error();
            }
            if ((!pushed && sent) ||
                status == lm::RemoteRestoreStatus::RUNNING) {
                // The owner may still be writing into our buffers: they are
                // not given back before it says it is done, or that it never
                // will (a fence of an operation it has not seen fails it for
                // good), or before release_at, when it writes nothing
                // whatever it says or whether it answers
                // (lm::kOffloadCapabilityPushDeadline).
                ++counters_.remote_fences;
                for (int fence = 1;; ++fence) {
                    const auto now = std::chrono::steady_clock::now();
                    if (now >= release_at) {
                        LOG(WARNING)
                            << "real client: " << g.endpoint
                            << " did not end remote read " << lm::ToString(id)
                            << " within " << lm::kPushReleaseAfter.count()
                            << " ms; its writes are over, giving up";
                        status = lm::RemoteRestoreStatus::FAILED;
                        error = ErrorCode::RPC_TIMEOUT;
                        ++counters_.push_gave_up;
                        break;
                    }
                    auto fenced = co_await CallPeer<
                        &mooncake::RealClient::fence_remote_restore,
                        lm::QueryRemoteRestoreResponse>(
                        channel, g.endpoint, {.timeout = kProbeTimeout}, id);
                    if (fenced &&
                        fenced->status != lm::RemoteRestoreStatus::RUNNING) {
                        status = fenced->status;
                        error = static_cast<ErrorCode>(fenced->error_code);
                        break;
                    }
                    if (fence == 1) {
                        LOG(WARNING)
                            << "real client: waiting for " << g.endpoint
                            << " to end remote read " << lm::ToString(id);
                    }
                    const auto left =
                        std::chrono::duration_cast<std::chrono::milliseconds>(
                            release_at - std::chrono::steady_clock::now());
                    if (left.count() > 0) {
                        co_await coro_io::sleep_for(
                            std::min(left, std::chrono::milliseconds(100)),
                            channel->executor);
                    }
                }
            }
            // Lost on a connection the owner had closed (it restarted, and
            // TCP said so only now): its fence, answered on a new one,
            // failed it for good (RPC_FAIL), so nothing writes for it: sent
            // once more, as a new operation.
            const bool lost =
                !pushed && sent && pushed.error() == ErrorCode::RPC_FAIL;
            if (lost && attempt == 1 &&
                status == lm::RemoteRestoreStatus::FAILED &&
                error == ErrorCode::RPC_FAIL && !stopped_) {
                ++counters_.remote_resends;
                LOG(INFO) << "real client: pushed read from " << g.endpoint
                          << " lost on an old connection, never run there; "
                             "sending it again";
                continue;
            }
            break;
        }
        if (v4 && !clock_lost && error == ErrorCode::CLOCK_STEPPED &&
            status == lm::RemoteRestoreStatus::FAILED) {
            // Refused by the owner, its clock having stepped: pulled, and
            // not pushed to again until its clock is known.
            ++counters_.push_fallback_owner_stepped;
            clocks_.MarkUnstable(g.endpoint, std::chrono::steady_clock::now());
        }
        if (status == lm::RemoteRestoreStatus::SUCCEEDED) {
            error = ErrorCode::OK;
            done = true;
        } else if (error == ErrorCode::OK) {
            error = ErrorCode::TRANSFER_FAIL;
        }
        if (!clock_lost) ++counters_.remote_pushes;
    }
    // Pulled: with an owner that does not push, or, as 1.x, after a push
    // that failed cleanly. Not after one the owner did not answer (it is
    // down: a pull fails too, after its own timeouts), nor for keys it no
    // longer has, nor after one it was too busy to write in time (a pull
    // would load it more).
    const bool pull =
        !done && (!pushed_tried ||
                  (error != ErrorCode::OBJECT_NOT_FOUND &&
                   error != ErrorCode::RPC_FAIL &&
                   error != ErrorCode::RPC_TIMEOUT &&
                   error != ErrorCode::LEASE_EXPIRED &&
                   error != ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
    if (pull) {
        if (pushed_tried) {
            LOG(WARNING) << "real client: pushed read from " << g.endpoint
                         << " failed: " << toString(error) << "; pulling";
        }
        error = co_await PullRemoteDisk(channel, g, t.disk_priority);
        done = error == ErrorCode::OK;
    }
    const bool foreground = t.disk_priority == local_engine::Priority::kP0;
    const RemoteMode mode = pull ? RemoteMode::kPull : RemoteMode::kPush;
    if (done) {
        ++counters_.remote_disk_reads;
        counters_.remote_disk_bytes += bytes;
        if (foreground) {
            metrics_->RemoteBatch(mode, RemoteResult::kOk, bytes, Since(start));
        }
        co_return;
    }
    if (foreground) {
        metrics_->RemoteBatch(mode,
                              error == ErrorCode::OBJECT_NOT_FOUND
                                  ? RemoteResult::kMissing
                                  : RemoteResult::kFailed,
                              bytes, Since(start));
    }
    if (error != ErrorCode::OBJECT_NOT_FOUND) ++counters_.remote_disk_failures;
    const bool fell_back = pull && pushed_tried;
    for (size_t k : g.keys) {
        t.failed[k] = true;
        t.disk_error[k] = error;
        if (!t.retry.empty()) t.retry[k] = retry && !fell_back;
    }
}

// ------------------------------------------ owners' clocks (push-deadline.md)

namespace {

// The sampler wakes at least this often (and when a new owner is read).
constexpr std::chrono::milliseconds kClockTick{1000};

}  // namespace

PeerClocks::State DataPath::UseClock(const std::string& endpoint) {
    bool added = false, start = false;
    const auto state =
        clocks_.Use(endpoint, std::chrono::steady_clock::now(), &added, &start);
    if (start) {
        if (!StartProber(SampleClocks(channels_.front().get()))) {
            clocks_.SamplerEnded();
        }
    } else if (added) {
        Channel* c = channels_.front().get();
        c->executor->schedule([c] { c->clock_sleeper.Wake(); });
    }
    return state;
}

Lazy<void> DataPath::SampleClocks(Channel* channel) {
    for (;;) {
        const auto now = std::chrono::steady_clock::now();
        clocks_.CheckLocal(clock_->WallUs(), now);
        bool over = false;
        auto due = clocks_.TakeDue(now, &over);
        if (over) co_return;  // a read starts another
        if (!due.empty()) {
            std::vector<Lazy<void>> samples;
            for (auto& d : due) {
                samples.push_back(
                    SampleClock(channel, std::move(d.owner), d.samples));
            }
            co_await async_simple::coro::collectAll(std::move(samples));
        }
        const auto wait = std::chrono::duration_cast<std::chrono::milliseconds>(
            clocks_.UntilDue(std::chrono::steady_clock::now(), kClockTick));
        if (!co_await channel->clock_sleeper.Sleep(wait)) break;
    }
    clocks_.SamplerEnded();  // stopping
}

Lazy<void> DataPath::SampleClock(Channel* channel, std::string endpoint,
                                 size_t samples) {
    coro_rpc::coro_rpc_client rpc(channel->executor);
    if (co_await rpc.connect(endpoint, kPeerConnectTimeout)) {
        clocks_.Failed(endpoint, std::chrono::steady_clock::now());
        co_return;
    }
    for (size_t i = 0; i < samples && !stopped_; ++i) {
        coro_rpc::request_config_t config{};
        config.request_timeout_duration = kProbeTimeout;
        const auto start = std::chrono::steady_clock::now();
        const int64_t t1 = clock_->WallUs();
        auto sent =
            co_await rpc.send_request<&mooncake::RealClient::peer_clock>(
                std::move(config));
        auto got = co_await std::move(sent);
        const int64_t t4 = clock_->WallUs();
        const bool ok = got.has_value() && got->result().has_value();
        metrics_->OnPeerRpc("peer_clock", Since(start), ok);
        if (!ok) {
            clocks_.Failed(endpoint, std::chrono::steady_clock::now());
            break;
        }
        const lm::PeerClockResponse& r = *got->result();
        clocks_.Add(endpoint, PeerClocks::FromTimes(t1, r.wall_us, t4),
                    r.refusing, std::chrono::steady_clock::now());
    }
    rpc.close();
}

bool DataPath::WaitForPeerClock(const std::string& endpoint,
                                std::chrono::milliseconds within) {
    if (!options_.remote_push) return true;
    const auto until = std::chrono::steady_clock::now() + within;
    for (;;) {
        if (UseClock(endpoint) == PeerClocks::State::kStable) return true;
        if (std::chrono::steady_clock::now() >= until) return false;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}

Lazy<ErrorCode> DataPath::PullRemoteDisk(Channel* channel, RemoteRead& g,
                                         local_engine::Priority priority) {
    ++counters_.remote_pulls;
    // In chunks as the owner pushes in groups (RemoteReadService::
    // kGroupKeys, kGroupBytes), all at once: each one block of its staging
    // buffer, so that a group larger than that buffer is read still, and a
    // big one does not hold up, waiting for room there, the reads behind it.
    const size_t n = g.keys.size();
    std::vector<std::pair<size_t, size_t>> chunks;
    for (size_t begin = 0; begin < n;) {
        size_t end = begin;
        uint64_t bytes = 0;
        while (end < n && end - begin < RemoteReadService::kGroupKeys &&
               (end == begin || bytes + static_cast<uint64_t>(g.sizes[end]) <=
                                    RemoteReadService::kGroupBytes)) {
            bytes += static_cast<uint64_t>(g.sizes[end++]);
        }
        chunks.emplace_back(begin, end);
        begin = end;
    }
    if (chunks.size() <= 1) {
        co_return co_await PullChunk(channel, g, 0, n, priority);
    }
    // Beside, not under a collectAll (Beside): this read is under one.
    // Captures nothing: its arguments are in each coroutine's frame.
    auto chunk = [](DataPath* self, Channel* c, RemoteRead* group,
                    std::pair<size_t, size_t> keys,
                    local_engine::Priority prio, ErrorCode* out) -> Lazy<void> {
        *out =
            co_await self->PullChunk(c, *group, keys.first, keys.second, prio);
    };
    std::vector<ErrorCode> results(chunks.size(), ErrorCode::OK);
    std::vector<std::unique_ptr<Beside>> running;
    for (size_t k = 0; k < chunks.size(); ++k) {
        running.push_back(std::make_unique<Beside>(
            chunk(this, channel, &g, chunks[k], priority, &results[k]),
            channel->executor));
    }
    for (auto& r : running) co_await r->Wait();
    // The group's outcome, as when it was one call: its first error.
    for (ErrorCode e : results) {
        if (e != ErrorCode::OK) co_return e;
    }
    co_return ErrorCode::OK;
}

Lazy<ErrorCode> DataPath::PullChunk(Channel* channel, RemoteRead& g,
                                    size_t begin, size_t end,
                                    local_engine::Priority priority) {
    const auto asked = std::chrono::steady_clock::now();
    std::vector<int64_t> sizes(g.sizes.begin() + begin, g.sizes.begin() + end);
    auto pulled = co_await PullAsk(
        channel, g.endpoint,
        {g.storage_keys.begin() + begin, g.storage_keys.begin() + end}, sizes,
        priority);
    if (!pulled) co_return pulled.error();
    std::vector<std::vector<Part>> parts(g.parts.begin() + begin,
                                         g.parts.begin() + end);
    std::vector<size_t> all(end - begin);
    for (size_t j = 0; j < all.size(); ++j) all[j] = j;
    const ErrorCode moved =
        co_await PullMove(g.endpoint, *pulled, asked, sizes, parts, all);
    co_await PullRelease(channel, g.endpoint, pulled->batch_id);
    co_return moved;
}

Lazy<tl::expected<lm::BatchGetOffloadObjectResponse, ErrorCode>>
DataPath::PullAsk(Channel* channel, const std::string& endpoint,
                  std::vector<std::string> storage_keys,
                  std::vector<int64_t> sizes, local_engine::Priority priority) {
    const size_t n = sizes.size();
    bool use_v2 = false;
    if (priority != local_engine::Priority::kP0) {
        const uint64_t caps = co_await PeerCapabilities(channel, endpoint);
        use_v2 = (caps & lm::kOffloadCapabilityReadPriority) != 0;
    }
    tl::expected<tl::expected<lm::BatchGetOffloadObjectResponse, ErrorCode>,
                 ErrorCode>
        pulled = tl::make_unexpected(ErrorCode::RPC_FAIL);
    if (use_v2) {
        pulled = co_await CallPeer<
            &mooncake::RealClient::batch_get_offload_object_v2,
            tl::expected<lm::BatchGetOffloadObjectResponse, ErrorCode>>(
            channel, endpoint, {.timeout = kPeerReadTimeout, .watch = true},
            lm::BatchGetOffloadObjectV2Request{
                .keys = std::move(storage_keys),
                .sizes = std::move(sizes),
                .priority = static_cast<uint8_t>(priority)});
    } else {
        pulled = co_await CallPeer<
            &mooncake::RealClient::batch_get_offload_object,
            tl::expected<lm::BatchGetOffloadObjectResponse, ErrorCode>>(
            channel, endpoint, {.timeout = kPeerReadTimeout, .watch = true},
            std::move(storage_keys), std::move(sizes));
    }
    if (!pulled) co_return tl::make_unexpected(pulled.error());
    if (!*pulled) co_return tl::make_unexpected(pulled->error());
    if ((*pulled)->pointers.size() != n) {
        co_await PullRelease(channel, endpoint, (*pulled)->batch_id);
        co_return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    co_return std::move(**pulled);
}

Lazy<ErrorCode> DataPath::PullMove(const std::string& endpoint,
                                   const lm::BatchGetOffloadObjectResponse& r,
                                   std::chrono::steady_clock::time_point asked,
                                   const std::vector<int64_t>& sizes,
                                   const std::vector<std::vector<Part>>& parts,
                                   const std::vector<size_t>& which) {
    std::vector<Move> moves;
    for (size_t i : which) {
        uint64_t at = 0;
        const uint64_t size = static_cast<uint64_t>(sizes[i]);
        for (const auto& p : parts[i]) {
            if (at == size) break;
            const uint64_t n = std::min<uint64_t>(p.size, size - at);
            moves.push_back(
                {.local = p.ptr, .remote = r.pointers[i] + at, .length = n});
            at += n;
        }
    }
    ErrorCode moved = co_await RemoteTransfer(
        /*write=*/false, r.transfer_engine_addr, std::move(moves));
    // The owner frees the buffer after gc_ttl_ms: a read that took longer
    // may have read something else.
    if (moved == ErrorCode::OK && r.gc_ttl_ms > 0 &&
        std::chrono::steady_clock::now() - asked >=
            std::chrono::milliseconds(r.gc_ttl_ms)) {
        LOG(WARNING) << "real client: a pulled read from " << endpoint
                     << " outlived the owner's buffer";
        moved = ErrorCode::TRANSFER_FAIL;
    }
    co_return moved;
}

Lazy<void> DataPath::PullRelease(Channel* channel, const std::string& endpoint,
                                 uint64_t batch_id) {
    auto released =
        co_await CallPeer<&mooncake::RealClient::release_offload_buffer, bool>(
            channel, endpoint, {.timeout = kPeerShortTimeout}, batch_id);
    (void)released;  // the owner frees it after gc_ttl_ms anyway
}

// ------------------------------------- erasure coding: bucket ranges

namespace {

// The quarantine's fences (DataPath::QuarantineUntilSettled): a round every
// kSettleEvery while there is any, at most kSettleFences fences in it; each
// read fenced kSettleFirst after it was quarantined, then twice as long
// after each fence, up to kSettleLongest. A fence is a short call to a
// host that answers, a connection attempt to one that does not.
constexpr std::chrono::milliseconds kSettleEvery{1000};
constexpr std::chrono::milliseconds kSettleFirst{1000};
constexpr std::chrono::milliseconds kSettleLongest{10000};
constexpr size_t kSettleFences = 64;

// A fence's answer saying that its owner is done with the operation, or
// never runs it: nothing writes for it any more. Not RUNNING, nor the
// answer of a real client not serving other hosts' reads (starting, or
// stopping with the operation maybe still on: wire.h's
// fence_remote_restore without a backend), which an operation that failed
// so (its owner's engine stopping) answers too: that one settles once its
// record goes (RemoteReadService::kRecordTtl) or its owner restarts.
bool Settles(const lm::QueryRemoteRestoreResponse& fenced) {
    if (fenced.status == lm::RemoteRestoreStatus::SUCCEEDED) return true;
    return fenced.status == lm::RemoteRestoreStatus::FAILED &&
           fenced.error_code !=
               static_cast<int32_t>(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

}  // namespace

Lazy<std::optional<lm::QueryRemoteRestoreResponse>> DataPath::FenceOperation(
    Channel* channel, const std::string& endpoint, lm::Uuid id,
    std::chrono::steady_clock::time_point release_at) {
    for (int fence = 1;; ++fence) {
        if (std::chrono::steady_clock::now() >= release_at) {
            LOG(WARNING) << "real client: " << endpoint
                         << " did not end operation " << lm::ToString(id)
                         << " within " << lm::kPushReleaseAfter.count()
                         << " ms; giving up";
            co_return std::nullopt;
        }
        auto fenced =
            co_await CallPeer<&mooncake::RealClient::fence_remote_restore,
                              lm::QueryRemoteRestoreResponse>(
                channel, endpoint, {.timeout = kProbeTimeout}, id);
        if (fenced && fenced->status != lm::RemoteRestoreStatus::RUNNING) {
            co_return std::move(*fenced);
        }
        if (fence == 1) {
            LOG(WARNING) << "real client: waiting for " << endpoint
                         << " to end operation " << lm::ToString(id);
        }
        const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
            release_at - std::chrono::steady_clock::now());
        if (left.count() > 0) {
            co_await coro_io::sleep_for(
                std::min(left, std::chrono::milliseconds(100)),
                channel->executor);
        }
    }
}

Lazy<DataPath::RangeReads> DataPath::ReadBucketRanges(
    std::string endpoint, std::vector<lm::BucketRange> ranges,
    uint8_t priority) {
    const size_t n = ranges.size();
    auto all = [n](ErrorCode e) {
        return RangeReads{.results = std::vector<ErrorCode>(n, e),
                          .unsettled = std::nullopt};
    };
    if (n == 0) co_return RangeReads{};
    Channel* channel = co_await ChannelHere();
    if (!channel) co_return all(ErrorCode::INTERNAL_ERROR);
    // Its real client found unreachable a moment ago: nothing asked of it
    // (real-client.md 9.8).
    if (disk_leases_.Refuse(endpoint)) co_return all(ErrorCode::RPC_FAIL);
    lm::ReadBucketRangesRequest request{.ranges = std::move(ranges),
                                        .dest_endpoint = te_endpoint_,
                                        .operation_id = {},
                                        .priority = priority};
    for (int attempt = 1;; ++attempt) {
        // The owner fetches our TE description again at a new first word:
        // this process's (lm::ReadBucketRangesRequest).
        request.operation_id = {incarnation_.first,
                                next_range_read_.fetch_add(1)};
        bool sent = false;
        // The owner writes nothing lm::kPushReleaseAfter after this.
        const auto release_at =
            std::chrono::steady_clock::now() + lm::kPushReleaseAfter;
        const PeerCall call{.timeout = lm::kPushReleaseAfter,
                            .watch = true,
                            .sent = &sent,
                            .resend = false};
        auto read =
            co_await CallPeer<&mooncake::RealClient::batch_read_bucket_ranges,
                              std::vector<int32_t>>(channel, endpoint, call,
                                                    request);
        if (read) {
            // Answered once every write ended.
            if (read->size() != n) {
                LOG(ERROR) << "real client: " << endpoint
                           << " answered a read of " << n << " bucket ranges "
                           << "with " << read->size() << " results";
                co_return all(ErrorCode::RPC_FAIL);
            }
            RangeReads out;
            out.results.resize(n);
            for (size_t i = 0; i < n; ++i) {
                out.results[i] = static_cast<ErrorCode>((*read)[i]);
            }
            co_return out;
        }
        if (!sent) co_return all(read.error());  // it reached nobody
        // The owner may still be writing into our memory: not given back
        // before it says it is done, or never will (the fence fails it for
        // good), or before release_at.
        const auto fenced = co_await FenceOperation(
            channel, endpoint, request.operation_id, release_at);
        const lm::RemoteRestoreStatus status =
            fenced ? fenced->status : lm::RemoteRestoreStatus::FAILED;
        const ErrorCode error = fenced
                                    ? static_cast<ErrorCode>(fenced->error_code)
                                    : ErrorCode::RPC_TIMEOUT;
        // Lost on a connection the owner had closed (it restarted): its
        // fence, on a new one, failed it for good; sent once more.
        if (read.error() == ErrorCode::RPC_FAIL && attempt == 1 &&
            status == lm::RemoteRestoreStatus::FAILED &&
            error == ErrorCode::RPC_FAIL && !stopped_) {
            ++counters_.remote_resends;
            LOG(INFO) << "real client: a read of bucket ranges from "
                      << endpoint << " lost on an old connection, never run "
                      << "there; sending it again";
            continue;
        }
        // The owner keeps one outcome for the operation: every range OK, or
        // the first error.
        RangeReads out =
            status == lm::RemoteRestoreStatus::SUCCEEDED
                ? all(ErrorCode::OK)
                : all(error == ErrorCode::OK ? ErrorCode::TRANSFER_FAIL
                                             : error);
        // Not said done nor never run: past release_at an owner that took
        // the call late (frozen meanwhile) still writes for it.
        if (!fenced || !Settles(*fenced)) {
            out.unsettled = request.operation_id;
            LOG(WARNING) << "real client: " << endpoint
                         << " did not say it is done with bucket range read "
                         << lm::ToString(request.operation_id)
                         << "; the memory of its " << n
                         << " ranges is not used again until it does";
        }
        co_return out;
    }
}

// ------------------------------------- erasure coding: the quarantine

void DataPath::QuarantineUntilSettled(std::string endpoint, lm::Uuid operation,
                                      StagingPool* pool,
                                      std::vector<Part> parts) {
    if (!pool || parts.empty()) return;
    uint64_t bytes = 0;
    for (const Part& p : parts) {
        pool->Quarantine({p.ptr, p.size});
        bytes += p.size;
    }
    const auto now = std::chrono::steady_clock::now();
    bool start = false;
    {
        std::lock_guard lock(quarantine_mutex_);
        Quarantined& q = quarantine_[{std::move(endpoint), operation}];
        if (!q.pool) {
            q = {.pool = pool,
                 .parts = {},
                 .bytes = 0,
                 .since = now,
                 .next = now + kSettleFirst,
                 .wait = kSettleFirst * 2};
        }
        q.parts.insert(q.parts.end(), parts.begin(), parts.end());
        q.bytes += bytes;
        quarantined_bytes_ += bytes;
        ++quarantines_;
        start = !settling_;
        settling_ = true;
    }
    if (start && !StartProber(Settle(channels_.front().get()))) {
        std::lock_guard lock(quarantine_mutex_);
        settling_ = false;  // stopping: it stays out
    }
}

void DataPath::DropQuarantine(StagingPool* pool) {
    std::lock_guard lock(quarantine_mutex_);
    for (auto it = quarantine_.begin(); it != quarantine_.end();) {
        if (it->second.pool != pool) {
            ++it;
            continue;
        }
        quarantined_bytes_ -= it->second.bytes;
        it = quarantine_.erase(it);
    }
}

DataPath::EcQuarantine DataPath::GetEcQuarantine() const {
    std::lock_guard lock(quarantine_mutex_);
    return {.reads = quarantine_.size(),
            .bytes = quarantined_bytes_,
            .quarantined = quarantines_,
            .released = quarantine_releases_};
}

Lazy<void> DataPath::Settle(Channel* channel) {
    while (co_await channel->sleeper.Sleep(kSettleEvery)) {
        // The reads due, by owner: one connection to each.
        std::map<std::string, std::vector<lm::Uuid>> due;
        {
            std::lock_guard lock(quarantine_mutex_);
            if (quarantine_.empty()) {
                settling_ = false;
                co_return;
            }
            const auto now = std::chrono::steady_clock::now();
            size_t fences = 0;
            for (const auto& [key, q] : quarantine_) {
                if (fences == kSettleFences) break;
                if (q.next > now) continue;
                due[key.first].push_back(key.second);
                ++fences;
            }
        }
        for (const auto& [endpoint, ids] : due) {
            if (stopped_) break;
            const auto answers = co_await AskFences(channel, endpoint, ids);
            std::lock_guard lock(quarantine_mutex_);
            const auto now = std::chrono::steady_clock::now();
            for (size_t i = 0; i < ids.size(); ++i) {
                auto it = quarantine_.find({endpoint, ids[i]});
                if (it == quarantine_.end()) continue;  // its pool went
                Quarantined& q = it->second;
                if (!answers[i] || !Settles(*answers[i])) {
                    q.next = now + q.wait;
                    q.wait = std::min(q.wait * 2, kSettleLongest);
                    continue;
                }
                for (const Part& p : q.parts) q.pool->Release({p.ptr, p.size});
                quarantined_bytes_ -= q.bytes;
                ++quarantine_releases_;
                LOG(INFO)
                    << "real client: " << endpoint
                    << " is done with bucket range read "
                    << lm::ToString(ids[i]) << "; its " << q.bytes
                    << " bytes of memory used again, after "
                    << std::chrono::duration_cast<std::chrono::milliseconds>(
                           now - q.since)
                           .count()
                    << " ms";
                quarantine_.erase(it);
            }
        }
    }
    std::lock_guard lock(quarantine_mutex_);
    settling_ = false;  // stopping
}

Lazy<std::vector<std::optional<lm::QueryRemoteRestoreResponse>>>
DataPath::AskFences(Channel* channel, const std::string& endpoint,
                    const std::vector<lm::Uuid>& ids) {
    std::vector<std::optional<lm::QueryRemoteRestoreResponse>> answers(
        ids.size());
    coro_rpc::coro_rpc_client rpc(channel->executor);
    if (!co_await rpc.connect(endpoint, kPeerConnectTimeout)) {
        for (size_t i = 0; i < ids.size(); ++i) {
            coro_rpc::request_config_t config{};
            config.request_timeout_duration = kProbeTimeout;
            auto sent =
                co_await rpc
                    .send_request<&mooncake::RealClient::fence_remote_restore>(
                        std::move(config), ids[i]);
            auto got = co_await std::move(sent);
            if (!got) break;  // not answering: the others next time
            answers[i] = std::move(got->result());
        }
    }
    rpc.close();
    co_return answers;
}

// A HedgedPull's state, shared with its first phases: one may answer after
// it returned (a backup read the keys first), and only releases its buffer
// then. On the channel's IO thread throughout.
struct DataPath::Hedge {
    RemoteRead group;  // its keys, sizes and parts: copied, as asked
    // Per key: read, by a backup; else the last error.
    std::vector<bool> read, by_backup;
    std::vector<ErrorCode> error;
    size_t left = 0;        // keys not read
    int asking = 0;         // first phases not over
    bool answered = false;  // the owner's first phase answered
    bool sent = false;      // the backups asked
    bool over = false;      // HedgedPull returned: their parts are not ours
    // One second phase at a time: each key's parts written once.
    async_simple::coro::Mutex moving;
    OneShot done;  // each key read, or no first phase left
    bool done_set = false;
    coro_io::period_timer* timer = nullptr;  // the slow trigger's, waiting
    local_engine::Priority priority = local_engine::Priority::kP0;
    void Check() {
        if (done_set || (left > 0 && asking > 0)) return;
        done_set = true;
        done.Set();
    }
};

Lazy<void> DataPath::HedgedPull(Channel* channel, RemoteRead& g, Transfers& t) {
    const size_t m = g.keys.size();
    auto h = std::make_shared<Hedge>();
    h->group = g;
    h->priority = t.disk_priority;
    h->read.assign(m, false);
    h->by_backup.assign(m, false);
    h->error.assign(m, ErrorCode::TRANSFER_FAIL);
    h->left = m;
    uint64_t bytes = 0;
    for (int64_t s : g.sizes) bytes += static_cast<uint64_t>(s);
    const auto started = std::chrono::steady_clock::now();
    std::vector<size_t> all(m);
    for (size_t j = 0; j < m; ++j) all[j] = j;
    StartHedgeAsk(channel, h, g.endpoint, std::move(all), /*primary=*/true);
    // Slow: the owner not answered within the threshold, its keys asked of
    // their backups too (both go on; the first to answer is read).
    coro_io::period_timer timer(channel->executor);
    h->timer = &timer;
    bool over = false;
    auto wait = [&]() -> Lazy<void> {
        co_await h->done.Wait();
        over = true;
        timer.cancel();
    };
    auto slow = [&]() -> Lazy<void> {
        if (over) co_return;
        timer.expires_after(options_.backup_read_threshold);
        co_await timer.async_await();
        if (over || h->answered || h->sent || h->over || stopped_) co_return;
        SendBackups(channel, h, /*slow=*/true);
    };
    std::vector<Lazy<void>> both;
    both.push_back(wait());
    both.push_back(slow());
    co_await async_simple::coro::collectAll(std::move(both));
    h->timer = nullptr;
    h->over = true;

    size_t won = 0, missing = 0;
    for (size_t j = 0; j < m; ++j) {
        if (h->read[j]) {
            won += h->by_backup[j];
            continue;
        }
        missing += h->error[j] == ErrorCode::OBJECT_NOT_FOUND;
        t.failed[g.keys[j]] = true;
        t.disk_error[g.keys[j]] = h->error[j];
    }
    counters_.backup_reads_won += won;
    const bool foreground = t.disk_priority == local_engine::Priority::kP0;
    if (h->left == 0) {
        ++counters_.remote_disk_reads;
        counters_.remote_disk_bytes += bytes;
        if (foreground) {
            metrics_->RemoteBatch(RemoteMode::kPull, RemoteResult::kOk, bytes,
                                  Since(started));
        }
        co_return;
    }
    const bool all_missing = missing == h->left;
    if (foreground) {
        metrics_->RemoteBatch(
            RemoteMode::kPull,
            all_missing ? RemoteResult::kMissing : RemoteResult::kFailed, bytes,
            Since(started));
    }
    if (!all_missing) ++counters_.remote_disk_failures;
}

void DataPath::SendBackups(Channel* channel, const std::shared_ptr<Hedge>& h,
                           bool slow) {
    if (h->sent) return;
    h->sent = true;
    std::map<std::string, std::vector<size_t>> by_owner;
    for (size_t j = 0; j < h->group.keys.size(); ++j) {
        if (!h->read[j] && !h->group.backups[j].empty()) {
            by_owner[h->group.backups[j]].push_back(j);
        }
    }
    for (auto& [owner, which] : by_owner) {
        (slow ? counters_.backup_reads_on_slow
              : counters_.backup_reads_on_failure) += which.size();
        if (observer_ || flights_) {
            metrics_->Skip(ClientMetrics::Skipped::kBackupRead, which.size());
        }
        StartHedgeAsk(channel, h, owner, std::move(which), /*primary=*/false);
    }
}

void DataPath::StartHedgeAsk(Channel* channel, std::shared_ptr<Hedge> h,
                             std::string owner, std::vector<size_t> which,
                             bool primary) {
    ++h->asking;
    // Entered before stopped_ is read: Stop sets it, then waits for these.
    channel->watches.Enter();
    if (stopped_) {
        channel->watches.Leave();
        for (size_t j : which) {
            if (!h->read[j]) h->error[j] = ErrorCode::RPC_FAIL;
        }
        --h->asking;
        h->Check();
        return;
    }
    HedgeAsk(channel, std::move(h), std::move(owner), std::move(which), primary)
        .via(channel->executor)
        .start([channel](auto&&) { channel->watches.Leave(); });
}

Lazy<void> DataPath::HedgeAsk(Channel* channel, std::shared_ptr<Hedge> h,
                              std::string owner, std::vector<size_t> which,
                              bool primary) {
    const RemoteRead& g = h->group;
    std::vector<std::string> storage_keys;
    std::vector<int64_t> sizes;
    std::vector<std::vector<Part>> parts;
    for (size_t j : which) {
        storage_keys.push_back(g.storage_keys[j]);
        sizes.push_back(g.sizes[j]);
        parts.push_back(g.parts[j]);
    }
    std::optional<lm::BatchGetOffloadObjectResponse> answer;
    ErrorCode failed = ErrorCode::OK;
    std::chrono::steady_clock::time_point asked{};
    // Its owner found unreachable a moment ago: as a first phase failed.
    if (disk_leases_.Refuse(owner)) {
        counters_.peer_keys_refused += which.size();
        failed = ErrorCode::RPC_FAIL;
    } else {
        ++counters_.remote_pulls;
        asked = std::chrono::steady_clock::now();
        auto pulled = co_await PullAsk(channel, owner, storage_keys, sizes,
                                       h->priority);
        if (pulled) {
            answer = std::move(*pulled);
        } else {
            failed = pulled.error();
        }
    }
    if (primary) {
        h->answered = answer.has_value();
        if (answer && h->timer) h->timer->cancel();  // no slow trigger now
    }
    if (answer) {
        auto lock = co_await h->moving.coScopedLock();
        // Those not read yet, while HedgedPull waits: after, their parts
        // are the caller's again.
        std::vector<size_t> todo;
        for (size_t p = 0; p < which.size(); ++p) {
            if (!h->over && !h->read[which[p]]) todo.push_back(p);
        }
        if (!todo.empty()) {
            const ErrorCode moved =
                co_await PullMove(owner, *answer, asked, sizes, parts, todo);
            for (size_t p : todo) {
                const size_t j = which[p];
                if (moved != ErrorCode::OK) {
                    h->error[j] = moved;
                    continue;
                }
                h->read[j] = true;
                h->by_backup[j] = !primary;
                --h->left;
            }
        }
    } else {
        for (size_t j : which) {
            if (!h->read[j]) h->error[j] = failed;
        }
    }
    // Failed before its backups were asked (4.4.1): they are, now.
    if (primary && !answer && !h->over) SendBackups(channel, h, /*slow=*/false);
    --h->asking;
    h->Check();
    if (answer) co_await PullRelease(channel, owner, answer->batch_id);
}

DataPath::Stats DataPath::GetStats() const {
    const auto disk = disk_leases_.GetStats();
    const auto memory = memory_leases_.GetStats();
    Stats stats{
        .puts = counters_.puts.load(),
        .put_failures = counters_.put_failures.load(),
        .gets = counters_.gets.load(),
        .get_failures = counters_.get_failures.load(),
        .get_misses = counters_.get_misses.load(),
        .local_copy_bytes = counters_.local_copy_bytes.load(),
        .transfer_bytes = counters_.transfer_bytes.load(),
        .disk_reads = counters_.disk_reads.load(),
        .disk_read_bytes = counters_.disk_read_bytes.load(),
        .disk_read_failures = counters_.disk_read_failures.load(),
        .disk_staged_bytes = counters_.disk_staged_bytes.load(),
        .remote_disk_reads = counters_.remote_disk_reads.load(),
        .remote_disk_bytes = counters_.remote_disk_bytes.load(),
        .remote_disk_failures = counters_.remote_disk_failures.load(),
        .remote_pushes = counters_.remote_pushes.load(),
        .remote_pulls = counters_.remote_pulls.load(),
        .remote_fences = counters_.remote_fences.load(),
        .remote_resends = counters_.remote_resends.load(),
        .peers_down = disk.down,
        .peer_calls_refused = disk.refused,
        .peer_keys_refused = counters_.peer_keys_refused.load(),
        .peers_found_unreachable = disk.trips,
        .peers_back = disk.releases,
        .peers_forgotten = disk.forgotten,
        .peer_probes = counters_.peer_probes.load(),
        .peer_probes_answered = counters_.peer_probes_answered.load(),
        .memory_reads_refused = counters_.memory_reads_refused.load(),
        .memory_read_keys_refused = counters_.memory_read_keys_refused.load(),
        .memory_writes_refused = counters_.memory_writes_refused.load(),
        .memory_write_keys_refused = counters_.memory_write_keys_refused.load(),
        .memory_peers_down = memory.down,
        .memory_peers_found_unreachable = memory.trips,
        .memory_peers_back = memory.releases,
        .memory_peers_forgotten = memory.forgotten,
        .memory_probes = counters_.memory_probes.load(),
        .memory_probes_answered = counters_.memory_probes_answered.load(),
        .ssd_only_misses = counters_.ssd_only_misses.load(),
        .split_batches = counters_.split_batches.load(),
        .keys_without_master = counters_.keys_without_master.load(),
        .get_keys_from_previous = counters_.get_keys_from_previous.load(),
        .replicas_reselected = counters_.replicas_reselected.load(),
        .backup_reads_on_failure = counters_.backup_reads_on_failure.load(),
        .backup_reads_on_slow = counters_.backup_reads_on_slow.load(),
        .backup_reads_won = counters_.backup_reads_won.load(),
        .partial_puts = counters_.partial_puts.load(),
        .ec_list_unsupported = counters_.ec_list_unsupported.load(),
        .ec_decode_reads = counters_.ec_decode_reads.load(),
        .ec_decode_keys = counters_.ec_decode_keys.load(),
        .ec_decode_ok = counters_.ec_decode_ok.load(),
        .ec_decode_failed = counters_.ec_decode_failed.load(),
        .ec_decode_direct = counters_.ec_decode_direct.load(),
        .ec_decode_reselected = counters_.ec_decode_reselected.load(),
        .ec_decode_waves = counters_.ec_decode_waves.load(),
        .ec_decode_bytes = counters_.ec_decode_bytes.load(),
        .clocks = clocks_.GetCounts(),
        .push_fallback_unknown = counters_.push_fallback_unknown.load(),
        .push_fallback_unstable = counters_.push_fallback_unstable.load(),
        .push_fallback_stale = counters_.push_fallback_stale.load(),
        .push_fallback_owner_stepped =
            counters_.push_fallback_owner_stepped.load(),
        .push_gave_up = counters_.push_gave_up.load(),
        .low_priority_staging_rejects =
            counters_.low_priority_staging_rejects.load(),
        .observed_local_disk = metrics_->get_observed.Snapshot(0),
        .observed_remote_disk = metrics_->get_observed.Snapshot(1),
        .coalesced_local_disk_keys =
            metrics_->get_coalesced.keys[0].load(std::memory_order_relaxed),
        .coalesced_local_disk_bytes =
            metrics_->get_coalesced.bytes[0].load(std::memory_order_relaxed),
        .coalesced_remote_disk_keys =
            metrics_->get_coalesced.keys[1].load(std::memory_order_relaxed),
        .coalesced_remote_disk_bytes =
            metrics_->get_coalesced.bytes[1].load(std::memory_order_relaxed),
        .coalesce_fallbacks =
            metrics_->get_coalesced.fallbacks.load(std::memory_order_relaxed),
        .coalesce_skipped_ec = metrics_
                                   ->coalesce_skipped[static_cast<size_t>(
                                       ClientMetrics::Skipped::kEc)]
                                   .load(std::memory_order_relaxed),
        .coalesce_skipped_backup_read =
            metrics_
                ->coalesce_skipped[static_cast<size_t>(
                    ClientMetrics::Skipped::kBackupRead)]
                .load(std::memory_order_relaxed),
        .coalesce_skipped_fallback = metrics_
                                         ->coalesce_skipped[static_cast<size_t>(
                                             ClientMetrics::Skipped::kFallback)]
                                         .load(std::memory_order_relaxed),
        .observed_values_in_flight =
            observer_ ? observer_->values_in_flight() : 0,
        .observed_batches_in_flight =
            observer_ ? observer_->batches_in_flight() : 0,
        .coalesce_flights_in_flight = flights_ ? flights_->table.size() : 0,
        .coalesce_waiters_in_flight =
            flights_ ? flights_->table.waiters_in_flight() : 0};
    for (size_t op = 0; op < kPreviousOps; ++op) {
        const auto& c = counters_.previous[op];
        auto& p = stats.previous_by_op[op];
        p = {.lookups = c.lookups.load(),
             .hits = c.hits.load(),
             .failures = c.failures.load()};
        stats.previous_lookups += p.lookups;
        stats.previous_hits += p.hits;
        stats.previous_failures += p.failures;
    }
    return stats;
}

}  // namespace mooncake::v2::real_client
