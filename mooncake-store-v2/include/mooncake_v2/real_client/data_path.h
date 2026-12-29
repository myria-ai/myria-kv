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

// The real client's data path (real-client.md 5): put and get through
// today's master, the data moved by TE (remote memory replicas), copied on a
// worker (replicas in this host's memory engine), or read by the local
// engine (replicas on this host's disk, Priority::kP0), or asked of the
// real client of the host whose disk has them (real-client.md 3.3, 1.x's
// protocol: pushed into our memory when it can, else pulled).
//
// Two worker pools: the work of reads (gets, exists, sizes) on read workers,
// the rest (the copies of puts, TE handshakes, registrations) on write
// workers, so that a read never waits behind the copy of a write. A
// value on this host's disk is read straight into the caller's part when the
// local engine reads it there without a copy, else into the read staging
// and copied out on a read worker: the engine is never given memory it
// would copy through itself.
//
// Every call runs on one of the IO threads and resumes there; each IO
// thread has its own connection to the master, and to the other real
// clients, its calls pipelined.
//
// Several masters (master-router.md 6): a batch's keys are split by the
// master each key's vnode is on, sent to each at once, and their answers
// put back in order; RemoveAll goes to every master. While vnodes move (a
// scaling's transition, master-router.md 3.2), the keys of a get or exist not
// found at their vnode's new master are asked once more at the one they
// were on; puts go to the new one only. Every master alike,
// the home cluster's too: its leader from master-router, connected to from
// each IO thread the first time it is needed. One master for every vnode
// (no table, as today): nothing is split. The data path needs no session
// with a master: a real client belongs to no cluster (architecture.md
// 6.1), only what it registers does.
//
// Erasure coding (mooncake-2.0/erasure-coding.md 5), while it is on
// (EcAgent: SetEcReads): the first query of a get is BatchGetReplicaListEc,
// which says too where each value on SSD lies and its bucket's stripe. A
// value of a stripe whose first read failed as its host or disk fails it
// (R4) is read from another host's replica of that listing, else decoded,
// in the same get, once: the parity's range and the other members' read
// into the decode staging (other hosts' over batch_read_bucket_ranges,
// this host's from the local engine), then XORed into the caller's parts.
// One whose host is known down is decoded without that first read. Off:
// as before, BatchGetReplicaList and nothing of this.
#pragma once

#include <async_simple/coro/Lazy.h>

#include <array>
#include <atomic>
#include <cstdint>
#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "mooncake_v2/common/error_code.h"
#include "mooncake_v2/legacy_master/master_client.h"
#include "mooncake_v2/local_engine/local_engine.h"
#include "mooncake_v2/real_client/client_metrics.h"
#include "mooncake_v2/master_router/master_router.h"
#include "mooncake_v2/real_client/memory_segment_host.h"
#include "mooncake_v2/real_client/peer_clock.h"
#include "mooncake_v2/real_client/peer_leases.h"
#include "mooncake_v2/real_client/runtime.h"

namespace mooncake {
class TransferEngine;
}
namespace coro_rpc {
class coro_rpc_client;
}

namespace mooncake::v2::real_client {

namespace lm = legacy_master;
class StagingPool;
class ReadObserver;

class DataPath {
   public:
    struct Options {
        std::string tenant_id = "default";
        // Put into every put's ReplicateConfig, as 1.x's AttachHostId.
        std::string host_id;
        // Other hosts' disks: asked to push the values when they can
        // (false: always pull, as a 1.x reader without pushes; tests).
        bool remote_push = true;
        // Backup Read (mooncake-2.0/cross-host-replica.md 4.4): a value on
        // another host's disk read from another replica when the read
        // fails; with remote_push off, also when the owner has not answered
        // the pull's first phase within backup_read_threshold (1.x's
        // MOONCAKE_OFFLOAD_BACKUP_READ and _THRESHOLD_MS).
        bool backup_read = true;
        std::chrono::milliseconds backup_read_threshold{1000};
        // SSD read coalescing (mooncake-2.0/read-coalescing.md 3.4, 3.5):
        // kOff, kObserve (count in-flight overlap only), or kOn (default:
        // whole-batch coalescing for eligible SSD reads).
        ReadCoalesceMode read_coalesce = ReadCoalesceMode::kOn;
        // Where the data path records its metrics; null: kept here, not
        // served (tests).
        ClientMetrics* metrics = nullptr;
        // Another host found unreachable, its disk (its real client) or
        // its memory (TE): reads of it fail at once (real-client.md 9.8),
        // and it is probed every peer_probe_every, in the background; a
        // probe unanswered renews the lease for peer_down_for, one
        // answered ends it. Tests shorten them.
        std::chrono::milliseconds peer_down_for{10000};
        std::chrono::milliseconds peer_probe_every{2000};
        // A host down that no read asked about this long is forgotten, its
        // probes ended (a restarted one listens on new ports). prod's
        // client TTL: the master forgets it then too.
        std::chrono::milliseconds peer_forget_after{300000};
        // The segments this process has registered with TE for other hosts
        // to push into (the dummy clients'), so far: said with each push,
        // so that the owner fetches what TE knows of them again when it
        // grew (lm::kOffloadCapabilityPushRefresh). Null: 0.
        std::function<uint64_t()> registered;
        // The wall clock of pushes' deadlines on their owners' clocks
        // (lm::kOffloadCapabilityPushOwnerDeadline); null: the system's.
        const PushClock* clock = nullptr;
    };
    // A piece of a value in this process's memory, registered with TE.
    struct Part {
        char* ptr = nullptr;
        size_t size = 0;
    };
    template <typename T>
    using Results = std::vector<tl::expected<T, ErrorCode>>;
    // What asks at the cluster a moving vnode was on (master-router.md
    // 3.2): a get, an exist, a single key's size; Stats::previous by it.
    enum class PreviousOp : uint8_t { kGet, kExist, kSize };
    static constexpr size_t kPreviousOps = 3;
    static const char* ToString(PreviousOp op);

    // `router`: where the masters are; outlives the data path. `client_id`:
    // the masters' calls carry it. `memory`: this host's memory engine's
    // segment; null without one. `disk`: this host's local engine, whose
    // replicas the master lists as LOCAL_DISK under this client's id; null
    // without the disk tier. `read_staging`: where values on this disk are
    // read when the caller's parts cannot take them in place, a fixed buffer
    // of `disk`; null: a buffer allocated for each (tests).
    // `coalesce_copy_workers`: dedicated pool for read-coalescing
    // leader-to-waiters fan-out copies so they do not queue behind or delay
    // memory_local copies on `read_workers`; null falls back to `read_workers`.
    DataPath(Options options, IoThreads* io, WorkerPool* write_workers,
             WorkerPool* read_workers, TransferPoller* poller,
             TransferEngine* engine, const master_router::MasterRouter* router,
             lm::Uuid client_id, MemorySegmentHost* memory,
             local_engine::LocalEngine* disk = nullptr,
             StagingPool* read_staging = nullptr,
             WorkerPool* coalesce_copy_workers = nullptr);
    ~DataPath();
    // Ends the watches of calls in flight to other real clients and the
    // probes of unreachable ones. Before the IO threads stop; then once.
    void Stop();
    // Detaches all active read-coalescing flights without affecting waiters
    // already joined (read-coalescing.md 5.6, 6.7: RemoveAll, disk Clear).
    void ClearReadFlights();
    // As if a call to the real client at `endpoint` had found it
    // unreachable; as if a read of the memory at TE address `te_endpoint`
    // had. Tests.
    void MarkUnreachable(const std::string& endpoint) {
        PeerUnreachable(endpoint, "marked");
    }
    void MarkMemoryUnreachable(const std::string& te_endpoint) {
        MemoryUnreachable(te_endpoint, "marked");
    }
    // Tests: the real client at `endpoint` taken as read now, and waited for
    // (not from an IO thread) until its clock is known (pushed to with v4),
    // within `within`. True at once with remote_push off.
    bool WaitForPeerClock(const std::string& endpoint,
                          std::chrono::milliseconds within);
    PeerClocks::State PeerClockState(const std::string& endpoint) const {
        return clocks_.StateOf(endpoint);
    }
    // The masters' connections may be dead (a master restarted where it
    // was, seen by the registration's heartbeat): each IO thread connects
    // anew before its next call to one. Any thread.
    void MastersMayHaveGone();
    // master-router's callback: a cluster's new leader. Each IO thread's
    // connection to another leader of it is closed now, its calls in flight
    // failing at once: the old leader stopped serving before its lease ran
    // out, so nothing on it can succeed, and one gone silent would hold
    // them to their timeout (10 s). Any thread; returns at once.
    void LeaderChanged(const master_router::Route& route);

    // Each key's value is its parts, end to end. OK for a key that exists
    // already (1.x's put semantics).
    // `single`: a dummy client's single-key call, timed apart (1.x).
    async_simple::coro::Lazy<Results<void>> Put(
        std::vector<std::string> keys, std::vector<std::vector<Part>> parts,
        lm::ReplicateConfig config, bool single = false);
    // Reads each key into its parts, in order; the bytes read.
    // `priority`: I/O scheduling & staging priority for SSD reads; non-kP0
    // reads use non-blocking low-priority staging and do not pollute foreground
    // get/SSD SLI metrics.
    async_simple::coro::Lazy<Results<int64_t>> Get(
        std::vector<std::string> keys, std::vector<std::vector<Part>> parts,
        bool single = false,
        local_engine::Priority priority = local_engine::Priority::kP0);
    // The size of the replica Get would read, or the error.
    async_simple::coro::Lazy<tl::expected<uint64_t, ErrorCode>> Size(
        std::string key);
    async_simple::coro::Lazy<Results<bool>> Exist(
        std::vector<std::string> keys);
    async_simple::coro::Lazy<tl::expected<int64_t, ErrorCode>> RemoveAll(
        bool force);
    // Writes [src, src + size) to a memory replica, in this host's segment
    // (a copy) or another's (TE; `src` is registered for it meanwhile).
    // From any IO thread.
    async_simple::coro::Lazy<ErrorCode> WriteReplica(
        const lm::BufferDescriptor& to, char* src, uint64_t size);
    // Moves between this process's TE memory and another TE segment, in
    // one batch: written to it, or read from it. From any coroutine with an
    // executor.
    struct Move {
        char* local = nullptr;
        uint64_t remote = 0;
        uint64_t length = 0;
    };
    // `no_retry`: a slice that fails fails the call, not redispatched by
    // TE (a push's writes: they end within lm::kPushWriteBound).
    async_simple::coro::Lazy<ErrorCode> RemoteTransfer(
        bool write, const std::string& endpoint, std::vector<Move> moves,
        bool no_retry = false);
    // TE's description of the segment at TE address `endpoint` (its
    // buffers and their rkeys) fetched from it again, off the IO thread.
    // False: could not be.
    async_simple::coro::Lazy<bool> RefreshSegment(const std::string& endpoint);
    // Erasure coding's quarantine: `parts` of `pool` (blocks of it, or parts
    // of one in its units) that the real client at `endpoint` may still
    // write into for range read `operation` (RangeReads::unsettled), kept
    // out of the pool (StagingPool::Quarantine) and given back once that
    // owner's fence says it is done with the read or never runs it: fenced
    // in the background until it does (Settle), else they stay out. Any
    // thread.
    void QuarantineUntilSettled(std::string endpoint, lm::Uuid operation,
                                StagingPool* pool, std::vector<Part> parts);
    // The quarantine of `pool`, which goes: none of it given back from now
    // on. Any thread.
    void DropQuarantine(StagingPool* pool);
    struct EcQuarantine {
        // Range reads whose memory is quarantined now, and its bytes; range
        // reads quarantined so far, and released.
        uint64_t reads = 0, bytes = 0, quarantined = 0, released = 0;
    };
    EcQuarantine GetEcQuarantine() const;
    // Erasure coding (erasure-coding.md 15.7): ranges of the buckets of the
    // real client at `endpoint` (its RPC address) written by it into this
    // process's TE memory, each at its dest_addr (batch_read_bucket_ranges):
    // one result per range, OBJECT_NOT_FOUND for a bucket it does not have
    // (or of another seal tag); the call's error for every range when it
    // failed. As a push: when its outcome is not known it is fenced. But an
    // owner that takes the call late (frozen with it in its socket: its
    // deadline runs from when it takes it) writes into the ranges' memory
    // after the reader gave up on it, unless its fence said first that it
    // is done with the call or never runs it: `unsettled` is set when it
    // did not, and that memory is not to be used again before it does
    // (QuarantineUntilSettled). `priority`: the owner's disk reads'
    // (local_engine::Priority). From an IO thread.
    struct RangeReads {
        std::vector<ErrorCode> results;  // one per range
        // The call's operation, when its owner may still write for it.
        std::optional<lm::Uuid> unsettled;
    };
    async_simple::coro::Lazy<RangeReads> ReadBucketRanges(
        std::string endpoint, std::vector<lm::BucketRange> ranges,
        uint8_t priority);

    // Erasure coding's decode reads (erasure-coding.md 5, 15.4), readied by
    // EcAgent the first time EC is on: `own_endpoint` is this host's real
    // client (DiskTier::Options::endpoint), whose stripe members are read
    // through the local engine; the decode staging (R8), `staging_bytes`,
    // is mapped and registered with TE, and kept until the data path goes.
    // On a blocking worker (TE registration); once done, a no-op. False: it
    // could not be (EC stays off).
    bool PrepareEcReads(const std::string& own_endpoint, size_t staging_bytes);
    // EC on (EcAgent::active; only once prepared): the first query of a get is
    // BatchGetReplicaListEc, and a value whose host failed is decoded. Off,
    // as before: BatchGetReplicaList, nothing decoded. Any thread.
    void SetEcReads(bool on);
    bool ec_reads() const { return ec_reads_.load(std::memory_order_acquire); }
    // The decode staging, for metrics; zeros before it is prepared.
    struct EcStaging {
        size_t bytes = 0, free_bytes = 0, waiters = 0;
    };
    EcStaging GetEcStaging() const;

    struct Stats {
        uint64_t puts = 0, put_failures = 0;
        uint64_t gets = 0, get_failures = 0, get_misses = 0;
        uint64_t local_copy_bytes = 0;
        uint64_t transfer_bytes = 0;
        // Read from this host's disk, and the keys only on other hosts'
        // disks (step 4 reads them).
        uint64_t disk_reads = 0, disk_read_bytes = 0, disk_read_failures = 0;
        // Of the bytes read from this disk, those read into the read
        // staging (or a buffer of their own) and copied out on a read
        // worker: the caller's part could not take the read in place.
        uint64_t disk_staged_bytes = 0;
        // Batches read from other hosts' disks, and how: pushed, pulled
        // (also after a push that failed), fenced (a push whose outcome
        // was not known).
        uint64_t remote_disk_reads = 0, remote_disk_bytes = 0,
                 remote_disk_failures = 0;
        uint64_t remote_pushes = 0, remote_pulls = 0, remote_fences = 0;
        // Calls to other hosts' real clients sent once more on a new
        // connection: the one they went on was closed by the other end (it
        // restarted), and for a push its fence said it never ran.
        uint64_t remote_resends = 0;
        // Leases on other hosts (peer_down_for): of their disks, by their
        // real clients, and of their memory, by TE. Down now; the times
        // one went down, and came back; requests refused, and their keys
        // (a disk: calls to its real client, the keys of a get there;
        // memory: gets and puts with keys there, those keys); probes of one
        // (an empty call; a TCP connection to its TE) and those answered.
        uint64_t peers_down = 0, peer_calls_refused = 0, peer_keys_refused = 0,
                 peers_found_unreachable = 0, peers_back = 0,
                 peers_forgotten = 0;
        uint64_t peer_probes = 0, peer_probes_answered = 0;
        uint64_t memory_reads_refused = 0, memory_read_keys_refused = 0,
                 memory_writes_refused = 0, memory_write_keys_refused = 0;
        uint64_t memory_peers_down = 0, memory_peers_found_unreachable = 0,
                 memory_peers_back = 0, memory_peers_forgotten = 0;
        uint64_t memory_probes = 0, memory_probes_answered = 0;
        // Keys only in replicas this client does not read (NoF, DFS).
        uint64_t ssd_only_misses = 0;
        // Batches split over more than one master; keys failed as their
        // master had no leader, or could not be connected to.
        uint64_t split_batches = 0, keys_without_master = 0;
        // A scaling's transition (master-router.md 3.2): keys not at their
        // vnode's new cluster asked at the one they were on; found there;
        // not answered there (unreachable, failed: misses). All ops, and by
        // PreviousOp.
        uint64_t previous_lookups = 0, previous_hits = 0, previous_failures = 0;
        struct Previous {
            uint64_t lookups = 0, hits = 0, failures = 0;
        };
        std::array<Previous, kPreviousOps> previous_by_op{};
        // Of the keys gets read (found and read), those found at the
        // cluster their vnode was on: as mooncake_client_get_keys_total
        // counts hits, so its hits less these were found at the new one.
        uint64_t get_keys_from_previous = 0;
        // Cross-host replicas (mooncake-2.0/cross-host-replica.md): reads
        // that took another replica than the one they would have, its owner
        // lost by the master or found unreachable (4.2); keys of other hosts'
        // disks read from another replica after a failure, after a pull not
        // answered in time, and those read from it (4.4); puts written to
        // some of their replicas only, committed so (4.3).
        uint64_t replicas_reselected = 0;
        uint64_t backup_reads_on_failure = 0, backup_reads_on_slow = 0,
                 backup_reads_won = 0;
        uint64_t partial_puts = 0;
        // Erasure coding (erasure-coding.md 5): masters found without
        // BatchGetReplicaListEc (asked BatchGetReplicaList instead); decode
        // reads (rounds of a get, beside or after its first reads) and their
        // keys, decoded or not (misses); of those keys, decoded without a first
        // read (their host known down); keys of stripes read from another
        // host's replica instead (4.2); waves (a decode's keys in turn, the
        // staging too small for all at once); the bytes of the ranges read.
        uint64_t ec_list_unsupported = 0;
        uint64_t ec_decode_reads = 0, ec_decode_keys = 0, ec_decode_ok = 0,
                 ec_decode_failed = 0, ec_decode_direct = 0,
                 ec_decode_reselected = 0, ec_decode_waves = 0,
                 ec_decode_bytes = 0;
        // Pushes with deadlines on their owners' clocks
        // (mooncake-2.0/push-deadline.md): owners by the state of their
        // clocks; owner groups (one per owner per get) pulled instead, as
        // its clock was not known yet, not known well enough (this host's
        // stepped too), its estimate stale, or the owner refused for its
        // clock stepped; pushes given up on, unanswered past
        // lm::kPushReleaseAfter (every version).
        PeerClocks::Counts clocks;
        uint64_t push_fallback_unknown = 0, push_fallback_unstable = 0,
                 push_fallback_stale = 0, push_fallback_owner_stepped = 0;
        uint64_t push_gave_up = 0;
        // Low-priority local disk reads rejected because read_staging_ had no
        // headroom above its P0 reserve.
        uint64_t low_priority_staging_rejects = 0;
        // Read coalescing (mooncake-2.0/read-coalescing.md 3.4, 3.5):
        // observe-mode overlap counts, on-mode coalesced/fallback counts,
        // skipped SSD reads (EC, Backup Read, fallback), and live in-flight
        // entries.
        ObservedReads observed_local_disk, observed_remote_disk;
        uint64_t coalesced_local_disk_keys = 0, coalesced_local_disk_bytes = 0;
        uint64_t coalesced_remote_disk_keys = 0,
                 coalesced_remote_disk_bytes = 0;
        uint64_t coalesce_fallbacks = 0;
        uint64_t coalesce_skipped_ec = 0, coalesce_skipped_backup_read = 0,
                 coalesce_skipped_fallback = 0;
        size_t observed_values_in_flight = 0, observed_batches_in_flight = 0;
        size_t coalesce_flights_in_flight = 0, coalesce_waiters_in_flight = 0;
    };
    Stats GetStats() const;

   private:
    struct Channel;
    struct Transfers;
    struct RemoteRead;
    struct Split;
    struct Hedge;
    struct BatchFlights;
    // Internal Get implementation shared by Get() and uncoalesced waiter
    // fallback rereads (`allow_coalesce=false, count_stats=false`).
    async_simple::coro::Lazy<Results<int64_t>> GetImpl(
        std::vector<std::string> keys, std::vector<std::vector<Part>> parts,
        bool single, bool allow_coalesce, bool count_stats,
        local_engine::Priority priority = local_engine::Priority::kP0,
        std::vector<GetSource>* out_sources = nullptr,
        std::vector<bool>* out_from_previous = nullptr);
    // Which master each of `keys` goes to: one table for the batch; Sort
    // on one of `workers` (the caller's: read or write) for a batch over
    // kSortInline keys.
    async_simple::coro::Lazy<Split> SplitByMaster(
        const std::vector<std::string>& keys, WorkerPool* workers);
    // This IO thread's connection to `cluster_id`'s master, or null (no
    // leader now; it could not be connected to a moment ago).
    async_simple::coro::Lazy<lm::MasterClient*> MasterFor(
        Channel* channel, const std::string& cluster_id);
    // `call(master, keys)` for each master with keys of the batch (of n)
    // in it, at once; their answers in batch order. `keys`: the indices of
    // the master's keys, null for all n (one master: the call as without
    // a split). `only`: the keys called for, by index; null: all n; the
    // answers then in its order.
    template <typename T, typename Call>
    async_simple::coro::Lazy<Results<T>> ByMaster(
        Channel* channel, const Split& split, size_t n,
        const std::vector<size_t>* only, Call call);
    // The keys `missed` at their cluster whose vnode is moving
    // (Split::previous) asked once more at the cluster they were on, as
    // `call` asks; found there, their answers replace the misses (and
    // `found_there`, if given, marks them). One that cannot answer leaves
    // them misses. Counted under `op`.
    template <typename T, typename Missed, typename Call>
    async_simple::coro::Lazy<void> AskPrevious(
        Channel* channel, const Split& split, Results<T>& results,
        Missed missed, Call call, PreviousOp op,
        std::vector<bool>* found_there = nullptr);
    template <typename T, typename Call>
    async_simple::coro::Lazy<void> AtMaster(Channel* channel,
                                            const std::string& cluster_id,
                                            const std::vector<size_t>* keys,
                                            const std::vector<size_t>* slots,
                                            Call* call, Results<T>* out);
    async_simple::coro::Lazy<tl::expected<int64_t, ErrorCode>> RemoveAllAt(
        Channel* channel, std::string cluster_id, bool force);
    // The master connection of the IO thread running the caller.
    async_simple::coro::Lazy<Channel*> ChannelHere();
    // The replica a get reads, or null, as 1.x's SelectBestReplica: a
    // memory one (this host's first), else one on this host's disk, else
    // another host's; passing over those best left alone (Unreadable)
    // while another will do, as 1.x's SelectAvoiding.
    const lm::ReplicaDescriptor* Choose(const lm::GetReplicaListResponse& list,
                                        const LocalSegment* local);
    // As Choose, among the replicas `usable` takes only (no fallback).
    template <typename Usable>
    const lm::ReplicaDescriptor* ChooseIf(
        const lm::GetReplicaListResponse& list, const LocalSegment* local,
        Usable usable) const;
    // The master lost its owner's heartbeat, or its owner's lease holds:
    // the memory at its TE address (another host's), the disk by its real
    // client (another host's).
    bool Unreadable(const lm::GetReplicaListResponse& list, size_t i,
                    const LocalSegment* local);
    // Where else a get reading another host's disk with a pull may ask
    // (remote_push off, 4.4.1): another host's LOCAL_DISK replica neither
    // Unreadable nor at `owner`. Empty: none.
    std::string BackupOwner(const lm::GetReplicaListResponse& list,
                            const std::string& owner,
                            const LocalSegment* local);
    async_simple::coro::Lazy<tl::expected<uint64_t, ErrorCode>> OpenSegment(
        const std::string& endpoint);
    // Runs the copies on workers (of a put on write workers, of a get on read
    // workers), the TE requests and the disk reads, concurrently.
    async_simple::coro::Lazy<void> Run(Transfers& t);
    bool OnThisDisk(const lm::ReplicaDescriptor& r) const;
    // A call to another real client (its RPC address `endpoint`) on this
    // thread's connection to it.
    struct PeerCall {
        std::chrono::milliseconds timeout;
        // Long calls (a push, a pull): watched while unanswered (Watch).
        bool watch = false;
        // Set when the request went out: one that did not reached nobody.
        bool* sent = nullptr;
        // Sent once more on a new connection when it failed on one made
        // before it, closed by the peer (a restart: one per IO thread).
        // Only for calls that do no harm twice: not a push, which may
        // have started (ReadRemoteDisk fences it, then sends it again).
        bool resend = true;
        // Set to the connection it was answered on (Channel::Peer).
        uint64_t* connection = nullptr;
    };
    template <auto func, typename R, typename... Args>
    async_simple::coro::Lazy<tl::expected<R, ErrorCode>> CallPeer(
        Channel* channel, const std::string& endpoint, PeerCall call,
        Args... args);
    // Every kProbeAfter while a long call is unanswered: asks the peer,
    // on the same connection, something it answers at once. No answer:
    // it is unreachable (gone, cut off); the connection is closed, which
    // ends the call, and calls to it fail at once for a while
    // (real-client.md 9.8). Not serving reads now (its real client
    // stopping) is an answer: it may still be writing for the call.
    async_simple::coro::Lazy<void> Watch(
        Channel* channel, std::string endpoint,
        std::shared_ptr<coro_rpc::coro_rpc_client> rpc,
        std::shared_ptr<std::atomic<bool>> answered);
    // True if answered; marks it back or unreachable. The first call
    // after a lease ran out with no prober (kProbeFirst).
    async_simple::coro::Lazy<bool> Probe(Channel* channel,
                                         std::string endpoint);
    // An empty call on a connection of its own: no buffer held on either
    // side. True if answered.
    async_simple::coro::Lazy<bool> Ask(Channel* channel,
                                       const std::string& endpoint);
    void PeerAnswered(const std::string& endpoint);
    void PeerUnreachable(const std::string& endpoint, std::string_view why);
    // Every peer_probe_every while its lease holds.
    async_simple::coro::Lazy<void> Reprobe(Channel* channel,
                                           std::string endpoint);
    // The memory at a TE address: found unreachable by a read, answered
    // by one.
    void MemoryUnreachable(const std::string& te_endpoint,
                           std::string_view why);
    void MemoryAnswered(const std::string& te_endpoint, std::string_view how);
    // Every peer_probe_every, once TE's own pause after the last failed
    // read (MC_CONN_PAUSE_TTL_MS) is over (else the first read would fail
    // in TE at once and put it down again): a TCP connection to its TE's
    // handshake port; back once one is made.
    async_simple::coro::Lazy<void> ReprobeMemory(Channel* channel,
                                                 std::string te_endpoint);
    // The reads of other hosts' memory in a get (Transfers::memory_peers): at
    // kMemoryStallAfter, a host none of whose reads ended well while some
    // are on is checked (CheckStalled); once all ended, one with a read
    // that succeeded is up, one with all failed down.
    void NoteStalledPeers(const Transfers& t,
                          const std::atomic<uint8_t>* ended);
    void NoteMemoryPeers(const Transfers& t, const TransferResult& result);
    // A host whose reads stalled: down if its TE port takes no connection
    // either and no read of it succeeded since `since`. Not on the stall
    // alone: a TE worker refreshing a host gone holds up its transfers to
    // the others too (#40).
    async_simple::coro::Lazy<void> CheckStalled(
        Channel* channel, std::string te_endpoint,
        std::chrono::steady_clock::time_point since);
    // Starts `probe` on the first IO thread, watched by Stop; false if
    // stopping.
    bool StartProber(async_simple::coro::Lazy<void> probe);
    // Raw offload capabilities of `endpoint`, cached per connection. If
    // `fetched` is non-null, sets it to true when queried over RPC (cache miss).
    async_simple::coro::Lazy<uint64_t> PeerCapabilities(
        Channel* channel, const std::string& endpoint,
        bool* fetched = nullptr);
    // The owner's offload capabilities if it pushes within a deadline,
    // else 0 (pulled from). Asked once per connection to it: a new one
    // (the owner restarted, maybe another version; a call failed) asks
    // again. Not kept when not answered (an owner not serving yet).
    async_simple::coro::Lazy<uint64_t> PushCapabilities(
        Channel* channel, const std::string& endpoint);
    // A read of `endpoint`, whose owner takes deadlines on its clock: its
    // clock's state, the sampler started or woken for a new one.
    PeerClocks::State UseClock(const std::string& endpoint);
    // The owners' clocks sampled (peer_clock) while there is any, on the
    // first IO thread (StartProber); over once none is left, or stopping.
    async_simple::coro::Lazy<void> SampleClocks(Channel* channel);
    // `samples` samples of `endpoint`'s clock, on a connection of their own.
    async_simple::coro::Lazy<void> SampleClock(Channel* channel,
                                               std::string endpoint,
                                               size_t samples);
    async_simple::coro::Lazy<void> ReadRemoteDisk(Channel* channel,
                                                  RemoteRead& group,
                                                  Transfers& t);
    // Observing coalescing (read-coalescing.md 3.4): t's SSD reads into
    // flight, this host's disk's as one batch and each owner's group as
    // one, until they ended (Run, read in Get). Direct EC decode keys skip
    // plan() and never enter t.
    void ObserveReads(Transfers& t);
    // t's reads of SSD, this host's and others'.
    static uint64_t SsdReads(const Transfers& t);
    // A group pulled, in chunks of the owner's push groups' size at once
    // (PullChunk: keys [begin, end) of it); its first error.
    async_simple::coro::Lazy<ErrorCode> PullRemoteDisk(
        Channel* channel, RemoteRead& group, local_engine::Priority priority);
    async_simple::coro::Lazy<ErrorCode> PullChunk(
        Channel* channel, RemoteRead& group, size_t begin, size_t end,
        local_engine::Priority priority);
    // A pull's phases: the owner reads the values into its staging buffer
    // (answered with where); they are read from there into `parts` (`which`
    // of the keys asked, by index); its buffer is released.
    async_simple::coro::Lazy<
        tl::expected<lm::BatchGetOffloadObjectResponse, ErrorCode>>
    PullAsk(Channel* channel, const std::string& endpoint,
            std::vector<std::string> storage_keys, std::vector<int64_t> sizes,
            local_engine::Priority priority);
    async_simple::coro::Lazy<ErrorCode> PullMove(
        const std::string& endpoint, const lm::BatchGetOffloadObjectResponse& r,
        std::chrono::steady_clock::time_point asked,
        const std::vector<int64_t>& sizes,
        const std::vector<std::vector<Part>>& parts,
        const std::vector<size_t>& which);
    async_simple::coro::Lazy<void> PullRelease(Channel* channel,
                                               const std::string& endpoint,
                                               uint64_t batch_id);
    // A group pulled with Backup Read (remote_push off, 4.4.1): the owner
    // asked first; its keys asked of their backups when it fails or has not
    // answered within backup_read_threshold; each key read from the first
    // to answer, else the other. Returns once each key is read or cannot
    // be; an owner answering after that only has its buffer released.
    async_simple::coro::Lazy<void> HedgedPull(Channel* channel, RemoteRead& g,
                                              Transfers& t);
    // One first phase of a HedgedPull, at `owner` for `which` of its keys,
    // then their second phase for those not read yet; on the channel's
    // executor, held by its watches (Stop waits for it).
    void StartHedgeAsk(Channel* channel, std::shared_ptr<Hedge> h,
                       std::string owner, std::vector<size_t> which,
                       bool primary);
    async_simple::coro::Lazy<void> HedgeAsk(Channel* channel,
                                            std::shared_ptr<Hedge> h,
                                            std::string owner,
                                            std::vector<size_t> which,
                                            bool primary);
    // The keys of `h` not read yet sent to their backups, once.
    void SendBackups(Channel* channel, const std::shared_ptr<Hedge>& h,
                     bool slow);
    // The quarantine's fences, a round every kSettleEvery while there is
    // any, on the first IO thread (StartProber); over once there is none,
    // or stopping.
    async_simple::coro::Lazy<void> Settle(Channel* channel);
    // Fences of operations `ids` at `endpoint`, on a connection of their
    // own (no lease of the peer's touched); nullopt for those not answered.
    async_simple::coro::Lazy<
        std::vector<std::optional<lm::QueryRemoteRestoreResponse>>>
    AskFences(Channel* channel, const std::string& endpoint,
              const std::vector<lm::Uuid>& ids);
    // The outcome of operation `id` at `endpoint` (sent, not answered),
    // asked until it is known (the owner's answer, not RUNNING) or
    // `release_at` (nullopt), when an owner that took it in time writes
    // nothing for it any more; as a push's (ReadRemoteDisk).
    async_simple::coro::Lazy<std::optional<lm::QueryRemoteRestoreResponse>>
    FenceOperation(Channel* channel, const std::string& endpoint, lm::Uuid id,
                   std::chrono::steady_clock::time_point release_at);

    // ---- erasure coding's reads (data_path_ec.cpp, real_client/
    // data_path_ec.h).
    struct EcGet;
    struct EcProtected;
    struct DecodeJob;
    struct DecodeHold;
    // The first query of a get with EC on: BatchGetReplicaListEc of `asked`
    // (the batch's keys at `at`, or all), their locations and stripes kept in
    // `ec`. A master without it is asked BatchGetReplicaList, and its leader
    // not asked it again (until it may be another: LeaderChanged,
    // MastersMayHaveGone).
    async_simple::coro::Lazy<Results<lm::GetReplicaListResponse>>
    ListWithStripes(lm::MasterClient& master, std::vector<std::string> asked,
                    const std::vector<size_t>* at, EcGet& ec);
    bool EcListMissing(const std::string& master);
    void NoteEcListMissing(const std::string& master);
    // A key's LOCAL_DISK replica in a stripe, as D0 has it; none when no
    // replica is, or the view does not hold together.
    std::optional<EcProtected> ProtectedOf(
        const lm::GetReplicaListResponse& list, const EcGet& ec,
        size_t i) const;
    // Key i's replica to read first (Choose), and whether it is decoded at
    // once instead (5.2): its protected replica's host known down, and the
    // replica chosen on that host or unreadable. `capacity`: its parts'.
    const lm::ReplicaDescriptor* ChooseEc(
        size_t i, const lm::GetReplicaListResponse& list,
        const LocalSegment* local, uint64_t capacity, EcGet& ec);
    // The host of `list`'s replica `replica` (another host's disk) found
    // down: its owner lost by the master or its real client's lease holds,
    // or the memory there of the key is down.
    bool HostKnownDown(const lm::GetReplicaListResponse& list, size_t replica,
                       const LocalSegment* local);
    // The ranges that decode key `key`'s value of `p` into `parts` (D3).
    DecodeJob PlanDecode(size_t key, const EcProtected& p,
                         const std::vector<Part>& parts) const;
    // Decodes `jobs` (D3-D5), each job's result set: the ranges of those
    // the decode staging holds at once read into it (other hosts' over
    // batch_read_bucket_ranges, at kP0, a call per host; this host's from
    // the local engine), then XORed into their parts on read workers once
    // all of a job's are; the next ones then. The ranges of a call whose
    // owner may still write into them (RangeReads::unsettled) fail their
    // jobs, and their part of the staging is quarantined (a job that does
    // not fit in what that leaves is a miss). On an IO thread; not under a
    // collectAll (Beside, data_path.cpp): it awaits one each wave.
    async_simple::coro::Lazy<void> Decode(std::vector<DecodeJob>& jobs);
    async_simple::coro::Lazy<void> DecodeWave(std::vector<DecodeJob>& jobs,
                                              size_t begin, size_t end,
                                              char* staging,
                                              std::vector<DecodeHold>& holds);
    async_simple::coro::Lazy<void> ReadDecodeRanges(
        std::string endpoint, std::vector<std::pair<size_t, size_t>> which,
        std::vector<DecodeJob>& jobs, std::vector<DecodeHold>& holds);
    async_simple::coro::Lazy<void> ReadLocalDecodeRanges(
        uint64_t bucket_id, uint32_t seal_tag,
        std::vector<std::pair<size_t, size_t>> which,
        std::vector<DecodeJob>& jobs);

    Options options_;
    std::unique_ptr<ClientMetrics> own_metrics_;  // without options_.metrics
    ClientMetrics* metrics_;
    IoThreads* io_;
    WorkerPool* write_workers_;
    WorkerPool* read_workers_;
    WorkerPool* coalesce_copy_workers_;
    TransferPoller* poller_;
    TransferEngine* engine_;
    const master_router::MasterRouter* router_;
    const lm::Uuid client_id_;
    MemorySegmentHost* memory_;  // may be null
    local_engine::LocalEngine* disk_;
    StagingPool* read_staging_;  // may be null
    // With Options::read_coalesce == kObserve, else null.
    std::unique_ptr<ReadObserver> observer_;
    // With Options::read_coalesce == kOn, else null.
    std::unique_ptr<BatchFlights> flights_;
    std::string te_endpoint_;  // where peers push to
    const lm::Uuid incarnation_;  // said with pushes, with Options::registered
    // ReadBucketRanges' operation ids: {incarnation_.first, this}.
    std::atomic<uint64_t> next_range_read_{1};
    // The quarantine (QuarantineUntilSettled), by owner and operation: each
    // fenced again at `next`, then `wait` after, doubling.
    struct Quarantined {
        StagingPool* pool = nullptr;
        std::vector<Part> parts;
        uint64_t bytes = 0;
        std::chrono::steady_clock::time_point since, next;
        std::chrono::milliseconds wait{0};
    };
    mutable std::mutex quarantine_mutex_;
    std::map<std::pair<std::string, lm::Uuid>, Quarantined> quarantine_;
    uint64_t quarantined_bytes_ = 0;  // under quarantine_mutex_
    bool settling_ = false;           // Settle runs; under it too
    uint64_t quarantines_ = 0, quarantine_releases_ = 0;  // under it too
    std::vector<std::unique_ptr<Channel>> channels_;
    PeerLeases disk_leases_;    // by RPC address
    PeerLeases memory_leases_;  // by TE address
    PushClock system_clock_;    // without Options::clock
    const PushClock* clock_;
    PeerClocks clocks_;
    std::atomic<bool> stopped_{false};
    std::atomic<uint64_t> masters_gone_{0};  // MastersMayHaveGone

    std::mutex segments_mutex_;
    std::map<std::string, uint64_t> segments_;  // endpoint → TE handle

    // Erasure coding's reads: on (SetEcReads); this host's real client; the
    // decode staging, owned here and published by ec_pool_ (TE memory, its
    // registration ended with the data path).
    std::atomic<bool> ec_reads_{false};
    std::mutex ec_mutex_;  // PrepareEcReads, ec_list_missing_
    std::string ec_self_;
    std::unique_ptr<StagingPool> ec_staging_;
    std::atomic<StagingPool*> ec_pool_{nullptr};
    // Masters (leaders' addresses) without BatchGetReplicaListEc.
    std::set<std::string> ec_list_missing_;
    std::atomic<bool> any_ec_list_missing_{false};

    struct Counters {
        std::atomic<uint64_t> puts{0}, put_failures{0};
        std::atomic<uint64_t> gets{0}, get_failures{0}, get_misses{0};
        std::atomic<uint64_t> local_copy_bytes{0}, transfer_bytes{0};
        std::atomic<uint64_t> disk_reads{0}, disk_read_bytes{0},
            disk_read_failures{0}, disk_staged_bytes{0};
        std::atomic<uint64_t> remote_disk_reads{0}, remote_disk_bytes{0},
            remote_disk_failures{0}, remote_pushes{0}, remote_pulls{0},
            remote_fences{0}, remote_resends{0};
        std::atomic<uint64_t> peer_probes{0}, peer_probes_answered{0};
        std::atomic<uint64_t> memory_probes{0}, memory_probes_answered{0};
        std::atomic<uint64_t> peer_keys_refused{0}, memory_reads_refused{0},
            memory_read_keys_refused{0}, memory_writes_refused{0},
            memory_write_keys_refused{0};
        std::atomic<uint64_t> ssd_only_misses{0};
        std::atomic<uint64_t> split_batches{0}, keys_without_master{0};
        struct Previous {
            std::atomic<uint64_t> lookups{0}, hits{0}, failures{0};
        };
        std::array<Previous, kPreviousOps> previous;
        std::atomic<uint64_t> get_keys_from_previous{0};
        std::atomic<uint64_t> replicas_reselected{0};
        std::atomic<uint64_t> backup_reads_on_failure{0},
            backup_reads_on_slow{0}, backup_reads_won{0};
        std::atomic<uint64_t> partial_puts{0};
        std::atomic<uint64_t> ec_list_unsupported{0}, ec_decode_reads{0},
            ec_decode_keys{0}, ec_decode_ok{0}, ec_decode_failed{0},
            ec_decode_direct{0}, ec_decode_reselected{0}, ec_decode_waves{0},
            ec_decode_bytes{0};
        std::atomic<uint64_t> push_fallback_unknown{0},
            push_fallback_unstable{0}, push_fallback_stale{0},
            push_fallback_owner_stepped{0}, push_gave_up{0};
        std::atomic<uint64_t> low_priority_staging_rejects{0};
    } counters_;
};

}  // namespace mooncake::v2::real_client
