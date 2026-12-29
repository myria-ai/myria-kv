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

// Local engine: a pluggable local KV store used by the 2.0 mooncake client.
//
// It persists values by key, owns its space allocation, index and eviction,
// and asks its caller before it evicts anything. It has no network and does
// not talk to the master; the real client's adapter does both. See
// docs/source/design/store/mooncake-2.0/local-engine.md.
//
// Asynchronous, on threads the engine starts itself:
//  - Submit* calls return at once, from any thread, without running any
//    callback.
//  - The engine's IO thread does the work and runs every callback. Callbacks
//    must not block; they may submit more requests. A caller with heavy work
//    to do on completion hands it to a thread of its own.
//  - OnEvicting runs on one of the engine's threads and must return without
//    waiting.
//  - Nothing on the IO thread blocks: no synchronous I/O, RPC, sleep, or lock
//    held for long. A step that has to wait (disk I/O, room, the eviction
//    notice) is suspended and resumed when what it waits for arrives.
//  - "bucket" also has short-task worker threads and a reclaim thread; see
//    local-engine.md, section 3.3. Their number is fixed.
#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "mooncake_v2/common/error_code.h"

namespace mooncake::v2::local_engine {

// A contiguous byte range owned by the caller.
struct Slice {
    void* ptr = nullptr;
    size_t size = 0;
};

// How long a value is kept from eviction after it is written. This is a
// protection period, not an expiry: a value is never dropped because its ttl
// passed.
//   kTtlAuto (0): the engine's eviction policy decides.
//   a finite ttl: not evicted within ttl of its write, unless a write needs
//     room and nothing else is left to evict; then the ones whose protection
//     ends first go first. Eviction by watermark never takes them.
//   kTtlForever: never evicted, only deleted. Bounded by
//     Options::forever_bytes_limit. Meant for small internal records such as
//     the instance id.
using Ttl = std::chrono::milliseconds;
inline constexpr Ttl kTtlAuto{0};
inline constexpr Ttl kTtlForever = Ttl::max();

// Priority of a request's disk I/O (local-engine.md 3.4). Engines with a
// disk queue its I/O per priority, and when the disk is busy share it among
// the priorities by Options::priority_weights; one alone gets all of it. The
// caller decides what each is for; the real client uses
//   kP0: reads someone waits for (a dummy client's get, a remote read);
//   kP1: offload, writes that keep the master's memory replica pinned;
//   kP2: promotion and warm-up hints, and other background work.
enum class Priority : uint8_t { kP0 = 0, kP1 = 1, kP2 = 2 };
inline constexpr size_t kPriorities = 3;

// Longest meta an engine must accept.
inline constexpr size_t kMaxMetaBytes = 64;

struct PutItem {
    std::string key;
    // The value is the concatenation of these slices, in order. They must
    // stay valid until the put's callback runs. Engines that write with
    // O_DIRECT write a value in one slice at an address aligned to
    // Stats::zero_copy_alignment straight from it, and copy any other on a
    // worker. A value written straight may be followed on the medium by up
    // to zero_copy_alignment - 1 bytes of whatever memory follows it, all in
    // the page that holds its last byte; they are never read back.
    std::vector<Slice> value;
    // Opaque to the engine, stored and returned as is (for example the
    // vnode tag). At most kMaxMetaBytes.
    std::string meta;
    Ttl ttl = kTtlAuto;
};

struct GetItem {
    std::string key;
    // At least as large as the value; stays valid until the item's callback
    // runs, which says where in it the value is. Its other bytes, and all of
    // them unless the result is OK, are unspecified. Engines that read with
    // O_DIRECT:
    //  - dest aligned to Stats::zero_copy_alignment and at least
    //    ReadCapacity(value size) long: the blocks around the value are read
    //    straight into it, and the value is at an offset. No copy.
    //  - dest aligned but shorter: the value is read to its start, all but
    //    its last partial block straight, that one through a copy.
    //  - dest not aligned: the value is read elsewhere and copied to its
    //    start, on a worker.
    Slice dest;
};

// Where an engine that keeps values in buckets ("bucket") put a value: the
// bucket, and the offset of the value's first byte in the bucket's file.
// bucket_id 0 is none: ids start at 1.
struct Location {
    uint64_t bucket_id = 0;
    uint64_t offset = 0;

    bool operator==(const Location&) const = default;
};

struct ObjectInfo {
    std::string key;
    std::string meta;
    uint64_t size = 0;
    Ttl ttl = kTtlAuto;
    // End of the protection period; max() for kTtlForever, the write time for
    // kTtlAuto.
    std::chrono::system_clock::time_point protected_until;
    // Last read of the value, or its write if it was not read since. min()
    // when unknown: recovered at Open and not read since.
    std::chrono::system_clock::time_point last_access =
        std::chrono::system_clock::time_point::min();
    // Its write, as the engine keeps it on its medium; min() if it does not
    // (an engine that never recovers values: last_access is always known).
    std::chrono::system_clock::time_point written =
        std::chrono::system_clock::time_point::min();
    // Read at least once since it was written (in this process).
    bool read_since_write = false;
    // Where its value is (Location): 0 and 0 for engines that do not place
    // values.
    uint64_t bucket_id = 0;
    uint64_t offset = 0;
};

// Durations, counted since Open: counts[k] of them under kBoundsUs[k]
// (and at least the bound before), the last count for the rest. Up to 5 s:
// a P1 write waits behind P0 reads for tens of ms, often more than 50 ms
// (the top bound before, which then showed as every write's p99).
struct DurationHistogram {
    static constexpr std::array<uint64_t, 16> kBoundsUs = {
        50,      100,       200,       500,      1'000,   2'000,
        5'000,   10'000,    20'000,    50'000,   100'000, 200'000,
        500'000, 1'000'000, 2'000'000, 5'000'000};
    std::array<uint64_t, kBoundsUs.size() + 1> counts{};
    uint64_t sum_ns = 0;
    uint64_t max_ns = 0;

    void Add(uint64_t ns) {
        size_t k = 0;
        while (k < kBoundsUs.size() && ns >= kBoundsUs[k] * 1000) ++k;
        ++counts[k];
        sum_ns += ns;
        if (ns > max_ns) max_ns = ns;
    }
    uint64_t count() const {
        uint64_t n = 0;
        for (uint64_t c : counts) n += c;
        return n;
    }
};

// What an engine reports. Fields an engine has no use for stay 0.
struct Stats {
    uint64_t capacity_bytes = 0;
    uint64_t used_bytes = 0;
    uint64_t object_count = 0;
    uint64_t forever_bytes = 0;
    // Bytes the engine holds on its medium, padding, metadata and values
    // already replaced included; 0 for engines without one.
    uint64_t disk_bytes = 0;

    // Now.
    // Puts accepted and not finished, those waiting for room included.
    uint64_t pending_puts = 0;
    // Files holding values ("bucket": bucket files), and how many of them
    // are open.
    uint64_t file_count = 0;
    uint64_t open_files = 0;
    // Free bytes on the file system the last time the engine looked; 0 when
    // unknown.
    uint64_t free_disk_bytes = 0;
    // A get destination or put value at an address aligned to this is read
    // or written without a copy (see PutItem, GetItem); 0 when the engine
    // never copies.
    uint64_t zero_copy_alignment = 0;
    // Index entries of values evicted from the medium, not yet removed:
    // they read as missing, and are removed a few at a time between
    // requests, or when met. Not the TTL: values do not expire.
    uint64_t unpurged_evicted_keys = 0;
    // Buckets of the key index ("bucket"), all its shards': sized at Open
    // from Options::expected_keys and the keys found, then grown a shard at
    // a time as keys come in; never fewer.
    uint64_t index_buckets = 0;

    // Since Open.
    // Values not written, or not read, because of an I/O error (a full disk
    // included).
    uint64_t write_errors = 0;
    uint64_t read_errors = 0;
    // Values found damaged when read (Options::verify_reads).
    uint64_t corrupt_values = 0;
    // Eviction notices answered OK, the values they evicted, and notices
    // answered with an error.
    uint64_t evictions = 0;
    uint64_t evicted_values = 0;
    uint64_t refused_evictions = 0;
    // "bucket", kLru: buckets of eviction notices the listener kept
    // (OnEvictingGroups: accessed where the engine did not see), and their
    // value bytes; eviction waves that stopped letting it keep any, having
    // it keep twice the bytes they set out to evict (and at least 1% of
    // capacity); evictions that looked for the wave's boundary and did not
    // reach it within the lookahead (1024 buckets), bounding what may be
    // kept by the furthest bucket seen instead (less tightly).
    uint64_t evict_kept_buckets = 0;
    uint64_t evict_kept_bytes = 0;
    // "bucket", kLru: values read from buckets the listener kept, since
    // Open; and of those, the first read of each value after each keep (a
    // keep marks the bucket's values unread). Without the keep the bucket
    // would have been evicted, so the first reads are the hits keeping
    // kept; not the misses it avoided, since keeping brings others to the
    // front sooner. Promotions' reads count too. Not persisted: after a
    // restart a bucket counts again only once kept again.
    uint64_t evict_kept_reads = 0;
    uint64_t evict_kept_first_reads = 0;
    uint64_t evict_unconditional_waves = 0;
    uint64_t evict_boundary_short = 0;
    // "bucket": at the latest eviction, seconds from the end of the minute
    // of the next bucket in eviction order (by its latest access for kLru,
    // its write for kFifo) to then: how long the order still holds what it
    // holds. -1 before an eviction found one.
    int64_t evict_front_age_s = -1;
    // "bucket", kLru: at the latest eviction, the idle time in seconds below
    // which the listener could keep a bucket (OnEvictingGroups' min_idle),
    // from the end of the minute of the wave's boundary: then front age
    // minus this is how much of the order the rest of the wave spans. Short
    // of the boundary (evict_boundary_short), from the furthest bucket seen,
    // 1024 past the notice's. 0 when none could be kept: a put waiting for
    // room, a wave that kept too much (evict_unconditional_waves), no bucket
    // past the notice's, or the boundary in the current minute. -1 before
    // the first.
    int64_t evict_min_idle_s = -1;
    // "bucket", kLru: snapshots of the buckets' latest accesses written to
    // its access file, and the writes that failed (the next one tries
    // again); at Open, the buckets whose latest access came from it.
    uint64_t access_file_writes = 0;
    uint64_t access_file_write_errors = 0;
    uint64_t access_file_recovered_buckets = 0;
    // Bytes copied through a staging buffer because a get destination or a
    // put value was not aligned to zero_copy_alignment.
    uint64_t unaligned_read_bytes = 0;
    uint64_t unaligned_write_bytes = 0;

    // The IO thread, which runs every request one round at a time: a
    // request waits behind the round in progress. How long its rounds that
    // did something took, and what that time went to: I/O completions and
    // their callbacks, requests and the workers' results, putting written
    // keys in the index, removing evicted keys, and submitting I/O (which
    // the kernel may start inline). Busy time over wall time is how loaded
    // it is.
    DurationHistogram io_rounds;
    uint64_t io_completions_ns = 0;
    uint64_t io_requests_ns = 0;
    uint64_t io_install_ns = 0;
    uint64_t io_purge_ns = 0;
    uint64_t io_submit_ns = 0;
    // From SubmitGet to the IO thread starting the get: time in its queue.
    DurationHistogram get_queue_wait;

    // The disk queue ("bucket", local-engine.md 3.4), per priority.
    struct PriorityStats {
        // Now: I/O waiting for its turn.
        uint64_t queued_ops = 0;
        uint64_t queued_bytes = 0;
        // Since Open: I/O started, and how long each waited for its turn.
        uint64_t started_ops = 0;
        uint64_t started_bytes = 0;
        DurationHistogram queue_wait;
    };
    std::array<PriorityStats, kPriorities> priorities{};
    // Now: I/O started and not finished. A bucket write is one, its body.
    uint64_t disk_reads_in_flight = 0;
    uint64_t disk_read_bytes_in_flight = 0;
    uint64_t disk_writes_in_flight = 0;
    uint64_t disk_write_bytes_in_flight = 0;
    // Since Open: from a read's start to its completion, the disk's own
    // time with the kernel's; queue_wait comes before it.
    DurationHistogram disk_read_service;
};

// Batch sizes the engine writes most efficiently. A hint, not a limit.
struct BatchHint {
    size_t preferred_keys = 0;
    size_t preferred_bytes = 0;
};

// Which values go first when the engine evicts. Engines that evict in
// blocks (such as "bucket") order the blocks: by their oldest write for kFifo,
// by their latest access for kLru.
enum class EvictionOrder : uint8_t { kFifo = 0, kLru = 1 };

struct Options {
    // Data directory, for engines that persist. Unused by "memory".
    std::string path;
    // Bytes of values the engine may hold.
    uint64_t capacity_bytes = 0;
    // Eviction starts above high and stops at low, as fractions of capacity.
    double high_watermark = 0.9;
    double low_watermark = 0.8;
    // Upper bound on the bytes of kTtlForever values.
    uint64_t forever_bytes_limit = 1 << 20;
    EvictionOrder eviction_order = EvictionOrder::kFifo;
    // Upper bound on Stats::disk_bytes, what the engine holds on its medium;
    // 0 for none. Independently of it, "bucket" keeps kMinFreeDiskBytes of
    // the file system free, evicting its own files when others fill it.
    // Eviction keeps disk bytes under it the way it keeps used bytes under
    // capacity, with the same watermarks. Set it to the real quota of the
    // directory minus headroom. Ignored by engines without a medium.
    uint64_t disk_bytes_limit = 0;
    // "bucket": read and write with O_DIRECT. Off only for test file
    // systems without O_DIRECT, such as tmpfs.
    bool direct_io = true;
    // Caller memory that get destinations mostly lie in, such as the memory
    // engine's segment. It must stay mapped until Close. "bucket" registers
    // it with io_uring at Open, so that reads into it skip pinning its pages
    // on every I/O, which otherwise is most of the engine's CPU (writes do
    // not use it: see bucket_local_engine.cpp). Registered memory is pinned and
    // counts against RLIMIT_MEMLOCK unless the process has CAP_IPC_LOCK; Open
    // fails if it cannot be registered. Memory outside it works as before.
    // Ignored by engines without O_DIRECT I/O.
    std::vector<Slice> fixed_buffers;
    // "bucket": check each value's crc when it is read, and report a damaged
    // one as OBJECT_NOT_FOUND. Off by default: a bucket's trailer is written
    // only after its values are on disk, so torn writes are caught at Open
    // without it; this catches media damage, at one pass of the CPU over
    // every value read.
    bool verify_reads = false;
    // "bucket": worker threads for short data work off the IO thread
    // (assembling buckets, verifying and copying values); 0 does that work
    // on the IO thread.
    size_t worker_threads = 4;
    // "bucket": a kernel thread submits the IO thread's I/O (io_uring
    // SQPOLL), polling for this many milliseconds before it sleeps; 0
    // submits on the IO thread. Takes the submission CPU, about 40% of the
    // IO thread under load, off it, at the cost of a core while requests
    // keep coming.
    unsigned sq_poll_idle_ms = 1;
    // Keys the engine is expected to hold when full, for example
    // capacity_bytes over the average value size; 0 if unknown. A hint:
    // the index ("bucket") is sized for it at Open, and grows beyond it a
    // shard (1/4096 of the keys) at a time, with every request waiting for
    // about a millisecond at 18 million keys.
    uint64_t expected_keys = 0;
    // "bucket": most bucket files kept open; the least recently read are
    // closed beyond it and opened again when read. 0: half of the soft
    // RLIMIT_NOFILE, as 1.x's file cache. Large enough, every file stays
    // open.
    size_t max_open_files = 0;
    // "bucket": the disk's share of each Priority while they all have I/O
    // waiting, by weight (local-engine.md 3.4). Each at least 1.
    std::array<uint32_t, kPriorities> priority_weights = {16, 4, 1};
    // "bucket": the disk queue's budget, the I/O in flight of every priority
    // and kind together, in cost: an I/O of n bytes costs n + 170 KiB
    // (local-engine.md 3.4). Enough to keep the disk busy, and small enough
    // that an I/O waiting for room waits little: what is in flight is not
    // reordered. An I/O over it starts alone once nothing is in flight. 32
    // MiB: no I/O size has fewer in flight than with the earlier 128 I/O and
    // 16 MiB; at most a little over a typical datacenter NVMe SSD's knee for
    // 410 KiB values.
    uint64_t disk_inflight_cost = uint64_t{32} << 20;
    // "bucket": most value bytes and keys in one bucket file; a put is
    // split into buckets by them. Eviction and kLru work on whole buckets,
    // so smaller ones evict in finer steps and a read keeps fewer values
    // with it, for more files. Only buckets written from now on follow
    // them: those on disk stay as they are, of whatever size, and are read
    // and evicted the same. Half of 1.x's (256 MiB, 500 keys) since
    // 2026-11-23.
    uint64_t bucket_max_bytes = 128 << 20;
    size_t bucket_max_keys = 250;
    // Clock for protection periods; system_clock::now when empty. Tests
    // replace it.
    std::function<std::chrono::system_clock::time_point()> clock;
    // "bucket": free bytes on the file system of `path`, nullopt when
    // unknown; statvfs when empty. Tests replace it.
    std::function<std::optional<uint64_t>()> free_disk_bytes;
};

// Answer to an eviction notice. May be called from any thread, once.
using EvictDone = std::function<void(ErrorCode)>;

// Asked before each batch the engine evicts, while the keys are still
// readable. The caller tells the master here, so that the master stops
// routing reads to them first, and then calls `done`: OK lets the eviction go
// ahead; any other code keeps the keys, and the engine tries again later.
// OnEvicting runs on an engine thread and must return without waiting; reads
// and writes go on while the answer is pending.
//
// OK whenever the master will not route reads to these copies: it took the
// notice, or it does not have the key (it lost its metadata, the key was
// deleted, the copy was already dropped), or the key's vnode is no longer
// its own. An error only when that is not known: the master could not be
// reached, or did not answer in time. Answering an error to "not found"
// keeps keys no one can find, and has the engine ask again and again, as
// 1.x did after its master lost its metadata.
//
// After an error the engine starts no eviction for a while ("bucket": 100
// ms, doubling up to 5 s while errors go on), and puts that need room fail
// meanwhile: offload stops while the master is unreachable, and resumes by
// itself once it answers.
// A group of an eviction notice its listener kept (OnEvictingGroups): the
// group's index, and how long ago its most recent access was, as the
// listener knows it.
struct KeptGroup {
    uint32_t group = 0;
    std::chrono::milliseconds idle{0};
};
// Answer to a notice in groups: as EvictDone, and with OK the groups kept,
// none of whose items may be evicted.
using EvictGroupsDone =
    std::function<void(ErrorCode, std::vector<KeptGroup> kept)>;

class EvictionListener {
   public:
    virtual ~EvictionListener() = default;
    virtual void OnEvicting(std::vector<ObjectInfo> items, EvictDone done) = 0;
    // As OnEvicting, of items in groups of `group_sizes` each, in order: an
    // engine's units of eviction ("bucket": one bucket each), evicted whole
    // or kept whole. A listener that knows of accesses the engine did not
    // see (the master: memory hits) may keep a group one of whose items it
    // saw accessed less than `min_idle` ago (0: none may be kept), and says
    // how long ago. The default keeps none.
    virtual void OnEvictingGroups(std::vector<ObjectInfo> items,
                                  std::vector<uint32_t> group_sizes,
                                  std::chrono::milliseconds min_idle,
                                  EvictGroupsDone done) {
        (void)group_sizes;
        (void)min_idle;
        OnEvicting(
            std::move(items),
            [done = std::move(done)](ErrorCode result) { done(result, {}); });
    }
};

// A bucket of an engine that keeps values in buckets ("bucket"): a file
// written whole, then only read, never changed, and removed whole.
struct BucketInfo {
    uint64_t bucket_id = 0;
    // Its file from offset 0: the body, up to body_len, its values at their
    // Locations' offsets, each padded to the medium's alignment (with bytes
    // that are not all zeros); then the meta region, a record per value
    // written into it, meta_len bytes. What SubmitReadBucketRange reads.
    uint64_t body_len = 0;
    uint64_t meta_len = 0;
    // Tells it from another bucket of its id, after a restart (Open gives
    // out ids after the largest it finds, so the id of a bucket removed
    // before may come again): the crc of its trailer, which covers its meta
    // region's.
    uint32_t seal_tag = 0;
    // Its write: the latest write time of its values.
    std::chrono::system_clock::time_point seal_time;

    bool operator==(const BucketInfo&) const = default;
};

// Told of the buckets an engine writes and removes ("bucket"; engines
// without buckets never call it). On the engine's IO thread, or on the
// thread calling Close while it runs; returns without waiting, as a
// callback does: a caller with work to do posts it to a queue of its own.
// A bucket is sealed once and gone once, unless the engine is closed in
// between: its file then stays for the next Open, which tells nothing of
// what it finds (SubmitListBuckets lists it).
class BucketObserver {
   public:
    virtual ~BucketObserver() = default;
    // Written whole, its trailer last: it reads, and Open finds it again
    // (unless a power cut takes it: the trailer is not synced). Before its
    // put reports.
    virtual void OnSealed(const BucketInfo& bucket) = 0;
    // Removed: evicted, every value in it deleted or written again, or
    // cleared. Before its file is unlinked; reads of it that start later
    // are OBJECT_NOT_FOUND.
    virtual void OnGone(uint64_t bucket_id) = 0;
};

// One result per item, in order.
using PutDone = std::function<void(std::vector<ErrorCode> results)>;
// As PutDone, with a location per item, in order: where its value went
// ("bucket"), the key's value there until it is written again, deleted or
// evicted. None (bucket_id 0) for an item that is not OK, or OK but leaving
// nothing (a later item of its key in the put, or a later put, delete or
// clear of it, won: see the rules below), and in engines that do not place
// values.
using PutDoneWithLocation = std::function<void(
    std::vector<ErrorCode> results, std::vector<Location> locations)>;
using DeleteDone = std::function<void(std::vector<ErrorCode> results)>;
// Once per item, possibly out of order, before GetDone. `value` is where the
// value is in the item's dest; empty unless `result` is OK.
using GetItemDone =
    std::function<void(size_t index, ErrorCode result, Slice value)>;
using GetDone = std::function<void()>;
// Asks a scan for its next batch, or with `more` false stops it. From any
// thread, at most once per batch.
using ScanNext = std::function<void(bool more)>;
// One batch of a scan, on an engine thread; returns without waiting. The
// next batch comes after `next(true)`: a caller paces the scan by when it
// calls it (for example, once the master took the batch). The engine
// reads ahead meanwhile, a bounded amount.
using ScanSink =
    std::function<void(std::vector<ObjectInfo> batch, ScanNext next)>;
// OK when the scan reached the end or the sink stopped it. On an engine
// thread, after the last batch; on the thread calling Close if Close ends
// the scan first.
using ScanDone = std::function<void(ErrorCode result)>;
using ClearDone = std::function<void(ErrorCode result)>;
// One page of a listing of buckets, on the IO thread; returns without
// waiting. The next page comes after `next(true)`, as a scan's batches.
using BucketSink =
    std::function<void(std::vector<BucketInfo> page, ScanNext next)>;
// OK when the listing reached the end or the sink stopped it. On the IO
// thread, after the last page; on the thread calling Close if Close ends
// the listing first.
using ListBucketsDone = std::function<void(ErrorCode result)>;
// Bytes [offset, offset + dest.size) of a bucket's file, read into dest.
struct BucketRange {
    uint64_t offset = 0;
    Slice dest;
};
using ReadBucketRangeDone = std::function<void(ErrorCode result)>;

// Every implementation keeps these rules:
//  - Never hands out the wrong data: a missing key is OBJECT_NOT_FOUND.
//  - A key is readable from the time its put reports OK until it is deleted
//    or evicted.
//  - Writing a key again replaces its value, meta and ttl; a read sees either
//    the old or the new value. Of puts, deletes and clears of one key, the
//    one submitted last wins, whichever finishes first: a put that finishes
//    after a later delete or clear reports OK but leaves nothing.
//  - Keys the engine evicts on its own are offered to EvictionListener first
//    and stay readable until the answer is OK. Delete and Clear do not ask.
//  - kTtlForever values are never evicted.
//  - Puts finish in any order; a put that has room does not wait for one
//    waiting for an eviction.
class LocalEngine {
   public:
    virtual ~LocalEngine() = default;

    // Opens the engine, recovers its data and starts its threads. `listener`
    // must stay valid until Close returns; it may be null when nobody needs
    // to be asked.
    virtual tl::expected<void, ErrorCode> Open(const Options& options,
                                               EvictionListener* listener) = 0;
    // Stops the engine's threads and fails every request not yet finished
    // with UNAVAILABLE_IN_CURRENT_STATUS, running their callbacks on the
    // calling thread before it returns. Not from a callback. Answers to
    // eviction notices that arrive later are ignored; Submit* after it fails
    // at once, its callback run inside the call.
    virtual void Close() = 0;

    // `priority`: of the disk I/O the request does (Priority). As the one
    // below, without the locations.
    void SubmitPut(std::vector<PutItem> items, Priority priority,
                   PutDone done) {
        SubmitPut(std::move(items), priority,
                  PutDoneWithLocation(
                      [done = std::move(done)](std::vector<ErrorCode> results,
                                               std::vector<Location>) {
                          done(std::move(results));
                      }));
    }
    // With where each item's value went (PutDoneWithLocation).
    virtual void SubmitPut(std::vector<PutItem> items, Priority priority,
                           PutDoneWithLocation done) = 0;
    // `item_done` may be empty.
    virtual void SubmitGet(std::vector<GetItem> items, Priority priority,
                           GetItemDone item_done, GetDone done) = 0;
    // A missing key is OK.
    virtual void SubmitDelete(std::vector<std::string> keys,
                              DeleteDone done) = 0;
    virtual void SubmitScan(ScanSink sink, ScanDone done) = 0;
    // Deletes everything, kTtlForever values included.
    virtual void SubmitClear(ClearDone done) = 0;

    // Buckets ("bucket"). Engines without them tell no event, list none
    // and read none (NOT_SUPPORTED).
    //
    // Bucket events (BucketObserver) go to `observer` from the next one
    // on; null for none, as before the first call. From any thread but
    // during Close. It stays valid until Close returns, which forgets it,
    // even once replaced: the IO thread may still be calling it.
    virtual void SetBucketObserver(BucketObserver* observer) = 0;
    // Lists the buckets, a page at a time to `sink` on the IO thread, the
    // next one after `next(true)` (as a scan's batches), then `done`. The
    // listing is of the buckets there are when the first page is made (or,
    // if there are none, `done` is called), less those removed before their
    // page: none is listed after its OnGone. To an observer set before the
    // call, every bucket sealed after the first page comes to OnSealed, and
    // every one removed after it to OnGone, later: the listing with the
    // events after its first page, in order, is every bucket there is. The
    // events before it tell nothing the listing does not.
    virtual void SubmitListBuckets(BucketSink sink, ListBucketsDone done) = 0;
    // Reads bytes of a bucket's file, each range's [offset, offset +
    // dest.size) into its dest: anywhere in its body and meta region, [0,
    // body_len + meta_len) (BucketInfo); INVALID_PARAMS for a range out of
    // it. OBJECT_NOT_FOUND when the bucket is not there (removed, or never
    // written) or `seal_tag` is not its own: another bucket of that id. A
    // range whose offset and dest are aligned to ZeroCopyAlignment is read
    // straight into dest, but for its last partial block; any other is read
    // into a staging buffer and copied, on a worker. The disk I/O goes
    // through the disk queue at `priority`, in pieces of at most 1 MiB, and
    // counts in its statistics (Stats::priorities, disk_read_service). It is
    // no access to the values: the bucket keeps its place in the eviction
    // order, and no read is counted (ObjectInfo::last_access,
    // read_since_write, Stats::evict_kept_reads). A read under way when its
    // bucket is removed (OnGone) still reads the bucket's bytes: they never
    // change, and its file stays open until its reads are done. The dests
    // stay valid until `done` runs.
    virtual void SubmitReadBucketRange(uint64_t bucket_id, uint32_t seal_tag,
                                       std::vector<BucketRange> ranges,
                                       Priority priority,
                                       ReadBucketRangeDone done) = 0;

    // A snapshot, from any thread.
    virtual Stats GetStats() const = 0;
    virtual BatchHint GetBatchHint() const = 0;
    // How long a get destination must be for a value of this size to be
    // read without a copy (see GetItem). From any thread.
    virtual uint64_t ReadCapacity(uint64_t value_size) const = 0;
    // Stats::zero_copy_alignment without a snapshot: a get destination at an
    // address aligned to it and at least ReadCapacity long is read without a
    // copy; 0 when the engine always copies. Set by Open. From any thread.
    virtual uint64_t ZeroCopyAlignment() const = 0;
};

// Creates an engine by type: "memory" or "bucket". Unknown types are
// INVALID_PARAMS.
tl::expected<std::unique_ptr<LocalEngine>, ErrorCode> CreateLocalEngine(
    std::string_view type);

}  // namespace mooncake::v2::local_engine
