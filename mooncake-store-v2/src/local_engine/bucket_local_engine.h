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

// Bucket local engine: values in bucket files on a local disk, written and
// read with O_DIRECT through io_uring. Format and rules in local-engine.md,
// section 4. Data structures follow 1.x's BucketStorageBackend; the
// execution is new: everything runs on the engine's IO thread, without locks,
// and I/O completes through the ring, data reads and bucket bodies by way of
// the disk queue (IoScheduler, by priority). Several buckets are written at
// once (kMinWritesInFlight, more while they are small); puts finish in any
// order,
// and for a key the put planned last wins: bucket ids are given out in plan
// order, and the larger id wins, as it does on recovery.
#pragma once

#include <sys/uio.h>

#include <atomic>
#include <deque>
#include <functional>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "local_engine/access_file.h"
#include "local_engine/async_loop.h"
#include "local_engine/bucket_format.h"
#include "local_engine/engine_inbox.h"
#include "local_engine/io_scheduler.h"
#include "local_engine/minute_order.h"
#include "local_engine/ring.h"
#include "local_engine/sharded_index.h"
#include "local_engine/worker_pool.h"
#include "mooncake_v2/local_engine/local_engine.h"

namespace mooncake::v2::local_engine {

namespace detail {
// The alignment of address, offset and length that direct reads of a file
// in `dir` take: the smallest of 512 B, 1, 2 and 4 KiB a read works at,
// found by reading a file it writes there and removes; 0 if none does (no
// O_DIRECT). For kernels whose statx does not tell (before Linux 6.1).
size_t ProbeDirectReadAlignment(const std::string& dir);
}  // namespace detail

class BucketLocalEngine final : public LocalEngine {
   public:
    BucketLocalEngine();
    ~BucketLocalEngine() override;

    tl::expected<void, ErrorCode> Open(const Options& options,
                                       EvictionListener* listener) override;
    void Close() override;

    using LocalEngine::SubmitPut;
    void SubmitPut(std::vector<PutItem> items, Priority priority,
                   PutDoneWithLocation done) override;
    void SubmitGet(std::vector<GetItem> items, Priority priority,
                   GetItemDone item_done, GetDone done) override;
    void SubmitDelete(std::vector<std::string> keys, DeleteDone done) override;
    void SubmitScan(ScanSink sink, ScanDone done) override;
    void SubmitClear(ClearDone done) override;
    void SetBucketObserver(BucketObserver* observer) override {
        observer_.store(observer, std::memory_order_release);
    }
    void SubmitListBuckets(BucketSink sink, ListBucketsDone done) override;
    void SubmitReadBucketRange(uint64_t bucket_id, uint32_t seal_tag,
                               std::vector<BucketRange> ranges,
                               Priority priority,
                               ReadBucketRangeDone done) override;

    Stats GetStats() const override;
    BatchHint GetBatchHint() const override;
    uint64_t ReadCapacity(uint64_t value_size) const override;
    uint64_t ZeroCopyAlignment() const override {
        return value_unit_.load(std::memory_order_relaxed);
    }

    // Writes the access file now (kLru), waited for by `done(written)` on
    // the IO thread; false at once for kFifo or while a write is in
    // flight. Tests: otherwise every kAccessFileInterval, and at Close.
    void WriteAccessFileForTest(std::function<void(bool written)> done);
    // The bucket holding `key` was accessed at `when`, which this engine
    // did not see (a cross-tier memory hit). kLru moves it to
    // that minute when it is later than the bucket's latest access and
    // within MinuteOrder's window. `done(moved)` runs on the IO thread;
    // not at all once the engine is closed. Tests, until the master's
    // record of accesses is asked at eviction.
    void RaiseAccessForTest(std::string key,
                            std::chrono::system_clock::time_point when,
                            std::function<void(bool moved)> done);

    static constexpr size_t kEvictChunkKeys = 1024;
    // See wave_kept_bytes_: a wave stops letting the listener keep buckets
    // once it kept this many times the bytes it set out to evict, and at
    // least kUnconditionalFloor of capacity.
    static constexpr double kKeptPerWave = 2.0;
    static constexpr double kUnconditionalFloor = 0.01;
    // StartEviction looks at most this many buckets past those it took for
    // the wave's boundary (Eviction::min_idle), and the next one it could
    // take (Stats::evict_front_age_s).
    static constexpr size_t kBoundaryLookahead = 1024;
    // kLru: the access file (access_file.h) is written this often while
    // accesses change, and at Close. A restart loses at most this much of
    // them.
    static constexpr std::chrono::seconds kAccessFileInterval{60};
    // After a notice is answered with an error (the master unreachable), no
    // eviction starts for this long, doubling from the first to the last
    // while they keep failing; a put that needs room fails meanwhile. Keeps
    // a listener that fails at once from being called in a loop.
    static constexpr std::chrono::milliseconds kEvictBackoffFirst{100};
    static constexpr std::chrono::milliseconds kEvictBackoffLast{5000};
    static constexpr size_t kScanChunkKeys = 1024;
    // Buckets in a page of SubmitListBuckets: about 0.1 ms of the IO thread
    // each (a lookup and a trailer crc a bucket).
    static constexpr size_t kListBucketsPage = 1024;
    // SubmitReadBucketRange reads a range in I/O of at most this (the last
    // one with the partial block after it), each a turn of the disk queue:
    // as bucket bodies are written (kWriteChunkBytes), so that a range holds
    // little of the budget, however long.
    static constexpr size_t kRangeChunkBytes = size_t{1} << 20;
    // The reclaim thread's ring, and the kernel threads that run its
    // openat and close.
    static constexpr unsigned kReclaimRingEntries = 128;
    static constexpr unsigned kReclaimIoWorkers = 8;
    // A scan reads this many meta regions at a time, asks the IO thread
    // for this many buckets at a time, and stops reading ahead while this
    // many values wait for the sink.
    static constexpr size_t kScanReadsInFlight = 16;
    static constexpr size_t kScanFetchBuckets = 64;
    static constexpr size_t kScanReadAheadKeys = 4 * kScanChunkKeys;
    static constexpr unsigned kRingEntries = 1024;
    // Most io-wq threads per pool: bucket writes run there, a few ops per
    // bucket in flight. Kernels whose
    // block layer cannot take a direct read without waiting (md RAID0 before
    // 5.18 has no NOWAIT) run every read there too, so this also bounds read
    // concurrency on them.
    static constexpr unsigned kMaxIoWorkers = 32;
    // 4 KiB staging blocks for the last partial block of reads, registered
    // with the ring; beyond them blocks are allocated and not registered.
    static constexpr size_t kBlockPoolBlocks = 1024;
    // The kernel's limit on one registered buffer.
    static constexpr size_t kMaxFixedBytes = size_t{1} << 30;
    // Free space kept on the file system, as 1.x does, for when others share
    // it or disk_bytes_limit is set too high.
    static constexpr uint64_t kMinFreeDiskBytes = uint64_t{256} << 20;
    // Buckets being written at once (assembled, opened, written, synced):
    // always this many, and more while their file bytes stay under
    // kMaxWriteBytesInFlight, up to kMaxWritesInFlight. Small buckets
    // (small values) need many: each takes several IO thread rounds, which
    // wait behind reads. Their bodies go to the disk through the disk
    // queue, in chunks of kWriteChunkBytes.
    static constexpr size_t kMinWritesInFlight = 4;
    static constexpr size_t kMaxWritesInFlight = 64;
    static constexpr uint64_t kMaxWriteBytesInFlight = uint64_t{512} << 20;
    // The disk queue's budget (IoScheduler, local-engine.md 3.4) is the cost
    // in flight, Options::disk_inflight_cost: an I/O of n bytes costs
    // n + kIoCost. The fixed part is what an I/O holds of the disk whatever
    // its size: small I/O fills a disk by its number, large by its bytes.
    // Fitted across representative enterprise NVMe RAID0 configurations
    // (see local-engine.md 3.4): for each size, the O_DIRECT random reads in
    // flight that bring the disk to 95% of its limit, times n + kIoCost, come
    // to roughly one total across 4 KiB to 410 KiB on higher-latency drives
    // and across 68 KiB to 410 KiB (typical KV cache value sizes) on
    // higher-IOPS drives. Below that, higher-IOPS drives get fewer small reads
    // in flight than they could use, never more.
    static constexpr uint64_t kIoCost = uint64_t{170} << 10;
    // Bucket bodies are written in chunks of at most this, each an I/O of
    // the disk queue: the finer, the less of the budget one write holds.
    static constexpr size_t kWriteChunkBytes = size_t{1} << 20;
    // Write buffers kept for reuse.
    static constexpr size_t kKeptWriteBuffers = 4;
    // Values that are not written from the caller's memory are copied into
    // the bucket buffer and checksummed in pieces of this size, so the
    // checksum reads what the copy left in the cache.
    static constexpr size_t kCopyChunk = 64 << 10;
    // Most iovecs in one write; below IOV_MAX.
    static constexpr size_t kMaxIovs = 512;
    // Stale index entries erased per round of the IO thread, between the
    // requests, plus two per key installed in the round.
    static constexpr size_t kPurgeKeysPerRound = 128;
    // Keys of written buckets put in the index per round of the IO thread,
    // between the requests; a put reports OK once all its keys are in.
    static constexpr size_t kInstallKeysPerRound = 256;

   private:
    using TimePoint = std::chrono::system_clock::time_point;
    static constexpr uint32_t kNoAccessSlot = UINT32_MAX;
    using Event = detail::Event;

    struct AlignedFree {
        void operator()(char* p) const { std::free(p); }
    };
    using AlignedBuffer = std::unique_ptr<char, AlignedFree>;
    static AlignedBuffer AllocateAligned(size_t size);

    // An aligned buffer and its size, kept for reuse.
    struct Buffer {
        AlignedBuffer data;
        size_t size = 0;
    };

    // An index key with its hash. Keys are hashed off the IO thread: by
    // the submitting thread for gets and deletes, by a worker for puts.
    // Lookups take a KeyRef, so that nothing is copied to look a key up.
    struct HashedKey {
        std::string key;
        size_t hash = 0;
    };
    struct KeyRef {
        std::string_view key;
        size_t hash = 0;
    };
    struct KeyHash {
        using is_transparent = void;
        size_t operator()(const HashedKey& k) const noexcept { return k.hash; }
        size_t operator()(const KeyRef& k) const noexcept { return k.hash; }
    };
    struct KeyEqual {
        using is_transparent = void;
        template <typename A, typename B>
        bool operator()(const A& a, const B& b) const noexcept {
            return a.hash == b.hash &&
                   std::string_view(a.key) == std::string_view(b.key);
        }
    };
    static size_t HashKey(std::string_view key) {
        return std::hash<std::string_view>{}(key);
    }

    // A key's value. Stale once its bucket is evicted: it reads as missing,
    // and is erased when met or when the purge reaches it. The key's meta is
    // not kept here: scans and eviction notices read it from the bucket's
    // meta region.
    struct Entry {
        // Also orders writes of the key: the larger id is the later one.
        uint64_t bucket_id = 0;
        uint64_t offset = 0;
        uint64_t size = 0;
        uint32_t value_crc = 0;
        // Its record in the bucket's meta region.
        uint32_t slot = 0;
        Ttl ttl = kTtlAuto;
        TimePoint protected_until;
    };
    using Index = detail::ShardedIndex<HashedKey, Entry, KeyHash, KeyEqual>;
    // What changes of a record after its bucket is written; the rest is in
    // the meta region.
    struct Slot {
        // min() when unknown: recovered and not read since.
        TimePoint last_access = TimePoint::min();
        // An Entry points to it.
        bool live = false;
        bool read_since_write = false;
        // Read since its bucket was last kept (Bucket::kept): only the
        // first read after a keep counts in Stats::evict_kept_first_reads.
        bool read_since_kept = false;
    };
    // One per record: the flags fit in the time point's padding.
    static_assert(sizeof(Slot) == 16);

    // Blocks of an unlinked bucket file still held: freed once both its
    // unlink and the close of its fd are done.
    struct Release {
        uint64_t bytes = 0;
        int ops = 0;
    };

    struct Bucket {
        uint64_t id = 0;
        // -1 while closed: opened again on the next read. Open fds of
        // committed buckets are kept to max_open_files_, least recently
        // used closed first.
        int fd = -1;
        bool opening = false;
        // Reads waiting for `opening`: called with the fd, or -errno.
        std::vector<std::function<void(int)>> fd_waiters;
        // In lru_ while fd >= 0.
        std::list<Bucket*>::iterator lru;
        // In order_ while it may be evicted: live, and not forever.
        detail::OrderHook<Bucket> order;
        // Removed while opening: unlinked once the open is done.
        bool unlink_pending = false;
        std::shared_ptr<Release> release;
        uint64_t file_size = 0;
        bool forever = false;
        TimePoint protected_until;
        // Latest write or read of any of its values, or access reported
        // (RaiseAccessForTest); orders kLru eviction.
        TimePoint last_access;
        // Its write (at Open: the latest of its values'); orders kFifo
        // eviction.
        TimePoint written;
        // kLru: its record in access_, while in order_.
        uint32_t access_slot = kNoAccessSlot;
        // Where its meta region is: the reclaim thread reads it for the keys
        // to evict.
        bucket_format::Trailer trailer;
        // One per record of the meta region, in order.
        std::vector<Slot> slots;
        uint32_t live_keys = 0;
        uint64_t live_bytes = 0;
        uint32_t reads_in_flight = 0;
        bool evicting = false;
        // Written, its keys still going into the index: not evictable yet,
        // and not removed when it empties meanwhile.
        bool installing = false;
        // Unlinked; closed once the reads in flight finish.
        bool dead = false;
        // The listener kept it (OnEvictingGroups) since Open: its reads
        // count in Stats::evict_kept_reads. Not in the access file: after a
        // restart its reads count again only once it is kept again.
        bool kept = false;
    };

    // Items of one put written into one bucket.
    struct BucketPlan {
        // Given out on the IO thread, in put order.
        uint64_t bucket_id = 0;
        std::vector<size_t> items;
        Ttl ttl = kTtlAuto;
        uint64_t value_bytes = 0;
        // Size of the bucket file: aligned values, meta region, trailer.
        uint64_t file_bytes = 0;
        uint64_t meta_len = 0;
        // What is staged in the write buffer: copied values, and the gap
        // between the values and the meta region.
        uint64_t staged_bytes = 0;
    };
    // A put's buckets and the results already known (bad items), worked
    // out on the submitting thread: it touches no engine state.
    struct PutPlan {
        std::vector<ErrorCode> results;
        std::vector<BucketPlan> plans;
    };
    // `unit`: values start at multiples of it, and one in a single slice
    // aligned to it is written straight from the caller's memory.
    static PutPlan PlanPut(const std::vector<PutItem>& items,
                           const Options& options, size_t unit);
    struct PendingPut {
        detail::PutRequest request;
        std::vector<ErrorCode> results;
        // Set as the items go into the index.
        std::vector<Location> locations;
        std::vector<BucketPlan> plans;
        // Plans before it are written, being written (or put in the
        // index), or failed.
        size_t next_plan = 0;
        size_t writes_in_flight = 0;
    };
    // One writev of a bucket's body: iovecs [first, first + count) at
    // `offset`.
    struct WriteOp {
        size_t first = 0;
        size_t count = 0;
        uint64_t offset = 0;
        uint64_t length = 0;
    };
    // A registered caller range.
    struct FixedRange {
        uintptr_t begin = 0;
        uintptr_t end = 0;
        int index = 0;
    };
    // A 4 KiB staging block: from the registered pool, or allocated.
    struct Block {
        char* data = nullptr;
        AlignedBuffer owned;
        explicit operator bool() const { return data != nullptr; }
    };
    // A bucket being written: the body (values and meta region) by writev,
    // then fdatasync, then the trailer, so that a whole trailer on disk
    // means the rest is too.
    struct Write {
        uint64_t bucket_id = 0;
        uint64_t put_id = 0;
        size_t plan = 0;
        std::string path;
        int fd = -1;
        // Holds what is not written from the caller's memory: copied values,
        // the last partial block of the others, the meta region, the trailer.
        Buffer buffer;
        // Its file has its final size: no longer in unallocated_bytes_.
        bool allocated = false;
        char* trailer = nullptr;
        uint64_t file_size = 0;
        std::vector<iovec> iovs;
        std::vector<WriteOp> ops;
        size_t ops_left = 0;
        bool failed = false;
        std::vector<bucket_format::Record> records;
        std::vector<size_t> hashes;  // of the records' keys
        int64_t write_time_ms = 0;
        // What it holds of reserved_used_, reserved_disk_, reserved_forever_.
        uint64_t reserved_used = 0;
        uint64_t reserved_disk = 0;
        uint64_t reserved_forever = 0;
    };
    struct Eviction {
        uint64_t id = 0;
        std::vector<uint64_t> buckets;
        // The put waiting for it; 0 for eviction by watermark.
        uint64_t for_put = 0;
        // kLru: noticed in groups (OnEvictingGroups), each bucket one; and
        // how recent an access the listener may keep a bucket for (0:
        // none), from the minute of the wave's boundary in order_: the first
        // bucket the wave would not take if it went all in this one
        // (StartEviction).
        bool groups = false;
        std::chrono::milliseconds min_idle{0};
    };
    // A bucket the reclaim thread reads, for an eviction notice or a scan:
    // where its meta region is, and the state of each of its values when
    // the IO thread handed it over.
    struct BucketRef {
        uint64_t id = 0;
        std::string path;
        bucket_format::Trailer trailer;
        std::vector<Slot> slots;
    };
    using Records = std::optional<std::vector<bucket_format::Record>>;
    // IO-thread side of a scan: the buckets it has yet to hand over.
    struct ScanCursor {
        std::vector<uint64_t> ids;
        size_t next = 0;
    };
    // Reclaim-thread side of a scan.
    struct ScanJob {
        ScanSink sink;
        ScanDone done;
        // Handed over, not yet read.
        std::deque<BucketRef> queued;
        // Being read, and whether what is read is to be dropped: the bucket
        // has been noticed for eviction meanwhile.
        std::unordered_map<uint64_t, bool> reading;
        // Read, not yet handed to the sink, with their bucket.
        std::deque<std::pair<uint64_t, ObjectInfo>> ready;
        bool fetching = false;
        bool fetched_all = false;
        // A batch is out; waiting for its next().
        bool waiting = false;
        // Stopped by next(false); done already called.
        bool stopped = false;
    };
    // Reclaim-thread side of an eviction notice.
    struct NoticeJob {
        EvictionListener* listener = nullptr;
        std::vector<BucketRef> buckets;
        std::vector<Records> records;
        size_t left = 0;
        bool groups = false;
        std::chrono::milliseconds min_idle{0};
    };
    enum class EvictionStart { kNothingToEvict, kPending, kDone };
    enum class PlanStart { kStarted, kFailed, kRetry, kWait };
    // What an eviction brings used bytes and disk bytes down to.
    struct EvictTarget {
        uint64_t used = UINT64_MAX;
        uint64_t disk = UINT64_MAX;
    };

    // One round of the IO thread: handles at most `max_events` events and
    // returns how many.
    size_t PollOnce(size_t max_events);

    tl::expected<void, ErrorCode> Recover();
    enum class Recovered {
        kOk,
        // Not a whole bucket (torn or damaged): the file is deleted.
        kBad,
        // Could not be read for another reason (out of file descriptors or
        // memory, an I/O error): Open fails and deletes nothing.
        kError,
    };
    // A bucket file whose trailer was read at open.
    struct Probe {
        uint64_t id = 0;
        std::string path;
        uint64_t file_size = 0;
        bucket_format::Trailer trailer;
    };
    // Reads one bucket file's trailer.
    Recovered ProbeBucket(uint64_t id, const std::string& path, Probe* probe,
                          ErrorCode* error);
    // A probed bucket's decoded meta region: what a worker reads at Open.
    struct Loaded {
        Recovered result = Recovered::kOk;
        ErrorCode error = ErrorCode::OK;
        // Open if it is to stay open, else -1.
        int fd = -1;
        // The meta region, its crc checked.
        AlignedBuffer meta;
    };
    // Reads the meta region of a probed bucket and checks its crc; touches
    // no engine state, so workers run it.
    static Loaded ReadMeta(const Probe& probe, bool keep_open, int flags);
    // Decodes a loaded bucket's meta and indexes its keys, on the IO thread
    // and in bucket id order; false if the meta is not well formed.
    bool IndexBucket(const Probe& probe, Loaded& loaded);
    // Sets dio_mem_align_ and dio_len_align_ from statx on a file in the
    // directory, or where statx does not tell (before Linux 6.1) from
    // detail::ProbeDirectReadAlignment.
    void ProbeDirectIoAlignment();
    size_t ValueUnit() const;

    void Handle(Event& event);
    void HandleGet(detail::GetRequest& request);
    void HandleDelete(detail::DeleteRequest& request);
    void HandleScan(detail::ScanRequest& request);
    void HandleClear(detail::ClearRequest& request);
    void HandleListBuckets(detail::ListBucketsRequest& request);
    void HandleReadBucketRange(detail::ReadBucketRangeRequest& request);

    // Bucket events, to the observer if there is one; none while Open
    // recovers.
    BucketInfo InfoOf(const Bucket& bucket) const;
    void NotifySealed(const Bucket& bucket);
    void NotifyGone(uint64_t bucket_id);
    // Hands the next page of a listing to its sink, or finishes it.
    void ListPage(uint64_t listing);
    void ListNext(uint64_t listing, bool more);
    // A SubmitReadBucketRange whose bucket was found: its reads, and what
    // is left to do once they are in.
    struct RangeRead;
    void StartRangeReads(const std::shared_ptr<RangeRead>& read, int fd);
    void RangeReadsDone(const std::shared_ptr<RangeRead>& read);
    void FinishRangeRead(const std::shared_ptr<RangeRead>& read,
                         ErrorCode result);

    // Starts the writes of every put that has room, finishes the puts that
    // are done, then evicts by watermark if needed.
    void RunPuts();
    PlanStart TryStartPlan(uint64_t put_id, PendingPut& put);
    void StartWrite(uint64_t put_id, PendingPut& put, Write write);
    // What a worker fills in for a bucket write: the buffer, the iovecs,
    // the value crcs. Holds no reference to engine state but the put's
    // items, which stay put while the write is in flight.
    struct Assembly {
        const std::vector<PutItem>* items = nullptr;
        std::vector<size_t> indices;
        int64_t ttl_ms = 0;
        int64_t write_time_ms = 0;
        uint64_t file_size = 0;  // the plan's; the layout must match it
        uint64_t bucket_id = 0;
        size_t unit = 0;  // as in PlanPut
        char* buffer = nullptr;
        // Filled in by the worker.
        std::vector<uint64_t> sizes;
        bucket_format::Layout layout;
        size_t meta_len = 0;
        std::vector<bucket_format::Record> records;  // offsets and crcs set
        std::vector<size_t> hashes;
        std::vector<iovec> iovs;
        std::vector<WriteOp> ops;
        char* trailer = nullptr;
        uint64_t unaligned_bytes = 0;
    };
    static void Assemble(Assembly& assembly);
    // Back on the IO thread: starts the file's I/O.
    void Assembled(uint64_t bucket_id, Assembly assembly);
    // Queues the body's chunks for the disk; StartChunk writes one when its
    // turn comes.
    void WriteBody(uint64_t bucket_id);
    void StartChunk(uint64_t bucket_id, size_t index);
    void SyncAndWriteTrailer(uint64_t bucket_id);
    void FinishWrite(uint64_t bucket_id, ErrorCode result);
    // A written bucket: adds it, and queues its keys for the index.
    void StartInstall(Write& write, PendingPut& put, const BucketPlan& plan);
    // Puts up to `max` keys of written buckets in the index; returns how
    // many. A bucket's put goes on once all its keys are in.
    size_t Install(size_t max);
    // Drops the deletes no pending put is older than.
    void PruneDeletes();

    Buffer AcquireBuffer(size_t size);
    void ReleaseBuffer(Buffer buffer);
    Block AcquireBlock();
    void ReleaseBlock(Block block);
    // Registers the block pool and Options::fixed_buffers with the ring.
    tl::expected<void, ErrorCode> RegisterFixedBuffers();
    // The registered buffer that holds [p, p + length), or -1.
    int FixedIndex(const void* p, size_t length) const;

    void MaybeEvictByWatermark();
    bool Over(const EvictTarget& target) const;
    // Chooses buckets to bring usage to `target` and hands their notice to
    // the reclaim thread; `for_put` is the id of the put waiting for it, or
    // 0.
    EvictionStart StartEviction(const EvictTarget& target, bool allow_protected,
                                uint64_t for_put);
    // What the reclaim thread is told about a live bucket.
    BucketRef RefOf(const Bucket& bucket) const;

    // Reclaim thread (bucket_reclaim.cpp). Reads a bucket's meta region
    // through the reclaim thread's ring; nullopt if it cannot be read or is
    // damaged.
    void ReadMetaAsync(const BucketRef& bucket,
                       std::function<void(Records)> done);
    // Reads the buckets' meta regions, all at once, then notices their live
    // values and answers with the keys to purge.
    void NoticeStart(uint64_t eviction, EvictionListener* listener,
                     std::vector<BucketRef> buckets, bool groups,
                     std::chrono::milliseconds min_idle);
    void NoticeSend(uint64_t eviction);
    // The live values of a bucket read for a notice or a scan.
    static void LiveValues(BucketRef& bucket, Records& records,
                           const std::function<void(ObjectInfo)>& add);
    void ScanStart(uint64_t scan, ScanSink sink, ScanDone done);
    // Fetches, reads and hands over what it can, then finishes the scan if
    // nothing is left.
    void ScanPump(uint64_t scan);
    void ScanFetched(uint64_t scan, std::vector<BucketRef> buckets, bool all);
    void ScanRead(uint64_t scan, const std::shared_ptr<BucketRef>& bucket,
                  Records records);
    void ScanNext(uint64_t scan, bool more);
    // On the IO thread: hands the next buckets of a scan over.
    void ScanFetch(uint64_t scan);
    // Runs on the IO thread; dropped once it is closed.
    void PostIo(std::function<void()> run);
    // Stops the reclaim thread and finishes what it had in flight, without
    // starting more; scans not finished end with
    // UNAVAILABLE_IN_CURRENT_STATUS.
    void StopReclaim();
    void FinishEviction(bool commit, detail::EvictAnswer* answer);
    // A bucket the listener kept, last accessed `idle` ago: kLru moves it to
    // that minute of order_, after the next bucket the eviction saw.
    void KeepBucket(Bucket& bucket, std::chrono::milliseconds idle);
    void HandleEvictAnswer(detail::EvictAnswer& answer);
    // Erases up to `max` stale entries; returns how many it looked at.
    size_t Purge(size_t max);
    // Its bucket was evicted.
    bool Stale(const Entry& entry) const;
    // A live bucket was read; kLru moves it to the newest minute of
    // order_.
    void Touch(Bucket& bucket, TimePoint when);
    // What orders a bucket: its latest access for kLru, its write for
    // kFifo.
    TimePoint OrderTime(const Bucket& bucket) const;
    // Puts a bucket just written into order_, at the minute of its
    // OrderTime.
    void AddToOrder(Bucket& bucket);
    // At the end of Open: order_ from the recovered buckets.
    void OrderRecovered();
    // kLru: a bucket going into order_ gets a record in access_, one
    // leaving it gives its record up (the last one takes its place), and
    // its latest access goes into its record. O(1) each.
    void TrackAccess(Bucket& bucket);
    void UntrackAccess(Bucket& bucket);
    void RecordAccess(Bucket& bucket);
    // Hands a copy of access_ to the reclaim thread, which writes it as
    // the next file; `done(written)` back on the IO thread.
    void StartAccessFile(std::function<void(bool)> done);
    // On the reclaim thread: open `path` (truncating), write, sync, close.
    void WriteAccessFile(uint64_t seq,
                         const std::vector<access_file::Record>& records,
                         const std::string& path,
                         std::function<void(bool)> done);

    void EraseEntry(Index::Map& shard, Index::Map::iterator it);
    // The accounting of dropping `entry`, which the caller replaces or
    // erases.
    void ReleaseEntry(const Entry& entry);
    void RemoveBucket(uint64_t id);
    // Erases a dead bucket once no read or open needs it.
    void MaybeCloseBucket(Bucket& bucket);
    // Calls `use` with the bucket's fd, opening it first (through the ring)
    // if it is closed; with -errno if that fails.
    void WithFd(Bucket& bucket, std::function<void(int)> use);
    // A committed bucket's fd is open: count it and mark it most recent.
    void AddOpenFile(Bucket& bucket);
    // Closes least recently used idle fds while over max_open_files_.
    void TrimOpenFiles();
    void QueueClose(int fd, std::shared_ptr<Release> release);
    void Released(const std::shared_ptr<Release>& release);
    // Free bytes on the file system, nullopt when unknown.
    std::optional<uint64_t> FreeDiskBytes();
    TimePoint Now() const;
    std::string PathOf(uint64_t bucket_id) const;
    int OpenFlags() const;
    void PublishStats();

    std::shared_ptr<detail::Inbox> inbox_;
    detail::IoThread io_thread_;
    detail::WorkerPool workers_;
    // The reclaim thread: runs what the IO thread hands it (eviction notices
    // and scans), with I/O of its own, and keeps nothing of the engine's
    // metadata. Long work goes here, not to the workers.
    detail::AsyncLoop reclaim_;
    Ring ring_;
    // Every data read and bucket body goes through it to ring_; set at
    // Open.
    std::optional<detail::IoScheduler> scheduler_;

    // IO-thread state.
    Options options_;
    EvictionListener* listener_ = nullptr;
    bool open_ = false;
    bool closing_ = false;
    // During Open: buckets are unlinked and closed at once, not through
    // the ring.
    bool recovering_ = false;
    Index objects_;
    // Node-based: a Bucket stays where it is until erased, so reads in
    // flight and the lists below hold pointers to it.
    std::unordered_map<uint64_t, Bucket> buckets_;
    uint64_t next_bucket_id_ = 1;
    uint64_t used_bytes_ = 0;
    uint64_t forever_bytes_ = 0;
    uint64_t disk_bytes_ = 0;
    // Held by the writes in flight until their keys are in the index, or
    // they fail: a bucket's whole value bytes, the ones it replaces not
    // taken off (they are, once replaced).
    uint64_t reserved_used_ = 0;
    uint64_t reserved_disk_ = 0;
    uint64_t reserved_forever_ = 0;
    // A delete that came while puts were pending: the next put id then.
    // Puts before it do not bring the key back. Dropped, in order, once no
    // pending put is older.
    std::unordered_map<std::string, uint64_t> deleted_before_;
    std::deque<std::pair<uint64_t, std::string>> deletes_;
    // Likewise for Clear, for every key.
    uint64_t cleared_before_ = 0;
    // Written buckets whose keys are going into the index, oldest first.
    struct Installing {
        uint64_t bucket_id = 0;
        uint64_t put_id = 0;
        size_t plan = 0;
        Ttl ttl = kTtlAuto;
        std::vector<bucket_format::Record> records;
        std::vector<size_t> hashes;
        size_t next = 0;
        // What is left of its reservation.
        uint64_t reserved_used = 0;
        uint64_t reserved_forever = 0;
    };
    std::deque<Installing> installs_;
    // By id, in arrival order.
    std::map<uint64_t, PendingPut> puts_;
    uint64_t next_put_id_ = 1;
    std::unordered_map<uint64_t, Write> writes_;  // by bucket id
    uint64_t write_bytes_in_flight_ = 0;          // their file sizes
    // Another bucket may start writing now, `bytes` large.
    bool RoomToWrite(uint64_t bytes) const {
        return writes_.size() < kMinWritesInFlight ||
               (writes_.size() < kMaxWritesInFlight &&
                write_bytes_in_flight_ + bytes <= kMaxWriteBytesInFlight);
    }
    std::vector<Buffer> free_buffers_;
    AlignedBuffer block_pool_;
    std::vector<char*> free_blocks_;  // in block_pool_
    // Sorted by begin.
    std::vector<FixedRange> fixed_ranges_;
    // At most one eviction at a time.
    std::optional<Eviction> eviction_;
    uint64_t next_eviction_id_ = 1;
    // Refused notices: none starts before evict_after_; the last wait.
    std::chrono::steady_clock::time_point evict_after_;
    std::chrono::milliseconds evict_backoff_{0};
    // Evicting is to be tried again once the backoff ends.
    bool evict_retry_ = false;
    // Watermark eviction under way, for used bytes and for disk bytes: set
    // above the high watermark, cleared at the low one.
    bool evict_used_to_low_ = false;
    bool evict_disk_to_low_ = false;
    // The wave under way (from above the high watermark down to the low
    // one): the bytes it set out to evict (at its start, the larger of value
    // and disk bytes over the low watermark), and the value bytes the
    // listener kept. Once it kept kKeptPerWave times as many (and at least
    // kUnconditionalFloor of capacity), the rest of the wave evicts without
    // asking it to keep any: accesses everywhere (a clock gone back, or more
    // hot data than the disk holds), and asking again bounded.
    uint64_t wave_target_bytes_ = 0;
    uint64_t wave_kept_bytes_ = 0;
    bool wave_unconditional_ = false;
    bool EvictionBackingOff() const {
        return evict_backoff_.count() > 0 &&
               std::chrono::steady_clock::now() < evict_after_;
    }
    // The buckets that may be evicted, the next to go in front, by the
    // minute of their OrderTime (minute_order.h): written first for kFifo,
    // least recently read or written for kLru. Every change is O(1).
    detail::MinuteOrder<Bucket, &Bucket::order> order_;
    // kLru: one record per bucket in order_ (Bucket::access_slot), what
    // the access file is written from. access_seq_: the sequence number of
    // the last file written, or loaded at Open (0: none).
    std::vector<access_file::Record> access_;
    uint64_t access_seq_ = 0;
    // Changed since the last file was handed over; a write in flight.
    bool access_dirty_ = false;
    bool access_writing_ = false;
    std::chrono::steady_clock::time_point next_access_file_;
    // Keys of evicted buckets, and the bucket: their entries are erased a
    // few per round.
    std::deque<std::pair<std::string, uint64_t>> purge_;
    // Entries of evicted buckets still in objects_.
    uint64_t stale_entries_ = 0;

    // Open fds of committed buckets, most recently used first.
    std::list<Bucket*> lru_;
    size_t open_files_ = 0;
    size_t max_open_files_ = 0;
    // File sizes of writes not yet fallocated, and of unlinked files whose
    // blocks are not yet freed: what statvfs does not show yet.
    uint64_t unallocated_bytes_ = 0;
    uint64_t releasing_bytes_ = 0;
    // Memory alignment, and length and offset alignment, of O_DIRECT I/O.
    size_t dio_mem_align_ = bucket_format::kBlock;
    size_t dio_len_align_ = bucket_format::kBlock;
    // The larger of the two: values start at multiples of it in a bucket,
    // and are written straight from caller memory aligned to it. Read by
    // ReadCapacity on any thread.
    std::atomic<size_t> value_unit_{bucket_format::kBlock};
    // Counters and last seen free space; the rest of Stats is filled in by
    // PublishStats.
    Stats counters_;
    // Scans by id, with the buckets each has yet to hand over.
    std::unordered_map<uint64_t, ScanCursor> scan_cursors_;
    uint64_t next_scan_id_ = 1;
    // Set from any thread (SetBucketObserver), read on the IO thread.
    std::atomic<BucketObserver*> observer_{nullptr};
    // Listings of buckets by id (SubmitListBuckets): the buckets there were
    // at the first page, and how far it got.
    struct Listing {
        BucketSink sink;
        ListBucketsDone done;
        std::vector<uint64_t> ids;
        size_t next = 0;
        // A page is out; waiting for its next().
        bool waiting = false;
    };
    std::unordered_map<uint64_t, Listing> listings_;
    uint64_t next_listing_id_ = 1;

    // Reclaim-thread state; Close takes it over once the thread is stopped.
    // Set before Open starts the reclaim thread, then read only.
    int reclaim_open_flags_ = 0;
    // Set by Close: ops in flight finish without starting more.
    bool reclaim_stopping_ = false;
    std::unordered_map<uint64_t, ScanJob> scan_jobs_;
    std::unordered_map<uint64_t, NoticeJob> notice_jobs_;

    mutable std::mutex stats_mutex_;
    Stats published_;
};

}  // namespace mooncake::v2::local_engine
