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

// The real client's part in erasure coding across hosts
// (docs/source/design/store/mooncake-2.0/erasure-coding.md, PR 3): this
// client's buckets reported to the master's BucketManager, and the tasks it
// hands out run here.
//  - EcHeartbeat (3.1.1): the master without it, or answering EC off, leaves
//    EC off: nothing else is done, and it is asked again every
//    probe_interval and at a new leader (section 13). EC on (active()):
//    the local engine's bucket events (BucketObserver) go into an outbox
//    (3.1.2), sent at most every min_interval while there are any, else a
//    heartbeat every idle_interval for tasks; a full report (every bucket,
//    every parity's header, paged) at the start, at a new ec_epoch, when the
//    master asks, and after the outbox overflowed.
//  - Encoding (3.3, 3.4, 15.3 B5-B7) on this host as the stripe's P: each
//    member's meta region and body read from its real client
//    (DataPath::ReadBucketRanges, Priority::kP2) in chunks, at most two in
//    flight per member and kInFlightChunks here, paced (R10); XORed on a
//    worker of its own (R7); written as one put of one value under the
//    stripe's parity key (header, the members' meta regions, the XOR of
//    their bodies 4 KiB aligned); reported with where it is. A member that
//    fails or is of another seal tag is left out, if two are left.
//  - delete_parity and delete_bucket tasks.
//  - Rebuilds (7.2, 7.3, 15.8, PR 5) on this host as the stripe's P, one at
//    a time (7.4), all of it at Priority::kP2: the member's meta copy and
//    the XOR body read from the parity on this disk, the other members'
//    bodies from their real clients as an encode reads them (receive
//    chunks, the XOR worker) XORed in, into an accumulator as long as the
//    member's body; each value checked against its record's crc (a value
//    that does not match is dropped), written as any value is, made this
//    client's LOCAL_DISK replica at the master (ReplaceLocalDisk), deleted
//    here when the master says it is gone. Done again from scratch when
//    given again: the master's replacement is conditional.
//  - DiskTier asks the master, through it, how long ago the members of
//    the stripes of parity buckets it is about to evict were read
//    (EcStripeIdle, R17); a parity of a stripe the master says is degraded
//    is kept whatever that says (R3), as far as the engine keeps any.
//  - Decode reads (section 5, PR 4) are the data path's: on while EC is
//    (DataPath::SetEcReads), its decode staging readied the first time.
//
// Threads: the control executor runs every coroutine; the local engine's
// callbacks (its IO thread) only queue events under a mutex; XOR and copies
// on one worker of its own; TE registration on the blocking workers. The
// receive chunks (TE memory) are registered at the first time EC is on,
// and kept until Stop; that failing leaves EC off.
#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <async_simple/coro/Lazy.h>
#include <async_simple/coro/Mutex.h>
#include <ylt/coro_io/io_context_pool.hpp>
#include <ylt/util/tl/expected.hpp>

#include "mooncake_v2/common/error_code.h"
#include "mooncake_v2/legacy_master/master_client.h"
#include "mooncake_v2/local_engine/local_engine.h"
#include "mooncake_v2/master_router/master_router.h"
#include "mooncake_v2/real_client/data_path.h"
#include "mooncake_v2/real_client/master_session.h"
#include "mooncake_v2/real_client/reserved_keys.h"
#include "mooncake_v2/real_client/runtime.h"

namespace mooncake {
class TransferEngine;
}

namespace mooncake::v2::real_client {

class StagingPool;

namespace ec {

// A parity's key (4.3): the reserved prefix, "ec/", the stripe id in 32
// hex digits (epoch, then seq).
inline constexpr std::string_view kParityKeyPrefix{"\0\0mooncake_v2/ec/", 17};
std::string ParityKey(const lm::EcStripeId& stripe);
// The stripe of a parity's key; nullopt for any other key.
std::optional<lm::EcStripeId> ParityStripe(std::string_view key);

// A parity value (3.4): its header at offset 0, the copies of the members'
// meta regions after it, and the XOR of their bodies (the shorter ones
// padded with zeros) at xor_off, a multiple of kParityAlign. Offsets in the
// value; reports give them in the parity bucket's file. The header,
// little-endian: magic, format, its length in bytes, the crc32c of what
// follows these four (kParityPrefixBytes), then the stripe, xor_off,
// xor_len and the members.
struct ParityMember {
    lm::Uuid client_id{0, 0};
    std::string endpoint;
    uint64_t bucket_id = 0;
    uint64_t body_len = 0;
    uint32_t seal_tag = 0;
    uint64_t meta_off = 0;
    uint64_t meta_len = 0;

    bool operator==(const ParityMember&) const = default;
};
struct ParityHeader {
    lm::EcStripeId stripe;
    std::vector<ParityMember> members;
    uint64_t xor_off = 0;
    uint64_t xor_len = 0;

    bool operator==(const ParityHeader&) const = default;
};
inline constexpr uint32_t kParityMagic = 0x5045434d;  // "MCEP"
inline constexpr uint32_t kParityFormat = 1;
inline constexpr size_t kParityPrefixBytes = 16;
inline constexpr uint64_t kParityAlign = 4096;
size_t ParityHeaderBytes(const ParityHeader& header);
// Places the meta copies after the header and the XOR body at the next
// kParityAlign: sets meta_off and xor_off, and xor_len (the longest body).
// The value's length.
uint64_t LayOutParity(ParityHeader& header);
// ParityHeaderBytes(header) bytes at `out`.
void EncodeParityHeader(const ParityHeader& header, char* out);
// The header's length, from its first kParityPrefixBytes; nullopt when
// they are not a parity header's.
std::optional<uint32_t> ParityHeaderLength(std::string_view prefix);
// nullopt: not a whole, well-formed header.
std::optional<ParityHeader> DecodeParityHeader(std::string_view bytes);

// dst ^= src, `n` bytes.
void XorInto(char* dst, const char* src, size_t n);

// The bucket events not sent yet, oldest first (3.1.2): a Sealed and a
// Gone of one data bucket both unsent cancel each other, a parity bucket's
// (EcBucketInfo::parity) never: they are told in order; past `limit` events
// it is cleared, and the caller reports in full. Events taken out to be sent
// are no longer cancelled; those not taken by the master are put back in
// front, in order. Not thread safe.
class Outbox {
   public:
    explicit Outbox(size_t limit) : limit_(limit) {}
    // False: it overflowed, and was cleared.
    bool Sealed(const lm::EcBucketInfo& bucket);
    bool Gone(uint64_t bucket_id);
    std::vector<lm::EcEvent> Take(size_t max);
    void PutBack(std::vector<lm::EcEvent> events);
    void Clear();
    size_t size() const { return live_; }

   private:
    bool Full() const { return live_ >= limit_; }
    // Drops the cancelled entries (kept until then: an index of the unsent
    // Sealed ones points into the deque).
    void Compact();
    struct Entry {
        lm::EcEvent event;
        bool cancelled = false;
        bool sent = false;  // put back after a heartbeat not taken
    };
    std::deque<Entry> entries_;
    uint64_t front_seq_ = 0;  // of entries_.front()
    // The Sealed events not taken yet, by bucket: their seq.
    std::unordered_map<uint64_t, uint64_t> unsent_sealed_;
    size_t live_ = 0;  // entries not cancelled
    size_t limit_;
};

// Paces reads to `rate` bytes a second, letting them go at once while that
// is at most `burst` bytes ahead of now: each read asked is given its turn,
// in order. Not thread safe.
class Pacer {
   public:
    using Clock = std::chrono::steady_clock;
    Pacer(uint64_t rate, uint64_t burst) : rate_(rate), burst_(burst) {}
    // How long a read of `bytes` asked at `now` waits for its turn.
    Clock::duration Take(Clock::time_point now, uint64_t bytes);

   private:
    Clock::duration Of(uint64_t bytes) const;
    uint64_t rate_, burst_;
    Clock::time_point next_{};  // when the reads asked so far are due
};

}  // namespace ec

class EcAgent : public local_engine::BucketObserver {
   public:
    // The decode staging (R8), as section 9 has it.
    static constexpr size_t kDecodeStagingBytes = size_t{64} << 20;
    struct Options {
        // This real client's RPC address (DiskTier::Options::endpoint):
        // where other hosts read its buckets.
        std::string endpoint;
        // 3.1.1: with events (or task results) a heartbeat at most this
        // often, without one this often (for tasks); EC off, probed this
        // often. A heartbeat not taken is sent again after `retry`,
        // doubling up to idle_interval.
        std::chrono::milliseconds min_interval{1000};
        std::chrono::milliseconds idle_interval{10000};
        std::chrono::milliseconds probe_interval{60000};
        std::chrono::milliseconds retry{1000};
        // Events per heartbeat; the outbox's limit (3.1.2); a full report's
        // page, about.
        size_t max_events = 4096;
        size_t outbox_limit = 65536;
        size_t page_bytes = size_t{1} << 20;
        // A full report the master asks for (need_full) comes at least this
        // long after the last: it may ask again before it took that one.
        std::chrono::milliseconds full_gap{10000};
        // The receive chunks (kRecvChunks). Tests make them fewer.
        size_t receive_chunks = kRecvChunks;
        // Encoding (B7): bodies read in chunks of this size. Tests make it
        // smaller.
        uint64_t chunk_bytes = uint64_t{4} << 20;
        // Decode reads (R8, 9): the data path's decode staging, TE memory,
        // mapped and registered the first time EC is on. Tests make it
        // smaller.
        size_t decode_staging_bytes = kDecodeStagingBytes;
    };
    // Encodes at once (3.1.2: one or two tasks), each with an accumulator;
    // more wait, up to kMaxQueued, beyond which tasks fail at once. A
    // rebuild takes one of their accumulators too, ahead of the encodes
    // waiting, one at a time (7.4); as many wait.
    static constexpr size_t kMaxEncodes = 2;
    static constexpr size_t kMaxQueued = 64;
    // Receive chunks (B6), TE memory: 32 MiB with 4 MiB chunks, of which
    // kInFlightChunks in use at once: the bytes in flight to this host for
    // encoding and rebuilding (R10), 8 MiB (integration round 1 had all 32:
    // the foreground's remote SSD reads p99 +12%, puts p99 +41%), each
    // member at most kChunksPerMember. A chunk a member may still write
    // into, its read given up on without its end told, is quarantined until
    // it is (DataPath::QuarantineUntilSettled): the others are spare for
    // that, the in-flight bytes kept while there are; with no chunk left
    // outside the quarantine that a read fits in, a task fails
    // (BUFFER_OVERFLOW).
    static constexpr size_t kRecvChunks = 8;
    static constexpr size_t kInFlightChunks = 2;
    static constexpr size_t kChunksPerMember = 2;
    // Encode reads (not rebuilds: the master budgets those, 7.4) asked of
    // other hosts at most this fast from this host, bytes a second, at
    // most kEncodeReadBurst ahead (R10): steadier than the in-flight cap
    // alone, and above what a host writes (250 MB/s in integration round
    // 1), so that encoding keeps up.
    static constexpr uint64_t kEncodeReadRate = uint64_t{400} << 20;
    static constexpr uint64_t kEncodeReadBurst = uint64_t{4} << 20;
    // A chunk (or meta region piece) that fails is read once more, unless
    // its bucket is not there.
    static constexpr int kChunkAttempts = 2;
    // A rebuild's ReplaceLocalDisk: keys per call (15.8), and tries of a
    // call the master did not answer (100 ms, then 200 ms apart).
    static constexpr size_t kReplaceBatch = 1024;
    static constexpr int kReplaceAttempts = 3;

    // `blocking`: where TE registration runs (the write workers).
    EcAgent(Options options, MasterSession* session,
            local_engine::LocalEngine* engine, DataPath* data,
            TransferEngine* transfer_engine, WorkerPool* blocking,
            coro_io::ExecutorWrapper<>* control);
    ~EcAgent() override;  // Stop()

    // Starts probing the master. Not on the control executor.
    void Start();
    // Ends everything, the tasks given up, and waits for them; the local
    // engine no longer told to observe. Not on the control executor.
    void Stop();
    // master-router's callback (any thread, while running): a new leader of
    // the home cluster is asked at once.
    void LeaderChanged(const master_router::Route& route);

    // EC on: the master answered so, and this client reports to it. Any
    // thread.
    bool active() const { return active_.load(); }

    // DiskTier's (control executor): returns once the master told whether
    // EC is on (the first probe answered), or after `max`; a rescan's
    // registrations carry the values' locations only with it on.
    async_simple::coro::Lazy<void> WaitKnown(std::chrono::milliseconds max);
    // DiskTier's (control executor): EcStripeIdle of these stripes, one
    // idle time (ms, -1 not a stripe) each.
    async_simple::coro::Lazy<tl::expected<std::vector<int64_t>, ErrorCode>>
    StripeIdle(std::vector<lm::EcStripeId> stripes);
    // The parity buckets of these stripes were kept, their members read
    // `idle` ago (R17): their latest access, for the full reports.
    void ParitiesKept(
        const std::vector<std::pair<lm::EcStripeId, std::chrono::milliseconds>>&
            kept);
    // DiskTier's (any thread): whether the master's latest answer said the
    // stripe is degraded (R3, 15.8): its parity is kept.
    bool Degraded(const lm::EcStripeId& stripe) const;
    // The parity buckets of these degraded stripes were kept; each with
    // how long ago the master saw its members read (ms), -1 if not known.
    void DegradedKept(
        const std::vector<std::pair<lm::EcStripeId, int64_t>>& kept);

    // The local engine's (its IO thread).
    void OnSealed(const local_engine::BucketInfo& bucket) override;
    void OnGone(uint64_t bucket_id) override;

    struct Stats {
        // -1 not known yet, 0 off (the master without EC, or EC off on it),
        // 1 on.
        int state = -1;
        bool ever_active = false;
        uint64_t ec_epoch = 0;
        uint64_t probes = 0;
        uint64_t heartbeats = 0, heartbeat_failures = 0;
        uint64_t full_reports = 0, full_pages = 0;
        uint64_t events_sent = 0;
        uint64_t outbox = 0, outbox_overflows = 0;
        uint64_t epoch_changes = 0;
        // By task type (lm::kEcTask*, 0 for another).
        std::array<uint64_t, 5> tasks_received{}, tasks_done{}, tasks_failed{};
        // Not run: given before the first full report, of an epoch over, or
        // given up (EC off, stopping).
        uint64_t tasks_dropped = 0;
        uint64_t encode_read_bytes = 0, parity_bytes = 0;
        uint64_t dropped_members = 0;
        // Encodes done whose parity bucket went (evicted, deleted) before
        // the master took the result: reported failed (OBJECT_NOT_FOUND,
        // no parity), counted done before if it went after their end.
        uint64_t encode_parity_gone = 0;
        // Parity buckets on this disk; deleted.
        uint64_t parities = 0, parities_deleted = 0;
        // EcStripeIdle: calls, stripes asked, failures; parity buckets
        // kept.
        uint64_t stripe_idle_calls = 0, stripe_idle_stripes = 0,
                 stripe_idle_failures = 0, stripe_idle_kept = 0;
        // Rebuilds (15.8): run (their results told or not: given up);
        // bytes read for them (the parity's here, the other members');
        // values written, and their bytes; values dropped, their crc not
        // their record's (or past the body).
        uint64_t rebuilds = 0, rebuild_read_bytes = 0, rebuild_keys = 0,
                 rebuild_bytes = 0, rebuild_crc_dropped = 0;
        // ReplaceLocalDisk's answers, by lm::kReplace* (0 for another).
        std::array<uint64_t, 4> replace_results{};
        // The stripes the master said are degraded (its latest answer), and
        // parity buckets kept for it (R3).
        uint64_t degraded = 0, degraded_kept = 0;
    };
    Stats GetStats() const;

   private:
    struct Job;
    struct Parity;
    struct Round;
    struct Found;

    async_simple::coro::Lazy<void> Run();
    void Spawn(async_simple::coro::Lazy<void> lazy);
    // The master client, connected to the session's master.
    async_simple::coro::Lazy<lm::MasterClient*> Master();
    lm::EcHeartbeatRequest Request() const;
    // EC off or not known: asks; how long until the next probe.
    async_simple::coro::Lazy<std::chrono::milliseconds> Probe();
    async_simple::coro::Lazy<bool> Activate(
        const lm::EcHeartbeatResponse& response);
    // EC off: `disabled` the master said so (its parities go), else it
    // does not have EcHeartbeat.
    void Deactivate(bool disabled);
    // What a response tells. kGoOn: as it was; kEpoch: a new epoch (a full
    // report from scratch); kOff: EC is off.
    enum class Told { kGoOn, kEpoch, kOff };
    Told Answered(const lm::EcHeartbeatResponse& response, bool full_page);
    // A failed heartbeat: kOff when the master does not have it.
    Told Failed(ErrorCode error);
    void NewEpoch(uint64_t epoch);
    // An answer's degraded stripes, what holds from now on.
    void SetDegraded(std::vector<lm::EcStripeId> stripes);
    // The task results `which` picks, not sent; an encode's parity among
    // them deleted (never taken: the task is not done).
    template <typename Which>
    void DropResults(Which which);
    // One incremental heartbeat; false if it failed.
    async_simple::coro::Lazy<bool> Beat();
    // The results sent in a heartbeat the master answered, of its epoch.
    void Taken(const std::vector<uint64_t>& sent);
    // Before results are sent: those whose parity bucket went since they
    // were done (gone_results_) made failed. ParityGone makes one so; under
    // mutex_.
    void SettleResults();
    void ParityGone(lm::EcTaskResult& result);
    // A full report, every page (each sent again until taken, or EC goes
    // off); false if the buckets could not be listed. A new epoch on the
    // way leaves need_full_ set: one from scratch next.
    async_simple::coro::Lazy<bool> FullReport();
    // The buckets now, the outbox cleared at the first page (the events
    // after it are what the listing does not tell).
    async_simple::coro::Lazy<
        tl::expected<std::vector<local_engine::BucketInfo>, ErrorCode>>
    Snapshot();
    // At the first full report: the parity keys on the disk (a scan), and
    // their headers read for the buckets listed.
    async_simple::coro::Lazy<std::vector<Found>> ScanParities();
    async_simple::coro::Lazy<void> LoadParities(
        const std::vector<Found>& found,
        const std::vector<local_engine::BucketInfo>& listing,
        std::set<uint64_t>& skip);
    // Sleeps until the next heartbeat is due, or something to send came.
    async_simple::coro::Lazy<void> WaitForBeat();
    bool HasWork() const;

    // Tasks.
    void Accept(std::vector<lm::EcTask> tasks);
    // The tasks waiting for an accumulator started, while one is free: a
    // rebuild first (none running), then encodes.
    void StartQueued();
    void Finish(const std::shared_ptr<Job>& job, lm::EcTaskResult result);
    async_simple::coro::Lazy<void> Encode(std::shared_ptr<Job> job,
                                          size_t slot);
    async_simple::coro::Lazy<ErrorCode> EncodeRun(Job& job, size_t slot,
                                                  lm::EcTaskResult& result);
    async_simple::coro::Lazy<void> Rebuild(std::shared_ptr<Job> job,
                                           size_t slot);
    async_simple::coro::Lazy<ErrorCode> RebuildRun(Job& job, size_t slot);
    // ReplaceLocalDisk, tried again (kReplaceAttempts) while the master
    // does not answer.
    async_simple::coro::Lazy<tl::expected<std::vector<uint8_t>, ErrorCode>>
    Replace(Job& job, const lm::ReplaceLocalDiskRequest& request);
    // A member's meta region into `out`; a member's body chunks into the
    // round's accumulator (kChunksPerMember lanes), Round::length of it.
    async_simple::coro::Lazy<ErrorCode> ReadMeta(Job& job,
                                                 const lm::EcMember& member,
                                                 std::string& out);
    async_simple::coro::Lazy<ErrorCode> ReadBody(Job& job, Round& round,
                                                 size_t member);
    async_simple::coro::Lazy<void> BodyLane(Job& job, Round& round,
                                            size_t member);
    // One range of a member into a receive chunk, tried kChunkAttempts
    // times, each try one of kInFlightChunks, an encode's paced
    // (PaceEncodeRead); `use` on the chunk once read (on the XOR worker). A
    // chunk the member may still write into is quarantined, a try after it
    // made into another. BUFFER_OVERFLOW: no chunk the range fits in, the
    // quarantine holding them.
    async_simple::coro::Lazy<ErrorCode> ReadChunk(
        Job& job, const lm::EcMember& member, uint64_t offset, uint64_t length,
        std::function<void(const char*)> use);
    // One of kInFlightChunks, once one is free (in turn); given back.
    async_simple::coro::Lazy<void> TakeFlight();
    void LeaveFlight();
    // Before an encode read of `bytes`: waits for its turn at
    // kEncodeReadRate (encode_pacer_). False: stopping.
    async_simple::coro::Lazy<bool> PaceEncodeRead(uint64_t bytes);
    // The parity put, under parity_mutex_; the put's location and bucket.
    struct Written {
        ErrorCode result = ErrorCode::INTERNAL_ERROR;
        local_engine::Location location;
        local_engine::BucketInfo bucket;
        bool sealed = false;  // its bucket's OnSealed seen
    };
    async_simple::coro::Lazy<Written> PutParity(Job& job,
                                                const ec::ParityHeader& header,
                                                char* value, uint64_t length);
    // The put's callback (engine IO thread).
    void ParityWritten(const Job& job, const ec::ParityHeader& header,
                       ErrorCode result, local_engine::Location location,
                       Written& written);
    async_simple::coro::Lazy<void> RemoveParity(lm::EcStripeId stripe);
    async_simple::coro::Lazy<void> DeleteParity(std::shared_ptr<Job> job);
    async_simple::coro::Lazy<void> DeleteBuckets();
    // An accumulator of at least `bytes` (slot: one per encode at once);
    // on the XOR worker. Null if it cannot be mapped.
    async_simple::coro::Lazy<char*> Accumulator(size_t slot, uint64_t bytes);
    void FreeAccumulators();

    // Under mutex_ (engine IO thread and control).
    void SealedLocked(const local_engine::BucketInfo& bucket,
                      const Parity* parity);
    void GoneLocked(uint64_t bucket_id);
    lm::EcParityHeader WireHeaderLocked(const Parity& parity) const;

    Options options_;
    MasterSession* session_;
    local_engine::LocalEngine* engine_;
    DataPath* data_;
    TransferEngine* te_;
    WorkerPool* blocking_;
    coro_io::ExecutorWrapper<>* control_;

    // Control executor only.
    lm::MasterClient master_;
    uint64_t generation_ = 0;  // the session's reconnects
    std::string left_;         // the leader LeaderChanged closed
    Sleeper sleeper_;          // the heartbeat loop's; Wake: something to send
    Sleeper task_sleeper_;     // the tasks'
    int state_ = -1;           // as Stats::state
    std::string off_logged_;   // the master whose EC off was said, and why
    bool need_full_ = true;
    bool restart_report_ = false;  // a new leader: a full report anew
    bool discovered_ = false;      // the parities on the disk known
    std::chrono::milliseconds probe_retry_{1000};  // after a probe failed
    bool beat_now_ = false;  // a leader change, more tasks, a backlog
    std::chrono::steady_clock::time_point last_beat_{};
    std::chrono::steady_clock::time_point last_full_{};
    std::chrono::milliseconds backoff_{0};
    struct PendingResult {
        lm::EcTaskResult result;
        uint8_t type = 0;
        uint64_t epoch = 0;
    };
    std::vector<PendingResult> results_;
    std::map<uint64_t, std::shared_ptr<Job>> jobs_;  // by task id
    std::deque<std::shared_ptr<Job>> queued_;        // encodes waiting
    std::deque<std::shared_ptr<Job>> rebuilds_;      // rebuilds waiting
    bool rebuilding_ = false;                        // one is running
    std::array<bool, kMaxEncodes> slot_busy_{};
    std::vector<std::shared_ptr<Job>> bucket_deletes_;
    bool deleting_buckets_ = false;
    // Held while a parity is put, and while a full report lists the
    // buckets: a listed bucket is a parity's or not, known.
    async_simple::coro::Mutex parity_mutex_;
    std::unique_ptr<StagingPool> recv_;  // the receive chunks, TE memory
    bool recv_registered_ = false;
    // The reads into receive chunks now (TakeFlight), and those waiting for
    // one of kInFlightChunks; the encode reads' pace (PaceEncodeRead).
    size_t flying_ = 0;
    std::deque<OneShot*> flight_waiters_;
    ec::Pacer encode_pacer_{kEncodeReadRate, kEncodeReadBurst};
    std::unique_ptr<WorkerPool> xor_;  // the XOR worker
    struct Slot {
        char* base = nullptr;
        size_t size = 0;
    };
    std::array<Slot, kMaxEncodes> accumulators_{};

    std::atomic<bool> active_{false};
    std::atomic<uint64_t> epoch_{0};  // the latest response's ec_epoch
    std::atomic<bool> stopping_{false};
    std::atomic<bool> wake_scheduled_{false};
    InFlight in_flight_;
    bool started_ = false;
    bool stopped_ = false;

    // The local engine's events and what they need, under mutex_.
    mutable std::mutex mutex_;
    bool observing_ = false;
    ec::Outbox outbox_;
    // Bumped when the outbox is cleared: events of a heartbeat that failed
    // are put back only into the outbox they came from.
    uint64_t outbox_generation_ = 0;
    bool overflowed_ = false;  // since the last full report's snapshot
    // Sealed events held while a parity is put: which bucket is its, the
    // put's callback tells.
    int parity_puts_ = 0;
    std::vector<local_engine::BucketInfo> held_;
    // The parity buckets on this disk, by bucket id; and by stripe.
    std::map<uint64_t, std::unique_ptr<Parity>> parities_;
    std::map<lm::EcStripeId, uint64_t> parity_bucket_;
    // Encodes (task ids) whose parity bucket went before the master took
    // their result (Parity::pending_task at OnGone): reported failed.
    std::unordered_set<uint64_t> gone_results_;
    // While the first full report finds the parities: the buckets gone.
    bool discovering_ = false;
    std::unordered_set<uint64_t> gone_while_discovering_;
    // The degraded stripes of the master's latest answer (R3), sorted.
    std::vector<lm::EcStripeId> degraded_;

    struct Counters {
        std::atomic<int> state{-1};
        std::atomic<bool> ever_active{false};
        std::atomic<uint64_t> probes{0}, heartbeats{0}, heartbeat_failures{0},
            full_reports{0}, full_pages{0}, events_sent{0}, outbox_overflows{0},
            epoch_changes{0}, tasks_dropped{0}, encode_read_bytes{0},
            parity_bytes{0}, dropped_members{0}, encode_parity_gone{0},
            parities_deleted{0}, stripe_idle_calls{0}, stripe_idle_stripes{0},
            stripe_idle_failures{0}, stripe_idle_kept{0}, rebuilds{0},
            rebuild_read_bytes{0}, rebuild_keys{0}, rebuild_bytes{0},
            rebuild_crc_dropped{0}, degraded{0}, degraded_kept{0};
        std::array<std::atomic<uint64_t>, 5> tasks_received{}, tasks_done{},
            tasks_failed{};
        std::array<std::atomic<uint64_t>, 4> replace_results{};
    };
    Counters counters_;
};

}  // namespace mooncake::v2::real_client
