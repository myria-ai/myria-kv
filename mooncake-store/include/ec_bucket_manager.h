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

#pragma once

// The master's EC bucket manager (mem1_ssd_ecN,
// docs/source/design/store/mooncake-2.0/erasure-coding.md 3, 4.3, 6, 15.3,
// 15.7): it learns the clients' local engine buckets from their EcHeartbeat
// calls, forms stripes of buckets on different fault domains, has a client
// that is in none of them (P) XOR them into a parity bucket, and keeps track
// of the stripes until one of their buckets goes. Its state is soft: not in
// the Simple HA WAL nor the checkpoint; a new leader starts a new one, with
// a new epoch, and the clients report their buckets and parities again in
// full (4.3).
//
// Threads and locks:
//  - Its own thread does all of the work, from an input queue (MPSC: the
//    RPC threads put, it takes). A call is queued whole or refused whole
//    (B1): the queue holds at most queue_capacity events, results and
//    parity headers.
//  - The RPC threads (Heartbeat) queue the call, then take the client's
//    tasks from its mailbox (a mutex a client): they never wait for the
//    thread.
//  - Two sharded tables, written by the thread only, read by other threads
//    (BGRL, EcStripeIdle): (owner, bucket) -> stripe for the data buckets of
//    the stripes, and stripe id -> stripe. A reader takes one shard's lock
//    shared for one lookup; the thread applies its changes in batches of at
//    most kEcViewBatch a lock hold, shards in turn (B9, R9). A stripe is
//    freed only after it left both tables, so a reader never sees a freed
//    one. Readers touch nothing but the stripe's last_access_min (atomic).
//  - Lock order: a BGRL thread holds a metadata shard lock (shared) when it
//    takes a table shard's. The thread takes no metadata lock at all (only
//    LocalSsdManager's registry lock, briefly and alone, to see which disks
//    are mounted), and holds at most one of its own locks at a time.

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <set>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <boost/functional/hash.hpp>
#include <ylt/util/tl/expected.hpp>

#include "rpc_types.h"
#include "types.h"

namespace mooncake {

struct EcPeer;  // ec_bucket_manager.cpp

// The bucket manager's constants (erasure-coding.md 3.1-3.3, 4.3, 15.3).
// Not flags: the design fixes them; Options takes other values for tests.
//
// Events, task results and parity headers queued at most (B1).
inline constexpr size_t kEcQueueCapacity = 65536;
// Stripes are formed at each Sealed event and at a tick this often (3.2).
inline constexpr std::chrono::milliseconds kEcTickInterval{1000};
// T: a stripe narrower than k is formed once the oldest bucket waiting has
// waited this long (3.2).
inline constexpr std::chrono::milliseconds kEcStripeTimeout{60000};
// A bucket waiting this long for a stripe is left unprotected (3.2, R11).
inline constexpr std::chrono::milliseconds kEcPendingMaxAge{300000};
// An encode task with no result after this long is cancelled, its members
// unprotected (3.3, B2).
inline constexpr std::chrono::milliseconds kEcEncodeTimeout{60000};
// A delete_parity task with no result after this long is given again, up
// to kEcDeleteParityAttempts times in all.
inline constexpr std::chrono::milliseconds kEcDeleteParityTimeout{60000};
inline constexpr uint32_t kEcDeleteParityAttempts = 3;
// After a start or a reset no stripe is formed until (4.3) every client
// heard from since (any EcHeartbeat) reported in full, and either every
// client with a mounted local disk at the start (some) did too, or the
// first has passed (two idle EcHeartbeat intervals: a client that is up
// was heard from by then; after a master started anew no disk is mounted
// at the start); or, whatever is left, once the second has.
inline constexpr std::chrono::milliseconds kEcResyncUnheardTimeout{20000};
inline constexpr std::chrono::milliseconds kEcResyncTimeout{60000};
// A client is alive while its last EcHeartbeat is at most this old: three
// of its idle heartbeats (10 s, 3.1.1). Its fault domain is alive while one
// of its clients is (3.1.3).
inline constexpr std::chrono::milliseconds kEcClientAliveTimeout{30000};
// Tasks handed out per EcHeartbeat reply; more_tasks says there are more.
inline constexpr size_t kEcMaxTasksPerReply = 64;
// Shards of the tables the BGRL threads read, and changes applied a lock
// hold (B9).
inline constexpr size_t kEcViewShards = 64;
inline constexpr size_t kEcViewBatch = 256;
// Rebuilds (7.4, 15.3 B2, 15.8): a stripe's rebuild is given this many times
// at most, again after a failure or a timeout once this backoff passed,
// doubled at each attempt up to the most (a member host's stall fails each
// rebuild that reads it: given again at once, they all failed); a task's
// timeout is twice its reads at the per-host rate, at least this; an unread
// bucket sealed longer ago than this share of the retention is not rebuilt;
// the retention of a client is the median age of its last so many buckets
// gone, the retention the median over the clients.
inline constexpr uint32_t kEcRebuildAttempts = 8;
inline constexpr std::chrono::milliseconds kEcRebuildBackoff{30000};
inline constexpr std::chrono::milliseconds kEcRebuildMaxBackoff{300000};
inline constexpr std::chrono::milliseconds kEcRebuildMinTimeout{60000};
inline constexpr double kEcRebuildCutoff = 0.8;
inline constexpr size_t kEcRetentionSamples = 32;

class EcBucketManager {
   public:
    using SteadyClock = std::chrono::steady_clock;
    struct Stripe;  // ec_bucket_manager.cpp
    struct StripeIdHash {
        size_t operator()(const EcStripeId& id) const {
            size_t h = 0;
            boost::hash_combine(h, id.epoch);
            boost::hash_combine(h, id.seq);
            return h;
        }
    };

    struct Options {
        // N of mem1_ssd_ecN, and --ec_min_stripe_width, --ec_fault_domain.
        uint32_t max_stripe_width = kDefaultEcMaxStripeWidth;
        uint32_t min_stripe_width = kDefaultEcMinStripeWidth;
        EcFaultDomain fault_domain = EcFaultDomain::HOST;
        // The host of a client's RPC address under fault_domain host; ""
        // for none (a loopback address): such a client is left out of EC
        // (3.1.3). MasterService gives ResolveMooncakeHostId.
        std::function<std::string(const std::string&)> host_of;
        // Whether a client has a mounted local disk; and those that have.
        // A client gone (not heard from, its disk not mounted) is forgotten;
        // the resync waits for those mounted at its start (4.3). Unset: none
        // mounted.
        std::function<bool(const UUID&)> is_mounted;
        std::function<std::vector<UUID>()> mounted_clients;
        // Whether a client is sub-healthy at the master (client-state.md
        // 3.1): no P of a new stripe. Unset: none is.
        std::function<bool(const UUID&)> is_fenced;

        // --ec_rebuild_read_bytes_per_host (7.4): what rebuilds read a
        // member host, bytes a second; the budget is this times the alive
        // fault domains.
        uint64_t rebuild_read_bytes_per_host =
            kDefaultEcRebuildReadBytesPerHost;

        // The constants above. tick 0: no tick but TickForTesting.
        std::chrono::milliseconds tick = kEcTickInterval;
        std::chrono::milliseconds stripe_timeout = kEcStripeTimeout;
        std::chrono::milliseconds pending_max_age = kEcPendingMaxAge;
        std::chrono::milliseconds encode_timeout = kEcEncodeTimeout;
        std::chrono::milliseconds delete_parity_timeout =
            kEcDeleteParityTimeout;
        std::chrono::milliseconds resync_timeout = kEcResyncTimeout;
        std::chrono::milliseconds resync_unheard_timeout =
            kEcResyncUnheardTimeout;
        std::chrono::milliseconds client_alive_timeout = kEcClientAliveTimeout;
        std::chrono::milliseconds rebuild_min_timeout = kEcRebuildMinTimeout;
        size_t queue_capacity = kEcQueueCapacity;
        size_t max_tasks_per_reply = kEcMaxTasksPerReply;
        // Clocks (tests): steady for the timers, wall (ms since the Unix
        // epoch) for the times the clients report and the last accesses.
        // Unset: the system's.
        std::function<SteadyClock::time_point()> steady_now;
        std::function<int64_t()> wall_ms;
        // The epoch (tests); 0: a random one (never 0).
        uint64_t epoch = 0;
    };

    explicit EcBucketManager(Options options);
    ~EcBucketManager();  // Stop()

    EcBucketManager(const EcBucketManager&) = delete;
    EcBucketManager& operator=(const EcBucketManager&) = delete;

    // Starts the thread. Stop ends it; what is queued is dropped, and
    // Heartbeat answers UNAVAILABLE_IN_CURRENT_STATUS from then on.
    void Start();
    void Stop();

    // The epoch of this bucket manager: the stripes it forms, and the
    // EcHeartbeat replies (4.3).
    uint64_t epoch() const { return epoch_; }

    // -- RPC threads ----------------------------------------------------------
    // EcHeartbeat (3.1.1): queues the call whole, or refuses it whole with
    // UNAVAILABLE_IN_CURRENT_STATUS when the queue cannot take it (it is
    // taken when the queue is empty, however large); a reply means taken.
    // The reply has the client's tasks (none while it owes a full report),
    // need_full while it owes one, and the epoch. O(1) besides moving the
    // request and copying the tasks out.
    tl::expected<EcHeartbeatResponse, ErrorCode> Heartbeat(
        EcHeartbeatRequest request);
    // EcStripeIdle (R17): for each stripe, ms since a read of one of its
    // members (minute resolution: since the end of that read's minute, 0
    // within it), kEcStripeInvalid for no stripe. O(1) a stripe: one shard
    // lock, one lookup.
    std::vector<int64_t> StripeIdle(const std::vector<EcStripeId>& stripes);
    // RemoveAll (R16): every bucket, stripe and task forgotten; every client
    // asked for a full report; no stripe formed until they reported (4.3).
    // The epoch stays. Queued: O(1) here.
    void Reset();

    // -- BGRL threads (R17, 15.4 D0) -----------------------------------------
    // Now, in minutes since the Unix epoch: once a call.
    uint32_t NowMinutes() const;
    // While it waits for the clients' full reports after its start or a
    // reset (4.3): the stripes are not known for sure, the queries give none.
    bool Resyncing() const {
        return resyncing_.load(std::memory_order_acquire);
    }

    // The stripes of one BatchGetReplicaListEc call (15.4 D0), into its
    // response's stripes and peers: each live stripe once, its k data
    // members in their order and then its parity; each member's real client
    // RPC address once in peers. One a call, on its thread. A stripe costs
    // O(k) once a call; a lookup of one already in it, one hash probe.
    class StripeViews {
       public:
        StripeViews(std::vector<EcStripeView>& stripes,
                    std::vector<std::string>& peers)
            : stripes_(stripes), peers_(peers) {}

       private:
        friend class EcBucketManager;
        // The stripe's index in stripes, added if new. Under its table
        // shard's lock: its members are not changed nor freed meanwhile.
        uint32_t Add(const Stripe& stripe);
        uint32_t PeerIndex(const EcPeer& peer);

        std::vector<EcStripeView>& stripes_;
        std::vector<std::string>& peers_;
        // By stripe id, not by address: a stripe ended and another made at
        // its address between two lookups is another stripe.
        std::unordered_map<EcStripeId, uint32_t, StripeIdHash> stripe_index_;
        // Keys into the peers' endpoints, which outlive the call (the
        // caller holds the bucket manager).
        std::unordered_map<std::string_view, uint32_t> peer_index_;
    };

    // A LOCAL_DISK replica, as the query has it: its owner, the endpoint
    // its readers reach it at, and where its value is in the owner's bucket.
    struct DiskReplica {
        UUID owner{0, 0};
        std::string_view endpoint;  // transport_endpoint
        uint32_t bucket_id{0};
        uint64_t offset{0};
        uint64_t size{0};
    };
    // A key whose LOCAL_DISK replica is `replica` was read (any of its
    // replicas): the replica's bucket's live stripe, if any, was read at
    // `now_min`, if later than it knows (R17). With `views`, the stripe's
    // index in them, if a reader can decode the value from it (15.4 D0):
    // the bucket's member is at the replica's endpoint (the same string),
    // and the value lies within the member's body and the parity's.
    // kNoEcStripe otherwise, for a bucket in no live stripe, and without
    // views. O(1): one shard lock shared, one lookup, one atomic load, at
    // most one compare-exchange a minute; and once a call a stripe, O(k) to
    // add it to the views.
    uint32_t Lookup(const DiskReplica& replica, uint32_t now_min,
                    StripeViews* views);
    void TouchBucket(const UUID& owner, uint32_t bucket_id, uint32_t now_min) {
        Lookup(DiskReplica{owner, {}, bucket_id, 0, 0}, now_min, nullptr);
    }

    // -- Degraded owners and rebuilds (erasure-coding.md 7, PR 5) ------------
    // Whether `client` is a data member of a stripe (encoding, adopting or
    // live): expired, and a new instance at its disk endpoint, it is
    // delisted once it is not (client-state.md 3.3). Any thread: O(1) under
    // a mutex.
    bool OwnsStripes(const UUID& client) const;
    // Whether `owner`'s bucket is in a live stripe: a degraded owner's
    // replica in it is readable and not stale (G2, G3). Any thread: O(1),
    // one table shard's lock shared.
    bool IsProtected(const UUID& owner, uint32_t bucket_id) const;
    // `client` expired, its local disk kept (G1, 4.3; client-state.md 3.2):
    // it is degraded. Its live stripes go to the rebuild queue (a second
    // degraded member, or a degraded parity, ends one); an adopting stripe
    // takes its member as its parity reported it. Waits until done and the
    // tables updated: its replicas in no live stripe are undecodable from
    // then (G2, G3).
    void DegradeClient(const UUID& client);
    // It came back, the same instance (G6): its rebuilds not under way are
    // cancelled; its buckets of stripes rebuilt meanwhile are deleted on it
    // (R15). Queued.
    void RecoverClient(const UUID& client);
    // Its degraded state ended (its TTL, no stripe left): forgotten as a
    // client gone, its rebuilds cancelled. Queued.
    void DepartClient(const UUID& client);
    // R3: whether `owner`'s bucket is a member, not the degraded one, of a
    // degraded stripe in the rebuild queue (read, or sealed within the
    // cutoff: 7.4). Such a stripe goes to the urgent queue. Any thread:
    // O(1), one shard lock shared, and a message queued once a stripe.
    bool KeepForRebuild(const UUID& owner, uint32_t bucket_id);

    // A stripe's rebuild in progress (given at least once, not ended): what
    // ReplaceLocalDisk checks its calls against (15.8), and the keys it made
    // P's, for its calls again after a timeout or an error (7.3: the same
    // answer). A task given again keeps it; the stripe's end drops it, or,
    // with a task handed out then, that task's result or timeout.
    struct RebuildRecord {
        EcStripeId stripe;
        UUID parity_client{0, 0};
        std::string parity_endpoint;  // P's LOCAL_DISK transport_endpoint
        UUID from_client{0, 0};       // X
        uint64_t from_bucket{0};
        uint32_t from_seal_tag{0};
        std::mutex mutex;
        // Scoped keys (tenant and key) this rebuild made P's, and the id of
        // P's replica it made: a call again answers for it as done (7.3),
        // a replica of P's of another id is not this rebuild's (15.8).
        // ~100 B a key: a bucket's keys (a few hundred) a rebuild.
        std::unordered_map<std::string, uint64_t> replaced;  // by mutex
    };
    // The rebuild `request` belongs to: its stripe's, by its P, of that
    // member. Null for none. Any thread: O(1) under a mutex.
    std::shared_ptr<RebuildRecord> FindRebuild(
        const ReplaceLocalDiskRequest& request) const;

    // -- Tests -------------------------------------------------------------
    // Waits until what was queued before is done, and the tables updated.
    void Flush();
    // A tick at the clock's now (Options::tick 0), waited for.
    void TickForTesting();
    // Holds the thread until the returned function is called (the queue
    // fills meanwhile).
    std::function<void()> PauseForTesting();

    struct StripeSnapshot {
        EcStripeId id;
        std::string state;  // encoding, adopting, live
        UUID parity_client{0, 0};
        uint64_t parity_bucket{0};
        uint64_t xor_len{0};
        // Data buckets: owner and bucket id, in the stripe's order.
        std::vector<std::pair<UUID, uint64_t>> members;
        uint32_t last_access_min{0};
        uint64_t task_id{0};
        // Rebuilds: a member's owner is degraded (its index); in the
        // normal or the urgent queue, waiting to be given again, or given;
        // decode reads counted; attempts.
        bool degraded{false};
        uint32_t degraded_member{0};
        std::string queue;  // "", "normal", "urgent", "backoff", "running"
        uint32_t decode_reads{0};
        uint32_t rebuild_attempts{0};
    };
    struct Snapshot {
        uint64_t epoch{0};
        bool resyncing{false};
        uint32_t alive_domains{0};
        std::vector<StripeSnapshot> stripes;  // by id
        // The buckets waiting, by fault domain, oldest first.
        std::map<std::string, std::vector<std::pair<UUID, uint64_t>>> pending;
        // The fault domain of each client known (empty: left out of EC).
        std::map<UUID, std::string> domains;
        // Data buckets known, per client.
        std::map<UUID, size_t> buckets;
        uint64_t protected_bytes{0};
        uint64_t unprotected_bytes{0};
        uint64_t parity_bytes{0};
        size_t tasks{0};  // outstanding
        // Counts since the start.
        uint64_t encode_issued{0}, encode_done{0}, encode_failed{0},
            encode_timed_out{0};
        uint64_t delete_parity_issued{0};
        uint64_t pending_dropped{0};
        uint64_t full_reports{0};
        uint64_t adopted{0}, rejected{0};
        // Members of reported stripes taken as their parity's header says,
        // their owner not reported (4.3, 15.8); those still unchecked, by
        // owner.
        uint64_t trusted_members{0};
        std::map<UUID, size_t> trusted;
        uint64_t late_results{0};
        uint64_t sealed_events{0}, gone_events{0};
        uint64_t heartbeats{0};
        std::map<std::string, uint64_t> invalidated;  // by cause
        // Rebuilds.
        std::set<UUID> degraded_clients;
        size_t queued_normal{0}, queued_urgent{0};
        // Of queued_normal, past the cutoff (not given), as of the last tick.
        size_t queued_past_cutoff{0};
        uint64_t rebuild_issued{0}, rebuild_ok{0}, rebuild_failed{0},
            rebuild_timed_out{0}, rebuild_given_up{0}, rebuilt_bytes{0};
        uint64_t kept_for_rebuild{0};
        // The retention estimate (ms; 0: none yet) and the seal time an
        // unread bucket needs to be rebuilt (wall ms; 0: any).
        int64_t retention_ms{0};
        int64_t rebuild_cutoff_ms{0};
        double rebuild_tokens{0};
        // Buckets of rebuilt stripes still on their owner (R15), by owner.
        std::map<UUID, size_t> orphans;
    };
    Snapshot SnapshotForTesting();

   private:
    struct Core;  // the thread's state, ec_bucket_manager.cpp
    struct Message;

    // A client's tasks, taken by the RPC thread answering it.
    struct Mailbox {
        struct Entry {
            EcTask task;
            SteadyClock::time_point deadline;
        };
        std::mutex mutex;
        std::deque<Entry> tasks;  // guarded by mutex
        // The degraded stripes this client is the parity of, in the rebuild
        // queue (R3): every reply has them all. Set by the thread at its
        // ticks; guarded by mutex.
        std::vector<EcStripeId> degraded;
        // Set while the client owes a full report (from its first call, and
        // again after a reset); cleared once one is complete.
        std::atomic<bool> need_full{true};
    };

    // (owner, bucket) of a data bucket in a stripe.
    struct BucketKey {
        UUID owner{0, 0};
        uint32_t bucket_id{0};
        bool operator==(const BucketKey&) const = default;
    };
    struct BucketKeyHash {
        size_t operator()(const BucketKey& key) const {
            size_t h = 0;
            boost::hash_combine(h, key.owner.first);
            boost::hash_combine(h, key.owner.second);
            boost::hash_combine(h, key.bucket_id);
            return h;
        }
    };
    // About 72 B an entry (node 56 B, bucket 8 B): ~39 MB for the 540k data
    // buckets of a large cluster all protected; the stripe table ~48 B a stripe.
    // A data bucket of a live stripe: the stripe, and the bucket's index in
    // its members.
    struct BucketEntry {
        Stripe* stripe{nullptr};
        uint32_t member{0};
    };
    struct alignas(64) BucketShard {
        mutable std::shared_mutex mutex;
        std::unordered_map<BucketKey, BucketEntry, BucketKeyHash> map;
    };
    struct alignas(64) StripeShard {
        std::shared_mutex mutex;
        std::unordered_map<EcStripeId, Stripe*, StripeIdHash> map;
    };
    // A change of the tables, applied by the thread (ApplyViewOps).
    struct ViewOp {
        bool insert{true};
        bool stripe_table{false};
        BucketKey bucket;
        EcStripeId stripe_id;
        Stripe* stripe{nullptr};
        uint32_t member{0};  // the bucket table's
    };

    std::shared_ptr<Mailbox> MailboxOf(const UUID& client_id);
    void Enqueue(Message message);
    // Queues a message whose `done` the thread calls once it and all before
    // it are done, and waits for that.
    void RunAndWait(Message message);
    void Run();
    void ApplyViewOps();
    static size_t ShardOf(const BucketKey& key);
    static size_t ShardOf(const EcStripeId& id);
    SteadyClock::time_point SteadyNow() const;
    int64_t WallMs() const;

    const Options options_;
    const uint64_t epoch_;

    std::mutex queue_mutex_;
    std::condition_variable queue_cv_;
    std::deque<Message> queue_;  // guarded by queue_mutex_
    size_t queued_items_{0};     // guarded by queue_mutex_
    bool stopping_{false};       // guarded by queue_mutex_
    std::atomic<bool> running_{false};
    // Resyncing(): set by the thread (Core::resync), read by the queries.
    std::atomic<bool> resyncing_{true};
    // KeepForRebuild(): unread degraded stripes sealed before this (wall ms)
    // are not worth rebuilding; 0: none is too old. Set at the ticks.
    std::atomic<int64_t> rebuild_cutoff_ms_{0};
    std::thread thread_;

    // OwnsStripes(): per client, the stripes it is a data member of. Kept
    // by the thread, read by the client monitor.
    mutable std::mutex owners_mutex_;
    std::unordered_map<UUID, uint32_t, boost::hash<UUID>>
        member_stripes_;  // guarded by owners_mutex_

    // FindRebuild(): set by the thread, read by ReplaceLocalDisk.
    mutable std::mutex rebuilds_mutex_;
    std::unordered_map<EcStripeId, std::shared_ptr<RebuildRecord>,
                       StripeIdHash>
        rebuilds_;  // guarded by rebuilds_mutex_

    // Decode reads (7.4 R2): stripes whose count the queries raised since
    // the thread last ordered them; one entry a stripe until then.
    std::mutex read_stripes_mutex_;
    std::vector<EcStripeId> read_stripes_;  // guarded by read_stripes_mutex_

    std::mutex mailboxes_mutex_;
    std::unordered_map<UUID, std::shared_ptr<Mailbox>, boost::hash<UUID>>
        mailboxes_;  // guarded by mailboxes_mutex_

    std::array<BucketShard, kEcViewShards> bucket_view_;
    std::array<StripeShard, kEcViewShards> stripe_view_;
    // The thread's: pending changes of the tables.
    std::vector<ViewOp> view_ops_;

    std::unique_ptr<Core> core_;

    friend struct Core;
};

}  // namespace mooncake
