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

#include "ec_bucket_manager.h"

#include <glog/logging.h>

#include <algorithm>
#include <future>
#include <limits>
#include <optional>
#include <random>
#include <set>
#include <string_view>
#include <tuple>
#include <unordered_set>

#include "ec_metrics.h"

namespace mooncake {

namespace {

using Clock = EcBucketManager::SteadyClock;
using std::chrono::duration_cast;
using std::chrono::milliseconds;

constexpr uint32_t kNoIndex = std::numeric_limits<uint32_t>::max();
// A data bucket beyond 32 bits has no location (R14): never a member.
constexpr uint64_t kMaxMemberBucket = std::numeric_limits<uint32_t>::max();
constexpr int64_t kMsPerMinute = 60 * 1000;
static_assert((kEcViewShards & (kEcViewShards - 1)) == 0 &&
                  kEcViewShards >= 2 && kEcViewShards <= 1024,
              "kEcViewShards is a power of 2");
constexpr int kEcViewShardBits = [] {
    int bits = 0;
    while ((size_t{1} << bits) < kEcViewShards) ++bits;
    return bits;
}();

uint64_t RandomEpoch() {
    std::random_device device;
    std::mt19937_64 generator(
        (static_cast<uint64_t>(device()) << 32) ^ device() ^
        static_cast<uint64_t>(Clock::now().time_since_epoch().count()));
    uint64_t epoch = 0;
    while (epoch == 0) epoch = generator();
    return epoch;
}

std::string_view TrimSpaces(std::string_view text) {
    const auto first = text.find_first_not_of(" \t\r\n");
    if (first == std::string_view::npos) return {};
    const auto last = text.find_last_not_of(" \t\r\n");
    return text.substr(first, last - first + 1);
}

// The top bits of a multiplicative hash: the shard of a table.
size_t ShardBits(size_t hash) {
    return static_cast<size_t>(
        (static_cast<uint64_t>(hash) * 0x9E3779B97F4A7C15ULL) >>
        (64 - kEcViewShardBits));
}

// ec_stripe_invalidated_total causes.
constexpr const char* kCauseMemberGone = "member_gone";
constexpr const char* kCauseParityEvicted = "parity_evicted";
constexpr const char* kCauseParityGone = "parity_gone";
constexpr const char* kCauseRebuilt = "rebuilt";
constexpr const char* kCauseOwnerNewInstance = "owner_new_instance";

}  // namespace

// A client's identity and RPC address as a stripe's readers see them:
// created by the thread, never changed nor freed while the bucket manager
// lives (a client at another address gets another one), so a reader holding
// a stripe may read them without a lock. ~64 B a client and address.
struct EcPeer {
    UUID client_id{0, 0};
    std::string endpoint;
};

// A stripe. The thread's, but for what its readers may read while it is in
// the tables: last_access_min (atomic) from the stripe table (EcStripeIdle)
// and the bucket table; and from the bucket table, which has live stripes
// only (StripeViews), its id, members (the vector, and each one's peer,
// bucket_id, body_len, seal_tag), parity_peer, parity_bucket, parity_offset,
// parity_seal_tag and xor_len: all set before it goes live and never
// changed after (an adopting stripe's members get their peers while it is
// in the stripe table only).
// About 120 B and 40 B a member (k = 6: ~360 B), and its node in
// Core::stripes (~48 B): ~31 MB for ~77k stripes in a large cluster.
struct EcBucketManager::Stripe {
    enum class State : uint8_t { kEncoding, kAdopting, kLive };
    struct Member {
        const EcPeer* peer{nullptr};  // set by the time it is live
        uint64_t bucket_id{0};
        uint64_t body_len{0};
        uint32_t seal_tag{0};
        uint32_t client{0};  // the owner, an index into Core::clients
        // The thread's: where the copy of its meta region is in the parity
        // bucket's file (a rebuild's task names it, 15.8).
        uint64_t meta_off{0};
        uint64_t meta_len{0};
        bool claimed{false};    // its bucket's entry says this stripe
        bool published{false};  // in the bucket table
        bool gone{false};       // encoding: its bucket went meanwhile
        // Claimed as its parity's header says, its owner not reported
        // (TrustMember): it has no bucket entry; its owner's report checks
        // it (SealedData, CompleteReport).
        bool trusted{false};
    };

    EcStripeId id;
    State state{State::kEncoding};
    uint32_t parity_client{0};  // P, an index into Core::clients
    const EcPeer* parity_peer{nullptr};
    uint64_t parity_bucket{0};  // 0: not known yet (encoding)
    uint64_t parity_offset{0};
    uint32_t parity_seal_tag{0};
    // The parity's length: the longest member's body (the expected one
    // while encoding).
    uint64_t xor_len{0};
    // Live: the bytes of its data buckets.
    uint64_t data_bytes{0};
    std::vector<Member> members;
    uint64_t task_id{0};     // encoding: its encode task
    uint32_t unverified{0};  // adopting: members whose owner did not report
    bool published{false};   // in the stripe table
    // R17: minutes since the Unix epoch of the latest read of a member.
    std::atomic<uint32_t> last_access_min{0};

    // Rebuilds (7.4). Read by the queries while it is in the tables:
    // degraded (a member's owner is degraded: degraded_member), queued (in
    // the rebuild queue, its backoff, or its task out), decode_reads (raised
    // by them), rebuild_seal_time_ms (the degraded member's seal time; set
    // before degraded, not changed while it is); read_pending and
    // urgent_asked keep them from telling the thread twice.
    std::atomic<bool> degraded{false};
    std::atomic<uint32_t> degraded_member{0};
    std::atomic<bool> queued{false};
    std::atomic<uint32_t> decode_reads{0};
    std::atomic<bool> read_pending{false};
    std::atomic<bool> urgent_asked{false};
    std::atomic<int64_t> rebuild_seal_time_ms{0};
    // The thread's: in which queue, under which key (decode reads at the
    // last ordering), its rebuild task, the times given; after one not done,
    // when it is given again (in Core::backoff meanwhile).
    bool in_queue{false};
    bool urgent{false};
    uint32_t queue_reads{0};
    uint64_t rebuild_task{0};
    uint32_t rebuild_attempts{0};
    bool in_backoff{false};
    Clock::time_point retry_at{};
};

namespace {

// 7.4 cutoff: a degraded stripe is worth rebuilding (and keeping, R3) if a
// reader decoded from it, or its member was sealed within the cutoff (wall
// ms; 0: no cutoff known yet).
bool WorthRebuilding(const EcBucketManager::Stripe& s, int64_t cutoff_ms) {
    return s.decode_reads.load(std::memory_order_relaxed) > 0 ||
           cutoff_ms == 0 ||
           s.rebuild_seal_time_ms.load(std::memory_order_relaxed) >= cutoff_ms;
}

}  // namespace

struct EcBucketManager::Message {
    enum class Kind : uint8_t {
        kHeartbeat,
        kReset,
        kTick,
        kBarrier,
        kPause,
        kSnapshot,
        kDegrade,
        kRecover,
        kDepart,
        kUrgent
    };
    Kind kind{Kind::kBarrier};
    EcHeartbeatRequest request;
    // kDegrade, kRecover, kDepart: the client; kUrgent: the stripe.
    UUID client{0, 0};
    EcStripeId stripe;
    std::shared_ptr<Mailbox> mailbox;
    Clock::time_point received{};
    // Events, results and parity headers: what the call takes of the queue.
    size_t items{0};
    // kTick, kBarrier, kSnapshot, kDegrade: called once the message and
    // those before it are done and the tables updated. kPause: called when
    // it is taken (it holds the thread).
    std::function<void()> done;
    Snapshot* snapshot{nullptr};
};

// The thread's state. Per item, in memory:
//  - a data bucket: DataBucket (48 B) in its client's map, ~80 B with the
//    node and the bucket slot: ~43 MB for ~540k buckets in a large cluster;
//  - a parity bucket: ParityBucket (~40 B), ~72 B;
//  - a bucket waiting: a node of its domain's map (~72 B);
//  - a stripe: see Stripe; and in the tables, ~64 B a member and ~48 B a
//    stripe (EcBucketManager::BucketShard);
//  - a client: ~400 B and its maps; a fault domain: ~200 B.
//  - a stripe in the rebuild queue: a node of its P's set (~56 B); a
//    rebuild given: its RebuildRecord (~200 B and ~100 B a key replaced);
//  - a degraded client's rebuilt bucket still on it (R15): ~32 B.
// Per operation: a Sealed or Gone event O(1) (hash maps; a Gone that ends a
// stripe O(k)); a stripe formed O(k log D), D the fault domains; a result
// O(k); a full report O(its buckets) at its end (what it did not list is
// gone); a tick O(clients + timeouts due), and with rebuilds queued
// O(queued) for the parities' lists; a client forgotten O(its buckets +
// stripes); a client degraded, back or gone a new instance O(stripes); a
// rebuild given O(k + P log n), P the parity clients with rebuilds queued,
// n the stripes queued; a decode read ordered, a rebuild not done (its
// backoff) and one given again O(log n).
struct EcBucketManager::Core {
    explicit Core(EcBucketManager& owner) : m(owner), opt(owner.options_) {}

    using State = Stripe::State;
    using Member = Stripe::Member;
    // A bucket waiting, by when it started to wait (and an order among
    // equal times).
    using PendingKey = std::pair<Clock::time_point, uint64_t>;
    struct PendingRef {
        uint32_t client{0};
        uint64_t bucket_id{0};
    };
    using PendingMap = std::map<PendingKey, PendingRef>;
    using WaitingKey = std::tuple<Clock::time_point, uint64_t, uint32_t>;

    struct DataBucket {
        uint64_t body_len{0};
        uint64_t meta_len{0};
        int64_t seal_time_ms{0};
        uint32_t seal_tag{0};
        uint16_t gen{0};  // the full report of its client that listed it
        bool pending{false};
        // The stripe that has it (encoding, adopting or live).
        Stripe* stripe{nullptr};
        PendingMap::iterator pending_it{};  // while pending
    };
    struct ParityBucket {
        EcStripeId stripe_id;  // what its client says it is the parity of
        uint32_t seal_tag{0};
        uint16_t gen{0};
        int64_t last_access_ms{0};
        // Its seal time (client's clock): about its members' (it was written
        // right after them), for a degraded member its owner never reported
        // (7.4 orders the rebuilds by it).
        int64_t seal_time_ms{0};
        // That stripe, known here, of this parity bucket.
        Stripe* stripe{nullptr};
    };
    enum class Report : uint8_t { kNone, kReporting, kReported };
    struct Client {
        UUID id{0, 0};
        uint32_t index{0};
        std::string endpoint;
        bool has_endpoint{false};
        const EcPeer* peer{nullptr};  // of endpoint, once it has one
        // No fault domain (a loopback address under host, or none): out of
        // EC; its reports are not taken (3.1.3).
        bool excluded{false};
        uint32_t domain{kNoIndex};
        Report report{Report::kNone};
        // The full report under way: its pages, the next one; the pages of
        // the last one completed.
        uint32_t pages{0}, next_page{0}, last_pages{0};
        uint16_t gen{0};  // of the full report under way or the last
        std::optional<Clock::time_point> last_seen;
        // The resync it was last heard from in (Core::resync_round).
        uint32_t heard_in{0};
        // When this bucket manager first heard of it (its own heartbeat, or
        // another client's report naming it as a member's owner).
        Clock::time_point known_since{};
        bool alive{false};
        bool eligible{false};  // alive and reported: may be a P
        uint64_t parity_bytes{0};
        std::shared_ptr<Mailbox> mailbox;
        std::unordered_map<uint64_t, DataBucket> data;
        std::unordered_map<uint64_t, ParityBucket> parities;
        // Adopting stripes with a member of this client not checked yet.
        std::unordered_set<Stripe*> awaiting;
        // Its buckets members of stripes on trust (TrustMember), not
        // reported by it yet: bucket id -> the stripe.
        std::unordered_map<uint64_t, Stripe*> trusted;
        // Stripes of a delete_parity task out to this client.
        std::unordered_set<EcStripeId, StripeIdHash> deleting;
        // Expired owning stripes (G1): not alive, nor a member or a P of a
        // new stripe, until it comes back (RecoverClient).
        bool degraded{false};
        // Its buckets of stripes rebuilt on their P (R15): their keys are
        // P's now. Deleted on it (delete_bucket, its seal tag) once it is
        // back; not taken as data buckets meanwhile. By bucket id.
        std::unordered_map<uint64_t, uint32_t> orphans;
        // Buckets of a delete_bucket task out to this client.
        std::unordered_set<uint64_t> deleting_buckets;
        // The ages (ms) of its last kEcRetentionSamples data buckets gone:
        // its retention (7.4 cutoff).
        std::array<int64_t, kEcRetentionSamples> gone_ages{};
        uint32_t gone_samples{0};
    };
    struct Domain {
        std::string name;
        uint32_t index{0};
        std::vector<uint32_t> clients;
        PendingMap pending;  // oldest first
        std::optional<WaitingKey> waiting_key;
        uint32_t alive_clients{0};
        uint32_t eligible_clients{0};
        uint64_t parity_bytes{0};
    };
    struct Task {
        uint8_t type{0};
        uint32_t client{0};
        EcStripeId stripe;
        uint32_t attempt{1};
        // delete_bucket: the bucket and its seal tag.
        uint64_t bucket_id{0};
        uint32_t seal_tag{0};
    };
    // The rebuild queue (7.4): per P, the degraded stripes it is the parity
    // of, decode reads first (most first), then the newest seal time.
    struct QueueKey {
        uint32_t reads{0};
        int64_t seal_time_ms{0};
        EcStripeId id;
        bool operator<(const QueueKey& o) const {
            if (reads != o.reads) return reads > o.reads;
            if (seal_time_ms != o.seal_time_ms) {
                return seal_time_ms > o.seal_time_ms;
            }
            return id < o.id;
        }
    };
    struct ParityQueues {
        std::set<QueueKey> urgent;  // R3: before the others
        std::set<QueueKey> normal;
    };
    enum class EncodeEnd : uint8_t { kFailed, kTimedOut, kParityGone };

    EcBucketManager& m;
    const Options& opt;

    std::vector<std::unique_ptr<Client>> clients;
    std::unordered_map<UUID, uint32_t, boost::hash<UUID>> client_index;
    // Every peer made (Client::peer): kept until the bucket manager goes, so
    // a stripe a reader holds never points at a freed one.
    std::vector<std::unique_ptr<const EcPeer>> peers;
    std::vector<std::unique_ptr<Domain>> domains;
    std::unordered_map<std::string, uint32_t> domain_index;
    // The domains with buckets waiting, by their oldest (3.2: the k that
    // waited longest).
    std::set<WaitingKey> waiting;
    // The domains with a client that may be P, by their parity bytes.
    std::set<std::pair<uint64_t, uint32_t>> by_parity;
    uint32_t alive_domains{0};
    uint64_t pending_seq{0};
    size_t pending_count{0};

    std::unordered_map<EcStripeId, std::unique_ptr<Stripe>, StripeIdHash>
        stripes;
    uint64_t next_seq{1};
    // Out of `stripes`, freed once the tables are updated.
    std::vector<std::unique_ptr<Stripe>> retired;

    std::unordered_map<uint64_t, Task> tasks;
    std::multimap<Clock::time_point, uint64_t> deadlines;
    // From the epoch's low 32 bits up: a result of another bucket manager's
    // task (a client that did not see the new epoch yet sends none, but a
    // stray one) does not match a task of this one by chance.
    uint64_t next_task_id{1};

    bool resync{true};
    Clock::time_point resync_start{};
    // 4.3: the clients with a mounted local disk at the resync's start, and
    // its number (Client::heard_in).
    std::vector<UUID> resync_mounted;
    uint32_t resync_round{1};

    // Rebuilds (7.4): the queues by P (client index); the P's with a
    // rebuild given (at most one each); the read budget (bytes: the alive
    // fault domains times the per-host rate a second, at most a second's);
    // the P's whose list of degraded stripes is not empty.
    std::unordered_map<uint32_t, ParityQueues> rebuild_queues;
    // Rebuilds not done, waiting for their backoff to pass, by when; back
    // to their P's queue then.
    std::set<std::pair<Clock::time_point, EcStripeId>> backoff;
    std::unordered_set<uint32_t> rebuilding;
    double rebuild_tokens{0};
    std::optional<Clock::time_point> tokens_at;
    std::unordered_set<uint32_t> degraded_listed;
    size_t queued_normal{0}, queued_urgent{0};
    // Of queued_normal, those past the cutoff (PastCutoff): counted once a
    // tick (PublishDegradedLists), for master_ec_rebuild_queue.
    size_t queued_past_cutoff{0};
    int64_t rebuild_cutoff_ms{0};
    int64_t retention_ms{0};

    uint64_t protected_bytes{0};
    uint64_t unprotected_bytes{0};
    uint64_t live_parity_bytes{0};
    size_t live_stripes{0}, encoding_stripes{0}, adopting_stripes{0};
    std::array<int64_t, kMaxEcMaxStripeWidth + 1> live_by_width{};
    uint32_t exported_widths{0};  // bit w: width w exported
    // This bucket manager's counts (the metrics are the process's).
    Snapshot counts;

    // ------------------------------------------------------------ helpers

    Clock::time_point Now() const { return m.SteadyNow(); }
    int64_t WallMs() const { return m.WallMs(); }
    uint32_t MinutesOf(int64_t wall_ms) const {
        return static_cast<uint32_t>(std::max<int64_t>(0, wall_ms) /
                                     kMsPerMinute);
    }

    Client& ClientOf(const UUID& id, std::shared_ptr<Mailbox> mailbox) {
        auto [it, inserted] =
            client_index.try_emplace(id, static_cast<uint32_t>(clients.size()));
        if (!inserted) {
            Client& c = *clients[it->second];
            if (mailbox && c.mailbox != mailbox) c.mailbox = std::move(mailbox);
            return c;
        }
        auto client = std::make_unique<Client>();
        client->id = id;
        client->index = it->second;
        client->known_since = Now();
        client->mailbox = mailbox ? std::move(mailbox) : m.MailboxOf(id);
        clients.push_back(std::move(client));
        return *clients.back();
    }

    Member* FindMember(Stripe* s, uint32_t client, uint64_t bucket_id) {
        for (auto& member : s->members) {
            if (member.client == client && member.bucket_id == bucket_id) {
                return &member;
            }
        }
        return nullptr;
    }

    std::string DomainName(const std::string& endpoint) const {
        const std::string trimmed(TrimSpaces(endpoint));
        if (trimmed.empty()) return {};
        if (opt.fault_domain == EcFaultDomain::PROCESS) return trimmed;
        if (opt.host_of) return opt.host_of(trimmed);
        const auto colon = trimmed.rfind(':');
        return colon == std::string::npos ? trimmed : trimmed.substr(0, colon);
    }

    uint32_t DomainIndexOf(const std::string& name) {
        auto [it, inserted] = domain_index.try_emplace(
            name, static_cast<uint32_t>(domains.size()));
        if (inserted) {
            auto domain = std::make_unique<Domain>();
            domain->name = name;
            domain->index = it->second;
            domains.push_back(std::move(domain));
        }
        return it->second;
    }

    void Give(Client& c, EcTask task, Clock::time_point deadline) {
        std::lock_guard<std::mutex> lock(c.mailbox->mutex);
        c.mailbox->tasks.push_back({std::move(task), deadline});
    }

    // Takes a task not handed out yet back; false: the client has it.
    bool CancelGiven(Client& c, uint64_t task_id) {
        std::lock_guard<std::mutex> lock(c.mailbox->mutex);
        auto& queue = c.mailbox->tasks;
        const size_t before = queue.size();
        queue.erase(std::remove_if(queue.begin(), queue.end(),
                                   [task_id](const Mailbox::Entry& entry) {
                                       return entry.task.task_id == task_id;
                                   }),
                    queue.end());
        return queue.size() != before;
    }

    // OwnsStripes(): the stripes each client is a data member of, as
    // `stripes` holds them. O(k) under owners_mutex_.
    void CountMembers(const Stripe* s, bool add) {
        std::lock_guard<std::mutex> lock(m.owners_mutex_);
        for (const auto& member : s->members) {
            const UUID& id = clients[member.client]->id;
            if (add) {
                ++m.member_stripes_[id];
                continue;
            }
            auto it = m.member_stripes_.find(id);
            if (it != m.member_stripes_.end() && --it->second == 0) {
                m.member_stripes_.erase(it);
            }
        }
    }

    // ----------------------------------------------- fault domains, liveness

    void AddParityBytes(Client& c, int64_t delta) {
        c.parity_bytes = static_cast<uint64_t>(
            std::max<int64_t>(0, static_cast<int64_t>(c.parity_bytes) + delta));
        if (c.domain == kNoIndex) return;
        Domain& d = *domains[c.domain];
        const bool indexed = d.eligible_clients > 0;
        if (indexed) by_parity.erase({d.parity_bytes, d.index});
        d.parity_bytes = static_cast<uint64_t>(
            std::max<int64_t>(0, static_cast<int64_t>(d.parity_bytes) + delta));
        if (indexed) by_parity.insert({d.parity_bytes, d.index});
    }

    void UpdateEligible(Client& c) {
        const bool eligible = c.alive && !c.excluded && c.domain != kNoIndex &&
                              c.report == Report::kReported;
        if (eligible == c.eligible) return;
        c.eligible = eligible;
        Domain& d = *domains[c.domain];
        if (eligible) {
            if (d.eligible_clients++ == 0) {
                by_parity.insert({d.parity_bytes, d.index});
            }
        } else if (--d.eligible_clients == 0) {
            by_parity.erase({d.parity_bytes, d.index});
        }
    }

    void SetAlive(Client& c, bool alive) {
        if (c.alive == alive) return;
        c.alive = alive;
        if (c.domain != kNoIndex) {
            Domain& d = *domains[c.domain];
            if (alive) {
                if (d.alive_clients++ == 0) ++alive_domains;
            } else {
                if (--d.alive_clients == 0) --alive_domains;
                // Its buckets cannot be read for an encode any more.
                DropPendingOf(c, d);
            }
        }
        UpdateEligible(c);
    }

    void MarkSeen(Client& c, Clock::time_point when, Clock::time_point now) {
        if (!c.last_seen || *c.last_seen < when) c.last_seen = when;
        // Degraded (its TTL passed at the master): alive once it is back
        // there (RecoverClient), not before.
        if (c.excluded || c.domain == kNoIndex || c.alive || c.degraded) {
            return;
        }
        SetAlive(c, true);
        // Back after a silence: its fresh buckets wait again (they were
        // dropped from pending_ when it fell silent).
        if (!resync && c.report == Report::kReported) EnqueueFresh(c, now);
    }

    void SetEndpoint(Client& c, const std::string& endpoint,
                     Clock::time_point now) {
        if (c.has_endpoint && c.endpoint == endpoint) return;
        if (c.has_endpoint) {
            // Another address: maybe another fault domain. What it told
            // goes; it reports again in full.
            LOG(WARNING) << "client_id=" << c.id
                         << ", action=ec_client_moved, from=" << c.endpoint
                         << ", to=" << endpoint;
            SetAlive(c, false);
            Forget(c, now);
            if (c.domain != kNoIndex) {
                auto& list = domains[c.domain]->clients;
                list.erase(std::remove(list.begin(), list.end(), c.index),
                           list.end());
            }
            c.domain = kNoIndex;
        }
        c.endpoint = endpoint;
        c.has_endpoint = true;
        peers.push_back(std::make_unique<const EcPeer>(EcPeer{c.id, endpoint}));
        c.peer = peers.back().get();
        const std::string name = DomainName(endpoint);
        if (name.empty()) {
            // A loopback address under host, or none (3.1.3).
            LOG(WARNING) << "client_id=" << c.id << ", endpoint=" << endpoint
                         << ", action=ec_client_left_out: no fault domain "
                            "under ec_fault_domain="
                         << ToString(opt.fault_domain);
            c.excluded = true;
            c.mailbox->need_full.store(false);
            return;
        }
        c.excluded = false;
        c.domain = DomainIndexOf(name);
        domains[c.domain]->clients.push_back(c.index);
        // Left out before (another address), or new: it reports in full.
        if (c.report != Report::kReported) c.mailbox->need_full.store(true);
        // 7.1: a degraded client at this address: this is its new instance
        // (its disk wiped). O(clients), once an address.
        if (!c.degraded) {
            for (const auto& other : clients) {
                if (other.get() != &c && other->degraded &&
                    other->has_endpoint && other->endpoint == endpoint) {
                    OnNewInstance(*other, now);
                }
            }
        }
    }

    // ------------------------------------------------------------ pending

    void RefreshWaiting(Domain& d) {
        std::optional<WaitingKey> key;
        if (!d.pending.empty()) {
            const auto& first = d.pending.begin()->first;
            key = WaitingKey{first.first, first.second, d.index};
        }
        if (key == d.waiting_key) return;
        if (d.waiting_key) waiting.erase(*d.waiting_key);
        if (key) waiting.insert(*key);
        d.waiting_key = key;
    }

    void AddPending(Client& c, uint64_t bucket_id, DataBucket& b,
                    Clock::time_point since) {
        Domain& d = *domains[c.domain];
        b.pending_it = d.pending
                           .emplace(PendingKey{since, ++pending_seq},
                                    PendingRef{c.index, bucket_id})
                           .first;
        b.pending = true;
        ++pending_count;
        RefreshWaiting(d);
    }

    void RemovePending(Client& c, DataBucket& b) {
        Domain& d = *domains[c.domain];
        d.pending.erase(b.pending_it);
        b.pending = false;
        --pending_count;
        RefreshWaiting(d);
    }

    void DropPendingOf(Client& c, Domain& d) {
        for (auto it = d.pending.begin(); it != d.pending.end();) {
            if (it->second.client != c.index) {
                ++it;
                continue;
            }
            auto found = c.data.find(it->second.bucket_id);
            if (found != c.data.end()) found->second.pending = false;
            it = d.pending.erase(it);
            --pending_count;
        }
        RefreshWaiting(d);
    }

    // The unclaimed fresh data buckets of `c` start to wait, since their
    // seal (3.2, 4.3); those older than pending_max_age do not.
    void EnqueueFresh(Client& c, Clock::time_point now) {
        if (!c.alive || c.excluded || c.domain == kNoIndex) return;
        const int64_t wall = WallMs();
        for (auto& [bucket_id, b] : c.data) {
            if (b.stripe || b.pending || bucket_id > kMaxMemberBucket) {
                continue;
            }
            const int64_t age = std::max<int64_t>(0, wall - b.seal_time_ms);
            if (age >= opt.pending_max_age.count()) continue;
            AddPending(c, bucket_id, b, now - milliseconds(age));
        }
    }

    // ------------------------------------------------------------ tables

    // The stripe table (EcStripeIdle) has every adopting and live stripe;
    // the bucket table (the BGRL threads) the buckets of the live ones only:
    // a bucket found there is protected (R17, and the queries of PR 4).
    void Publish(Stripe* s) {
        if (!s->published) {
            s->published = true;
            m.view_ops_.push_back({true, true, {}, s->id, s});
        }
        if (s->state != State::kLive) return;
        for (uint32_t i = 0; i < s->members.size(); ++i) {
            Member& member = s->members[i];
            if (!member.claimed || member.published ||
                member.bucket_id > kMaxMemberBucket) {
                continue;
            }
            member.published = true;
            m.view_ops_.push_back({true,
                                   false,
                                   {clients[member.client]->id,
                                    static_cast<uint32_t>(member.bucket_id)},
                                   {},
                                   s,
                                   i});
        }
    }

    void Unpublish(Stripe* s) {
        for (auto& member : s->members) {
            if (!member.published) continue;
            member.published = false;
            m.view_ops_.push_back({false,
                                   false,
                                   {clients[member.client]->id,
                                    static_cast<uint32_t>(member.bucket_id)},
                                   {},
                                   s});
        }
        if (s->published) {
            s->published = false;
            m.view_ops_.push_back({false, true, {}, s->id, s});
        }
    }

    // Out of `stripes`; freed once the tables no longer have it. Its
    // rebuild, if any, ends with it.
    void Retire(Stripe* s) {
        auto it = stripes.find(s->id);
        if (it == stripes.end()) return;
        EndRebuild(s);
        CountMembers(s, /*add=*/false);
        retired.push_back(std::move(it->second));
        stripes.erase(it);
    }

    // ------------------------------------------------------- stripe ends

    void Unclaim(Stripe* s, Member& member) {
        Client& owner = *clients[member.client];
        auto it = owner.data.find(member.bucket_id);
        if (it != owner.data.end() && it->second.stripe == s) {
            it->second.stripe = nullptr;
        }
        if (member.trusted) {
            auto tit = owner.trusted.find(member.bucket_id);
            if (tit != owner.trusted.end() && tit->second == s) {
                owner.trusted.erase(tit);
            }
            member.trusted = false;
        }
        member.claimed = false;
    }

    // The bytes of its members on trust: they have no bucket entry, so they
    // are in no unprotected bytes (MakeLive, Invalidate).
    static uint64_t TrustedBytes(const Stripe* s) {
        uint64_t bytes = 0;
        for (const auto& member : s->members) {
            if (member.trusted) bytes += member.body_len;
        }
        return bytes;
    }

    void UnlinkParity(Stripe* s) {
        if (s->parity_bucket == 0) return;
        Client& p = *clients[s->parity_client];
        auto it = p.parities.find(s->parity_bucket);
        if (it != p.parities.end() && it->second.stripe == s) {
            it->second.stripe = nullptr;
        }
    }

    void QueueDeleteParity(Client& c, const EcStripeId& id,
                           Clock::time_point now, uint32_t attempt = 1) {
        if (c.excluded || !c.has_endpoint) return;
        if (!c.deleting.insert(id).second) return;
        EcTask task;
        task.task_id = next_task_id++;
        task.type = kEcTaskDeleteParity;
        task.stripe = id;
        const auto deadline = now + opt.delete_parity_timeout;
        tasks.emplace(task.task_id,
                      Task{kEcTaskDeleteParity, c.index, id, attempt});
        deadlines.emplace(deadline, task.task_id);
        Give(c, std::move(task), deadline);
        ++counts.delete_parity_issued;
        EcMetrics::instance().delete_parity_tasks.inc();
    }

    // An encoding stripe ends without going live: its members are left
    // unprotected (3.3), its parity, if written, deleted.
    void EndEncoding(Stripe* s, EncodeEnd end, bool delete_parity,
                     Clock::time_point now) {
        Client& p = *clients[s->parity_client];
        if (s->task_id != 0) {
            tasks.erase(s->task_id);
            CancelGiven(p, s->task_id);
        }
        for (auto& member : s->members) {
            if (member.claimed) Unclaim(s, member);
        }
        UnlinkParity(s);
        if (delete_parity) QueueDeleteParity(p, s->id, now);
        AddParityBytes(p, -static_cast<int64_t>(s->xor_len));
        --encoding_stripes;
        auto& metrics = EcMetrics::instance();
        switch (end) {
            case EncodeEnd::kTimedOut:
                ++counts.encode_timed_out;
                metrics.encode_tasks.inc({"timed_out"});
                break;
            case EncodeEnd::kFailed:
            case EncodeEnd::kParityGone:
                ++counts.encode_failed;
                metrics.encode_tasks.inc({"failed"});
                break;
        }
        VLOG(1) << "action=ec_encode_ended, stripe=" << s->id.epoch << ":"
                << s->id.seq << ", end=" << static_cast<int>(end);
        Retire(s);
    }

    // A live stripe ends (6): its members are unprotected from now on
    // (no read-modify-write of the parity), its parity deleted unless gone.
    void Invalidate(Stripe* s, const char* cause, bool delete_parity,
                    Clock::time_point now) {
        Client& p = *clients[s->parity_client];
        const uint64_t trusted_bytes = TrustedBytes(s);
        for (auto& member : s->members) {
            if (member.claimed) Unclaim(s, member);
        }
        UnlinkParity(s);
        if (delete_parity) QueueDeleteParity(p, s->id, now);
        AddParityBytes(p, -static_cast<int64_t>(s->xor_len));
        --live_stripes;
        --live_by_width[std::min(s->members.size(), live_by_width.size() - 1)];
        protected_bytes -= std::min(protected_bytes, s->data_bytes);
        unprotected_bytes +=
            s->data_bytes - std::min(s->data_bytes, trusted_bytes);
        live_parity_bytes -= std::min(live_parity_bytes, s->xor_len);
        ++counts.invalidated[cause];
        EcMetrics::instance().stripe_invalidated.inc({cause});
        VLOG(1) << "action=ec_stripe_invalidated, stripe=" << s->id.epoch << ":"
                << s->id.seq << ", cause=" << cause;
        Unpublish(s);
        Retire(s);
    }

    // An adopting stripe is not taken (4.3).
    void Reject(Stripe* s, bool delete_parity, Clock::time_point now) {
        Client& p = *clients[s->parity_client];
        for (auto& member : s->members) {
            if (member.claimed) {
                Unclaim(s, member);
            } else {
                clients[member.client]->awaiting.erase(s);
            }
        }
        UnlinkParity(s);
        if (delete_parity) QueueDeleteParity(p, s->id, now);
        AddParityBytes(p, -static_cast<int64_t>(s->xor_len));
        --adopting_stripes;
        ++counts.rejected;
        EcMetrics::instance().reported_stripes.inc({"rejected"});
        VLOG(1) << "action=ec_reported_stripe_rejected, stripe=" << s->id.epoch
                << ":" << s->id.seq;
        Unpublish(s);
        Retire(s);
    }

    void MakeLive(Stripe* s) {
        s->state = State::kLive;
        uint64_t bytes = 0;
        for (const auto& member : s->members) bytes += member.body_len;
        s->data_bytes = bytes;
        protected_bytes += bytes;
        const uint64_t known = bytes - std::min(bytes, TrustedBytes(s));
        unprotected_bytes -= std::min(unprotected_bytes, known);
        live_parity_bytes += s->xor_len;
        ++live_stripes;
        ++live_by_width[std::min(s->members.size(), live_by_width.size() - 1)];
        Publish(s);
    }

    // ------------------------------------------------------------ buckets

    // A data bucket is gone: the stripe that has it ends (6), or, encoding,
    // will not go live with it.
    void GoneData(Client& c,
                  std::unordered_map<uint64_t, DataBucket>::iterator it,
                  Clock::time_point now) {
        DataBucket& b = it->second;
        if (b.pending) RemovePending(c, b);
        if (Stripe* s = b.stripe) {
            switch (s->state) {
                case State::kEncoding:
                    if (Member* member = FindMember(s, c.index, it->first)) {
                        member->gone = true;
                        member->claimed = false;
                    }
                    b.stripe = nullptr;
                    break;
                case State::kLive:
                    Invalidate(s, kCauseMemberGone, true, now);
                    break;
                case State::kAdopting:
                    Reject(s, true, now);
                    break;
            }
        }
        unprotected_bytes -= std::min(unprotected_bytes, b.body_len);
        c.data.erase(it);
    }

    // A parity bucket is gone (B4): its stripe ends.
    void GoneParity(Client& c,
                    std::unordered_map<uint64_t, ParityBucket>::iterator it,
                    Clock::time_point now) {
        if (Stripe* s = it->second.stripe) {
            switch (s->state) {
                case State::kEncoding:
                    EndEncoding(s, EncodeEnd::kParityGone, false, now);
                    break;
                case State::kLive:
                    Invalidate(s, kCauseParityEvicted, false, now);
                    break;
                case State::kAdopting:
                    Reject(s, false, now);
                    break;
            }
        }
        c.parities.erase(it);
    }

    void Gone(Client& c, uint64_t bucket_id, Clock::time_point now) {
        if (auto it = c.data.find(bucket_id); it != c.data.end()) {
            SampleGone(c, it->second);
            GoneData(c, it, now);
        } else if (auto pit = c.parities.find(bucket_id);
                   pit != c.parities.end()) {
            GoneParity(c, pit, now);
        }
        // Not known: done already (3.1.1).
    }

    void SealedData(Client& c, const EcBucketInfo& info, bool full,
                    Clock::time_point now) {
        // A bucket of a stripe rebuilt on its P (R15): its keys are P's, it
        // waits to be deleted here.
        if (auto it = c.orphans.find(info.bucket_id); it != c.orphans.end()) {
            if (it->second == info.seal_tag) return;
            c.orphans.erase(it);  // another bucket under that id
        }
        if (auto it = c.data.find(info.bucket_id); it != c.data.end()) {
            if (it->second.seal_tag == info.seal_tag) {
                it->second.gen = c.gen;  // the same bucket (3.1.1)
                return;
            }
            GoneData(c, it, now);  // another bucket under that id
        }
        if (auto it = c.parities.find(info.bucket_id); it != c.parities.end()) {
            GoneParity(c, it, now);
        }
        // A bucket of a stripe on trust (TrustMember): checked as Verify
        // checks a reported one; another bucket under that id ends it.
        Stripe* trusted_in = nullptr;
        if (auto it = c.trusted.find(info.bucket_id); it != c.trusted.end()) {
            Stripe* s = it->second;
            Member* member = FindMember(s, c.index, info.bucket_id);
            if (member != nullptr && member->trusted &&
                member->seal_tag == info.seal_tag &&
                member->body_len == info.body_len) {
                member->trusted = false;
                c.trusted.erase(it);
                trusted_in = s;
            } else {
                EndTrusted(s, now);
            }
        }
        DataBucket& b = c.data[info.bucket_id];
        b.body_len = info.body_len;
        b.meta_len = info.meta_len;
        b.seal_time_ms = info.seal_time_ms;
        b.seal_tag = info.seal_tag;
        b.gen = c.gen;
        if (trusted_in != nullptr) {
            // Its stripe's now, as if reported before; a live one has its
            // bytes protected already.
            b.stripe = trusted_in;
            if (trusted_in->state != State::kLive) {
                unprotected_bytes += b.body_len;
            }
            return;
        }
        unprotected_bytes += b.body_len;
        // A full report's buckets wait once it is complete (CompleteReport).
        if (!full && !resync && c.alive && info.bucket_id <= kMaxMemberBucket) {
            AddPending(c, info.bucket_id, b, now);
        }
    }

    void SealedParity(Client& c, const EcBucketInfo& info, bool full,
                      Clock::time_point now) {
        if (auto it = c.parities.find(info.bucket_id); it != c.parities.end()) {
            ParityBucket& known = it->second;
            if (known.seal_tag == info.seal_tag &&
                known.stripe_id == info.parity_of) {
                known.gen = c.gen;  // the same bucket (3.1.1)
                if (full) RaiseLastAccess(known, info.last_access_ms);
                return;
            }
            GoneParity(c, it, now);
        }
        if (auto it = c.data.find(info.bucket_id); it != c.data.end()) {
            GoneData(c, it, now);
        }
        ParityBucket& p = c.parities[info.bucket_id];
        p.stripe_id = info.parity_of;
        p.seal_tag = info.seal_tag;
        p.gen = c.gen;
        p.last_access_ms = info.last_access_ms;
        p.seal_time_ms = info.seal_time_ms;
        auto sit = stripes.find(info.parity_of);
        if (sit != stripes.end()) {
            Stripe* s = sit->second.get();
            if (s->parity_client != c.index) {
                // Not this client's to keep.
                QueueDeleteParity(c, info.parity_of, now);
                return;
            }
            if (s->state == State::kEncoding) {
                // Its encode's: the result tells where the XOR is.
                if (s->parity_bucket != 0 &&
                    s->parity_bucket != info.bucket_id) {
                    UnlinkParity(s);
                }
                s->parity_bucket = info.bucket_id;
                p.stripe = s;
                return;
            }
            if (s->parity_bucket == info.bucket_id) {
                p.stripe = s;
                if (full) RaiseLastAccess(p, info.last_access_ms);
                return;
            }
            // The parity written again elsewhere: where its XOR is now is
            // not known. The stripe ends; the bucket ages out.
            LOG(WARNING) << "client_id=" << c.id << ", stripe=" << s->id.epoch
                         << ":" << s->id.seq
                         << ", action=ec_parity_bucket_moved, from="
                         << s->parity_bucket << ", to=" << info.bucket_id;
            if (s->state == State::kLive) {
                Invalidate(s, kCauseParityEvicted, false, now);
            } else {
                Reject(s, false, now);
            }
            return;
        }
        // An earlier epoch's, in a full report: its header follows in the
        // report (ApplyHeader); without one it is deleted at the end.
        if (full && info.parity_of.epoch != m.epoch_) return;
        // A stripe this bucket manager ended or never formed.
        QueueDeleteParity(c, info.parity_of, now);
    }

    void RaiseLastAccess(ParityBucket& p, int64_t last_access_ms) {
        p.last_access_ms = std::max(p.last_access_ms, last_access_ms);
        if (!p.stripe || last_access_ms <= 0) return;
        const uint32_t minute = MinutesOf(std::min(last_access_ms, WallMs()));
        auto& value = p.stripe->last_access_min;
        uint32_t current = value.load(std::memory_order_relaxed);
        while (minute > current &&
               !value.compare_exchange_weak(current, minute,
                                            std::memory_order_relaxed)) {
        }
    }

    void ApplyEvents(Client& c, const std::vector<EcEvent>& events, bool full,
                     Clock::time_point now) {
        auto& metrics = EcMetrics::instance();
        for (const auto& event : events) {
            const EcBucketInfo& info = event.bucket;
            if (info.bucket_id == 0) continue;
            if (event.type == kEcEventSealed) {
                if (!full) {
                    ++counts.sealed_events;
                    metrics.events.inc({"sealed"});
                }
                if (info.parity) {
                    SealedParity(c, info, full, now);
                } else {
                    SealedData(c, info, full, now);
                }
            } else if (event.type == kEcEventGone && !full) {
                ++counts.gone_events;
                metrics.events.inc({"gone"});
                Gone(c, info.bucket_id, now);
            }
        }
    }

    // ------------------------------------------------------------ forming

    uint32_t ChooseParity(const std::vector<uint32_t>& members) const {
        for (const auto& [bytes, domain] : by_parity) {
            if (std::find(members.begin(), members.end(), domain) !=
                members.end()) {
                continue;
            }
            uint32_t best = kNoIndex;
            uint64_t best_bytes = std::numeric_limits<uint64_t>::max();
            for (uint32_t index : domains[domain]->clients) {
                const Client& c = *clients[index];
                if (c.eligible && c.parity_bytes < best_bytes &&
                    !(opt.is_fenced && opt.is_fenced(c.id))) {
                    best = index;
                    best_bytes = c.parity_bytes;
                }
            }
            if (best != kNoIndex) return best;
        }
        return kNoIndex;
    }

    void FormStripe(const std::vector<uint32_t>& chosen, uint32_t parity,
                    Clock::time_point now) {
        auto owned = std::make_unique<Stripe>();
        Stripe* s = owned.get();
        s->id = EcStripeId{m.epoch_, next_seq++};
        s->state = State::kEncoding;
        s->parity_client = parity;
        EcTask task;
        task.task_id = next_task_id++;
        task.type = kEcTaskEncode;
        task.stripe = s->id;
        for (uint32_t domain : chosen) {
            Domain& d = *domains[domain];
            // Its newest (LIFO): the data with the longest life left.
            const PendingRef ref = std::prev(d.pending.end())->second;
            Client& owner = *clients[ref.client];
            DataBucket& b = owner.data.at(ref.bucket_id);
            RemovePending(owner, b);
            b.stripe = s;
            Member chosen_member;
            chosen_member.peer = owner.peer;
            chosen_member.bucket_id = ref.bucket_id;
            chosen_member.body_len = b.body_len;
            chosen_member.seal_tag = b.seal_tag;
            chosen_member.client = ref.client;
            chosen_member.meta_len = b.meta_len;
            chosen_member.claimed = true;
            s->members.push_back(chosen_member);
            s->xor_len = std::max(s->xor_len, b.body_len);
            EcMember member;
            member.client_id = owner.id;
            member.endpoint = owner.endpoint;
            member.bucket_id = ref.bucket_id;
            member.body_len = b.body_len;
            member.seal_tag = b.seal_tag;
            member.meta_len = b.meta_len;
            task.members.push_back(std::move(member));
        }
        s->task_id = task.task_id;
        Client& p = *clients[parity];
        s->parity_peer = p.peer;
        AddParityBytes(p, static_cast<int64_t>(s->xor_len));
        const auto deadline = now + opt.encode_timeout;
        tasks.emplace(task.task_id, Task{kEcTaskEncode, parity, s->id, 1});
        deadlines.emplace(deadline, task.task_id);
        VLOG(1) << "action=ec_stripe_formed, stripe=" << s->id.epoch << ":"
                << s->id.seq << ", width=" << chosen.size()
                << ", parity_client=" << p.id;
        Give(p, std::move(task), deadline);
        ++encoding_stripes;
        ++counts.encode_issued;
        auto& metrics = EcMetrics::instance();
        metrics.stripes_formed.inc({std::to_string(chosen.size())});
        metrics.encode_tasks.inc({"issued"});
        stripes.emplace(s->id, std::move(owned));
        CountMembers(s, /*add=*/true);
    }

    // 3.2: k = min(N, alive fault domains - 1); a stripe of the k domains
    // that waited longest as soon as k have buckets waiting; narrower (at
    // least kMin) once the oldest waited longer than T. Every stripe has
    // kMin members at least: none while k is below it.
    void FormStripes(Clock::time_point now) {
        if (resync) return;
        while (alive_domains >= 2) {
            const uint32_t k =
                std::min<uint32_t>(opt.max_stripe_width, alive_domains - 1);
            if (k < opt.min_stripe_width) return;
            const size_t ready = waiting.size();
            size_t width = 0;
            if (ready >= k) {
                width = k;
            } else {
                if (ready == 0) return;
                if (now - std::get<0>(*waiting.begin()) <= opt.stripe_timeout) {
                    return;
                }
                if (ready < opt.min_stripe_width) return;
                width = ready;
            }
            std::vector<uint32_t> chosen;
            chosen.reserve(width);
            for (auto it = waiting.begin(); chosen.size() < width; ++it) {
                chosen.push_back(std::get<2>(*it));
            }
            const uint32_t parity = ChooseParity(chosen);
            if (parity == kNoIndex) return;  // no P to be had yet
            FormStripe(chosen, parity, now);
        }
    }

    // ------------------------------------------------------------ results

    // The members P XORed: a subsequence of the task's, in its order (3.3).
    void CompleteEncoding(Stripe* s, const EcParityHeader& header,
                          Clock::time_point now) {
        Client& p = *clients[s->parity_client];
        if (s->task_id != 0) {
            tasks.erase(s->task_id);
            CancelGiven(p, s->task_id);
            s->task_id = 0;
        }
        std::vector<bool> kept(s->members.size(), false);
        // The member each one is, for where its meta copy is (15.8).
        std::vector<const EcMember*> reported_as(s->members.size(), nullptr);
        bool ok = header.id == s->id && header.parity_bucket_id != 0 &&
                  !header.members.empty();
        size_t next = 0;
        for (const auto& reported : header.members) {
            if (!ok) break;
            ok = false;
            for (; next < s->members.size(); ++next) {
                const Member& member = s->members[next];
                if (clients[member.client]->id == reported.client_id &&
                    member.bucket_id == reported.bucket_id &&
                    member.seal_tag == reported.seal_tag &&
                    member.body_len == reported.body_len) {
                    reported_as[next] = &reported;
                    kept[next++] = true;
                    ok = true;
                    break;
                }
            }
        }
        // A parity shorter than a member's body would not decode its tail
        // (15.4 D0): refused as a result of other members.
        for (size_t i = 0; ok && i < s->members.size(); ++i) {
            ok = !kept[i] || s->members[i].body_len <= header.xor_len;
        }
        if (!ok) {
            LOG(WARNING) << "client_id=" << p.id << ", stripe=" << s->id.epoch
                         << ":" << s->id.seq
                         << ", action=ec_encode_result_refused: its members "
                            "are not the task's, or its parity is shorter";
            EndEncoding(s, EncodeEnd::kFailed, true, now);
            return;
        }
        bool member_gone = false;
        std::vector<Member> live;
        for (size_t i = 0; i < s->members.size(); ++i) {
            Member& member = s->members[i];
            if (!kept[i]) {
                // Left out by P (read failed or of another seal tag):
                // unprotected.
                if (member.claimed) Unclaim(s, member);
                continue;
            }
            member_gone = member_gone || member.gone;
            member.meta_off = reported_as[i]->meta_off_in_parity;
            member.meta_len = reported_as[i]->meta_len;
            live.push_back(member);
        }
        CountMembers(s, /*add=*/false);
        s->members = std::move(live);
        CountMembers(s, /*add=*/true);
        LinkParity(p, s, header.parity_bucket_id, header.parity_seal_tag, now);
        s->parity_offset = header.parity_offset;
        s->parity_seal_tag = header.parity_seal_tag;
        AddParityBytes(p, static_cast<int64_t>(header.xor_len) -
                              static_cast<int64_t>(s->xor_len));
        s->xor_len = header.xor_len;
        --encoding_stripes;
        ++counts.encode_done;
        EcMetrics::instance().encode_tasks.inc({"done"});
        if (member_gone) {
            // A member went while P read it: the parity is of data gone.
            for (auto& member : s->members) {
                if (member.claimed) Unclaim(s, member);
            }
            UnlinkParity(s);
            QueueDeleteParity(p, s->id, now);
            AddParityBytes(p, -static_cast<int64_t>(s->xor_len));
            ++counts.invalidated[kCauseMemberGone];
            EcMetrics::instance().stripe_invalidated.inc({kCauseMemberGone});
            Retire(s);
            return;
        }
        s->last_access_min.store(MinutesOf(WallMs()),
                                 std::memory_order_relaxed);
        MakeLive(s);
        MarkDegradedMembers(s, now);
    }

    void LinkParity(Client& p, Stripe* s, uint64_t bucket_id, uint32_t seal_tag,
                    Clock::time_point now) {
        // Written only when it changes: a live stripe's is read by the
        // queries (StripeViews), and a live stripe's never changes.
        if (s->parity_bucket != bucket_id) {
            if (s->parity_bucket != 0) UnlinkParity(s);
            s->parity_bucket = bucket_id;
        }
        if (auto it = p.data.find(bucket_id); it != p.data.end()) {
            GoneData(p, it, now);  // told as a data bucket: it is not
        }
        auto [it, inserted] = p.parities.try_emplace(bucket_id);
        ParityBucket& entry = it->second;
        if (inserted) {
            entry.gen = p.gen;
        } else if (entry.stripe && entry.stripe != s) {
            // Said to be another stripe's parity: that one ends.
            Stripe* other = entry.stripe;
            if (other->state == State::kLive) {
                Invalidate(other, kCauseParityEvicted, false, now);
            } else if (other->state == State::kAdopting) {
                Reject(other, false, now);
            } else {
                EndEncoding(other, EncodeEnd::kParityGone, false, now);
            }
        }
        entry.stripe_id = s->id;
        entry.seal_tag = seal_tag;
        entry.stripe = s;
    }

    void OnResult(Client& c, const EcTaskResult& result,
                  Clock::time_point now) {
        auto it = tasks.find(result.task_id);
        if (it == tasks.end() || it->second.client != c.index) {
            // Done before, or given up on (B2): late.
            ++counts.late_results;
            if (result.error == 0 && result.parity.parity_bucket_id != 0 &&
                result.parity.id.epoch == m.epoch_ &&
                !stripes.contains(result.parity.id)) {
                QueueDeleteParity(c, result.parity.id, now);
            }
            return;
        }
        const Task task = it->second;
        tasks.erase(it);
        if (task.type == kEcTaskDeleteParity) {
            c.deleting.erase(task.stripe);
            return;
        }
        if (task.type == kEcTaskDeleteBucket) {
            // R15: done (or not there): nothing of it is left to delete.
            c.deleting_buckets.erase(task.bucket_id);
            if (result.error == 0) c.orphans.erase(task.bucket_id);
            return;
        }
        if (task.type == kEcTaskRebuild) {
            rebuilding.erase(task.client);
            auto sit = stripes.find(task.stripe);
            if (sit == stripes.end() ||
                sit->second->rebuild_task != result.task_id) {
                EndOrphanedRebuild(task, result.error == 0, now);
                return;
            }
            Stripe* s = sit->second.get();
            s->rebuild_task = 0;
            if (result.error == 0) {
                RebuildDone(s, now);
                return;
            }
            LOG(WARNING) << "client_id=" << c.id << ", stripe=" << s->id.epoch
                         << ":" << s->id.seq
                         << ", action=ec_rebuild_failed, error=" << result.error
                         << ", attempt=" << s->rebuild_attempts;
            ++counts.rebuild_failed;
            EcMetrics::instance().rebuild_tasks.inc({"failed"});
            RetryRebuild(s, now);
            return;
        }
        if (task.type != kEcTaskEncode) return;
        auto sit = stripes.find(task.stripe);
        if (sit == stripes.end() || sit->second->state != State::kEncoding ||
            sit->second->task_id != result.task_id) {
            return;
        }
        Stripe* s = sit->second.get();
        if (result.error != 0) {
            VLOG(1) << "client_id=" << c.id << ", stripe=" << s->id.epoch << ":"
                    << s->id.seq
                    << ", action=ec_encode_failed, error=" << result.error;
            s->task_id = 0;
            EndEncoding(s, EncodeEnd::kFailed, s->parity_bucket != 0, now);
            return;
        }
        CompleteEncoding(s, result.parity, now);
    }

    // -------------------------------------------------- full reports (4.3)

    // Whether this page of a full report is taken.
    bool BeginPage(Client& c, const EcHeartbeatRequest& request) {
        if (request.page == 0) {
            c.report = Report::kReporting;
            c.pages = request.pages;
            c.next_page = 1;
            ++c.gen;
            c.mailbox->need_full.store(true);
            UpdateEligible(c);
            return true;
        }
        if (c.report == Report::kReporting && request.pages == c.pages &&
            request.page <= c.next_page) {
            if (request.page == c.next_page) ++c.next_page;
            return true;  // or a page again (its reply lost): idempotent
        }
        if (c.report == Report::kReported && request.pages == c.last_pages &&
            request.page + 1 == request.pages) {
            return false;  // the last page again, its report complete
        }
        LOG(WARNING) << "client_id=" << c.id << ", page=" << request.page
                     << ", pages=" << request.pages
                     << ", action=ec_full_report_page_out_of_order: asked "
                        "for a full report again";
        if (c.report == Report::kReporting) {
            c.report = Report::kNone;
            UpdateEligible(c);
        }
        c.mailbox->need_full.store(true);
        return false;
    }

    void CompleteReport(Client& c, Clock::time_point now) {
        // What it did not list is gone (it lost events: 3.1.2).
        for (auto it = c.data.begin(); it != c.data.end();) {
            auto next = std::next(it);
            if (it->second.gen != c.gen) GoneData(c, it, now);
            it = next;
        }
        for (auto it = c.parities.begin(); it != c.parities.end();) {
            auto next = std::next(it);
            if (it->second.gen != c.gen) GoneParity(c, it, now);
            it = next;
        }
        // Its buckets on trust it did not list: not there (4.3).
        if (!c.trusted.empty()) {
            std::vector<Stripe*> unlisted;
            for (const auto& [bucket_id, s] : c.trusted) unlisted.push_back(s);
            for (Stripe* s : unlisted) {
                auto sit = stripes.find(s->id);
                if (sit != stripes.end() && sit->second.get() == s) {
                    EndTrusted(s, now);
                }
            }
            c.trusted.clear();
        }
        // A parity of no stripe known: deleted (4.3).
        for (const auto& [bucket_id, parity] : c.parities) {
            if (!parity.stripe) QueueDeleteParity(c, parity.stripe_id, now);
        }
        c.report = Report::kReported;
        c.last_pages = c.pages;
        c.mailbox->need_full.store(false);
        UpdateEligible(c);
        ++counts.full_reports;
        EcMetrics::instance().full_reports.inc();
        // The stripes that waited for it.
        std::vector<Stripe*> awaiting(c.awaiting.begin(), c.awaiting.end());
        for (Stripe* s : awaiting) {
            if (c.awaiting.contains(s)) CheckAwaited(s, c, now);
        }
        if (!resync) EnqueueFresh(c, now);
        VLOG(1) << "client_id=" << c.id
                << ", action=ec_full_report_done, buckets=" << c.data.size()
                << ", parities=" << c.parities.size();
        CheckResync(now);
    }

    // A member of an adopting stripe whose owner reported (4.3): its bucket
    // there with that seal tag, in no other stripe.
    bool Verify(Stripe* s, Member& member) {
        Client& owner = *clients[member.client];
        if (owner.excluded || member.bucket_id > kMaxMemberBucket) {
            return false;
        }
        auto it = owner.data.find(member.bucket_id);
        if (it == owner.data.end() || it->second.seal_tag != member.seal_tag ||
            it->second.body_len != member.body_len ||
            it->second.stripe != nullptr) {
            return false;
        }
        DataBucket& b = it->second;
        if (b.pending) RemovePending(owner, b);
        b.stripe = s;
        member.claimed = true;
        // Where it is now (published once the stripe is live).
        member.peer = owner.peer;
        return true;
    }

    void CheckAwaited(Stripe* s, Client& owner, Clock::time_point now) {
        owner.awaiting.erase(s);
        for (auto& member : s->members) {
            if (member.client != owner.index || member.claimed) continue;
            if (!Verify(s, member)) {
                Reject(s, true, now);
                return;
            }
            --s->unverified;
        }
        if (s->unverified == 0) FinishAdoption(s, now);
    }

    void FinishAdoption(Stripe* s, Clock::time_point now) {
        // One bucket a fault domain, P in none of theirs (3.1.3); the parity
        // as long as the longest body (15.4 D0).
        std::vector<uint32_t> seen;
        bool ok = true;
        for (const auto& member : s->members) {
            const uint32_t d = clients[member.client]->domain;
            if (d == kNoIndex || member.body_len > s->xor_len ||
                std::find(seen.begin(), seen.end(), d) != seen.end()) {
                ok = false;
                break;
            }
            seen.push_back(d);
        }
        const uint32_t parity_domain = clients[s->parity_client]->domain;
        if (ok && (parity_domain == kNoIndex ||
                   std::find(seen.begin(), seen.end(), parity_domain) !=
                       seen.end())) {
            ok = false;
        }
        if (!ok) {
            Reject(s, true, now);
            return;
        }
        --adopting_stripes;
        ++counts.adopted;
        EcMetrics::instance().reported_stripes.inc({"adopted"});
        MakeLive(s);
        MarkDegradedMembers(s, now);
    }

    void Adopt(Client& c, const EcParityHeader& header, Clock::time_point now) {
        // Its parity bucket, listed before in this report (the client sends
        // the buckets, then the headers).
        auto pit = c.parities.find(header.parity_bucket_id);
        if (pit == c.parities.end() || pit->second.stripe_id != header.id ||
            pit->second.seal_tag != header.parity_seal_tag ||
            pit->second.stripe != nullptr) {
            QueueDeleteParity(c, header.id, now);
            return;
        }
        auto owned = std::make_unique<Stripe>();
        Stripe* s = owned.get();
        s->id = header.id;
        s->state = State::kAdopting;
        s->parity_client = c.index;
        s->parity_peer = c.peer;
        s->parity_bucket = header.parity_bucket_id;
        s->parity_offset = header.parity_offset;
        s->parity_seal_tag = header.parity_seal_tag;
        s->xor_len = header.xor_len;
        for (const auto& reported : header.members) {
            if (reported.bucket_id == 0 ||
                reported.bucket_id > kMaxMemberBucket) {
                QueueDeleteParity(c, header.id, now);
                return;
            }
            const uint32_t owner = ClientOf(reported.client_id, nullptr).index;
            if (FindMember(s, owner, reported.bucket_id)) {
                QueueDeleteParity(c, header.id, now);
                return;
            }
            Member member;
            member.bucket_id = reported.bucket_id;
            member.body_len = reported.body_len;
            member.seal_tag = reported.seal_tag;
            member.client = owner;
            member.meta_off = reported.meta_off_in_parity;
            member.meta_len = reported.meta_len;
            // Its owner's address as the parity has it, until its owner
            // reports (Verify) or is taken as degraded (TrustMember).
            if (clients[owner]->peer != nullptr) {
                member.peer = clients[owner]->peer;
            } else {
                peers.push_back(std::make_unique<const EcPeer>(
                    EcPeer{reported.client_id, reported.endpoint}));
                member.peer = peers.back().get();
            }
            s->members.push_back(member);
        }
        // R17 (6): taken as read now. Its last access is not kept across a
        // failover, and the parity's own one tells the members' reads only
        // if it was kept for them before: else it is its write time, and
        // the first eviction wave took hot stripes' parities. Its later
        // full reports only raise it (RaiseLastAccess).
        s->last_access_min.store(MinutesOf(WallMs()),
                                 std::memory_order_relaxed);
        pit->second.stripe = s;
        AddParityBytes(c, static_cast<int64_t>(s->xor_len));
        ++adopting_stripes;
        stripes.emplace(s->id, std::move(owned));
        CountMembers(s, /*add=*/true);
        Publish(s);  // the stripe table: EcStripeIdle answers for it now
        for (auto& member : s->members) {
            Client& owner = *clients[member.client];
            if (owner.report == Report::kReported) {
                if (!Verify(s, member)) {
                    Reject(s, true, now);
                    return;
                }
            } else if (owner.degraded || TrustsUnreported(owner)) {
                // 4.3: it cannot report, or has not (down since before).
                if (!ClaimUnreported(s, member, owner)) {
                    Reject(s, true, now);
                    return;
                }
            } else {
                ++s->unverified;
                owner.awaiting.insert(s);
            }
        }
        if (s->unverified == 0) FinishAdoption(s, now);
    }

    void ApplyHeader(Client& c, const EcParityHeader& header,
                     Clock::time_point now) {
        if (header.parity_bucket_id == 0 || header.members.empty() ||
            header.members.size() > kMaxEcMaxStripeWidth) {
            QueueDeleteParity(c, header.id, now);
            return;
        }
        auto sit = stripes.find(header.id);
        if (sit != stripes.end()) {
            Stripe* s = sit->second.get();
            if (s->parity_client != c.index) {
                QueueDeleteParity(c, header.id, now);
                return;
            }
            if (s->state == State::kEncoding) {
                // Its result was lost (the client restarted): the header
                // tells the same.
                CompleteEncoding(s, header, now);
                return;
            }
            if (s->parity_bucket != header.parity_bucket_id ||
                s->parity_offset != header.parity_offset ||
                s->parity_seal_tag != header.parity_seal_tag) {
                LOG(WARNING)
                    << "client_id=" << c.id << ", stripe=" << s->id.epoch << ":"
                    << s->id.seq << ", action=ec_parity_header_differs";
                if (s->state == State::kLive) {
                    Invalidate(s, kCauseParityEvicted, true, now);
                } else {
                    Reject(s, true, now);
                }
                return;
            }
            LinkParity(c, s, header.parity_bucket_id, header.parity_seal_tag,
                       now);
            return;
        }
        // Ended by this bucket manager, or never formed: deleted.
        if (header.id.epoch == m.epoch_) {
            QueueDeleteParity(c, header.id, now);
            return;
        }
        Adopt(c, header, now);
    }

    // --------------------------------------------------------- resync (4.3)

    // A full report's last page in (a client left out counts so).
    static bool Reported(const Client& c) {
        return c.excluded || c.report == Report::kReported;
    }

    // The resync ends once every client heard from since its start reported
    // in full, and either every client with a mounted local disk at its
    // start (some) did too, or resync_unheard_timeout passed; or, whatever
    // is left, once resync_timeout passed. After a master started anew no
    // disk is mounted at the start: the clients that come up in the first
    // seconds report before a stripe is formed. O(clients).
    void CheckResync(Clock::time_point now) {
        if (!resync) return;
        const auto elapsed = now - resync_start;
        bool done = elapsed >= opt.resync_timeout;
        if (!done) {
            done = std::all_of(clients.begin(), clients.end(),
                               [this](const std::unique_ptr<Client>& c) {
                                   return c->heard_in != resync_round ||
                                          Reported(*c);
                               });
            if (done && elapsed < opt.resync_unheard_timeout) {
                done = !resync_mounted.empty() &&
                       std::all_of(resync_mounted.begin(), resync_mounted.end(),
                                   [this](const UUID& id) {
                                       auto it = client_index.find(id);
                                       return it != client_index.end() &&
                                              Reported(*clients[it->second]);
                                   });
            }
        }
        if (!done) return;
        resync = false;
        // 4.3, 15.8: the members of owners down since before the start
        // (their disks mounted, no full report) are taken on trust: their
        // stripes go live, decoded on reads; their reports check them.
        const size_t trusted = TrustAwaited(now);
        m.resyncing_.store(false, std::memory_order_release);
        const int64_t took =
            duration_cast<milliseconds>(now - resync_start).count();
        size_t reported = 0;
        for (const auto& c : clients) {
            reported += c->report == Report::kReported ? 1 : 0;
        }
        LOG(INFO) << "action=ec_resync_done, epoch=" << m.epoch_
                  << ", took_ms=" << took << ", clients_reported=" << reported
                  << ", trusted_members=" << trusted
                  << ", live_stripes=" << live_stripes
                  << ", adopting_stripes=" << adopting_stripes;
        auto& metrics = EcMetrics::instance();
        metrics.resync_duration_ms.update(took);
        metrics.resyncing.update(0);
        // Fresh buckets in no stripe start to wait (4.3).
        for (auto& c : clients) EnqueueFresh(*c, now);
    }

    // ------------------------------------------------------------ rebuilds

    // The degraded member's seal time (7.4 orders by it): its owner's report
    // of the bucket, or, never reported (after a start, its owner gone),
    // the parity bucket's, written right after it. 0: neither known.
    int64_t SealTimeOf(const Stripe* s, uint32_t member_index) const {
        const Member& member = s->members[member_index];
        const Client& owner = *clients[member.client];
        if (auto it = owner.data.find(member.bucket_id);
            it != owner.data.end() && it->second.seal_tag == member.seal_tag) {
            return it->second.seal_time_ms;
        }
        const Client& p = *clients[s->parity_client];
        if (auto it = p.parities.find(s->parity_bucket);
            it != p.parities.end()) {
            return it->second.seal_time_ms;
        }
        return 0;
    }

    // 7.4 cutoff: a normal-queue stripe never decode-read whose member was
    // sealed before the cutoff is not given, nor listed (R3), till it ends.
    bool PastCutoff(const QueueKey& key) const {
        return key.reads == 0 && rebuild_cutoff_ms != 0 &&
               key.seal_time_ms < rebuild_cutoff_ms;
    }

    QueueKey KeyOf(const Stripe* s) const {
        return QueueKey{s->queue_reads,
                        s->rebuild_seal_time_ms.load(std::memory_order_relaxed),
                        s->id};
    }

    // Into P's queue, ordered by its decode reads now. O(log n).
    void QueueRebuild(Stripe* s, bool urgent) {
        if (s->in_queue || s->in_backoff || s->rebuild_task != 0) return;
        s->queue_reads = s->decode_reads.load(std::memory_order_relaxed);
        s->urgent = urgent;
        auto& q = rebuild_queues[s->parity_client];
        (urgent ? q.urgent : q.normal).insert(KeyOf(s));
        ++(urgent ? queued_urgent : queued_normal);
        s->in_queue = true;
        s->queued.store(true, std::memory_order_release);
    }

    // Out of its queue, or of the backoff (its rebuild given, or ended).
    // O(log n).
    void UnqueueRebuild(Stripe* s) {
        if (s->in_backoff) {
            backoff.erase({s->retry_at, s->id});
            s->in_backoff = false;
            return;
        }
        if (!s->in_queue) return;
        auto it = rebuild_queues.find(s->parity_client);
        if (it != rebuild_queues.end()) {
            (s->urgent ? it->second.urgent : it->second.normal).erase(KeyOf(s));
            if (it->second.urgent.empty() && it->second.normal.empty()) {
                rebuild_queues.erase(it);
            }
        }
        --(s->urgent ? queued_urgent : queued_normal);
        s->in_queue = false;
    }

    // R3: a member about to be evicted, or its parity: the urgent queue
    // (once its backoff passed, if it waits).
    void MakeUrgent(Stripe* s) {
        if (s->urgent) return;
        if (s->in_backoff) {
            s->urgent = true;
            return;
        }
        if (!s->in_queue) return;
        UnqueueRebuild(s);
        QueueRebuild(s, /*urgent=*/true);
    }

    // Its decode reads went up (R2): ordered again.
    void Reorder(Stripe* s) {
        if (!s->in_queue) return;
        const bool urgent = s->urgent;
        UnqueueRebuild(s);
        QueueRebuild(s, urgent);
    }

    void DropRecord(const EcStripeId& id) {
        std::lock_guard<std::mutex> lock(m.rebuilds_mutex_);
        m.rebuilds_.erase(id);
    }

    // The record ReplaceLocalDisk checks its calls against, made at the
    // first task and kept across those given again.
    void EnsureRecord(const Stripe* s, const Client& p, const Member& x) {
        std::lock_guard<std::mutex> lock(m.rebuilds_mutex_);
        auto& record = m.rebuilds_[s->id];
        if (record) return;
        record = std::make_shared<RebuildRecord>();
        record->stripe = s->id;
        record->parity_client = p.id;
        record->parity_endpoint = p.endpoint;
        record->from_client = clients[x.client]->id;
        record->from_bucket = x.bucket_id;
        record->from_seal_tag = x.seal_tag;
    }

    // Its rebuild ends (given up, or its stripe ends): out of the queue, a
    // task not handed out taken back, its record dropped. One under way is
    // let run; its result is not taken.
    void EndRebuild(Stripe* s) {
        UnqueueRebuild(s);
        bool running = false;
        if (s->rebuild_task != 0) {
            if (CancelGiven(*clients[s->parity_client], s->rebuild_task)) {
                tasks.erase(s->rebuild_task);
                rebuilding.erase(s->parity_client);
            } else {
                // P has it: its result (or timeout) ends it; meanwhile its
                // ReplaceLocalDisk calls are taken (they are conditional,
                // and its values crc-checked).
                running = true;
            }
            s->rebuild_task = 0;
        }
        s->queued.store(false, std::memory_order_release);
        s->urgent_asked.store(false, std::memory_order_relaxed);
        if (!running) DropRecord(s->id);
    }

    // A rebuild's result or timeout whose stripe ended (or gave the task
    // up) meanwhile: done with its record. An OK one moved X's keys to P:
    // X's bucket is an orphan (R15).
    void EndOrphanedRebuild(const Task& task, bool ok, Clock::time_point now) {
        std::shared_ptr<RebuildRecord> record;
        {
            std::lock_guard<std::mutex> lock(m.rebuilds_mutex_);
            auto it = m.rebuilds_.find(task.stripe);
            if (it == m.rebuilds_.end()) return;
            record = it->second;
            m.rebuilds_.erase(it);
        }
        if (!ok) return;
        auto found = client_index.find(record->from_client);
        if (found == client_index.end()) return;
        Client& owner = *clients[found->second];
        if (auto it = owner.data.find(record->from_bucket);
            it != owner.data.end() &&
            it->second.seal_tag == record->from_seal_tag) {
            GoneData(owner, it, now);
        }
        owner.orphans[record->from_bucket] = record->from_seal_tag;
        if (!owner.degraded) {
            QueueDeleteBucket(owner, record->from_bucket, record->from_seal_tag,
                              now);
        }
    }

    // A member's owner is degraded (7.1): the stripe is decoded on reads,
    // and its rebuild is queued on its P. A second one (two failures in one
    // stripe) ends it: it decodes nothing.
    void MarkDegraded(Stripe* s, uint32_t member_index, Clock::time_point now) {
        if (s->degraded.load(std::memory_order_relaxed)) {
            if (s->degraded_member.load(std::memory_order_relaxed) !=
                member_index) {
                Invalidate(s, kCauseMemberGone, true, now);
            }
            return;
        }
        s->rebuild_seal_time_ms.store(SealTimeOf(s, member_index),
                                      std::memory_order_relaxed);
        s->degraded_member.store(member_index, std::memory_order_relaxed);
        s->decode_reads.store(0, std::memory_order_relaxed);
        s->rebuild_attempts = 0;
        s->degraded.store(true, std::memory_order_release);
        QueueRebuild(s, /*urgent=*/false);
    }

    // A live stripe going live with a degraded member's owner (its encode
    // or its adoption done meanwhile): degraded at once.
    void MarkDegradedMembers(Stripe* s, Clock::time_point now) {
        for (uint32_t i = 0; i < s->members.size() && stripes.contains(s->id);
             ++i) {
            if (clients[s->members[i].client]->degraded) {
                MarkDegraded(s, i, now);
            }
        }
    }

    void RefillTokens(Clock::time_point now) {
        const double rate =
            static_cast<double>(alive_domains) *
            static_cast<double>(opt.rebuild_read_bytes_per_host);
        if (!tokens_at) {
            rebuild_tokens = rate;
            tokens_at = now;
            return;
        }
        const double seconds =
            std::chrono::duration<double>(now - *tokens_at).count();
        tokens_at = now;
        if (seconds > 0) {
            rebuild_tokens = std::min(rate, rebuild_tokens + rate * seconds);
        }
    }

    // 7.4: while the budget lasts, the best rebuild of a P that runs none,
    // its urgent queue first, then the others but an unread bucket sealed
    // before the cutoff (its P's later ones are older still). P must be
    // alive and have reported in full (it takes no task before). O(P log
    // n) a rebuild given.
    void DispatchRebuilds(Clock::time_point now) {
        RequeueDue(now);
        if (rebuild_queues.empty()) return;
        RefillTokens(now);
        while (rebuild_tokens > 0) {
            Stripe* best = nullptr;
            bool best_urgent = false;
            QueueKey best_key;
            for (auto& [p, q] : rebuild_queues) {
                if (rebuilding.contains(p)) continue;
                const Client& pc = *clients[p];
                if (!pc.alive || pc.degraded ||
                    pc.report != Report::kReported) {
                    continue;
                }
                const bool urgent = !q.urgent.empty();
                if (!urgent && q.normal.empty()) continue;
                const QueueKey& key =
                    urgent ? *q.urgent.begin() : *q.normal.begin();
                if (!urgent && PastCutoff(key)) continue;
                // Urgent ones first, then by the queue's order.
                if (best != nullptr) {
                    if (best_urgent && !urgent) continue;
                    if (best_urgent == urgent && !(key < best_key)) continue;
                }
                auto it = stripes.find(key.id);
                if (it == stripes.end()) continue;
                best = it->second.get();
                best_urgent = urgent;
                best_key = key;
            }
            if (best == nullptr) return;
            GiveRebuild(best, now);
        }
    }

    // 15.8: the data members as the parity has them, then the parity (its
    // bucket and seal tag; meta_off_in_parity X's meta copy); slot X's.
    // Its timeout: twice its reads at the per-host rate, at least
    // rebuild_min_timeout. O(k).
    void GiveRebuild(Stripe* s, Clock::time_point now) {
        Client& p = *clients[s->parity_client];
        const uint32_t x_index =
            s->degraded_member.load(std::memory_order_relaxed);
        const Member& x = s->members[x_index];
        EcTask task;
        task.task_id = next_task_id++;
        task.type = kEcTaskRebuild;
        task.stripe = s->id;
        for (const auto& member : s->members) {
            const Client& owner = *clients[member.client];
            EcMember entry;
            entry.client_id = owner.id;
            entry.endpoint =
                member.peer != nullptr ? member.peer->endpoint : owner.endpoint;
            entry.bucket_id = member.bucket_id;
            entry.body_len = member.body_len;
            entry.seal_tag = member.seal_tag;
            entry.meta_off_in_parity = member.meta_off;
            entry.meta_len = member.meta_len;
            task.members.push_back(std::move(entry));
        }
        EcMember parity;
        parity.client_id = p.id;
        parity.endpoint = p.endpoint;
        parity.bucket_id = s->parity_bucket;
        parity.body_len = s->xor_len;
        parity.seal_tag = s->parity_seal_tag;
        parity.meta_off_in_parity = x.meta_off;
        parity.meta_len = x.meta_len;
        task.members.push_back(std::move(parity));
        task.slot = x_index;
        const uint64_t k = s->members.size();
        const uint64_t rate =
            std::max<uint64_t>(1, opt.rebuild_read_bytes_per_host);
        const auto timeout = std::max<milliseconds>(
            opt.rebuild_min_timeout,
            milliseconds(static_cast<int64_t>(
                2.0 * static_cast<double>(x.body_len) * static_cast<double>(k) *
                1000.0 / static_cast<double>(rate))));
        UnqueueRebuild(s);
        s->rebuild_task = task.task_id;
        ++s->rebuild_attempts;
        const auto deadline = now + timeout;
        tasks.emplace(task.task_id, Task{kEcTaskRebuild, p.index, s->id,
                                         s->rebuild_attempts});
        deadlines.emplace(deadline, task.task_id);
        rebuilding.insert(p.index);
        rebuild_tokens -= static_cast<double>(x.body_len * (k > 0 ? k - 1 : 0));
        EnsureRecord(s, p, x);
        VLOG(1) << "action=ec_rebuild_given, stripe=" << s->id.epoch << ":"
                << s->id.seq << ", member=" << x_index
                << ", parity_client=" << p.id
                << ", attempt=" << s->rebuild_attempts;
        Give(p, std::move(task), deadline);
        ++counts.rebuild_issued;
        EcMetrics::instance().rebuild_tasks.inc({"issued"});
    }

    // A rebuild not done (an error, its timeout): given again once its
    // backoff passed (15.8: kEcRebuildBackoff, doubled at each attempt, at
    // most kEcRebuildMaxBackoff; kept by R3 meanwhile), or, given
    // kEcRebuildAttempts times, given up (the stripe stays: decoded on
    // reads, not kept by R3). O(log n).
    void RetryRebuild(Stripe* s, Clock::time_point now) {
        if (!s->degraded.load(std::memory_order_relaxed)) {
            EndRebuild(s);  // its owner came back meanwhile
            return;
        }
        if (s->rebuild_attempts < kEcRebuildAttempts) {
            milliseconds wait = kEcRebuildBackoff;
            for (uint32_t i = 1;
                 i < s->rebuild_attempts && wait < kEcRebuildMaxBackoff; ++i) {
                wait *= 2;
            }
            wait = std::min(wait, kEcRebuildMaxBackoff);
            s->retry_at = now + wait;
            s->in_backoff = true;
            backoff.emplace(s->retry_at, s->id);
            VLOG(1) << "action=ec_rebuild_backoff, stripe=" << s->id.epoch
                    << ":" << s->id.seq << ", attempt=" << s->rebuild_attempts
                    << ", wait_ms=" << wait.count();
            return;
        }
        ++counts.rebuild_given_up;
        EcMetrics::instance().rebuild_tasks.inc({"given_up"});
        EndRebuild(s);
    }

    // The rebuilds whose backoff passed: back to their P's queue, ordered by
    // their decode reads now. O(log n) each.
    void RequeueDue(Clock::time_point now) {
        while (!backoff.empty() && backoff.begin()->first <= now) {
            const EcStripeId id = backoff.begin()->second;
            backoff.erase(backoff.begin());
            auto it = stripes.find(id);
            if (it == stripes.end()) continue;
            Stripe* s = it->second.get();
            s->in_backoff = false;
            QueueRebuild(s, s->urgent);
        }
    }

    // RebuildDone (7.3): X's keys are P's now. The stripe ends (rebuilt),
    // its parity deleted; X's bucket is left on X: deleted there once X is
    // back (R15).
    void RebuildDone(Stripe* s, Clock::time_point now) {
        const Member x =
            s->members[s->degraded_member.load(std::memory_order_relaxed)];
        Client& owner = *clients[x.client];
        ++counts.rebuild_ok;
        counts.rebuilt_bytes += x.body_len;
        auto& metrics = EcMetrics::instance();
        metrics.rebuild_tasks.inc({"ok"});
        metrics.rebuilt_bytes.inc(static_cast<int64_t>(x.body_len));
        Invalidate(s, kCauseRebuilt, /*delete_parity=*/true, now);
        if (auto it = owner.data.find(x.bucket_id);
            it != owner.data.end() && it->second.seal_tag == x.seal_tag) {
            GoneData(owner, it, now);
        }
        owner.orphans[x.bucket_id] = x.seal_tag;
        if (!owner.degraded) {
            QueueDeleteBucket(owner, x.bucket_id, x.seal_tag, now);
        }
    }

    // R15: a bucket of `c` whose keys are another client's now.
    void QueueDeleteBucket(Client& c, uint64_t bucket_id, uint32_t seal_tag,
                           Clock::time_point now, uint32_t attempt = 1) {
        if (c.excluded || !c.has_endpoint) return;
        if (!c.deleting_buckets.insert(bucket_id).second) return;
        EcTask task;
        task.task_id = next_task_id++;
        task.type = kEcTaskDeleteBucket;
        task.bucket_id = bucket_id;
        EcMember self;
        self.client_id = c.id;
        self.endpoint = c.endpoint;
        self.bucket_id = bucket_id;
        self.seal_tag = seal_tag;
        task.members.push_back(std::move(self));
        const auto deadline = now + opt.delete_parity_timeout;
        Task entry{kEcTaskDeleteBucket, c.index, {}, attempt};
        entry.bucket_id = bucket_id;
        entry.seal_tag = seal_tag;
        tasks.emplace(task.task_id, entry);
        deadlines.emplace(deadline, task.task_id);
        Give(c, std::move(task), deadline);
        EcMetrics::instance().delete_bucket_tasks.inc();
    }

    // The retention (7.4 cutoff): per client, the median age of its last
    // buckets gone; the median over the clients with any. O(clients).
    void UpdateRetention() {
        std::vector<int64_t> per_client;
        for (const auto& c : clients) {
            const size_t n =
                std::min<size_t>(c->gone_samples, kEcRetentionSamples);
            if (n == 0) continue;
            std::vector<int64_t> ages(c->gone_ages.begin(),
                                      c->gone_ages.begin() + n);
            std::nth_element(ages.begin(), ages.begin() + n / 2, ages.end());
            per_client.push_back(ages[n / 2]);
        }
        if (per_client.empty()) {
            retention_ms = 0;
        } else {
            std::nth_element(per_client.begin(),
                             per_client.begin() + per_client.size() / 2,
                             per_client.end());
            retention_ms = per_client[per_client.size() / 2];
        }
        rebuild_cutoff_ms =
            retention_ms > 0
                ? WallMs() -
                      static_cast<int64_t>(static_cast<double>(retention_ms) *
                                           kEcRebuildCutoff)
                : 0;
        m.rebuild_cutoff_ms_.store(rebuild_cutoff_ms,
                                   std::memory_order_relaxed);
    }

    // A data bucket gone (an event): its age, for the retention.
    void SampleGone(Client& c, const DataBucket& b) {
        if (b.seal_time_ms <= 0) return;
        c.gone_ages[c.gone_samples % kEcRetentionSamples] =
            std::max<int64_t>(0, WallMs() - b.seal_time_ms);
        ++c.gone_samples;
    }

    // R3: the parities' lists (EcHeartbeatResponse::degraded): each P's
    // degraded stripes in the queue (worth rebuilding) or under way, all of
    // them in every reply; and the normal ones past the cutoff counted.
    // O(queued) a tick.
    void PublishDegradedLists() {
        std::unordered_map<uint32_t, std::vector<EcStripeId>> lists;
        queued_past_cutoff = 0;
        for (const auto& [p, q] : rebuild_queues) {
            auto& list = lists[p];
            for (const auto& key : q.urgent) list.push_back(key.id);
            for (const auto& key : q.normal) {
                if (PastCutoff(key)) {
                    ++queued_past_cutoff;
                } else {
                    list.push_back(key.id);
                }
            }
        }
        for (const auto& [id, task] : tasks) {
            if (task.type == kEcTaskRebuild && stripes.contains(task.stripe)) {
                lists[task.client].push_back(task.stripe);
            }
        }
        for (const auto& [due, id] : backoff) {
            auto it = stripes.find(id);
            if (it == stripes.end()) continue;
            const Stripe& s = *it->second;
            if (s.urgent || WorthRebuilding(s, rebuild_cutoff_ms)) {
                lists[s.parity_client].push_back(id);
            }
        }
        for (uint32_t p : degraded_listed) {
            if (!lists.contains(p)) lists[p];  // emptied
        }
        degraded_listed.clear();
        for (auto& [p, list] : lists) {
            Client& c = *clients[p];
            if (!list.empty()) degraded_listed.insert(p);
            std::lock_guard<std::mutex> lock(c.mailbox->mutex);
            c.mailbox->degraded = std::move(list);
        }
    }

    // The decode reads the queries counted (R2): those stripes ordered
    // again. O(log n) a stripe.
    void TakeDecodeReads() {
        std::vector<EcStripeId> read;
        {
            std::lock_guard<std::mutex> lock(m.read_stripes_mutex_);
            read.swap(m.read_stripes_);
        }
        for (const auto& id : read) {
            auto it = stripes.find(id);
            if (it == stripes.end()) continue;
            it->second->read_pending.store(false, std::memory_order_relaxed);
            Reorder(it->second.get());
        }
    }

    // -------------------------------------------- degraded clients (7.1)

    // G1, 4.3: `client` expired owning stripes.
    void OnDegrade(const UUID& id, Clock::time_point now) {
        Client& c = ClientOf(id, nullptr);
        if (c.degraded) return;
        c.degraded = true;
        SetAlive(c, false);
        UpdateEligible(c);
        size_t degraded = 0, ended = 0;
        std::vector<Stripe*> mine;
        for (const auto& [sid, stripe] : stripes) mine.push_back(stripe.get());
        for (Stripe* s : mine) {
            if (!stripes.contains(s->id)) continue;  // ended meanwhile
            if (s->parity_client == c.index) {
                // Its parity cannot be read: the stripe protects nothing.
                ++ended;
                switch (s->state) {
                    case State::kEncoding:
                        EndEncoding(s, EncodeEnd::kFailed, false, now);
                        break;
                    case State::kLive:
                        Invalidate(s, kCauseParityGone, false, now);
                        break;
                    case State::kAdopting:
                        Reject(s, false, now);
                        break;
                }
                continue;
            }
            for (uint32_t i = 0; i < s->members.size(); ++i) {
                Member& member = s->members[i];
                if (member.client != c.index) continue;
                if (s->state == State::kLive) {
                    MarkDegraded(s, i, now);
                    ++degraded;
                } else if (s->state == State::kEncoding) {
                    // P reads its bucket, which is gone with it: no stripe.
                    EndEncoding(s, EncodeEnd::kFailed, s->parity_bucket != 0,
                                now);
                    ++ended;
                } else if (s->state == State::kAdopting && !member.claimed) {
                    // 4.3: its owner degraded, the member is taken as its
                    // parity reported it (it cannot report).
                    if (!ClaimUnreported(s, member, c)) {
                        Reject(s, true, now);
                        ++ended;
                        break;
                    }
                    if (s->unverified > 0) --s->unverified;
                    if (s->unverified == 0) FinishAdoption(s, now);
                    ++degraded;
                }
                break;
            }
        }
        LOG(INFO) << "client_id=" << id
                  << ", action=ec_client_degraded, stripes=" << degraded
                  << ", ended_as_parity=" << ended;
    }

    // An adopting stripe's member whose owner cannot report (degraded), or
    // has not (down since before the start, its disk still mounted: 4.3,
    // 15.8): taken as its parity's header says, its owner's address from
    // it. A reader checks every seal tag, so the worst a wrong one does is
    // a read failed; its owner's report checks it (SealedData,
    // CompleteReport), its expiry degrades it.
    void TrustMember(Stripe* s, Member& member, Client& owner) {
        if (!owner.has_endpoint && member.peer != nullptr) {
            SetEndpoint(owner, member.peer->endpoint, Now());
        }
        if (owner.peer != nullptr) member.peer = owner.peer;
        member.claimed = true;
        member.trusted = true;
        owner.trusted[member.bucket_id] = s;
        owner.awaiting.erase(s);
        ++counts.trusted_members;
        EcMetrics::instance().trusted_members.inc();
    }

    // A member of an owner that has not reported in full: its bucket
    // checked if known (a report given up halfway listed it), else taken
    // on trust. False: not its bucket (the stripe is not taken).
    bool ClaimUnreported(Stripe* s, Member& member, Client& owner) {
        if (owner.data.contains(member.bucket_id)) {
            owner.awaiting.erase(s);
            return Verify(s, member);
        }
        TrustMember(s, member, owner);
        return true;
    }

    // A stripe with a member on trust whose bucket is not that one, or not
    // there: it ends, its parity deleted.
    void EndTrusted(Stripe* s, Clock::time_point now) {
        if (s->state == State::kLive) {
            Invalidate(s, kCauseMemberGone, /*delete_parity=*/true, now);
        } else if (s->state == State::kAdopting) {
            Reject(s, /*delete_parity=*/true, now);
        }
    }

    // Whether an owner's member is taken on trust: it has sent no full
    // report, its disk is mounted, and the resync is over (4.3, 15.8).
    bool TrustsUnreported(const Client& owner) const {
        return !resync && owner.report == Report::kNone && opt.is_mounted &&
               opt.is_mounted(owner.id);
    }

    // At the resync's end: the members of the owners it trusts now (above),
    // their stripes live once no member waits. O(awaited members).
    size_t TrustAwaited(Clock::time_point now) {
        std::vector<std::pair<uint32_t, Stripe*>> todo;
        for (const auto& c : clients) {
            if (c->awaiting.empty() || !TrustsUnreported(*c)) continue;
            for (Stripe* s : c->awaiting) todo.emplace_back(c->index, s);
        }
        size_t trusted = 0;
        for (const auto& [index, s] : todo) {
            Client& owner = *clients[index];
            if (!owner.awaiting.contains(s)) continue;  // ended meanwhile
            bool ok = true;
            for (auto& member : s->members) {
                if (member.client != owner.index || member.claimed) continue;
                if (!ClaimUnreported(s, member, owner)) {
                    ok = false;
                    break;
                }
                if (member.trusted) ++trusted;
                if (s->unverified > 0) --s->unverified;
            }
            owner.awaiting.erase(s);
            if (!ok) {
                Reject(s, /*delete_parity=*/true, now);
            } else if (s->unverified == 0) {
                FinishAdoption(s, now);
            }
        }
        return trusted;
    }

    // G6: back, the same instance.
    void OnRecover(const UUID& id, Clock::time_point now) {
        auto found = client_index.find(id);
        if (found == client_index.end()) return;
        Client& c = *clients[found->second];
        if (!c.degraded) return;
        c.degraded = false;
        size_t cancelled = 0;
        for (const auto& [sid, stripe] : stripes) {
            Stripe* s = stripe.get();
            if (!s->degraded.load(std::memory_order_relaxed) ||
                s->members[s->degraded_member.load(std::memory_order_relaxed)]
                        .client != c.index) {
                continue;
            }
            s->degraded.store(false, std::memory_order_release);
            if (s->in_queue || s->in_backoff) {
                UnqueueRebuild(s);
                ++cancelled;
            }
            if (s->rebuild_task != 0 &&
                CancelGiven(*clients[s->parity_client], s->rebuild_task)) {
                tasks.erase(s->rebuild_task);
                rebuilding.erase(s->parity_client);
                s->rebuild_task = 0;
                ++cancelled;
            }
            // A rebuild under way is let run: its keys go to P, and the
            // stripe ends with it (RebuildDone, an orphan to delete here).
            if (s->rebuild_task == 0) {
                s->queued.store(false, std::memory_order_release);
                s->urgent_asked.store(false, std::memory_order_relaxed);
                DropRecord(s->id);
            }
        }
        for (const auto& [bucket, seal_tag] : c.orphans) {
            QueueDeleteBucket(c, bucket, seal_tag, now);
        }
        LOG(INFO) << "client_id=" << id << ", action=ec_client_back"
                  << ", rebuilds_cancelled=" << cancelled
                  << ", buckets_to_delete=" << c.orphans.size();
    }

    // Its degraded state ended (its TTL, no stripe left): a client gone.
    void OnDepart(const UUID& id, Clock::time_point now) {
        auto found = client_index.find(id);
        if (found == client_index.end()) return;
        Client& c = *clients[found->second];
        c.degraded = false;
        Forget(c, now);
        c.orphans.clear();
    }

    // 7.1: a degraded client's address is another client's now: a new
    // instance (its disk wiped). Its stripes worth rebuilding go on; the
    // others end (owner_new_instance).
    void OnNewInstance(Client& old, Clock::time_point now) {
        std::vector<Stripe*> ending;
        for (const auto& [sid, stripe] : stripes) {
            Stripe* s = stripe.get();
            if (!s->degraded.load(std::memory_order_relaxed) ||
                s->members[s->degraded_member.load(std::memory_order_relaxed)]
                        .client != old.index) {
                continue;
            }
            const bool worthy = WorthRebuilding(*s, rebuild_cutoff_ms);
            if (!worthy) ending.push_back(s);
        }
        for (Stripe* s : ending) {
            if (stripes.contains(s->id)) {
                Invalidate(s, kCauseOwnerNewInstance, true, now);
            }
        }
        LOG(INFO) << "client_id=" << old.id << ", endpoint=" << old.endpoint
                  << ", action=ec_client_new_instance, stripes_ended="
                  << ending.size();
    }

    // ---------------------------------------------------------- forgetting

    bool HasState(const Client& c) const {
        return c.report != Report::kNone || !c.data.empty() ||
               !c.parities.empty() || !c.awaiting.empty() ||
               !c.trusted.empty() || c.parity_bytes != 0;
    }

    // A client gone (3.1.3, 6): the stripes of its buckets end
    // (member_gone), those it is P of too (parity_gone); it reports in full
    // if it comes back.
    void Forget(Client& c, Clock::time_point now) {
        LOG(INFO) << "client_id=" << c.id << ", endpoint=" << c.endpoint
                  << ", action=ec_forget_client, buckets=" << c.data.size()
                  << ", parities=" << c.parities.size();
        std::vector<Stripe*> as_parity;
        for (const auto& [id, stripe] : stripes) {
            if (stripe->parity_client == c.index) {
                as_parity.push_back(stripe.get());
            }
        }
        for (Stripe* s : as_parity) {
            switch (s->state) {
                case State::kEncoding:
                    EndEncoding(s, EncodeEnd::kFailed, false, now);
                    break;
                case State::kLive:
                    Invalidate(s, kCauseParityGone, false, now);
                    break;
                case State::kAdopting:
                    Reject(s, false, now);
                    break;
            }
        }
        while (!c.data.empty()) GoneData(c, c.data.begin(), now);
        c.parities.clear();
        std::vector<Stripe*> awaiting(c.awaiting.begin(), c.awaiting.end());
        for (Stripe* s : awaiting) {
            if (c.awaiting.contains(s)) Reject(s, true, now);
        }
        c.awaiting.clear();
        // Its members of stripes it never reported (taken from their parity
        // when it was degraded): their stripes end too.
        std::vector<Stripe*> as_member;
        for (const auto& [id, stripe] : stripes) {
            for (const auto& member : stripe->members) {
                if (member.client == c.index) {
                    as_member.push_back(stripe.get());
                    break;
                }
            }
        }
        for (Stripe* s : as_member) {
            if (!stripes.contains(s->id)) continue;
            switch (s->state) {
                case State::kEncoding:
                    EndEncoding(s, EncodeEnd::kFailed, true, now);
                    break;
                case State::kLive:
                    Invalidate(s, kCauseMemberGone, true, now);
                    break;
                case State::kAdopting:
                    Reject(s, true, now);
                    break;
            }
        }
        for (auto it = tasks.begin(); it != tasks.end();) {
            it = it->second.client == c.index ? tasks.erase(it) : std::next(it);
        }
        rebuilding.erase(c.index);
        {
            std::lock_guard<std::mutex> lock(c.mailbox->mutex);
            c.mailbox->tasks.clear();
            c.mailbox->degraded.clear();
        }
        c.deleting.clear();
        c.deleting_buckets.clear();
        c.orphans.clear();
        c.trusted.clear();
        c.report = Report::kNone;
        c.pages = c.next_page = c.last_pages = 0;
        if (!c.excluded) c.mailbox->need_full.store(true);
        UpdateEligible(c);
    }

    // ------------------------------------------------------------ messages

    void OnHeartbeat(Message& message) {
        EcHeartbeatRequest& request = message.request;
        const Clock::time_point now = Now();
        Client& c = ClientOf(request.client_id, message.mailbox);
        ++counts.heartbeats;
        c.heard_in = resync_round;
        SetEndpoint(c, request.rpc_endpoint, now);
        MarkSeen(c, message.received, now);
        if (request.ec_epoch_seen != m.epoch_) {
            // Told against another epoch's state: a full report first.
            if (!c.excluded) c.mailbox->need_full.store(true);
            return;
        }
        if (c.excluded) {
            c.mailbox->need_full.store(false);
            return;
        }
        bool page = false;
        if (request.full) page = BeginPage(c, request);
        // Events of a client that owes a full report are covered by it.
        if (request.full ? page : c.report == Report::kReported) {
            ApplyEvents(c, request.events, request.full, now);
        }
        for (const auto& result : request.results) OnResult(c, result, now);
        if (page) {
            for (const auto& header : request.parities) {
                ApplyHeader(c, header, now);
            }
            if (request.page + 1 == request.pages) CompleteReport(c, now);
        }
        FormStripes(now);
        // A result may have freed a P (7.4: one rebuild a P).
        DispatchRebuilds(now);
    }

    // R16: as at a start, the epoch kept.
    void OnReset(Clock::time_point now) {
        LOG(INFO) << "action=ec_reset, epoch=" << m.epoch_
                  << ", stripes=" << stripes.size()
                  << ", clients=" << clients.size();
        for (auto& [id, stripe] : stripes) {
            Unpublish(stripe.get());
            retired.push_back(std::move(stripe));
        }
        stripes.clear();
        tasks.clear();
        deadlines.clear();
        waiting.clear();
        by_parity.clear();
        pending_count = 0;
        rebuild_queues.clear();
        backoff.clear();
        rebuilding.clear();
        queued_normal = queued_urgent = queued_past_cutoff = 0;
        {
            std::lock_guard<std::mutex> lock(m.owners_mutex_);
            m.member_stripes_.clear();
        }
        {
            std::lock_guard<std::mutex> lock(m.rebuilds_mutex_);
            m.rebuilds_.clear();
        }
        {
            std::lock_guard<std::mutex> lock(m.read_stripes_mutex_);
            m.read_stripes_.clear();
        }
        for (auto& d : domains) {
            d->pending.clear();
            d->waiting_key.reset();
            d->eligible_clients = 0;
            d->parity_bytes = 0;
        }
        for (auto& client : clients) {
            Client& c = *client;
            c.data.clear();
            c.parities.clear();
            c.awaiting.clear();
            c.trusted.clear();
            c.deleting.clear();
            // Every disk is cleared: nothing of R15 is left to delete.
            c.orphans.clear();
            c.deleting_buckets.clear();
            c.report = Report::kNone;
            c.pages = c.next_page = c.last_pages = 0;
            c.parity_bytes = 0;
            c.eligible = false;
            {
                std::lock_guard<std::mutex> lock(c.mailbox->mutex);
                c.mailbox->tasks.clear();
                c.mailbox->degraded.clear();
            }
            c.mailbox->need_full.store(!c.excluded);
        }
        degraded_listed.clear();
        protected_bytes = unprotected_bytes = live_parity_bytes = 0;
        live_stripes = encoding_stripes = adopting_stripes = 0;
        live_by_width.fill(0);
        resync = true;
        m.resyncing_.store(true, std::memory_order_release);
        resync_start = now;
        resync_mounted =
            opt.mounted_clients ? opt.mounted_clients() : std::vector<UUID>{};
        ++resync_round;
        EcMetrics::instance().resyncing.update(1);
    }

    void OnTick(Clock::time_point now) {
        // Clients not heard from are not alive; gone ones are forgotten.
        // One never heard from yet, known only as the owner of a member of
        // a stripe another client reported, is given the resync's time to
        // report (4.3): after a master started anew (no Simple HA) no disk
        // is mounted until each client mounts its own again, a few seconds
        // in, and forgetting it at once ended every stripe it is in.
        for (auto& client : clients) {
            Client& c = *client;
            if (c.alive && (!c.last_seen ||
                            now - *c.last_seen > opt.client_alive_timeout)) {
                SetAlive(c, false);
            }
            if (!c.alive && HasState(c) &&
                !(opt.is_mounted && opt.is_mounted(c.id)) &&
                (c.last_seen || now - c.known_since >= opt.resync_timeout)) {
                Forget(c, now);
            }
        }
        // Tasks due (B2).
        while (!deadlines.empty() && deadlines.begin()->first <= now) {
            const uint64_t id = deadlines.begin()->second;
            deadlines.erase(deadlines.begin());
            auto it = tasks.find(id);
            if (it == tasks.end()) continue;
            const Task task = it->second;
            if (task.type == kEcTaskEncode) {
                auto sit = stripes.find(task.stripe);
                if (sit != stripes.end() &&
                    sit->second->state == State::kEncoding &&
                    sit->second->task_id == id) {
                    // A parity seen is deleted; one written later is,
                    // once its Sealed comes (SealedParity): deleting it now
                    // could run before it is written.
                    Stripe* s = sit->second.get();
                    EndEncoding(s, EncodeEnd::kTimedOut, s->parity_bucket != 0,
                                now);
                } else {
                    tasks.erase(it);
                }
            } else if (task.type == kEcTaskDeleteParity) {
                tasks.erase(it);
                Client& c = *clients[task.client];
                CancelGiven(c, id);
                c.deleting.erase(task.stripe);
                if (task.attempt < kEcDeleteParityAttempts) {
                    QueueDeleteParity(c, task.stripe, now, task.attempt + 1);
                }
            } else if (task.type == kEcTaskRebuild) {
                tasks.erase(it);
                rebuilding.erase(task.client);
                CancelGiven(*clients[task.client], id);
                auto sit = stripes.find(task.stripe);
                if (sit != stripes.end() && sit->second->rebuild_task == id) {
                    Stripe* s = sit->second.get();
                    s->rebuild_task = 0;
                    ++counts.rebuild_timed_out;
                    EcMetrics::instance().rebuild_tasks.inc({"timed_out"});
                    RetryRebuild(s, now);
                } else {
                    EndOrphanedRebuild(task, /*ok=*/false, now);
                }
            } else if (task.type == kEcTaskDeleteBucket) {
                tasks.erase(it);
                Client& c = *clients[task.client];
                CancelGiven(c, id);
                c.deleting_buckets.erase(task.bucket_id);
                if (task.attempt < kEcDeleteParityAttempts &&
                    c.orphans.contains(task.bucket_id) && !c.degraded) {
                    QueueDeleteBucket(c, task.bucket_id, task.seal_tag, now,
                                      task.attempt + 1);
                }
            } else {
                tasks.erase(it);
            }
        }
        // Buckets that waited too long are left unprotected (R11).
        while (!waiting.empty() &&
               now - std::get<0>(*waiting.begin()) > opt.pending_max_age) {
            Domain& d = *domains[std::get<2>(*waiting.begin())];
            const PendingRef ref = d.pending.begin()->second;
            Client& owner = *clients[ref.client];
            RemovePending(owner, owner.data.at(ref.bucket_id));
            ++counts.pending_dropped;
            EcMetrics::instance().pending_dropped.inc();
        }
        CheckResync(now);
        FormStripes(now);
        // Rebuilds (7.4): the cutoff, the decode reads, the queue, and the
        // parities' lists of degraded stripes (R3).
        UpdateRetention();
        TakeDecodeReads();
        DispatchRebuilds(now);
        if (!rebuild_queues.empty() || !backoff.empty() ||
            !degraded_listed.empty() || !rebuilding.empty()) {
            PublishDegradedLists();
        } else {
            queued_past_cutoff = 0;  // no queue
        }
        // The bytes of degraded members still decodable: O(stripes), while
        // a client is degraded.
        uint64_t bytes = 0;
        if (std::any_of(clients.begin(), clients.end(),
                        [](const auto& c) { return c->degraded; })) {
            for (const auto& [id, stripe] : stripes) {
                if (stripe->degraded.load(std::memory_order_relaxed)) {
                    bytes += stripe
                                 ->members[stripe->degraded_member.load(
                                     std::memory_order_relaxed)]
                                 .body_len;
                }
            }
        }
        EcMetrics::instance().degraded_bytes.update(
            static_cast<int64_t>(bytes));
    }

    void FillSnapshot(Snapshot& out) {
        out = counts;
        out.epoch = m.epoch_;
        out.resyncing = resync;
        out.alive_domains = alive_domains;
        out.protected_bytes = protected_bytes;
        out.unprotected_bytes = unprotected_bytes;
        out.parity_bytes = live_parity_bytes;
        out.tasks = tasks.size();
        std::map<EcStripeId, StripeSnapshot> by_id;
        for (const auto& [id, s] : stripes) {
            StripeSnapshot stripe;
            stripe.id = id;
            stripe.state = s->state == State::kLive       ? "live"
                           : s->state == State::kAdopting ? "adopting"
                                                          : "encoding";
            stripe.parity_client = clients[s->parity_client]->id;
            stripe.parity_bucket = s->parity_bucket;
            stripe.xor_len = s->xor_len;
            for (const auto& member : s->members) {
                stripe.members.emplace_back(clients[member.client]->id,
                                            member.bucket_id);
            }
            stripe.last_access_min = s->last_access_min.load();
            stripe.task_id = s->task_id;
            stripe.degraded = s->degraded.load();
            stripe.degraded_member = s->degraded_member.load();
            stripe.queue = s->in_queue     ? (s->urgent ? "urgent" : "normal")
                           : s->in_backoff ? "backoff"
                           : s->rebuild_task != 0 ? "running"
                                                  : "";
            stripe.decode_reads = s->decode_reads.load();
            stripe.rebuild_attempts = s->rebuild_attempts;
            by_id.emplace(id, std::move(stripe));
        }
        for (auto& [id, stripe] : by_id) out.stripes.push_back(stripe);
        for (const auto& d : domains) {
            auto& list = out.pending[d->name];
            for (const auto& [key, ref] : d->pending) {
                list.emplace_back(clients[ref.client]->id, ref.bucket_id);
            }
        }
        for (const auto& c : clients) {
            out.domains[c->id] = c->domain == kNoIndex
                                     ? std::string()
                                     : domains[c->domain]->name;
            out.buckets[c->id] = c->data.size();
            if (c->degraded) out.degraded_clients.insert(c->id);
            if (!c->orphans.empty()) out.orphans[c->id] = c->orphans.size();
            if (!c->trusted.empty()) out.trusted[c->id] = c->trusted.size();
        }
        out.queued_normal = queued_normal;
        out.queued_urgent = queued_urgent;
        out.queued_past_cutoff = queued_past_cutoff;
        out.retention_ms = retention_ms;
        out.rebuild_cutoff_ms = rebuild_cutoff_ms;
        out.rebuild_tokens = rebuild_tokens;
    }

    void PublishGauges(size_t queued) {
        auto& metrics = EcMetrics::instance();
        metrics.stripes.update({"live"}, static_cast<int64_t>(live_stripes));
        metrics.stripes.update({"encoding"},
                               static_cast<int64_t>(encoding_stripes));
        metrics.stripes.update({"adopting"},
                               static_cast<int64_t>(adopting_stripes));
        // Widths up to N, and wider ones adopted from an earlier N (10).
        for (uint32_t width = 1; width < live_by_width.size(); ++width) {
            const uint32_t bit = 1u << width;
            if (width > opt.max_stripe_width && live_by_width[width] == 0 &&
                (exported_widths & bit) == 0) {
                continue;
            }
            exported_widths |= bit;
            metrics.live_stripes_by_width.update({std::to_string(width)},
                                                 live_by_width[width]);
        }
        metrics.protected_bytes.update(static_cast<int64_t>(protected_bytes));
        metrics.unprotected_bytes.update(
            static_cast<int64_t>(unprotected_bytes));
        metrics.parity_bytes.update(static_cast<int64_t>(live_parity_bytes));
        metrics.pending_buckets.update(static_cast<int64_t>(pending_count));
        metrics.alive_domains.update(alive_domains);
        metrics.queued_items.update(static_cast<int64_t>(queued));
        // As of the last tick; the queue may have lost some since.
        const size_t past_cutoff = std::min(queued_past_cutoff, queued_normal);
        metrics.rebuild_queue.update(
            {"normal"}, static_cast<int64_t>(queued_normal - past_cutoff));
        metrics.rebuild_queue.update({"past_cutoff"},
                                     static_cast<int64_t>(past_cutoff));
        metrics.rebuild_queue.update({"urgent"},
                                     static_cast<int64_t>(queued_urgent));
        metrics.rebuild_queue.update({"running"},
                                     static_cast<int64_t>(rebuilding.size()));
        metrics.rebuild_queue.update({"backoff"},
                                     static_cast<int64_t>(backoff.size()));
        int64_t degraded = 0;
        for (const auto& c : clients) degraded += c->degraded ? 1 : 0;
        metrics.degraded_clients.update(degraded);
    }
};

// -------------------------------------------------------------- the class

EcBucketManager::EcBucketManager(Options options)
    : options_(std::move(options)),
      epoch_(options_.epoch != 0 ? options_.epoch : RandomEpoch()),
      core_(std::make_unique<Core>(*this)) {
    core_->resync_start = SteadyNow();
    core_->next_task_id = ((epoch_ & 0xffffffffULL) << 32) | 1;
}

EcBucketManager::~EcBucketManager() { Stop(); }

void EcBucketManager::Start() {
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        if (thread_.joinable() || stopping_) return;
        running_.store(true);
    }
    core_->resync_start = SteadyNow();
    // 4.3: the disks mounted at the start (a new leader's, restored).
    if (options_.mounted_clients) {
        core_->resync_mounted = options_.mounted_clients();
    }
    auto& metrics = EcMetrics::instance();
    metrics.Enable();
    metrics.resyncing.update(1);
    LOG(INFO) << "action=ec_bucket_manager_start, epoch=" << epoch_
              << ", max_stripe_width=" << options_.max_stripe_width
              << ", min_stripe_width=" << options_.min_stripe_width
              << ", fault_domain=" << ToString(options_.fault_domain)
              << ", mounted_disks=" << core_->resync_mounted.size();
    thread_ = std::thread([this] { Run(); });
}

void EcBucketManager::Stop() {
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        stopping_ = true;
        running_.store(false);
    }
    queue_cv_.notify_all();
    if (thread_.joinable()) {
        thread_.join();
        LOG(INFO) << "action=ec_bucket_manager_stop, epoch=" << epoch_;
        // Its gauges: none runs now.
        core_->live_stripes = core_->encoding_stripes = 0;
        core_->adopting_stripes = 0;
        core_->live_by_width.fill(0);
        core_->protected_bytes = core_->unprotected_bytes = 0;
        core_->live_parity_bytes = 0;
        core_->pending_count = 0;
        core_->alive_domains = 0;
        core_->PublishGauges(0);
        EcMetrics::instance().resyncing.update(0);
    }
    // Waiters on what was never taken are let go.
    std::deque<Message> left;
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        left.swap(queue_);
        queued_items_ = 0;
    }
    for (auto& message : left) {
        if (message.done && message.kind != Message::Kind::kPause) {
            message.done();
        }
    }
}

Clock::time_point EcBucketManager::SteadyNow() const {
    return options_.steady_now ? options_.steady_now() : Clock::now();
}

int64_t EcBucketManager::WallMs() const {
    if (options_.wall_ms) return options_.wall_ms();
    return duration_cast<milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

uint32_t EcBucketManager::NowMinutes() const {
    return static_cast<uint32_t>(std::max<int64_t>(0, WallMs()) / kMsPerMinute);
}

std::shared_ptr<EcBucketManager::Mailbox> EcBucketManager::MailboxOf(
    const UUID& client_id) {
    std::lock_guard<std::mutex> lock(mailboxes_mutex_);
    auto& mailbox = mailboxes_[client_id];
    if (!mailbox) mailbox = std::make_shared<Mailbox>();
    return mailbox;
}

size_t EcBucketManager::ShardOf(const BucketKey& key) {
    return ShardBits(BucketKeyHash{}(key));
}

size_t EcBucketManager::ShardOf(const EcStripeId& id) {
    return ShardBits(StripeIdHash{}(id));
}

tl::expected<EcHeartbeatResponse, ErrorCode> EcBucketManager::Heartbeat(
    EcHeartbeatRequest request) {
    if (!running_.load()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (request.client_id == UUID{0, 0} ||
        (request.full &&
         (request.pages == 0 || request.page >= request.pages))) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::shared_ptr<Mailbox> mailbox = MailboxOf(request.client_id);
    const bool epoch_seen = request.ec_epoch_seen == epoch_;
    const size_t items = request.events.size() + request.results.size() +
                         request.parities.size();
    const Clock::time_point now = SteadyNow();
    EcHeartbeatResponse response;
    response.enabled = true;
    response.ec_epoch = epoch_;
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        if (stopping_) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        // Whole or not at all (B1): one larger than the queue is taken when
        // the queue is empty.
        if (items > 0 && queued_items_ > 0 &&
            queued_items_ + items > options_.queue_capacity) {
            EcMetrics::instance().heartbeat_rejected.inc();
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        // Snapshot the mailbox before queuing this heartbeat so tasks
        // generated by processing it cannot race into its own reply.
        response.need_full = !epoch_seen || mailbox->need_full.load();
        {
            std::lock_guard<std::mutex> mailbox_lock(mailbox->mutex);
            // No task for a client that owes a full report: it takes none
            // before its parities are known.
            if (!response.need_full) {
                auto& tasks = mailbox->tasks;
                while (!tasks.empty() &&
                       response.tasks.size() < options_.max_tasks_per_reply) {
                    Mailbox::Entry entry = std::move(tasks.front());
                    tasks.pop_front();
                    const int64_t left =
                        duration_cast<milliseconds>(entry.deadline - now)
                            .count();
                    if (left <= 0) continue;  // given up on meanwhile
                    entry.task.deadline_ms = left;
                    response.tasks.push_back(std::move(entry.task));
                }
                response.more_tasks = !tasks.empty();
            }
            // R3 (15.8): the degraded stripes this client is the parity of,
            // all of them, in every reply.
            response.degraded = mailbox->degraded;
        }
        Message message;
        message.kind = Message::Kind::kHeartbeat;
        message.request = std::move(request);
        message.mailbox = mailbox;
        message.received = now;
        message.items = items;
        queue_.push_back(std::move(message));
        queued_items_ += items;
    }
    queue_cv_.notify_one();
    return response;
}

std::vector<int64_t> EcBucketManager::StripeIdle(
    const std::vector<EcStripeId>& stripes) {
    std::vector<int64_t> idle(stripes.size(), kEcStripeInvalid);
    const int64_t now_ms = WallMs();
    const int64_t cutoff = rebuild_cutoff_ms_.load(std::memory_order_relaxed);
    std::vector<EcStripeId> urgent;
    for (size_t i = 0; i < stripes.size(); ++i) {
        auto& shard = stripe_view_[ShardOf(stripes[i])];
        std::shared_lock<std::shared_mutex> lock(shard.mutex);
        auto it = shard.map.find(stripes[i]);
        if (it == shard.map.end()) continue;
        Stripe& stripe = *it->second;
        // From the end of the minute of the last read: a read in it may
        // have been as late as that. Taken from its start, the parity
        // looked up to a minute idler than its members, and went before
        // them (the engine keeps a bucket accessed after the boundary's
        // minute, and moves it to the minute it is told).
        const int64_t last = (static_cast<int64_t>(stripe.last_access_min.load(
                                  std::memory_order_relaxed)) +
                              1) *
                             kMsPerMinute;
        idle[i] = std::max<int64_t>(0, now_ms - last);
        // R3: its P is about to evict a degraded stripe's parity: rebuilt
        // first (15.8).
        if (stripe.degraded.load(std::memory_order_acquire) &&
            stripe.queued.load(std::memory_order_acquire) &&
            WorthRebuilding(stripe, cutoff) &&
            !stripe.urgent_asked.exchange(true, std::memory_order_relaxed)) {
            urgent.push_back(stripe.id);
        }
    }
    for (const auto& id : urgent) {
        Message message;
        message.kind = Message::Kind::kUrgent;
        message.stripe = id;
        Enqueue(std::move(message));
    }
    return idle;
}

uint32_t EcBucketManager::Lookup(const DiskReplica& replica, uint32_t now_min,
                                 StripeViews* views) {
    const BucketKey key{replica.owner, replica.bucket_id};
    auto& shard = bucket_view_[ShardOf(key)];
    std::shared_lock<std::shared_mutex> lock(shard.mutex);
    auto it = shard.map.find(key);
    if (it == shard.map.end()) return kNoEcStripe;
    const Stripe& stripe = *it->second.stripe;
    auto& value = it->second.stripe->last_access_min;
    uint32_t current = value.load(std::memory_order_relaxed);
    // Only a later minute is written: a hot stripe's line is not written
    // again within the minute.
    while (now_min > current &&
           !value.compare_exchange_weak(current, now_min,
                                        std::memory_order_relaxed)) {
    }
    if (views == nullptr) return kNoEcStripe;
    // The bucket table has the live stripes only, whose members do not
    // change; the lock keeps this one from being freed while it is read.
    // A reader finds its member by its replica's endpoint (the same
    // string) and bucket, and reads the value's range of the others and
    // of the parity (15.4 D0): a stripe it could not use is not given.
    const auto& member = stripe.members[it->second.member];
    if (member.peer->endpoint != replica.endpoint ||
        replica.offset > member.body_len ||
        replica.size > member.body_len - replica.offset ||
        member.body_len > stripe.xor_len) {
        return kNoEcStripe;
    }
    // R2: a reader decodes this replica of a degraded owner (7.4: rebuilt
    // first). Counted once a lookup; the thread orders it again once.
    Stripe* counted = it->second.stripe;
    if (counted->degraded.load(std::memory_order_acquire) &&
        it->second.member ==
            counted->degraded_member.load(std::memory_order_relaxed)) {
        counted->decode_reads.fetch_add(1, std::memory_order_relaxed);
        if (!counted->read_pending.exchange(true, std::memory_order_relaxed)) {
            std::lock_guard<std::mutex> read_lock(read_stripes_mutex_);
            read_stripes_.push_back(counted->id);
        }
    }
    return views->Add(stripe);
}

bool EcBucketManager::OwnsStripes(const UUID& client) const {
    std::lock_guard<std::mutex> lock(owners_mutex_);
    return member_stripes_.contains(client);
}

bool EcBucketManager::IsProtected(const UUID& owner, uint32_t bucket_id) const {
    const BucketKey key{owner, bucket_id};
    const auto& shard = bucket_view_[ShardOf(key)];
    std::shared_lock<std::shared_mutex> lock(shard.mutex);
    return shard.map.contains(key);
}

void EcBucketManager::DegradeClient(const UUID& client) {
    Message message;
    message.kind = Message::Kind::kDegrade;
    message.client = client;
    RunAndWait(std::move(message));
}

void EcBucketManager::RecoverClient(const UUID& client) {
    Message message;
    message.kind = Message::Kind::kRecover;
    message.client = client;
    Enqueue(std::move(message));
}

void EcBucketManager::DepartClient(const UUID& client) {
    Message message;
    message.kind = Message::Kind::kDepart;
    message.client = client;
    Enqueue(std::move(message));
}

bool EcBucketManager::KeepForRebuild(const UUID& owner, uint32_t bucket_id) {
    const BucketKey key{owner, bucket_id};
    auto& shard = bucket_view_[ShardOf(key)];
    std::optional<EcStripeId> urgent;
    {
        std::shared_lock<std::shared_mutex> lock(shard.mutex);
        auto it = shard.map.find(key);
        if (it == shard.map.end()) return false;
        Stripe& stripe = *it->second.stripe;
        // A member of a degraded stripe in the queue, not the one gone, and
        // worth rebuilding (7.4: R3 keeps no more than that).
        if (!stripe.degraded.load(std::memory_order_acquire) ||
            !stripe.queued.load(std::memory_order_acquire) ||
            it->second.member ==
                stripe.degraded_member.load(std::memory_order_relaxed) ||
            !WorthRebuilding(
                stripe, rebuild_cutoff_ms_.load(std::memory_order_relaxed))) {
            return false;
        }
        if (!stripe.urgent_asked.exchange(true, std::memory_order_relaxed)) {
            urgent = stripe.id;
        }
    }
    if (urgent) {
        Message message;
        message.kind = Message::Kind::kUrgent;
        message.stripe = *urgent;
        Enqueue(std::move(message));
    }
    return true;
}

std::shared_ptr<EcBucketManager::RebuildRecord> EcBucketManager::FindRebuild(
    const ReplaceLocalDiskRequest& request) const {
    std::lock_guard<std::mutex> lock(rebuilds_mutex_);
    auto it = rebuilds_.find(request.stripe);
    if (it == rebuilds_.end()) return nullptr;
    const auto& record = it->second;
    if (record->parity_client != request.client_id ||
        record->from_client != request.from_client_id ||
        record->from_bucket != request.from_bucket_id ||
        record->from_seal_tag != request.from_seal_tag) {
        return nullptr;
    }
    return record;
}

uint32_t EcBucketManager::StripeViews::PeerIndex(const EcPeer& peer) {
    auto [it, inserted] = peer_index_.try_emplace(
        std::string_view(peer.endpoint), static_cast<uint32_t>(peers_.size()));
    if (inserted) peers_.push_back(peer.endpoint);
    return it->second;
}

uint32_t EcBucketManager::StripeViews::Add(const Stripe& stripe) {
    auto [it, inserted] = stripe_index_.try_emplace(
        stripe.id, static_cast<uint32_t>(stripes_.size()));
    if (!inserted) return it->second;
    // 15.4 D0: the data members in their order (offset 0: their bodies
    // start their files), then the parity (its XOR body at parity_offset,
    // xor_len long).
    EcStripeView view;
    view.members.reserve(stripe.members.size() + 1);
    for (const auto& member : stripe.members) {
        EcStripeMember entry;
        entry.peer_idx = PeerIndex(*member.peer);
        entry.bucket_id = member.bucket_id;
        entry.offset = 0;
        entry.body_len = member.body_len;
        entry.seal_tag = member.seal_tag;
        view.members.push_back(entry);
    }
    EcStripeMember parity;
    parity.peer_idx = PeerIndex(*stripe.parity_peer);
    parity.bucket_id = stripe.parity_bucket;
    parity.offset = stripe.parity_offset;
    parity.body_len = stripe.xor_len;
    parity.seal_tag = stripe.parity_seal_tag;
    view.members.push_back(parity);
    stripes_.push_back(std::move(view));
    return it->second;
}

void EcBucketManager::Reset() {
    Message message;
    message.kind = Message::Kind::kReset;
    Enqueue(std::move(message));
}

void EcBucketManager::Enqueue(Message message) {
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        if (!stopping_) {
            queue_.push_back(std::move(message));
            message.done = nullptr;
        }
    }
    queue_cv_.notify_one();
    // Not taken (stopping): its waiter is let go.
    if (message.done && message.kind != Message::Kind::kPause) {
        message.done();
    }
}

void EcBucketManager::RunAndWait(Message message) {
    auto done = std::make_shared<std::promise<void>>();
    auto future = done->get_future();
    message.done = [done] { done->set_value(); };
    Enqueue(std::move(message));
    future.wait();
}

void EcBucketManager::Flush() {
    Message message;
    message.kind = Message::Kind::kBarrier;
    RunAndWait(std::move(message));
}

void EcBucketManager::TickForTesting() {
    Message message;
    message.kind = Message::Kind::kTick;
    RunAndWait(std::move(message));
}

std::function<void()> EcBucketManager::PauseForTesting() {
    auto resume = std::make_shared<std::promise<void>>();
    auto resumed = resume->get_future().share();
    auto paused = std::make_shared<std::promise<void>>();
    auto held = paused->get_future();
    Message message;
    message.kind = Message::Kind::kPause;
    message.done = [paused, resumed] {
        paused->set_value();
        resumed.wait();
    };
    Enqueue(std::move(message));
    held.wait();
    auto once = std::make_shared<std::once_flag>();
    return
        [resume, once] { std::call_once(*once, [&] { resume->set_value(); }); };
}

EcBucketManager::Snapshot EcBucketManager::SnapshotForTesting() {
    Snapshot snapshot;
    Message message;
    message.kind = Message::Kind::kSnapshot;
    message.snapshot = &snapshot;
    RunAndWait(std::move(message));
    return snapshot;
}

void EcBucketManager::Run() {
    const bool ticking = options_.tick.count() > 0;
    auto next_tick = Clock::now() + options_.tick;
    std::vector<std::function<void()>> done;
    for (;;) {
        std::deque<Message> batch;
        size_t queued = 0;
        {
            std::unique_lock<std::mutex> lock(queue_mutex_);
            const auto ready = [this] { return stopping_ || !queue_.empty(); };
            if (ticking) {
                queue_cv_.wait_until(lock, next_tick, ready);
            } else {
                queue_cv_.wait(lock, ready);
            }
            if (stopping_) break;
            batch.swap(queue_);
            queued_items_ = 0;
        }
        for (auto& message : batch) {
            switch (message.kind) {
                case Message::Kind::kHeartbeat:
                    core_->OnHeartbeat(message);
                    break;
                case Message::Kind::kReset:
                    core_->OnReset(core_->Now());
                    break;
                case Message::Kind::kTick:
                    core_->OnTick(core_->Now());
                    done.push_back(std::move(message.done));
                    break;
                case Message::Kind::kBarrier:
                    done.push_back(std::move(message.done));
                    break;
                case Message::Kind::kPause:
                    if (message.done) message.done();
                    break;
                case Message::Kind::kSnapshot:
                    core_->FillSnapshot(*message.snapshot);
                    done.push_back(std::move(message.done));
                    break;
                case Message::Kind::kDegrade:
                    core_->OnDegrade(message.client, core_->Now());
                    done.push_back(std::move(message.done));
                    break;
                case Message::Kind::kRecover:
                    core_->OnRecover(message.client, core_->Now());
                    break;
                case Message::Kind::kDepart:
                    core_->OnDepart(message.client, core_->Now());
                    break;
                case Message::Kind::kUrgent:
                    if (auto it = core_->stripes.find(message.stripe);
                        it != core_->stripes.end()) {
                        core_->MakeUrgent(it->second.get());
                    }
                    break;
            }
        }
        // The decode reads counted meanwhile (R2), the rebuilds they and
        // the results free.
        core_->TakeDecodeReads();
        core_->DispatchRebuilds(core_->Now());
        if (ticking && Clock::now() >= next_tick) {
            core_->OnTick(core_->Now());
            next_tick = Clock::now() + options_.tick;
        }
        ApplyViewOps();
        core_->retired.clear();
        {
            std::lock_guard<std::mutex> lock(queue_mutex_);
            queued = queued_items_;
        }
        core_->PublishGauges(queued);
        for (auto& callback : done) {
            if (callback) callback();
        }
        done.clear();
    }
}

void EcBucketManager::ApplyViewOps() {
    if (view_ops_.empty()) return;
    // By shard, each in its order; at most kEcViewBatch a lock hold, the
    // shards in turn (B9).
    std::array<std::vector<uint32_t>, 2 * kEcViewShards> by_shard;
    for (size_t i = 0; i < view_ops_.size(); ++i) {
        const ViewOp& op = view_ops_[i];
        const size_t shard = op.stripe_table
                                 ? kEcViewShards + ShardOf(op.stripe_id)
                                 : ShardOf(op.bucket);
        by_shard[shard].push_back(static_cast<uint32_t>(i));
    }
    std::array<size_t, 2 * kEcViewShards> at{};
    bool more = true;
    while (more) {
        more = false;
        for (size_t shard = 0; shard < by_shard.size(); ++shard) {
            const auto& ops = by_shard[shard];
            size_t& next = at[shard];
            if (next >= ops.size()) continue;
            const size_t end = std::min(ops.size(), next + kEcViewBatch);
            if (shard < kEcViewShards) {
                auto& table = bucket_view_[shard];
                std::unique_lock<std::shared_mutex> lock(table.mutex);
                for (; next < end; ++next) {
                    const ViewOp& op = view_ops_[ops[next]];
                    if (op.insert) {
                        table.map[op.bucket] =
                            BucketEntry{op.stripe, op.member};
                    } else if (auto it = table.map.find(op.bucket);
                               it != table.map.end() &&
                               it->second.stripe == op.stripe) {
                        table.map.erase(it);
                    }
                }
            } else {
                auto& table = stripe_view_[shard - kEcViewShards];
                std::unique_lock<std::shared_mutex> lock(table.mutex);
                for (; next < end; ++next) {
                    const ViewOp& op = view_ops_[ops[next]];
                    if (op.insert) {
                        table.map[op.stripe_id] = op.stripe;
                    } else if (auto it = table.map.find(op.stripe_id);
                               it != table.map.end() &&
                               it->second == op.stripe) {
                        table.map.erase(it);
                    }
                }
            }
            if (next < ops.size()) more = true;
        }
    }
    view_ops_.clear();
}

}  // namespace mooncake
