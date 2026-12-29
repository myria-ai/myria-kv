// Tests of the master's EC bucket manager (mem1_ssd_ecN, PR 3 of
// docs/source/design/store/mooncake-2.0/erasure-coding.md): EcHeartbeat and
// EcStripeIdle driven through MasterService by fake clients on several fault
// domains, with the bucket manager's clocks in the test's hands (3.1-3.4,
// 4.3, 6, 15.3, 15.7, R16, R17), its RPCs over coro_rpc, its wire types,
// its leadership under Simple HA, and EC off (section 13).

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <async_simple/coro/SyncAwait.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include "ec_bucket_manager.h"
#include "ec_metrics.h"
#include "master_service.h"
#include "rpc_service.h"
#include "rpc_types.h"
#include "types.h"
#include "utils.h"

namespace mooncake {
namespace ec_wire_copy {

// erasure-coding.md 15.7 as written, member for member: the bytes of the
// types in rpc_types.h must be these (the 2.0 client declares the same).
struct EcStripeId {
    uint64_t epoch;
    uint64_t seq;
};
YLT_REFL(EcStripeId, epoch, seq);
struct EcBucketInfo {
    uint64_t bucket_id;
    uint64_t body_len;
    uint64_t meta_len;
    uint32_t seal_tag;
    int64_t seal_time_ms;
    bool parity;
    EcStripeId parity_of;
    int64_t last_access_ms;
};
YLT_REFL(EcBucketInfo, bucket_id, body_len, meta_len, seal_tag, seal_time_ms,
         parity, parity_of, last_access_ms);
struct EcEvent {
    uint8_t type;
    EcBucketInfo bucket;
};
YLT_REFL(EcEvent, type, bucket);
struct EcMember {
    std::pair<uint64_t, uint64_t> client_id;
    std::string endpoint;
    uint64_t bucket_id;
    uint64_t body_len;
    uint32_t seal_tag;
    uint64_t meta_off_in_parity;
    uint64_t meta_len;
};
YLT_REFL(EcMember, client_id, endpoint, bucket_id, body_len, seal_tag,
         meta_off_in_parity, meta_len);
struct EcParityHeader {
    EcStripeId id;
    std::vector<EcMember> members;
    uint64_t parity_bucket_id;
    uint64_t parity_offset;
    uint32_t parity_seal_tag;
    uint64_t xor_len;
};
YLT_REFL(EcParityHeader, id, members, parity_bucket_id, parity_offset,
         parity_seal_tag, xor_len);
struct EcTask {
    uint64_t task_id;
    uint8_t type;
    EcStripeId stripe;
    std::vector<EcMember> members;
    uint32_t slot;
    uint64_t bucket_id;
    int64_t deadline_ms;
};
YLT_REFL(EcTask, task_id, type, stripe, members, slot, bucket_id, deadline_ms);
struct EcTaskResult {
    uint64_t task_id;
    int32_t error;
    EcParityHeader parity;
    std::vector<uint32_t> dropped_slots;
};
YLT_REFL(EcTaskResult, task_id, error, parity, dropped_slots);
struct EcHeartbeatRequest {
    std::pair<uint64_t, uint64_t> client_id;
    std::string rpc_endpoint;
    uint64_t ec_epoch_seen;
    bool full;
    uint32_t page;
    uint32_t pages;
    std::vector<EcEvent> events;
    std::vector<EcTaskResult> results;
    std::vector<EcParityHeader> parities;
};
YLT_REFL(EcHeartbeatRequest, client_id, rpc_endpoint, ec_epoch_seen, full, page,
         pages, events, results, parities);
struct EcHeartbeatResponse {
    bool enabled;
    uint64_t ec_epoch;
    bool need_full;
    bool more_tasks;
    std::vector<EcTask> tasks;
    std::vector<EcStripeId> degraded;
};
YLT_REFL(EcHeartbeatResponse, enabled, ec_epoch, need_full, more_tasks, tasks,
         degraded);

}  // namespace ec_wire_copy

namespace test {
namespace {

using namespace std::chrono_literals;
using SteadyClock = std::chrono::steady_clock;

// The fake wall clock's start (ms since the Unix epoch, in 2027): the
// bucket manager's minutes are whole from there.
constexpr int64_t kWallBaseMs = 1'800'000'000'000 - 1'800'000'000'000 % 60000;
constexpr uint64_t kBody = 1 << 20;
constexpr uint64_t kMetaLen = 4096;

uint32_t SealTag(uint64_t bucket_id) {
    return static_cast<uint32_t>(0x5000 + bucket_id);
}

EcEvent SealedEvent(const EcBucketInfo& bucket) {
    EcEvent event;
    event.type = kEcEventSealed;
    event.bucket = bucket;
    return event;
}

EcEvent GoneEvent(uint64_t bucket_id) {
    EcEvent event;
    event.type = kEcEventGone;
    event.bucket.bucket_id = bucket_id;
    return event;
}

template <typename T>
std::string Bytes(const T& value) {
    return struct_pack::serialize<std::string>(value);
}

// The bucket manager's settings of a test (at namespace scope: a default
// argument of the fixture's needs them complete).
struct EcTestSettings {
    uint32_t n = 6;
    uint32_t min_width = 2;
    EcFaultDomain fault_domain = EcFaultDomain::HOST;
    size_t queue_capacity = kEcQueueCapacity;
    size_t max_tasks_per_reply = kEcMaxTasksPerReply;
    // PR 5: --ec_rebuild_read_bytes_per_host, the clients' TTL at the master
    // (its client monitor, real time), --client_delist_s.
    uint64_t rebuild_rate = kDefaultEcRebuildReadBytesPerHost;
    uint64_t live_ttl_s = 600;
    uint64_t delist_s = kDefaultClientDelistSec;
};

}  // namespace

class EcBucketManagerTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("EcBucketManagerTest");
        FLAGS_logtostderr = true;
    }
    void TearDown() override {
        StopPinger();
        bm_.reset();
        service_.reset();
        google::ShutdownGoogleLogging();
    }

    // The LOCAL_DISK replicas of `key`: owner, endpoint and location.
    struct DiskReplicaView {
        UUID owner;
        std::string endpoint;
        uint64_t disk_loc{0};
        bool operator==(const DiskReplicaView&) const = default;
    };
    std::vector<DiskReplicaView> DiskReplicas(const std::string& key) {
        std::vector<DiskReplicaView> out;
        MasterService::MetadataAccessorRO accessor(
            service_.get(),
            MasterService::MakeObjectIdentity(key, TenantId::Default()));
        if (!accessor.Exists()) return out;
        for (const auto& replica : accessor.Get().GetAllReplicas()) {
            if (!replica.is_local_disk_replica()) continue;
            const auto desc = accessor.Get().GetReplicaDescriptor(replica);
            const auto& disk = desc.get_local_disk_descriptor();
            out.push_back({disk.client_id, disk.transport_endpoint,
                           replica.get_local_disk_location()});
        }
        return out;
    }

    int64_t UsedBytes(const UUID& client) {
        const auto usage = service_->local_ssd_manager_.GetUsage(client);
        return usage ? usage->used_bytes : -1;
    }
    bool DiskMounted(const UUID& client) {
        return service_->local_ssd_manager_.GetUsage(client).has_value();
    }

    bool WaitForUnmountCleanup(std::chrono::milliseconds timeout) {
        return service_->WaitForUnmountCleanupForTesting(timeout);
    }

    // The degraded clients' set at the master (7.1), and as the replica
    // queries see it (its lock-free slots).
    void MarkDegraded(const UUID& client) {
        service_->MarkClientExpired(client, std::chrono::steady_clock::now(),
                                    /*new_instance=*/false);
    }
    bool RecoverDegraded(const UUID& client) {
        return service_->RecoverExpiredClient(client);
    }
    void ClearDegraded() { service_->ClearExpiredClients(); }
    bool SeenDegraded(const UUID& client) {
        return service_->IsExpiredOwner(client);
    }

    // Pings the master for `clients` every 100 ms (real time) until they are
    // taken out: their TTL there (live_ttl_s) never ends. PR 5's tests.
    void PingAlways(const UUID& client) {
        {
            std::lock_guard<std::mutex> lock(ping_mutex_);
            pinged_.insert(client);
        }
        if (pinger_.joinable()) return;
        pinging_ = true;
        pinger_ = std::thread([this] {
            while (pinging_.load()) {
                std::vector<UUID> ids;
                {
                    std::lock_guard<std::mutex> lock(ping_mutex_);
                    ids.assign(pinged_.begin(), pinged_.end());
                }
                for (const auto& id : ids) (void)service_->Ping(id);
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
            }
        });
    }
    void StopPinging(const UUID& client) {
        std::lock_guard<std::mutex> lock(ping_mutex_);
        pinged_.erase(client);
    }
    void StopPinger() {
        pinging_ = false;
        if (pinger_.joinable()) pinger_.join();
    }

    using Settings = EcTestSettings;

    static MasterServiceConfig Config(
        const Settings& settings,
        CrossHostReplicaMode mode = CrossHostReplicaMode::MEM1_SSD_EC) {
        MasterServiceConfig config;
        config.default_kv_lease_ttl = 1000;
        config.client_live_ttl_sec = settings.live_ttl_s;
        config.enable_offload = true;
        config.cross_host_replica_mode = mode;
        config.ec_max_stripe_width = settings.n;
        config.ec_min_stripe_width = settings.min_width;
        config.ec_fault_domain = settings.fault_domain;
        config.ec_rebuild_read_bytes_per_host = settings.rebuild_rate;
        config.client_delist_s = settings.delist_s;
        config.allocation_strategy_type = AllocationStrategyType::RANDOM;
        return config;
    }

    void Start(Settings settings = {}) {
        // Started again in one test: the pings were of the service before.
        StopPinger();
        {
            std::lock_guard<std::mutex> lock(ping_mutex_);
            pinged_.clear();
        }
        bm_.reset();
        service_.reset();
        settings_ = settings;
        service_ = std::make_unique<MasterService>(Config(settings));
        ASSERT_TRUE(service_->IsEcMode());
        // The one the constructor started, with the system's clocks.
        ASSERT_NE(service_->EcBucketManagerForTesting(), nullptr);
        RestartBucketManager();
        // Started again at the first call of the test's clients (Call): its
        // resync knows the disks mounted by then, as a Simple HA leader's
        // knows those it restored (4.3). A start without Simple HA, no disk
        // mounted yet: RestartBucketManager() before mounting them.
        restart_at_first_call_ = true;
    }

    // A bucket manager with the test's clocks and no tick of its own.
    void RestartBucketManager() {
        restart_at_first_call_ = false;
        const Settings settings = settings_;
        service_->RestartEcBucketManagerForTesting(
            [this, settings](EcBucketManager::Options& options) {
                options.tick = 0ms;
                options.steady_now = [this] {
                    return steady_base_ +
                           std::chrono::milliseconds(now_ms_.load());
                };
                options.wall_ms = [this] { return WallNow(); };
                options.queue_capacity = settings.queue_capacity;
                options.max_tasks_per_reply = settings.max_tasks_per_reply;
            });
        bm_ = service_->EcBucketManagerForTesting();
        ASSERT_NE(bm_, nullptr);
    }

    int64_t WallNow() const { return kWallBaseMs + now_ms_.load(); }
    void Advance(std::chrono::milliseconds d) { now_ms_ += d.count(); }

    struct FakeClient {
        UUID id;
        std::string endpoint;
        uint64_t epoch{0};  // ec_epoch_seen
    };

    // A client whose local disk is mounted (the resync waits for it), or not.
    FakeClient NewClient(const std::string& endpoint, bool mount = true) {
        FakeClient client;
        client.id = generate_uuid();
        client.endpoint = endpoint;
        if (mount) {
            EXPECT_TRUE(
                service_->MountLocalDiskSegment(client.id, true).has_value());
        }
        return client;
    }

    // `count` clients on hosts 10.0.0.1, 10.0.0.2, ...: one fault domain
    // each under either policy.
    std::vector<FakeClient> NewClients(size_t count, bool mount = true) {
        std::vector<FakeClient> clients;
        for (size_t i = 0; i < count; ++i) {
            clients.push_back(
                NewClient("10.0.0." + std::to_string(i + 1) + ":50052", mount));
        }
        return clients;
    }

    static std::vector<FakeClient*> All(std::vector<FakeClient>& clients) {
        std::vector<FakeClient*> all;
        for (auto& client : clients) all.push_back(&client);
        return all;
    }

    EcHeartbeatRequest Request(const FakeClient& client) const {
        EcHeartbeatRequest request;
        request.client_id = client.id;
        request.rpc_endpoint = client.endpoint;
        request.ec_epoch_seen = client.epoch;
        return request;
    }

    // The call as is; the client takes the epoch of the reply.
    tl::expected<EcHeartbeatResponse, ErrorCode> Call(
        FakeClient& client, EcHeartbeatRequest request) {
        if (restart_at_first_call_) RestartBucketManager();
        auto reply = service_->EcHeartbeat(std::move(request));
        if (reply.has_value() && reply->enabled) client.epoch = reply->ec_epoch;
        return reply;
    }

    EcHeartbeatResponse Beat(FakeClient& client,
                             std::vector<EcEvent> events = {},
                             std::vector<EcTaskResult> results = {}) {
        EcHeartbeatRequest request = Request(client);
        request.events = std::move(events);
        request.results = std::move(results);
        auto reply = Call(client, std::move(request));
        EXPECT_TRUE(reply.has_value())
            << (reply ? "" : toString(reply.error()));
        return reply.value_or(EcHeartbeatResponse{});
    }

    // A full report of `buckets` (the events) and `parities` (on the last
    // page, as the client sends them) in `pages` pages; waited for.
    void Report(FakeClient& client, const std::vector<EcBucketInfo>& buckets,
                const std::vector<EcParityHeader>& parities = {},
                uint32_t pages = 1) {
        if (client.epoch != bm_->epoch()) Beat(client);
        ASSERT_EQ(client.epoch, bm_->epoch());
        size_t next = 0;
        for (uint32_t page = 0; page < pages; ++page) {
            EcHeartbeatRequest request = Request(client);
            request.full = true;
            request.page = page;
            request.pages = pages;
            const size_t end =
                page + 1 == pages
                    ? buckets.size()
                    : std::min(buckets.size(), next + buckets.size() / pages);
            for (; next < end; ++next) {
                request.events.push_back(SealedEvent(buckets[next]));
            }
            if (page + 1 == pages) request.parities = parities;
            auto reply = Call(client, std::move(request));
            ASSERT_TRUE(reply.has_value());
        }
        bm_->Flush();
    }

    void ReportEmpty(const std::vector<FakeClient*>& clients) {
        for (FakeClient* client : clients) Report(*client, {});
    }

    // Each client probes once, in order: its fault domain is known then (the
    // domains are indexed in that order, the tie-break of the P choice).
    void Probe(const std::vector<FakeClient*>& clients) {
        for (FakeClient* client : clients) Beat(*client);
        bm_->Flush();
    }

    EcBucketInfo Bucket(uint64_t bucket_id, uint64_t body_len = kBody,
                        int64_t age_ms = 0) const {
        EcBucketInfo bucket;
        bucket.bucket_id = bucket_id;
        bucket.body_len = body_len;
        bucket.meta_len = kMetaLen;
        bucket.seal_tag = SealTag(bucket_id);
        bucket.seal_time_ms = WallNow() - age_ms;
        return bucket;
    }

    EcBucketInfo ParityBucket(uint64_t bucket_id, const EcStripeId& stripe,
                              uint32_t seal_tag,
                              int64_t last_access_ms = 0) const {
        EcBucketInfo bucket = Bucket(bucket_id, kBody);
        bucket.seal_tag = seal_tag;
        bucket.parity = true;
        bucket.parity_of = stripe;
        bucket.last_access_ms = last_access_ms;
        return bucket;
    }

    // `client` seals bucket `bucket_id` now; waited for.
    EcBucketInfo Seal(FakeClient& client, uint64_t bucket_id,
                      uint64_t body_len = kBody) {
        const EcBucketInfo bucket = Bucket(bucket_id, body_len);
        Beat(client, {SealedEvent(bucket)});
        bm_->Flush();
        return bucket;
    }

    // `d` passes, the clients beating every 10 s at most (alive), then a
    // tick.
    void Pass(const std::vector<FakeClient*>& clients,
              std::chrono::milliseconds d) {
        while (d.count() > 0) {
            const auto step = std::min<std::chrono::milliseconds>(d, 10s);
            Advance(step);
            d -= step;
            for (FakeClient* client : clients) Beat(*client);
        }
        bm_->TickForTesting();
    }

    // The tasks the client gets now (what was queued before is done first).
    std::vector<EcTask> TakeTasks(FakeClient& client) {
        bm_->Flush();
        return Beat(client).tasks;
    }

    // An encode's result as the client sends it: its parity in
    // `parity_bucket`, the task's members but those of `dropped`.
    static EcTaskResult Encoded(const EcTask& task, uint64_t parity_bucket,
                                std::vector<uint32_t> dropped = {}) {
        EcTaskResult result;
        result.task_id = task.task_id;
        result.error = 0;
        result.parity.id = task.stripe;
        result.parity.parity_bucket_id = parity_bucket;
        result.parity.parity_offset = 8192;
        result.parity.parity_seal_tag = SealTag(parity_bucket);
        uint64_t meta_off = 4096;
        for (uint32_t i = 0; i < task.members.size(); ++i) {
            if (std::find(dropped.begin(), dropped.end(), i) != dropped.end()) {
                continue;
            }
            EcMember member = task.members[i];
            member.meta_off_in_parity = meta_off;
            meta_off += member.meta_len;
            result.parity.xor_len =
                std::max(result.parity.xor_len, member.body_len);
            result.parity.members.push_back(std::move(member));
        }
        result.dropped_slots = std::move(dropped);
        return result;
    }

    // P sends its parity bucket's Sealed and the encode's result.
    void Complete(FakeClient& parity, const EcTask& task,
                  uint64_t parity_bucket, std::vector<uint32_t> dropped = {}) {
        const EcTaskResult result =
            Encoded(task, parity_bucket, std::move(dropped));
        Beat(parity,
             {SealedEvent(ParityBucket(parity_bucket, task.stripe,
                                       SealTag(parity_bucket)))},
             {result});
        bm_->Flush();
    }

    EcBucketManager::Snapshot Snap() { return bm_->SnapshotForTesting(); }

    // Stops the client monitor (it publishes the heartbeat snapshots) and
    // publishes one where each of `lost` last pinged 10 s ago, each of
    // `online` now: the replica queries order the replicas by it.
    static void PublishHeartbeats(MasterService& service,
                                  const std::vector<UUID>& online,
                                  const std::vector<UUID>& lost) {
        service.client_monitor_running_ = false;
        if (service.client_monitor_thread_.joinable()) {
            service.client_monitor_thread_.join();
        }
        const auto now = std::chrono::steady_clock::now();
        const auto ttl = std::chrono::seconds(service.client_live_ttl_sec_);
        std::unordered_map<UUID, std::chrono::steady_clock::time_point,
                           boost::hash<UUID>>
            client_ttl;
        for (const auto& id : online) client_ttl[id] = now + ttl;
        for (const auto& id : lost) {
            client_ttl[id] = now - std::chrono::seconds(10) + ttl;
        }
        service.PublishHeartbeatSnapshot(client_ttl, now, /*trusted=*/true);
    }

    std::vector<int64_t> Idle(const std::vector<EcStripeId>& stripes) {
        auto idle = service_->EcStripeIdle(stripes);
        EXPECT_TRUE(idle.has_value());
        return idle.value_or(std::vector<int64_t>{});
    }

    using Members = std::vector<std::pair<UUID, uint64_t>>;
    static Members MembersOf(
        std::initializer_list<std::pair<const FakeClient*, uint64_t>> list) {
        Members members;
        for (const auto& [client, bucket] : list) {
            members.emplace_back(client->id, bucket);
        }
        return members;
    }

    // Every stripe has its buckets in different fault domains, its parity
    // in yet another (3.1.3).
    static void ExpectDomainsApart(const EcBucketManager::Snapshot& snap) {
        for (const auto& stripe : snap.stripes) {
            std::set<std::string> seen;
            for (const auto& [owner, bucket] : stripe.members) {
                const std::string& domain = snap.domains.at(owner);
                EXPECT_FALSE(domain.empty());
                EXPECT_TRUE(seen.insert(domain).second)
                    << "stripe " << stripe.id.seq << " has two buckets on "
                    << domain;
            }
            EXPECT_EQ(seen.count(snap.domains.at(stripe.parity_client)), 0u)
                << "stripe " << stripe.id.seq;
        }
    }

    Settings settings_;
    std::unique_ptr<MasterService> service_;
    std::shared_ptr<EcBucketManager> bm_;
    std::mutex ping_mutex_;
    std::set<UUID> pinged_;
    std::atomic<bool> pinging_{false};
    std::thread pinger_;
    const SteadyClock::time_point steady_base_ = SteadyClock::now();
    std::atomic<int64_t> now_ms_{0};
    bool restart_at_first_call_{false};
};

// ---------------------------------------------------------------------------
// Section 13: without EC no bucket manager runs, and EcHeartbeat says so.
// ---------------------------------------------------------------------------

TEST_F(EcBucketManagerTest, EcOffAnswersDisabledWithoutABucketManager) {
    std::vector<MasterServiceConfig> configs;
    for (auto mode :
         {CrossHostReplicaMode::OFF, CrossHostReplicaMode::MEM1_SSD2,
          CrossHostReplicaMode::MEM2_SSD2}) {
        configs.push_back(Config({}, mode));
    }
    // mem1_ssd_ecN turned off (no offload): off as well.
    configs.push_back(Config({}));
    configs.back().enable_offload = false;
    for (const auto& config : configs) {
        MasterService service(config);
        EXPECT_FALSE(service.IsEcMode());
        EXPECT_EQ(service.EcBucketManagerForTesting(), nullptr);
        EcHeartbeatRequest request;
        request.client_id = generate_uuid();
        request.rpc_endpoint = "10.0.0.1:50052";
        request.events.push_back(SealedEvent(Bucket(1)));
        auto reply = service.EcHeartbeat(request);
        ASSERT_TRUE(reply.has_value());
        EXPECT_FALSE(reply->enabled);
        EXPECT_EQ(reply->ec_epoch, 0u);
        EXPECT_FALSE(reply->need_full);
        EXPECT_FALSE(reply->more_tasks);
        EXPECT_TRUE(reply->tasks.empty());
        EXPECT_TRUE(reply->degraded.empty());
        auto idle = service.EcStripeIdle({EcStripeId{1, 1}, EcStripeId{2, 2}});
        ASSERT_TRUE(idle.has_value());
        EXPECT_EQ(*idle, (std::vector<int64_t>{-1, -1}));
        // BatchGetReplicaListEc as in PR 2: no locations, stripes, peers.
        const auto ec =
            service.BatchGetReplicaListEc({"k"}, TenantId::Default());
        ASSERT_EQ(ec.locations.size(), 1u);
        EXPECT_TRUE(ec.locations[0].empty());
        EXPECT_TRUE(ec.stripes.empty());
        EXPECT_TRUE(ec.peers.empty());
        EXPECT_EQ(service.EcBucketManagerForTesting(), nullptr);
    }
}

// The first answer under EC: enabled, the epoch, a full report asked for, no
// task before it.
TEST_F(EcBucketManagerTest, FirstAnswerAsksForAFullReport) {
    Start();
    auto a = NewClient("10.0.0.1:50052");
    EcHeartbeatRequest probe = Request(a);
    auto reply = Call(a, probe);
    ASSERT_TRUE(reply.has_value());
    EXPECT_TRUE(reply->enabled);
    EXPECT_EQ(reply->ec_epoch, bm_->epoch());
    EXPECT_NE(reply->ec_epoch, 0u);
    EXPECT_TRUE(reply->need_full);
    EXPECT_TRUE(reply->tasks.empty());
    EXPECT_TRUE(reply->degraded.empty());
    // With the epoch, until the report is in: still asked for.
    bm_->Flush();
    EXPECT_TRUE(Beat(a).need_full);
    Report(a, {});
    EXPECT_FALSE(Beat(a).need_full);
    // A client id of 0, and pages that do not add up, are refused.
    EcHeartbeatRequest bad = Request(a);
    bad.client_id = UUID{0, 0};
    EXPECT_EQ(service_->EcHeartbeat(bad).error(), ErrorCode::INVALID_PARAMS);
    bad = Request(a);
    bad.full = true;
    bad.page = 2;
    bad.pages = 2;
    EXPECT_EQ(service_->EcHeartbeat(bad).error(), ErrorCode::INVALID_PARAMS);
}

// ---------------------------------------------------------------------------
// 3.2: stripe forming.
// ---------------------------------------------------------------------------

// Each fault domain gives its newest bucket (LIFO); P is in another one.
TEST_F(EcBucketManagerTest, FormsAStripeOfTheNewestBucketOfEachDomain) {
    Start({.n = 2});
    auto clients = NewClients(3);
    [[maybe_unused]] auto& a = clients[0];
    [[maybe_unused]] auto& b = clients[1];
    [[maybe_unused]] auto& c = clients[2];
    Probe(All(clients));
    ReportEmpty(All(clients));
    EXPECT_FALSE(Snap().resyncing);
    const auto a1 = Seal(a, 1);
    Advance(1s);
    const auto a2 = Seal(a, 2, 3 * kBody);
    Advance(1s);
    auto snap = Snap();
    EXPECT_TRUE(snap.stripes.empty());
    EXPECT_EQ(snap.pending["10.0.0.1"], MembersOf({{&a, 1}, {&a, 2}}));
    const auto b1 = Seal(b, 1);
    snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 1u);
    const auto& stripe = snap.stripes[0];
    EXPECT_EQ(stripe.state, "encoding");
    EXPECT_EQ(stripe.id.epoch, bm_->epoch());
    EXPECT_EQ(stripe.id.seq, 1u);
    // A waited longest, then B; A's newest.
    EXPECT_EQ(stripe.members, MembersOf({{&a, 2}, {&b, 1}}));
    EXPECT_EQ(stripe.parity_client, c.id);
    EXPECT_EQ(snap.pending["10.0.0.1"], MembersOf({{&a, 1}}));
    EXPECT_TRUE(snap.pending["10.0.0.2"].empty());
    EXPECT_EQ(snap.encode_issued, 1u);
    EXPECT_EQ(snap.unprotected_bytes, a1.body_len + a2.body_len + b1.body_len);
    EXPECT_EQ(snap.protected_bytes, 0u);

    // The task goes to P with its next heartbeat, to no one else.
    EXPECT_TRUE(TakeTasks(a).empty());
    EXPECT_TRUE(TakeTasks(b).empty());
    const auto tasks = TakeTasks(c);
    ASSERT_EQ(tasks.size(), 1u);
    const EcTask& task = tasks[0];
    EXPECT_EQ(task.type, kEcTaskEncode);
    EXPECT_EQ(task.stripe, stripe.id);
    EXPECT_GT(task.deadline_ms, 0);
    EXPECT_LE(task.deadline_ms, 60000);
    ASSERT_EQ(task.members.size(), 2u);
    EXPECT_EQ(task.members[0].client_id, a.id);
    EXPECT_EQ(task.members[0].endpoint, a.endpoint);
    EXPECT_EQ(task.members[0].bucket_id, 2u);
    EXPECT_EQ(task.members[0].body_len, 3 * kBody);
    EXPECT_EQ(task.members[0].seal_tag, SealTag(2));
    EXPECT_EQ(task.members[0].meta_len, kMetaLen);
    EXPECT_EQ(task.members[0].meta_off_in_parity, 0u);
    EXPECT_EQ(task.members[1].client_id, b.id);
    EXPECT_EQ(task.members[1].endpoint, b.endpoint);
    EXPECT_EQ(task.members[1].bucket_id, 1u);
    // Given once.
    EXPECT_TRUE(TakeTasks(c).empty());
    ExpectDomainsApart(Snap());
}

// Across domains, those that waited longest go first (3.2, R11).
TEST_F(EcBucketManagerTest, ChoosesTheDomainsThatWaitedLongest) {
    Start({.n = 2});
    auto clients = NewClients(5);
    [[maybe_unused]] auto& a = clients[0];
    [[maybe_unused]] auto& b = clients[1];
    [[maybe_unused]] auto& c = clients[2];
    [[maybe_unused]] auto& d = clients[3];
    [[maybe_unused]] auto& e = clients[4];
    Probe(All(clients));
    // Reported during the resync: they wait from their seal once it ends
    // (4.3), C the longest, then A, D and B.
    Report(a, {Bucket(1, kBody, 30000)});
    Report(b, {Bucket(1, kBody, 10000)});
    Report(c, {Bucket(1, kBody, 40000)});
    Report(d, {Bucket(1, kBody, 20000)});
    EXPECT_TRUE(Snap().stripes.empty());
    Report(e, {});
    auto snap = Snap();
    EXPECT_FALSE(snap.resyncing);
    ASSERT_EQ(snap.stripes.size(), 2u);
    EXPECT_EQ(snap.stripes[0].members, MembersOf({{&c, 1}, {&a, 1}}));
    // P: the fewest parity bytes, then the first domain known.
    EXPECT_EQ(snap.stripes[0].parity_client, b.id);
    EXPECT_EQ(snap.stripes[1].members, MembersOf({{&d, 1}, {&b, 1}}));
    EXPECT_EQ(snap.stripes[1].parity_client, a.id);
    ExpectDomainsApart(snap);
}

// k = min(N, alive fault domains - 1) (3.2).
TEST_F(EcBucketManagerTest, WidthIsNOrTheAliveDomainsLessOne) {
    {
        // Three domains: k = 2 whatever N.
        Start({.n = 6});
        auto clients = NewClients(3);
        Probe(All(clients));
        ReportEmpty(All(clients));
        EXPECT_EQ(Snap().alive_domains, 3u);
        Seal(clients[0], 1);
        EXPECT_TRUE(Snap().stripes.empty());
        Seal(clients[1], 1);
        auto snap = Snap();
        ASSERT_EQ(snap.stripes.size(), 1u);
        EXPECT_EQ(snap.stripes[0].members.size(), 2u);
        EXPECT_EQ(snap.stripes[0].parity_client, clients[2].id);
    }
    for (uint32_t n : {6u, 3u}) {
        // Eight domains: k = N.
        Start({.n = n});
        auto clients = NewClients(8);
        Probe(All(clients));
        ReportEmpty(All(clients));
        for (uint32_t i = 0; i + 1 < n; ++i) Seal(clients[i], 1);
        EXPECT_TRUE(Snap().stripes.empty()) << n;
        Seal(clients[n - 1], 1);
        auto snap = Snap();
        ASSERT_EQ(snap.stripes.size(), 1u) << n;
        EXPECT_EQ(snap.stripes[0].members.size(), n);
        // The first domain known of those not in it.
        EXPECT_EQ(snap.stripes[0].parity_client, clients[n].id);
        ExpectDomainsApart(snap);
    }
}

// A domain none of whose clients was heard from in 30 s is not alive: k
// goes down with it.
TEST_F(EcBucketManagerTest, ASilentDomainNarrowsTheStripes) {
    Start({.n = 6});
    auto clients = NewClients(4);
    [[maybe_unused]] auto& a = clients[0];
    [[maybe_unused]] auto& b = clients[1];
    [[maybe_unused]] auto& c = clients[2];
    [[maybe_unused]] auto& d = clients[3];
    Probe(All(clients));
    ReportEmpty(All(clients));
    // k = 3: two domains wait.
    Seal(a, 1);
    Seal(b, 1);
    EXPECT_TRUE(Snap().stripes.empty());
    EXPECT_EQ(Snap().alive_domains, 4u);
    // D falls silent (its disk still mounted: not forgotten).
    Pass({&a, &b, &c}, 31s);
    auto snap = Snap();
    EXPECT_EQ(snap.alive_domains, 3u);
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(snap.stripes[0].members, MembersOf({{&a, 1}, {&b, 1}}));
    EXPECT_EQ(snap.stripes[0].parity_client, c.id);
    // D speaks again: alive.
    Beat(d);
    bm_->Flush();
    EXPECT_EQ(Snap().alive_domains, 4u);
}

// A client that fell silent stops offering its buckets; back, its fresh
// ones wait again, from their seal.
TEST_F(EcBucketManagerTest, AClientBackAfterASilenceOffersItsBucketsAgain) {
    Start({.n = 2});
    auto clients = NewClients(3);
    auto& a = clients[0];
    auto& b = clients[1];
    auto& c = clients[2];
    Probe(All(clients));
    ReportEmpty(All(clients));
    Seal(a, 1);
    Pass({&b, &c}, 31s);
    auto snap = Snap();
    EXPECT_EQ(snap.alive_domains, 2u);
    EXPECT_TRUE(snap.pending["10.0.0.1"].empty());
    Beat(a);
    bm_->Flush();
    snap = Snap();
    EXPECT_EQ(snap.alive_domains, 3u);
    EXPECT_EQ(snap.pending["10.0.0.1"], MembersOf({{&a, 1}}));
    Seal(b, 1);
    snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(snap.stripes[0].members, MembersOf({{&a, 1}, {&b, 1}}));
    EXPECT_EQ(snap.stripes[0].parity_client, c.id);
}

// Fewer than k domains wait: a stripe of them all once the oldest waited
// longer than T, of ec_min_stripe_width at least (3.2, R12).
TEST_F(EcBucketManagerTest, NarrowerStripeAfterTheTimeout) {
    Start({.n = 6, .min_width = 2});
    auto clients = NewClients(8);
    Probe(All(clients));
    ReportEmpty(All(clients));
    Seal(clients[0], 1);
    Seal(clients[1], 1);
    Seal(clients[2], 1);
    Pass(All(clients), 59s);
    EXPECT_TRUE(Snap().stripes.empty());
    Pass(All(clients), 2s);
    auto snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(
        snap.stripes[0].members,
        MembersOf({{&clients[0], 1}, {&clients[1], 1}, {&clients[2], 1}}));
    EXPECT_EQ(snap.stripes[0].parity_client, clients[3].id);
}

TEST_F(EcBucketManagerTest, NoStripeNarrowerThanTheMinimumWidth) {
    {
        Start({.n = 6, .min_width = 3});
        auto clients = NewClients(8);
        Probe(All(clients));
        ReportEmpty(All(clients));
        Seal(clients[0], 1);
        Seal(clients[1], 1);
        Pass(All(clients), 61s);
        EXPECT_TRUE(Snap().stripes.empty());
        // A third domain: the oldest waited longer than T, three wait.
        Seal(clients[2], 1);
        auto snap = Snap();
        ASSERT_EQ(snap.stripes.size(), 1u);
        EXPECT_EQ(snap.stripes[0].members.size(), 3u);
    }
    {
        // ec_min_stripe_width 1: one bucket and its parity (a mirror).
        Start({.n = 6, .min_width = 1});
        auto clients = NewClients(8);
        Probe(All(clients));
        ReportEmpty(All(clients));
        Seal(clients[0], 1);
        Pass(All(clients), 59s);
        EXPECT_TRUE(Snap().stripes.empty());
        Pass(All(clients), 2s);
        auto snap = Snap();
        ASSERT_EQ(snap.stripes.size(), 1u);
        EXPECT_EQ(snap.stripes[0].members, MembersOf({{&clients[0], 1}}));
        EXPECT_EQ(snap.stripes[0].parity_client, clients[1].id);
    }
    {
        // Two domains alive: k = 1, below ec_min_stripe_width 2: no stripe,
        // not even after T (integration round 2: a master started anew
        // formed 1654 mirrors while two clients were up). A third domain:
        // k = 2, both buckets in one stripe at once.
        Start({.n = 6, .min_width = 2});
        auto clients = NewClients(2);
        Probe(All(clients));
        ReportEmpty(All(clients));
        Seal(clients[0], 1);
        Seal(clients[1], 1);
        Pass(All(clients), 61s);
        auto snap = Snap();
        EXPECT_TRUE(snap.stripes.empty());
        EXPECT_EQ(snap.encode_issued, 0u);
        auto third = NewClient("10.0.0.3:50052");
        Report(third, {});
        snap = Snap();
        ASSERT_EQ(snap.stripes.size(), 1u);
        EXPECT_EQ(snap.stripes[0].members,
                  MembersOf({{&clients[0], 1}, {&clients[1], 1}}));
        EXPECT_EQ(snap.stripes[0].parity_client, third.id);
    }
    {
        // ec_min_stripe_width 1, two domains: k = 1, a mirror at once.
        Start({.n = 6, .min_width = 1});
        auto clients = NewClients(2);
        Probe(All(clients));
        ReportEmpty(All(clients));
        Seal(clients[0], 1);
        auto snap = Snap();
        ASSERT_EQ(snap.stripes.size(), 1u);
        EXPECT_EQ(snap.stripes[0].members, MembersOf({{&clients[0], 1}}));
        EXPECT_EQ(snap.stripes[0].parity_client, clients[1].id);
    }
}

// A bucket that waited 5 minutes is left unprotected and counted (R11).
TEST_F(EcBucketManagerTest, BucketsWaitingFiveMinutesAreDropped) {
    Start({.n = 6});
    auto clients = NewClients(3);
    [[maybe_unused]] auto& a = clients[0];
    [[maybe_unused]] auto& b = clients[1];
    [[maybe_unused]] auto& c = clients[2];
    Probe(All(clients));
    ReportEmpty(All(clients));
    Seal(a, 1);
    Pass(All(clients), 299s);
    auto snap = Snap();
    EXPECT_EQ(snap.pending["10.0.0.1"], MembersOf({{&a, 1}}));
    EXPECT_EQ(snap.pending_dropped, 0u);
    Pass(All(clients), 2s);
    snap = Snap();
    EXPECT_TRUE(snap.pending["10.0.0.1"].empty());
    EXPECT_EQ(snap.pending_dropped, 1u);
    EXPECT_EQ(snap.unprotected_bytes, kBody);
    // B's new bucket finds no other domain waiting.
    Seal(b, 1);
    EXPECT_TRUE(Snap().stripes.empty());
}

// P: alive, in no member's domain, the fewest parity bytes; a client that
// did not report in full is no P (3.2).
TEST_F(EcBucketManagerTest, ParityGoesToTheDomainWithTheFewestParityBytes) {
    Start({.n = 2});
    // E is alive but has no disk mounted and never reports: no P. (Heard
    // from after the resync: one heard from during it holds it until its
    // report, 4.3.)
    auto e = NewClient("10.0.0.5:50052", /*mount=*/false);
    auto clients = NewClients(4);
    [[maybe_unused]] auto& a = clients[0];
    [[maybe_unused]] auto& b = clients[1];
    [[maybe_unused]] auto& c = clients[2];
    [[maybe_unused]] auto& d = clients[3];
    Probe({&a, &b, &c, &d});
    ReportEmpty(All(clients));
    Probe({&e});
    EXPECT_EQ(Snap().alive_domains, 5u);

    Seal(a, 1);
    Seal(b, 1);
    auto tasks = TakeTasks(c);
    ASSERT_EQ(tasks.size(), 1u);
    Complete(c, tasks[0], 100);
    // C has 1 MiB of parity now: D.
    Seal(a, 2);
    Seal(b, 2, 2 * kBody);
    tasks = TakeTasks(d);
    ASSERT_EQ(tasks.size(), 1u);
    Complete(d, tasks[0], 100);
    auto snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 2u);
    EXPECT_EQ(snap.stripes[1].xor_len, 2 * kBody);
    EXPECT_EQ(snap.parity_bytes, 3 * kBody);
    // C and D are members: A (the first known with none).
    Seal(c, 1);
    Seal(d, 1);
    snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 3u);
    EXPECT_EQ(snap.stripes[2].parity_client, a.id);
    // A and B are members again: C (1 MiB) before D (2 MiB).
    Seal(a, 3);
    Seal(b, 3);
    snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 4u);
    EXPECT_EQ(snap.stripes[3].parity_client, c.id);
    EXPECT_TRUE(TakeTasks(e).empty());
    ExpectDomainsApart(snap);
}

// A client sub-healthy at the master (its pings lost: client-state.md 3.1)
// is no P of a new stripe; pinging again, it is.
TEST_F(EcBucketManagerTest, ASubHealthyClientIsNoParity) {
    Start({.n = 2});
    auto clients = NewClients(4);
    auto& a = clients[0];
    auto& b = clients[1];
    auto& c = clients[2];
    auto& d = clients[3];
    Probe(All(clients));
    ReportEmpty(All(clients));
    // C would be P (no parity bytes, the first domain known of the others).
    PublishHeartbeats(*service_, {a.id, b.id, d.id}, {c.id});
    Seal(a, 1);
    Seal(b, 1);
    auto snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(snap.stripes[0].parity_client, d.id);
    PublishHeartbeats(*service_, {a.id, b.id, c.id, d.id}, {});
    Seal(a, 2);
    Seal(b, 2);
    snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 2u);
    EXPECT_EQ(snap.stripes[1].parity_client, c.id);
}

// ---------------------------------------------------------------------------
// 3.1.3: fault domains.
// ---------------------------------------------------------------------------

// host: the clients of one IP are one domain, one queue, one bucket a
// stripe, and no P of a stripe with one of their buckets.
TEST_F(EcBucketManagerTest, HostDomainHoldsTheClientsOfOneIp) {
    Start({.n = 6});
    auto x1 = NewClient("10.0.0.1:50052");
    auto x2 = NewClient("10.0.0.1:50053");
    auto y = NewClient("10.0.0.2:50052");
    auto z = NewClient("10.0.0.3:50052");
    Probe({&x1, &x2, &y, &z});
    ReportEmpty({&x1, &x2, &y, &z});
    auto snap = Snap();
    EXPECT_EQ(snap.domains[x1.id], "10.0.0.1");
    EXPECT_EQ(snap.domains[x2.id], "10.0.0.1");
    EXPECT_EQ(snap.domains[y.id], "10.0.0.2");
    EXPECT_EQ(snap.alive_domains, 3u);
    Seal(x1, 1);
    Advance(1s);
    Seal(x2, 1);
    snap = Snap();
    EXPECT_TRUE(snap.stripes.empty());
    EXPECT_EQ(snap.pending["10.0.0.1"], MembersOf({{&x1, 1}, {&x2, 1}}));
    Seal(y, 1);
    snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 1u);
    // The host's newest, wherever its client; P on the third host.
    EXPECT_EQ(snap.stripes[0].members, MembersOf({{&x2, 1}, {&y, 1}}));
    EXPECT_EQ(snap.stripes[0].parity_client, z.id);
    EXPECT_EQ(snap.pending["10.0.0.1"], MembersOf({{&x1, 1}}));
    ExpectDomainsApart(snap);
}

// process: each RPC address is a domain.
TEST_F(EcBucketManagerTest, ProcessDomainIsTheRpcAddress) {
    Start({.n = 6, .fault_domain = EcFaultDomain::PROCESS});
    auto x1 = NewClient("10.0.0.1:50052");
    auto x2 = NewClient("10.0.0.1:50053");
    auto y = NewClient("10.0.0.2:50052");
    auto z = NewClient("10.0.0.3:50052");
    Probe({&x1, &x2, &y, &z});
    ReportEmpty({&x1, &x2, &y, &z});
    auto snap = Snap();
    EXPECT_EQ(snap.domains[x1.id], "10.0.0.1:50052");
    EXPECT_EQ(snap.domains[x2.id], "10.0.0.1:50053");
    EXPECT_EQ(snap.alive_domains, 4u);
    Seal(x1, 1);
    Seal(x2, 1);
    EXPECT_TRUE(Snap().stripes.empty());
    Seal(y, 1);
    snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(snap.stripes[0].members,
              MembersOf({{&x1, 1}, {&x2, 1}, {&y, 1}}));
    EXPECT_EQ(snap.stripes[0].parity_client, z.id);
}

// host: a loopback address is no host; such a client takes no part, its
// buckets not taken, never a P. process: one like any other.
TEST_F(EcBucketManagerTest, LoopbackClientsAreLeftOutUnderHost) {
    {
        Start({.n = 2});
        auto clients = NewClients(3);
        auto l1 = NewClient("127.0.0.1:50052");
        auto l2 = NewClient("127.0.0.2:50052", /*mount=*/false);
        Probe({&clients[0], &clients[1], &clients[2], &l1, &l2});
        // Not asked for a report once known.
        EXPECT_FALSE(Beat(l1).need_full);
        EXPECT_FALSE(Beat(l2).need_full);
        Report(l1, {Bucket(1)});
        Beat(l2, {SealedEvent(Bucket(1))});
        // The resync does not wait for them.
        ReportEmpty(All(clients));
        auto snap = Snap();
        EXPECT_FALSE(snap.resyncing);
        EXPECT_EQ(snap.domains[l1.id], "");
        EXPECT_EQ(snap.domains[l2.id], "");
        EXPECT_EQ(snap.buckets[l1.id], 0u);
        EXPECT_EQ(snap.buckets[l2.id], 0u);
        EXPECT_EQ(snap.alive_domains, 3u);
        Seal(clients[0], 1);
        Seal(clients[1], 1);
        snap = Snap();
        ASSERT_EQ(snap.stripes.size(), 1u);
        EXPECT_EQ(snap.stripes[0].parity_client, clients[2].id);
        EXPECT_TRUE(TakeTasks(l1).empty());
        EXPECT_TRUE(TakeTasks(l2).empty());
        // At a host address it takes part: a full report first.
        l2.endpoint = "10.0.0.7:50052";
        Beat(l2);
        bm_->Flush();
        EXPECT_TRUE(Beat(l2).need_full);
        Report(l2, {Bucket(1)});
        snap = Snap();
        EXPECT_EQ(snap.domains[l2.id], "10.0.0.7");
        EXPECT_EQ(snap.buckets[l2.id], 1u);
    }
    {
        Start({.n = 2, .fault_domain = EcFaultDomain::PROCESS});
        auto l1 = NewClient("127.0.0.1:50052");
        auto l2 = NewClient("127.0.0.1:50053");
        auto l3 = NewClient("127.0.0.1:50054");
        Probe({&l1, &l2, &l3});
        ReportEmpty({&l1, &l2, &l3});
        EXPECT_EQ(Snap().alive_domains, 3u);
        Seal(l1, 1);
        Seal(l2, 1);
        auto snap = Snap();
        ASSERT_EQ(snap.stripes.size(), 1u);
        EXPECT_EQ(snap.stripes[0].members, MembersOf({{&l1, 1}, {&l2, 1}}));
        EXPECT_EQ(snap.stripes[0].parity_client, l3.id);
    }
}

// ---------------------------------------------------------------------------
// 3.3, 3.4, B2, B3: encode tasks.
// ---------------------------------------------------------------------------

TEST_F(EcBucketManagerTest, TasksBeyondOneReplyComeWithMoreTasks) {
    Start({.n = 2, .max_tasks_per_reply = 1});
    auto clients = NewClients(3);
    [[maybe_unused]] auto& a = clients[0];
    [[maybe_unused]] auto& b = clients[1];
    [[maybe_unused]] auto& c = clients[2];
    Probe(All(clients));
    ReportEmpty(All(clients));
    Seal(a, 1);
    Seal(b, 1);
    Seal(a, 2);
    Seal(b, 2);
    ASSERT_EQ(Snap().stripes.size(), 2u);
    auto first = Beat(c);
    ASSERT_EQ(first.tasks.size(), 1u);
    EXPECT_TRUE(first.more_tasks);
    auto second = Beat(c);
    ASSERT_EQ(second.tasks.size(), 1u);
    EXPECT_FALSE(second.more_tasks);
    EXPECT_NE(first.tasks[0].task_id, second.tasks[0].task_id);
    EXPECT_NE(first.tasks[0].stripe, second.tasks[0].stripe);
}

// EncodeDone: the stripe is live, its parity where P says (B3).
TEST_F(EcBucketManagerTest, EncodeDoneMakesTheStripeLive) {
    Start({.n = 2});
    auto clients = NewClients(3);
    [[maybe_unused]] auto& a = clients[0];
    [[maybe_unused]] auto& b = clients[1];
    [[maybe_unused]] auto& c = clients[2];
    Probe(All(clients));
    ReportEmpty(All(clients));
    Seal(a, 1);
    Seal(b, 1, 2 * kBody);
    const auto tasks = TakeTasks(c);
    ASSERT_EQ(tasks.size(), 1u);
    Advance(90s);
    Complete(c, tasks[0], 7);
    auto snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 1u);
    const auto& stripe = snap.stripes[0];
    EXPECT_EQ(stripe.state, "live");
    EXPECT_EQ(stripe.parity_bucket, 7u);
    EXPECT_EQ(stripe.xor_len, 2 * kBody);
    EXPECT_EQ(stripe.members, MembersOf({{&a, 1}, {&b, 1}}));
    // Read at the encode's end, as far as the stripe knows.
    EXPECT_EQ(stripe.last_access_min, static_cast<uint32_t>(WallNow() / 60000));
    EXPECT_EQ(snap.protected_bytes, 3 * kBody);
    EXPECT_EQ(snap.unprotected_bytes, 0u);
    EXPECT_EQ(snap.parity_bytes, 2 * kBody);
    EXPECT_EQ(snap.encode_done, 1u);
    EXPECT_EQ(snap.tasks, 0u);
    // The parity bucket is no data bucket.
    EXPECT_EQ(snap.buckets.at(c.id), 0u);
    const auto idle = Idle({stripe.id, EcStripeId{bm_->epoch(), 99}});
    ASSERT_EQ(idle.size(), 2u);
    EXPECT_GE(idle[0], 0);
    EXPECT_LT(idle[0], 60000);
    EXPECT_EQ(idle[1], kEcStripeInvalid);
}

// P left a member out (its read failed): the stripe is live without it, and
// it is unprotected, not waiting again (3.3).
TEST_F(EcBucketManagerTest, EncodeDoneWithoutSomeMembers) {
    Start({.n = 6});
    auto clients = NewClients(4);
    [[maybe_unused]] auto& a = clients[0];
    [[maybe_unused]] auto& b = clients[1];
    [[maybe_unused]] auto& c = clients[2];
    [[maybe_unused]] auto& d = clients[3];
    Probe(All(clients));
    ReportEmpty(All(clients));
    Seal(a, 1);
    Seal(b, 1);
    Seal(c, 1);
    const auto tasks = TakeTasks(d);
    ASSERT_EQ(tasks.size(), 1u);
    ASSERT_EQ(tasks[0].members.size(), 3u);
    Complete(d, tasks[0], 9, {1});
    auto snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(snap.stripes[0].state, "live");
    EXPECT_EQ(snap.stripes[0].members, MembersOf({{&a, 1}, {&c, 1}}));
    EXPECT_EQ(snap.protected_bytes, 2 * kBody);
    EXPECT_EQ(snap.unprotected_bytes, kBody);
    EXPECT_TRUE(snap.pending["10.0.0.2"].empty());
    // B's bucket can go without ending the stripe.
    Beat(b, {GoneEvent(1)});
    bm_->Flush();
    EXPECT_EQ(Snap().stripes.size(), 1u);
    // A result whose members are not the task's is refused: the parity goes.
    Seal(a, 2);
    Seal(b, 2);
    Seal(c, 2);
    auto next = TakeTasks(d);
    ASSERT_EQ(next.size(), 1u);
    EcTaskResult wrong = Encoded(next[0], 10);
    std::swap(wrong.parity.members[0], wrong.parity.members[1]);
    Beat(d, {}, {wrong});
    bm_->Flush();
    const auto after = Snap();
    EXPECT_EQ(after.stripes.size(), 1u);
    EXPECT_EQ(after.encode_failed, 1u);
    const auto deletes = TakeTasks(d);
    ASSERT_EQ(deletes.size(), 1u);
    EXPECT_EQ(deletes[0].type, kEcTaskDeleteParity);
    EXPECT_EQ(deletes[0].stripe, next[0].stripe);
}

// An error: the members are left unprotected (3.3).
TEST_F(EcBucketManagerTest, EncodeFailureLeavesTheMembersUnprotected) {
    Start({.n = 2});
    auto clients = NewClients(3);
    [[maybe_unused]] auto& a = clients[0];
    [[maybe_unused]] auto& b = clients[1];
    [[maybe_unused]] auto& c = clients[2];
    Probe(All(clients));
    ReportEmpty(All(clients));
    Seal(a, 1);
    Seal(b, 1);
    const auto tasks = TakeTasks(c);
    ASSERT_EQ(tasks.size(), 1u);
    EcTaskResult failed;
    failed.task_id = tasks[0].task_id;
    failed.error = static_cast<int32_t>(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
    Beat(c, {}, {failed});
    bm_->Flush();
    auto snap = Snap();
    EXPECT_TRUE(snap.stripes.empty());
    EXPECT_EQ(snap.encode_failed, 1u);
    EXPECT_EQ(snap.tasks, 0u);
    EXPECT_EQ(snap.unprotected_bytes, 2 * kBody);
    EXPECT_TRUE(snap.pending["10.0.0.1"].empty());
    EXPECT_TRUE(snap.pending["10.0.0.2"].empty());
    // No parity was seen: nothing to delete.
    EXPECT_TRUE(TakeTasks(c).empty());
}

// No result in 60 s: the task is cancelled, the members unprotected; a
// result after that is ignored, its parity deleted (3.3, B2).
TEST_F(EcBucketManagerTest, EncodeTimesOutAfterSixtySeconds) {
    Start({.n = 2});
    auto clients = NewClients(3);
    [[maybe_unused]] auto& a = clients[0];
    [[maybe_unused]] auto& b = clients[1];
    [[maybe_unused]] auto& c = clients[2];
    Probe(All(clients));
    ReportEmpty(All(clients));
    Seal(a, 1);
    Seal(b, 1);
    const auto tasks = TakeTasks(c);
    ASSERT_EQ(tasks.size(), 1u);
    Pass(All(clients), 59s);
    EXPECT_EQ(Snap().stripes.size(), 1u);
    Pass(All(clients), 2s);
    auto snap = Snap();
    EXPECT_TRUE(snap.stripes.empty());
    EXPECT_EQ(snap.encode_timed_out, 1u);
    EXPECT_EQ(snap.unprotected_bytes, 2 * kBody);
    Complete(c, tasks[0], 7);
    snap = Snap();
    EXPECT_TRUE(snap.stripes.empty());
    EXPECT_EQ(snap.late_results, 1u);
    EXPECT_EQ(snap.encode_done, 0u);
    const auto deletes = TakeTasks(c);
    ASSERT_EQ(deletes.size(), 1u);
    EXPECT_EQ(deletes[0].type, kEcTaskDeleteParity);
    EXPECT_EQ(deletes[0].stripe, tasks[0].stripe);
    EcTaskResult deleted;
    deleted.task_id = deletes[0].task_id;
    Beat(c, {GoneEvent(7)}, {deleted});
    bm_->Flush();
    EXPECT_EQ(Snap().tasks, 0u);

    // A task never taken is taken back.
    Seal(a, 2);
    Seal(b, 2);
    ASSERT_EQ(Snap().stripes.size(), 1u);
    Pass({&a, &b}, 61s);
    snap = Snap();
    EXPECT_TRUE(snap.stripes.empty());
    EXPECT_EQ(snap.encode_timed_out, 2u);
    EXPECT_TRUE(TakeTasks(c).empty());
}

// ---------------------------------------------------------------------------
// 6, B4: a stripe ends at its first bucket gone.
// ---------------------------------------------------------------------------

class EcLiveStripeTest : public EcBucketManagerTest {
   protected:
    void SetUp() override {
        EcBucketManagerTest::SetUp();
        Start({.n = 2});
        clients_ = NewClients(3);
        Probe(All(clients_));
        ReportEmpty(All(clients_));
        Seal(clients_[0], 1);
        Seal(clients_[1], 1);
        const auto tasks = TakeTasks(clients_[2]);
        ASSERT_EQ(tasks.size(), 1u);
        task_ = tasks[0];
        Complete(clients_[2], task_, 7);
        ASSERT_EQ(Snap().stripes.size(), 1u);
        ASSERT_EQ(Snap().stripes[0].state, "live");
    }

    std::vector<FakeClient> clients_;
    EcTask task_;
};

// A data bucket gone: the stripe ends (member_gone), P deletes the parity.
TEST_F(EcLiveStripeTest, MemberGoneEndsTheStripeAndDeletesTheParity) {
    [[maybe_unused]] auto& a = clients_[0];
    [[maybe_unused]] auto& b = clients_[1];
    [[maybe_unused]] auto& c = clients_[2];
    Beat(a, {GoneEvent(1)});
    bm_->Flush();
    auto snap = Snap();
    EXPECT_TRUE(snap.stripes.empty());
    EXPECT_EQ(snap.invalidated["member_gone"], 1u);
    EXPECT_EQ(snap.protected_bytes, 0u);
    EXPECT_EQ(snap.unprotected_bytes, kBody);
    EXPECT_EQ(snap.parity_bytes, 0u);
    // B's bucket is unprotected, not waiting again (no re-pairing in v1).
    EXPECT_TRUE(snap.pending["10.0.0.2"].empty());
    EXPECT_EQ(Idle({task_.stripe}), (std::vector<int64_t>{kEcStripeInvalid}));
    const auto deletes = TakeTasks(c);
    ASSERT_EQ(deletes.size(), 1u);
    EXPECT_EQ(deletes[0].type, kEcTaskDeleteParity);
    EXPECT_EQ(deletes[0].stripe, task_.stripe);
    EXPECT_EQ(Snap().delete_parity_issued, 1u);
    // Its result.
    EcTaskResult done;
    done.task_id = deletes[0].task_id;
    Beat(c, {GoneEvent(7)}, {done});
    bm_->Flush();
    snap = Snap();
    EXPECT_EQ(snap.tasks, 0u);
    EXPECT_EQ(snap.invalidated["parity_evicted"], 0u);
}

// The parity bucket gone (P evicted it): the stripe ends, nothing to delete.
TEST_F(EcLiveStripeTest, ParityGoneEndsTheStripeWithoutADelete) {
    auto& c = clients_[2];
    Beat(c, {GoneEvent(7)});
    bm_->Flush();
    auto snap = Snap();
    EXPECT_TRUE(snap.stripes.empty());
    EXPECT_EQ(snap.invalidated["parity_evicted"], 1u);
    EXPECT_EQ(snap.invalidated["member_gone"], 0u);
    EXPECT_EQ(snap.unprotected_bytes, 2 * kBody);
    EXPECT_TRUE(TakeTasks(c).empty());
}

// A bucket id written again (another seal tag): the old bucket is gone.
TEST_F(EcLiveStripeTest, ABucketSealedAgainEndsItsStripe) {
    auto& a = clients_[0];
    EcBucketInfo again = Bucket(1);
    again.seal_tag = 0xdead;
    Beat(a, {SealedEvent(again)});
    bm_->Flush();
    auto snap = Snap();
    EXPECT_TRUE(snap.stripes.empty());
    EXPECT_EQ(snap.invalidated["member_gone"], 1u);
}

// A client gone (silent, its disk unmounted): its stripes end, those it is
// P of too.
TEST_F(EcLiveStripeTest, AClientGoneEndsItsStripes) {
    [[maybe_unused]] auto& a = clients_[0];
    [[maybe_unused]] auto& b = clients_[1];
    [[maybe_unused]] auto& c = clients_[2];
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(c.id).has_value());
    Pass({&a, &b}, 31s);
    auto snap = Snap();
    EXPECT_TRUE(snap.stripes.empty());
    EXPECT_EQ(snap.invalidated["parity_gone"], 1u);
    ASSERT_TRUE(service_->UnmountLocalDiskSegment(a.id).has_value());
    Pass({&b}, 31s);
    snap = Snap();
    EXPECT_EQ(snap.buckets[a.id], 0u);
    EXPECT_EQ(snap.alive_domains, 1u);
}

// A client at another address may be in another fault domain: what it
// told goes, and it reports again.
TEST_F(EcLiveStripeTest, AClientAtAnotherAddressReportsAgain) {
    auto& a = clients_[0];
    a.endpoint = "10.0.0.9:50052";
    Beat(a);
    bm_->Flush();
    auto snap = Snap();
    EXPECT_TRUE(snap.stripes.empty());
    EXPECT_EQ(snap.invalidated["member_gone"], 1u);
    EXPECT_EQ(snap.domains[a.id], "10.0.0.9");
    EXPECT_EQ(snap.buckets[a.id], 0u);
    EXPECT_TRUE(Beat(a).need_full);
    Report(a, {Bucket(1)});
    EXPECT_FALSE(Beat(a).need_full);
    EXPECT_EQ(Snap().buckets[a.id], 1u);
}

// An EncodeDone whose parity is shorter than a member's body, or whose
// member has another body length, is refused: the stripe would not decode
// a value in that tail (15.4 D0).
TEST_F(EcBucketManagerTest, EncodeDoneWithAShortParityIsRefused) {
    Start({.n = 2});
    auto clients = NewClients(3);
    auto& a = clients[0];
    auto& b = clients[1];
    auto& c = clients[2];
    Probe(All(clients));
    ReportEmpty(All(clients));
    for (int variant = 0; variant < 2; ++variant) {
        const uint64_t bucket = 1 + variant;
        Seal(a, bucket);
        Seal(b, bucket, 2 * kBody);
        const auto tasks = TakeTasks(c);
        ASSERT_EQ(tasks.size(), 1u) << variant;
        const uint64_t parity = 10 + bucket;
        EcTaskResult result = Encoded(tasks[0], parity);
        ASSERT_EQ(result.parity.xor_len, 2 * kBody);
        if (variant == 0) {
            result.parity.xor_len = kBody;
        } else {
            result.parity.members[1].body_len = kBody;
        }
        Beat(c,
             {SealedEvent(
                 ParityBucket(parity, tasks[0].stripe, SealTag(parity)))},
             {result});
        bm_->Flush();
        auto snap = Snap();
        EXPECT_TRUE(snap.stripes.empty()) << variant;
        EXPECT_EQ(snap.encode_failed, static_cast<uint64_t>(variant + 1));
        EXPECT_EQ(snap.protected_bytes, 0u);
        const auto deletes = TakeTasks(c);
        ASSERT_EQ(deletes.size(), 1u) << variant;
        EXPECT_EQ(deletes[0].type, kEcTaskDeleteParity);
        EXPECT_EQ(deletes[0].stripe, tasks[0].stripe);
        EcTaskResult deleted;
        deleted.task_id = deletes[0].task_id;
        Beat(c, {GoneEvent(parity)}, {deleted});
    }
}

// The parity's bucket sealed and gone before P's EncodeDone (or with it):
// the encode does not complete, its members are left unprotected (3.3).
TEST_F(EcBucketManagerTest, ParityGoneBeforeEncodeDoneEndsTheEncode) {
    Start({.n = 2});
    auto clients = NewClients(3);
    auto& a = clients[0];
    auto& b = clients[1];
    auto& c = clients[2];
    Probe(All(clients));
    ReportEmpty(All(clients));
    uint64_t bucket = 1;
    // In separate calls, all in one, and with a failed result (the client
    // tells a parity gone before the master took its result so).
    for (int variant = 0; variant < 3; ++variant, ++bucket) {
        Seal(a, bucket);
        Seal(b, bucket);
        const auto tasks = TakeTasks(c);
        ASSERT_EQ(tasks.size(), 1u) << variant;
        const auto& task = tasks[0];
        const uint64_t parity = 100 + bucket;
        const std::vector<EcEvent> events{
            SealedEvent(ParityBucket(parity, task.stripe, SealTag(parity))),
            GoneEvent(parity)};
        EcTaskResult result = Encoded(task, parity);
        if (variant == 2) {
            result = EcTaskResult{};
            result.task_id = task.task_id;
            result.error = static_cast<int32_t>(ErrorCode::OBJECT_NOT_FOUND);
        }
        if (variant == 0) {
            Beat(c, events);
            bm_->Flush();
            Beat(c, {}, {result});
        } else {
            Beat(c, events, {result});
        }
        bm_->Flush();
        auto snap = Snap();
        EXPECT_TRUE(snap.stripes.empty()) << variant;
        EXPECT_EQ(snap.encode_failed, static_cast<uint64_t>(variant + 1));
        EXPECT_EQ(snap.encode_done, 0u);
        EXPECT_EQ(snap.protected_bytes, 0u);
        EXPECT_EQ(snap.parity_bytes, 0u);
        EXPECT_EQ(snap.unprotected_bytes, 2 * bucket * kBody);
        EXPECT_TRUE(snap.pending["10.0.0.1"].empty());
        EXPECT_TRUE(snap.pending["10.0.0.2"].empty());
        EXPECT_EQ(Idle({task.stripe}),
                  (std::vector<int64_t>{kEcStripeInvalid}));
        // Answer what C was given (a delete_parity of the late result).
        std::vector<EcTaskResult> done;
        for (const auto& given : TakeTasks(c)) {
            EXPECT_EQ(given.type, kEcTaskDeleteParity);
            EXPECT_EQ(given.stripe, task.stripe);
            EcTaskResult ok;
            ok.task_id = given.task_id;
            done.push_back(ok);
        }
        if (!done.empty()) Beat(c, {}, done);
    }
}

// An encode that fails after its parity's bucket was told: the parity is
// deleted.
TEST_F(EcBucketManagerTest, FailedEncodeDeletesTheParityItSaw) {
    Start({.n = 2});
    auto clients = NewClients(3);
    auto& a = clients[0];
    auto& b = clients[1];
    auto& c = clients[2];
    Probe(All(clients));
    ReportEmpty(All(clients));
    Seal(a, 1);
    Seal(b, 1);
    const auto tasks = TakeTasks(c);
    ASSERT_EQ(tasks.size(), 1u);
    EcTaskResult failed;
    failed.task_id = tasks[0].task_id;
    failed.error = static_cast<int32_t>(ErrorCode::INTERNAL_ERROR);
    Beat(c, {SealedEvent(ParityBucket(7, tasks[0].stripe, SealTag(7)))},
         {failed});
    bm_->Flush();
    const auto snap = Snap();
    EXPECT_TRUE(snap.stripes.empty());
    EXPECT_EQ(snap.encode_failed, 1u);
    const auto deletes = TakeTasks(c);
    ASSERT_EQ(deletes.size(), 1u);
    EXPECT_EQ(deletes[0].type, kEcTaskDeleteParity);
    EXPECT_EQ(deletes[0].stripe, tasks[0].stripe);
}

// A member gone while P encodes: no stripe, the parity deleted.
TEST_F(EcBucketManagerTest, MemberGoneWhileEncoding) {
    Start({.n = 2});
    auto clients = NewClients(3);
    [[maybe_unused]] auto& a = clients[0];
    [[maybe_unused]] auto& b = clients[1];
    [[maybe_unused]] auto& c = clients[2];
    Probe(All(clients));
    ReportEmpty(All(clients));
    Seal(a, 1);
    Seal(b, 1);
    const auto tasks = TakeTasks(c);
    ASSERT_EQ(tasks.size(), 1u);
    Beat(a, {GoneEvent(1)});
    Complete(c, tasks[0], 7);
    auto snap = Snap();
    EXPECT_TRUE(snap.stripes.empty());
    EXPECT_EQ(snap.invalidated["member_gone"], 1u);
    EXPECT_EQ(snap.unprotected_bytes, kBody);
    const auto deletes = TakeTasks(c);
    ASSERT_EQ(deletes.size(), 1u);
    EXPECT_EQ(deletes[0].type, kEcTaskDeleteParity);
    EXPECT_EQ(deletes[0].stripe, tasks[0].stripe);
}

// ---------------------------------------------------------------------------
// 3.1.1, B1: idempotence and the queue.
// ---------------------------------------------------------------------------

// A call sent again (its reply lost) changes nothing more.
TEST_F(EcBucketManagerTest, ResentCallsAreIdempotent) {
    Start({.n = 2});
    auto clients = NewClients(3);
    [[maybe_unused]] auto& a = clients[0];
    [[maybe_unused]] auto& b = clients[1];
    [[maybe_unused]] auto& c = clients[2];
    Probe(All(clients));
    ReportEmpty(All(clients));
    EcHeartbeatRequest sealed = Request(a);
    sealed.events.push_back(SealedEvent(Bucket(1)));
    ASSERT_TRUE(Call(a, sealed).has_value());
    ASSERT_TRUE(Call(a, sealed).has_value());
    bm_->Flush();
    auto snap = Snap();
    EXPECT_EQ(snap.buckets[a.id], 1u);
    EXPECT_EQ(snap.pending["10.0.0.1"], MembersOf({{&a, 1}}));
    EXPECT_EQ(snap.unprotected_bytes, kBody);
    // A bucket not known gone: done.
    Beat(a, {GoneEvent(99)});
    Seal(b, 1);
    const auto tasks = TakeTasks(c);
    ASSERT_EQ(tasks.size(), 1u);
    EcHeartbeatRequest done = Request(c);
    done.events.push_back(
        SealedEvent(ParityBucket(7, tasks[0].stripe, SealTag(7))));
    done.results.push_back(Encoded(tasks[0], 7));
    ASSERT_TRUE(Call(c, done).has_value());
    ASSERT_TRUE(Call(c, done).has_value());
    bm_->Flush();
    snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(snap.stripes[0].state, "live");
    EXPECT_EQ(snap.encode_done, 1u);
    EXPECT_EQ(snap.late_results, 1u);
    EXPECT_EQ(snap.parity_bytes, kBody);
    // No parity deleted for the stripe that lives.
    EXPECT_TRUE(TakeTasks(c).empty());
    EcHeartbeatRequest gone = Request(a);
    gone.events.push_back(GoneEvent(1));
    ASSERT_TRUE(Call(a, gone).has_value());
    ASSERT_TRUE(Call(a, gone).has_value());
    bm_->Flush();
    snap = Snap();
    EXPECT_TRUE(snap.stripes.empty());
    EXPECT_EQ(snap.invalidated["member_gone"], 1u);
    EXPECT_EQ(TakeTasks(c).size(), 1u);
}

// A full queue refuses a call whole, never takes it in part (B1).
TEST_F(EcBucketManagerTest, FullQueueRefusesTheWholeCall) {
    Start({.n = 2, .queue_capacity = 4});
    auto clients = NewClients(3);
    [[maybe_unused]] auto& a = clients[0];
    [[maybe_unused]] auto& b = clients[1];
    [[maybe_unused]] auto& c = clients[2];
    Probe(All(clients));
    ReportEmpty(All(clients));
    const int64_t rejected_before =
        EcMetrics::instance().heartbeat_rejected.value();
    auto resume = bm_->PauseForTesting();
    const auto events = [this](std::initializer_list<uint64_t> ids) {
        std::vector<EcEvent> list;
        for (uint64_t id : ids) list.push_back(SealedEvent(Bucket(id)));
        return list;
    };
    EcHeartbeatRequest three = Request(a);
    three.events = events({1, 2, 3});
    EXPECT_TRUE(Call(a, three).has_value());
    EcHeartbeatRequest two = Request(b);
    two.events = events({1, 2});
    auto refused = Call(b, two);
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(refused.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    // One with nothing to queue (tasks only) is taken.
    EXPECT_TRUE(Call(c, Request(c)).has_value());
    EcHeartbeatRequest one = Request(b);
    one.events = events({3});
    EXPECT_TRUE(Call(b, one).has_value());
    resume();
    bm_->Flush();
    auto snap = Snap();
    EXPECT_EQ(snap.buckets.at(a.id), 3u);
    EXPECT_EQ(snap.buckets.at(b.id), 1u);
    EXPECT_EQ(
        EcMetrics::instance().heartbeat_rejected.value() - rejected_before, 1);
    // One larger than the queue is taken into an empty one.
    EcHeartbeatRequest five = Request(c);
    five.events = events({1, 2, 3, 4, 5});
    EXPECT_TRUE(Call(c, five).has_value());
    bm_->Flush();
    EXPECT_EQ(Snap().buckets.at(c.id), 5u);
}

// ---------------------------------------------------------------------------
// 3.1.1, 3.1.2: full reports.
// ---------------------------------------------------------------------------

TEST_F(EcBucketManagerTest, FullReportInPages) {
    Start({.n = 2});
    auto clients = NewClients(3);
    [[maybe_unused]] auto& a = clients[0];
    [[maybe_unused]] auto& b = clients[1];
    [[maybe_unused]] auto& c = clients[2];
    Probe(All(clients));
    const auto page = [&](uint32_t index, uint32_t pages,
                          std::vector<uint64_t> ids) {
        EcHeartbeatRequest request = Request(a);
        request.full = true;
        request.page = index;
        request.pages = pages;
        for (uint64_t id : ids)
            request.events.push_back(SealedEvent(Bucket(id)));
        auto reply = Call(a, std::move(request));
        EXPECT_TRUE(reply.has_value());
        bm_->Flush();
        return reply.value_or(EcHeartbeatResponse{});
    };
    page(0, 3, {1, 2});
    EXPECT_EQ(Snap().full_reports, 0u);
    EXPECT_TRUE(Beat(a).need_full);
    page(1, 3, {3});
    page(1, 3, {3});  // sent again: the same
    page(2, 3, {4});
    auto snap = Snap();
    EXPECT_EQ(snap.full_reports, 1u);
    EXPECT_EQ(snap.buckets[a.id], 4u);
    EXPECT_EQ(snap.unprotected_bytes, 4 * kBody);
    EXPECT_FALSE(Beat(a).need_full);
    // The last page again: taken, nothing more.
    page(2, 3, {4});
    EXPECT_EQ(Snap().full_reports, 1u);
    EXPECT_FALSE(Beat(a).need_full);
    // A report is the whole truth: what it does not list is gone.
    Seal(a, 5);
    page(0, 2, {1});
    page(1, 2, {5});
    snap = Snap();
    EXPECT_EQ(snap.full_reports, 2u);
    EXPECT_EQ(snap.buckets[a.id], 2u);
    EXPECT_EQ(snap.unprotected_bytes, 2 * kBody);
    // A page out of order: the report is asked for again, from the start.
    page(0, 3, {1});
    page(2, 3, {5});
    EXPECT_TRUE(Beat(a).need_full);
    EXPECT_EQ(Snap().full_reports, 2u);
    page(0, 1, {1, 5});
    EXPECT_EQ(Snap().full_reports, 3u);
    EXPECT_FALSE(Beat(a).need_full);
    (void)b;
    (void)c;
}

// A client asked for a full report gets no task until it sent one.
TEST_F(EcBucketManagerTest, NoTaskWhileAFullReportIsOwed) {
    Start({.n = 2});
    auto clients = NewClients(3);
    auto& a = clients[0];
    auto& b = clients[1];
    auto& c = clients[2];
    Probe(All(clients));
    ReportEmpty(All(clients));
    // A page out of order: A is asked for a report again.
    EcHeartbeatRequest stray = Request(a);
    stray.full = true;
    stray.page = 1;
    stray.pages = 2;
    ASSERT_TRUE(Call(a, stray).has_value());
    bm_->Flush();
    Seal(b, 1);
    Seal(c, 1);
    auto snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 1u);
    ASSERT_EQ(snap.stripes[0].parity_client, a.id);
    auto reply = Beat(a);
    EXPECT_TRUE(reply.need_full);
    EXPECT_TRUE(reply.tasks.empty());
    Report(a, {});
    reply = Beat(a);
    EXPECT_FALSE(reply.need_full);
    ASSERT_EQ(reply.tasks.size(), 1u);
    EXPECT_EQ(reply.tasks[0].type, kEcTaskEncode);
}

// A reply's epoch is not the client's: a full report first, its events
// left (4.3).
TEST_F(EcBucketManagerTest, NewEpochAsksForAFullReport) {
    Start({.n = 2});
    auto clients = NewClients(3);
    [[maybe_unused]] auto& a = clients[0];
    [[maybe_unused]] auto& b = clients[1];
    [[maybe_unused]] auto& c = clients[2];
    Probe(All(clients));
    ReportEmpty(All(clients));
    Seal(a, 1);
    Seal(b, 1);
    const auto tasks = TakeTasks(c);
    ASSERT_EQ(tasks.size(), 1u);
    Complete(c, tasks[0], 7);
    const uint64_t first = bm_->epoch();
    // A new leader's bucket manager.
    RestartBucketManager();
    EXPECT_NE(bm_->epoch(), first);
    EcHeartbeatRequest stale = Request(a);
    stale.events.push_back(SealedEvent(Bucket(2)));
    stale.results.push_back(Encoded(tasks[0], 7));
    auto reply = Call(a, stale);
    ASSERT_TRUE(reply.has_value());
    EXPECT_TRUE(reply->enabled);
    EXPECT_TRUE(reply->need_full);
    EXPECT_EQ(reply->ec_epoch, bm_->epoch());
    EXPECT_TRUE(reply->tasks.empty());
    bm_->Flush();
    auto snap = Snap();
    EXPECT_EQ(snap.buckets[a.id], 0u);
    EXPECT_TRUE(snap.stripes.empty());
    EXPECT_TRUE(snap.resyncing);
    EXPECT_EQ(snap.late_results, 0u);
    // The old stripe is reported by its P and kept (4.3).
    Report(a, {Bucket(1), Bucket(2)});
    Report(b, {Bucket(1)});
    EcParityHeader header = Encoded(tasks[0], 7).parity;
    Report(c, {ParityBucket(7, tasks[0].stripe, SealTag(7), WallNow())},
           {header});
    snap = Snap();
    EXPECT_FALSE(snap.resyncing);
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(snap.stripes[0].id, tasks[0].stripe);
    EXPECT_EQ(snap.stripes[0].state, "live");
    EXPECT_EQ(snap.adopted, 1u);
}

// ---------------------------------------------------------------------------
// 4.3: resync after a start.
// ---------------------------------------------------------------------------

class EcResyncTest : public EcBucketManagerTest {
   protected:
    // A stripe of an earlier epoch: A's bucket 1 and B's bucket 2, its
    // parity in P's bucket 5.
    EcParityHeader OldHeader(const FakeClient& a, const FakeClient& b) const {
        EcParityHeader header;
        header.id = old_;
        for (const auto& [client, bucket] :
             {std::pair<const FakeClient*, uint64_t>{&a, 1}, {&b, 2}}) {
            EcMember member;
            member.client_id = client->id;
            member.endpoint = client->endpoint;
            member.bucket_id = bucket;
            member.body_len = kBody;
            member.seal_tag = SealTag(bucket);
            member.meta_off_in_parity = 4096 * bucket;
            member.meta_len = kMetaLen;
            header.members.push_back(member);
        }
        header.parity_bucket_id = 5;
        header.parity_offset = 16384;
        header.parity_seal_tag = SealTag(5);
        header.xor_len = kBody;
        return header;
    }

    EcBucketInfo OldParity(int64_t last_access_ms) const {
        return ParityBucket(5, old_, SealTag(5), last_access_ms);
    }

    const EcStripeId old_{0x1234, 7};
};

// Every member's owner reported its bucket with its seal tag: adopted. Read
// now as far as it knows (R17, 6): not as the parity's last access says,
// its write time unless it was kept for its members' reads before
// (integration round 2: the first wave after a failover took 724 parities
// of members read a minute or two before).
TEST_F(EcResyncTest, ReportedStripeIsAdoptedOnceItsMembersCheck) {
    Start({.n = 6});
    auto clients = NewClients(3);
    [[maybe_unused]] auto& a = clients[0];
    [[maybe_unused]] auto& b = clients[1];
    [[maybe_unused]] auto& p = clients[2];
    Probe(All(clients));
    const int64_t last_access = WallNow() - 5 * 60000 - 1000;
    Report(p, {OldParity(last_access)}, {OldHeader(a, b)});
    auto snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(snap.stripes[0].state, "adopting");
    EXPECT_EQ(snap.stripes[0].last_access_min,
              static_cast<uint32_t>(WallNow() / 60000));
    // EcStripeIdle answers for it meanwhile: P keeps its parity.
    auto idle = Idle({old_});
    ASSERT_EQ(idle.size(), 1u);
    EXPECT_EQ(idle[0], 0);
    Report(a, {Bucket(1)});
    EXPECT_EQ(Snap().stripes[0].state, "adopting");
    // Not live yet: a read of A's bucket is no read of a protected one.
    const uint32_t reported_min = Snap().stripes[0].last_access_min;
    bm_->TouchBucket(a.id, 1, reported_min + 3);
    EXPECT_EQ(Snap().stripes[0].last_access_min, reported_min);
    Report(b, {Bucket(2), Bucket(3)});
    snap = Snap();
    EXPECT_FALSE(snap.resyncing);
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(snap.stripes[0].state, "live");
    EXPECT_EQ(snap.stripes[0].id, old_);
    EXPECT_EQ(snap.stripes[0].parity_client, p.id);
    EXPECT_EQ(snap.stripes[0].parity_bucket, 5u);
    EXPECT_EQ(snap.stripes[0].members, MembersOf({{&a, 1}, {&b, 2}}));
    EXPECT_EQ(snap.adopted, 1u);
    EXPECT_EQ(snap.protected_bytes, 2 * kBody);
    EXPECT_EQ(snap.unprotected_bytes, kBody);  // B's bucket 3
    EXPECT_EQ(snap.pending["10.0.0.2"], MembersOf({{&b, 3}}));
    EXPECT_TRUE(TakeTasks(p).empty());
    // The resync over: idle 0 still.
    EXPECT_EQ(Idle({old_}), (std::vector<int64_t>{0}));
    // Live: it is.
    bm_->TouchBucket(a.id, 1, reported_min + 3);
    EXPECT_EQ(Snap().stripes[0].last_access_min, reported_min + 3);
    // Members first, then P: adopted at once.
    Start({.n = 6});
    auto again = NewClients(3);
    Probe(All(again));
    Report(again[0], {Bucket(1)});
    Report(again[1], {Bucket(2)});
    Report(again[2], {OldParity(0)}, {OldHeader(again[0], again[1])});
    snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(snap.stripes[0].state, "live");
    // No last access reported: now.
    EXPECT_EQ(snap.stripes[0].last_access_min,
              static_cast<uint32_t>(WallNow() / 60000));
}

// A member's owner reported, its bucket not there or of another seal tag:
// the stripe is not taken, its parity deleted (4.3).
TEST_F(EcResyncTest, ReportedStripeWithABucketGoneIsRejected) {
    for (bool missing : {true, false}) {
        Start({.n = 6});
        auto clients = NewClients(3);
        [[maybe_unused]] auto& a = clients[0];
        [[maybe_unused]] auto& b = clients[1];
        [[maybe_unused]] auto& p = clients[2];
        Probe(All(clients));
        if (missing) {
            Report(a, {Bucket(9)});
        } else {
            EcBucketInfo other = Bucket(1);
            other.seal_tag = 0x99;
            Report(a, {other});
        }
        Report(b, {Bucket(2)});
        Report(p, {OldParity(WallNow())}, {OldHeader(a, b)});
        auto snap = Snap();
        EXPECT_EQ(snap.rejected, 1u) << missing;
        EXPECT_EQ(snap.adopted, 0u);
        // The fresh buckets, unprotected, go into a stripe of this epoch.
        ASSERT_EQ(snap.stripes.size(), 1u);
        EXPECT_EQ(snap.stripes[0].id.epoch, bm_->epoch());
        EXPECT_EQ(snap.stripes[0].members[1], std::make_pair(b.id, 2ul));
        size_t deletes = 0;
        for (const auto& task : TakeTasks(p)) {
            if (task.type != kEcTaskDeleteParity) continue;
            ++deletes;
            EXPECT_EQ(task.stripe, old_);
        }
        EXPECT_EQ(deletes, 1u);
    }
}

// A bucket in another stripe already, or two in one fault domain: not taken.
TEST_F(EcResyncTest, ReportedStripeAgainstTheRulesIsRejected) {
    Start({.n = 6});
    auto a = NewClient("10.0.0.1:50052");
    auto a2 = NewClient("10.0.0.1:50053");  // A's host
    auto b = NewClient("10.0.0.2:50052");
    auto p = NewClient("10.0.0.3:50052");
    auto q = NewClient("10.0.0.4:50052");
    Probe({&a, &a2, &b, &p, &q});
    Report(a, {Bucket(1), Bucket(3)});
    Report(a2, {Bucket(2)});
    Report(b, {Bucket(2), Bucket(4)});
    Report(p, {OldParity(WallNow())}, {OldHeader(a, b)});
    ASSERT_EQ(Snap().stripes.size(), 1u);
    ASSERT_EQ(Snap().stripes[0].state, "live");
    // Q's: A's 3 and A2's 2 (one host twice); A's 1 (taken) and B's 4.
    const EcStripeId one_host{0x1234, 8};
    const EcStripeId taken{0x1234, 9};
    const auto header =
        [](const EcStripeId& id,
           std::vector<std::pair<const FakeClient*, uint64_t>> members,
           uint64_t parity_bucket) {
            EcParityHeader result;
            result.id = id;
            for (const auto& [client, bucket] : members) {
                EcMember member;
                member.client_id = client->id;
                member.endpoint = client->endpoint;
                member.bucket_id = bucket;
                member.body_len = kBody;
                member.seal_tag = SealTag(bucket);
                member.meta_len = kMetaLen;
                result.members.push_back(member);
            }
            result.parity_bucket_id = parity_bucket;
            result.parity_offset = 8192;
            result.parity_seal_tag = SealTag(parity_bucket);
            result.xor_len = kBody;
            return result;
        };
    Report(q,
           {ParityBucket(5, one_host, SealTag(5), WallNow()),
            ParityBucket(6, taken, SealTag(6), WallNow())},
           {header(one_host, {{&a, 3}, {&a2, 2}}, 5),
            header(taken, {{&a, 1}, {&b, 4}}, 6)});
    auto snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(snap.stripes[0].id, old_);
    EXPECT_EQ(snap.rejected, 2u);
    std::set<uint64_t> deleted;
    for (const auto& task : TakeTasks(q)) {
        EXPECT_EQ(task.type, kEcTaskDeleteParity);
        deleted.insert(task.stripe.seq);
    }
    EXPECT_EQ(deleted, (std::set<uint64_t>{8, 9}));
}

// A reported stripe whose member's bucket has another body length than its
// header says, or whose parity is shorter than a member's body, is not
// taken (15.4 D0): its parity is deleted.
TEST_F(EcResyncTest, ReportedStripeOfOtherLengthsIsRejected) {
    for (int variant = 0; variant < 2; ++variant) {
        Start({.n = 6});
        auto clients = NewClients(3);
        auto& a = clients[0];
        auto& b = clients[1];
        auto& p = clients[2];
        Probe(All(clients));
        EcParityHeader header = OldHeader(a, b);
        if (variant == 0) {
            Report(a, {Bucket(1, 2 * kBody)});
        } else {
            Report(a, {Bucket(1)});
            header.xor_len = kBody / 2;
        }
        Report(b, {Bucket(2)});
        Report(p, {OldParity(WallNow())}, {header});
        auto snap = Snap();
        EXPECT_EQ(snap.rejected, 1u) << variant;
        EXPECT_EQ(snap.adopted, 0u);
        for (const auto& stripe : snap.stripes) {
            EXPECT_NE(stripe.id, old_) << variant;
        }
        size_t deletes = 0;
        for (const auto& task : TakeTasks(p)) {
            if (task.type != kEcTaskDeleteParity) continue;
            EXPECT_EQ(task.stripe, old_);
            ++deletes;
        }
        EXPECT_EQ(deletes, 1u) << variant;
    }
}

// An owner that has not reported is waited for until the end of the
// resync; then, its disk mounted, its member is taken on trust and checked
// when it reports (4.3, 15.8); one gone (silent, no disk) ends the wait.
TEST_F(EcResyncTest, ReportedStripeWaitsForItsOwnersUntilTheResyncEnds) {
    Start({.n = 6});
    auto clients = NewClients(3);
    [[maybe_unused]] auto& a = clients[0];
    [[maybe_unused]] auto& b = clients[1];
    [[maybe_unused]] auto& p = clients[2];
    Probe(All(clients));
    Report(p, {OldParity(WallNow())}, {OldHeader(a, b)});
    Report(a, {Bucket(1)});
    EXPECT_EQ(Snap().stripes.at(0).state, "adopting");
    Pass({&a, &p}, 61s);
    auto snap = Snap();
    EXPECT_FALSE(snap.resyncing);
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(snap.stripes[0].state, "live");
    EXPECT_EQ(snap.trusted, (std::map<UUID, size_t>{{b.id, 1}}));
    Report(b, {Bucket(2)});
    snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(snap.stripes[0].state, "live");
    EXPECT_TRUE(snap.trusted.empty());

    Start({.n = 6});
    auto x = NewClient("10.0.0.1:50052");
    auto gone = NewClient("10.0.0.2:50052", /*mount=*/false);
    auto y = NewClient("10.0.0.3:50052");
    Probe({&x, &y});
    Report(x, {Bucket(1)});
    Report(y, {OldParity(WallNow())}, {OldHeader(x, gone)});
    EXPECT_EQ(Snap().stripes.size(), 1u);
    // Never heard from, its disk not mounted: waited for the resync's time
    // (a master started anew mounts no disk before its client does), then
    // gone.
    bm_->TickForTesting();
    EXPECT_EQ(Snap().stripes.size(), 1u);
    Pass({&x, &y}, 61s);
    snap = Snap();
    EXPECT_TRUE(snap.stripes.empty());
    EXPECT_EQ(snap.rejected, 1u);
    const auto deletes = TakeTasks(y);
    ASSERT_EQ(deletes.size(), 1u);
    EXPECT_EQ(deletes[0].stripe, old_);
}

// A master started anew (no Simple HA; integration round 1): no disk is
// mounted until each client mounts its own again. An owner named by another
// client's parity header before it was heard from, its disk not mounted yet,
// is not forgotten at the next tick: it mounts and reports, and the stripe
// is adopted.
TEST_F(EcResyncTest, OwnerNotHeardFromYetIsWaitedFor) {
    Start({.n = 6});
    auto x = NewClient("10.0.0.1:50052");
    auto late = NewClient("10.0.0.2:50052", /*mount=*/false);
    auto y = NewClient("10.0.0.3:50052");
    Probe({&x, &y});
    Report(x, {Bucket(1)});
    Report(y, {OldParity(WallNow())}, {OldHeader(x, late)});
    Pass({&x, &y}, 3s);
    auto snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(snap.stripes[0].state, "adopting");
    ASSERT_TRUE(service_->MountLocalDiskSegment(late.id, true).has_value());
    Report(late, {Bucket(2)});
    snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(snap.stripes[0].state, "live");
    EXPECT_EQ(snap.rejected, 0u);
}

// 4.3, 15.8: a member whose owner has not reported by the end of the
// resync, its disk mounted (down since before the start), is taken as the
// parity's header says: the stripe goes live, 20 s in (its owner not heard
// from, the others reported). Its owner's report checks it:
// that bucket, the stripe's (its bytes protected once); another bucket under
// that id, or none, ends the stripe and deletes its parity. A stripe
// reported after the resync is taken so at once.
TEST_F(EcResyncTest, AnOwnerNotReportedIsTrustedAfterTheResync) {
    enum class Then { kSame, kOtherSealTag, kMissing };
    for (Then then : {Then::kSame, Then::kOtherSealTag, Then::kMissing}) {
        const int round = static_cast<int>(then);
        Start({.n = 6});
        auto clients = NewClients(3);
        auto& a = clients[0];
        auto& b = clients[1];  // down: no heartbeat, its disk mounted
        auto& p = clients[2];
        Probe({&a, &p});
        Report(a, {Bucket(1)});
        Report(p, {OldParity(WallNow())}, {OldHeader(a, b)});
        auto snap = Snap();
        EXPECT_TRUE(snap.resyncing) << round;
        ASSERT_EQ(snap.stripes.size(), 1u) << round;
        EXPECT_EQ(snap.stripes[0].state, "adopting") << round;
        EXPECT_FALSE(bm_->IsProtected(b.id, 2)) << round;
        // The resync's end (20 s, B not heard from): B's member on trust,
        // the stripe live.
        Pass({&a, &p}, 19s);
        EXPECT_TRUE(Snap().resyncing) << round;
        Pass({&a, &p}, 2s);
        snap = Snap();
        EXPECT_FALSE(snap.resyncing) << round;
        ASSERT_EQ(snap.stripes.size(), 1u) << round;
        EXPECT_EQ(snap.stripes[0].state, "live") << round;
        EXPECT_EQ(snap.stripes[0].members, MembersOf({{&a, 1}, {&b, 2}}));
        EXPECT_EQ(snap.trusted_members, 1u) << round;
        EXPECT_EQ(snap.trusted, (std::map<UUID, size_t>{{b.id, 1}})) << round;
        EXPECT_EQ(snap.protected_bytes, 2 * kBody) << round;
        EXPECT_EQ(snap.unprotected_bytes, 0u) << round;
        EXPECT_TRUE(bm_->IsProtected(b.id, 2)) << round;
        EXPECT_TRUE(bm_->OwnsStripes(b.id)) << round;
        // Its address from the header: a fault domain of its own.
        EXPECT_EQ(snap.domains[b.id], "10.0.0.2") << round;
        TakeTasks(p);
        // B is back and reports in full.
        std::vector<EcBucketInfo> buckets{Bucket(3)};
        if (then == Then::kSame) buckets.push_back(Bucket(2));
        if (then == Then::kOtherSealTag) {
            EcBucketInfo other = Bucket(2);
            other.seal_tag = 0x99;
            buckets.push_back(other);
        }
        Report(b, buckets);
        snap = Snap();
        EXPECT_TRUE(snap.trusted.empty()) << round;
        size_t deletes = 0;
        for (const auto& task : TakeTasks(p)) {
            deletes += task.type == kEcTaskDeleteParity && task.stripe == old_;
        }
        if (then == Then::kSame) {
            ASSERT_EQ(snap.stripes.size(), 1u);
            EXPECT_EQ(snap.stripes[0].state, "live");
            EXPECT_EQ(snap.protected_bytes, 2 * kBody);
            EXPECT_EQ(snap.unprotected_bytes, kBody);  // B's bucket 3
            EXPECT_EQ(snap.buckets[b.id], 2u);
            // Its bucket 2 is the stripe's: it waits for none.
            EXPECT_EQ(snap.pending["10.0.0.2"], MembersOf({{&b, 3}}));
            EXPECT_EQ(deletes, 0u);
            EXPECT_TRUE(bm_->IsProtected(b.id, 2));
            // Gone later: the stripe ends as any.
            Beat(b, {GoneEvent(2)});
            bm_->Flush();
            EXPECT_TRUE(Snap().stripes.empty());
            continue;
        }
        EXPECT_TRUE(snap.stripes.empty()) << round;
        EXPECT_EQ(snap.invalidated["member_gone"], 1u) << round;
        EXPECT_EQ(deletes, 1u) << round;
        EXPECT_EQ(snap.protected_bytes, 0u) << round;
        // A's bucket 1, B's 3, and B's other bucket 2.
        EXPECT_EQ(snap.unprotected_bytes,
                  (then == Then::kOtherSealTag ? 3 : 2) * kBody)
            << round;
        EXPECT_FALSE(bm_->IsProtected(b.id, 2)) << round;
        EXPECT_FALSE(bm_->OwnsStripes(b.id)) << round;
    }

    // Reported after the resync: taken at once. A's bucket is too old to
    // wait for a stripe, so it is free for the one P reports.
    Start({.n = 6});
    auto clients = NewClients(3);
    auto& a = clients[0];
    auto& b = clients[1];
    auto& p = clients[2];
    Probe({&a, &p});
    Report(a, {Bucket(1, kBody, 10 * 60000)});
    Report(p, {});
    Pass({&a, &p}, 61s);
    ASSERT_FALSE(Snap().resyncing);
    Report(p, {OldParity(WallNow())}, {OldHeader(a, b)});
    auto snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(snap.stripes[0].state, "live");
    EXPECT_EQ(snap.trusted, (std::map<UUID, size_t>{{b.id, 1}}));
    // Its expiry (the master's): degraded, the stripe queued for B's
    // bucket, as the header says.
    bm_->DegradeClient(b.id);
    snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_TRUE(snap.stripes[0].degraded);
    EXPECT_EQ(snap.stripes[0].degraded_member, 1u);
    // Gone (its TTL): the stripe ends with it.
    bm_->DepartClient(b.id);
    bm_->Flush();
    snap = Snap();
    EXPECT_TRUE(snap.stripes.empty());
    EXPECT_TRUE(snap.trusted.empty());
}

// The two rules for an owner not heard from compose (4.3, 15.8): at the
// end of the resync one whose disk is mounted is trusted; one whose disk
// is not is waited for the resync's time from when it was first named,
// then forgotten (its stripe not taken).
TEST_F(EcResyncTest, TrustAtTheEndAndTheWaitForUnheardOwnersCompose) {
    Start({.n = 6});
    auto a = NewClient("10.0.0.1:50052");
    auto b = NewClient("10.0.0.2:50052");                   // mounted, silent
    auto c = NewClient("10.0.0.3:50052", /*mount=*/false);  // neither
    auto p = NewClient("10.0.0.4:50052");
    auto q = NewClient("10.0.0.5:50052");
    Probe({&a, &p, &q});
    Report(a, {Bucket(1), Bucket(3)});
    // S1 {A 1, B 2} (P's), told at once; S2 {A 3, C 4} (Q's), at 40 s:
    // C is first named then.
    Report(p, {OldParity(WallNow())}, {OldHeader(a, b)});
    Pass({&a, &p, &q}, 40s);
    const EcStripeId s2{0x1234, 8};
    EcParityHeader header;
    header.id = s2;
    for (const auto& [client, bucket] :
         {std::pair<const FakeClient*, uint64_t>{&a, 3}, {&c, 4}}) {
        EcMember member;
        member.client_id = client->id;
        member.endpoint = client->endpoint;
        member.bucket_id = bucket;
        member.body_len = kBody;
        member.seal_tag = SealTag(bucket);
        member.meta_off_in_parity = 4096 * bucket;
        member.meta_len = kMetaLen;
        header.members.push_back(member);
    }
    header.parity_bucket_id = 6;
    header.parity_offset = 16384;
    header.parity_seal_tag = SealTag(6);
    header.xor_len = kBody;
    Report(q, {ParityBucket(6, s2, SealTag(6), WallNow())}, {header});
    // The resync ends with Q's report (heard from since its start, Q held
    // it; B, mounted, is not heard from): B trusted, S1 live; C (not
    // mounted, named just now) waited for.
    EXPECT_FALSE(Snap().resyncing);
    Pass({&a, &p, &q}, 21s);
    auto snap = Snap();
    EXPECT_FALSE(snap.resyncing);
    ASSERT_EQ(snap.stripes.size(), 2u);
    EXPECT_EQ(snap.stripes[0].id, old_);
    EXPECT_EQ(snap.stripes[0].state, "live");
    EXPECT_EQ(snap.stripes[1].id, s2);
    EXPECT_EQ(snap.stripes[1].state, "adopting");
    EXPECT_EQ(snap.trusted, (std::map<UUID, size_t>{{b.id, 1}}));
    EXPECT_EQ(snap.rejected, 0u);
    // 60 s after C was named: forgotten, S2 not taken (its parity deleted);
    // S1 stays.
    Pass({&a, &p, &q}, 40s);
    snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(snap.stripes[0].id, old_);
    EXPECT_EQ(snap.stripes[0].state, "live");
    EXPECT_EQ(snap.rejected, 1u);
    size_t deletes = 0;
    for (const auto& task : TakeTasks(q)) {
        deletes += task.type == kEcTaskDeleteParity && task.stripe == s2;
    }
    EXPECT_EQ(deletes, 1u);
    // B is still trusted (mounted: never forgotten for silence).
    EXPECT_EQ(snap.trusted, (std::map<UUID, size_t>{{b.id, 1}}));
}

// A parity of no stripe known (this epoch's ended, or an earlier one's with
// no header) is deleted.
TEST_F(EcResyncTest, ParityOfNoKnownStripeIsDeleted) {
    Start({.n = 6});
    auto clients = NewClients(3);
    auto& p = clients[2];
    Probe(All(clients));
    const EcStripeId ended{bm_->epoch(), 99};
    const EcStripeId headless{0x4321, 1};
    Report(p, {ParityBucket(5, ended, SealTag(5)),
               ParityBucket(6, headless, SealTag(6))});
    const auto deletes = TakeTasks(p);
    std::set<std::pair<uint64_t, uint64_t>> stripes;
    for (const auto& task : deletes) {
        EXPECT_EQ(task.type, kEcTaskDeleteParity);
        stripes.insert({task.stripe.epoch, task.stripe.seq});
    }
    EXPECT_EQ(stripes,
              (std::set<std::pair<uint64_t, uint64_t>>{
                  {ended.epoch, ended.seq}, {headless.epoch, headless.seq}}));
}

// No stripe is formed until the resync ends (4.3): every client with a
// disk mounted at its start reported, or, 20 s in, every client heard from;
// then the fresh unprotected buckets wait.
TEST_F(EcResyncTest, NoStripeIsFormedDuringTheResync) {
    Start({.n = 2});
    auto clients = NewClients(4);
    [[maybe_unused]] auto& a = clients[0];
    [[maybe_unused]] auto& b = clients[1];
    [[maybe_unused]] auto& c = clients[2];
    [[maybe_unused]] auto& d = clients[3];
    Probe({&a, &b, &c});
    Report(a, {Bucket(1)});
    Report(b, {Bucket(1)});
    Report(c, {});
    Advance(1s);
    Seal(a, 2);
    auto snap = Snap();
    EXPECT_TRUE(snap.resyncing);
    EXPECT_TRUE(snap.stripes.empty());
    EXPECT_TRUE(snap.pending["10.0.0.1"].empty());
    // D (its disk mounted) is not heard from: the resync ends 20 s in.
    Pass({&a, &b, &c}, 18s);
    EXPECT_TRUE(Snap().resyncing);
    Pass({&a, &b, &c}, 2s);
    snap = Snap();
    EXPECT_FALSE(snap.resyncing);
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(snap.stripes[0].members, MembersOf({{&a, 2}, {&b, 1}}));
    EXPECT_EQ(snap.stripes[0].parity_client, c.id);
    EXPECT_EQ(snap.pending["10.0.0.1"], MembersOf({{&a, 1}}));
    (void)d;
}

// A bucket sealed more than 5 minutes before the end of the resync does
// not wait.
TEST_F(EcResyncTest, StaleBucketsDoNotWait) {
    Start({.n = 2});
    auto clients = NewClients(3);
    [[maybe_unused]] auto& a = clients[0];
    [[maybe_unused]] auto& b = clients[1];
    [[maybe_unused]] auto& c = clients[2];
    Probe(All(clients));
    Report(a, {Bucket(1, kBody, 6 * 60000)});
    Report(b, {Bucket(1, kBody, 4 * 60000)});
    Report(c, {});
    auto snap = Snap();
    EXPECT_FALSE(snap.resyncing);
    EXPECT_TRUE(snap.pending["10.0.0.1"].empty());
    EXPECT_EQ(snap.pending["10.0.0.2"], MembersOf({{&b, 1}}));
    EXPECT_TRUE(snap.stripes.empty());
    EXPECT_EQ(snap.unprotected_bytes, 2 * kBody);
}

// 4.3: the disks mounted at the start (a Simple HA leader's, restored) end
// the resync once each of them reported, and each client heard from since
// (one mounted after the start, here): not at a tick, nor 20 s in.
TEST_F(EcResyncTest, TheDisksMountedAtTheStartEndTheResyncOnceReported) {
    Start({.n = 2});
    auto clients = NewClients(3);
    auto& a = clients[0];
    auto& b = clients[1];
    auto& c = clients[2];
    Report(a, {Bucket(1)});
    Report(b, {Bucket(1)});
    auto late = NewClient("10.0.0.4:50052");
    Probe({&late});
    Report(c, {});
    EXPECT_TRUE(Snap().resyncing);
    Report(late, {});
    const auto snap = Snap();
    EXPECT_FALSE(snap.resyncing);
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(snap.stripes[0].members, MembersOf({{&a, 1}, {&b, 1}}));
    // The first domain known of those with no parity bytes.
    EXPECT_EQ(snap.stripes[0].parity_client, late.id);
}

// 4.3: a master started anew (no Simple HA) has no disk mounted at its
// start, its clients come up one by one. The resync does not end at their
// first reports (integration round 2: it ended at the first tick, and the
// two clients up formed 1654 stripes of width 1) but 20 s in, every client
// heard from reported: the stripes as wide as the domains up allow.
TEST_F(EcResyncTest, AStartWithoutSimpleHaEndsTheResyncTwentySecondsIn) {
    Start({.n = 3});
    RestartBucketManager();  // before the disks are mounted
    auto clients = NewClients(4);
    std::vector<FakeClient*> up;
    for (auto& client : clients) {
        Report(client, {Bucket(1)});
        up.push_back(&client);
        const auto snap = Snap();
        EXPECT_TRUE(snap.resyncing) << up.size();
        EXPECT_TRUE(snap.stripes.empty()) << up.size();
        Pass(up, 4s);
    }
    Pass(up, 3s);  // 19 s
    EXPECT_TRUE(Snap().resyncing);
    Pass(up, 2s);
    const auto snap = Snap();
    EXPECT_FALSE(snap.resyncing);
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(
        snap.stripes[0].members,
        MembersOf({{&clients[0], 1}, {&clients[1], 1}, {&clients[2], 1}}));
    EXPECT_EQ(snap.stripes[0].parity_client, clients[3].id);
}

// 4.3: a client heard from since the start holds the resync until the last
// page of its full report is in, 20 s in and after; 60 s in, the resync
// ends whatever is left.
TEST_F(EcResyncTest, AClientMidReportHoldsTheResync) {
    for (bool finishes : {true, false}) {
        Start({.n = 2});
        RestartBucketManager();  // no disk mounted at the start
        auto clients = NewClients(3);
        auto& a = clients[0];
        auto& b = clients[1];
        auto& c = clients[2];
        Report(a, {Bucket(1)});
        Report(b, {Bucket(1)});
        // C's report, the first of its two pages.
        Probe({&c});
        EcHeartbeatRequest page = Request(c);
        page.full = true;
        page.pages = 2;
        page.events = {SealedEvent(Bucket(1))};
        ASSERT_TRUE(Call(c, page).has_value());
        bm_->Flush();
        Pass(All(clients), 21s);
        EXPECT_TRUE(Snap().resyncing) << finishes;
        if (!finishes) {
            Pass(All(clients), 39s);
            EXPECT_FALSE(Snap().resyncing);
            continue;
        }
        page.page = 1;
        page.events = {SealedEvent(Bucket(2))};
        ASSERT_TRUE(Call(c, page).has_value());
        bm_->Flush();
        const auto snap = Snap();
        EXPECT_FALSE(snap.resyncing);
        ASSERT_EQ(snap.stripes.size(), 1u);
        EXPECT_EQ(snap.stripes[0].members, MembersOf({{&a, 1}, {&b, 1}}));
        EXPECT_EQ(snap.stripes[0].parity_client, c.id);
    }
}

// ---------------------------------------------------------------------------
// R16: RemoveAll resets the bucket manager.
// ---------------------------------------------------------------------------

TEST_F(EcLiveStripeTest, RemoveAllResetsTheBucketManager) {
    const uint64_t epoch = bm_->epoch();
    EXPECT_GE(service_->RemoveAll(/*force=*/true), 0);
    bm_->Flush();
    auto snap = Snap();
    EXPECT_TRUE(snap.stripes.empty());
    EXPECT_TRUE(snap.resyncing);
    EXPECT_EQ(snap.protected_bytes, 0u);
    EXPECT_EQ(snap.unprotected_bytes, 0u);
    EXPECT_EQ(snap.tasks, 0u);
    for (const auto& client : clients_) EXPECT_EQ(snap.buckets[client.id], 0u);
    EXPECT_EQ(bm_->epoch(), epoch);
    EXPECT_EQ(Idle({task_.stripe}), (std::vector<int64_t>{kEcStripeInvalid}));
    for (auto& client : clients_) {
        const auto reply = Beat(client);
        EXPECT_TRUE(reply.need_full);
        EXPECT_TRUE(reply.tasks.empty());
    }
    ReportEmpty(All(clients_));
    snap = Snap();
    EXPECT_FALSE(snap.resyncing);
    EXPECT_FALSE(Beat(clients_[0]).need_full);
    // Stripes form again, with new ids.
    Seal(clients_[0], 3);
    Seal(clients_[1], 3);
    snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(snap.stripes[0].id.epoch, epoch);
    EXPECT_GT(snap.stripes[0].id.seq, task_.stripe.seq);
}

// ---------------------------------------------------------------------------
// R17: the reads of a stripe's members, and EcStripeIdle.
// ---------------------------------------------------------------------------

class EcStripeIdleTest : public EcBucketManagerTest {
   protected:
    struct Host {
        FakeClient client;
        std::string segment;
    };

    // A client with a memory segment (for puts) and a mounted disk, kept
    // alive at the master by pings (PR 5's tests, short TTLs).
    Host NewHost(const std::string& ip, size_t base) {
        Host host;
        host.client = NewClient(ip + ":50052");
        PingAlways(host.client.id);
        Segment segment;
        segment.id = generate_uuid();
        segment.name = "segment-" + ip;
        segment.base = base;
        segment.size = 16 * 1024 * 1024;
        segment.te_endpoint = ip + ":17000";
        segment.host_id = ip;
        EXPECT_TRUE(
            service_->MountSegment(segment, host.client.id).has_value());
        host.segment = segment.name;
        return host;
    }

    // `host` registers a LOCAL_DISK replica of `key` in its bucket `bucket`
    // at `offset`, reachable at `endpoint` (its RPC address if empty).
    void RegisterOnDisk(const Host& host, const std::string& key,
                        int64_t bucket, int64_t offset,
                        const std::string& endpoint = "") {
        StorageObjectMetadata metadata;
        metadata.bucket_id = bucket;
        metadata.offset = offset;
        metadata.key_size = static_cast<int64_t>(key.size());
        metadata.data_size = 4096;
        metadata.transport_endpoint =
            endpoint.empty() ? host.client.endpoint : endpoint;
        OffloadTaskItem task{
            .tenant_id = TenantId::Default().value(), .key = key, .size = 4096};
        ASSERT_TRUE(
            service_->NotifyOffloadSuccess(host.client.id, {task}, {metadata})
                .has_value());
    }

    // `key` (4096 bytes) put in `host`'s memory, then offloaded to its bucket
    // `bucket` at `offset`.
    void PutOnDisk(const Host& host, const std::string& key, int64_t bucket,
                   int64_t offset = 4096, const std::string& endpoint = "") {
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {host.segment};
        ASSERT_TRUE(service_
                        ->PutStart(host.client.id, key, TenantId::Default(),
                                   4096, config)
                        .has_value());
        ASSERT_TRUE(service_
                        ->PutEnd(host.client.id, key, TenantId::Default(),
                                 ReplicaType::MEMORY)
                        .has_value());
        RegisterOnDisk(host, key, bucket, offset, endpoint);
    }

    // The index of the LOCAL_DISK replica of `key`'s reply (a key put by
    // PutOnDisk has a memory and a LOCAL_DISK replica).
    static size_t DiskIndex(const GetReplicaListResponse& reply) {
        for (size_t i = 0; i < reply.replicas.size(); ++i) {
            if (reply.replicas[i].is_local_disk_replica()) return i;
        }
        ADD_FAILURE() << "no LOCAL_DISK replica";
        return 0;
    }
};

// A read of a key (BatchGetReplicaList or BatchGetReplicaListEc, any of its
// replicas) is a read of its disk replica's stripe, as #67 records reads.
TEST_F(EcStripeIdleTest, StripeIdleFollowsTheReads) {
    Start({.n = 2});
    auto a = NewHost("10.0.0.1", 0x100000000);
    auto b = NewHost("10.0.0.2", 0x200000000);
    auto c = NewHost("10.0.0.3", 0x300000000);
    PutOnDisk(a, "ka", 1);
    PutOnDisk(b, "kb", 1);
    PutOnDisk(a, "kfree", 2);
    Probe({&a.client, &b.client, &c.client});
    ReportEmpty({&a.client, &b.client, &c.client});
    Seal(a.client, 1);
    Seal(b.client, 1);
    const auto tasks = TakeTasks(c.client);
    ASSERT_EQ(tasks.size(), 1u);
    Complete(c.client, tasks[0], 7);
    const EcStripeId stripe = tasks[0].stripe;
    const auto idle_ms = [&] { return Idle({stripe}).at(0); };
    // From the end of the last read's minute: 0 within it.
    EXPECT_EQ(idle_ms(), 0);

    Advance(10min);
    EXPECT_GE(idle_ms(), 9 * 60000);
    EXPECT_LT(idle_ms(), 10 * 60000);
    // A read of another bucket's key: no change.
    ASSERT_TRUE(service_->BatchGetReplicaList({"kfree"}, TenantId::Default())
                    .at(0)
                    .has_value());
    EXPECT_GE(idle_ms(), 9 * 60000);
    // "ka" has its memory replica and its disk replica: the read counts.
    const auto replicas =
        service_->BatchGetReplicaList({"ka"}, TenantId::Default());
    ASSERT_TRUE(replicas.at(0).has_value());
    ASSERT_EQ(replicas.at(0)->replicas.size(), 2u);
    EXPECT_EQ(idle_ms(), 0);
    const uint32_t read_min = static_cast<uint32_t>(WallNow() / 60000);
    EXPECT_EQ(Snap().stripes.at(0).last_access_min, read_min);

    Advance(5min);
    EXPECT_GE(idle_ms(), 4 * 60000);
    const auto ec =
        service_->BatchGetReplicaListEc({"kb"}, TenantId::Default());
    ASSERT_TRUE(ec.replicas.at(0).has_value());
    EXPECT_EQ(idle_ms(), 0);
    // Only a later minute is kept.
    bm_->TouchBucket(a.client.id, 1, read_min);
    EXPECT_EQ(Snap().stripes.at(0).last_access_min, read_min + 5);
    // The stripe ends: invalid.
    Beat(a.client, {GoneEvent(1)});
    bm_->Flush();
    EXPECT_EQ(idle_ms(), kEcStripeInvalid);
    EXPECT_TRUE(service_->BatchGetReplicaList({"kb"}, TenantId::Default())
                    .at(0)
                    .has_value());
}

// ---------------------------------------------------------------------------
// 15.4 D0: the stripes BatchGetReplicaListEc gives with the locations.
// ---------------------------------------------------------------------------

class EcStripeViewTest : public EcStripeIdleTest {
   protected:
    // Five hosts, N = 3 (k = 3): A, B and C's buckets 1 sealed in that order
    // (1, 2 and 3 MiB) form a stripe whose parity D writes into its bucket 7
    // (Encoded: XOR body at 8192). Keys of 4096 bytes: "ka" (A 1 at 4096),
    // "ka2" (A 1, its body's last 4096 bytes), "kb" (B 1), "kc" (C 1),
    // "kfree" (A 9, in no stripe).
    void SetUpStripe(Settings settings = {.n = 3}) {
        hosts_.clear();
        Start(settings);
        hosts_.push_back(NewHost("10.0.0.1", 0x100000000));
        hosts_.push_back(NewHost("10.0.0.2", 0x200000000));
        hosts_.push_back(NewHost("10.0.0.3", 0x300000000));
        hosts_.push_back(NewHost("10.0.0.4", 0x400000000));
        hosts_.push_back(NewHost("10.0.0.5", 0x500000000));
        PutOnDisk(hosts_[0], "ka", 1);
        PutOnDisk(hosts_[0], "ka2", 1, (1 << 20) - 4096);
        PutOnDisk(hosts_[1], "kb", 1);
        PutOnDisk(hosts_[2], "kc", 1);
        PutOnDisk(hosts_[0], "kfree", 9);
        std::vector<FakeClient*> clients;
        for (auto& host : hosts_) clients.push_back(&host.client);
        Probe(clients);
        ReportEmpty(clients);
        for (size_t i = 0; i < 3; ++i) {
            Advance(1s);
            Seal(hosts_[i].client, 1, (i + 1) * kBody);
        }
        const auto tasks = TakeTasks(hosts_[3].client);
        ASSERT_EQ(tasks.size(), 1u);
        stripe_ = tasks[0].stripe;
        Complete(hosts_[3].client, tasks[0], 7);
        ASSERT_EQ(Snap().stripes.size(), 1u);
        ASSERT_EQ(Snap().stripes[0].state, "live");
    }

    BatchGetReplicaListEcResponse Query(const std::vector<std::string>& keys) {
        return service_->BatchGetReplicaListEc(keys, TenantId::Default());
    }

    // The stripe index of the LOCAL_DISK replica of the key at `i`.
    static uint32_t StripeOfKey(const BatchGetReplicaListEcResponse& reply,
                                size_t i) {
        EXPECT_TRUE(reply.replicas.at(i).has_value());
        if (!reply.replicas.at(i).has_value()) return kNoEcStripe;
        const size_t disk = DiskIndex(*reply.replicas[i]);
        EXPECT_EQ(reply.locations.at(i).size(),
                  reply.replicas[i]->replicas.size());
        return reply.locations.at(i).at(disk).stripe_idx;
    }

    // What a reader checks (15.4 D0): its own member is the one at its
    // replica's owner and bucket; the others and the parity are what it
    // reads. Returns that member's index.
    static size_t OwnMember(const BatchGetReplicaListEcResponse& reply,
                            size_t i) {
        const auto& replicas = reply.replicas.at(i)->replicas;
        const size_t disk = DiskIndex(*reply.replicas[i]);
        const auto& location = reply.locations.at(i).at(disk);
        const auto& stripe = reply.stripes.at(location.stripe_idx);
        const auto& owner =
            replicas[disk].get_local_disk_descriptor().transport_endpoint;
        size_t found = stripe.members.size();
        for (size_t j = 0; j + 1 < stripe.members.size(); ++j) {
            if (reply.peers.at(stripe.members[j].peer_idx) == owner &&
                stripe.members[j].bucket_id == location.bucket_id) {
                EXPECT_EQ(found, stripe.members.size()) << "found twice";
                found = j;
            }
        }
        EXPECT_LT(found, stripe.members.size() - 1) << "not found";
        return found;
    }

    std::vector<Host> hosts_;
    EcStripeId stripe_;
};

// The k data members in their order, then the parity; offsets, lengths,
// seal tags and peers as D0 says; each stripe and peer once.
TEST_F(EcStripeViewTest, StripeViewOfTheLocations) {
    SetUpStripe();
    const auto& [a, b, c, d, e] =
        std::tie(hosts_[0], hosts_[1], hosts_[2], hosts_[3], hosts_[4]);
    const auto reply = Query({"ka", "kb", "ka2", "kfree", "missing", "kc"});
    ASSERT_EQ(reply.stripes.size(), 1u);
    const auto& members = reply.stripes[0].members;
    ASSERT_EQ(members.size(), 4u);
    EXPECT_EQ(reply.peers,
              (std::vector<std::string>{a.client.endpoint, b.client.endpoint,
                                        c.client.endpoint, d.client.endpoint}));
    for (size_t j = 0; j < 3; ++j) {
        EXPECT_EQ(reply.peers.at(members[j].peer_idx),
                  hosts_[j].client.endpoint)
            << j;
        EXPECT_EQ(members[j].bucket_id, 1u) << j;
        EXPECT_EQ(members[j].offset, 0u) << j;
        EXPECT_EQ(members[j].body_len, (j + 1) * kBody) << j;
        EXPECT_EQ(members[j].seal_tag, SealTag(1)) << j;
    }
    const auto& parity = members.back();
    EXPECT_EQ(reply.peers.at(parity.peer_idx), d.client.endpoint);
    EXPECT_EQ(parity.bucket_id, 7u);
    EXPECT_EQ(parity.offset, 8192u);
    EXPECT_EQ(parity.body_len, 3 * kBody);
    EXPECT_EQ(parity.seal_tag, SealTag(7));

    ASSERT_EQ(reply.locations.size(), 6u);
    for (size_t i : {0u, 1u, 2u, 5u}) {
        EXPECT_EQ(StripeOfKey(reply, i), 0u) << i;
    }
    EXPECT_EQ(OwnMember(reply, 0), 0u);  // ka: A's
    EXPECT_EQ(OwnMember(reply, 1), 1u);  // kb: B's
    EXPECT_EQ(OwnMember(reply, 2), 0u);  // ka2: A's
    EXPECT_EQ(OwnMember(reply, 5), 2u);  // kc: C's
    // The value's place in its bucket; the memory replica has none.
    const size_t disk = DiskIndex(*reply.replicas[2]);
    EXPECT_EQ(reply.locations[2][disk].bucket_id, 1u);
    EXPECT_EQ(reply.locations[2][disk].offset, (uint64_t{1} << 20) - 4096);
    EXPECT_EQ(reply.locations[2][1 - disk].bucket_id, 0u);
    EXPECT_EQ(reply.locations[2][1 - disk].stripe_idx, kNoEcStripe);
    // A bucket in no stripe: its location, unprotected.
    EXPECT_EQ(StripeOfKey(reply, 3), kNoEcStripe);
    EXPECT_EQ(reply.locations[3][DiskIndex(*reply.replicas[3])].bucket_id, 9u);
    EXPECT_FALSE(reply.replicas[4].has_value());
    EXPECT_TRUE(reply.locations[4].empty());
    (void)e;
}

// Two stripes in one call: each once, the peers once; a stripe that ended
// is not given.
TEST_F(EcStripeViewTest, StripesAndPeersOnceACall) {
    SetUpStripe();
    const auto& [a, b, c, d, e] =
        std::tie(hosts_[0], hosts_[1], hosts_[2], hosts_[3], hosts_[4]);
    PutOnDisk(a, "ka3", 3);
    PutOnDisk(b, "kb3", 3);
    Advance(1s);
    Seal(a.client, 3);
    Seal(b.client, 3);
    Seal(c.client, 3);
    // D has 3 MiB of parity: E.
    const auto tasks = TakeTasks(e.client);
    ASSERT_EQ(tasks.size(), 1u);
    Complete(e.client, tasks[0], 4);
    auto reply = Query({"ka", "ka3", "kb3", "kb", "kc"});
    ASSERT_EQ(reply.stripes.size(), 2u);
    // Indexes in the order the keys were looked up (by metadata shard).
    const uint32_t first = StripeOfKey(reply, 0);
    const uint32_t second = StripeOfKey(reply, 1);
    ASSERT_LT(first, 2u);
    ASSERT_LT(second, 2u);
    EXPECT_NE(first, second);
    EXPECT_EQ(StripeOfKey(reply, 2), second);
    EXPECT_EQ(StripeOfKey(reply, 3), first);
    EXPECT_EQ(StripeOfKey(reply, 4), first);
    EXPECT_EQ(reply.stripes[first].members.back().bucket_id, 7u);
    EXPECT_EQ(reply.stripes[second].members.back().bucket_id, 4u);
    EXPECT_EQ(reply.peers.at(reply.stripes[first].members.back().peer_idx),
              d.client.endpoint);
    EXPECT_EQ(reply.peers.at(reply.stripes[second].members.back().peer_idx),
              e.client.endpoint);
    EXPECT_EQ(reply.peers.size(), 5u);
    EXPECT_EQ(
        std::set<std::string>(reply.peers.begin(), reply.peers.end()).size(),
        5u);
    EXPECT_EQ(OwnMember(reply, 1), 0u);
    EXPECT_EQ(OwnMember(reply, 2), 1u);
    // A's bucket 1 gone: its stripe ends, the other one stays.
    Beat(a.client, {GoneEvent(1)});
    bm_->Flush();
    reply = Query({"kb", "kb3"});
    ASSERT_EQ(reply.stripes.size(), 1u);
    EXPECT_EQ(StripeOfKey(reply, 0), kNoEcStripe);
    EXPECT_EQ(StripeOfKey(reply, 1), 0u);
    EXPECT_EQ(reply.peers.at(reply.stripes[0].members.back().peer_idx),
              e.client.endpoint);
    (void)d;
}

// While the bucket manager resyncs no stripe is given, not even one it took
// already (4.3: EC state unknown).
TEST_F(EcStripeViewTest, NoStripeWhileResyncing) {
    Start({.n = 6});
    auto a = NewHost("10.0.0.1", 0x100000000);
    auto b = NewHost("10.0.0.2", 0x200000000);
    auto p = NewHost("10.0.0.3", 0x300000000);
    // Q's disk is mounted: the resync waits for its report.
    auto q = NewClient("10.0.0.4:50052");
    PutOnDisk(a, "ka", 1);
    PutOnDisk(b, "kb", 2);
    Probe({&a.client, &b.client, &p.client});
    Report(a.client, {Bucket(1)});
    Report(b.client, {Bucket(2)});
    EcParityHeader header;
    header.id = EcStripeId{0x1234, 7};
    for (const auto& [host, bucket] :
         {std::pair<const Host*, uint64_t>{&a, 1}, {&b, 2}}) {
        EcMember member;
        member.client_id = host->client.id;
        member.endpoint = host->client.endpoint;
        member.bucket_id = bucket;
        member.body_len = kBody;
        member.seal_tag = SealTag(bucket);
        member.meta_off_in_parity = 4096 * bucket;
        member.meta_len = kMetaLen;
        header.members.push_back(member);
    }
    header.parity_bucket_id = 5;
    header.parity_offset = 16384;
    header.parity_seal_tag = SealTag(5);
    header.xor_len = kBody;
    Report(p.client, {ParityBucket(5, header.id, SealTag(5), WallNow())},
           {header});
    auto snap = Snap();
    ASSERT_EQ(snap.stripes.size(), 1u);
    EXPECT_EQ(snap.stripes[0].state, "live");
    EXPECT_TRUE(snap.resyncing);
    EXPECT_TRUE(bm_->Resyncing());
    auto reply = Query({"ka", "kb"});
    EXPECT_TRUE(reply.stripes.empty());
    EXPECT_TRUE(reply.peers.empty());
    EXPECT_EQ(StripeOfKey(reply, 0), kNoEcStripe);
    EXPECT_EQ(StripeOfKey(reply, 1), kNoEcStripe);
    Report(q, {});
    EXPECT_FALSE(bm_->Resyncing());
    reply = Query({"ka", "kb"});
    ASSERT_EQ(reply.stripes.size(), 1u);
    EXPECT_EQ(StripeOfKey(reply, 0), 0u);
    EXPECT_EQ(StripeOfKey(reply, 1), 0u);
    const auto& members = reply.stripes[0].members;
    ASSERT_EQ(members.size(), 3u);
    EXPECT_EQ(reply.peers.at(members[0].peer_idx), a.client.endpoint);
    EXPECT_EQ(members[0].bucket_id, 1u);
    EXPECT_EQ(reply.peers.at(members[1].peer_idx), b.client.endpoint);
    EXPECT_EQ(members[1].bucket_id, 2u);
    EXPECT_EQ(reply.peers.at(members[2].peer_idx), p.client.endpoint);
    EXPECT_EQ(members[2].bucket_id, 5u);
    EXPECT_EQ(members[2].offset, 16384u);
    EXPECT_EQ(members[2].body_len, kBody);
    // A reset (RemoveAll) resyncs again: none.
    service_->RemoveAll(/*force=*/false);
    bm_->Flush();
    EXPECT_TRUE(bm_->Resyncing());
    reply = Query({"ka"});
    EXPECT_TRUE(reply.stripes.empty());
}

// A replica the reader could not decode from the stripe gets none: one
// whose endpoint is not, byte for byte, its owner's RPC address (the reader
// finds its member by it), and one whose value lies past its bucket's body.
// The read still counts for the stripe (R17).
TEST_F(EcStripeViewTest, AReplicaTheReaderCannotPlaceGetsNoStripe) {
    SetUpStripe();
    const auto& a = hosts_[0];
    PutOnDisk(a, "kpast", 1, 1 << 20);  // A's body: 1 MiB
    PutOnDisk(a, "kodd", 1, 4096, "10.0.0.1:50099");
    PutOnDisk(a, "kspace", 1, 8192, a.client.endpoint + " ");
    auto reply = Query({"ka", "kpast", "kodd", "kspace"});
    EXPECT_EQ(StripeOfKey(reply, 0), 0u);
    EXPECT_EQ(StripeOfKey(reply, 1), kNoEcStripe);
    EXPECT_EQ(StripeOfKey(reply, 2), kNoEcStripe);
    EXPECT_EQ(StripeOfKey(reply, 3), kNoEcStripe);
    // Their locations all the same.
    for (size_t i = 1; i < 4; ++i) {
        EXPECT_EQ(reply.locations[i][DiskIndex(*reply.replicas[i])].bucket_id,
                  1u)
            << i;
    }
    ASSERT_EQ(reply.stripes.size(), 1u);
    Advance(7min);
    reply = Query({"kodd"});
    EXPECT_TRUE(reply.stripes.empty());
    EXPECT_EQ(Snap().stripes.at(0).last_access_min,
              static_cast<uint32_t>(WallNow() / 60000));
}

// locations[key] has one entry per replica of replicas[key], in their order
// once ordered by heartbeat; each LOCAL_DISK one with its own stripe and
// member.
TEST_F(EcStripeViewTest, LocationsFollowTheHeartbeatOrder) {
    Start({.n = 2});
    auto a = NewHost("10.0.0.1", 0x100000000);
    auto b = NewHost("10.0.0.2", 0x200000000);
    auto c = NewHost("10.0.0.3", 0x300000000);
    PutOnDisk(a, "k", 11, 0);
    RegisterOnDisk(b, "k", 22, 4096);
    Probe({&a.client, &b.client, &c.client});
    ReportEmpty({&a.client, &b.client, &c.client});
    Seal(a.client, 11);
    Seal(b.client, 22);
    const auto tasks = TakeTasks(c.client);
    ASSERT_EQ(tasks.size(), 1u);
    Complete(c.client, tasks[0], 7);
    ASSERT_EQ(Snap().stripes.at(0).state, "live");

    const auto check = [&](const BatchGetReplicaListEcResponse& reply) {
        std::vector<UUID> disk_owners;
        const auto& replicas = reply.replicas.at(0)->replicas;
        const auto& locations = reply.locations.at(0);
        EXPECT_EQ(locations.size(), replicas.size());
        for (size_t i = 0; i < replicas.size() && i < locations.size(); ++i) {
            if (!replicas[i].is_local_disk_replica()) {
                EXPECT_EQ(locations[i].bucket_id, 0u) << i;
                EXPECT_EQ(locations[i].stripe_idx, kNoEcStripe) << i;
                continue;
            }
            const auto& disk = replicas[i].get_local_disk_descriptor();
            disk_owners.push_back(disk.client_id);
            const uint64_t bucket = disk.client_id == a.client.id ? 11 : 22;
            EXPECT_EQ(locations[i].bucket_id, bucket) << i;
            EXPECT_EQ(locations[i].offset, bucket == 11 ? 0u : 4096u) << i;
            EXPECT_EQ(locations[i].stripe_idx, 0u) << i;
            if (locations[i].stripe_idx != 0u) continue;
            const auto& members = reply.stripes.at(0).members;
            size_t own = members.size();
            for (size_t j = 0; j + 1 < members.size(); ++j) {
                if (reply.peers.at(members[j].peer_idx) ==
                        disk.transport_endpoint &&
                    members[j].bucket_id == bucket) {
                    own = j;
                }
            }
            EXPECT_EQ(own, bucket == 11 ? 0u : 1u) << i;
        }
        return disk_owners;
    };
    PublishHeartbeats(*service_, {a.client.id, b.client.id, c.client.id}, {});
    auto reply = Query({"k"});
    ASSERT_TRUE(reply.replicas.at(0).has_value());
    ASSERT_EQ(reply.replicas[0]->replicas.size(), 3u);
    EXPECT_EQ(check(reply), (std::vector<UUID>{a.client.id, b.client.id}));
    // B lost: its LOCAL_DISK replica goes ahead of A's (the replicas are
    // ordered by type, a lost owner's disk replica first), the locations
    // with it.
    PublishHeartbeats(*service_, {a.client.id, c.client.id}, {b.client.id});
    reply = Query({"k"});
    ASSERT_TRUE(reply.replicas.at(0).has_value());
    EXPECT_EQ(check(reply), (std::vector<UUID>{b.client.id, a.client.id}));
    EXPECT_TRUE(reply.replicas[0]->replicas[0].is_memory_replica());
    // The same order as BatchGetReplicaList's.
    const auto plain =
        service_->BatchGetReplicaList({"k"}, TenantId::Default());
    ASSERT_TRUE(plain.at(0).has_value());
    ASSERT_EQ(plain[0]->replicas.size(), reply.replicas[0]->replicas.size());
    for (size_t i = 0; i < plain[0]->replicas.size(); ++i) {
        EXPECT_EQ(plain[0]->replicas[i].id, reply.replicas[0]->replicas[i].id);
    }
}

// R5 with stripes: both queries have the same effects, the read of the
// stripe (R17) included; the Ec one only adds its locations and stripes.
TEST_F(EcStripeViewTest, BothQueriesHaveTheSameEffects) {
    SetUpStripe();
    const std::vector<std::string> keys{"ka", "kfree", "missing", "kb"};
    const auto counters = [] {
        const std::string metrics =
            MasterMetricManager::instance().serialize_metrics();
        std::map<std::string, double> values;
        for (const char* name :
             {"total_get_nums_", "valid_get_nums_", "mem_cache_hit_nums_",
              "file_cache_hit_nums_", "mem_cache_hit_bytes_total",
              "file_cache_hit_bytes_total",
              "master_replica_reordered_by_heartbeat_total",
              "master_promotion_admitted_total",
              "master_promotion_rejected_frequency_total"}) {
            std::istringstream lines(metrics);
            std::string line;
            values[name] = 0;
            while (std::getline(lines, line)) {
                if (line.rfind(std::string(name) + " ", 0) == 0) {
                    values[name] = std::stod(line.substr(strlen(name) + 1));
                }
            }
        }
        return values;
    };
    const auto delta = [](const std::map<std::string, double>& before,
                          const std::map<std::string, double>& after) {
        std::map<std::string, double> d;
        for (const auto& [name, value] : after)
            d[name] = value - before.at(name);
        return d;
    };
    const auto shape =
        [](const std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>&
               replies) {
            std::vector<std::string> out;
            for (const auto& reply : replies) {
                if (!reply) {
                    out.push_back(toString(reply.error()));
                    continue;
                }
                std::string kinds;
                for (const auto& replica : reply->replicas) {
                    kinds += replica.is_memory_replica() ? "m" : "d";
                }
                out.push_back(kinds);
            }
            return out;
        };
    Advance(10min);
    auto before = counters();
    const auto plain = service_->BatchGetReplicaList(keys, TenantId::Default());
    const auto plain_delta = delta(before, counters());
    const uint32_t plain_min = static_cast<uint32_t>(WallNow() / 60000);
    EXPECT_EQ(Snap().stripes.at(0).last_access_min, plain_min);
    Advance(10min);
    before = counters();
    const auto ec = Query(keys);
    const auto ec_delta = delta(before, counters());
    EXPECT_EQ(Snap().stripes.at(0).last_access_min, plain_min + 10);
    EXPECT_EQ(plain_delta, ec_delta);
    EXPECT_EQ(plain_delta.at("total_get_nums_"), 4);
    EXPECT_EQ(plain_delta.at("valid_get_nums_"), 3);
    EXPECT_EQ(shape(plain), shape(ec.replicas));
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_EQ(plain[i].has_value(), ec.replicas[i].has_value()) << i;
        if (!plain[i]) continue;
        ASSERT_EQ(plain[i]->replicas.size(), ec.replicas[i]->replicas.size());
        for (size_t j = 0; j < plain[i]->replicas.size(); ++j) {
            EXPECT_EQ(plain[i]->replicas[j].id, ec.replicas[i]->replicas[j].id);
        }
    }
    EXPECT_EQ(ec.stripes.size(), 1u);
}

// Readers on several threads while stripes form and end: every stripe they
// get is whole, has their bucket, and its parity last (TSan: the tables and
// the stripes against the bucket manager's thread).
TEST_F(EcStripeViewTest, ConcurrentQueriesSeeWholeStripes) {
    Start({.n = 2});
    for (int i = 0; i < 4; ++i) {
        hosts_.push_back(NewHost("10.0.1." + std::to_string(i + 1),
                                 0x100000000ULL * (i + 1)));
    }
    constexpr int kBuckets = 16;
    std::vector<std::string> keys;
    for (int i = 0; i < 4; ++i) {
        for (int bucket = 1; bucket <= kBuckets; ++bucket) {
            keys.push_back("k-" + std::to_string(i) + "-" +
                           std::to_string(bucket));
            PutOnDisk(hosts_[i], keys.back(), bucket);
        }
    }
    std::vector<FakeClient*> clients;
    for (auto& host : hosts_) clients.push_back(&host.client);
    Probe(clients);
    ReportEmpty(clients);
    std::atomic<bool> stop{false};
    std::atomic<uint64_t> stripes_seen{0};
    std::vector<std::thread> readers;
    for (int r = 0; r < 3; ++r) {
        readers.emplace_back([&, r] {
            std::mt19937_64 random(r);
            while (!stop.load()) {
                std::vector<std::string> batch;
                for (int i = 0; i < 8; ++i) {
                    batch.push_back(keys[random() % keys.size()]);
                }
                const auto reply = Query(batch);
                ASSERT_EQ(reply.locations.size(), batch.size());
                std::set<std::string> peers(reply.peers.begin(),
                                            reply.peers.end());
                ASSERT_EQ(peers.size(), reply.peers.size());
                for (const auto& stripe : reply.stripes) {
                    ASSERT_GE(stripe.members.size(), 2u);
                    for (const auto& member : stripe.members) {
                        ASSERT_LT(member.peer_idx, reply.peers.size());
                    }
                    const auto& parity = stripe.members.back();
                    ASSERT_EQ(parity.offset, 8192u);
                    uint64_t longest = 0;
                    for (size_t j = 0; j + 1 < stripe.members.size(); ++j) {
                        ASSERT_EQ(stripe.members[j].offset, 0u);
                        longest = std::max(longest, stripe.members[j].body_len);
                    }
                    ASSERT_EQ(parity.body_len, longest);
                }
                for (size_t i = 0; i < batch.size(); ++i) {
                    if (!reply.replicas[i]) continue;
                    for (const auto& location : reply.locations[i]) {
                        if (location.stripe_idx == kNoEcStripe) continue;
                        ASSERT_LT(location.stripe_idx, reply.stripes.size());
                        stripes_seen.fetch_add(1);
                        OwnMember(reply, i);
                    }
                }
            }
        });
    }
    // The bucket manager's side: the hosts seal their buckets again and
    // again (another seal tag: the old bucket is gone), P encodes at once.
    std::mt19937_64 random(7);
    uint64_t next_parity = 1000;
    for (int round = 0; round < 40; ++round) {
        for (auto& host : hosts_) {
            EcBucketInfo bucket =
                Bucket(1 + random() % kBuckets, kBody + random() % 4096);
            bucket.seal_tag = static_cast<uint32_t>(round * 1000 + 7);
            auto reply = Beat(host.client, {SealedEvent(bucket)});
            std::vector<EcEvent> events;
            std::vector<EcTaskResult> results;
            for (const auto& task : reply.tasks) {
                if (task.type != kEcTaskEncode) {
                    EcTaskResult done;
                    done.task_id = task.task_id;
                    results.push_back(done);
                    continue;
                }
                const uint64_t parity = next_parity++;
                events.push_back(SealedEvent(
                    ParityBucket(parity, task.stripe, SealTag(parity))));
                results.push_back(Encoded(task, parity));
            }
            if (!results.empty()) Beat(host.client, events, results);
        }
        bm_->Flush();
    }
    // Live stripes are left: the readers see some.
    for (int i = 0; i < 500 && stripes_seen.load() == 0; ++i) {
        std::this_thread::sleep_for(10ms);
    }
    stop = true;
    for (auto& reader : readers) reader.join();
    const auto snap = Snap();
    EXPECT_GT(snap.encode_done, 0u);
    EXPECT_GT(stripes_seen.load(), 0u);
    ExpectDomainsApart(snap);
}

// ---------------------------------------------------------------------------
// PR 5 (erasure-coding.md 7, 15.5, 15.8): degraded owners, rebuilds.
// ---------------------------------------------------------------------------

class EcRebuildTest : public EcStripeViewTest {
   protected:
    // A rebuild's result as P sends it.
    static EcTaskResult Done(const EcTask& task,
                             ErrorCode error = ErrorCode::OK) {
        EcTaskResult result;
        result.task_id = task.task_id;
        result.error = static_cast<int32_t>(error);
        return result;
    }

    // The tasks of `type` among those given to `client` now.
    std::vector<EcTask> TasksOf(FakeClient& client, uint8_t type) {
        std::vector<EcTask> out;
        for (auto& task : TakeTasks(client)) {
            if (task.type == type) out.push_back(std::move(task));
        }
        return out;
    }

    // A stripe of `snap`, which must outlive the pointer: not of a
    // temporary (Snap()).
    const EcBucketManager::StripeSnapshot* StripeIn(
        const EcBucketManager::Snapshot& snap, const EcStripeId& id) {
        for (const auto& stripe : snap.stripes) {
            if (stripe.id == id) return &stripe;
        }
        return nullptr;
    }
    const EcBucketManager::StripeSnapshot* StripeIn(
        EcBucketManager::Snapshot&& snap, const EcStripeId& id) = delete;

    // A read of `key` that decodes from its LOCAL_DISK replica's stripe
    // (BatchGetReplicaListEc): R2 counts it.
    void DecodeRead(const std::string& key) {
        const auto reply = Query({key});
        ASSERT_TRUE(reply.replicas.at(0).has_value());
        EXPECT_NE(StripeOfKey(reply, 0), kNoEcStripe) << key;
    }

    // Waits (real time) for `done`.
    static bool WaitFor(const std::function<bool()>& done,
                        std::chrono::milliseconds timeout = 15s) {
        const auto deadline = SteadyClock::now() + timeout;
        while (!done()) {
            if (SteadyClock::now() >= deadline) return false;
            std::this_thread::sleep_for(20ms);
        }
        return true;
    }

    std::vector<FakeClient*> HostClients() {
        std::vector<FakeClient*> out;
        for (auto& host : hosts_) out.push_back(&host.client);
        return out;
    }
    FakeClient* HostOf(const UUID& id) {
        for (auto& host : hosts_) {
            if (host.client.id == id) return &host.client;
        }
        return nullptr;
    }

    ReplaceLocalDiskRequest Replace(const FakeClient& p, const FakeClient& x,
                                    uint64_t from_bucket,
                                    std::vector<ReplaceLocalDiskItem> items) {
        ReplaceLocalDiskRequest request;
        request.client_id = p.id;
        request.tenant_id = TenantId::Default().value();
        request.stripe = stripe_;
        request.from_client_id = x.id;
        request.from_bucket_id = from_bucket;
        request.from_seal_tag = SealTag(from_bucket);
        request.items = std::move(items);
        return request;
    }
};

// A member's owner degraded: its stripe is decoded, its rebuild given to
// the stripe's P: the members as its parity has them, the parity last, X's
// slot; P's replies list it (R3).
TEST_F(EcRebuildTest, ADegradedMembersStripeIsRebuiltOnItsParity) {
    SetUpStripe();
    auto& a = hosts_[0].client;
    auto& d = hosts_[3].client;
    EXPECT_TRUE(bm_->OwnsStripes(a.id));
    EXPECT_FALSE(bm_->OwnsStripes(d.id));
    EXPECT_TRUE(bm_->IsProtected(a.id, 1));
    EXPECT_FALSE(bm_->IsProtected(a.id, 9));
    bm_->DegradeClient(a.id);
    auto snap = Snap();
    EXPECT_EQ(snap.degraded_clients, (std::set<UUID>{a.id}));
    const auto* stripe = StripeIn(snap, stripe_);
    ASSERT_NE(stripe, nullptr);
    EXPECT_EQ(stripe->state, "live");
    EXPECT_TRUE(stripe->degraded);
    EXPECT_EQ(stripe->degraded_member, 0u);
    // Given at once (P alive, the budget full).
    EXPECT_EQ(stripe->queue, "running");
    EXPECT_EQ(snap.rebuild_issued, 1u);
    bm_->TickForTesting();
    const auto reply = Beat(d);
    EXPECT_EQ(reply.degraded, (std::vector<EcStripeId>{stripe_}));
    ASSERT_EQ(reply.tasks.size(), 1u);
    const EcTask& task = reply.tasks[0];
    EXPECT_EQ(task.type, kEcTaskRebuild);
    EXPECT_EQ(task.stripe, stripe_);
    EXPECT_EQ(task.slot, 0u);
    EXPECT_GT(task.deadline_ms, 0);
    EXPECT_LE(task.deadline_ms, 60000);
    ASSERT_EQ(task.members.size(), 4u);
    for (uint32_t i = 0; i < 3; ++i) {
        const auto& member = task.members[i];
        EXPECT_EQ(member.client_id, hosts_[i].client.id) << i;
        EXPECT_EQ(member.endpoint, hosts_[i].client.endpoint) << i;
        EXPECT_EQ(member.bucket_id, 1u) << i;
        EXPECT_EQ(member.body_len, (i + 1) * kBody) << i;
        EXPECT_EQ(member.seal_tag, SealTag(1)) << i;
        // Where Encoded put its meta copy (4096 apart).
        EXPECT_EQ(member.meta_off_in_parity, 4096u * (i + 1)) << i;
        EXPECT_EQ(member.meta_len, kMetaLen) << i;
    }
    const auto& parity = task.members[3];
    EXPECT_EQ(parity.client_id, d.id);
    EXPECT_EQ(parity.bucket_id, 7u);
    EXPECT_EQ(parity.seal_tag, SealTag(7));
    EXPECT_EQ(parity.body_len, 3 * kBody);
    // X's meta copy.
    EXPECT_EQ(parity.meta_off_in_parity, 4096u);
    EXPECT_EQ(parity.meta_len, kMetaLen);
    // Nobody else gets a task or a list.
    for (size_t i : {0u, 1u, 2u, 4u}) {
        const auto other = Beat(hosts_[i].client);
        EXPECT_TRUE(other.degraded.empty()) << i;
        EXPECT_TRUE(other.tasks.empty()) << i;
    }
}

// RebuildDone: the stripe ends (rebuilt), its parity is deleted; X's bucket
// is deleted on X once it is back (R15).
TEST_F(EcRebuildTest, RebuildDoneEndsTheStripeAndXDeletesItsBucketWhenBack) {
    SetUpStripe();
    auto& a = hosts_[0].client;
    auto& d = hosts_[3].client;
    bm_->DegradeClient(a.id);
    auto tasks = TasksOf(d, kEcTaskRebuild);
    ASSERT_EQ(tasks.size(), 1u);
    Beat(d, {}, {Done(tasks[0])});
    bm_->Flush();
    auto snap = Snap();
    EXPECT_EQ(StripeIn(snap, stripe_), nullptr);
    EXPECT_EQ(snap.invalidated["rebuilt"], 1u);
    EXPECT_EQ(snap.rebuild_ok, 1u);
    EXPECT_EQ(snap.rebuilt_bytes, kBody);
    EXPECT_EQ(snap.orphans[a.id], 1u);
    EXPECT_FALSE(bm_->OwnsStripes(a.id));
    const auto deletes = TasksOf(d, kEcTaskDeleteParity);
    ASSERT_EQ(deletes.size(), 1u);
    EXPECT_EQ(deletes[0].stripe, stripe_);
    // A's bucket 1 is told again in a full report: not a data bucket.
    bm_->RecoverClient(a.id);
    bm_->Flush();
    EXPECT_TRUE(Snap().degraded_clients.empty());
    const auto buckets = TasksOf(a, kEcTaskDeleteBucket);
    ASSERT_EQ(buckets.size(), 1u);
    EXPECT_EQ(buckets[0].bucket_id, 1u);
    ASSERT_EQ(buckets[0].members.size(), 1u);
    EXPECT_EQ(buckets[0].members[0].client_id, a.id);
    EXPECT_EQ(buckets[0].members[0].bucket_id, 1u);
    EXPECT_EQ(buckets[0].members[0].seal_tag, SealTag(1));
    Report(a, {Bucket(1), Bucket(9)});
    EXPECT_EQ(Snap().buckets[a.id], 1u);  // 9 only
    Beat(a, {}, {Done(buckets[0])});
    bm_->Flush();
    EXPECT_TRUE(Snap().orphans.empty());
}

// A rebuild not done (an error, or no result in its timeout) is given again
// once its backoff passed: 30 s, doubled at each attempt, 5 min at most
// (15.8; integration round 2: a member host's 15 s stall failed rebuilds 49
// times, given again at once). Meanwhile its members are kept (R3) and its
// P lists it. Given kEcRebuildAttempts times, it is given up: the stripe
// stays decodable.
TEST_F(EcRebuildTest, RebuildsAreRetriedAfterABackoffThenGivenUp) {
    SetUpStripe();
    auto& a = hosts_[0].client;
    auto& b = hosts_[1].client;
    auto& d = hosts_[3].client;
    // Not D: its heartbeat takes the task given on the way (TasksOf).
    std::vector<FakeClient*> not_d;
    for (FakeClient* client : HostClients()) {
        if (client != &d) not_d.push_back(client);
    }
    const auto issued = [this] { return Snap().rebuild_issued; };
    bm_->DegradeClient(a.id);
    auto first = TasksOf(d, kEcTaskRebuild);
    ASSERT_EQ(first.size(), 1u);
    // Its timeout (60 s): given again 30 s later, not before.
    Pass(HostClients(), 61s);
    {
        const auto snap = Snap();
        EXPECT_EQ(snap.rebuild_timed_out, 1u);
        ASSERT_NE(StripeIn(snap, stripe_), nullptr);
        EXPECT_EQ(StripeIn(snap, stripe_)->queue, "backoff");
    }
    EXPECT_TRUE(bm_->KeepForRebuild(b.id, 1));
    EXPECT_EQ(Beat(d).degraded, (std::vector<EcStripeId>{stripe_}));
    Pass(HostClients(), 29s);
    EXPECT_EQ(issued(), 1u);
    Pass(not_d, 2s);
    EXPECT_EQ(issued(), 2u);
    auto task = TasksOf(d, kEcTaskRebuild);
    ASSERT_EQ(task.size(), 1u);
    EXPECT_NE(task[0].task_id, first[0].task_id);
    // An error each time: given again 60, 120 and 240 s later, then 300.
    uint64_t given = 2;
    for (const auto wait : {60s, 120s, 240s, 300s, 300s, 300s}) {
        Beat(d, {}, {Done(task[0], ErrorCode::OBJECT_NOT_FOUND)});
        bm_->Flush();  // taken now, not after the clock moved on
        Pass(HostClients(), wait - 1s);
        EXPECT_EQ(issued(), given) << wait.count();
        Pass(not_d, 2s);
        EXPECT_EQ(issued(), ++given) << wait.count();
        task = TasksOf(d, kEcTaskRebuild);
        ASSERT_EQ(task.size(), 1u) << wait.count();
    }
    // The eighth not done either: given up.
    Beat(d, {}, {Done(task[0], ErrorCode::OBJECT_NOT_FOUND)});
    bm_->TickForTesting();
    auto snap = Snap();
    EXPECT_EQ(snap.rebuild_issued, kEcRebuildAttempts);
    EXPECT_EQ(snap.rebuild_timed_out, 1u);
    EXPECT_EQ(snap.rebuild_failed, kEcRebuildAttempts - 1);
    EXPECT_EQ(snap.rebuild_given_up, 1u);
    const auto* stripe = StripeIn(snap, stripe_);
    ASSERT_NE(stripe, nullptr);
    EXPECT_TRUE(stripe->degraded);
    EXPECT_EQ(stripe->queue, "");
    EXPECT_EQ(stripe->rebuild_attempts, kEcRebuildAttempts);
    EXPECT_TRUE(Beat(d).degraded.empty());
    EXPECT_FALSE(bm_->KeepForRebuild(b.id, 1));
    Pass(HostClients(), 301s);
    EXPECT_EQ(issued(), kEcRebuildAttempts);
    // A late result of the first: not taken.
    Beat(d, {}, {Done(first[0])});
    bm_->Flush();
    snap = Snap();
    EXPECT_NE(StripeIn(snap, stripe_), nullptr);
}

// Its owner back (G6) while a rebuild waits for its backoff: the rebuild
// ends there, not given again.
TEST_F(EcRebuildTest, BackDuringItsBackoffEndsTheRebuild) {
    SetUpStripe();
    auto& a = hosts_[0].client;
    auto& d = hosts_[3].client;
    bm_->DegradeClient(a.id);
    const auto task = TasksOf(d, kEcTaskRebuild);
    ASSERT_EQ(task.size(), 1u);
    Beat(d, {}, {Done(task[0], ErrorCode::OBJECT_NOT_FOUND)});
    {
        const auto snap = Snap();
        ASSERT_NE(StripeIn(snap, stripe_), nullptr);
        EXPECT_EQ(StripeIn(snap, stripe_)->queue, "backoff");
    }
    bm_->RecoverClient(a.id);
    Pass(HostClients(), 31s);
    const auto snap = Snap();
    const auto* stripe = StripeIn(snap, stripe_);
    ASSERT_NE(stripe, nullptr);
    EXPECT_FALSE(stripe->degraded);
    EXPECT_EQ(stripe->queue, "");
    EXPECT_EQ(snap.rebuild_issued, 1u);
    EXPECT_FALSE(bm_->KeepForRebuild(hosts_[1].client.id, 1));
    EXPECT_TRUE(Beat(d).degraded.empty());
}

// 7.4: a P's rebuilds one at a time, decode reads first, then the newest
// seal time (R2).
TEST_F(EcRebuildTest, RebuildsGoByDecodeReadsThenTheNewestSealTime) {
    Start({.n = 2});
    auto a = NewHost("10.0.0.1", 0x100000000);
    auto b = NewHost("10.0.0.2", 0x200000000);
    auto c = NewHost("10.0.0.3", 0x300000000);
    PutOnDisk(a, "k1", 1);
    PutOnDisk(a, "k2", 2);
    PutOnDisk(a, "k3", 3);
    Probe({&a.client, &b.client, &c.client});
    ReportEmpty({&a.client, &b.client, &c.client});
    std::vector<EcStripeId> ids;
    for (uint64_t bucket = 1; bucket <= 3; ++bucket) {
        Advance(1min);
        Seal(a.client, bucket);
        Seal(b.client, bucket);
        auto tasks = TasksOf(c.client, kEcTaskEncode);
        ASSERT_EQ(tasks.size(), 1u);
        Complete(c.client, tasks[0], 100 + bucket);
        ids.push_back(tasks[0].stripe);
    }
    // Two decode reads of stripe 1's, one of stripe 2's... once degraded.
    bm_->DegradeClient(a.client.id);
    // Given at once: the oldest has no reads yet, so the newest (3).
    auto task = TasksOf(c.client, kEcTaskRebuild);
    ASSERT_EQ(task.size(), 1u);
    EXPECT_EQ(task[0].stripe, ids[2]);
    DecodeRead("k1");
    DecodeRead("k1");
    DecodeRead("k2");
    bm_->TickForTesting();
    auto snap = Snap();
    EXPECT_EQ(StripeIn(snap, ids[0])->decode_reads, 2u);
    EXPECT_EQ(StripeIn(snap, ids[1])->decode_reads, 1u);
    EXPECT_EQ(snap.queued_normal, 2u);
    // One at a time: nothing more until this one ends.
    EXPECT_TRUE(TasksOf(c.client, kEcTaskRebuild).empty());
    Beat(c.client, {}, {Done(task[0])});
    task = TasksOf(c.client, kEcTaskRebuild);
    ASSERT_EQ(task.size(), 1u);
    EXPECT_EQ(task[0].stripe, ids[0]);  // 2 reads
    Beat(c.client, {}, {Done(task[0])});
    task = TasksOf(c.client, kEcTaskRebuild);
    ASSERT_EQ(task.size(), 1u);
    EXPECT_EQ(task[0].stripe, ids[1]);
}

// 7.4 cutoff: an unread member sealed before the retention's 0.8 (the
// median age of the buckets gone) is not rebuilt, nor listed; read, it is.
TEST_F(EcRebuildTest, UnreadOldMembersAreNotRebuilt) {
    Start({.n = 2});
    auto a = NewHost("10.0.0.1", 0x100000000);
    auto b = NewHost("10.0.0.2", 0x200000000);
    auto c = NewHost("10.0.0.3", 0x300000000);
    PutOnDisk(a, "kold", 1);
    PutOnDisk(a, "knew", 2);
    Probe({&a.client, &b.client, &c.client});
    ReportEmpty({&a.client, &b.client, &c.client});
    // The retention: buckets gone 100 minutes after their seal.
    for (auto* host : {&a, &b, &c}) {
        Beat(host->client, {SealedEvent(Bucket(50, kBody, 100 * 60000))});
        Beat(host->client, {GoneEvent(50)});
    }
    bm_->TickForTesting();
    EXPECT_EQ(Snap().retention_ms, 100 * 60000);
    EXPECT_EQ(Snap().rebuild_cutoff_ms, WallNow() - 80 * 60000);
    // Stripe 1: sealed 90 minutes ago; stripe 2: now.
    std::vector<EcStripeId> ids;
    for (uint64_t bucket : {1u, 2u}) {
        const int64_t age = bucket == 1 ? 90 * 60000 : 0;
        Beat(a.client, {SealedEvent(Bucket(bucket, kBody, age))});
        Beat(b.client, {SealedEvent(Bucket(bucket, kBody, age))});
        auto tasks = TasksOf(c.client, kEcTaskEncode);
        ASSERT_EQ(tasks.size(), 1u);
        Complete(c.client, tasks[0], 100 + bucket);
        ids.push_back(tasks[0].stripe);
    }
    bm_->DegradeClient(a.client.id);
    auto task = TasksOf(c.client, kEcTaskRebuild);
    ASSERT_EQ(task.size(), 1u);
    EXPECT_EQ(task[0].stripe, ids[1]);
    Beat(c.client, {}, {Done(task[0])});
    bm_->TickForTesting();
    // The old one: not given, not listed, not kept (R3).
    EXPECT_TRUE(TasksOf(c.client, kEcTaskRebuild).empty());
    EXPECT_TRUE(Beat(c.client).degraded.empty());
    EXPECT_FALSE(bm_->KeepForRebuild(b.client.id, 1));
    EXPECT_EQ(Snap().queued_normal, 1u);
    // Counted apart from the normal queue, so that it does not look stuck.
    auto& queue = EcMetrics::instance().rebuild_queue;
    EXPECT_EQ(Snap().queued_past_cutoff, 1u);
    EXPECT_EQ(queue.value({"past_cutoff"}), 1);
    EXPECT_EQ(queue.value({"normal"}), 0);
    // Read once: worth rebuilding.
    DecodeRead("kold");
    bm_->TickForTesting();
    task = TasksOf(c.client, kEcTaskRebuild);
    ASSERT_EQ(task.size(), 1u);
    EXPECT_EQ(task[0].stripe, ids[0]);
    EXPECT_EQ(Snap().queued_past_cutoff, 0u);
    EXPECT_EQ(queue.value({"past_cutoff"}), 0);
    EXPECT_EQ(queue.value({"normal"}), 0);
    EXPECT_EQ(queue.value({"running"}), 1);
}

// The past_cutoff gauge: one read of the two in the normal queue past the
// cutoff is normal again; the other stays past_cutoff until its owner goes.
TEST_F(EcRebuildTest, PastCutoffStripesAreCountedApartFromNormal) {
    Start({.n = 2});
    auto a = NewHost("10.0.0.1", 0x100000000);
    auto b = NewHost("10.0.0.2", 0x200000000);
    auto c = NewHost("10.0.0.3", 0x300000000);
    PutOnDisk(a, "k1", 1);
    PutOnDisk(a, "k2", 2);
    PutOnDisk(a, "knew", 3);
    Probe({&a.client, &b.client, &c.client});
    ReportEmpty({&a.client, &b.client, &c.client});
    for (auto* host : {&a, &b, &c}) {
        Beat(host->client, {SealedEvent(Bucket(50, kBody, 100 * 60000))});
        Beat(host->client, {GoneEvent(50)});
    }
    bm_->TickForTesting();
    ASSERT_EQ(Snap().rebuild_cutoff_ms, WallNow() - 80 * 60000);
    // Stripes 1 and 2: sealed 90 and 85 minutes ago; stripe 3: now.
    std::vector<EcStripeId> ids;
    for (uint64_t bucket : {1u, 2u, 3u}) {
        const int64_t age = bucket == 1   ? 90 * 60000
                            : bucket == 2 ? 85 * 60000
                                          : 0;
        Beat(a.client, {SealedEvent(Bucket(bucket, kBody, age))});
        Beat(b.client, {SealedEvent(Bucket(bucket, kBody, age))});
        auto tasks = TasksOf(c.client, kEcTaskEncode);
        ASSERT_EQ(tasks.size(), 1u);
        Complete(c.client, tasks[0], 100 + bucket);
        ids.push_back(tasks[0].stripe);
    }
    auto& queue = EcMetrics::instance().rebuild_queue;
    bm_->DegradeClient(a.client.id);
    // The new one is given at once; the old ones wait past the cutoff.
    auto task = TasksOf(c.client, kEcTaskRebuild);
    ASSERT_EQ(task.size(), 1u);
    EXPECT_EQ(task[0].stripe, ids[2]);
    bm_->TickForTesting();
    EXPECT_EQ(Snap().queued_normal, 2u);
    EXPECT_EQ(Snap().queued_past_cutoff, 2u);
    EXPECT_EQ(queue.value({"past_cutoff"}), 2);
    EXPECT_EQ(queue.value({"normal"}), 0);
    EXPECT_EQ(queue.value({"running"}), 1);
    // k2 read: worth rebuilding, normal while stripe 3's rebuild runs.
    DecodeRead("k2");
    bm_->TickForTesting();
    EXPECT_EQ(Snap().queued_past_cutoff, 1u);
    EXPECT_EQ(queue.value({"past_cutoff"}), 1);
    EXPECT_EQ(queue.value({"normal"}), 1);
    Beat(c.client, {}, {Done(task[0])});
    task = TasksOf(c.client, kEcTaskRebuild);
    ASSERT_EQ(task.size(), 1u);
    EXPECT_EQ(task[0].stripe, ids[1]);
    Beat(c.client, {}, {Done(task[0])});
    bm_->TickForTesting();
    // Stripe 1 is never given.
    EXPECT_TRUE(TasksOf(c.client, kEcTaskRebuild).empty());
    EXPECT_EQ(Snap().queued_normal, 1u);
    EXPECT_EQ(queue.value({"past_cutoff"}), 1);
    EXPECT_EQ(queue.value({"normal"}), 0);
    EXPECT_EQ(queue.value({"running"}), 0);
}

// R3: a member about to be evicted (or its parity, EcStripeIdle) moves its
// degraded stripe to the urgent queue, ahead of any other.
TEST_F(EcRebuildTest, EvictionsOfADegradedStripeMakeItUrgent) {
    Start({.n = 2});
    auto a = NewHost("10.0.0.1", 0x100000000);
    auto b = NewHost("10.0.0.2", 0x200000000);
    auto c = NewHost("10.0.0.3", 0x300000000);
    PutOnDisk(a, "k1", 1);
    PutOnDisk(a, "k2", 2);
    PutOnDisk(a, "k3", 3);
    Probe({&a.client, &b.client, &c.client});
    ReportEmpty({&a.client, &b.client, &c.client});
    std::vector<EcStripeId> ids;
    for (uint64_t bucket = 1; bucket <= 3; ++bucket) {
        Advance(1min);
        Seal(a.client, bucket);
        Seal(b.client, bucket);
        auto tasks = TasksOf(c.client, kEcTaskEncode);
        ASSERT_EQ(tasks.size(), 1u);
        Complete(c.client, tasks[0], 100 + bucket);
        ids.push_back(tasks[0].stripe);
    }
    bm_->DegradeClient(a.client.id);
    auto running = TasksOf(c.client, kEcTaskRebuild);
    ASSERT_EQ(running.size(), 1u);
    EXPECT_EQ(running[0].stripe, ids[2]);
    DecodeRead("k2");
    // Not for the member gone itself, nor a bucket of no degraded stripe.
    EXPECT_FALSE(bm_->KeepForRebuild(a.client.id, 1));
    EXPECT_FALSE(bm_->KeepForRebuild(b.client.id, 9));
    // B evicts its bucket 1 (stripe 1, unread): kept, urgent.
    EXPECT_TRUE(bm_->KeepForRebuild(b.client.id, 1));
    bm_->TickForTesting();
    auto snap = Snap();
    EXPECT_EQ(StripeIn(snap, ids[0])->queue, "urgent");
    EXPECT_EQ(StripeIn(snap, ids[1])->queue, "normal");
    EXPECT_EQ(snap.queued_urgent, 1u);
    // The parity's list has them all.
    auto listed = Beat(c.client).degraded;
    std::sort(listed.begin(), listed.end());
    EXPECT_EQ(listed, ids);
    Beat(c.client, {}, {Done(running[0])});
    auto task = TasksOf(c.client, kEcTaskRebuild);
    ASSERT_EQ(task.size(), 1u);
    EXPECT_EQ(task[0].stripe, ids[0]);  // urgent before the read one
    // EcStripeIdle of a degraded stripe's parity: urgent as well.
    EXPECT_EQ(Idle({ids[1]}).size(), 1u);
    bm_->TickForTesting();
    snap = Snap();
    ASSERT_NE(StripeIn(snap, ids[1]), nullptr);
    EXPECT_EQ(StripeIn(snap, ids[1])->queue, "urgent");
}

// 7.4: the rebuilds' reads a second are the alive fault domains times the
// per-host rate; a task costs its member's body times k-1.
TEST_F(EcRebuildTest, RebuildsAreRateLimited) {
    // 1 MiB/s a host; members of 3 MiB, k = 2: 3 MiB a task.
    Start({.n = 2, .rebuild_rate = kBody});
    auto a = NewHost("10.0.0.1", 0x100000000);
    auto b = NewHost("10.0.0.2", 0x200000000);
    auto c = NewHost("10.0.0.3", 0x300000000);
    auto d = NewHost("10.0.0.4", 0x400000000);
    auto e = NewHost("10.0.0.5", 0x500000000);
    std::vector<FakeClient*> all{&a.client, &b.client, &c.client, &d.client,
                                 &e.client};
    Probe(all);
    ReportEmpty(all);
    // Stripes {A1, B1}, {A2, D2}, {A3, E3}: their parities on three hosts.
    std::set<UUID> parities;
    for (const auto& [bucket, other] :
         std::vector<std::pair<uint64_t, FakeClient*>>{
             {1, &b.client}, {2, &d.client}, {3, &e.client}}) {
        Seal(a.client, bucket, 3 * kBody);
        Seal(*other, bucket, 3 * kBody);
        auto snap = Snap();
        const auto& stripe = snap.stripes.back();
        parities.insert(stripe.parity_client);
        for (auto* p : all) {
            if (p->id != stripe.parity_client) continue;
            auto tasks = TasksOf(*p, kEcTaskEncode);
            ASSERT_EQ(tasks.size(), 1u);
            Complete(*p, tasks[0], 100 + bucket);
        }
    }
    ASSERT_EQ(parities.size(), 3u);
    // A degraded: four domains alive, 4 MiB a second; two tasks (4 -> 1 ->
    // -2), the third a second later.
    bm_->DegradeClient(a.client.id);
    EXPECT_EQ(Snap().rebuild_issued, 2u);
    EXPECT_EQ(Snap().queued_normal, 1u);
    Advance(500ms);
    bm_->TickForTesting();
    EXPECT_EQ(Snap().rebuild_issued, 2u);
    Advance(1s);
    bm_->TickForTesting();
    EXPECT_EQ(Snap().rebuild_issued, 3u);
    EXPECT_EQ(Snap().queued_normal, 0u);
}

// A second degraded member, or a degraded parity: the stripe protects
// nothing, it ends.
TEST_F(EcRebuildTest, ASecondFailureEndsTheStripe) {
    SetUpStripe();
    bm_->DegradeClient(hosts_[0].client.id);
    bm_->DegradeClient(hosts_[1].client.id);
    auto snap = Snap();
    EXPECT_EQ(StripeIn(snap, stripe_), nullptr);
    EXPECT_EQ(snap.invalidated["member_gone"], 1u);
    SetUpStripe();
    bm_->DegradeClient(hosts_[3].client.id);  // the parity's
    snap = Snap();
    EXPECT_EQ(StripeIn(snap, stripe_), nullptr);
    EXPECT_EQ(snap.invalidated["parity_gone"], 1u);
}

// 7.1: a new instance at a degraded client's address (its disk wiped): its
// stripes worth rebuilding go on, the others end (owner_new_instance).
TEST_F(EcRebuildTest, ANewInstanceEndsTheStripesNotWorthRebuilding) {
    Start({.n = 2});
    auto a = NewHost("10.0.0.1", 0x100000000);
    auto b = NewHost("10.0.0.2", 0x200000000);
    auto c = NewHost("10.0.0.3", 0x300000000);
    Probe({&a.client, &b.client, &c.client});
    ReportEmpty({&a.client, &b.client, &c.client});
    for (auto* host : {&a, &b, &c}) {
        Beat(host->client, {SealedEvent(Bucket(50, kBody, 100 * 60000))});
        Beat(host->client, {GoneEvent(50)});
    }
    bm_->TickForTesting();
    std::vector<EcStripeId> ids;
    for (uint64_t bucket : {1u, 2u}) {
        const int64_t age = bucket == 1 ? 90 * 60000 : 0;
        Beat(a.client, {SealedEvent(Bucket(bucket, kBody, age))});
        Beat(b.client, {SealedEvent(Bucket(bucket, kBody, age))});
        auto tasks = TasksOf(c.client, kEcTaskEncode);
        ASSERT_EQ(tasks.size(), 1u);
        Complete(c.client, tasks[0], 100 + bucket);
        ids.push_back(tasks[0].stripe);
    }
    bm_->DegradeClient(a.client.id);
    auto renewed = NewClient(a.client.endpoint);
    Probe({&renewed});
    auto snap = Snap();
    EXPECT_EQ(StripeIn(snap, ids[0]), nullptr);
    EXPECT_EQ(snap.invalidated["owner_new_instance"], 1u);
    ASSERT_NE(StripeIn(snap, ids[1]), nullptr);
    EXPECT_TRUE(StripeIn(snap, ids[1])->degraded);
}

// G6: back (the same instance) before its rebuilds: they are cancelled,
// its stripes are live again; a rebuild under way is let finish.
TEST_F(EcRebuildTest, BackBeforeItsRebuildCancelsThem) {
    SetUpStripe();
    auto& a = hosts_[0].client;
    auto& d = hosts_[3].client;
    bm_->DegradeClient(a.id);
    // Not handed out yet: taken back.
    bm_->RecoverClient(a.id);
    bm_->Flush();
    auto snap = Snap();
    const auto* stripe = StripeIn(snap, stripe_);
    ASSERT_NE(stripe, nullptr);
    EXPECT_FALSE(stripe->degraded);
    EXPECT_EQ(stripe->queue, "");
    EXPECT_TRUE(TasksOf(d, kEcTaskRebuild).empty());
    EXPECT_TRUE(snap.degraded_clients.empty());
    EXPECT_EQ(snap.tasks, 0u);
    // Handed out: it goes on, and its stripe ends with it.
    bm_->DegradeClient(a.id);
    auto tasks = TasksOf(d, kEcTaskRebuild);
    ASSERT_EQ(tasks.size(), 1u);
    bm_->RecoverClient(a.id);
    Beat(d, {}, {Done(tasks[0])});
    bm_->Flush();
    snap = Snap();
    EXPECT_EQ(StripeIn(snap, stripe_), nullptr);
    EXPECT_EQ(snap.invalidated["rebuilt"], 1u);
    // A is back: its bucket 1 is deleted on it at once (R15).
    const auto buckets = TasksOf(a, kEcTaskDeleteBucket);
    ASSERT_EQ(buckets.size(), 1u);
    EXPECT_EQ(buckets[0].bucket_id, 1u);
}

// ---------------------------------------------------------------- the master

// G1, G2, 7.1: a member of a stripe expires (its client TTL at the master):
// degraded, its local disk kept; its replicas in a live stripe readable
// (heartbeat lost: readers decode at once), the others kept but unreadable
// (a miss); promotion skips it. G6: it pings again, the same instance: not
// degraded, every replica of its readable again, with no rescan (round 2:
// swept at the entry, 2105 hot keys were lost to a return).
TEST_F(EcRebuildTest, AnExpiredMemberIsDegradedThenBack) {
    SetUpStripe({.n = 3, .live_ttl_s = 1});
    auto& a = hosts_[0].client;
    auto& e = hosts_[4].client;
    // E, a member of no stripe, expires too: its local disk kept as well,
    // as in every mode (client-state.md 3.2).
    StopPinging(a.id);
    StopPinging(e.id);
    const auto stopped = SteadyClock::now();
    ASSERT_TRUE(WaitFor([&] { return service_->IsExpiredForTesting(a.id); }));
    EXPECT_TRUE(DiskMounted(a.id));
    ASSERT_TRUE(WaitFor([&] { return service_->IsExpiredForTesting(e.id); }));
    EXPECT_TRUE(DiskMounted(e.id));
    // Lost once its last ping is 3 s old (a snapshot a second).
    std::this_thread::sleep_until(stopped + 4500ms);
    EXPECT_EQ(Snap().degraded_clients, (std::set<UUID>{a.id, e.id}));
    // "ka" (A 1, in the stripe): its disk replica, decodable.
    const auto reply = Query({"ka", "kfree"});
    ASSERT_TRUE(reply.replicas.at(0).has_value());
    ASSERT_EQ(reply.replicas[0]->replicas.size(), 1u);
    EXPECT_TRUE(reply.replicas[0]->replicas[0].is_local_disk_replica());
    EXPECT_EQ(StripeOfKey(reply, 0), 0u);
    ASSERT_TRUE(reply.replicas[0]->replica_heartbeats.has_value());
    EXPECT_GT(reply.replicas[0]->replica_heartbeats->at(0).heartbeat_lost_ms,
              0u);
    // "kfree" (A 9, in no stripe): kept, no query gives it.
    EXPECT_FALSE(reply.replicas.at(1).has_value());
    EXPECT_FALSE(service_->BatchGetReplicaList({"kfree"}, TenantId::Default())
                     .at(0)
                     .has_value());
    EXPECT_FALSE(
        service_->ExistKey("kfree", TenantId::Default()).value_or(true));
    EXPECT_EQ(DiskReplicas("kfree").size(), 1u);
    EXPECT_TRUE(service_->ExistKey("ka", TenantId::Default()).value_or(false));
    // Its rebuild is under way on D.
    auto snap = Snap();
    ASSERT_NE(StripeIn(snap, stripe_), nullptr);
    EXPECT_EQ(StripeIn(snap, stripe_)->queue, "running");
    // Back.
    PingAlways(a.id);
    ASSERT_TRUE(WaitFor([&] { return !service_->IsExpiredForTesting(a.id); }));
    bm_->Flush();
    snap = Snap();
    const auto* stripe = StripeIn(snap, stripe_);
    ASSERT_NE(stripe, nullptr);
    EXPECT_FALSE(stripe->degraded);
    EXPECT_TRUE(DiskMounted(a.id));
    EXPECT_EQ(DiskReplicas("ka").size(), 1u);
    EXPECT_TRUE(
        service_->ExistKey("kfree", TenantId::Default()).value_or(false));
    const auto back = Query({"kfree"});
    ASSERT_TRUE(back.replicas.at(0).has_value());
    ASSERT_EQ(back.replicas[0]->replicas.size(), 1u);
    EXPECT_TRUE(back.replicas[0]->replicas[0].is_local_disk_replica());
}

// The degraded clients as the replica queries see them (lock-free slots,
// the map past them): added and taken out one by one, cleared whole when
// a leadership ends, and more of them than slots.
TEST_F(EcRebuildTest, TheQueriesSeeTheDegradedClients) {
    Start();
    std::vector<UUID> ids;
    for (int i = 0; i < 70; ++i) ids.push_back(generate_uuid());
    for (int i = 0; i < 3; ++i) MarkDegraded(ids[i]);
    for (int i = 0; i < 3; ++i) EXPECT_TRUE(SeenDegraded(ids[i])) << i;
    EXPECT_FALSE(SeenDegraded(ids[3]));
    // Cleared whole, then others: none of the first is seen again.
    ClearDegraded();
    MarkDegraded(ids[3]);
    MarkDegraded(ids[4]);
    for (int i = 0; i < 3; ++i) EXPECT_FALSE(SeenDegraded(ids[i])) << i;
    EXPECT_TRUE(SeenDegraded(ids[3]));
    EXPECT_TRUE(SeenDegraded(ids[4]));
    EXPECT_TRUE(RecoverDegraded(ids[3]));
    EXPECT_FALSE(RecoverDegraded(ids[3]));
    EXPECT_FALSE(SeenDegraded(ids[3]));
    EXPECT_TRUE(SeenDegraded(ids[4]));
    // 66 at once: two past the slots.
    for (int i = 5; i < 70; ++i) MarkDegraded(ids[i]);
    for (int i = 4; i < 70; ++i) EXPECT_TRUE(SeenDegraded(ids[i])) << i;
    for (int i = 4; i < 70; ++i) {
        EXPECT_TRUE(service_->IsExpiredForTesting(ids[i])) << i;
        EXPECT_TRUE(RecoverDegraded(ids[i])) << i;
        EXPECT_FALSE(SeenDegraded(ids[i])) << i;
    }
    for (int i = 0; i < 70; ++i) EXPECT_FALSE(SeenDegraded(ids[i])) << i;
    // And again after them all.
    MarkDegraded(ids[0]);
    EXPECT_TRUE(SeenDegraded(ids[0]));
    EXPECT_FALSE(SeenDegraded(ids[69]));
}

// G3: a degraded owner's replica is stale only once its stripe is not live:
// a put of its key is refused while it decodes, and cleans it after. One in
// no stripe at all is stale from the start.
TEST_F(EcRebuildTest, ADegradedReplicaIsStaleOnceItsStripeEnds) {
    SetUpStripe({.n = 3, .live_ttl_s = 1});
    auto& a = hosts_[0];
    auto& b = hosts_[1];
    auto& c = hosts_[2];
    auto& d = hosts_[3];
    // A second stripe of A's (bucket 2): A stays degraded after the first
    // ends.
    PutOnDisk(a, "kx", 2);
    Advance(1s);
    Seal(a.client, 2);
    Seal(b.client, 2);
    Seal(c.client, 2);
    {
        auto snap = Snap();
        FakeClient* p = HostOf(snap.stripes.back().parity_client);
        ASSERT_NE(p, nullptr);
        auto tasks = TasksOf(*p, kEcTaskEncode);
        ASSERT_EQ(tasks.size(), 1u);
        Complete(*p, tasks[0], 8);
    }
    (void)d;
    StopPinging(a.client.id);
    ASSERT_TRUE(
        WaitFor([&] { return service_->IsExpiredForTesting(a.client.id); }));
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {b.segment};
    EXPECT_EQ(
        service_->PutStart(b.client.id, "ka", TenantId::Default(), 4096, config)
            .error(),
        ErrorCode::OBJECT_ALREADY_EXISTS);
    // "kfree" (A 9, in no stripe): a miss, its put goes on (A out of the
    // live clients: the client monitor degrades it at the bucket manager
    // after that).
    ASSERT_TRUE(
        WaitFor([&] { return Snap().degraded_clients.contains(a.client.id); }));
    EXPECT_FALSE(
        service_->ExistKey("kfree", TenantId::Default()).value_or(true));
    ASSERT_EQ(DiskReplicas("kfree").size(), 1u);
    EXPECT_TRUE(
        service_
            ->PutStart(b.client.id, "kfree", TenantId::Default(), 4096, config)
            .has_value());
    EXPECT_TRUE(DiskReplicas("kfree").empty());
    // B's bucket 1 gone: stripe 1 ends, "ka" (A 1) is not decodable.
    Beat(b.client, {GoneEvent(1)});
    bm_->Flush();
    EXPECT_FALSE(service_->ExistKey("ka", TenantId::Default()).value_or(true));
    EXPECT_TRUE(
        service_->PutStart(b.client.id, "ka", TenantId::Default(), 4096, config)
            .has_value());
    // "kx" (A 2) still decodes, still refused.
    EXPECT_EQ(
        service_->PutStart(b.client.id, "kx", TenantId::Default(), 4096, config)
            .error(),
        ErrorCode::OBJECT_ALREADY_EXISTS);
    EXPECT_TRUE(service_->IsExpiredForTesting(a.client.id));
}

// G5, client-state.md 3.3: degraded (expired) until --client_delist_s; its
// last stripe ending does not end it (back, the same instance, it would
// rescan). A new instance at its disk endpoint delists it once it is a
// member of no stripe (their rebuilds need its registrations). Delisted, its
// local disk goes, as any client's.
TEST_F(EcRebuildTest, DelistedAtItsTimeOrByANewInstanceOnceItsStripesEnd) {
    for (bool new_instance : {false, true}) {
        SetUpStripe({.n = 3,
                     .live_ttl_s = 1,
                     .delist_s = new_instance ? kDefaultClientDelistSec : 3u});
        auto& a = hosts_[0].client;
        StopPinging(a.id);
        ASSERT_TRUE(WaitFor([&] {
            return service_->IsExpiredForTesting(a.id);
        })) << new_instance;
        if (new_instance) {
            // A's disk endpoint, another client id: A's disk was wiped.
            auto renewed = NewClient(a.endpoint);
            PingAlways(renewed.id);
            RegisterOnDisk(Host{renewed, ""}, "knew", 7, 0);
            // A member of the stripe still: kept for its rebuild.
            std::this_thread::sleep_for(1500ms);
            EXPECT_TRUE(service_->IsExpiredForTesting(a.id));
            EXPECT_EQ(DiskReplicas("ka").size(), 1u);
        }
        // Its only stripe ends.
        EXPECT_EQ(DiskReplicas("kfree").size(), 1u);
        Beat(hosts_[1].client, {GoneEvent(1)});
        bm_->Flush();
        if (!new_instance) {
            std::this_thread::sleep_for(1000ms);
            EXPECT_TRUE(service_->IsExpiredForTesting(a.id));
            EXPECT_TRUE(DiskMounted(a.id));
        }
        ASSERT_TRUE(WaitFor([&] {
            return !service_->IsExpiredForTesting(a.id);
        })) << new_instance;
        ASSERT_TRUE(WaitForUnmountCleanup(15s));
        EXPECT_FALSE(DiskMounted(a.id)) << new_instance;
        EXPECT_TRUE(DiskReplicas("ka").empty()) << new_instance;
        // Its replicas in no stripe, kept while it was expired, too.
        EXPECT_TRUE(DiskReplicas("kfree").empty()) << new_instance;
        bm_->Flush();
        const auto snap = Snap();
        EXPECT_TRUE(snap.degraded_clients.empty()) << new_instance;
        EXPECT_EQ(StripeIn(snap, stripe_), nullptr) << new_instance;
        StopPinger();
        bm_.reset();
        service_.reset();
        hosts_.clear();
    }
}

// 4.3, 15.8: a failover while A is down (its disk still mounted at the
// master, no report to the new leader): at the end of the resync A's member
// is taken as the parity's header says, the stripe is live and
// BatchGetReplicaListEc gives it. A back with another bucket 1 ends it; A
// expiring degrades it, and its rebuild goes to the parity with the members
// the header has.
TEST_F(EcRebuildTest, AFailoverWhileAMemberIsDownTrustsIt) {
    for (bool expires : {false, true}) {
        hosts_.clear();
        Start({.n = 6, .live_ttl_s = 1});
        hosts_.push_back(NewHost("10.0.0.1", 0x100000000));  // A, down
        hosts_.push_back(NewHost("10.0.0.2", 0x200000000));
        hosts_.push_back(NewHost("10.0.0.3", 0x300000000));  // P
        auto& a = hosts_[0];
        auto& b = hosts_[1];
        auto& p = hosts_[2];
        PutOnDisk(a, "ka", 1);
        PutOnDisk(b, "kb", 2);
        // The old leader's stripe {A 1, B 2}, its parity in P's bucket 5.
        EcParityHeader header;
        header.id = EcStripeId{0x1234, 7};
        for (const auto& [host, bucket] :
             {std::pair<const Host*, uint64_t>{&a, 1}, {&b, 2}}) {
            EcMember member;
            member.client_id = host->client.id;
            member.endpoint = host->client.endpoint;
            member.bucket_id = bucket;
            member.body_len = kBody;
            member.seal_tag = SealTag(bucket);
            member.meta_off_in_parity = 4096 * bucket;
            member.meta_len = kMetaLen;
            header.members.push_back(member);
        }
        header.parity_bucket_id = 5;
        header.parity_offset = 16384;
        header.parity_seal_tag = SealTag(5);
        header.xor_len = kBody;
        stripe_ = header.id;
        Probe({&b.client, &p.client});
        Report(b.client, {Bucket(2)});
        Report(p.client, {ParityBucket(5, header.id, SealTag(5), WallNow())},
               {header});
        ASSERT_TRUE(bm_->Resyncing()) << expires;
        EXPECT_EQ(StripeOfKey(Query({"ka"}), 0), kNoEcStripe) << expires;
        // The resync ends 20 s in without A's report (A not heard from).
        Pass({&b.client, &p.client}, 21s);
        ASSERT_FALSE(bm_->Resyncing()) << expires;
        auto snap = Snap();
        ASSERT_NE(StripeIn(snap, stripe_), nullptr) << expires;
        EXPECT_EQ(StripeIn(snap, stripe_)->state, "live") << expires;
        EXPECT_EQ(snap.trusted, (std::map<UUID, size_t>{{a.client.id, 1}}));
        auto reply = Query({"ka", "kb"});
        ASSERT_EQ(reply.stripes.size(), 1u) << expires;
        EXPECT_EQ(StripeOfKey(reply, 0), 0u) << expires;
        EXPECT_EQ(StripeOfKey(reply, 1), 0u) << expires;
        EXPECT_EQ(OwnMember(reply, 0), 0u) << expires;
        EXPECT_EQ(OwnMember(reply, 1), 1u) << expires;
        const auto& members = reply.stripes[0].members;
        ASSERT_EQ(members.size(), 3u) << expires;
        EXPECT_EQ(reply.peers.at(members[0].peer_idx), a.client.endpoint);
        EXPECT_EQ(members[0].bucket_id, 1u);
        EXPECT_EQ(members[0].seal_tag, SealTag(1));
        EXPECT_EQ(members[0].body_len, kBody);
        EXPECT_EQ(reply.peers.at(members[2].peer_idx), p.client.endpoint);
        EXPECT_EQ(members[2].bucket_id, 5u);
        EXPECT_EQ(members[2].offset, 16384u);
        if (!expires) {
            // A is back, its bucket 1 another one: the stripe ends, P
            // deletes the parity.
            EcBucketInfo other = Bucket(1);
            other.seal_tag = 0x99;
            Report(a.client, {other});
            snap = Snap();
            EXPECT_EQ(StripeIn(snap, stripe_), nullptr);
            EXPECT_EQ(snap.invalidated["member_gone"], 1u);
            EXPECT_TRUE(snap.trusted.empty());
            EXPECT_EQ(StripeOfKey(Query({"ka"}), 0), kNoEcStripe);
            size_t deletes = 0;
            for (const auto& task : TakeTasks(p.client)) {
                deletes +=
                    task.type == kEcTaskDeleteParity && task.stripe == stripe_;
            }
            EXPECT_EQ(deletes, 1u);
            continue;
        }
        // A expires at the master (its client TTL): degraded, its local
        // disk kept, its stripe decoded and rebuilt on P.
        StopPinging(a.client.id);
        ASSERT_TRUE(WaitFor(
            [&] { return service_->IsExpiredForTesting(a.client.id); }));
        // The client monitor degrades it at the bucket manager next.
        ASSERT_TRUE(WaitFor([&] {
            const auto now = Snap();
            const auto* stripe = StripeIn(now, stripe_);
            return stripe != nullptr && stripe->degraded;
        }));
        EXPECT_TRUE(DiskMounted(a.client.id));
        snap = Snap();
        ASSERT_NE(StripeIn(snap, stripe_), nullptr);
        EXPECT_EQ(StripeIn(snap, stripe_)->degraded_member, 0u);
        const auto tasks = TasksOf(p.client, kEcTaskRebuild);
        ASSERT_EQ(tasks.size(), 1u);
        EXPECT_EQ(tasks[0].stripe, stripe_);
        EXPECT_EQ(tasks[0].slot, 0u);
        ASSERT_EQ(tasks[0].members.size(), 3u);
        EXPECT_EQ(tasks[0].members[0].client_id, a.client.id);
        EXPECT_EQ(tasks[0].members[0].endpoint, a.client.endpoint);
        EXPECT_EQ(tasks[0].members[0].bucket_id, 1u);
        EXPECT_EQ(tasks[0].members[0].seal_tag, SealTag(1));
        EXPECT_EQ(tasks[0].members[0].meta_off_in_parity, 4096u);
        EXPECT_EQ(tasks[0].members[2].client_id, p.client.id);
        EXPECT_EQ(tasks[0].members[2].bucket_id, 5u);
        EXPECT_EQ(tasks[0].members[2].meta_off_in_parity, 4096u);
        // Its key still decoded meanwhile.
        reply = Query({"ka"});
        EXPECT_EQ(StripeOfKey(reply, 0), 0u);
    }
}

// R3 through BatchEvictDiskReplicaIfIdle: a group of B's in a degraded
// stripe to rebuild is kept (as read now), the stripe made urgent; another
// goes as before.
TEST_F(EcRebuildTest, EvictIfIdleKeepsMembersOfDegradedStripes) {
    SetUpStripe();
    auto& b = hosts_[1];
    PutOnDisk(b, "kb9", 9);
    bm_->DegradeClient(hosts_[0].client.id);
    // D runs the rebuild; make it queued again for the keep: the task fails.
    auto tasks = TasksOf(hosts_[3].client, kEcTaskRebuild);
    ASSERT_EQ(tasks.size(), 1u);
    std::this_thread::sleep_for(5ms);
    const auto answer = service_->BatchEvictDiskReplicaIfIdle(
        b.client.id, {"kb", "kb9"}, {1, 1}, /*min_idle_ms=*/1,
        TenantId::Default(), ReplicaType::LOCAL_DISK);
    ASSERT_EQ(answer.kept_idle_ms.size(), 2u);
    EXPECT_EQ(answer.kept_idle_ms[0], 0);
    EXPECT_EQ(answer.kept_idle_ms[1], -1);
    ASSERT_EQ(answer.results.size(), 2u);
    EXPECT_EQ(answer.results[0], ErrorCode::OK);
    EXPECT_EQ(DiskReplicas("kb").size(), 1u);
    EXPECT_TRUE(DiskReplicas("kb9").empty());
    // Without min_idle_ms the client keeps nothing: evicted.
    const auto none = service_->BatchEvictDiskReplicaIfIdle(
        b.client.id, {"kb"}, {1}, /*min_idle_ms=*/0, TenantId::Default(),
        ReplicaType::LOCAL_DISK);
    EXPECT_EQ(none.kept_idle_ms.at(0), -1);
    EXPECT_TRUE(DiskReplicas("kb").empty());
}

// 15.8, G7: ReplaceLocalDisk's three answers, the race, a call again.
TEST_F(EcRebuildTest, ReplaceLocalDiskMovesTheRebuiltKeysToP) {
    SetUpStripe();
    auto& a = hosts_[0];
    auto& d = hosts_[3];
    // "kboth": A 1 and D 60 (D wrote it too); "krace": A 1, deleted at A
    // and written again on D (D 70) meanwhile.
    PutOnDisk(a, "kboth", 1, 8192);
    RegisterOnDisk(d, "kboth", 60, 0);
    PutOnDisk(a, "krace", 1, 12288);
    ASSERT_TRUE(service_
                    ->EvictDiskReplica(a.client.id, "krace",
                                       TenantId::Default(),
                                       ReplicaType::LOCAL_DISK)
                    .has_value());
    RegisterOnDisk(d, "krace", 70, 0);
    bm_->DegradeClient(a.client.id);
    ASSERT_EQ(TasksOf(d.client, kEcTaskRebuild).size(), 1u);
    const int64_t a_used = UsedBytes(a.client.id);
    const int64_t d_used = UsedBytes(d.client.id);
    const auto items = std::vector<ReplaceLocalDiskItem>{
        {"ka", 4096, 50, 0},          {"ka2", 4096, 50, 4096},
        {"kboth", 4096, 50, 8192},    {"krace", 4096, 50, 12288},
        {"missing", 4096, 50, 16384}, {"kb", 4096, 50, 20480}};
    auto results = service_->ReplaceLocalDisk(
        Replace(d.client, a.client, 1, items), TenantId::Default());
    ASSERT_TRUE(results.has_value());
    EXPECT_EQ(*results,
              (std::vector<uint8_t>{kReplaceReplaced, kReplaceReplaced,
                                    kReplaceAlreadyOnCaller, kReplaceGone,
                                    kReplaceGone, kReplaceGone}));
    const DiskReplicaView on_d{d.client.id, d.client.endpoint,
                               PackDiskLocation(50, 0)};
    EXPECT_EQ(DiskReplicas("ka"), (std::vector<DiskReplicaView>{on_d}));
    EXPECT_EQ(DiskReplicas("kboth"),
              (std::vector<DiskReplicaView>{{d.client.id, d.client.endpoint,
                                             PackDiskLocation(50, 8192)}}));
    // The race (15.8): D's own copy of "krace" was overwritten by the
    // rebuild's put: it goes; the memory replica stays.
    EXPECT_TRUE(DiskReplicas("krace").empty());
    // "kb" is B's, not A's: untouched.
    EXPECT_EQ(DiskReplicas("kb").size(), 1u);
    EXPECT_EQ(DiskReplicas("kb")[0].owner, hosts_[1].client.id);
    // The usage moved (two keys) and went (kboth on A, krace on D).
    EXPECT_EQ(UsedBytes(a.client.id), a_used - 3 * 4096);
    EXPECT_EQ(UsedBytes(d.client.id), d_used + 2 * 4096 - 4096);
    // Again (a retry, a task given again): the same keys are D's: "already".
    auto again_items = items;
    again_items[0].new_offset = 65536;  // put elsewhere this time
    results = service_->ReplaceLocalDisk(
        Replace(d.client, a.client, 1, again_items), TenantId::Default());
    ASSERT_TRUE(results.has_value());
    EXPECT_EQ(*results, (std::vector<uint8_t>{
                            kReplaceAlreadyOnCaller, kReplaceAlreadyOnCaller,
                            kReplaceAlreadyOnCaller, kReplaceGone, kReplaceGone,
                            kReplaceGone}));
    EXPECT_EQ(DiskReplicas("ka")[0].disk_loc, PackDiskLocation(50, 65536));
    // A size that is not the value's: not it.
    results = service_->ReplaceLocalDisk(
        Replace(d.client, a.client, 1, {{"ka", 1234, 50, 0}}),
        TenantId::Default());
    EXPECT_EQ(*results, (std::vector<uint8_t>{kReplaceGone}));
    EXPECT_TRUE(DiskReplicas("ka").empty());  // P's copy: it deletes it
    // Not a rebuild given: refused, nothing answered gone.
    for (const auto& request :
         {Replace(hosts_[2].client, a.client, 1, {{"ka2", 4096, 50, 0}}),
          Replace(d.client, a.client, 2, {{"ka2", 4096, 50, 0}}),
          Replace(d.client, hosts_[1].client, 1, {{"ka2", 4096, 50, 0}})}) {
        EXPECT_EQ(
            service_->ReplaceLocalDisk(request, TenantId::Default()).error(),
            ErrorCode::INVALID_PARAMS);
    }
    EXPECT_EQ(DiskReplicas("ka2").size(), 1u);
}

// ReplaceLocalDisk over the RPC server: the signature the 2.0 client
// declares; EC off answers UNAVAILABLE_IN_CURRENT_MODE.
TEST(EcReplaceLocalDiskWireTest, SignatureAndEcOff) {
    static_assert(
        std::is_same_v<decltype(&WrappedMasterService::ReplaceLocalDisk),
                       tl::expected<std::vector<uint8_t>, ErrorCode> (
                           WrappedMasterService::*)(
                           const ReplaceLocalDiskRequest&)>);
    constexpr std::string_view kName =
        "mooncake::WrappedMasterService::ReplaceLocalDisk";
    EXPECT_EQ(
        coro_rpc::get_func_name<&WrappedMasterService::ReplaceLocalDisk>(),
        kName);
    MasterServiceConfig config;
    config.enable_offload = true;
    MasterService service(config);
    ReplaceLocalDiskRequest request;
    request.client_id = generate_uuid();
    EXPECT_EQ(service.ReplaceLocalDisk(request, TenantId::Default()).error(),
              ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
}

// ---------------------------------------------------------------------------
// Simple HA: a leader runs a bucket manager, a new one each term; a standby
// none.
// ---------------------------------------------------------------------------

TEST_F(EcBucketManagerTest, LeadershipStartsAndStopsTheBucketManager) {
    const auto config =
        MasterServiceConfig::builder()
            .set_default_kv_lease_ttl(50)
            .set_enable_simple_ha(true)
            .set_simple_ha_wal_slots(1024)
            .set_enable_offload(true)
            .set_cross_host_replica_mode(CrossHostReplicaMode::MEM1_SSD_EC)
            .set_ec_max_stripe_width(6)
            .build();
    MasterService node(config);
    ASSERT_TRUE(node.IsEcMode());
    EXPECT_EQ(node.EcBucketManagerForTesting(), nullptr);
    EcHeartbeatRequest request;
    request.client_id = generate_uuid();
    request.rpc_endpoint = "10.0.0.1:50052";
    EXPECT_EQ(node.EcHeartbeat(request).error(),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    ASSERT_TRUE(node.StartSimpleHALeader("term-1"));
    const auto first = node.EcBucketManagerForTesting();
    ASSERT_NE(first, nullptr);
    auto reply = node.EcHeartbeat(request);
    ASSERT_TRUE(reply.has_value());
    EXPECT_TRUE(reply->enabled);
    EXPECT_EQ(reply->ec_epoch, first->epoch());

    node.StopSimpleHALeader(/*move_drain=*/true);
    EXPECT_EQ(node.EcBucketManagerForTesting(), nullptr);
    EXPECT_EQ(first->Heartbeat(request).error(),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    ASSERT_TRUE(node.StartSimpleHALeader("term-2"));
    const auto second = node.EcBucketManagerForTesting();
    ASSERT_NE(second, nullptr);
    EXPECT_NE(second->epoch(), first->epoch());
    reply = node.EcHeartbeat(request);
    ASSERT_TRUE(reply.has_value());
    EXPECT_EQ(reply->ec_epoch, second->epoch());
    EXPECT_TRUE(reply->need_full);

    // A leader from its start.
    auto leader_config = config;
    leader_config.simple_ha_incarnation = "leader";
    MasterService leader(leader_config);
    EXPECT_NE(leader.EcBucketManagerForTesting(), nullptr);
}

// ---------------------------------------------------------------------------
// 15.7: the wire.
// ---------------------------------------------------------------------------

TEST(EcHeartbeatWireTest, TypesAreWrittenAsSection157Says) {
    EcHeartbeatRequest request;
    request.client_id = UUID{1, 2};
    request.rpc_endpoint = "10.0.0.1:50052";
    request.ec_epoch_seen = 3;
    request.full = true;
    request.page = 4;
    request.pages = 5;
    EcEvent event;
    event.type = kEcEventSealed;
    event.bucket = EcBucketInfo{6, 7, 8, 9, 10, true, EcStripeId{11, 12}, 13};
    request.events = {event};
    EcMember member{UUID{14, 15}, "10.0.0.2:50052", 16, 17, 18, 19, 20};
    EcParityHeader header{EcStripeId{21, 22}, {member}, 23, 24, 25, 26};
    request.results = {EcTaskResult{27, -28, header, {29, 30}}};
    request.parities = {header};

    ec_wire_copy::EcHeartbeatRequest copy;
    copy.client_id = {1, 2};
    copy.rpc_endpoint = "10.0.0.1:50052";
    copy.ec_epoch_seen = 3;
    copy.full = true;
    copy.page = 4;
    copy.pages = 5;
    ec_wire_copy::EcEvent copy_event{kEcEventSealed,
                                     {6, 7, 8, 9, 10, true, {11, 12}, 13}};
    copy.events = {copy_event};
    ec_wire_copy::EcMember copy_member{
        {14, 15}, "10.0.0.2:50052", 16, 17, 18, 19, 20};
    ec_wire_copy::EcParityHeader copy_header{
        {21, 22}, {copy_member}, 23, 24, 25, 26};
    copy.results = {ec_wire_copy::EcTaskResult{27, -28, copy_header, {29, 30}}};
    copy.parities = {copy_header};
    EXPECT_EQ(Bytes(request), Bytes(copy));

    EcHeartbeatResponse response;
    response.enabled = true;
    response.ec_epoch = 31;
    response.need_full = true;
    response.more_tasks = true;
    response.tasks = {
        EcTask{32, kEcTaskEncode, EcStripeId{33, 34}, {member}, 35, 36, 37}};
    response.degraded = {EcStripeId{38, 39}};
    ec_wire_copy::EcHeartbeatResponse copy_response{
        true,
        31,
        true,
        true,
        {ec_wire_copy::EcTask{
            32, kEcTaskEncode, {33, 34}, {copy_member}, 35, 36, 37}},
        {{38, 39}}};
    EXPECT_EQ(Bytes(response), Bytes(copy_response));

    auto read = struct_pack::deserialize<EcHeartbeatRequest>(Bytes(request));
    ASSERT_TRUE(read.has_value());
    EXPECT_EQ(read->events.at(0).bucket.parity_of, (EcStripeId{11, 12}));
    EXPECT_EQ(read->results.at(0).parity.members.at(0).endpoint,
              "10.0.0.2:50052");
    EXPECT_EQ(read->parities.at(0).xor_len, 26u);
    EXPECT_EQ(kEcEventGone, 2);
    EXPECT_EQ(kEcTaskRebuild, 2);
    EXPECT_EQ(kEcTaskDeleteParity, 3);
    EXPECT_EQ(kEcTaskDeleteBucket, 4);
}

// The RPCs are found by the MD5 of their qualified names, which 2.0 clients
// declare as well (15.2 M6).
TEST(EcHeartbeatWireTest, RpcIdsAreTheQualifiedNames) {
    // The very signatures the 2.0 client declares (legacy_master/wire.h):
    // coro_rpc packs the parameters without their references, and checks
    // the type of the result.
    static_assert(std::is_same_v<decltype(&WrappedMasterService::EcHeartbeat),
                                 tl::expected<EcHeartbeatResponse, ErrorCode> (
                                     WrappedMasterService::*)(
                                     const EcHeartbeatRequest&)>);
    static_assert(std::is_same_v<decltype(&WrappedMasterService::EcStripeIdle),
                                 tl::expected<std::vector<int64_t>, ErrorCode> (
                                     WrappedMasterService::*)(
                                     const std::vector<EcStripeId>&)>);
    constexpr std::string_view kHeartbeat =
        "mooncake::WrappedMasterService::EcHeartbeat";
    constexpr std::string_view kIdle =
        "mooncake::WrappedMasterService::EcStripeIdle";
    EXPECT_EQ(coro_rpc::get_func_name<&WrappedMasterService::EcHeartbeat>(),
              kHeartbeat);
    EXPECT_EQ(coro_rpc::get_func_name<&WrappedMasterService::EcStripeIdle>(),
              kIdle);
    EXPECT_EQ(coro_rpc::func_id<&WrappedMasterService::EcHeartbeat>(),
              struct_pack::MD5::MD5Hash32Constexpr(kHeartbeat.data(),
                                                   kHeartbeat.size()));
    EXPECT_EQ(coro_rpc::func_id<&WrappedMasterService::EcStripeIdle>(),
              struct_pack::MD5::MD5Hash32Constexpr(kIdle.data(), kIdle.size()));
}

// EcHeartbeat and EcStripeIdle over the RPC server.
TEST_F(EcBucketManagerTest, ServedOverRpc) {
    WrappedMasterServiceConfig wrapped_config;
    wrapped_config.default_kv_lease_ttl = 1000;
    wrapped_config.enable_metric_reporting = false;
    wrapped_config.enable_offload = true;
    wrapped_config.client_live_ttl_sec = 600;
    wrapped_config.cross_host_replica_mode = CrossHostReplicaMode::MEM1_SSD_EC;
    wrapped_config.ec_max_stripe_width = 4;
    auto wrapped = std::make_shared<WrappedMasterService>(wrapped_config);
    auto& service = wrapped->GetMasterService();
    ASSERT_TRUE(service.IsEcMode());
    const auto bucket_manager = service.EcBucketManagerForTesting();
    ASSERT_NE(bucket_manager, nullptr);

    const int port = getFreeTcpPort();
    coro_rpc::coro_rpc_server server(/*thread_num=*/1, port, "127.0.0.1",
                                     std::chrono::seconds(0),
                                     /*tcp_no_delay=*/true);
    RegisterRpcService(server, *wrapped);
    ASSERT_FALSE(server.async_start().hasResult());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    coro_rpc::coro_rpc_client client;
    ASSERT_FALSE(async_simple::coro::syncAwait(
        client.connect("127.0.0.1", std::to_string(port))));

    EcHeartbeatRequest request;
    request.client_id = generate_uuid();
    request.rpc_endpoint = "10.0.0.1:50052";
    auto reply = async_simple::coro::syncAwait(
        client.call<&WrappedMasterService::EcHeartbeat>(request));
    ASSERT_TRUE(reply.has_value()) << reply.error().msg;
    ASSERT_TRUE(reply->has_value());
    EXPECT_TRUE((*reply)->enabled);
    EXPECT_EQ((*reply)->ec_epoch, bucket_manager->epoch());
    EXPECT_TRUE((*reply)->need_full);
    // Pages that do not add up: the error on the wire.
    request.full = true;
    request.page = 1;
    request.pages = 1;
    reply = async_simple::coro::syncAwait(
        client.call<&WrappedMasterService::EcHeartbeat>(request));
    ASSERT_TRUE(reply.has_value());
    ASSERT_FALSE(reply->has_value());
    EXPECT_EQ(reply->error(), ErrorCode::INVALID_PARAMS);

    auto idle = async_simple::coro::syncAwait(
        client.call<&WrappedMasterService::EcStripeIdle>(
            std::vector<EcStripeId>{{1, 2}, {3, 4}}));
    ASSERT_TRUE(idle.has_value()) << idle.error().msg;
    ASSERT_TRUE(idle->has_value());
    EXPECT_EQ(**idle, (std::vector<int64_t>{-1, -1}));
    server.stop();
}

// ---------------------------------------------------------------------------
// Threads: RPC threads, BGRL-like readers and the bucket manager's thread at
// once (TSan).
// ---------------------------------------------------------------------------

TEST_F(EcBucketManagerTest, ConcurrentCallsAndReads) {
    Start({.n = 2});
    auto clients = NewClients(8);
    Probe(All(clients));
    ReportEmpty(All(clients));
    std::atomic<bool> stop{false};
    std::vector<std::thread> readers;
    for (int r = 0; r < 4; ++r) {
        readers.emplace_back([&, r] {
            std::mt19937_64 random(r);
            const uint32_t minute = static_cast<uint32_t>(WallNow() / 60000);
            while (!stop.load()) {
                const auto& owner = clients[random() % clients.size()];
                bm_->TouchBucket(owner.id,
                                 static_cast<uint32_t>(1 + random() % 64),
                                 minute + static_cast<uint32_t>(random() % 3));
                std::vector<EcStripeId> ids;
                for (int i = 0; i < 8; ++i) {
                    ids.push_back(EcStripeId{bm_->epoch(), 1 + random() % 64});
                }
                (void)service_->EcStripeIdle(ids);
                std::this_thread::yield();
            }
        });
    }
    // Two writers (RPC threads), four clients each: seal, encode, evict.
    std::vector<std::thread> writers;
    for (int w = 0; w < 2; ++w) {
        writers.emplace_back([&, w] {
            std::mt19937_64 random(100 + w);
            std::map<size_t, uint64_t> next_bucket;
            uint64_t next_parity = 1000;
            for (int round = 0; round < 60; ++round) {
                for (size_t i = w; i < clients.size(); i += 2) {
                    FakeClient& client = clients[i];
                    EcHeartbeatRequest request = Request(client);
                    const uint64_t bucket = 1 + next_bucket[i]++ % 64;
                    request.events.push_back(
                        SealedEvent(Bucket(bucket, kBody + random() % 4096)));
                    if (random() % 4 == 0 && bucket > 2) {
                        request.events.push_back(GoneEvent(bucket - 2));
                    }
                    auto reply = service_->EcHeartbeat(request);
                    if (!reply) continue;
                    std::vector<EcTaskResult> results;
                    std::vector<EcEvent> events;
                    for (const auto& task : reply->tasks) {
                        if (task.type == kEcTaskEncode) {
                            const uint64_t parity = next_parity++;
                            events.push_back(SealedEvent(ParityBucket(
                                parity, task.stripe, SealTag(parity))));
                            results.push_back(Encoded(task, parity));
                        } else {
                            EcTaskResult done;
                            done.task_id = task.task_id;
                            results.push_back(done);
                        }
                    }
                    if (!results.empty()) {
                        EcHeartbeatRequest answer = Request(client);
                        answer.events = std::move(events);
                        answer.results = std::move(results);
                        (void)service_->EcHeartbeat(answer);
                    }
                }
                // Let the bucket manager's thread catch up periodically so
                // tight loops on low-core runners do not finish before any
                // encode task is issued.
                if (w == 0 && round % 10 == 9) {
                    bm_->Flush();
                }
            }
        });
    }
    for (auto& writer : writers) writer.join();
    stop = true;
    for (auto& reader : readers) reader.join();
    bm_->Flush();
    auto snap = Snap();
    EXPECT_GT(snap.encode_issued, 0u);
    EXPECT_GT(snap.encode_done, 0u);
    ExpectDomainsApart(snap);
    size_t live = 0;
    for (const auto& stripe : snap.stripes) live += stripe.state == "live";
    EXPECT_GT(live + snap.invalidated["member_gone"], 0u);
}

}  // namespace test
}  // namespace mooncake
