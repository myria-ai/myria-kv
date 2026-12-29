// Scenarios of the 2026-11-04/05 incidents that need the RPC layer: the
// master's handlers are synchronous, so coro_rpc runs each on the I/O thread
// its connection is bound to, and every other connection bound to that
// thread waits for it.

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <async_simple/coro/SyncAwait.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "master_client.h"
#include "master_metric_manager.h"
#include "rpc_service.h"
#include "test_server_helpers.h"
#include "types.h"

namespace mooncake {
namespace {

using Clock = std::chrono::steady_clock;

int64_t ElapsedMs(Clock::time_point start) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() -
                                                                 start)
        .count();
}

// Pings the master from its own connection every few milliseconds and keeps
// the longest round trip.
class Pinger {
   public:
    explicit Pinger(const std::string& master_address)
        : client_(generate_uuid()) {
        connected_ = client_.Connect(master_address) == ErrorCode::OK;
    }
    ~Pinger() { Stop(); }

    bool connected() const { return connected_; }

    void Start() {
        thread_ = std::thread([this] {
            while (!stop_.load()) {
                const auto start = Clock::now();
                const auto ping = client_.Ping();
                const int64_t ms = ElapsedMs(start);
                if (!ping.has_value()) {
                    failures_.fetch_add(1);
                }
                int64_t longest = longest_ms_.load();
                while (ms > longest &&
                       !longest_ms_.compare_exchange_weak(longest, ms)) {
                }
                pings_.fetch_add(1);
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        });
    }

    void Stop() {
        stop_.store(true);
        if (thread_.joinable()) {
            thread_.join();
        }
    }

    int64_t longest_ms() const { return longest_ms_.load(); }
    int64_t pings() const { return pings_.load(); }
    int64_t failures() const { return failures_.load(); }

   private:
    MasterClient client_;
    bool connected_{false};
    std::thread thread_;
    std::atomic<bool> stop_{false};
    std::atomic<int64_t> longest_ms_{0};
    std::atomic<int64_t> pings_{0};
    std::atomic<int64_t> failures_{0};
};

// Counts the log lines that contain `needle`.
class LogLineCounter : public google::LogSink {
   public:
    explicit LogLineCounter(std::string needle) : needle_(std::move(needle)) {
        google::AddLogSink(this);
    }
    ~LogLineCounter() override { google::RemoveLogSink(this); }

    void send(google::LogSeverity, const char*, const char*, int,
              const struct ::tm*, const char* message,
              size_t message_len) override {
        if (std::string_view(message, message_len).find(needle_) !=
            std::string_view::npos) {
            count_.fetch_add(1);
        }
    }

    int64_t count() const { return count_.load(); }

   private:
    const std::string needle_;
    std::atomic<int64_t> count_{0};
};

class MasterRpcScenarioTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        google::InitGoogleLogging("MasterRpcScenarioTest");
        FLAGS_logtostderr = true;
    }
    static void TearDownTestSuite() { google::ShutdownGoogleLogging(); }

    // One I/O thread: every connection shares it, as the connections bound to
    // one of the 32 I/O threads did in production.
    static InProcMasterConfig OneIoThreadConfig() {
        return InProcMasterConfigBuilder()
            .set_enable_offload(true)
            .set_rpc_thread_num(1)
            .set_client_live_ttl_sec(3600)
            .build();
    }

    // `count` keys held only on `owner`'s local disk, registered as a
    // restarted client's rescan does.
    static std::vector<std::string> RegisterDiskKeys(
        WrappedMasterService& service, const UUID& owner,
        const std::string& prefix, size_t count) {
        constexpr size_t kBatch = 10'000;
        std::vector<std::string> keys;
        keys.reserve(count);
        for (size_t begin = 0; begin < count; begin += kBatch) {
            std::vector<OffloadTaskItem> tasks;
            std::vector<StorageObjectMetadata> metadatas;
            for (size_t i = begin; i < std::min(count, begin + kBatch); ++i) {
                keys.push_back(prefix + std::to_string(i));
                tasks.push_back(OffloadTaskItem{
                    .tenant_id = "default", .key = keys.back(), .size = 1024});
                StorageObjectMetadata metadata;
                metadata.data_size = 1024;
                metadata.transport_endpoint = "127.0.0.1:1";
                metadatas.push_back(metadata);
            }
            EXPECT_TRUE(service.GetMasterService()
                            .NotifyOffloadSuccess(owner, tasks, metadatas)
                            .has_value());
        }
        return keys;
    }

    // Whether the master still lists any of `keys` (a sample is enough: the
    // eviction thread removes a request's keys shard by shard).
    static bool AnyListed(WrappedMasterService& service,
                          const std::vector<std::string>& keys) {
        for (size_t i = 0; i < keys.size(); i += 997) {
            if (service.GetReplicaList(keys[i]).has_value()) {
                return true;
            }
        }
        return service.GetReplicaList(keys.back()).has_value();
    }

    static bool WaitUntilNoneListed(WrappedMasterService& service,
                                    const std::vector<std::string>& keys) {
        const auto deadline = Clock::now() + std::chrono::seconds(120);
        while (AnyListed(service, keys)) {
            if (Clock::now() >= deadline) {
                return false;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        return true;
    }
};

class BatchExistRpcScenarioTest
    : public MasterRpcScenarioTest,
      public ::testing::WithParamInterface<std::optional<uint32_t>> {};

TEST_P(BatchExistRpcScenarioTest, OffloadsAboveInlineLimit) {
    using async_simple::coro::syncAwait;
    using namespace std::chrono_literals;
    testing::InProcMaster master;
    auto config = OneIoThreadConfig();
    config.batch_exist_max_inline_keys = GetParam();
    ASSERT_TRUE(master.Start(config));
    auto& service = *master.service();
    const UUID owner = generate_uuid();
    ASSERT_TRUE(service.MountLocalDiskSegment(owner, true).has_value());
    const auto stored = RegisterDiskKeys(service, owner, "batch-exist-rpc-", 1);
    const std::string tenant = "default";
    const auto port = std::to_string(master.rpc_port());
    coro_rpc::coro_rpc_client query;
    ASSERT_FALSE(syncAwait(query.connect("127.0.0.1", port)));
    const size_t inline_limit = GetParam().value_or(512);
    std::vector<std::string> keys(inline_limit, stored.front());
    keys.back() = "absent";
    auto shared = service.GetMasterService().HoldSnapshotSharedForTesting();
    auto* snapshot_mutex = shared.mutex();
    shared.unlock();
    auto& metrics = MasterMetricManager::instance();
    for (const bool expect_background : {false, true}) {
        if (expect_background) {
            keys.push_back(stored.front());
        }
        SCOPED_TRACE(keys.size());
        coro_rpc::coro_rpc_client probe;
        ASSERT_FALSE(syncAwait(probe.connect("127.0.0.1", port)));
        std::unique_lock snapshot_lock(*snapshot_mutex);
        const auto requests = metrics.get_batch_exist_key_requests();
        auto lookup = std::async(std::launch::async, [&] {
            return syncAwait(
                query.call_for<&WrappedMasterService::BatchExistKey>(10s, keys,
                                                                     tenant));
        });
        const auto deadline = Clock::now() + 3s;
        while (metrics.get_batch_exist_key_requests() == requests &&
               Clock::now() < deadline) {
            std::this_thread::sleep_for(1ms);
        }
        EXPECT_GT(metrics.get_batch_exist_key_requests(), requests);
        auto ready =
            syncAwait(probe.call_for<&WrappedMasterService::ServiceReady>(2s));
        EXPECT_EQ(ready.has_value(), expect_background);
        EXPECT_EQ(lookup.wait_for(0ms), std::future_status::timeout);
        snapshot_lock.unlock();
        auto result = lookup.get();
        ASSERT_TRUE(result.has_value());
        ASSERT_EQ(result->size(), keys.size());
        for (size_t index = 0; index < keys.size(); ++index) {
            ASSERT_TRUE((*result)[index].has_value());
            EXPECT_EQ(*(*result)[index], keys[index] == stored.front());
        }
    }
}

INSTANTIATE_TEST_SUITE_P(InlineLimits, BatchExistRpcScenarioTest,
                         ::testing::Values(std::optional<uint32_t>{},
                                           std::optional<uint32_t>{8}));

// A BatchExistKey call from its own connection, answered in the background.
auto CallBatchExist(coro_rpc::coro_rpc_client& client,
                    const std::vector<std::string>& keys) {
    return async_simple::coro::syncAwait(
        client.call_for<&WrappedMasterService::BatchExistKey>(
            std::chrono::seconds(10), keys, std::string("default")));
}
using BatchExistRpcResult = decltype(CallBatchExist(
    std::declval<coro_rpc::coro_rpc_client&>(), std::vector<std::string>{}));

struct PendingBatchExist {
    std::unique_ptr<coro_rpc::coro_rpc_client> client;
    // Declared after the client: waits for the call before it goes.
    std::future<BatchExistRpcResult> result;
};

PendingBatchExist StartBatchExist(const std::string& port,
                                  std::vector<std::string> keys) {
    PendingBatchExist call{std::make_unique<coro_rpc::coro_rpc_client>(), {}};
    EXPECT_FALSE(
        async_simple::coro::syncAwait(call.client->connect("127.0.0.1", port)));
    call.result = std::async(std::launch::async, [client = call.client.get(),
                                                  keys = std::move(keys)] {
        return CallBatchExist(*client, keys);
    });
    return call;
}

template <typename Pred>
bool WaitUntil(Pred pred) {
    const auto deadline = Clock::now() + std::chrono::seconds(5);
    while (!pred()) {
        if (Clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return true;
}

void ExpectEveryKey(const BatchExistRpcResult& result, size_t keys,
                    ErrorCode error) {
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result->size(), keys);
    for (const auto& item : *result) {
        ASSERT_FALSE(item.has_value());
        EXPECT_EQ(item.error(), error);
    }
}

void ExpectFound(const BatchExistRpcResult& result) {
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result->size(), 1u);
    ASSERT_TRUE(result->front().has_value());
    EXPECT_TRUE(*result->front());
}

// Every nonempty batch goes to the workers (batch_exist_max_inline_keys = 0);
// with the snapshot lock held exclusively, the two workers block in their
// lookups and the next batches stay queued.
class BatchExistQueueTest : public MasterRpcScenarioTest {
   protected:
    void StartMaster(uint32_t queue_timeout_ms) {
        auto config = OneIoThreadConfig();
        config.batch_exist_max_inline_keys = 0;
        config.batch_exist_queue_timeout_ms = queue_timeout_ms;
        ASSERT_TRUE(master_.Start(config));
        service_ = master_.service().get();
        const UUID owner = generate_uuid();
        ASSERT_TRUE(service_->MountLocalDiskSegment(owner, true).has_value());
        keys_ = RegisterDiskKeys(*service_, owner, "batch-exist-queue-", 1);
        port_ = std::to_string(master_.rpc_port());
        auto shared =
            service_->GetMasterService().HoldSnapshotSharedForTesting();
        snapshot_mutex_ = shared.mutex();
    }

    // Starts two lookups that block on the snapshot lock.
    void BlockWorkers() {
        snapshot_lock_ = std::unique_lock(*snapshot_mutex_);
        for (int i = 0; i < 2; ++i) {
            running_.push_back(StartBatchExist(port_, keys_));
        }
        ASSERT_TRUE(WaitUntil([&] {
            return service_->RunningBatchExistRequestsForTesting() == 2 &&
                   service_->QueuedBatchExistRequestsForTesting() == 0;
        }));
    }

    PendingBatchExist Queue() {
        const size_t queued = service_->QueuedBatchExistRequestsForTesting();
        auto call = StartBatchExist(port_, keys_);
        EXPECT_TRUE(WaitUntil([&] {
            return service_->QueuedBatchExistRequestsForTesting() == queued + 1;
        }));
        return call;
    }

    void ReleaseWorkersAndExpectFound() {
        snapshot_lock_.unlock();
        for (auto& call : running_) {
            ExpectFound(call.result.get());
        }
        running_.clear();
    }

    testing::InProcMaster master_;
    WrappedMasterService* service_ = nullptr;
    std::vector<std::string> keys_;
    std::string port_;
    std::shared_mutex* snapshot_mutex_ = nullptr;
    std::vector<PendingBatchExist> running_;
    // Declared last: released first on a failed test, so the calls end.
    std::unique_lock<std::shared_mutex> snapshot_lock_;
};

TEST_F(BatchExistQueueTest, RefusesBatchesBeyondTheQueueBound) {
    ASSERT_NO_FATAL_FAILURE(StartMaster(0));
    ASSERT_NO_FATAL_FAILURE(BlockWorkers());
    std::vector<PendingBatchExist> queued;
    for (int i = 0; i < 16; ++i) {
        queued.push_back(Queue());
    }
    auto& metrics = MasterMetricManager::instance();
    const auto rejected = metrics.get_batch_exist_key_rejected("queue_full");
    // Answered at once, while the lookups still wait for the lock.
    ExpectEveryKey(StartBatchExist(port_, keys_).result.get(), 1,
                   ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
    EXPECT_EQ(metrics.get_batch_exist_key_rejected("queue_full"), rejected + 1);
    ReleaseWorkersAndExpectFound();
    for (auto& call : queued) {
        ExpectFound(call.result.get());
    }
}

TEST_F(BatchExistQueueTest, RefusesBatchesQueuedPastTheTimeout) {
    ASSERT_NO_FATAL_FAILURE(StartMaster(250));
    ASSERT_NO_FATAL_FAILURE(BlockWorkers());
    auto stale = Queue();
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    auto& metrics = MasterMetricManager::instance();
    const auto rejected = metrics.get_batch_exist_key_rejected("queue_timeout");
    // The running lookups started in time and finish.
    ReleaseWorkersAndExpectFound();
    ExpectEveryKey(stale.result.get(), 1,
                   ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
    EXPECT_EQ(metrics.get_batch_exist_key_rejected("queue_timeout"),
              rejected + 1);
    // A batch that does not wait is looked up.
    ExpectFound(StartBatchExist(port_, keys_).result.get());
}

// A Simple HA demotion refuses the queued batches before the client RPC
// listener stops: they hold its connections.
TEST_F(BatchExistQueueTest, RefuseAnswersQueuedAndWaitsForRunning) {
    ASSERT_NO_FATAL_FAILURE(StartMaster(0));
    ASSERT_NO_FATAL_FAILURE(BlockWorkers());
    auto queued = Queue();
    auto& metrics = MasterMetricManager::instance();
    const auto rejected = metrics.get_batch_exist_key_rejected("not_serving");
    auto refuse = std::async(std::launch::async,
                             [&] { service_->RefuseBatchExistRequests(); });
    ExpectEveryKey(queued.result.get(), 1,
                   ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    // It returns only once the running lookups have answered.
    EXPECT_EQ(refuse.wait_for(std::chrono::milliseconds(200)),
              std::future_status::timeout);
    ExpectEveryKey(StartBatchExist(port_, keys_).result.get(), 1,
                   ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(metrics.get_batch_exist_key_rejected("not_serving"),
              rejected + 2);
    snapshot_lock_.unlock();
    for (auto& call : running_) {
        ExpectEveryKey(call.result.get(), 1,
                       ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    running_.clear();
    refuse.get();
    EXPECT_EQ(service_->QueuedBatchExistRequestsForTesting(), 0u);
    service_->AcceptBatchExistRequests();
    ExpectFound(StartBatchExist(port_, keys_).result.get());
}

// A watermark eviction reports about 500 K keys in one BatchEvictDiskReplica.
// Removing them in the handler held its I/O thread for seconds (10-30 s next
// to a memory eviction round in production), and the pings bound to that
// thread waited: client expiries (P0-1), dummy mappings dropped (P0-4),
// 10 s prefill stalls (P1-3). The eviction thread removes the keys now; the
// I/O thread only receives the request and sends the answer, once the keys
// are removed.
TEST_F(MasterRpcScenarioTest, LargeDiskEvictionDoesNotStallPingsOnItsIoThread) {
    testing::InProcMaster master;
    ASSERT_TRUE(master.Start(OneIoThreadConfig()));
    auto& service = *master.service();
    const UUID owner = generate_uuid();
    ASSERT_TRUE(service.MountLocalDiskSegment(owner, true).has_value());
    constexpr size_t kKeys = 500'000;
    const auto keys = RegisterDiskKeys(service, owner, "evicted-", kKeys);
    ASSERT_EQ(keys.size(), kKeys);

    MasterClient evicting(owner);
    ASSERT_EQ(evicting.Connect(master.master_address()), ErrorCode::OK);
    Pinger pinger(master.master_address());
    ASSERT_TRUE(pinger.connected());
    pinger.Start();
    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    const auto start = Clock::now();
    const auto results =
        evicting.BatchEvictDiskReplica(keys, ReplicaType::LOCAL_DISK);
    const int64_t call_ms = ElapsedMs(start);
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    pinger.Stop();

    ASSERT_EQ(results.size(), kKeys);
    size_t failed = 0;
    for (const auto& result : results) {
        failed += !result.has_value();
    }
    EXPECT_EQ(failed, 0u);
    EXPECT_GT(pinger.pings(), 10);
    EXPECT_EQ(pinger.failures(), 0);
    // Receiving 500 K keys and sending their answers holds the I/O thread
    // for under a second (about 800 ms in a Debug build). Removing them in
    // the handler held it for 15 s, and the pings behind it timed out after
    // 5 s.
    EXPECT_LT(pinger.longest_ms(), 2000)
        << "a ping waited " << pinger.longest_ms()
        << " ms behind the eviction; the call took " << call_ms << " ms";
    LOG(INFO) << "BatchEvictDiskReplica of " << kKeys << " keys: call "
              << call_ms << " ms, longest ping " << pinger.longest_ms()
              << " ms over " << pinger.pings() << " pings";

    // Answered once removed.
    EXPECT_FALSE(AnyListed(service, keys));
}

// A client whose eviction call timed out sends the same keys again; the
// master has removed them by then. The retry is harmless and leaves one log
// line, where the master used to log one or two lines per key (148 330 lines
// in one second under heavy production load).
TEST_F(MasterRpcScenarioTest, RetriedDiskEvictionLogsOneLine) {
    testing::InProcMaster master;
    ASSERT_TRUE(master.Start(OneIoThreadConfig()));
    auto& service = *master.service();
    const UUID owner = generate_uuid();
    ASSERT_TRUE(service.MountLocalDiskSegment(owner, true).has_value());
    constexpr size_t kKeys = 100'000;
    const auto keys = RegisterDiskKeys(service, owner, "retried-", kKeys);

    MasterClient evicting(owner);
    ASSERT_EQ(evicting.Connect(master.master_address()), ErrorCode::OK);
    for (const auto& result :
         evicting.BatchEvictDiskReplica(keys, ReplicaType::LOCAL_DISK)) {
        ASSERT_TRUE(result.has_value());
    }
    ASSERT_TRUE(WaitUntilNoneListed(service, keys));

    LogLineCounter per_key_not_found("object_not_found_for_eviction");
    LogLineCounter per_key_failure("BatchEvictDiskReplica failed for key");
    LogLineCounter summaries("BatchEvictDiskReplica done");
    const auto retry =
        evicting.BatchEvictDiskReplica(keys, ReplicaType::LOCAL_DISK);
    ASSERT_EQ(retry.size(), kKeys);
    size_t refused = 0;
    for (const auto& result : retry) {
        // Unknown keys count as evicted: the client deletes its files.
        refused += !result.has_value() &&
                   result.error() != ErrorCode::OBJECT_NOT_FOUND;
    }
    EXPECT_EQ(refused, 0u);
    const auto deadline = Clock::now() + std::chrono::seconds(60);
    while (summaries.count() == 0 && Clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    EXPECT_EQ(summaries.count(), 1);
    EXPECT_EQ(per_key_not_found.count(), 0);
    EXPECT_EQ(per_key_failure.count(), 0);
}

// A restarted client registers the files of its disk again under its new
// id, in batches, while the master still holds them under the old id (P0-A
// replaces the old replica). The eviction thread registers each batch; the
// I/O thread of the client's connection only receives it. Before, the batch
// was registered on that I/O thread, and a ping bound to it waited for the
// batch in progress: about 1 s per 20 K keys in a Debug build.
TEST_F(MasterRpcScenarioTest, RescanAfterARestartDoesNotStallPings) {
    testing::InProcMaster master;
    ASSERT_TRUE(master.Start(OneIoThreadConfig()));
    auto& service = *master.service();
    const UUID old_id = generate_uuid();
    const UUID new_id = generate_uuid();
    ASSERT_TRUE(service.MountLocalDiskSegment(old_id, true).has_value());
    constexpr size_t kKeys = 200'000;
    const auto keys = RegisterDiskKeys(service, old_id, "rescanned-", kKeys);

    MasterClient rescanning(new_id);
    ASSERT_EQ(rescanning.Connect(master.master_address()), ErrorCode::OK);
    ASSERT_TRUE(rescanning.MountLocalDiskSegment(new_id, true).has_value());
    Pinger pinger(master.master_address());
    ASSERT_TRUE(pinger.connected());
    pinger.Start();
    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    constexpr size_t kBatch = 20'000;
    int64_t longest_batch_ms = 0;
    const auto start = Clock::now();
    for (size_t begin = 0; begin < kKeys; begin += kBatch) {
        std::vector<OffloadTaskItem> tasks;
        std::vector<StorageObjectMetadata> metadatas;
        for (size_t i = begin; i < begin + kBatch; ++i) {
            tasks.push_back(OffloadTaskItem{
                .tenant_id = "default", .key = keys[i], .size = 1024});
            StorageObjectMetadata metadata;
            metadata.data_size = 1024;
            metadata.transport_endpoint = "127.0.0.1:2";
            metadatas.push_back(metadata);
        }
        const auto batch_start = Clock::now();
        ASSERT_TRUE(rescanning.NotifyOffloadSuccess(new_id, tasks, metadatas)
                        .has_value());
        longest_batch_ms = std::max(longest_batch_ms, ElapsedMs(batch_start));
        // The pause FileStorage takes between two batches of a rescan.
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    const int64_t rescan_ms = ElapsedMs(start);
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    pinger.Stop();
    LOG(INFO) << "rescan of " << kKeys << " keys in batches of " << kBatch
              << ": " << rescan_ms << " ms, longest batch " << longest_batch_ms
              << " ms, longest ping " << pinger.longest_ms() << " ms over "
              << pinger.pings() << " pings";

    EXPECT_EQ(pinger.failures(), 0);
    // A ping waits for no batch: receiving 20 K keys takes tens of
    // milliseconds.
    EXPECT_LT(pinger.longest_ms(), 300)
        << "a ping waited " << pinger.longest_ms()
        << " ms; the longest batch took " << longest_batch_ms << " ms";
    // Every key moved to the new id.
    for (size_t i = 0; i < keys.size(); i += 997) {
        const auto list = service.GetReplicaList(keys[i]);
        ASSERT_TRUE(list.has_value()) << keys[i];
        ASSERT_EQ(list->replicas.size(), 1u) << keys[i];
        ASSERT_TRUE(list->replicas[0].is_local_disk_replica()) << keys[i];
        EXPECT_EQ(list->replicas[0].get_local_disk_descriptor().client_id,
                  new_id)
            << keys[i];
    }
}

// A remount waits for snapshot_mutex_ exclusively. While a checkpoint is
// served its workers hold the lock shared almost without a gap, and in the
// 11-06 scale run a remount waited 3.77 s for it on its I/O thread; a ping
// bound to that thread waited 3.76 s. The remount waits on the eviction
// thread now: the I/O thread goes on serving pings.
TEST_F(MasterRpcScenarioTest,
       RemountWaitingForTheSnapshotLockDoesNotStallPings) {
    testing::InProcMaster master;
    ASSERT_TRUE(master.Start(OneIoThreadConfig()));
    auto& service = *master.service();
    const UUID remounting_id = generate_uuid();
    MasterClient remounting(remounting_id);
    ASSERT_EQ(remounting.Connect(master.master_address()), ErrorCode::OK);
    Pinger pinger(master.master_address());
    ASSERT_TRUE(pinger.connected());
    pinger.Start();
    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    constexpr auto kHeld = std::chrono::milliseconds(2000);
    std::atomic<bool> remounted{false};
    tl::expected<void, ErrorCode> remount_result;
    std::thread remount;
    int64_t remount_ms = 0;
    {
        // As a checkpoint being served keeps it.
        const auto held =
            service.GetMasterService().HoldSnapshotSharedForTesting();
        remount = std::thread([&] {
            const auto start = Clock::now();
            remount_result = remounting.ReMountSegment({});
            remount_ms = ElapsedMs(start);
            remounted.store(true);
        });
        std::this_thread::sleep_for(kHeld);
        EXPECT_FALSE(remounted.load())
            << "the remount did not wait for the snapshot lock";
    }
    remount.join();
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    pinger.Stop();
    LOG(INFO) << "remount behind a held snapshot lock: " << remount_ms
              << " ms, longest ping " << pinger.longest_ms() << " ms over "
              << pinger.pings() << " pings";

    EXPECT_TRUE(remount_result.has_value());
    EXPECT_GE(remount_ms, kHeld.count() - 100);
    EXPECT_EQ(pinger.failures(), 0);
    EXPECT_GT(pinger.pings(), 10);
    // On the I/O thread a ping waited as long as the remount (2 s here).
    EXPECT_LT(pinger.longest_ms(), 500)
        << "a ping waited " << pinger.longest_ms() << " ms behind the remount";
}

// RemoveAll walks the whole table: tens of seconds at 1e8 keys, all of it on
// the I/O thread of the connection it came on. It runs on the eviction
// thread now, a shard at a time, and is answered once done.
TEST_F(MasterRpcScenarioTest, RemoveAllDoesNotStallPingsOnItsIoThread) {
    testing::InProcMaster master;
    ASSERT_TRUE(master.Start(OneIoThreadConfig()));
    auto& service = *master.service();
    const UUID owner = generate_uuid();
    ASSERT_TRUE(service.MountLocalDiskSegment(owner, true).has_value());
    constexpr size_t kKeys = 500'000;
    const auto keys = RegisterDiskKeys(service, owner, "removed-", kKeys);
    ASSERT_EQ(keys.size(), kKeys);

    MasterClient removing(generate_uuid());
    ASSERT_EQ(removing.Connect(master.master_address()), ErrorCode::OK);
    Pinger pinger(master.master_address());
    ASSERT_TRUE(pinger.connected());
    pinger.Start();
    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    const auto start = Clock::now();
    const auto removed = removing.RemoveAll(/*force=*/true);
    const int64_t call_ms = ElapsedMs(start);
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    pinger.Stop();
    LOG(INFO) << "RemoveAll of " << kKeys << " keys: call " << call_ms
              << " ms, longest ping " << pinger.longest_ms() << " ms over "
              << pinger.pings() << " pings";

    ASSERT_TRUE(removed.has_value());
    EXPECT_EQ(*removed, static_cast<long>(kKeys));
    EXPECT_FALSE(AnyListed(service, keys));
    EXPECT_EQ(pinger.failures(), 0);
    EXPECT_LT(pinger.longest_ms(), 500)
        << "a ping waited " << pinger.longest_ms()
        << " ms behind the RemoveAll; the call took " << call_ms << " ms";
}

// The regex calls answer over the RPC as they did: the same matches, and
// INVALID_PARAMS for a pattern that does not compile.
TEST_F(MasterRpcScenarioTest, RegexCallsAnswerOverTheRpc) {
    testing::InProcMaster master;
    ASSERT_TRUE(master.Start(OneIoThreadConfig()));
    auto& service = *master.service();
    const UUID owner = generate_uuid();
    ASSERT_TRUE(service.MountLocalDiskSegment(owner, true).has_value());
    const auto matched = RegisterDiskKeys(service, owner, "regex-a-", 3000);
    const auto others = RegisterDiskKeys(service, owner, "regex-b-", 2000);

    MasterClient client(generate_uuid());
    ASSERT_EQ(client.Connect(master.master_address()), ErrorCode::OK);

    const auto listed = client.GetReplicaListByRegex("^regex-a-");
    ASSERT_TRUE(listed.has_value());
    EXPECT_EQ(listed->size(), matched.size());
    for (size_t i = 0; i < matched.size(); i += 97) {
        EXPECT_TRUE(listed->contains(matched[i])) << matched[i];
    }

    EXPECT_FALSE(client.GetReplicaListByRegex("(").has_value());
    EXPECT_FALSE(client.RemoveByRegex("(", /*force=*/true).has_value());

    const auto removed = client.RemoveByRegex("^regex-a-", /*force=*/true);
    ASSERT_TRUE(removed.has_value());
    EXPECT_EQ(*removed, static_cast<long>(matched.size()));
    EXPECT_FALSE(AnyListed(service, matched));
    EXPECT_TRUE(service.GetReplicaList(others.front()).has_value());
    EXPECT_TRUE(service.GetReplicaList(others.back()).has_value());
}

}  // namespace
}  // namespace mooncake
