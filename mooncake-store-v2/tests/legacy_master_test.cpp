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

// The master protocol module against a stand-in master and a stand-in etcd.
#include "mooncake_v2/legacy_master/master_client.h"

#include <future>
#include <thread>

#include <async_simple/coro/SyncAwait.h>
#include <gtest/gtest.h>
#include <ylt/coro_http/coro_http_server.hpp>
#include <ylt/struct_pack.hpp>

#include "fake_master.h"

namespace mooncake::v2::legacy_master {
namespace {

using async_simple::coro::syncAwait;
using testing::FakeMaster;

class LegacyMasterTest : public ::testing::Test {
   protected:
    void SetUp() override {
        pool_ = std::make_unique<coro_io::io_context_pool>(1);
        runner_ = std::thread([this] { pool_->run(); });
        ASSERT_TRUE(master_.Start());
    }
    void TearDown() override {
        master_.Stop();
        pool_->stop();
        runner_.join();
    }
    coro_io::ExecutorWrapper<>* executor() {
        return pool_->get_all_executor()[0].get();
    }
    template <typename T>
    T Run(async_simple::coro::Lazy<T> task) {
        return syncAwait(std::move(task).via(executor()));
    }

    std::unique_ptr<coro_io::io_context_pool> pool_;
    std::thread runner_;
    FakeMaster master_;
};

Segment SomeSegment() {
    return Segment{.id = {1, 2},
                   .name = "10.0.0.1:12345",
                   .base = 0x7f0000000000,
                   .size = 64ull << 20,
                   .te_endpoint = "10.0.0.1:15000",
                   .protocol = "rdma",
                   .host_id = "10.0.0.1"};
}

TEST_F(LegacyMasterTest, CallsReachTheMasterWithEveryField) {
    MasterClient client({11, 22}, executor());
    ASSERT_EQ(Run(client.Connect(master_.address())), ErrorCode::OK);
    EXPECT_TRUE(client.connected());

    auto ping = Run(client.Ping());
    ASSERT_TRUE(ping);
    EXPECT_EQ(ping->client_status, ClientStatus::NEED_REMOUNT);
    EXPECT_EQ(ping->view_version_id, 7);

    ASSERT_TRUE(Run(client.MountSegment(SomeSegment())));
    auto got = master_.GetSegment({1, 2});
    ASSERT_TRUE(got);
    EXPECT_EQ(got->name, "10.0.0.1:12345");
    EXPECT_EQ(got->base, 0x7f0000000000u);
    EXPECT_EQ(got->size, 64ull << 20);
    EXPECT_EQ(got->te_endpoint, "10.0.0.1:15000");
    EXPECT_EQ(got->protocol, "rdma");
    EXPECT_EQ(got->host_id, "10.0.0.1");
    EXPECT_EQ(master_.Calls("MountSegment").at(0).client_id, Uuid(11, 22));

    ping = Run(client.Ping());
    ASSERT_TRUE(ping);
    EXPECT_EQ(ping->client_status, ClientStatus::OK);

    // Mounted again: the master's error comes back as it is.
    auto again = Run(client.MountSegment(SomeSegment()));
    ASSERT_FALSE(again);
    EXPECT_EQ(again.error(), ErrorCode::SEGMENT_ALREADY_EXISTS);

    auto status = Run(client.QuerySegmentStatusById({1, 2}));
    ASSERT_TRUE(status);
    EXPECT_EQ(*status, SegmentStatus::OK);

    ASSERT_TRUE(Run(client.GracefulUnmountSegment({1, 2}, 1500)));
    EXPECT_EQ(master_.Calls("GracefulUnmountSegment").at(0).grace_ms, 1500u);
    status = Run(client.QuerySegmentStatusById({1, 2}));
    ASSERT_FALSE(status);
    EXPECT_EQ(status.error(), ErrorCode::SEGMENT_NOT_FOUND);

    ASSERT_TRUE(Run(client.ReMountSegment({SomeSegment()})));
    EXPECT_EQ(master_.Calls("ReMountSegment").at(0).segments.size(), 1u);
    ASSERT_TRUE(Run(client.UnmountSegment({1, 2})));
    EXPECT_FALSE(master_.HasSegment({1, 2}));
}

TEST_F(LegacyMasterTest, NotConnectedFails) {
    MasterClient client({1, 1}, executor());
    auto ping = Run(client.Ping());
    ASSERT_FALSE(ping);
    EXPECT_EQ(ping.error(), ErrorCode::RPC_FAIL);
    EXPECT_EQ(Run(client.Connect("127.0.0.1:1")), ErrorCode::RPC_FAIL);
    EXPECT_FALSE(client.connected());
}

TEST_F(LegacyMasterTest, MasterGoingAwayFailsTheNextCall) {
    MasterClient client({1, 1}, executor());
    ASSERT_EQ(Run(client.Connect(master_.address())), ErrorCode::OK);
    ASSERT_TRUE(Run(client.Ping()));
    master_.Stop();
    auto ping = Run(client.Ping());
    ASSERT_FALSE(ping);
    EXPECT_EQ(ping.error(), ErrorCode::RPC_FAIL);
    EXPECT_FALSE(client.connected());
}

// A put's replica outcome reaches the master over the wire, in a batch of
// fewer than 256 (no container then needs a wider size type, the case the
// struct_pack fix is for).
TEST_F(LegacyMasterTest, APutsReplicaOutcomeReachesTheMaster) {
    master_.AddObject("o", {});
    MasterClient client({1, 1}, executor());
    ASSERT_EQ(Run(client.Connect(master_.address())), ErrorCode::OK);
    ObjectMeta meta{.key = "o", .object_checksum = std::nullopt};
    meta.replica_outcome = ReplicaWriteOutcome{.succeeded = {1}, .failed = {}};
    Run(client.BatchPutEnd({meta}, ReplicaType::ALL, "default"));
    ASSERT_TRUE(master_.last_outcome.has_value());
    EXPECT_EQ(master_.last_outcome->succeeded, std::vector<uint64_t>{1});
}

// A master that does not listen yet (a leader just elected): Connect with
// `retry_for` tries again until it does; without, it fails at once. Closed
// meanwhile (another leader), it gives up.
TEST_F(LegacyMasterTest, ConnectWaitsForAMasterToListen) {
    const std::string address = master_.address();
    const auto port = static_cast<unsigned short>(
        std::stoi(address.substr(address.rfind(':') + 1)));
    master_.Stop();
    MasterClient client({1, 1}, executor());
    EXPECT_EQ(Run(client.Connect(address)), ErrorCode::RPC_FAIL);
    auto listening = std::async(std::launch::async, [&] {
        std::this_thread::sleep_for(std::chrono::milliseconds(300));
        return master_.Start(port);
    });
    const auto start = std::chrono::steady_clock::now();
    EXPECT_EQ(Run(client.Connect(address, /*force=*/true,
                                 MasterClient::kNewLeaderWait)),
              ErrorCode::OK);
    EXPECT_GE(std::chrono::steady_clock::now() - start,
              std::chrono::milliseconds(250));
    ASSERT_TRUE(listening.get());
    EXPECT_TRUE(Run(client.Ping()));

    master_.Stop();
    auto connecting = std::async(std::launch::async, [&] {
        return Run(client.Connect(address, /*force=*/true,
                                  MasterClient::kNewLeaderWait));
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    const auto closed = std::chrono::steady_clock::now();
    Run([&]() -> async_simple::coro::Lazy<void> {
        client.Close();
        co_return;
    }());
    EXPECT_EQ(connecting.get(), ErrorCode::RPC_FAIL);
    EXPECT_LT(std::chrono::steady_clock::now() - closed,
              std::chrono::milliseconds(500));
    EXPECT_FALSE(client.connected());
}

TEST(HostIdTest, AsOneDotX) {
    EXPECT_EQ(HostIdOf("10.0.0.1:12345"), "10.0.0.1");
    EXPECT_EQ(HostIdOf("10.0.0.1"), "10.0.0.1");
    EXPECT_EQ(HostIdOf(" node-7:80 "), "node-7");
    EXPECT_EQ(HostIdOf("[fe80::1]:80"), "fe80::1");
    EXPECT_EQ(HostIdOf("localhost:80"), "");
    EXPECT_EQ(HostIdOf("127.0.0.1:80"), "");
    EXPECT_EQ(HostIdOf("0.0.0.0"), "");
    EXPECT_EQ(HostIdOf("::1"), "");
    EXPECT_EQ(HostIdOf(""), "");
}

TEST(UuidTest, RandomAndPrinted) {
    EXPECT_NE(NewUuid(), NewUuid());
    EXPECT_EQ(ToString({0x12, 0xab}), "0000000000000012-00000000000000ab");
}

// ------------------------------------------------------------- locator

// Answers /v3/kv/range as etcd's gateway does.
class FakeEtcd {
   public:
    bool Start() {
        server_ = std::make_unique<coro_http::coro_http_server>(1, 0);
        server_->set_http_handler<coro_http::POST>(
            "/v3/kv/range", [this](coro_http::coro_http_request& req,
                                   coro_http::coro_http_response& resp) {
                std::lock_guard lock(mutex_);
                bodies.emplace_back(req.get_body());
                resp.set_status_and_content(coro_http::status_type::ok, answer);
            });
        auto started = server_->async_start();
        return !started.hasResult();
    }
    ~FakeEtcd() {
        if (server_) server_->stop();
    }
    std::string endpoint() const {
        return "127.0.0.1:" + std::to_string(server_->port());
    }
    void Set(std::string json) {
        std::lock_guard lock(mutex_);
        answer = std::move(json);
    }
    std::vector<std::string> Bodies() {
        std::lock_guard lock(mutex_);
        return bodies;
    }

   private:
    std::unique_ptr<coro_http::coro_http_server> server_;
    std::mutex mutex_;
    std::string answer;
    std::vector<std::string> bodies;
};

// "10.0.0.9:50051" in base64.
constexpr const char* kLeaderB64 = "MTAuMC4wLjk6NTAwNTE=";

TEST_F(LegacyMasterTest, DirectAddressIsTheMaster) {
    auto locator = MasterLocator::Create("10.0.0.2:50051", "", executor());
    ASSERT_TRUE(locator);
    auto leader = Run((*locator)->Resolve());
    ASSERT_TRUE(leader);
    EXPECT_EQ(leader->address, "10.0.0.2:50051");
}

TEST_F(LegacyMasterTest, BadAddressesAreRefused) {
    EXPECT_FALSE(MasterLocator::Create("no-port", "", executor()));
    EXPECT_FALSE(MasterLocator::Create("redis://x:1", "", executor()));
    EXPECT_FALSE(MasterLocator::Create("etcd://", "", executor()));
    EXPECT_FALSE(MasterLocator::Create("etcd://,;", "", executor()));
}

TEST_F(LegacyMasterTest, EtcdLeaderIsReadFromTheMasterView) {
    FakeEtcd etcd;
    ASSERT_TRUE(etcd.Start());
    etcd.Set(
        std::string(R"({"header":{"revision":"9"},"kvs":[{"key":"eA==",)") +
        R"("create_revision":"42","mod_revision":"42","version":"1",)" +
        R"("value":")" + kLeaderB64 + R"(","lease":"5"}],"count":"1"})");
    auto locator = MasterLocator::Create("etcd://" + etcd.endpoint(), "prod_x",
                                         executor());
    ASSERT_TRUE(locator);
    auto leader = Run((*locator)->Resolve());
    ASSERT_TRUE(leader);
    EXPECT_EQ(leader->address, "10.0.0.9:50051");
    EXPECT_EQ(leader->view_version, 42);
    // The key, base64: mooncake-store/prod_x/master_view.
    ASSERT_EQ(etcd.Bodies().size(), 1u);
    EXPECT_EQ(etcd.Bodies()[0],
              R"({"key":"bW9vbmNha2Utc3RvcmUvcHJvZF94L21hc3Rlcl92aWV3"})");
}

TEST_F(LegacyMasterTest, EtcdWithoutALeaderAndFallbackEndpoints) {
    FakeEtcd etcd;
    ASSERT_TRUE(etcd.Start());
    etcd.Set(R"({"header":{"revision":"9"}})");  // key absent
    // A dead endpoint first; then the live one, separated by ';' as 1.x
    // allows.
    auto locator = MasterLocator::Create(
        "etcd://127.0.0.1:1;" + etcd.endpoint(), "", executor());
    ASSERT_TRUE(locator);
    auto leader = Run((*locator)->Resolve());
    ASSERT_FALSE(leader);
    EXPECT_EQ(leader.error(), ErrorCode::ETCD_KEY_NOT_EXIST);
    // Default namespace as 1.x.
    ASSERT_EQ(etcd.Bodies().size(), 1u);
    EXPECT_EQ(etcd.Bodies()[0],
              R"({"key":")" +
                  std::string("bW9vbmNha2Utc3RvcmUvbW9vbmNha2Vf"
                              "Y2x1c3Rlci9tYXN0ZXJfdmlldw==") +
                  R"("})");
    etcd.Set(std::string(R"({"kvs":[{"create_revision":"3","value":")") +
             kLeaderB64 + R"("}]})");
    leader = Run((*locator)->Resolve());
    ASSERT_TRUE(leader);
    EXPECT_EQ(leader->address, "10.0.0.9:50051");
}

TEST(MasterViewKeyTest, AsOneDotX) {
    EXPECT_EQ(MasterLocator::MasterViewKey("c1"),
              "mooncake-store/c1/master_view");
    EXPECT_EQ(MasterLocator::MasterViewKey("c1/"),
              "mooncake-store/c1/master_view");
}

// The cross-host replicas' members (struct_pack::compatible) as a master
// or client without them sees them: the rest read, nothing more required;
// and with them, read back (mooncake-2.0/cross-host-replica.md 4.1).
struct ObjectMetaWithout {
    std::string key;
    std::optional<uint64_t> object_checksum;
};
YLT_REFL(ObjectMetaWithout, key, object_checksum);
struct GetReplicaListResponseWithout {
    std::vector<ReplicaDescriptor> replicas;
    uint64_t lease_ttl_ms = 0;
    std::optional<uint64_t> object_checksum;
};
YLT_REFL(GetReplicaListResponseWithout, replicas, lease_ttl_ms,
         object_checksum);

// As coro_rpc packs a call's arguments: struct_pack::serialize of them
// all, the compatible members in a later one (BatchPutEnd's metas). Before
// mooncake-common/ylt_struct_pack_fix.cmake, a release build (NDEBUG) wrote
// no metainfo for them and the outcome was read as absent.
TEST(CrossHostWireTest, AnOutcomeInALaterArgumentIsRead) {
    ObjectMeta meta{.key = "k", .object_checksum = std::nullopt};
    meta.replica_outcome = ReplicaWriteOutcome{.succeeded = {1}, .failed = {2}};
    const auto bytes = struct_pack::serialize<std::string>(
        Uuid{1, 2}, std::vector<ObjectMeta>{meta}, ReplicaType::ALL,
        std::string("default"));
    auto back = struct_pack::deserialize<
        std::tuple<Uuid, std::vector<ObjectMeta>, ReplicaType, std::string>>(
        bytes);
    ASSERT_TRUE(back.has_value());
    const auto& metas = std::get<1>(*back);
    ASSERT_EQ(metas.size(), 1u);
    ASSERT_TRUE(metas[0].replica_outcome.has_value());
    EXPECT_EQ(metas[0].replica_outcome->failed, std::vector<uint64_t>{2});
}

TEST(CrossHostWireTest, OldAndNewReadEachOther) {
    ObjectMeta meta{.key = "k", .object_checksum = 7};
    meta.replica_outcome = ReplicaWriteOutcome{.succeeded = {1}, .failed = {2}};
    const auto with = struct_pack::serialize<std::string>(meta);
    auto old = struct_pack::deserialize<ObjectMetaWithout>(with);
    ASSERT_TRUE(old.has_value());
    EXPECT_EQ(old->key, "k");
    auto back = struct_pack::deserialize<ObjectMeta>(with);
    ASSERT_TRUE(back.has_value());
    ASSERT_TRUE(back->replica_outcome.has_value());
    EXPECT_EQ(back->replica_outcome->failed, std::vector<uint64_t>{2});
    const auto without = struct_pack::serialize<std::string>(
        ObjectMetaWithout{.key = "k", .object_checksum = std::nullopt});
    auto fresh = struct_pack::deserialize<ObjectMeta>(without);
    ASSERT_TRUE(fresh.has_value());
    EXPECT_FALSE(fresh->replica_outcome.has_value());

    GetReplicaListResponseWithout list{.replicas = {ReplicaDescriptor{.id = 3}},
                                       .lease_ttl_ms = 10000};
    auto listed = struct_pack::deserialize<GetReplicaListResponse>(
        struct_pack::serialize<std::string>(list));
    ASSERT_TRUE(listed.has_value());
    EXPECT_EQ(listed->lease_ttl_ms, 10000u);
    EXPECT_EQ(listed->HeartbeatLostMs(0), 0u);  // not said: online
    GetReplicaListResponse beats;
    beats.replicas = {ReplicaDescriptor{.id = 3}};
    beats.replica_heartbeats = std::vector<ReplicaHeartbeat>{
        {.heartbeat_lost_ms = 4000, .host_id = "10.0.0.2"}};
    auto read = struct_pack::deserialize<GetReplicaListResponse>(
        struct_pack::serialize<std::string>(beats));
    ASSERT_TRUE(read.has_value());
    EXPECT_EQ(read->HeartbeatLostMs(0), 4000u);
    EXPECT_TRUE(struct_pack::deserialize<GetReplicaListResponseWithout>(
                    struct_pack::serialize<std::string>(beats))
                    .has_value());
}

// Heartbeats not one per replica (cross-host-replica.md 4.1): none read,
// each replica online.
TEST(CrossHostWireTest, HeartbeatsNotOnePerReplicaAreNotRead) {
    GetReplicaListResponse list;
    list.replicas = {ReplicaDescriptor{.id = 3}, ReplicaDescriptor{.id = 4}};
    list.replica_heartbeats = std::vector<ReplicaHeartbeat>{
        {.heartbeat_lost_ms = 4000, .host_id = "10.0.0.2"}};
    EXPECT_EQ(list.HeartbeatLostMs(0), 0u);
    EXPECT_EQ(list.HeartbeatLostMs(1), 0u);
    list.replica_heartbeats->push_back({.heartbeat_lost_ms = 0});
    EXPECT_EQ(list.HeartbeatLostMs(0), 4000u);
    EXPECT_EQ(list.HeartbeatLostMs(1), 0u);
}

}  // namespace
}  // namespace mooncake::v2::legacy_master
