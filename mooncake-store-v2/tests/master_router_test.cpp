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

// master-router (master-router.md) against a fake etcd that speaks its
// HTTP gateway: /v3/kv/range, and /v3/watch streams (chunked, one JSON
// object a line), compactions, streams cut.
#include "mooncake_v2/master_router/master_router.h"

#include <atomic>
#include <condition_variable>
#include <map>
#include <mutex>
#include <thread>

#include <gtest/gtest.h>

#include "fake_etcd.h"
#include "master_router/etcd_watch.h"
#include "master_router/table.h"
#include "mooncake_v2/common/prometheus.h"
#include "mooncake_v2/master_router/mooncake_master_router.h"
#include "mooncake_v2/master_router/vnode_table.h"

namespace mooncake::v2::master_router {
namespace {

using namespace std::chrono_literals;
using mooncake::v2::testing::FakeEtcd;

// Waits up to 5 s for `done`.
bool Eventually(const std::function<bool()>& done) {
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (std::chrono::steady_clock::now() < deadline) {
        if (done()) return true;
        std::this_thread::sleep_for(5ms);
    }
    return false;
}

// What the callback was told, in order.
struct Told {
    std::mutex mutex;
    std::vector<Route> routes;
    MasterRouter::LeaderChanged Callback() {
        return [this](const Route& r) {
            std::lock_guard lock(mutex);
            routes.push_back(r);
        };
    }
    std::vector<Route> Of(const std::string& id) {
        std::lock_guard lock(mutex);
        std::vector<Route> out;
        for (const auto& r : routes) {
            if (r.cluster_id == id) out.push_back(r);
        }
        return out;
    }
    size_t size() {
        std::lock_guard lock(mutex);
        return routes.size();
    }
};

std::string TableJson(
    int64_t version, const std::map<std::string, std::string>& masters,
    const std::vector<std::tuple<int, int, std::string>>& ranges) {
    std::string m, v;
    for (const auto& [id, address] : masters) {
        m += (m.empty() ? "" : ",") + ("\"" + id + "\":\"" + address + "\"");
    }
    for (const auto& [from, to, id] : ranges) {
        v += (v.empty() ? "" : ",") +
             ("{\"from\":" + std::to_string(from) +
              ",\"to\":" + std::to_string(to) + ",\"master\":\"" + id + "\"}");
    }
    return "{\"version\":" + std::to_string(version) + ",\"masters\":{" + m +
           "},\"vnodes\":[" + v + "]}";
}

// A key whose vnode is in [from, to].
std::string KeyIn(uint32_t from, uint32_t to) {
    for (int i = 0;; ++i) {
        std::string k = "key" + std::to_string(i);
        const uint16_t v = VnodeOf(k);
        if (v >= from && v <= to) return k;
    }
}

// ------------------------------------------------------------------ hash

TEST(MasterRouterTest, VnodeIsTheTop12BitsOfXxh64) {
    // xxHash's published XXH64 vectors (seed 0).
    EXPECT_EQ(VnodeOf(""), 0xEF46DB3751D8E999ull >> 52);
    EXPECT_EQ(VnodeOf("abc"), 0x44BC2CF5AD770999ull >> 52);
    EXPECT_LT(VnodeOf("anything"), kVnodes);
}

// ---------------------------------------------------------------- direct

TEST(MasterRouterTest, ADirectAddressIsTheOneMasterForGood) {
    Told told;
    auto r = MasterRouter::Create("10.0.0.2:50051", "c1", 1s, told.Callback());
    ASSERT_TRUE(r);
    auto route = r->Lookup("k");
    ASSERT_TRUE(route);
    EXPECT_EQ(route->cluster_id, "c1");
    EXPECT_EQ(route->leader, "10.0.0.2:50051");
    EXPECT_EQ(route->table_version, 0);
    EXPECT_EQ(route->vnode, VnodeOf("k"));
    EXPECT_EQ(r->Get("c1")->leader, "10.0.0.2:50051");
    EXPECT_EQ(r->Get("c1")->vnode, kPinned);
    EXPECT_EQ(r->Get("c2").error(), RouteError::kNotFound);
    EXPECT_TRUE(Eventually([&] { return told.size() == 1; }));
}

TEST(MasterRouterTest, BadRootsAreRefused) {
    EXPECT_FALSE(MasterRouter::Create("no-port", "c", 0ms));
    EXPECT_FALSE(MasterRouter::Create("redis://x:1", "c", 0ms));
    EXPECT_FALSE(MasterRouter::Create("etcd://", "c", 0ms));
    EXPECT_FALSE(MasterRouter::Create("etcd://,;", "c", 0ms));
    EXPECT_FALSE(MasterRouter::Create("10.0.0.1:1", std::string(64, 'x'), 0ms));
}

// ------------------------------------------------------- one master, etcd

// No vnode table: the root alone, its leader followed as Simple HA moves
// it: a new one at once, the gap between told too.
TEST(MasterRouterTest, WithoutATableTheRootsLeaderIsFollowed) {
    FakeEtcd etcd;
    ASSERT_TRUE(etcd.started());
    etcd.Put("mooncake-store/c1/master_view", "10.0.0.1:50051");
    Told told;
    auto r = MasterRouter::Create(etcd.address(), "c1", 3s, told.Callback());
    ASSERT_TRUE(r);
    auto route = r->Lookup("k");
    ASSERT_TRUE(route);
    EXPECT_EQ(route->cluster_id, "c1");
    EXPECT_EQ(route->leader, "10.0.0.1:50051");
    const int64_t v1 = route->leader_version;
    EXPECT_GT(v1, 0);
    EXPECT_EQ(r->List().size(), 1u);
    // Failover: the old key goes with its lease, the new leader puts it.
    etcd.Delete("mooncake-store/c1/master_view");
    ASSERT_TRUE(Eventually([&] { return r->Lookup("k")->leader.empty(); }));
    etcd.Put("mooncake-store/c1/master_view", "10.0.0.2:50051");
    ASSERT_TRUE(
        Eventually([&] { return r->Lookup("k")->leader == "10.0.0.2:50051"; }));
    EXPECT_GT(r->Lookup("k")->leader_version, v1);
    ASSERT_TRUE(Eventually([&] { return told.Of("c1").size() == 3; }));
    const auto c1 = told.Of("c1");
    EXPECT_EQ(c1[0].leader, "10.0.0.1:50051");
    EXPECT_EQ(c1[1].leader, "");
    EXPECT_EQ(c1[2].leader, "10.0.0.2:50051");
    EXPECT_LT(c1[0].leader_version, c1[2].leader_version);
    EXPECT_EQ(r->GetStats().table_version, 0);
}

TEST(MasterRouterTest, NoEtcdNoRoutes) {
    // A port nothing listens on.
    std::string address;
    {
        FakeEtcd gone;
        address = gone.address();
    }
    const auto start = std::chrono::steady_clock::now();
    auto r = MasterRouter::Create(address, "c1", 300ms);
    ASSERT_TRUE(r);
    EXPECT_GE(std::chrono::steady_clock::now() - start, 300ms);
    EXPECT_EQ(r->Lookup("k").error(), RouteError::kNotReady);
    EXPECT_TRUE(r->List().empty());
    EXPECT_FALSE(r->GetStats().ready);
}

// ------------------------------------------------------------- the table

class TableTest : public ::testing::Test {
   protected:
    void SetUp() override {
        ASSERT_TRUE(root_.started() && other_.started());
        root_.Put("mooncake-store/A/master_view", "10.0.0.1:50051");
        other_.Put("mooncake-store/B/master_view", "10.0.1.1:50051");
    }
    std::string Table(int64_t version, int split) {
        return TableJson(version,
                         {{"A", root_.address()}, {"B", other_.address()}},
                         {{0, split - 1, "A"}, {split, 4095, "B"}});
    }
    FakeEtcd root_, other_;  // B's on an etcd of its own
    Told told_;
};

TEST_F(TableTest, KeysGoToTheirVnodesCluster) {
    root_.Put("mooncake-store/A/vnode_table", Table(7, 2048));
    auto r = MasterRouter::Create(root_.address(), "A", 3s, told_.Callback());
    ASSERT_TRUE(r);
    const std::string a = KeyIn(0, 2047), b = KeyIn(2048, 4095);
    auto ra = r->Lookup(a), rb = r->Lookup(b);
    ASSERT_TRUE(ra && rb);
    EXPECT_EQ(ra->cluster_id, "A");
    EXPECT_EQ(ra->leader, "10.0.0.1:50051");
    EXPECT_EQ(rb->cluster_id, "B");
    EXPECT_EQ(rb->leader, "10.0.1.1:50051");
    EXPECT_EQ(ra->table_version, 7);
    EXPECT_EQ(rb->vnode, VnodeOf(b));
    const auto all = r->List();
    ASSERT_EQ(all.size(), 2u);
    EXPECT_EQ(all[0].cluster_id, "A");
    EXPECT_EQ(all[1].cluster_id, "B");
    EXPECT_EQ(r->Get("B")->leader, "10.0.1.1:50051");
    // Each cluster's leader told, before lookups could find it.
    ASSERT_TRUE(Eventually([&] { return !told_.Of("B").empty(); }));
    EXPECT_EQ(told_.Of("B").front().leader, "10.0.1.1:50051");
    // B fails over on its own etcd.
    other_.Put("mooncake-store/B/master_view", "10.0.1.2:50051");
    ASSERT_TRUE(
        Eventually([&] { return r->Lookup(b)->leader == "10.0.1.2:50051"; }));
}

TEST_F(TableTest, ANewerTableMovesVnodesAnOlderOrBadOneIsRefused) {
    root_.Put("mooncake-store/A/vnode_table", Table(7, 2048));
    auto r = MasterRouter::Create(root_.address(), "A", 3s, told_.Callback());
    ASSERT_TRUE(r);
    const std::string k = KeyIn(1024, 2047);
    EXPECT_EQ(r->Lookup(k)->cluster_id, "A");
    root_.Put("mooncake-store/A/vnode_table", Table(8, 1024));
    ASSERT_TRUE(Eventually([&] { return r->Lookup(k)->cluster_id == "B"; }));
    EXPECT_EQ(r->Lookup(k)->table_version, 8);
    // Older, gappy, naming a cluster it does not list, not JSON: kept 8.
    root_.Put("mooncake-store/A/vnode_table", Table(7, 2048));
    root_.Put("mooncake-store/A/vnode_table",
              TableJson(9, {{"A", root_.address()}}, {{0, 100, "A"}}));
    root_.Put("mooncake-store/A/vnode_table",
              TableJson(9, {{"A", root_.address()}}, {{0, 4095, "Z"}}));
    root_.Put("mooncake-store/A/vnode_table", "not json");
    ASSERT_TRUE(Eventually([&] { return r->GetStats().tables_refused == 4; }));
    EXPECT_EQ(r->Lookup(k)->cluster_id, "B");
    EXPECT_EQ(r->GetStats().table_version, 8);
    // B out of the table: everything A's, B's leader no longer followed.
    root_.Put("mooncake-store/A/vnode_table",
              TableJson(10, {{"A", root_.address()}}, {{0, 4095, "A"}}));
    ASSERT_TRUE(Eventually([&] { return r->List().size() == 1; }));
    EXPECT_EQ(r->Lookup(KeyIn(2048, 4095))->cluster_id, "A");
    EXPECT_EQ(r->Get("B").error(), RouteError::kNotFound);
    // Its leader no longer followed, nor told.
    const size_t b_told = told_.Of("B").size();
    other_.Put("mooncake-store/B/master_view", "10.0.1.9:50051");
    std::this_thread::sleep_for(100ms);
    EXPECT_EQ(told_.Of("B").size(), b_told);
}

// A batch split by cluster in one go, as key by key; nothing to split
// when every vnode is on one cluster.
TEST_F(TableTest, ABatchIsSortedByCluster) {
    auto r = MasterRouter::Create(root_.address(), "A", 3s);
    ASSERT_TRUE(r);
    ASSERT_TRUE(r->OnlyCluster());  // no table: the root
    EXPECT_EQ(r->OnlyCluster()->cluster_id, "A");
    root_.Put("mooncake-store/A/vnode_table", Table(7, 2048));
    ASSERT_TRUE(Eventually([&] { return !r->OnlyCluster(); }));
    std::vector<std::string> keys;
    for (int i = 0; i < 200; ++i) keys.push_back("key" + std::to_string(i));
    auto sorted = r->Sort(keys);
    ASSERT_TRUE(sorted);
    ASSERT_EQ(sorted->clusters.size(), 2u);
    ASSERT_EQ(sorted->of.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto& c = sorted->clusters[sorted->of[i]];
        EXPECT_EQ(c.cluster_id, r->Lookup(keys[i])->cluster_id) << keys[i];
        EXPECT_EQ(c.leader, r->Lookup(keys[i])->leader);
    }
    // Every vnode on B: one cluster again, though two are listed.
    root_.Put("mooncake-store/A/vnode_table",
              TableJson(8, {{"A", root_.address()}, {"B", other_.address()}},
                        {{0, 4095, "B"}}));
    ASSERT_TRUE(Eventually([&] { return r->OnlyCluster().has_value(); }));
    EXPECT_EQ(r->OnlyCluster()->cluster_id, "B");
    EXPECT_EQ(r->OnlyCluster()->leader, "10.0.1.1:50051");
    EXPECT_EQ(r->Sort(keys)->clusters.size(), 1u);
}

TEST(MasterRouterTest, NothingIsSortedBeforeReady) {
    std::string address;
    {
        FakeEtcd gone;
        address = gone.address();
    }
    auto r = MasterRouter::Create(address, "c1", 0ms);
    ASSERT_TRUE(r);
    EXPECT_FALSE(r->OnlyCluster());
    EXPECT_EQ(r->Sort({"k"}).error(), RouteError::kNotReady);
}

// A cluster added whose etcd answers nothing: the table is taken once it
// was tried, the cluster without a leader, rather than held back.
TEST_F(TableTest, AClusterUnreachableDoesNotHoldTheTableBack) {
    std::string gone;
    {
        FakeEtcd g;
        gone = g.address();
    }
    root_.Put("mooncake-store/A/vnode_table",
              TableJson(3, {{"A", root_.address()}, {"C", gone}},
                        {{0, 2047, "A"}, {2048, 4095, "C"}}));
    auto r = MasterRouter::Create(root_.address(), "A", 5s);
    ASSERT_TRUE(r);
    auto c = r->Lookup(KeyIn(2048, 4095));
    ASSERT_TRUE(c);
    EXPECT_EQ(c->cluster_id, "C");
    EXPECT_TRUE(c->leader.empty());
    EXPECT_EQ(r->Lookup(KeyIn(0, 2047))->leader, "10.0.0.1:50051");
}

// ------------------------------------------------- streams cut, compacted

TEST_F(TableTest, ACutStreamGoesOnFromWhereItWas) {
    auto r = MasterRouter::Create(root_.address(), "A", 3s, told_.Callback());
    ASSERT_TRUE(r);
    ASSERT_TRUE(Eventually([&] { return root_.watching() == 2; }));
    root_.CutWatches();
    // Changed while no stream was on: replayed from the revision kept.
    root_.Put("mooncake-store/A/master_view", "10.0.0.5:50051");
    ASSERT_TRUE(
        Eventually([&] { return r->Lookup("k")->leader == "10.0.0.5:50051"; }));
    EXPECT_GE(r->GetStats().watch_restarts, 1u);
}

TEST_F(TableTest, PastACompactionTheKeyIsReadAgain) {
    auto r = MasterRouter::Create(root_.address(), "A", 3s, told_.Callback());
    ASSERT_TRUE(r);
    ASSERT_TRUE(Eventually([&] { return root_.watching() == 2; }));
    const int ranges = root_.ranges.load();
    root_.Pause(true);
    root_.Put("mooncake-store/A/master_view", "10.0.0.6:50051");
    root_.Compact();
    root_.CutWatches();
    root_.Pause(false);
    ASSERT_TRUE(
        Eventually([&] { return r->Lookup("k")->leader == "10.0.0.6:50051"; }));
    EXPECT_GT(root_.ranges.load(), ranges);
}

TEST_F(TableTest, DestroyedPromptlyWhileWatching) {
    auto r = MasterRouter::Create(root_.address(), "A", 3s);
    ASSERT_TRUE(r);
    ASSERT_TRUE(Eventually([&] { return root_.watching() == 2; }));
    const auto start = std::chrono::steady_clock::now();
    r.reset();
    EXPECT_LT(std::chrono::steady_clock::now() - start, 1s);
}

TEST_F(TableTest, Metrics) {
    root_.Put("mooncake-store/A/vnode_table", Table(7, 2048));
    auto r = MasterRouter::Create(root_.address(), "A", 3s);
    ASSERT_TRUE(r);
    prom::Writer w;
    r->RenderMetrics(w);
    const std::string text = w.Take();
    for (const char* line :
         {"mooncake_master_router_ready 1",
          "mooncake_master_router_table_version 7",
          "mooncake_master_router_leader{master_cluster_id=\"B\",leader=\"10."
          "0.1.1:50051\"} 1"}) {
        EXPECT_NE(text.find(line), std::string::npos) << line << "\n" << text;
    }
}

// ------------------------------------------------- the home cluster's copy

int64_t VersionOf(const std::string& json) {
    const size_t at = json.find("\"version\":");
    return at == std::string::npos ? -1 : std::atoll(json.c_str() + at + 10);
}

// The table, put on the home cluster's etcd (its copy absent, then older)
// as read, so that the cluster could stand in as the root.
TEST_F(TableTest, ANewTableIsCopiedToTheHomeCluster) {
    root_.Put("mooncake-store/A/vnode_table", Table(7, 2048));
    auto r = MasterRouter::Create(root_.address(), "A", 3s, {},
                                  {.home_cluster_id = "B", .copy_jitter = 0ms});
    ASSERT_TRUE(r);
    ASSERT_TRUE(Eventually([&] { return r->GetStats().copies_put == 1; }));
    EXPECT_EQ(other_.Get("mooncake-store/B/vnode_table"), Table(7, 2048));
    root_.Put("mooncake-store/A/vnode_table", Table(8, 1024));
    ASSERT_TRUE(Eventually([&] { return r->GetStats().copies_put == 2; }));
    EXPECT_EQ(other_.Get("mooncake-store/B/vnode_table"), Table(8, 1024));
    // Not on the root's own etcd under another name: the root keeps one.
    EXPECT_EQ(root_.Get("mooncake-store/B/vnode_table"), "");
    // A member standing in as the root: B's copy is a table of its own.
    auto standin = MasterRouter::Create(other_.address(), "B", 3s);
    ASSERT_TRUE(standin);
    EXPECT_EQ(standin->GetStats().table_version, 8);
    EXPECT_EQ(standin->Lookup(KeyIn(0, 1023))->leader, "10.0.0.1:50051");
}

TEST_F(TableTest, ANewerCopyIsLeftAlone) {
    root_.Put("mooncake-store/A/vnode_table", Table(7, 2048));
    other_.Put("mooncake-store/B/vnode_table", Table(9, 100));
    auto r = MasterRouter::Create(root_.address(), "A", 3s, {},
                                  {.home_cluster_id = "B", .copy_jitter = 0ms});
    ASSERT_TRUE(r);
    ASSERT_TRUE(Eventually([&] { return r->GetStats().copies_checked == 1; }));
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(r->GetStats().copies_put, 0u);
    EXPECT_EQ(VersionOf(other_.Get("mooncake-store/B/vnode_table")), 9);
}

// Many clients of a cluster at once: one puts the copy, the rest find it
// done; and no copy is put from the root's own clients.
TEST_F(TableTest, ManyClientsPutTheCopyOnce) {
    root_.Put("mooncake-store/A/vnode_table", Table(7, 2048));
    std::vector<std::unique_ptr<MasterRouter>> clients;
    for (int i = 0; i < 8; ++i) {
        clients.push_back(MasterRouter::Create(
            root_.address(), "A", 3s, {},
            {.home_cluster_id = "B", .copy_jitter = 200ms}));
    }
    auto at_root = MasterRouter::Create(root_.address(), "A", 3s, {},
                                        {.home_cluster_id = "A"});
    ASSERT_TRUE(Eventually([&] {
        uint64_t checked = 0;
        for (auto& c : clients) checked += c->GetStats().copies_checked;
        return checked == clients.size();
    }));
    uint64_t put = 0;
    for (auto& c : clients) put += c->GetStats().copies_put;
    EXPECT_EQ(put, 1u);
    EXPECT_EQ(at_root->GetStats().copies_checked, 0u);
    EXPECT_EQ(VersionOf(other_.Get("mooncake-store/B/vnode_table")), 7);
}

TEST_F(TableTest, DestroyedPromptlyWhileWaitingToCopy) {
    root_.Put("mooncake-store/A/vnode_table", Table(7, 2048));
    auto r = MasterRouter::Create(root_.address(), "A", 3s, {},
                                  {.home_cluster_id = "B", .copy_jitter = 60s});
    ASSERT_TRUE(r);
    const auto start = std::chrono::steady_clock::now();
    r.reset();
    EXPECT_LT(std::chrono::steady_clock::now() - start, 1s);
}

// -------------------------------------------------------- planning tool

TEST(VnodeTableTest, VnodesAreSharedInProportionToWeight) {
    auto json = PlanTable(3, {{"A", "etcd://10.0.0.1:2379", 1},
                              {"B", "10.0.1.1:50051", 2},
                              {"C", "etcd://10.0.2.1:2379,10.0.2.2:2379", 1}});
    ASSERT_TRUE(json) << json.error();
    auto t = CheckTable(*json);
    ASSERT_TRUE(t) << t.error();
    EXPECT_EQ(t->version, 3);
    EXPECT_EQ(t->vnodes["A"], 1024u);
    EXPECT_EQ(t->vnodes["B"], 2048u);
    EXPECT_EQ(t->vnodes["C"], 1024u);
    EXPECT_EQ(t->masters["C"], "etcd://10.0.2.1:2379,10.0.2.2:2379");
    // In the order given: A's first.
    auto parsed = ParseTable(*json);
    ASSERT_TRUE(parsed);
    EXPECT_EQ(parsed->owner[0], 0);     // A
    EXPECT_EQ(parsed->owner[1024], 1);  // B
    EXPECT_EQ(parsed->owner[4095], 2);  // C
    EXPECT_EQ(PlanTable(3, {{"A", "etcd://10.0.0.1:2379", 1},
                            {"B", "10.0.1.1:50051", 2},
                            {"C", "etcd://10.0.2.1:2379,10.0.2.2:2379", 1}}),
              json);
}

TEST(VnodeTableTest, UnevenSharesStillCoverEveryVnode) {
    std::vector<PlannedMaster> eleven;
    for (int i = 0; i < 11; ++i) {
        eleven.push_back({"m" + std::to_string(i), "10.0.0.1:1", 1.0 + i % 3});
    }
    auto t = CheckTable(*PlanTable(1, eleven));
    ASSERT_TRUE(t) << t.error();
    uint32_t total = 0;
    for (const auto& [id, n] : t->vnodes) total += n;
    EXPECT_EQ(total, kVnodes);
    // Weight 3 is three times weight 1, within one vnode.
    EXPECT_NEAR(t->vnodes["m2"], 3.0 * t->vnodes["m0"], 3);
    // A weight too small for a share still gets one.
    auto tiny = CheckTable(
        *PlanTable(1, {{"big", "10.0.0.1:1", 1e6}, {"tiny", "10.0.0.2:1", 1}}));
    ASSERT_TRUE(tiny);
    EXPECT_EQ(tiny->vnodes["tiny"], 1u);
    EXPECT_EQ(tiny->vnodes["big"], kVnodes - 1);
}

TEST(VnodeTableTest, BadPlansAreRefused) {
    EXPECT_FALSE(PlanTable(0, {{"A", "10.0.0.1:1", 1}}));
    EXPECT_FALSE(PlanTable(1, {}));
    EXPECT_FALSE(PlanTable(1, {{"A", "10.0.0.1:1", 0}}));
    EXPECT_FALSE(PlanTable(1, {{"A", "10.0.0.1:1", -1}}));
    EXPECT_FALSE(PlanTable(1, {{"A", "no-port", 1}}));
    EXPECT_FALSE(PlanTable(1, {{"", "10.0.0.1:1", 1}}));
    EXPECT_FALSE(PlanTable(1, {{std::string(64, 'x'), "10.0.0.1:1", 1}}));
    EXPECT_FALSE(
        PlanTable(1, {{"A", "10.0.0.1:1", 1}, {"A", "10.0.0.2:1", 1}}));
    EXPECT_FALSE(CheckTable("{}"));
    EXPECT_FALSE(CheckTable("not json"));
}

// A planned table, read by master-router as any other.
TEST_F(TableTest, APlannedTableIsTaken) {
    auto json =
        PlanTable(5, {{"A", root_.address(), 1}, {"B", other_.address(), 3}});
    ASSERT_TRUE(json);
    root_.Put("mooncake-store/A/vnode_table", *json);
    auto r = MasterRouter::Create(root_.address(), "A", 3s);
    ASSERT_TRUE(r);
    EXPECT_EQ(r->GetStats().table_version, 5);
    EXPECT_EQ(r->Lookup(KeyIn(0, 1023))->cluster_id, "A");
    EXPECT_EQ(r->Lookup(KeyIn(1024, 4095))->cluster_id, "B");
}

// Publishing: over an older table or none; never over a newer one.
TEST_F(TableTest, ATableIsPutOnlyOverAnOlderOne) {
    coro_io::io_context_pool pool(1);
    std::thread runner([&] { pool.run(); });
    auto* e = pool.get_executor();
    const auto endpoints = *EtcdEndpoints(root_.address());
    auto put = [&](int64_t version) {
        return async_simple::coro::syncAwait(
            PutTableIfNewer(e, endpoints, "mooncake-store/A/vnode_table",
                            Table(version, 2048), version)
                .via(e));
    };
    EXPECT_EQ(put(3), TablePut::kPut);
    EXPECT_EQ(put(3), TablePut::kNotOlder);
    EXPECT_EQ(put(2), TablePut::kNotOlder);
    EXPECT_EQ(VersionOf(root_.Get("mooncake-store/A/vnode_table")), 3);
    EXPECT_EQ(put(4), TablePut::kPut);
    EXPECT_EQ(VersionOf(root_.Get("mooncake-store/A/vnode_table")), 4);
    pool.stop();
    runner.join();
}

// ------------------------------------------------- incremental planning

// From a published table, a cluster added or taken out moves its share
// only (master-router.md 3.1); planned anew, cutting ranges again moved
// half the vnodes for a third one.
TEST(VnodeTableTest, AClusterAddedOrTakenOutMovesItsShareOnly) {
    const std::vector<PlannedMaster> two{{"A", "10.0.0.1:1", 1},
                                         {"B", "10.0.0.2:1", 1}};
    auto three = two;
    three.push_back({"C", "10.0.0.3:1", 1});
    auto v1 = PlanTable(1, two);
    ASSERT_TRUE(v1);
    auto v2 = PlanTable(2, three, *v1);
    ASSERT_TRUE(v2) << v2.error();
    auto t2 = CheckTable(*v2);
    ASSERT_TRUE(t2);
    EXPECT_EQ(t2->vnodes["A"], 1366u);
    EXPECT_EQ(t2->vnodes["B"], 1365u);
    EXPECT_EQ(t2->vnodes["C"], 1365u);
    EXPECT_EQ(*VnodesMoved(*v1, *v2), 1365u);
    EXPECT_EQ(*VnodesMoved(*v1, *PlanTable(2, three)), 2047u);

    // Taken out again: its vnodes only, to the others.
    auto v3 = PlanTable(3, two, *v2);
    ASSERT_TRUE(v3) << v3.error();
    EXPECT_EQ(*VnodesMoved(*v2, *v3), 1365u);
    EXPECT_EQ(CheckTable(*v3)->vnodes["A"], 2048u);
    EXPECT_EQ(CheckTable(*v3)->vnodes["B"], 2048u);
    // The same clusters: nothing.
    EXPECT_EQ(*VnodesMoved(*v3, *PlanTable(4, two, *v3)), 0u);
    // A weight changed: what goes over its share.
    auto v5 =
        PlanTable(5, {{"A", "10.0.0.1:1", 3}, {"B", "10.0.0.2:1", 1}}, *v3);
    ASSERT_TRUE(v5);
    EXPECT_EQ(*VnodesMoved(*v3, *v5), 1024u);
    EXPECT_EQ(CheckTable(*v5)->vnodes["A"], 3072u);
    // Not past the previous version: refused.
    EXPECT_FALSE(PlanTable(3, two, *v3));
    EXPECT_FALSE(PlanTable(9, two, "{}"));
}

// ---------------------------------------------------- registered masters

class RegistryTest : public ::testing::Test {
   protected:
    void SetUp() override {
        ASSERT_TRUE(root_.started());
        // The root's master up: members find their root.
        root_.Put("mooncake-store/A/master_view", "10.0.0.1:50051");
    }
    Registration Register(const std::string& id, const std::string& address) {
        return RegisterMaster(root_.address(), "A", id, address, 2s);
    }
    std::string RegisteredAt(const std::string& id) {
        return root_.Get("mooncake-store/A/masters/" + id);
    }
    FakeEtcd root_;
};

using RR = Registration::Result;

TEST_F(RegistryTest, AClustersMasterIsRegisteredOnceNeverOverwritten) {
    EXPECT_EQ(Register("B", "etcd://10.0.1.2:2379,10.0.1.1:2379").result,
              RR::kRegistered);
    EXPECT_EQ(RegisteredAt("B"), "etcd://10.0.1.1:2379,10.0.1.2:2379");
    // Another of its clients giving the endpoints in another order.
    EXPECT_EQ(Register("B", "etcd://10.0.1.1:2379;10.0.1.2:2379").result,
              RR::kAlready);
    // Another address under its id: refused, the registration kept.
    const auto other = Register("B", "etcd://10.0.9.9:2379");
    EXPECT_EQ(other.result, RR::kOtherAddress);
    EXPECT_EQ(other.there, "etcd://10.0.1.1:2379,10.0.1.2:2379");
    EXPECT_EQ(RegisteredAt("B"), "etcd://10.0.1.1:2379,10.0.1.2:2379");
}

// A cluster's clients all starting at once: one puts, the others find it;
// clients giving other addresses under one id: one wins, none overwrites.
TEST_F(RegistryTest, ManyClientsAtOnceRegisterOnce) {
    auto race = [&](const std::string& id, int clients, bool same) {
        std::atomic<bool> go{false};
        std::mutex mutex;
        std::vector<Registration> got;
        std::vector<std::thread> threads;
        for (int i = 0; i < clients; ++i) {
            threads.emplace_back([&, i] {
                while (!go.load()) std::this_thread::yield();
                auto r = Register(id, "etcd://10.0.2." +
                                          std::to_string(same ? 1 : i + 1) +
                                          ":2379");
                std::lock_guard lock(mutex);
                got.push_back(r);
            });
        }
        go = true;
        for (auto& t : threads) t.join();
        return got;
    };
    auto same = race("B", 32, true);
    EXPECT_EQ(
        std::count_if(same.begin(), same.end(),
                      [](auto& r) { return r.result == RR::kRegistered; }),
        1);
    EXPECT_EQ(std::count_if(same.begin(), same.end(),
                            [](auto& r) { return r.result == RR::kAlready; }),
              31);
    EXPECT_EQ(RegisteredAt("B"), "etcd://10.0.2.1:2379");

    auto apart = race("C", 16, false);
    EXPECT_EQ(
        std::count_if(apart.begin(), apart.end(),
                      [](auto& r) { return r.result == RR::kRegistered; }),
        1);
    const std::string won = RegisteredAt("C");
    for (const auto& r : apart) {
        if (r.result == RR::kRegistered) continue;
        EXPECT_EQ(r.result, RR::kOtherAddress);
        EXPECT_EQ(r.there, won);
    }
}

// Once the root's table is out, a cluster not in it waits as a candidate
// (master-router.md 3.2), not registered; those registered before, or in
// a table published before registering came in, go on.
TEST_F(RegistryTest, AClusterAfterTheTableWaitsAsACandidate) {
    EXPECT_EQ(Register("A", root_.address()).result, RR::kRegistered);
    root_.Put(
        "mooncake-store/A/vnode_table",
        TableJson(1, {{"A", root_.address()}, {"C", "etcd://10.0.3.1:2379"}},
                  {{0, 2047, "A"}, {2048, 4095, "C"}}));
    EXPECT_EQ(Register("B", "etcd://10.0.1.1:2379").result, RR::kCandidate);
    EXPECT_EQ(RegisteredAt("B"), "");
    EXPECT_EQ(root_.Get("mooncake-store/A/candidates/B"),
              "etcd://10.0.1.1:2379");
    // Another of its clients: waiting too; another address: refused.
    EXPECT_EQ(Register("B", "etcd://10.0.1.1:2379").result, RR::kCandidate);
    const auto apart = Register("B", "etcd://10.0.1.9:2379");
    EXPECT_EQ(apart.result, RR::kOtherAddress);
    EXPECT_EQ(apart.there, "etcd://10.0.1.1:2379");
    EXPECT_EQ(Register("A", root_.address()).result, RR::kAlready);
    EXPECT_EQ(Register("C", "etcd://10.0.3.1:2379").result, RR::kInTable);
    const auto moved = Register("C", "etcd://10.0.3.9:2379");
    EXPECT_EQ(moved.result, RR::kOtherAddress);
    EXPECT_EQ(moved.there, "etcd://10.0.3.1:2379");
}

TEST_F(RegistryTest, ARootNotAnsweringOrWithoutEtcdIsSaid) {
    const auto start = std::chrono::steady_clock::now();
    EXPECT_EQ(RegisterMaster("etcd://127.0.0.1:1", "A", "B",
                             "etcd://10.0.1.1:2379", 300ms)
                  .result,
              RR::kNoAnswer);
    EXPECT_LT(std::chrono::steady_clock::now() - start, 3s);
    EXPECT_EQ(RegisterMaster("10.0.0.1:50051", "A", "B", "etcd://10.0.1.1:2379",
                             300ms)
                  .result,
              RR::kBadRoot);
}

// A member's root flags naming no cluster (its id or its etcd wrong): not
// registered where no tool looks. The root's master's view, its clients'
// registration or its table: found.
TEST_F(RegistryTest, AMemberOfNoRootIsRefused) {
    EXPECT_EQ(RegisterMaster(root_.address(), "Z", "B", "etcd://10.0.1.1:2379",
                             300ms)
                  .result,
              RR::kNoRoot);
    EXPECT_EQ(root_.Get("mooncake-store/Z/masters/B"), "");
    FakeEtcd bare;
    ASSERT_TRUE(bare.started());
    EXPECT_EQ(RegisterMaster(bare.address(), "A", "B", "etcd://10.0.1.1:2379",
                             300ms)
                  .result,
              RR::kNoRoot);
    // The root's own clients look for no root.
    EXPECT_EQ(RegisterMaster(bare.address(), "A", "A", bare.address(), 300ms)
                  .result,
              RR::kRegistered);
    EXPECT_EQ(RegisterMaster(bare.address(), "A", "B", "etcd://10.0.1.1:2379",
                             300ms)
                  .result,
              RR::kRegistered);
    // Its table alone is enough too.
    FakeEtcd tabled;
    ASSERT_TRUE(tabled.started());
    tabled.Put("mooncake-store/A/vnode_table",
               TableJson(1, {{"A", tabled.address()}}, {{0, 4095, "A"}}));
    EXPECT_EQ(RegisterMaster(tabled.address(), "A", "B",
                             "etcd://10.0.1.1:2379", 300ms)
                  .result,
              RR::kCandidate);
}

TEST(SameEtcdTest, AURLsTrailingSlashIsNotInThePath) {
    EXPECT_EQ(*EtcdEndpoints("etcd://http://a:2379/; b:2379//"),
              (std::vector<std::string>{"http://a:2379", "b:2379"}));
}

TEST(SameEtcdTest, OneEtcdHoweverWritten) {
    EXPECT_TRUE(SameEtcd("etcd://a:2379;b:2379", "etcd://b:2379,a:2379"));
    EXPECT_TRUE(SameEtcd("etcd://a:2379;b:2379", "etcd://b:2379"));
    EXPECT_TRUE(SameEtcd("etcd://http://A:2379/", "etcd://a:2379"));
    EXPECT_TRUE(SameEtcd("10.0.0.1:50051", "10.0.0.1:50051"));
    EXPECT_FALSE(SameEtcd("etcd://a:2379", "etcd://c:2379"));
    EXPECT_FALSE(SameEtcd("etcd://a:2379", "etcd://a:2380"));
    EXPECT_FALSE(SameEtcd("etcd://a:2379", "a:2379"));
    EXPECT_FALSE(SameEtcd("10.0.0.1:50051", "10.0.0.2:50051"));
    EXPECT_FALSE(SameEtcd("", "etcd://a:2379"));
}

// The tool gives no vnodes to a cluster its etcd has no leader for (an id
// apart from its master's, a wrong address, the master down).
TEST_F(RegistryTest, ClustersWithoutALeaderAreFound) {
    FakeEtcd other;
    ASSERT_TRUE(other.started());
    other.Put("mooncake-store/C/master_view", "10.0.3.1:50051");
    coro_io::io_context_pool pool(1);
    std::thread runner([&] { pool.run(); });
    auto* e = pool.get_executor();
    const std::map<std::string, std::string> masters{
        {"A", root_.address()},       // led
        {"B", other.address()},       // no view under B there
        {"C", other.address()},       // led
        {"D", "etcd://127.0.0.1:1"},  // not answering
        {"E", "10.0.5.1:50051"},      // host:port: its own leader
    };
    const auto missing =
        async_simple::coro::syncAwait(WithoutLeader(e, masters).via(e));
    ASSERT_EQ(missing.size(), 2u);
    EXPECT_NE(missing.at("B").find("no master leader"), std::string::npos);
    EXPECT_NE(missing.at("D").find("did not answer"), std::string::npos);
    pool.stop();
    runner.join();
}

// The tool's publishing: the root's first table, holding the registrations
// as read; one that came meanwhile has it read and planned again.
TEST_F(RegistryTest, TheFirstTableHoldsTheRegisteredAsRead) {
    coro_io::io_context_pool pool(1);
    std::thread runner([&] { pool.run(); });
    auto* e = pool.get_executor();
    const auto endpoints = *EtcdEndpoints(root_.address());
    auto read = [&] {
        return *async_simple::coro::syncAwait(
            ReadRegistered(e, endpoints, "A").via(e));
    };
    auto first = [&](const std::string& json, int64_t at) {
        return async_simple::coro::syncAwait(
            PutFirstTable(e, endpoints, "A", json, at).via(e));
    };
    auto plan = [](const Registered& r) {
        std::vector<PlannedMaster> masters;
        for (const auto& [id, address] : r.masters) {
            masters.push_back({.cluster_id = id, .address = address});
        }
        return *PlanTable(1, masters);
    };
    ASSERT_EQ(Register("A", root_.address()).result, RR::kRegistered);
    ASSERT_EQ(Register("B", "etcd://10.0.1.1:2379").result, RR::kRegistered);
    const Registered two = read();
    ASSERT_EQ(two.masters.size(), 2u);
    EXPECT_EQ(two.masters.at("B"), "etcd://10.0.1.1:2379");
    ASSERT_EQ(Register("C", "etcd://10.0.3.1:2379").result, RR::kRegistered);
    EXPECT_EQ(first(plan(two), two.revision), FirstPut::kChanged);
    EXPECT_EQ(root_.Get("mooncake-store/A/vnode_table"), "");

    const Registered three = read();
    ASSERT_EQ(three.masters.size(), 3u);
    EXPECT_EQ(first(plan(three), three.revision), FirstPut::kPut);
    EXPECT_EQ(root_.Get("mooncake-store/A/vnode_table"), plan(three));
    EXPECT_EQ(first(plan(three), read().revision), FirstPut::kTableThere);
    EXPECT_EQ(Register("D", "etcd://10.0.4.1:2379").result, RR::kCandidate);
    pool.stop();
    runner.join();
}

// A real client's own cluster, registered but without vnodes yet: its
// leader followed and found (its memory and disk register there), no key
// sent to it; then keys go to it once the table gives it vnodes.
TEST_F(TableTest, TheHomeClusterIsFollowedBeforeTheTableHasIt) {
    auto r = MasterRouter::Create(
        root_.address(), "A", 3s, told_.Callback(),
        {.home_cluster_id = "B", .home_address = other_.address()});
    ASSERT_TRUE(r);
    ASSERT_TRUE(Eventually([&] {
        auto b = r->Get("B");
        return b && b->leader == "10.0.1.1:50051";
    }));
    EXPECT_EQ(r->OnlyCluster()->cluster_id, "A");
    EXPECT_EQ(r->Lookup(KeyIn(2048, 4095))->cluster_id, "A");
    EXPECT_EQ(r->List().size(), 2u);
    EXPECT_TRUE(Eventually([&] { return !told_.Of("B").empty(); }));
    other_.Put("mooncake-store/B/master_view", "10.0.1.2:50051");
    EXPECT_TRUE(
        Eventually([&] { return r->Get("B")->leader == "10.0.1.2:50051"; }));

    root_.Put("mooncake-store/A/vnode_table", Table(1, 2048));
    ASSERT_TRUE(Eventually([&] { return r->GetStats().table_version == 1; }));
    EXPECT_EQ(r->Lookup(KeyIn(2048, 4095))->cluster_id, "B");
    EXPECT_EQ(r->Lookup(KeyIn(2048, 4095))->leader, "10.0.1.2:50051");
    EXPECT_FALSE(r->OnlyCluster());
    EXPECT_EQ(r->List().size(), 2u);

    // A table without it: still followed, no key on it.
    root_.Put("mooncake-store/A/vnode_table",
              TableJson(2, {{"A", root_.address()}}, {{0, 4095, "A"}}));
    ASSERT_TRUE(Eventually([&] { return r->GetStats().table_version == 2; }));
    EXPECT_EQ(r->Get("B")->leader, "10.0.1.2:50051");
    EXPECT_EQ(r->Lookup(KeyIn(2048, 4095))->cluster_id, "A");
}

// ----------------------------------------------------------------- scaling

// A table in a transition (master-router.md 3.2): moved vnodes name the
// cluster they were on; it must be another one in masters.
TEST(VnodeTableTest, PreviousIsReadAndChecked) {
    const std::string moving =
        "{\"version\":2,\"masters\":{\"a\":\"10.0.0.1:1\",\"b\":\"10.0.0.2:1\"}"
        ","
        "\"vnodes\":[{\"from\":0,\"to\":99,\"master\":\"a\",\"previous\":\"b\"}"
        ","
        "{\"from\":100,\"to\":4095,\"master\":\"a\"}]}";
    auto t = ParseTable(moving);
    ASSERT_TRUE(t) << t.error();
    EXPECT_TRUE(t->transition);
    EXPECT_EQ(t->previous[0], 1);  // b
    EXPECT_EQ(t->previous[100], kNoPrevious);
    auto summary = CheckTable(moving);
    ASSERT_TRUE(summary);
    EXPECT_EQ(summary->moved, 100u);
    EXPECT_EQ(summary->previous.at("b"), 100u);
    EXPECT_EQ(summary->vnodes.at("b"), 0u);  // previous only
    auto self = moving;
    self.replace(self.find("\"previous\":\"b\""), 14, "\"previous\":\"a\"");
    EXPECT_FALSE(ParseTable(self));
    auto unknown = moving;
    unknown.replace(unknown.find("\"previous\":\"b\""), 14,
                    "\"previous\":\"z\"");
    EXPECT_FALSE(ParseTable(unknown));
    // Written without "previous":null where there is none.
    auto planned = PlanTable(1, {{"a", "10.0.0.1:1", 1}});
    ASSERT_TRUE(planned);
    EXPECT_EQ(planned->find("previous"), std::string::npos);
}

// Two clusters to three, then the third taken out: each time the moved
// vnodes only, each naming where it was; the end of each transition takes
// previous away, and the removed cluster out of masters.
TEST(VnodeTableTest, ScalingOutAndInNamesWhereEachMovedVnodeWas) {
    auto v1 = PlanTable(1, {{"a", "10.0.0.1:1", 1}, {"b", "10.0.0.2:1", 1}});
    ASSERT_TRUE(v1);
    auto out = PlanScale(*v1, {{"c", "10.0.0.3:1", 0}}, {});
    ASSERT_TRUE(out) << out.error();
    EXPECT_EQ(out->moved, 1365u);
    auto t2 = ParseTable(out->json);
    ASSERT_TRUE(t2);
    EXPECT_EQ(t2->version, 2);
    EXPECT_EQ(t2->weights.at("c"), 1);  // the others' mean
    auto had = *ParseTable(*v1);
    const std::vector<std::string> ids1{"a", "b"}, ids2{"a", "b", "c"};
    uint32_t moved = 0;
    for (uint32_t v = 0; v < kVnodes; ++v) {
        const std::string now = ids2[t2->owner[v]], was = ids1[had.owner[v]];
        if (now == was) {
            EXPECT_EQ(t2->previous[v], kNoPrevious) << v;
        } else {
            ++moved;
            EXPECT_EQ(now, "c");
            ASSERT_NE(t2->previous[v], kNoPrevious) << v;
            EXPECT_EQ(ids2[t2->previous[v]], was) << v;
        }
    }
    EXPECT_EQ(moved, 1365u);
    // One transition at a time.
    EXPECT_FALSE(PlanScale(out->json, {{"d", "10.0.0.4:1", 0}}, {}));
    auto f2 = FinishTable(out->json);
    ASSERT_TRUE(f2) << f2.error();
    EXPECT_TRUE(f2->dropped.empty());
    auto t3 = ParseTable(f2->json);
    ASSERT_TRUE(t3);
    EXPECT_FALSE(t3->transition);
    EXPECT_EQ(t3->version, 3);
    EXPECT_EQ(t3->owner, t2->owner);
    EXPECT_FALSE(FinishTable(f2->json));  // nothing to finish

    // c taken out: its vnodes to a and b, c kept as their previous.
    auto in = PlanScale(f2->json, {}, {"c"});
    ASSERT_TRUE(in) << in.error();
    EXPECT_EQ(in->moved, 1365u);
    auto s4 = CheckTable(in->json);
    ASSERT_TRUE(s4);
    EXPECT_EQ(s4->vnodes.at("c"), 0u);
    EXPECT_EQ(s4->previous.at("c"), 1365u);
    EXPECT_EQ(s4->vnodes.at("a") + s4->vnodes.at("b"), kVnodes);
    EXPECT_FALSE(s4->weights.count("c"));
    auto f4 = FinishTable(in->json);
    ASSERT_TRUE(f4);
    EXPECT_EQ(f4->dropped, std::vector<std::string>{"c"});
    auto s5 = CheckTable(f4->json);
    ASSERT_TRUE(s5);
    EXPECT_EQ(s5->masters.size(), 2u);
    EXPECT_EQ(s5->moved, 0u);
    EXPECT_EQ(s5->version, 5);

    // Refused: nothing asked, one there already, one not there, all gone.
    EXPECT_FALSE(PlanScale(f4->json, {}, {}));
    EXPECT_FALSE(PlanScale(f4->json, {{"a", "10.0.0.1:1", 0}}, {}));
    EXPECT_FALSE(PlanScale(f4->json, {}, {"z"}));
    EXPECT_FALSE(PlanScale(f4->json, {}, {"a", "b"}));
    // Out and in at once: each vnode moves once, from where it was.
    auto both = PlanScale(f4->json, {{"d", "10.0.0.4:1", 0}}, {"b"});
    ASSERT_TRUE(both) << both.error();
    auto sb = CheckTable(both->json);
    EXPECT_EQ(sb->vnodes.at("b"), 0u);
    EXPECT_EQ(sb->vnodes.at("a") + sb->vnodes.at("d"), kVnodes);
    EXPECT_EQ(sb->moved, both->moved);
}

// A table written before weights were kept: the clusters' vnodes now are
// their weights (a mean of 1), so adding one keeps their proportion.
TEST(VnodeTableTest, ATableWithoutWeightsKeepsItsProportions) {
    const std::string old =
        TableJson(1, {{"a", "10.0.0.1:1"}, {"b", "10.0.0.2:1"}},
                  {{0, 3071, "a"}, {3072, 4095, "b"}});
    auto out = PlanScale(old, {{"c", "10.0.0.3:1", 0}}, {});
    ASSERT_TRUE(out) << out.error();
    auto t = CheckTable(out->json);
    ASSERT_TRUE(t);
    EXPECT_DOUBLE_EQ(t->weights.at("a"), 1.5);
    EXPECT_DOUBLE_EQ(t->weights.at("b"), 0.5);
    EXPECT_DOUBLE_EQ(t->weights.at("c"), 1);
    EXPECT_EQ(t->vnodes.at("c"), 1365u);
    EXPECT_NEAR(double(t->vnodes.at("a")) / t->vnodes.at("b"), 3.0, 0.01);
}

// While vnodes move, a moving key's lookups name both clusters, the new
// first; nothing is one cluster any more, even every vnode on one.
TEST_F(TableTest, AMovingKeyIsLookedUpAtBothClusters) {
    root_.Put("mooncake-store/A/vnode_table",
              "{\"version\":3,\"masters\":{\"A\":\"" + root_.address() +
                  "\",\"B\":\"" + other_.address() +
                  "\"},\"vnodes\":[{\"from\":0,\"to\":2047,\"master\":\"A\"},"
                  "{\"from\":2048,\"to\":4095,\"master\":\"A\",\"previous\":"
                  "\"B\"}]}");
    auto r = MasterRouter::Create(root_.address(), "A", 3s);
    ASSERT_TRUE(r);
    ASSERT_EQ(r->GetStats().table_version, 3);
    EXPECT_FALSE(r->OnlyCluster());
    const std::string moving = KeyIn(2048, 4095), still = KeyIn(0, 2047);
    auto all = r->LookupAll(moving);
    ASSERT_TRUE(all);
    ASSERT_EQ(all->size(), 2u);
    EXPECT_EQ((*all)[0].cluster_id, "A");
    EXPECT_EQ((*all)[1].cluster_id, "B");
    EXPECT_EQ((*all)[1].leader, "10.0.1.1:50051");
    EXPECT_EQ((*all)[1].vnode, VnodeOf(moving));
    EXPECT_EQ(r->LookupAll(still)->size(), 1u);
    EXPECT_EQ(r->Lookup(moving)->cluster_id, "A");
    auto sorted = r->Sort({still, moving, still});
    ASSERT_TRUE(sorted);
    ASSERT_EQ(sorted->clusters.size(), 2u);  // A, then B only as previous
    EXPECT_EQ(sorted->clusters[0].cluster_id, "A");
    EXPECT_EQ(sorted->clusters[1].cluster_id, "B");
    EXPECT_EQ(sorted->of, (std::vector<uint32_t>{0, 0, 0}));
    EXPECT_EQ(sorted->previous,
              (std::vector<uint32_t>{MasterRouter::kNoPrevious, 1,
                                     MasterRouter::kNoPrevious}));
    // The C ABI says the same.
    master_router_t* c = master_router_create(root_.address().c_str(), "A",
                                              3000, nullptr, nullptr);
    ASSERT_NE(c, nullptr);
    master_router_route_t out[2]{};
    EXPECT_EQ(master_router_lookup_all(c, moving.data(), moving.size(), out, 2),
              2);
    EXPECT_STREQ(out[0].cluster_id, "A");
    EXPECT_STREQ(out[1].cluster_id, "B");
    EXPECT_EQ(master_router_lookup_all(c, still.data(), still.size(), out, 2),
              1);
    EXPECT_EQ(master_router_lookup_all(c, moving.data(), moving.size(), out, 1),
              2);  // only the first written
    EXPECT_EQ(master_router_lookup_all(c, nullptr, 3, out, 2),
              MASTER_ROUTER_INVALID);
    master_router_destroy(c);
    // The transition over: one cluster again.
    root_.Put("mooncake-store/A/vnode_table",
              TableJson(4, {{"A", root_.address()}}, {{0, 4095, "A"}}));
    ASSERT_TRUE(Eventually([&] { return r->GetStats().table_version == 4; }));
    EXPECT_EQ(r->OnlyCluster()->cluster_id, "A");
    EXPECT_EQ(r->LookupAll(moving)->size(), 1u);
}

// The root given another way than the table has it (';' between its
// endpoints, the table's ','; another order; a URL): the same cluster, the
// table taken, ready throughout. A cluster really moved to another etcd:
// followed there once its leader is read.
TEST_F(TableTest, TheRootSpelledAnotherWayIsTheTablesRoot) {
    const std::string ep = root_.address().substr(7);
    root_.Put("mooncake-store/A/vnode_table", Table(1, 2048));
    for (const std::string& given :
         {"etcd://" + ep + ";" + ep, "etcd://http://" + ep + "/"}) {
        auto r = MasterRouter::Create(given, "A", 3s);
        ASSERT_TRUE(r);
        EXPECT_TRUE(r->GetStats().ready) << given;
        EXPECT_EQ(r->GetStats().table_version, 1) << given;
        EXPECT_EQ(r->Lookup(KeyIn(0, 2047))->leader, "10.0.0.1:50051");
        EXPECT_EQ(r->Lookup(KeyIn(2048, 4095))->cluster_id, "B");
    }
    // B to an etcd of its own elsewhere: its leader there.
    auto r = MasterRouter::Create(root_.address(), "A", 3s);
    ASSERT_TRUE(r);
    FakeEtcd moved;
    ASSERT_TRUE(moved.started());
    moved.Put("mooncake-store/B/master_view", "10.0.9.1:50051");
    root_.Put("mooncake-store/A/vnode_table",
              TableJson(2, {{"A", root_.address()}, {"B", moved.address()}},
                        {{0, 2047, "A"}, {2048, 4095, "B"}}));
    ASSERT_TRUE(Eventually([&] { return r->GetStats().table_version == 2; }));
    EXPECT_TRUE(r->GetStats().ready);
    EXPECT_EQ(r->Lookup(KeyIn(2048, 4095))->leader, "10.0.9.1:50051");
    // Back: no change of leader lost.
    root_.Put("mooncake-store/A/vnode_table", Table(3, 2048));
    ASSERT_TRUE(Eventually([&] { return r->GetStats().table_version == 3; }));
    EXPECT_EQ(r->Lookup(KeyIn(2048, 4095))->leader, "10.0.1.1:50051");
    other_.Put("mooncake-store/B/master_view", "10.0.1.2:50051");
    EXPECT_TRUE(Eventually([&] {
        return r->Lookup(KeyIn(2048, 4095))->leader == "10.0.1.2:50051";
    }));
}

// What the real client's GET /router shows: each cluster, its vnodes and
// those moving, the home not in the table; a key's route, its previous.
TEST_F(TableTest, ThePageShowsWhatIsRoutedBy) {
    FakeEtcd home;
    ASSERT_TRUE(home.started());
    home.Put("mooncake-store/C/master_view", "10.0.2.1:50051");
    auto r = MasterRouter::Create(
        root_.address(), "A", 3s, {},
        {.home_cluster_id = "C", .home_address = home.address()});
    ASSERT_TRUE(r);
    root_.Put("mooncake-store/A/vnode_table",
              "{\"version\":3,\"masters\":{\"A\":\"" + root_.address() +
                  "\",\"B\":\"" + other_.address() +
                  "\"},\"vnodes\":[{\"from\":0,\"to\":1023,\"master\":\"B\"},"
                  "{\"from\":1024,\"to\":2047,\"master\":\"A\"},"
                  "{\"from\":2048,\"to\":4095,\"master\":\"A\",\"previous\":"
                  "\"B\"}]}");
    ASSERT_TRUE(Eventually([&] {
        auto v = r->Describe();
        return v.ready && v.table_version == 3 && v.clusters.size() == 3 &&
               v.clusters[2].leader == "10.0.2.1:50051";
    }));
    const auto v = r->Describe();
    EXPECT_EQ(v.root_cluster_id, "A");
    EXPECT_EQ(v.home_cluster_id, "C");
    EXPECT_EQ(v.moving_vnodes, 2048u);
    const auto& a = v.clusters[0];
    EXPECT_EQ(a.cluster_id, "A");
    EXPECT_EQ(a.address, root_.address());
    EXPECT_EQ(a.leader, "10.0.0.1:50051");
    EXPECT_EQ(a.vnodes, 3072u);
    EXPECT_EQ(a.moving_in, 2048u);
    EXPECT_EQ(a.moving_out, 0u);
    EXPECT_TRUE(a.in_table);
    const auto& b = v.clusters[1];
    EXPECT_EQ(b.cluster_id, "B");
    EXPECT_EQ(b.address, other_.address());
    EXPECT_EQ(b.vnodes, 1024u);
    EXPECT_EQ(b.moving_in, 0u);
    EXPECT_EQ(b.moving_out, 2048u);
    const auto& c = v.clusters[2];
    EXPECT_EQ(c.cluster_id, "C");
    EXPECT_EQ(c.address, home.address());
    EXPECT_EQ(c.vnodes, 0u);
    EXPECT_FALSE(c.in_table);

    const auto page = RouterPage(*r);
    EXPECT_TRUE(page.ok);
    EXPECT_NE(page.json.find("\"moving_vnodes\":2048"), std::string::npos)
        << page.json;
    EXPECT_NE(page.json.find("\"cluster_id\":\"C\""), std::string::npos);
    EXPECT_NE(page.json.find("\"in_table\":false"), std::string::npos);

    const std::string moving = KeyIn(2048, 4095), still = KeyIn(0, 1023);
    const auto m = RouterPage(*r, moving);
    EXPECT_TRUE(m.ok);
    EXPECT_NE(m.json.find("\"vnode\":" + std::to_string(VnodeOf(moving))),
              std::string::npos)
        << m.json;
    EXPECT_NE(m.json.find("\"cluster\":{\"cluster_id\":\"A\""),
              std::string::npos)
        << m.json;
    EXPECT_NE(m.json.find("\"previous\":{\"cluster_id\":\"B\""),
              std::string::npos)
        << m.json;
    const auto s = RouterPage(*r, still);
    EXPECT_NE(s.json.find("\"cluster\":{\"cluster_id\":\"B\""),
              std::string::npos)
        << s.json;
    EXPECT_NE(s.json.find("\"previous\":null"), std::string::npos) << s.json;
    // A key is any bytes: escaped.
    const auto q = RouterPage(*r, "a\"b");
    EXPECT_NE(q.json.find("\"key\":\"a\\\"b\""), std::string::npos) << q.json;

    // Not ready (its root's etcd away): said, no key routed.
    auto away = MasterRouter::Create("etcd://127.0.0.1:1", "A", 0ms);
    ASSERT_TRUE(away);
    EXPECT_FALSE(away->Describe().ready);
    EXPECT_FALSE(RouterPage(*away, "k").ok);
    EXPECT_TRUE(RouterPage(*away).ok);
}

// The whole of it on the root's etcd: a cluster after the table waits as a
// candidate; added, it is registered and given vnodes in one transaction;
// a registration meanwhile has the tool read again; removed and finished,
// its registration goes, and registering again it waits once more.
TEST_F(RegistryTest, ACandidateAddedThenRemovedWaitsAgain) {
    coro_io::io_context_pool pool(1);
    std::thread runner([&] { pool.run(); });
    auto* e = pool.get_executor();
    const auto endpoints = *EtcdEndpoints(root_.address());
    auto read = [&] {
        return *async_simple::coro::syncAwait(
            ReadRegistered(e, endpoints, "A").via(e));
    };
    auto table = [&] {
        return *async_simple::coro::syncAwait(
            EtcdGet(e, endpoints, "mooncake-store/A/vnode_table", 2s).via(e));
    };
    auto put = [&](const std::string& json, const EtcdKey& t,
                   const Registered& r,
                   const std::map<std::string, std::string>& admit,
                   const std::vector<std::string>& drop) {
        return async_simple::coro::syncAwait(
            PutScaledTable(e, endpoints, "A", json, t.mod_revision, r, admit,
                           drop)
                .via(e));
    };
    ASSERT_EQ(Register("A", root_.address()).result, RR::kRegistered);
    ASSERT_EQ(Register("B", "etcd://10.0.1.1:2379").result, RR::kRegistered);
    const Registered two = read();
    std::vector<PlannedMaster> first;
    for (const auto& [id, address] : two.masters)
        first.push_back({id, address});
    ASSERT_EQ(
        async_simple::coro::syncAwait(
            PutFirstTable(e, endpoints, "A", *PlanTable(1, first), two.revision)
                .via(e)),
        FirstPut::kPut);

    ASSERT_EQ(Register("C", "etcd://10.0.3.1:2379").result, RR::kCandidate);
    Registered r = read();
    EXPECT_EQ(r.candidates.at("C"), "etcd://10.0.3.1:2379");
    EtcdKey t = table();
    auto add = PlanScale(t.value, {{"C", r.candidates.at("C"), 0}}, {});
    ASSERT_TRUE(add);
    // A candidate came meanwhile: not put, read again.
    ASSERT_EQ(Register("D", "etcd://10.0.4.1:2379").result, RR::kCandidate);
    EXPECT_EQ(put(add->json, t, r, {{"C", r.candidates.at("C")}}, {}),
              ScalePut::kChanged);
    r = read();
    EXPECT_EQ(put(add->json, t, r, {{"C", r.candidates.at("C")}}, {}),
              ScalePut::kPut);
    EXPECT_EQ(root_.Get("mooncake-store/A/vnode_table"), add->json);
    EXPECT_EQ(RegisteredAt("C"), "etcd://10.0.3.1:2379");
    EXPECT_EQ(root_.Get("mooncake-store/A/candidates/C"), "");
    EXPECT_EQ(root_.Get("mooncake-store/A/candidates/D"),
              "etcd://10.0.4.1:2379");  // only the one named
    EXPECT_EQ(Register("C", "etcd://10.0.3.1:2379").result, RR::kAlready);
    // The table as read moved on: not put over.
    EXPECT_EQ(put(add->json, t, read(), {}, {}), ScalePut::kChanged);

    // The transition over, then B taken out and finished.
    t = table();
    auto end = FinishTable(t.value);
    ASSERT_TRUE(end);
    ASSERT_EQ(put(end->json, t, read(), {}, end->dropped), ScalePut::kPut);
    t = table();
    auto out = PlanScale(t.value, {}, {"B"});
    ASSERT_TRUE(out);
    ASSERT_EQ(put(out->json, t, read(), {}, {}), ScalePut::kPut);
    // During it B is still registered: its clients restart as before.
    EXPECT_EQ(Register("B", "etcd://10.0.1.1:2379").result, RR::kAlready);
    t = table();
    end = FinishTable(t.value);
    ASSERT_TRUE(end);
    EXPECT_EQ(end->dropped, std::vector<std::string>{"B"});
    ASSERT_EQ(put(end->json, t, read(), {}, end->dropped), ScalePut::kPut);
    EXPECT_EQ(RegisteredAt("B"), "");
    EXPECT_EQ(Register("B", "etcd://10.0.1.1:2379").result, RR::kCandidate);
    EXPECT_FALSE(CheckTable(table().value)->masters.count("B"));
    pool.stop();
    runner.join();
}

// ----------------------------------------------------------------- C ABI

struct CTold {
    std::mutex mutex;
    std::vector<master_router_route_t> routes;
    static void Cb(void* user, const master_router_route_t* now) {
        auto* self = static_cast<CTold*>(user);
        std::lock_guard lock(self->mutex);
        self->routes.push_back(*now);
    }
    size_t size() {
        std::lock_guard lock(mutex);
        return routes.size();
    }
};

TEST_F(TableTest, TheCAbiIsTheSame) {
    root_.Put("mooncake-store/A/vnode_table", Table(7, 2048));
    CTold told;
    master_router_t* r = master_router_create(root_.address().c_str(), "A",
                                              3000, &CTold::Cb, &told);
    ASSERT_NE(r, nullptr);
    const std::string b = KeyIn(2048, 4095);
    master_router_route_t out{};
    ASSERT_EQ(master_router_lookup(r, b.data(), b.size(), &out),
              MASTER_ROUTER_OK);
    EXPECT_STREQ(out.cluster_id, "B");
    EXPECT_STREQ(out.leader, "10.0.1.1:50051");
    EXPECT_EQ(out.table_version, 7);
    EXPECT_EQ(out.vnode, VnodeOf(b));
    ASSERT_EQ(master_router_get(r, "A", &out), MASTER_ROUTER_OK);
    EXPECT_EQ(out.vnode, MASTER_ROUTER_PINNED);
    EXPECT_EQ(master_router_get(r, "Z", &out), MASTER_ROUTER_NOT_FOUND);
    master_router_route_t all[1];
    EXPECT_EQ(master_router_list(r, all, 1), 2);  // only the first written
    EXPECT_STREQ(all[0].cluster_id, "A");
    // No leader: the cluster filled, the leader empty.
    other_.Delete("mooncake-store/B/master_view");
    ASSERT_TRUE(Eventually([&] {
        return master_router_lookup(r, b.data(), b.size(), &out) ==
               MASTER_ROUTER_NO_LEADER;
    }));
    EXPECT_STREQ(out.cluster_id, "B");
    EXPECT_STREQ(out.leader, "");
    EXPECT_TRUE(Eventually([&] { return told.size() >= 3; }));
    master_router_destroy(r);
    const size_t after = told.size();
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(told.size(), after);
    EXPECT_EQ(master_router_create("no-port", "A", 0, nullptr, nullptr),
              nullptr);
}

}  // namespace
}  // namespace mooncake::v2::master_router
