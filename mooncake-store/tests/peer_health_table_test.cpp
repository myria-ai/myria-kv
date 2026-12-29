// Unit tests of PeerHealthTable: refusal of requests to peers found
// unreachable, probing in the background (never by a request), recovery and
// forgetting, on an injected clock.

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <future>
#include <string>
#include <thread>

#include "peer_health_table.h"

namespace mooncake {
namespace {

using namespace std::chrono_literals;

class PeerHealthTableTest : public ::testing::Test {
   protected:
    PeerHealthTable::Options Opts() {
        PeerHealthTable::Options options;
        options.probe_every = 3000ms;
        options.forget_after = 60000ms;
        options.enabled = true;
        return options;
    }

    std::chrono::steady_clock::time_point now_{};
    std::atomic<int> probes_{0};
    std::atomic<bool> answer_{false};
    PeerHealthTable table_{"Peer",
                           [this](const std::string&) {
                               ++probes_;
                               return answer_.load();
                           },
                           Opts(), [this] { return now_; }};
};

TEST_F(PeerHealthTableTest, UnknownPeerIsAdmitted) {
    EXPECT_TRUE(table_.Admit("10.0.0.1:1"));
    EXPECT_FALSE(table_.IsKnownDown("10.0.0.1:1"));
}

TEST_F(PeerHealthTableTest, UnreachablePeerIsRefusedAndRequestsNeverProbe) {
    EXPECT_TRUE(table_.PeerUnreachable("a", "test"));
    EXPECT_FALSE(table_.PeerUnreachable("a", "test"));  // logged once
    for (int i = 0; i < 100; ++i) EXPECT_FALSE(table_.Admit("a"));
    EXPECT_TRUE(table_.Admit("b"));  // other peers unaffected

    now_ += 10000ms;  // well past the probe period: still no request probes
    for (int i = 0; i < 100; ++i) EXPECT_FALSE(table_.Admit("a"));
    EXPECT_EQ(probes_.load(), 0);

    auto c = table_.counters();
    EXPECT_EQ(c.peers_found_unreachable, 1u);
    EXPECT_EQ(c.requests_refused, 200u);
    EXPECT_EQ(c.probes, 0u);
}

TEST_F(PeerHealthTableTest, ProbedEveryPeriodInTheBackground) {
    table_.PeerUnreachable("a", "test");
    now_ += 2999ms;
    table_.ProbeDuePeers();
    EXPECT_EQ(probes_.load(), 0);

    now_ += 1ms;
    table_.ProbeDuePeers();  // not answered
    EXPECT_EQ(probes_.load(), 1);
    EXPECT_FALSE(table_.Admit("a"));

    now_ += 2999ms;
    table_.ProbeDuePeers();
    EXPECT_EQ(probes_.load(), 1);
    now_ += 1ms;
    table_.ProbeDuePeers();
    EXPECT_EQ(probes_.load(), 2);
    EXPECT_TRUE(table_.IsKnownDown("a"));
}

TEST_F(PeerHealthTableTest, AnsweredProbeBringsPeerBack) {
    table_.PeerUnreachable("a", "test");
    answer_ = true;
    now_ += 3000ms;
    table_.ProbeDuePeers();
    EXPECT_FALSE(table_.IsKnownDown("a"));
    EXPECT_TRUE(table_.Admit("a"));
    auto c = table_.counters();
    EXPECT_EQ(c.probes, 1u);
    EXPECT_EQ(c.probes_answered, 1u);
    // Found unreachable again, it is refused again.
    EXPECT_TRUE(table_.PeerUnreachable("a", "test"));
    EXPECT_FALSE(table_.Admit("a"));
}

TEST_F(PeerHealthTableTest, PeersAreProbedConcurrently) {
    std::promise<void> both_started;
    std::shared_future<void> both = both_started.get_future().share();
    std::atomic<int> started{0};
    PeerHealthTable table(
        "Peer",
        [&](const std::string&) {
            if (++started == 2) both_started.set_value();
            // Each probe waits for the other: run one after the other, the
            // first would time out.
            return both.wait_for(5s) == std::future_status::ready;
        },
        Opts(), [this] { return now_; });
    table.PeerUnreachable("a", "test");
    table.PeerUnreachable("b", "test");
    now_ += 3000ms;
    table.ProbeDuePeers();
    EXPECT_EQ(started.load(), 2);
    EXPECT_FALSE(table.IsKnownDown("a"));
    EXPECT_FALSE(table.IsKnownDown("b"));
}

TEST_F(PeerHealthTableTest, PeerNoRequestWantsIsForgotten) {
    table_.PeerUnreachable("a", "test");
    table_.PeerUnreachable("b", "test");
    now_ += 50000ms;
    EXPECT_TRUE(table_.IsDown("b"));  // a read passing over b wants it
    now_ += 10000ms;
    table_.ProbeDuePeers();
    EXPECT_FALSE(table_.IsKnownDown("a"));
    EXPECT_TRUE(table_.Admit("a"));  // the next request goes out
    EXPECT_TRUE(table_.IsKnownDown("b"));
    EXPECT_EQ(table_.counters().peers_forgotten, 1u);
}

TEST_F(PeerHealthTableTest, DisabledTableAdmitsEverything) {
    auto options = Opts();
    options.enabled = false;
    PeerHealthTable table(
        "Peer", [](const std::string&) { return false; }, options,
        [this] { return now_; });
    EXPECT_FALSE(table.PeerUnreachable("a", "test"));
    EXPECT_TRUE(table.Admit("a"));
    EXPECT_FALSE(table.IsDown("a"));
}

TEST_F(PeerHealthTableTest, ObserverSeesEventsUntilCleared) {
    int opened = 0, refused = 0, recovered = 0;
    const auto token = table_.SetObserver(
        [&](PeerHealthTable::Event event, const std::string&) {
            if (event == PeerHealthTable::Event::kOpened) ++opened;
            if (event == PeerHealthTable::Event::kRefused) ++refused;
            if (event == PeerHealthTable::Event::kRecovered) ++recovered;
        });
    table_.PeerUnreachable("a", "test");
    table_.Admit("a");
    answer_ = true;
    now_ += 3000ms;
    table_.ProbeDuePeers();
    EXPECT_EQ(opened, 1);
    EXPECT_EQ(refused, 1);
    EXPECT_EQ(recovered, 1);

    table_.ClearObserver(token + 1);  // someone else's token: kept
    table_.PeerUnreachable("a", "test");
    EXPECT_EQ(opened, 2);
    table_.ClearObserver(token);
    table_.Admit("a");
    EXPECT_EQ(refused, 1);
}

TEST(PeerHealthTableThreadTest, BackgroundThreadProbesOnItsOwn) {
    PeerHealthTable::Options options;
    options.probe_every = 50ms;
    options.tick = 10ms;
    options.enabled = true;
    std::atomic<int> probes{0};
    PeerHealthTable table(
        "Peer",
        [&](const std::string&) { return ++probes >= 2; },  // 2nd answers
        options);
    table.Start();
    table.PeerUnreachable("a", "test");
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (table.IsKnownDown("a") &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(10ms);
    }
    EXPECT_FALSE(table.IsKnownDown("a"));
    EXPECT_EQ(probes.load(), 2);
    table.Stop();
}

}  // namespace
}  // namespace mooncake
