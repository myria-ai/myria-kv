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

#include "ha/simple_ha/simple_ha_wal.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "ha/simple_ha/simple_ha_wal_codec.h"

namespace mooncake::ha::simple_ha {
namespace {

using namespace std::chrono_literals;

ObjectRecord MakeObject(const std::string& key, uint64_t size = 1) {
    ObjectRecord record;
    record.tenant_id = TenantId("tenant");
    record.key = key;
    record.size = size;
    return record;
}

SegmentRecord MakeSegment(UUID id) {
    SegmentRecord record;
    record.kind = SegmentKind::kMemory;
    record.id = id;
    record.client_id = UUID{1, 1};
    record.name = "segment";
    record.base = 0x1000;
    record.size = 0x1000;
    record.te_endpoint = "10.0.0.1:1234";
    return record;
}

TEST(SimpleHAWalTest, RejectsStaleSessionBeforeReadingRing) {
    SimpleHAWal wal("inc-1", 8);
    wal.AppendSet(MakeObject("key"));

    auto result = wal.PullWal("inc-0", 1, 8);
    EXPECT_EQ(result.status, SimpleHAPullStatus::kSessionMismatch);
    EXPECT_EQ(result.incarnation, "inc-1");
    EXPECT_TRUE(result.entries.empty());
    EXPECT_EQ(result.last_seq, 1u);
}

TEST(SimpleHAWalTest, AppendsAllOpsAndPullsInOrder) {
    SimpleHAWal wal("inc-1", 8);
    EXPECT_EQ(wal.AppendSet(MakeObject("set")), 1u);
    EXPECT_EQ(wal.AppendDel(TenantId("tenant"), "del"), 2u);
    EXPECT_EQ(wal.AppendMount(MakeSegment(UUID{2, 2})), 3u);
    EXPECT_EQ(wal.AppendUnmount(UUID{2, 2}), 4u);
    EXPECT_EQ(wal.AppendUpdate(MakeSegment(UUID{3, 3})), 5u);

    auto result = wal.PullWal("inc-1", 1, 8);
    ASSERT_EQ(result.status, SimpleHAPullStatus::kOk);
    ASSERT_EQ(result.entries.size(), 5u);
    EXPECT_EQ(result.next_seq, 6u);
    EXPECT_EQ(result.last_seq, 5u);
    EXPECT_EQ(result.incarnation, "inc-1");

    EXPECT_EQ(result.entries[0]->op, WalOp::kSetObject);
    EXPECT_EQ(result.entries[1]->op, WalOp::kDelObject);
    EXPECT_EQ(result.entries[2]->op, WalOp::kMountSegment);
    EXPECT_EQ(result.entries[3]->op, WalOp::kUnmountSegment);
    EXPECT_EQ(result.entries[4]->op, WalOp::kUpdateSegment);
    EXPECT_EQ(std::get<WalDelObject>(result.entries[1]->payload).key, "del");
}

TEST(SimpleHAWalTest, PullStatusesTrackRingWindow) {
    SimpleHAWal wal("inc-1", 2);
    wal.AppendSet(MakeObject("a"));
    wal.AppendSet(MakeObject("b"));
    wal.AppendSet(MakeObject("c"));  // overwrites "a"

    EXPECT_EQ(wal.PullWal("inc-1", 1, 8).status,
              SimpleHAPullStatus::kGap);
    EXPECT_EQ(wal.PullWal("inc-1", 2, 1).status,
              SimpleHAPullStatus::kOk);
    EXPECT_EQ(wal.PullWal("inc-1", 4, 8).status,
              SimpleHAPullStatus::kCaughtUp);

    auto invalid = wal.PullWal("inc-1", 5, 8);
    EXPECT_EQ(invalid.status, SimpleHAPullStatus::kInvalidSequence);
    EXPECT_EQ(invalid.last_seq, 3u);
}

TEST(SimpleHAWalTest, BatchesAreTheSameAfterSessionRecheck) {
    SimpleHAWal wal("inc-1", 16);
    for (int i = 0; i < 5; ++i) {
        wal.AppendSet(MakeObject("key-" + std::to_string(i)));
    }
    auto first = wal.PullWal("inc-1", 1, 2);
    ASSERT_EQ(first.status, SimpleHAPullStatus::kOk);
    ASSERT_EQ(first.entries.size(), 2u);
    EXPECT_EQ(first.entries[0]->seq, 1u);
    EXPECT_EQ(first.entries[1]->seq, 2u);

    auto second = wal.PullWal("inc-1", first.next_seq, 2);
    ASSERT_EQ(second.status, SimpleHAPullStatus::kOk);
    EXPECT_EQ(second.entries[0]->seq, 3u);
    EXPECT_EQ(second.entries[1]->seq, 4u);
    EXPECT_EQ(second.next_seq, 5u);
}

TEST(SimpleHAWalTest, ReportsRingCapacityAndProgress) {
    SimpleHAWal wal("inc-1", 4);
    EXPECT_EQ(wal.capacity(), 4u);
    EXPECT_EQ(wal.first_seq(), 1u);
    EXPECT_EQ(wal.last_seq(), 0u);
    EXPECT_EQ(wal.next_seq(), 1u);
    EXPECT_EQ(wal.size(), 0u);

    wal.AppendSet(MakeObject("a"));
    EXPECT_EQ(wal.size(), 1u);
    wal.AppendSet(MakeObject("b"));
    wal.AppendSet(MakeObject("c"));
    wal.AppendSet(MakeObject("d"));
    wal.AppendSet(MakeObject("e"));
    EXPECT_EQ(wal.first_seq(), 2u);
    EXPECT_EQ(wal.last_seq(), 5u);
    EXPECT_EQ(wal.overwritten_entries(), 1u);
}

// -- PullWal long polling
// ------------------------------------------------------

using Clock = std::chrono::steady_clock;
using WakeReason = SimpleHAWal::WakeReason;

// Records how a waiter was woken; -1 = not woken.
struct WakeLog {
    std::vector<WakeReason> reasons;
    SimpleHAWal::WakeFn Fn() {
        return [this](WakeReason reason) { reasons.push_back(reason); };
    }
};

TEST(SimpleHAWalTest, ParkedPullIsWokenOnceByTheNextAppend) {
    SimpleHAWal wal("inc-1", 8);
    WakeLog log;
    ASSERT_TRUE(
        wal.AddPullWaiter(wal.last_seq(), Clock::now() + 10s, log.Fn()));
    EXPECT_EQ(wal.pull_waiter_count(), 1u);
    EXPECT_TRUE(log.reasons.empty());

    wal.AppendSet(MakeObject("a"));
    ASSERT_EQ(log.reasons, std::vector<WakeReason>{WakeReason::kAppended});
    EXPECT_EQ(wal.pull_waiter_count(), 0u);
    // Woken once: later appends find no waiter.
    wal.AppendDel(TenantId::Default(), "a");
    EXPECT_EQ(log.reasons.size(), 1u);
}

TEST(SimpleHAWalTest, EveryAppendKindWakesParkedPulls) {
    SimpleHAWal wal("inc-1", 16);
    const std::vector<std::function<void()>> appends = {
        [&] { wal.AppendSet(MakeObject("a")); },
        [&] { wal.AppendDel(TenantId::Default(), "a"); },
        [&] { wal.AppendMount(SegmentRecord{}); },
        [&] { wal.AppendUnmount(UUID{1, 1}); },
        [&] { wal.AppendUpdate(SegmentRecord{}); },
    };
    for (size_t i = 0; i < appends.size(); ++i) {
        WakeLog log;
        ASSERT_TRUE(
            wal.AddPullWaiter(wal.last_seq(), Clock::now() + 10s, log.Fn()));
        appends[i]();
        EXPECT_EQ(log.reasons, std::vector<WakeReason>{WakeReason::kAppended})
            << "append kind " << i;
    }
}

TEST(SimpleHAWalTest, ExpiryWakesOnlyPullsPastTheirDeadline) {
    SimpleHAWal wal("inc-1", 8);
    const auto now = Clock::now();
    WakeLog early;
    WakeLog late;
    ASSERT_TRUE(wal.AddPullWaiter(wal.last_seq(), now + 100ms, early.Fn()));
    ASSERT_TRUE(wal.AddPullWaiter(wal.last_seq(), now + 10s, late.Fn()));

    wal.ExpirePullWaiters(now + 50ms);
    EXPECT_TRUE(early.reasons.empty());
    wal.ExpirePullWaiters(now + 200ms);
    EXPECT_EQ(early.reasons, std::vector<WakeReason>{WakeReason::kExpired});
    EXPECT_TRUE(late.reasons.empty());
    EXPECT_EQ(wal.pull_waiter_count(), 1u);

    wal.AppendSet(MakeObject("a"));
    EXPECT_EQ(late.reasons, std::vector<WakeReason>{WakeReason::kAppended});
}

TEST(SimpleHAWalTest, CloseWakesEveryPullAndRefusesNewOnes) {
    SimpleHAWal wal("inc-1", 8);
    WakeLog first;
    WakeLog second;
    ASSERT_TRUE(
        wal.AddPullWaiter(wal.last_seq(), Clock::now() + 10s, first.Fn()));
    ASSERT_TRUE(
        wal.AddPullWaiter(wal.last_seq(), Clock::now() + 10s, second.Fn()));
    wal.ClosePullWaiters();
    EXPECT_EQ(first.reasons, std::vector<WakeReason>{WakeReason::kClosed});
    EXPECT_EQ(second.reasons, std::vector<WakeReason>{WakeReason::kClosed});

    WakeLog refused;
    EXPECT_FALSE(
        wal.AddPullWaiter(wal.last_seq(), Clock::now() + 10s, refused.Fn()));
    EXPECT_TRUE(refused.reasons.empty());
    EXPECT_EQ(wal.pull_waiter_count(), 0u);
}

// An append between the caller's pull and the registration saw no waiter, so
// the registration must notice it and hand the request back.
TEST(SimpleHAWalTest, RegistrationAfterAMissedAppendIsRefused) {
    SimpleHAWal wal("inc-1", 8);
    const WalSeq seen = wal.last_seq();
    wal.AppendSet(MakeObject("a"));
    WakeLog log;
    EXPECT_FALSE(wal.AddPullWaiter(seen, Clock::now() + 10s, log.Fn()));
    EXPECT_TRUE(log.reasons.empty());
    EXPECT_EQ(wal.pull_waiter_count(), 0u);
}

TEST(SimpleHAWalTest, ParkedPullsAreBounded) {
    SimpleHAWal wal("inc-1", 8);
    std::vector<WakeLog> logs(SimpleHAWal::kMaxPullWaiters + 1);
    for (size_t i = 0; i < SimpleHAWal::kMaxPullWaiters; ++i) {
        ASSERT_TRUE(wal.AddPullWaiter(wal.last_seq(), Clock::now() + 10s,
                                      logs[i].Fn()));
    }
    EXPECT_FALSE(wal.AddPullWaiter(wal.last_seq(), Clock::now() + 10s,
                                   logs.back().Fn()));
    wal.AppendSet(MakeObject("a"));
    for (size_t i = 0; i < SimpleHAWal::kMaxPullWaiters; ++i) {
        EXPECT_EQ(logs[i].reasons.size(), 1u);
    }
    EXPECT_TRUE(logs.back().reasons.empty());
}

// Registration races appends from other threads: every parked pull is woken
// exactly once, or refused at registration.
TEST(SimpleHAWalTest, ConcurrentAppendsWakeEachParkedPullExactlyOnce) {
    SimpleHAWal wal("inc-1", 1 << 16);
    std::atomic<bool> stop{false};
    std::thread writer([&] {
        for (int i = 0; !stop.load(); ++i) {
            wal.AppendSet(MakeObject("k" + std::to_string(i % 64)));
        }
    });
    constexpr int kRounds = 2000;
    int parked = 0;
    for (int round = 0; round < kRounds; ++round) {
        auto woken = std::make_shared<std::atomic<int>>(0);
        if (wal.AddPullWaiter(wal.last_seq(), Clock::now() + 10s,
                              [woken](WakeReason) { woken->fetch_add(1); })) {
            ++parked;
            const auto deadline = Clock::now() + 2s;
            while (woken->load() == 0 && Clock::now() < deadline) {
                std::this_thread::yield();
            }
        }
        EXPECT_LE(woken->load(), 1);
    }
    stop.store(true);
    writer.join();
    wal.ClosePullWaiters();
    EXPECT_EQ(wal.pull_waiter_count(), 0u);
    EXPECT_GT(parked, 0);
}

TEST(SimpleHAWalTest, PullWalEncodedHandlesAllStatusesAndMaxBytes) {
    constexpr size_t kMaxBytes = 16 * 1024;
    SimpleHAWal wal("inc-enc", 1000, kMaxBytes);
    EXPECT_EQ(wal.max_bytes(), kMaxBytes);
    EXPECT_EQ(wal.bytes_used(), 0u);

    auto mismatch = wal.PullWalEncoded("wrong-inc", 1, 8);
    EXPECT_EQ(mismatch.status, SimpleHAPullStatus::kSessionMismatch);
    EXPECT_EQ(mismatch.incarnation, "inc-enc");
    EXPECT_EQ(mismatch.last_seq, 0u);

    auto caught_up = wal.PullWalEncoded("inc-enc", 1, 8);
    EXPECT_EQ(caught_up.status, SimpleHAPullStatus::kCaughtUp);
    EXPECT_EQ(caught_up.next_seq, 1u);

    wal.AppendSet(MakeObject("k1", 128));
    wal.AppendDel(TenantId("tenant"), "k1");
    EXPECT_GT(wal.bytes_used(), 0u);

    auto ok = wal.PullWalEncoded("inc-enc", 1, 8);
    ASSERT_EQ(ok.status, SimpleHAPullStatus::kOk);
    ASSERT_EQ(ok.entries.size(), 2u);
    EXPECT_EQ(ok.next_seq, 3u);
    EXPECT_EQ(ok.last_seq, 2u);

    auto decoded0 = DecodeWalEntry(ok.entries[0]);
    ASSERT_TRUE(decoded0.has_value());
    EXPECT_EQ(decoded0->seq, 1u);
    EXPECT_EQ(decoded0->op, WalOp::kSetObject);
    EXPECT_EQ(std::get<ObjectRecord>(decoded0->payload).key, "k1");

    auto decoded1 = DecodeWalEntry(ok.entries[1]);
    ASSERT_TRUE(decoded1.has_value());
    EXPECT_EQ(decoded1->seq, 2u);
    EXPECT_EQ(decoded1->op, WalOp::kDelObject);
    EXPECT_EQ(std::get<WalDelObject>(decoded1->payload).key, "k1");

    auto invalid = wal.PullWalEncoded("inc-enc", 10, 8);
    EXPECT_EQ(invalid.status, SimpleHAPullStatus::kInvalidSequence);

    // Trigger max_bytes chunk eviction and verify kGap.
    for (int i = 0; i < 400; ++i) {
        wal.AppendDel(TenantId::Default(),
                      std::string(100, 'a') + std::to_string(i));
    }
    EXPECT_GT(wal.first_seq(), 1u);
    EXPECT_EQ(wal.PullWalEncoded("inc-enc", 1, 8).status,
              SimpleHAPullStatus::kGap);
}

}  // namespace
}  // namespace mooncake::ha::simple_ha
