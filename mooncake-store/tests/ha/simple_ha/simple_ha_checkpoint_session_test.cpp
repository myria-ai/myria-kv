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

#include "ha/simple_ha/simple_ha_checkpoint_session.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "ha/simple_ha/simple_ha_metrics.h"

namespace mooncake::ha::simple_ha {
namespace {

std::vector<uint8_t> Bytes(const std::string& value) {
    return std::vector<uint8_t>(value.begin(), value.end());
}

SimpleHAConfig MakeConfig() {
    SimpleHAConfig config;
    config.checkpoint_session_timeout_ms = 1000;
    return config;
}

class CheckpointSessionTest : public ::testing::Test {
   protected:
    void SetUp() override {
        tenants_ = {"tenant-a", "tenant-b"};
        segments_ = {SegmentRecord{}};
        shards_ = {"tenant-a/0-bytes", "tenant-b/0-bytes",
                   "tenant-b/1-bytes"};
        base_calls_ = 0;
        shard_calls_ = 0;
        session_ = std::make_unique<SimpleHACheckpointSession>(
            MakeConfig(),
            [this] {
                ++base_calls_;
                return tl::expected<std::pair<IncarnationId, WalSeq>,
                                    std::string>(
                    std::make_pair(std::string("inc-1"), WalSeq{42}));
            },
            [this] { return tenants_; },
            [this] {
                return tl::expected<std::vector<SegmentRecord>, std::string>(
                    segments_);
            },
            [this](const std::string& tenant, uint32_t shard_index) {
                ++shard_calls_;
                const std::string key =
                    tenant + "/" + std::to_string(shard_index) + "-bytes";
                if (key == "tenant-a/0-bytes") {
                    return tl::expected<std::vector<uint8_t>, std::string>(
                        Bytes("abcdefgh"));
                }
                if (key == "tenant-b/1-bytes") {
                    return tl::expected<std::vector<uint8_t>, std::string>(
                        Bytes("XYZ"));
                }
                return tl::expected<std::vector<uint8_t>, std::string>(
                    std::vector<uint8_t>{});
            });
    }

    std::vector<std::string> tenants_;
    std::vector<SegmentRecord> segments_;
    std::vector<std::string> shards_;
    int base_calls_{0};
    int shard_calls_{0};
    std::unique_ptr<SimpleHACheckpointSession> session_;
};

TEST_F(CheckpointSessionTest, BeginReturnsSortedTenantsAndBase) {
    tenants_ = {"tenant-b", "tenant-a"};
    auto begin = session_->Begin();
    ASSERT_EQ(begin.status, CheckpointStatus::kOk);
    EXPECT_FALSE(begin.checkpoint_id.empty());
    EXPECT_EQ(begin.incarnation, "inc-1");
    EXPECT_EQ(begin.base_seq, 42u);
    EXPECT_EQ(begin.tenants,
              (std::vector<std::string>{"tenant-a", "tenant-b"}));
    EXPECT_EQ(begin.shard_count, kCheckpointShardCount);
    EXPECT_EQ(begin.segments.size(), 1u);
    EXPECT_EQ(base_calls_, 1);
    EXPECT_TRUE(session_->active());
}

TEST_F(CheckpointSessionTest, PagesWithinOneStagedShard) {
    auto begin = session_->Begin();
    ASSERT_EQ(begin.status, CheckpointStatus::kOk);

    auto first = session_->Chunk("inc-1", begin.checkpoint_id, 0, 0, 0, 3);
    ASSERT_EQ(first.status, CheckpointStatus::kOk);
    EXPECT_EQ(std::string(first.data.begin(), first.data.end()), "abc");
    EXPECT_EQ(first.next_offset, 3u);
    EXPECT_EQ(first.total_size, 8u);
    EXPECT_FALSE(first.done);

    auto second = session_->Chunk("inc-1", begin.checkpoint_id, 0, 0, 3, 100);
    ASSERT_EQ(second.status, CheckpointStatus::kOk);
    EXPECT_EQ(std::string(second.data.begin(), second.data.end()), "defgh");
    EXPECT_EQ(second.next_offset, 8u);
    EXPECT_TRUE(second.done);

    // Same cursor retry reuses the staged buffer.
    auto retry = session_->Chunk("inc-1", begin.checkpoint_id, 0, 0, 0, 100);
    ASSERT_EQ(retry.status, CheckpointStatus::kOk);
    EXPECT_EQ(std::string(retry.data.begin(), retry.data.end()), "abcdefgh");
    EXPECT_EQ(shard_calls_, 1);
}

TEST_F(CheckpointSessionTest, SwitchesStagedCursor) {
    auto begin = session_->Begin();
    ASSERT_EQ(begin.status, CheckpointStatus::kOk);

    auto zero = session_->Chunk("inc-1", begin.checkpoint_id, 0, 0, 0, 100);
    ASSERT_EQ(zero.status, CheckpointStatus::kOk);
    EXPECT_EQ(zero.data.size(), 8u);

    auto other = session_->Chunk("inc-1", begin.checkpoint_id, 1, 1, 0, 100);
    ASSERT_EQ(other.status, CheckpointStatus::kOk);
    EXPECT_EQ(std::string(other.data.begin(), other.data.end()), "XYZ");
    EXPECT_TRUE(other.done);
    EXPECT_EQ(shard_calls_, 2);
}

TEST_F(CheckpointSessionTest, RejectsInvalidSessionCheckpointAndCursor) {
    auto begin = session_->Begin();
    ASSERT_EQ(begin.status, CheckpointStatus::kOk);

    auto bad_session =
        session_->Chunk("inc-2", begin.checkpoint_id, 0, 0, 0, 100);
    EXPECT_EQ(bad_session.status, CheckpointStatus::kInvalidSession);
    EXPECT_EQ(bad_session.incarnation, "inc-1");

    auto bad_checkpoint =
        session_->Chunk("inc-1", "other-checkpoint", 0, 0, 0, 100);
    EXPECT_EQ(bad_checkpoint.status, CheckpointStatus::kInvalidCheckpoint);

    auto bad_tenant =
        session_->Chunk("inc-1", begin.checkpoint_id, 9, 0, 0, 100);
    EXPECT_EQ(bad_tenant.status, CheckpointStatus::kInvalidCursor);

    auto bad_shard = session_->Chunk("inc-1", begin.checkpoint_id, 0,
                                     kCheckpointShardCount, 0, 100);
    EXPECT_EQ(bad_shard.status, CheckpointStatus::kInvalidCursor);

    auto bad_offset =
        session_->Chunk("inc-1", begin.checkpoint_id, 0, 0, 9, 100);
    EXPECT_EQ(bad_offset.status, CheckpointStatus::kInvalidCursor);
}

// A second BeginCheckpoint replaces the active session instead of answering
// busy: it can only come from the peer's current sync controller, so the old
// session's owner has moved on (completed, failed or restarted).
TEST_F(CheckpointSessionTest, BeginReplacesActiveSession) {
    auto& replaced =
        SimpleHAMetrics::instance().checkpoint_sessions_replaced_total;
    const int64_t replaced_before = replaced.value();
    auto begin = session_->Begin();
    ASSERT_EQ(begin.status, CheckpointStatus::kOk);
    EXPECT_EQ(replaced.value(), replaced_before);

    auto again = session_->Begin();
    ASSERT_EQ(again.status, CheckpointStatus::kOk);
    EXPECT_NE(again.checkpoint_id, begin.checkpoint_id);
    EXPECT_EQ(again.incarnation, begin.incarnation);
    EXPECT_EQ(base_calls_, 2);
    EXPECT_EQ(replaced.value() - replaced_before, 1);

    // The replaced session is gone; the new one serves chunks.
    auto stale = session_->Chunk("inc-1", begin.checkpoint_id, 0, 0, 0, 100);
    EXPECT_EQ(stale.status, CheckpointStatus::kInvalidCheckpoint);
    auto fresh = session_->Chunk("inc-1", again.checkpoint_id, 0, 0, 0, 100);
    EXPECT_EQ(fresh.status, CheckpointStatus::kOk);
}

TEST_F(CheckpointSessionTest, IdleTimeoutInvalidatesSession) {
    SimpleHAConfig config;
    config.checkpoint_session_timeout_ms = 1;
    SimpleHACheckpointSession session(
        config,
        [] {
            return tl::expected<std::pair<IncarnationId, WalSeq>, std::string>(
                std::make_pair(std::string("inc-1"), WalSeq{1}));
        },
        [] { return std::vector<std::string>{"tenant"}; },
        [] {
            return tl::expected<std::vector<SegmentRecord>, std::string>(
                std::vector<SegmentRecord>{});
        },
        [](const std::string&, uint32_t) {
            return tl::expected<std::vector<uint8_t>, std::string>(
                Bytes("data"));
        });

    auto begin = session.Begin();
    ASSERT_EQ(begin.status, CheckpointStatus::kOk);
    std::this_thread::sleep_for(std::chrono::milliseconds(5));

    auto timed_out = session.Chunk("inc-1", begin.checkpoint_id, 0, 0, 0, 0);
    EXPECT_EQ(timed_out.status, CheckpointStatus::kTimeout);
    EXPECT_FALSE(session.active());

    auto again = session.Begin();
    EXPECT_EQ(again.status, CheckpointStatus::kOk);
    EXPECT_NE(again.checkpoint_id, begin.checkpoint_id);
}

// A whole-shard request (max_bytes covers the shard) leaves nothing behind;
// a paged one keeps its shard so the next offset does not serialize again.
TEST_F(CheckpointSessionTest, WholeShardRequestsDoNotDisturbThePagedShard) {
    auto begin = session_->Begin();
    ASSERT_EQ(begin.status, CheckpointStatus::kOk);

    auto first = session_->Chunk("inc-1", begin.checkpoint_id, 0, 0, 0, 3);
    ASSERT_EQ(first.status, CheckpointStatus::kOk);
    EXPECT_FALSE(first.done);
    EXPECT_EQ(shard_calls_, 1);

    // Another shard, whole, in between: served without touching the kept
    // shard.
    auto whole = session_->Chunk("inc-1", begin.checkpoint_id, 1, 1, 0,
                                 kCheckpointShardPageBytes);
    ASSERT_EQ(whole.status, CheckpointStatus::kOk);
    EXPECT_EQ(std::string(whole.data.begin(), whole.data.end()), "XYZ");
    EXPECT_TRUE(whole.done);
    EXPECT_EQ(shard_calls_, 2);

    auto rest = session_->Chunk("inc-1", begin.checkpoint_id, 0, 0, 3, 100);
    ASSERT_EQ(rest.status, CheckpointStatus::kOk);
    EXPECT_EQ(std::string(rest.data.begin(), rest.data.end()), "defgh");
    EXPECT_TRUE(rest.done);
    EXPECT_EQ(shard_calls_, 2);
}

// Shards are serialized outside the session mutex: requests for different
// shards run at the same time.
TEST(CheckpointSessionConcurrencyTest, SerializesShardsConcurrently) {
    std::mutex mutex;
    std::condition_variable cv;
    int serializing = 0;
    int peak = 0;
    SimpleHACheckpointSession session(
        MakeConfig(),
        [] {
            return tl::expected<std::pair<IncarnationId, WalSeq>, std::string>(
                std::make_pair(std::string("inc-1"), WalSeq{1}));
        },
        [] { return std::vector<std::string>{"tenant"}; },
        [] {
            return tl::expected<std::vector<SegmentRecord>, std::string>(
                std::vector<SegmentRecord>{});
        },
        [&](const std::string&, uint32_t shard) {
            std::unique_lock<std::mutex> lock(mutex);
            peak = std::max(peak, ++serializing);
            cv.notify_all();
            // Wait for the other request to be serializing too: both are
            // inside the callback at once only if it runs without the
            // session mutex.
            cv.wait_for(lock, std::chrono::seconds(5),
                        [&] { return peak >= 2; });
            --serializing;
            return tl::expected<std::vector<uint8_t>, std::string>(
                Bytes(std::to_string(shard)));
        });
    auto begin = session.Begin();
    ASSERT_EQ(begin.status, CheckpointStatus::kOk);
    CheckpointChunkResult a;
    CheckpointChunkResult b;
    std::thread first([&] {
        a = session.Chunk("inc-1", begin.checkpoint_id, 0, 1, 0,
                          kCheckpointShardPageBytes);
    });
    std::thread second([&] {
        b = session.Chunk("inc-1", begin.checkpoint_id, 0, 2, 0,
                          kCheckpointShardPageBytes);
    });
    first.join();
    second.join();
    EXPECT_EQ(peak, 2);
    ASSERT_EQ(a.status, CheckpointStatus::kOk);
    ASSERT_EQ(b.status, CheckpointStatus::kOk);
    EXPECT_EQ(std::string(a.data.begin(), a.data.end()), "1");
    EXPECT_EQ(std::string(b.data.begin(), b.data.end()), "2");
}

// A session invalidated while a shard is serialized (a demotion does not
// wait for it) answers that chunk as an invalid checkpoint.
TEST(CheckpointSessionConcurrencyTest,
     InvalidateDuringSerializeRejectsTheChunk) {
    std::mutex mutex;
    std::condition_variable cv;
    bool serializing = false;
    bool release = false;
    SimpleHACheckpointSession session(
        MakeConfig(),
        [] {
            return tl::expected<std::pair<IncarnationId, WalSeq>, std::string>(
                std::make_pair(std::string("inc-1"), WalSeq{1}));
        },
        [] { return std::vector<std::string>{"tenant"}; },
        [] {
            return tl::expected<std::vector<SegmentRecord>, std::string>(
                std::vector<SegmentRecord>{});
        },
        [&](const std::string&, uint32_t) {
            std::unique_lock<std::mutex> lock(mutex);
            serializing = true;
            cv.notify_all();
            cv.wait(lock, [&] { return release; });
            return tl::expected<std::vector<uint8_t>, std::string>(
                Bytes("data"));
        });
    auto begin = session.Begin();
    ASSERT_EQ(begin.status, CheckpointStatus::kOk);
    CheckpointChunkResult result;
    std::thread chunk([&] {
        result = session.Chunk("inc-1", begin.checkpoint_id, 0, 0, 0,
                               kCheckpointShardPageBytes);
    });
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(5),
                                [&] { return serializing; }));
    }
    session.Invalidate();
    {
        std::lock_guard<std::mutex> lock(mutex);
        release = true;
    }
    cv.notify_all();
    chunk.join();
    EXPECT_EQ(result.status, CheckpointStatus::kInvalidCheckpoint);
    EXPECT_TRUE(result.data.empty());
}

// An in-flight serialization keeps the session from expiring.
TEST(CheckpointSessionConcurrencyTest, InflightChunkKeepsSessionAlive) {
    SimpleHAConfig config;
    config.checkpoint_session_timeout_ms = 20;
    std::atomic<bool> slow{true};
    SimpleHACheckpointSession session(
        config,
        [] {
            return tl::expected<std::pair<IncarnationId, WalSeq>, std::string>(
                std::make_pair(std::string("inc-1"), WalSeq{1}));
        },
        [] { return std::vector<std::string>{"tenant"}; },
        [] {
            return tl::expected<std::vector<SegmentRecord>, std::string>(
                std::vector<SegmentRecord>{});
        },
        [&](const std::string&, uint32_t) {
            if (slow.exchange(false)) {
                std::this_thread::sleep_for(std::chrono::milliseconds(80));
            }
            return tl::expected<std::vector<uint8_t>, std::string>(
                Bytes("data"));
        });
    auto begin = session.Begin();
    ASSERT_EQ(begin.status, CheckpointStatus::kOk);
    CheckpointChunkResult slow_result;
    std::thread chunk([&] {
        slow_result = session.Chunk("inc-1", begin.checkpoint_id, 0, 0, 0,
                                    kCheckpointShardPageBytes);
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
    // Longer than the idle timeout since Begin, but a chunk is in flight.
    auto other = session.Chunk("inc-1", begin.checkpoint_id, 0, 1, 0,
                               kCheckpointShardPageBytes);
    chunk.join();
    EXPECT_EQ(other.status, CheckpointStatus::kOk);
    EXPECT_EQ(slow_result.status, CheckpointStatus::kOk);
    EXPECT_TRUE(session.active());
}

TEST_F(CheckpointSessionTest, InvalidateReleasesSession) {
    auto begin = session_->Begin();
    ASSERT_EQ(begin.status, CheckpointStatus::kOk);
    session_->Invalidate();
    EXPECT_FALSE(session_->active());
    auto chunk = session_->Chunk("inc-1", begin.checkpoint_id, 0, 0, 0, 0);
    EXPECT_EQ(chunk.status, CheckpointStatus::kInvalidCheckpoint);
    EXPECT_EQ(session_->Begin().status, CheckpointStatus::kOk);
}

}  // namespace
}  // namespace mooncake::ha::simple_ha
