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

// Erasure coding's real client side (erasure-coding.md, PR 3): the parity
// format and the outbox; and in process, three real clients (TCP TE, bucket
// engines) against a stand-in master with EcHeartbeat: their buckets
// reported in full and as they come and go, encode tasks run on one of them
// (its stripe's P) reading the others' buckets over batch_read_bucket_ranges,
// the parity checked against the member files on disk, epochs, the outbox
// overflowing, task results kept until taken, parity eviction asked of the
// master, and EC off changing nothing. Decode reads (PR 4): values of
// stripes read by a dummy client of one of them, their host gone, known
// down, its disk or its memory failing, decoded from the others' buckets
// and the parity those encode tasks wrote. Rebuilds (PR 5): a member of a
// stripe rebuilt on its P from the parity and the other members, written to
// P's disk and made P's at the master (ReplaceLocalDisk); degraded stripes'
// parities kept from eviction.
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <functional>
#include <random>
#include <set>
#include <sstream>
#include <thread>

#include <async_simple/coro/SyncAwait.h>
#include <gtest/gtest.h>
#include <ylt/coro_io/coro_io.hpp>
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "dummy/wire.h"
#include "fake_master.h"
#include "local_engine/bucket_format.h"
#include "mooncake_v2/local_engine/local_engine_coro.h"
#include "mooncake_v2/real_client/ec_agent.h"
#include "mooncake_v2/real_client/real_client.h"
#include "real_client/data_path_ec.h"
#include "real_client/remote_read.h"
#include "transfer_engine.h"

namespace mooncake::v2::real_client {
namespace {

using namespace std::chrono_literals;
using async_simple::coro::syncAwait;
using testing::FakeMaster;
namespace le = local_engine;
namespace bf = local_engine::bucket_format;
constexpr uint64_t kKiB = 1024;
constexpr uint64_t kMiB = 1024 * kKiB;

std::unique_ptr<TransferEngine> NewTcpEngine() {
    auto engine = std::make_unique<TransferEngine>(false);
    if (engine->init("P2PHANDSHAKE", "127.0.0.1:12345", "127.0.0.1", 12345) !=
        0) {
        return nullptr;
    }
    if (engine->installTransport("tcp", nullptr) == nullptr) return nullptr;
    return engine;
}

bool WaitFor(const std::function<bool()>& done,
             std::chrono::milliseconds within = 15s) {
    const auto deadline = std::chrono::steady_clock::now() + within;
    while (std::chrono::steady_clock::now() < deadline) {
        if (done()) return true;
        std::this_thread::sleep_for(5ms);
    }
    return done();
}

std::string Pattern(size_t size, uint32_t seed) {
    std::string s(size, '\0');
    std::mt19937 g(seed);
    for (auto& c : s) c = static_cast<char>(g());
    return s;
}

// `length` bytes of a file at `offset`; empty if it has fewer.
std::string ReadFile(const std::string& path, uint64_t offset,
                     uint64_t length) {
    std::ifstream f(path, std::ios::binary);
    if (!f) return {};
    f.seekg(static_cast<std::streamoff>(offset));
    std::string out(length, '\0');
    f.read(out.data(), static_cast<std::streamsize>(length));
    if (static_cast<uint64_t>(f.gcount()) != length) return {};
    return out;
}

// The value of the first sample of `name` with all of `labels`; -1 if none.
double Metric(const std::string& text, const std::string& name,
              const std::vector<std::string>& labels = {}) {
    std::istringstream lines(text);
    std::string line;
    while (std::getline(lines, line)) {
        if (line.rfind(name, 0) != 0) continue;
        const char next = line.size() > name.size() ? line[name.size()] : ' ';
        if (next != '{' && next != ' ') continue;
        bool all = true;
        for (const auto& l : labels) all = all && line.find(l) != line.npos;
        if (!all) continue;
        return std::stod(line.substr(line.rfind(' ') + 1));
    }
    return -1;
}

// ------------------------------------------------------- parity format

TEST(EcParityTest, KeysNameTheirStripes) {
    const lm::EcStripeId s{.epoch = 0x0123456789abcdef, .seq = 42};
    const std::string key = ec::ParityKey(s);
    EXPECT_EQ(key.size(), ec::kParityKeyPrefix.size() + 32);
    EXPECT_EQ(key.substr(0, 2), std::string(2, '\0'));
    EXPECT_EQ(key.substr(2, 15), "mooncake_v2/ec/");
    EXPECT_EQ(key.substr(17), "0123456789abcdef000000000000002a");
    EXPECT_EQ(ec::ParityStripe(key), s);
    // Not a parity's: data keys, the other reserved keys, malformed ones.
    EXPECT_FALSE(ec::ParityStripe(DiskTier::StorageKey("default", "k")));
    EXPECT_FALSE(ec::ParityStripe(ReservedKeys::Key("instance_id")));
    EXPECT_FALSE(ec::ParityStripe(key.substr(0, key.size() - 1)));
    std::string upper = key;
    upper.back() = 'A';
    EXPECT_FALSE(ec::ParityStripe(upper));
}

TEST(EcParityTest, HeaderLayoutAndRoundTrip) {
    ec::ParityHeader h{.stripe = {.epoch = 7, .seq = 9}};
    h.members.push_back({.client_id = {1, 2},
                         .endpoint = "10.0.0.1:50052",
                         .bucket_id = 11,
                         .body_len = 300 * kKiB,
                         .seal_tag = 0xdeadbeef,
                         .meta_len = 1000});
    h.members.push_back({.client_id = {3, 4},
                         .endpoint = "10.0.0.2:50053",
                         .bucket_id = 12,
                         .body_len = 512 * kKiB,
                         .seal_tag = 0x12345678,
                         .meta_len = 777});
    const uint64_t length = ec::LayOutParity(h);
    const size_t header = ec::ParityHeaderBytes(h);
    EXPECT_EQ(h.members[0].meta_off, header);
    EXPECT_EQ(h.members[1].meta_off, header + 1000);
    EXPECT_EQ(h.xor_off % ec::kParityAlign, 0u);
    EXPECT_GE(h.xor_off, header + 1000 + 777);
    EXPECT_LT(h.xor_off, header + 1000 + 777 + ec::kParityAlign);
    EXPECT_EQ(h.xor_len, 512 * kKiB);  // the longest member
    EXPECT_EQ(length, h.xor_off + h.xor_len);

    std::string bytes(header, '\0');
    ec::EncodeParityHeader(h, bytes.data());
    EXPECT_EQ(ec::ParityHeaderLength(bytes), header);
    auto decoded = ec::DecodeParityHeader(bytes);
    ASSERT_TRUE(decoded);
    EXPECT_EQ(*decoded, h);
    // With what follows it in the value: the same.
    EXPECT_EQ(ec::DecodeParityHeader(bytes + std::string(100, 'x')), h);
    // Damaged or cut short: none.
    std::string bad = bytes;
    bad[header - 1] ^= 1;
    EXPECT_FALSE(ec::DecodeParityHeader(bad));
    EXPECT_FALSE(ec::DecodeParityHeader(bytes.substr(0, header - 1)));
    EXPECT_FALSE(ec::ParityHeaderLength(std::string(16, '\0')));
}

TEST(EcParityTest, XorIntoAnyLength) {
    for (size_t n : {0, 1, 7, 8, 9, 63, 4096, 4099}) {
        std::string a = Pattern(n, 1), b = Pattern(n, 2), x = a;
        ec::XorInto(x.data(), b.data(), n);
        for (size_t i = 0; i < n; ++i) ASSERT_EQ(x[i], char(a[i] ^ b[i])) << n;
        ec::XorInto(x.data(), b.data(), n);
        EXPECT_EQ(x, a);
    }
}

// --------------------------------------------------------------- outbox

lm::EcBucketInfo B(uint64_t id) { return {.bucket_id = id, .body_len = id}; }

std::vector<std::pair<uint8_t, uint64_t>> Events(
    const std::vector<lm::EcEvent>& events) {
    std::vector<std::pair<uint8_t, uint64_t>> out;
    for (const auto& e : events) out.emplace_back(e.type, e.bucket.bucket_id);
    return out;
}
constexpr uint8_t S = lm::kEcEventSealed, G = lm::kEcEventGone;

TEST(EcOutboxTest, ASealedAndAGoneBothUnsentCancel) {
    ec::Outbox box(100);
    EXPECT_TRUE(box.Sealed(B(1)));
    EXPECT_TRUE(box.Sealed(B(2)));
    EXPECT_TRUE(box.Gone(1));
    EXPECT_TRUE(box.Gone(3));  // sealed before: the master has it
    EXPECT_EQ(box.size(), 2u);
    EXPECT_EQ(Events(box.Take(10)),
              (std::vector<std::pair<uint8_t, uint64_t>>{{S, 2}, {G, 3}}));
    EXPECT_EQ(box.size(), 0u);
}

TEST(EcOutboxTest, WhatWasSentIsNotCancelled) {
    ec::Outbox box(100);
    box.Sealed(B(1));
    box.Sealed(B(2));
    auto taken = box.Take(1);
    EXPECT_EQ(Events(taken),
              (std::vector<std::pair<uint8_t, uint64_t>>{{S, 1}}));
    // Not taken by the master: back in front, in order, and sent once.
    box.PutBack(std::move(taken));
    box.Gone(1);
    box.Gone(2);  // still unsent: cancels
    EXPECT_EQ(Events(box.Take(10)),
              (std::vector<std::pair<uint8_t, uint64_t>>{{S, 1}, {G, 1}}));
}

TEST(EcOutboxTest, TakesAtMostAHeartbeatsWorth) {
    ec::Outbox box(100);
    for (uint64_t i = 1; i <= 10; ++i) box.Sealed(B(i));
    EXPECT_EQ(box.Take(4).size(), 4u);
    EXPECT_EQ(box.size(), 6u);
    EXPECT_EQ(box.Take(100).size(), 6u);
}

TEST(EcOutboxTest, OverflowClearsIt) {
    ec::Outbox box(4);
    for (uint64_t i = 1; i <= 4; ++i) EXPECT_TRUE(box.Sealed(B(i)));
    EXPECT_FALSE(box.Sealed(B(5)));
    EXPECT_EQ(box.size(), 0u);
    EXPECT_TRUE(box.Take(10).empty());
    // A Gone into a full one overflows too, unless it cancels.
    for (uint64_t i = 1; i <= 4; ++i) EXPECT_TRUE(box.Sealed(B(i)));
    EXPECT_TRUE(box.Gone(4));
    EXPECT_TRUE(box.Sealed(B(5)));
    EXPECT_FALSE(box.Gone(9));
    EXPECT_EQ(box.size(), 0u);
}

// A parity bucket's Sealed and Gone, both unsent, are both told, in order:
// its encode's result goes apart, and the master is never left with a
// stripe live on a parity bucket gone.
TEST(EcOutboxTest, AParityBucketsEventsNeverCancel) {
    ec::Outbox box(100);
    lm::EcBucketInfo parity = B(1);
    parity.parity = true;
    parity.parity_of = {.epoch = 7, .seq = 1};
    EXPECT_TRUE(box.Sealed(parity));
    EXPECT_TRUE(box.Sealed(B(2)));
    EXPECT_TRUE(box.Gone(1));
    EXPECT_TRUE(box.Gone(2));  // a data bucket's: cancelled
    const auto events = box.Take(10);
    EXPECT_EQ(Events(events),
              (std::vector<std::pair<uint8_t, uint64_t>>{{S, 1}, {G, 1}}));
    ASSERT_EQ(events.size(), 2u);
    EXPECT_TRUE(events[0].bucket.parity);
    EXPECT_EQ(events[0].bucket.parity_of, parity.parity_of);
    // Nor once its entries were compacted.
    ec::Outbox small(4);
    for (uint64_t i = 10; i < 16; ++i) {
        ASSERT_TRUE(small.Sealed(B(i)));
        ASSERT_TRUE(small.Gone(i));
    }
    EXPECT_TRUE(small.Sealed(parity));
    for (uint64_t i = 20; i < 26; ++i) {
        ASSERT_TRUE(small.Sealed(B(i)));
        ASSERT_TRUE(small.Gone(i));
    }
    EXPECT_TRUE(small.Gone(1));
    EXPECT_EQ(Events(small.Take(10)),
              (std::vector<std::pair<uint8_t, uint64_t>>{{S, 1}, {G, 1}}));
}

TEST(EcOutboxTest, CancelledPairsNeverFillIt) {
    ec::Outbox box(4);
    for (uint64_t i = 1; i <= 1000; ++i) {
        ASSERT_TRUE(box.Sealed(B(i)));
        ASSERT_TRUE(box.Gone(i));
    }
    EXPECT_TRUE(box.Sealed(B(5000)));
    EXPECT_EQ(Events(box.Take(10)),
              (std::vector<std::pair<uint8_t, uint64_t>>{{S, 5000}}));
    // Cancelling still works after its entries were compacted.
    box.Sealed(B(1));
    for (uint64_t i = 2; i < 6; ++i) {
        box.Sealed(B(i));
        box.Gone(i);
    }
    EXPECT_TRUE(box.Gone(1));
    EXPECT_EQ(box.size(), 0u);
}

// ------------------------------------------------- staging quarantine

// Parts of a buffer that another host may still write into: neither free
// nor given out until released; a request no run between them can meet
// gets nothing at once, waiting or not, and does not hold up those behind.
TEST(EcStagingQuarantineTest, KeptOutUntilReleased) {
    constexpr size_t u = StagingPool::kUnit;
    StagingPool pool(16 * u);
    ASSERT_TRUE(pool.ok());
    char* const base = pool.base();
    auto a = syncAwait(pool.Acquire(8 * u));
    ASSERT_EQ(a.ptr, base);
    const StagingPool::Block held{base + 2 * u, 3 * u};
    pool.Quarantine(held);
    pool.FreeExcept(a, {held});
    EXPECT_EQ(pool.quarantined_bytes(), 3 * u);
    EXPECT_EQ(pool.free_bytes(), 13 * u);
    EXPECT_EQ(pool.largest(), 11 * u);
    auto b = syncAwait(pool.Acquire(11 * u));
    EXPECT_EQ(b.ptr, base + 5 * u);
    auto c = syncAwait(pool.Acquire(2 * u));
    EXPECT_EQ(c.ptr, base);
    EXPECT_FALSE(syncAwait(pool.Acquire(12 * u)).ptr);
    // Waiting (nothing free): a quarantine that leaves no run of 9 units
    // ends the wait with nothing.
    StagingPool::Block waited{base, 1};
    std::thread waiter([&] { waited = syncAwait(pool.Acquire(9 * u)); });
    ASSERT_TRUE(WaitFor([&] { return pool.waiters() == 1; }));
    const StagingPool::Block held2{base + 10 * u, u};
    pool.Quarantine(held2);
    waiter.join();
    EXPECT_FALSE(waited.ptr);
    EXPECT_EQ(pool.waiters(), 0u);
    EXPECT_EQ(pool.largest(), 5 * u);
    pool.FreeExcept(b, {held2});
    pool.Free(c);
    EXPECT_EQ(pool.free_bytes(), 12 * u);
    pool.Release(held);
    EXPECT_EQ(pool.largest(), 10 * u);
    EXPECT_EQ(syncAwait(pool.Acquire(10 * u)).ptr, base);  // merged
    pool.Free({base, 10 * u});
    pool.Release(held2);
    EXPECT_EQ(pool.quarantined_bytes(), 0u);
    EXPECT_EQ(pool.free_bytes(), 16 * u);
    EXPECT_EQ(pool.largest(), 16 * u);
    // A waiter never met gives way to the one behind it.
    auto all = syncAwait(pool.Acquire(16 * u));
    ASSERT_EQ(all.ptr, base);
    StagingPool::Block big{base, 1}, small;
    std::thread first([&] { big = syncAwait(pool.Acquire(12 * u)); });
    ASSERT_TRUE(WaitFor([&] { return pool.waiters() == 1; }));
    std::thread second([&] { small = syncAwait(pool.Acquire(2 * u)); });
    ASSERT_TRUE(WaitFor([&] { return pool.waiters() == 2; }));
    const StagingPool::Block held3{base, 6 * u};
    pool.Quarantine(held3);
    first.join();
    EXPECT_FALSE(big.ptr);
    pool.FreeExcept(all, {held3});
    second.join();
    EXPECT_EQ(small.ptr, base + 6 * u);
    pool.Free(small);
    pool.Release(held3);
    EXPECT_EQ(pool.free_bytes(), 16 * u);
}

// ------------------------------------------------------- three clients

// A real client's peer service whose bucket range reads, after the first
// `pass`, wait until `open`: an encode held in the middle.
struct GatedPeer : mooncake::RealClient::PeerBackend {
    RemoteReadService* inner = nullptr;
    std::atomic<int> pass{1 << 30};
    std::atomic<bool> open{false};
    std::atomic<int> calls{0}, waiting{0};
    async_simple::coro::Lazy<std::vector<int32_t>> ReadBucketRanges(
        lm::ReadBucketRangesRequest request) override {
        if (calls++ >= pass.load()) {
            ++waiting;
            while (!open.load()) co_await coro_io::sleep_for(5ms);
            --waiting;
        }
        co_return co_await inner->ReadBucketRanges(std::move(request));
    }
    async_simple::coro::Lazy<lm::BatchGetIntoOffloadObjectV2Response> Push(
        std::vector<std::string>, std::vector<int64_t>, std::string,
        std::vector<std::vector<lm::OffloadDestinationSlice>>, lm::Uuid id,
        lm::OffloadDestinationVersion) override {
        co_return lm::BatchGetIntoOffloadObjectV2Response{
            .error_code = static_cast<int32_t>(ErrorCode::NOT_SUPPORTED),
            .operation_id = id,
            .status = lm::RemoteRestoreStatus::FAILED};
    }
    lm::QueryRemoteRestoreResponse Fence(const lm::Uuid& id) override {
        return inner->Fence(id);
    }
    async_simple::coro::Lazy<
        tl::expected<lm::BatchGetOffloadObjectResponse, ErrorCode>>
    Pull(std::vector<std::string>, std::vector<int64_t>) override {
        co_return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }
    bool Release(uint64_t) override { return false; }
};

// A real client frozen with bucket range reads in its socket, as round 1
// of the integration tests had one (RemoteReadService's hook, Hook): the
// first `holds` reads `hold_if` picks are held, their fences answering
// RUNNING meanwhile, and taken late once thawed, their deadlines from then:
// they write after their reader gave up on them. With `thaw_on_next` the
// next read thaws them and goes on once they are over: the late writes
// land while that reader reads again. The reads after the first held are
// noted, with whether `reader` had memory quarantined then.
struct Freezer {
    RemoteReadService* owner = nullptr;
    DataPath* reader = nullptr;
    std::function<bool(const lm::ReadBucketRangesRequest&)> hold_if;
    size_t holds = 1;
    std::atomic<bool> thawed{false}, thaw_on_next{false}, landed{false};
    std::atomic<int> holding{0};
    std::mutex mutex;
    std::vector<lm::ReadBucketRangesRequest> held;
    struct Seen {
        lm::ReadBucketRangesRequest request;
        bool quarantined = false;
    };
    std::vector<Seen> after;

    // The hook, keeping `self` while it runs.
    static RemoteReadService::RangeHook Hook(std::shared_ptr<Freezer> self) {
        return [self](const lm::ReadBucketRangesRequest& r)
                   -> async_simple::coro::Lazy<void> {
            Freezer& f = *self;
            bool hold = false;
            std::vector<lm::Uuid> frozen;
            {
                std::lock_guard lock(f.mutex);
                if (f.held.size() < f.holds && f.hold_if(r)) {
                    f.held.push_back(r);
                    hold = true;
                } else if (!f.held.empty()) {
                    f.after.push_back(
                        {r, f.reader->GetEcQuarantine().reads > 0});
                    for (const auto& h : f.held) {
                        frozen.push_back(h.operation_id);
                    }
                }
            }
            if (hold) {
                ++f.holding;
                while (!f.thawed.load()) co_await coro_io::sleep_for(5ms);
                --f.holding;
                co_return;
            }
            if (frozen.empty() || !f.thaw_on_next.exchange(false)) co_return;
            f.thawed = true;
            bool done = true;
            for (const lm::Uuid& id : frozen) {
                for (int i = 0; i < 1000; ++i) {
                    if (f.owner->Fence(id).status !=
                        lm::RemoteRestoreStatus::RUNNING) {
                        break;
                    }
                    co_await coro_io::sleep_for(5ms);
                }
                done = done && f.owner->Fence(id).status ==
                                   lm::RemoteRestoreStatus::SUCCEEDED;
            }
            f.landed = done;
        };
    }
    // Every read let go and over, the hook removed: none writes after.
    void Stop() {
        owner->SetRangeHookForTesting(nullptr);
        thawed = true;
        std::vector<lm::Uuid> ids;
        {
            std::lock_guard lock(mutex);
            for (const auto& h : held) ids.push_back(h.operation_id);
        }
        for (const lm::Uuid& id : ids) {
            WaitFor([&] {
                return owner->Fence(id).status !=
                       lm::RemoteRestoreStatus::RUNNING;
            });
        }
    }
    // No read after the first held one into the memory of any held, while
    // the reader had memory quarantined.
    void ExpectNoneInto() {
        std::lock_guard lock(mutex);
        ASSERT_FALSE(held.empty());
        size_t checked = 0;
        for (const Seen& seen : after) {
            if (!seen.quarantined) continue;
            ++checked;
            for (const auto& x : seen.request.ranges) {
                for (const auto& h : held) {
                    for (const auto& y : h.ranges) {
                        EXPECT_TRUE(x.dest_addr + x.length <= y.dest_addr ||
                                    y.dest_addr + y.length <= x.dest_addr)
                            << "a read into memory a frozen one may write";
                    }
                }
            }
        }
        EXPECT_GT(checked, 0u);
    }
};

class EcTest : public ::testing::Test {
   protected:
    static constexpr size_t kClients = 3;
    static constexpr size_t kP = 2;  // the stripes' P; 0 and 1 members
    static void SetUpTestSuite() {
        for (auto& te : te_) te = NewTcpEngine().release();
    }
    static void TearDownTestSuite() {
        for (auto& te : te_) {
            delete te;
            te = nullptr;
        }
    }
    void SetUp() override {
        for (auto* te : te_) ASSERT_NE(te, nullptr);
        master_.ec_rpcs = true;
        ConfigureMaster();
        ASSERT_TRUE(master_.Start());
        char tmpl[] = "/tmp/rc_ec_XXXXXX";
        dir_ = mkdtemp(tmpl);
        for (size_t i = 0; i < kClients; ++i) {
            options_[i] = Options(i);
            ASSERT_TRUE(c_[i].Start(options_[i])) << i;
        }
        for (size_t i = 0; i < kClients; ++i) ASSERT_TRUE(Ready(i)) << i;
        for (size_t i = 0; i < kClients; ++i) KnowClocks(i);
    }
    // Client i's estimates of the others' clocks stable, as after a first
    // read of each: pushed to from the first read (push-deadline.md).
    void KnowClocks(size_t i) {
        for (size_t j = 0; j < kClients; ++j) {
            if (j == i) continue;
            ASSERT_TRUE(c_[i].data()->WaitForPeerClock(Endpoint(j), 5s))
                << i << " of " << j;
        }
    }
    void TearDown() override {
        for (auto& f : freezers_) f->Stop();
        if (gated_server_) {
            gated_.open = true;
            gated_server_->stop();
        }
        for (auto& c : c_) c.Stop();
        master_.Stop();
        std::filesystem::remove_all(dir_);
    }
    virtual void ConfigureMaster() {}
    virtual void Configure(size_t, RealClient::Options&) {}
    // EC as expected: on (the first full report taken), or off.
    virtual bool ExpectEcOn() const { return true; }

    std::string Dir(size_t i) const { return dir_ + "/c" + std::to_string(i); }
    RealClient::Options Options(size_t i) {
        RealClient::Options o;
        o.master_server_address = master_.address();
        o.local_hostname = "127.0.0.1:" + std::to_string(14000 + i);
        o.transfer_engine = te_[i];
        o.rpc_port = 0;
        o.ipc_socket_name =
            "rc_ec_" + std::to_string(getpid()) + "_" +
            ::testing::UnitTest::GetInstance()->current_test_info()->name() +
            "_" + std::to_string(i);
        o.local_engine_type = "bucket";
        o.local_engine.path = Dir(i);
        o.local_engine.capacity_bytes = 64 * kMiB;
        o.local_engine.sq_poll_idle_ms = 0;
        o.local_engine.worker_threads = 1;
        o.local_engine.bucket_max_keys = 8;
        o.local_engine.eviction_order = le::EvictionOrder::kLru;
        o.staging_bytes = 8 * kMiB;
        o.read_staging_bytes = 4 * kMiB;
        o.io_threads = 2;
        o.worker_threads = 2;
        o.read_worker_threads = 2;
        o.ping_interval = 50ms;
        o.memory_grace = 0ms;
        o.peer_down_for = 300ms;
        o.peer_probe_every = 100ms;
        o.disk.heartbeat_interval = 50ms;
        o.disk.retry_min = 20ms;
        o.disk.retry_max = 100ms;
        o.ec.min_interval = 50ms;
        o.ec.idle_interval = 200ms;
        o.ec.probe_interval = 300ms;
        o.ec.retry = 50ms;
        o.ec.full_gap = 0ms;
        o.ec.chunk_bytes = 64 * kKiB;  // several chunks a member
        Configure(i, o);
        return o;
    }
    bool Ready(size_t i) {
        return WaitFor([&] {
            RealClient& c = c_[i];
            if (!c.session() || !c.session()->GetState().healthy ||
                !c.disk()->GetStats().registered || !c.ec()) {
                return false;
            }
            const auto e = c.ec()->GetStats();
            if (!ExpectEcOn()) return e.state == 0;
            return e.state == 1 && e.full_reports >= 1 &&
                   master_.EcState(c.client_id()).full_reports >= 1;
        });
    }
    // Starts client i anew, its disk kept.
    void Restart(size_t i) {
        c_[i].Stop();
        ASSERT_TRUE(c_[i].Start(options_[i]));
        ASSERT_TRUE(Ready(i));
        KnowClocks(i);
    }
    std::string Endpoint(size_t i) {
        return "127.0.0.1:" + std::to_string(c_[i].rpc_port());
    }
    lm::Uuid Id(size_t i) { return c_[i].client_id(); }
    EcAgent::Stats Ec(size_t i) { return c_[i].ec()->GetStats(); }

    // A bucket written to client i's disk: one put of `sizes.size()` values
    // (at most bucket_max_keys: one bucket), and the bucket as the master
    // was told of it.
    struct Written {
        lm::EcBucketInfo bucket;
        std::vector<std::string> keys, values;
        std::vector<std::string> names;  // the keys as the master has them
        std::vector<uint64_t> offsets;   // of the values, in the bucket
    };
    // A bucket written to client i's disk, as WriteBucket, without waiting
    // for the master to be told of it: its id.
    uint64_t PutBucket(size_t i, const std::string& prefix,
                       const std::vector<size_t>& sizes, uint32_t seed) {
        std::vector<std::string> values;
        std::vector<le::PutItem> items;
        for (size_t k = 0; k < sizes.size(); ++k) {
            values.push_back(Pattern(sizes[k], seed + uint32_t(k)));
        }
        for (size_t k = 0; k < sizes.size(); ++k) {
            items.push_back(
                {.key = DiskTier::StorageKey("default",
                                             prefix + std::to_string(k)),
                 .value = {le::Slice{values[k].data(), values[k].size()}}});
        }
        auto put = syncAwait(le::PutWithLocations(
            *c_[i].local_engine(), std::move(items), le::Priority::kP1));
        for (auto r : put.results) EXPECT_EQ(r, ErrorCode::OK);
        return put.locations.at(0).bucket_id;
    }
    Written WriteBucket(size_t i, const std::string& prefix,
                        const std::vector<size_t>& sizes, uint32_t seed) {
        Written w;
        for (size_t k = 0; k < sizes.size(); ++k) {
            w.names.push_back(prefix + std::to_string(k));
            w.keys.push_back(DiskTier::StorageKey("default", w.names.back()));
            w.values.push_back(Pattern(sizes[k], seed + uint32_t(k)));
        }
        std::vector<le::PutItem> items;
        for (size_t k = 0; k < sizes.size(); ++k) {
            items.push_back(
                {.key = w.keys[k],
                 .value = {le::Slice{w.values[k].data(), w.values[k].size()}}});
        }
        auto put = syncAwait(le::PutWithLocations(
            *c_[i].local_engine(), std::move(items), le::Priority::kP1));
        for (auto r : put.results) EXPECT_EQ(r, ErrorCode::OK);
        const uint64_t id = put.locations.at(0).bucket_id;
        for (const auto& l : put.locations) {
            EXPECT_EQ(l.bucket_id, id);
            w.offsets.push_back(l.offset);
        }
        EXPECT_TRUE(WaitFor([&] {
            const auto s = master_.EcState(Id(i));
            auto it = s.buckets.find(id);
            if (it == s.buckets.end()) return false;
            w.bucket = it->second;
            return true;
        })) << "bucket "
            << id << " of client " << i << " not reported";
        return w;
    }
    lm::EcMember Member(size_t i, const lm::EcBucketInfo& b,
                        std::string endpoint = "") {
        return {.client_id = Id(i),
                .endpoint = endpoint.empty() ? Endpoint(i) : endpoint,
                .bucket_id = b.bucket_id,
                .body_len = b.body_len,
                .seal_tag = b.seal_tag,
                .meta_off_in_parity = 0,
                .meta_len = b.meta_len};
    }
    lm::EcTask Encode(uint64_t task_id, const lm::EcStripeId& stripe,
                      std::vector<lm::EcMember> members) {
        return {.task_id = task_id,
                .type = lm::kEcTaskEncode,
                .stripe = stripe,
                .members = std::move(members),
                .slot = 0,
                .bucket_id = 0,
                .deadline_ms = 60000};
    }
    lm::EcStripeId Stripe(uint64_t seq) {
        return {.epoch = master_.ec_epoch.load(), .seq = seq};
    }
    // The task's result, once the master has it.
    std::optional<lm::EcTaskResult> Result(size_t i, uint64_t task_id) {
        std::optional<lm::EcTaskResult> r;
        WaitFor(
            [&] { return (r = master_.EcResult(Id(i), task_id)).has_value(); });
        return r;
    }

    std::string BucketFile(size_t i, uint64_t id) {
        return Dir(i) + "/" + bf::FileName(id);
    }
    std::string Body(size_t i, const lm::EcBucketInfo& b) {
        return ReadFile(BucketFile(i, b.bucket_id), 0, b.body_len);
    }
    std::string Meta(size_t i, const lm::EcBucketInfo& b) {
        return ReadFile(BucketFile(i, b.bucket_id), b.body_len, b.meta_len);
    }
    std::optional<le::ObjectInfo> Object(size_t i, const std::string& key) {
        auto all = syncAwait(le::ScanAll(*c_[i].local_engine()));
        if (!all) return std::nullopt;
        for (auto& o : *all) {
            if (o.key == key) return o;
        }
        return std::nullopt;
    }
    // Without reading it (a read is an access: it moves its bucket in the
    // eviction order).
    bool HasObject(size_t i, const std::string& key) {
        return Object(i, key).has_value();
    }
    bool HasKey(size_t i, const std::string& key) {
        std::vector<char> out(c_[i].local_engine()->ReadCapacity(4 * kMiB));
        auto got = syncAwait(
            le::Get(*c_[i].local_engine(),
                    {{.key = key, .dest = le::Slice{out.data(), out.size()}}}));
        return got.at(0) == ErrorCode::OK;
    }

    // The parity of `members` (client, bucket) that P wrote and reported.
    void ExpectParity(
        const lm::EcTaskResult& r,
        const std::vector<std::pair<size_t, lm::EcBucketInfo>>& members) {
        const auto& h = r.parity;
        ASSERT_EQ(h.members.size(), members.size());
        uint64_t longest = 0;
        for (const auto& [i, b] : members)
            longest = std::max(longest, b.body_len);
        EXPECT_EQ(h.xor_len, longest);
        // The XOR of the members' bodies as their files hold them, the
        // shorter ones padded with zeros.
        std::string expected(longest, '\0');
        for (const auto& [i, b] : members) {
            const std::string body = Body(i, b);
            ASSERT_EQ(body.size(), b.body_len);
            ec::XorInto(expected.data(), body.data(), body.size());
        }
        const std::string file = BucketFile(kP, h.parity_bucket_id);
        EXPECT_EQ(h.parity_offset % 4096, 0u);
        EXPECT_TRUE(ReadFile(file, h.parity_offset, h.xor_len) == expected)
            << "the parity is not the XOR of the members' bodies";
        for (size_t j = 0; j < members.size(); ++j) {
            const auto& m = h.members[j];
            const auto& [i, b] = members[j];
            EXPECT_EQ(m.client_id, Id(i));
            EXPECT_EQ(m.bucket_id, b.bucket_id);
            EXPECT_EQ(m.body_len, b.body_len);
            EXPECT_EQ(m.seal_tag, b.seal_tag);
            EXPECT_EQ(m.meta_len, b.meta_len);
            EXPECT_TRUE(ReadFile(file, m.meta_off_in_parity, m.meta_len) ==
                        Meta(i, b))
                << "member " << j << "'s meta region copy";
        }
        // Its bucket, told to the master as the stripe's parity, sealed
        // with the tag the result says.
        const auto s = master_.EcState(Id(kP));
        auto it = s.buckets.find(h.parity_bucket_id);
        ASSERT_NE(it, s.buckets.end());
        EXPECT_TRUE(it->second.parity);
        EXPECT_EQ(it->second.parity_of, h.id);
        EXPECT_EQ(it->second.seal_tag, h.parity_seal_tag);
        // On P's disk under the stripe's key, alone in its bucket, its
        // header first.
        auto o = Object(kP, ec::ParityKey(h.id));
        ASSERT_TRUE(o);
        EXPECT_EQ(o->bucket_id, h.parity_bucket_id);
        auto header = ec::DecodeParityHeader(ReadFile(file, o->offset, 4096));
        ASSERT_TRUE(header);
        EXPECT_EQ(header->stripe, h.id);
        EXPECT_EQ(o->offset + header->xor_off, h.parity_offset);
        EXPECT_EQ(o->size, header->xor_off + header->xor_len);
        ASSERT_EQ(header->members.size(), members.size());
        for (size_t j = 0; j < members.size(); ++j) {
            EXPECT_EQ(o->offset + header->members[j].meta_off,
                      h.members[j].meta_off_in_parity);
            EXPECT_EQ(header->members[j].endpoint, h.members[j].endpoint);
        }
    }
    // No reserved key (a parity's among them) ever reached the master as a
    // key.
    void ExpectNoReservedKeyAtTheMaster() {
        for (const auto& k : master_.DiskKeysSeen()) {
            EXPECT_FALSE(!k.empty() && k[0] == '\0') << "a reserved key";
            EXPECT_EQ(k.find("mooncake_v2/ec/"), std::string::npos);
        }
    }
    // Encode `task` of `stripe` held by the gate on its last member's body
    // (StartGate) and let go while the master takes no heartbeat: done, its
    // result not taken. Its parity's bucket.
    uint64_t EncodeNotTaken(uint64_t task, const lm::EcStripeId& stripe,
                            std::vector<lm::EcMember> members) {
        gated_.pass = 1;  // the meta region's read; the body's wait
        master_.QueueEcTask(Id(kP), Encode(task, stripe, std::move(members)));
        EXPECT_TRUE(WaitFor([&] { return gated_.waiting.load() > 0; }));
        master_.ec_heartbeat_error = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        gated_.open = true;
        EXPECT_TRUE(
            WaitFor([&] { return Ec(kP).tasks_done[lm::kEcTaskEncode] == 1; }));
        auto parity = Object(kP, ec::ParityKey(stripe));
        EXPECT_TRUE(parity);
        return parity ? parity->bucket_id : 0;
    }
    // EncodeNotTaken's parity gone: the result is told failed, no parity in
    // it; once the master takes heartbeats again it has that, never a
    // success, and was told of the parity bucket sealed, then gone.
    void ExpectGoneParityReportedFailed(uint64_t task,
                                        const lm::EcStripeId& stripe,
                                        uint64_t bucket) {
        ASSERT_TRUE(WaitFor([&] { return Ec(kP).parities == 0; }));
        // Sent failed while the master still refuses heartbeats: every one
        // after it says so (one heartbeat at a time).
        ASSERT_TRUE(WaitFor([&] {
            for (const auto& request : master_.EcRequests(Id(kP))) {
                for (const auto& r : request.results) {
                    if (r.task_id == task && r.error != 0) return true;
                }
            }
            return false;
        }));
        master_.ec_heartbeat_error = ErrorCode::OK;
        auto r = Result(kP, task);  // the first it took
        ASSERT_TRUE(r);
        EXPECT_EQ(r->error, static_cast<int32_t>(ErrorCode::OBJECT_NOT_FOUND));
        EXPECT_EQ(r->parity.parity_bucket_id, 0u);
        EXPECT_TRUE(r->parity.members.empty());
        EXPECT_TRUE(WaitFor([&] {
            const auto s = master_.EcState(Id(kP));
            return s.buckets.count(bucket) == 0 &&
                   s.parities.count(stripe) == 0;
        }));
        // The parity bucket's events: both, sealed (as the stripe's parity)
        // before gone.
        int at = 0, sealed_at = -1, gone_at = -1;
        for (const auto& request : master_.EcRequests(Id(kP))) {
            for (const auto& e : request.events) {
                ++at;
                if (e.bucket.bucket_id != bucket) continue;
                if (e.type == lm::kEcEventSealed && sealed_at < 0) {
                    sealed_at = at;
                    EXPECT_TRUE(e.bucket.parity);
                    EXPECT_EQ(e.bucket.parity_of, stripe);
                }
                if (e.type == lm::kEcEventGone && gone_at < 0) gone_at = at;
            }
        }
        EXPECT_GT(sealed_at, 0);
        EXPECT_GT(gone_at, sealed_at);
        EXPECT_EQ(Ec(kP).encode_parity_gone, 1u);
        EXPECT_EQ(Ec(kP).tasks_done[lm::kEcTaskEncode], 1u);
    }
    // A server serving client 1's bucket ranges through `gated_`.
    std::string StartGate() {
        gated_.inner = c_[1].remote_read();
        gated_stub_.SetPeerBackend(&gated_);
        gated_server_ = std::make_unique<coro_rpc::coro_rpc_server>(1, 0);
        gated_server_
            ->register_handler<&mooncake::RealClient::get_offload_capabilities,
                               &mooncake::RealClient::batch_read_bucket_ranges,
                               &mooncake::RealClient::fence_remote_restore>(
                &gated_stub_);
        EXPECT_FALSE(gated_server_->async_start().hasResult());
        return "127.0.0.1:" + std::to_string(gated_server_->port());
    }

    // Client `owner`'s range reads frozen (Freezer) as `reader` reads; let
    // go at the end.
    std::shared_ptr<Freezer> Freeze(
        size_t owner, size_t reader,
        std::function<bool(const lm::ReadBucketRangesRequest&)> hold_if,
        size_t holds = 1) {
        auto f = std::make_shared<Freezer>();
        f->owner = c_[owner].remote_read();
        f->reader = c_[reader].data();
        f->hold_if = std::move(hold_if);
        f->holds = holds;
        f->owner->SetRangeHookForTesting(Freezer::Hook(f));
        freezers_.push_back(f);
        return f;
    }

    static std::array<TransferEngine*, kClients> te_;
    FakeMaster master_;
    std::string dir_;
    std::array<RealClient::Options, kClients> options_;
    std::array<RealClient, kClients> c_;
    GatedPeer gated_;
    mooncake::RealClient gated_stub_;
    std::unique_ptr<coro_rpc::coro_rpc_server> gated_server_;
    std::vector<std::shared_ptr<Freezer>> freezers_;
};

std::array<TransferEngine*, EcTest::kClients> EcTest::te_{};

// The first full report lists every bucket on the disk; then each bucket
// sealed and gone comes as an event.
TEST_F(EcTest, ReportsItsBucketsInFullThenAsTheyComeAndGo) {
    for (size_t i = 0; i < kClients; ++i) {
        // Every page of the report says where the client serves.
        for (const auto& r : master_.EcRequests(Id(i))) {
            EXPECT_EQ(r.rpc_endpoint, Endpoint(i));
        }
        // The reserved keys' buckets; one may be written again just after
        // the report (the disk tier's), told then.
        std::set<uint64_t> on_disk, told;
        EXPECT_TRUE(WaitFor([&] {
            auto listed = syncAwait(le::ListBuckets(*c_[i].local_engine()));
            on_disk.clear();
            told.clear();
            if (!listed) return false;
            for (const auto& b : *listed) on_disk.insert(b.bucket_id);
            for (const auto& [id, b] : master_.EcState(Id(i)).buckets) {
                told.insert(id);
            }
            return told == on_disk && !told.empty();
        })) << i;
    }
    const auto w = WriteBucket(0, "a", {100 * kKiB, 37 * kKiB, 5000}, 1);
    // As the local engine says, and the file holds.
    auto listed = syncAwait(le::ListBuckets(*c_[0].local_engine()));
    ASSERT_TRUE(listed);
    auto info = std::find_if(listed->begin(), listed->end(),
                             [&](const le::BucketInfo& b) {
                                 return b.bucket_id == w.bucket.bucket_id;
                             });
    ASSERT_NE(info, listed->end());
    EXPECT_EQ(w.bucket.body_len, info->body_len);
    EXPECT_EQ(w.bucket.meta_len, info->meta_len);
    EXPECT_EQ(w.bucket.seal_tag, info->seal_tag);
    EXPECT_FALSE(w.bucket.parity);
    EXPECT_EQ(std::filesystem::file_size(BucketFile(0, w.bucket.bucket_id)),
              bf::AlignUp(w.bucket.body_len) + bf::AlignUp(w.bucket.meta_len) +
                  bf::kBlock);
    // Its keys deleted: the bucket goes, and the master is told.
    auto deleted = syncAwait(le::Delete(*c_[0].local_engine(), w.keys));
    for (auto e : deleted) EXPECT_EQ(e, ErrorCode::OK);
    EXPECT_TRUE(WaitFor([&] {
        return master_.EcState(Id(0)).buckets.count(w.bucket.bucket_id) == 0;
    }));
    const auto e = Ec(0);
    EXPECT_GE(e.events_sent, 2u);
    EXPECT_EQ(e.outbox_overflows, 0u);
    EXPECT_EQ(e.full_reports, 1u);
}

TEST_F(EcTest, EncodesAStripeAcrossHosts) {
    // Three members of different lengths: the XOR runs as long as the
    // longest, the others padded with zeros.
    const auto a = WriteBucket(0, "a", {200 * kKiB, 33 * kKiB, 1000}, 10);
    const auto b = WriteBucket(
        1, "b", {64 * kKiB, 64 * kKiB, 64 * kKiB, 64 * kKiB, 3 * kKiB}, 20);
    const auto c = WriteBucket(0, "c", {7 * kKiB}, 30);
    const auto stripe = Stripe(1);
    master_.QueueEcTask(Id(kP),
                        Encode(1, stripe,
                               {Member(0, a.bucket), Member(1, b.bucket),
                                Member(0, c.bucket)}));
    auto r = Result(kP, 1);
    ASSERT_TRUE(r);
    EXPECT_EQ(r->error, 0) << toString(static_cast<ErrorCode>(r->error));
    EXPECT_TRUE(r->dropped_slots.empty());
    EXPECT_EQ(r->parity.id, stripe);
    ExpectParity(*r, {{0, a.bucket}, {1, b.bucket}, {0, c.bucket}});
    const auto e = Ec(kP);
    EXPECT_EQ(e.tasks_received[lm::kEcTaskEncode], 1u);
    EXPECT_EQ(e.tasks_done[lm::kEcTaskEncode], 1u);
    EXPECT_EQ(e.parities, 1u);
    EXPECT_GE(e.encode_read_bytes,
              a.bucket.body_len + b.bucket.body_len + c.bucket.body_len);
    EXPECT_GT(e.parity_bytes, r->parity.xor_len);
    // The members served the reads; nothing went through the pushes.
    const auto served = c_[1].remote_read()->GetStats();
    EXPECT_GE(served.range_reads, 2u);  // the meta region, then the body
    EXPECT_EQ(served.range_read_failures, 0u);
    EXPECT_GE(served.range_bytes, b.bucket.body_len + b.bucket.meta_len);
    EXPECT_EQ(served.pushes, 0u);
    // Reading the members' buckets is no access to their values (R6).
    for (const auto& k : a.keys) {
        auto o = Object(0, k);
        ASSERT_TRUE(o);
        EXPECT_FALSE(o->read_since_write);
    }
    ExpectNoReservedKeyAtTheMaster();
}

// k = 1 (--ec_min_stripe_width=1): the parity is the member's copy.
TEST_F(EcTest, OneMemberIsMirrored) {
    const auto a = WriteBucket(1, "m", {150 * kKiB, 1}, 40);
    master_.QueueEcTask(Id(kP), Encode(2, Stripe(2), {Member(1, a.bucket)}));
    auto r = Result(kP, 2);
    ASSERT_TRUE(r);
    ASSERT_EQ(r->error, 0);
    ExpectParity(*r, {{1, a.bucket}});
}

// A member that is not there (evicted, another bucket of its id) is left
// out while two are left.
TEST_F(EcTest, AMemberGoneIsLeftOut) {
    const auto a = WriteBucket(0, "a", {90 * kKiB}, 50);
    const auto b = WriteBucket(1, "b", {120 * kKiB}, 60);
    const auto c = WriteBucket(1, "c", {10 * kKiB}, 70);
    lm::EcMember gone = Member(1, c.bucket);
    gone.seal_tag ^= 1;
    master_.QueueEcTask(
        Id(kP),
        Encode(3, Stripe(3), {Member(0, a.bucket), gone, Member(1, b.bucket)}));
    auto r = Result(kP, 3);
    ASSERT_TRUE(r);
    ASSERT_EQ(r->error, 0);
    EXPECT_EQ(r->dropped_slots, std::vector<uint32_t>{1});
    ExpectParity(*r, {{0, a.bucket}, {1, b.bucket}});
    EXPECT_EQ(Ec(kP).dropped_members, 1u);
}

TEST_F(EcTest, FewerThanTwoMembersLeftFailsAndWritesNothing) {
    const auto a = WriteBucket(0, "a", {90 * kKiB}, 50);
    lm::EcMember gone = Member(1, a.bucket);
    gone.bucket_id = 999999;
    master_.QueueEcTask(Id(kP),
                        Encode(4, Stripe(4), {Member(0, a.bucket), gone}));
    auto r = Result(kP, 4);
    ASSERT_TRUE(r);
    EXPECT_EQ(r->error, static_cast<int32_t>(ErrorCode::OBJECT_NOT_FOUND));
    EXPECT_EQ(r->dropped_slots, std::vector<uint32_t>{1});
    EXPECT_FALSE(HasObject(kP, ec::ParityKey(Stripe(4))));
    EXPECT_EQ(Ec(kP).tasks_failed[lm::kEcTaskEncode], 1u);
    EXPECT_EQ(Ec(kP).parities, 0u);
}

TEST_F(EcTest, DeleteTasks) {
    const auto a = WriteBucket(0, "a", {90 * kKiB}, 80);
    const auto b = WriteBucket(1, "b", {50 * kKiB}, 90);
    const auto stripe = Stripe(5);
    master_.QueueEcTask(
        Id(kP), Encode(5, stripe, {Member(0, a.bucket), Member(1, b.bucket)}));
    auto r = Result(kP, 5);
    ASSERT_TRUE(r);
    ASSERT_EQ(r->error, 0);
    // delete_parity: the parity goes, and its bucket with it.
    master_.QueueEcTask(
        Id(kP),
        {.task_id = 6, .type = lm::kEcTaskDeleteParity, .stripe = stripe});
    auto d = Result(kP, 6);
    ASSERT_TRUE(d);
    EXPECT_EQ(d->error, 0);
    EXPECT_FALSE(HasObject(kP, ec::ParityKey(stripe)));
    EXPECT_TRUE(WaitFor([&] {
        return master_.EcState(Id(kP)).buckets.count(
                   r->parity.parity_bucket_id) == 0;
    }));
    EXPECT_EQ(Ec(kP).parities, 0u);
    // delete_bucket, naming another bucket of its id (another seal tag):
    // nothing deleted.
    lm::EcMember other = Member(0, a.bucket);
    other.seal_tag ^= 1;
    master_.QueueEcTask(Id(0), {.task_id = 7,
                                .type = lm::kEcTaskDeleteBucket,
                                .members = {other},
                                .bucket_id = a.bucket.bucket_id});
    auto kept = Result(0, 7);
    ASSERT_TRUE(kept);
    EXPECT_EQ(kept->error, 0);
    for (const auto& k : a.keys) EXPECT_TRUE(HasKey(0, k));
    // Not naming it with its seal tag: refused, nothing deleted.
    master_.QueueEcTask(Id(0), {.task_id = 70,
                                .type = lm::kEcTaskDeleteBucket,
                                .bucket_id = a.bucket.bucket_id});
    auto refused = Result(0, 70);
    ASSERT_TRUE(refused);
    EXPECT_EQ(refused->error, static_cast<int32_t>(ErrorCode::INVALID_PARAMS));
    for (const auto& k : a.keys) EXPECT_TRUE(HasKey(0, k));
    // Naming it: its values go, and so does it.
    master_.QueueEcTask(Id(0), {.task_id = 8,
                                .type = lm::kEcTaskDeleteBucket,
                                .members = {Member(0, a.bucket)},
                                .bucket_id = a.bucket.bucket_id});
    auto gone = Result(0, 8);
    ASSERT_TRUE(gone);
    EXPECT_EQ(gone->error, 0);
    for (const auto& k : a.keys) EXPECT_FALSE(HasKey(0, k));
    EXPECT_TRUE(WaitFor([&] {
        return master_.EcState(Id(0)).buckets.count(a.bucket.bucket_id) == 0;
    }));
    // The other client's bucket is untouched.
    for (const auto& k : b.keys) EXPECT_TRUE(HasKey(1, k));
    EXPECT_EQ(Ec(0).tasks_done[lm::kEcTaskDeleteBucket], 2u);
    EXPECT_EQ(Ec(0).tasks_failed[lm::kEcTaskDeleteBucket], 1u);
}

// A rebuild without its members (15.8: the data members, the parity last):
// refused.
TEST_F(EcTest, ARebuildWithoutItsMembersIsRefused) {
    master_.QueueEcTask(
        Id(kP),
        {.task_id = 9, .type = lm::kEcTaskRebuild, .stripe = Stripe(9)});
    auto r = Result(kP, 9);
    ASSERT_TRUE(r);
    EXPECT_EQ(r->error, static_cast<int32_t>(ErrorCode::INVALID_PARAMS));
    EXPECT_EQ(Ec(kP).tasks_failed[lm::kEcTaskRebuild], 1u);
    EXPECT_TRUE(master_.ReplaceCalls().empty());
}

// After a restart P finds its parities on its disk and reports them, with
// their headers, in its first full report.
TEST_F(EcTest, AFullReportAfterARestartTellsTheParities) {
    const auto a = WriteBucket(0, "a", {90 * kKiB}, 100);
    const auto b = WriteBucket(1, "b", {50 * kKiB}, 110);
    const auto stripe = Stripe(10);
    master_.QueueEcTask(
        Id(kP), Encode(10, stripe, {Member(0, a.bucket), Member(1, b.bucket)}));
    auto r = Result(kP, 10);
    ASSERT_TRUE(r);
    ASSERT_EQ(r->error, 0);
    const uint64_t reports = master_.EcState(Id(kP)).full_reports;
    Restart(kP);
    ASSERT_TRUE(WaitFor(
        [&] { return master_.EcState(Id(kP)).full_reports > reports; }));
    const auto s = master_.EcState(Id(kP));
    auto p = s.parities.find(stripe);
    ASSERT_NE(p, s.parities.end());
    const auto& h = p->second;
    EXPECT_EQ(h.parity_bucket_id, r->parity.parity_bucket_id);
    EXPECT_EQ(h.parity_offset, r->parity.parity_offset);
    EXPECT_EQ(h.parity_seal_tag, r->parity.parity_seal_tag);
    EXPECT_EQ(h.xor_len, r->parity.xor_len);
    ASSERT_EQ(h.members.size(), 2u);
    for (size_t j = 0; j < 2; ++j) {
        EXPECT_EQ(h.members[j].client_id, r->parity.members[j].client_id);
        EXPECT_EQ(h.members[j].endpoint, r->parity.members[j].endpoint);
        EXPECT_EQ(h.members[j].bucket_id, r->parity.members[j].bucket_id);
        EXPECT_EQ(h.members[j].seal_tag, r->parity.members[j].seal_tag);
        EXPECT_EQ(h.members[j].meta_off_in_parity,
                  r->parity.members[j].meta_off_in_parity);
    }
    auto bucket = s.buckets.find(h.parity_bucket_id);
    ASSERT_NE(bucket, s.buckets.end());
    EXPECT_TRUE(bucket->second.parity);
    EXPECT_EQ(bucket->second.parity_of, stripe);
    EXPECT_GT(bucket->second.last_access_ms, 0);  // for R17 after a failover
    EXPECT_EQ(Ec(kP).parities, 1u);
}

// A new BucketManager (epoch): a full report to it, and the tasks of the
// old one under way given up, writing nothing and telling nothing.
TEST_F(EcTest, ANewEpochGivesUpTheOldTasksAndAsksAFullReport) {
    const auto a = WriteBucket(0, "a", {200 * kKiB}, 120);
    const auto b = WriteBucket(1, "b", {300 * kKiB}, 130);
    const std::string gate = StartGate();
    gated_.pass = 1;  // the meta region's read; the body's wait
    const auto stripe = Stripe(11);
    master_.QueueEcTask(
        Id(kP),
        Encode(11, stripe, {Member(0, a.bucket), Member(1, b.bucket, gate)}));
    ASSERT_TRUE(WaitFor([&] { return gated_.waiting.load() > 0; }));
    std::array<uint64_t, kClients> reports{};
    for (size_t i = 0; i < kClients; ++i) {
        reports[i] = master_.EcState(Id(i)).full_reports;
    }
    const uint64_t dropped = Ec(kP).tasks_dropped;
    master_.ec_epoch = 0xec0002;
    ASSERT_TRUE(WaitFor([&] { return Ec(kP).ec_epoch == 0xec0002; }));
    gated_.open = true;
    ASSERT_TRUE(WaitFor([&] { return Ec(kP).tasks_dropped > dropped; }));
    EXPECT_FALSE(master_.EcResult(Id(kP), 11));
    EXPECT_FALSE(HasObject(kP, ec::ParityKey(stripe)));
    EXPECT_EQ(Ec(kP).parities, 0u);
    // Every client reports in full to the new one.
    for (size_t i = 0; i < kClients; ++i) {
        EXPECT_TRUE(WaitFor([&] {
            return master_.EcState(Id(i)).full_reports > reports[i];
        })) << i;
        bool full_at_new = false;
        for (const auto& r : master_.EcRequests(Id(i))) {
            full_at_new |= r.full && r.ec_epoch_seen == 0xec0002;
        }
        EXPECT_TRUE(full_at_new) << i;
        EXPECT_EQ(Ec(i).epoch_changes, 1u);
    }
    // The new epoch's tasks are run.
    master_.QueueEcTask(
        Id(kP),
        Encode(12, Stripe(12), {Member(0, a.bucket), Member(1, b.bucket)}));
    auto r = Result(kP, 12);
    ASSERT_TRUE(r);
    EXPECT_EQ(r->error, 0);
}

// An encode done whose result the master never took, at a new epoch: the
// task is not done, and its parity goes with it (4.3).
TEST_F(EcTest, ANewEpochDeletesAParityWhoseResultWasNotTaken) {
    const auto a = WriteBucket(0, "a", {200 * kKiB}, 700);
    const auto b = WriteBucket(1, "b", {100 * kKiB}, 710);
    const std::string gate = StartGate();
    gated_.pass = 1;
    const auto stripe = Stripe(15);
    master_.QueueEcTask(
        Id(kP),
        Encode(15, stripe, {Member(0, a.bucket), Member(1, b.bucket, gate)}));
    ASSERT_TRUE(WaitFor([&] { return gated_.waiting.load() > 0; }));
    master_.ec_heartbeat_error = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    gated_.open = true;
    ASSERT_TRUE(
        WaitFor([&] { return Ec(kP).tasks_done[lm::kEcTaskEncode] == 1; }));
    ASSERT_TRUE(WaitFor([&] { return HasObject(kP, ec::ParityKey(stripe)); }));
    // A new BucketManager: it does not know the task.
    const uint64_t reports = master_.EcState(Id(kP)).full_reports;
    master_.ec_ignore_results = true;
    master_.ec_epoch = 0xec0003;
    master_.ec_heartbeat_error = ErrorCode::OK;
    ASSERT_TRUE(WaitFor([&] { return Ec(kP).ec_epoch == 0xec0003; }));
    EXPECT_TRUE(WaitFor([&] { return !HasObject(kP, ec::ParityKey(stripe)); }));
    EXPECT_FALSE(master_.EcResult(Id(kP), 15));
    EXPECT_GE(Ec(kP).parities_deleted, 1u);
    EXPECT_EQ(Ec(kP).parities, 0u);
    // Not in its full report to the new one.
    ASSERT_TRUE(WaitFor(
        [&] { return master_.EcState(Id(kP)).full_reports > reports; }));
    EXPECT_EQ(master_.EcState(Id(kP)).parities.count(stripe), 0u);
}

// A parity deleted before the master took its encode's result: the result
// is told failed, and the bucket's Sealed and Gone both (not cancelled).
TEST_F(EcTest, AParityDeletedBeforeItsResultIsTakenIsReportedFailed) {
    const auto a = WriteBucket(0, "a", {200 * kKiB}, 800);
    const auto b = WriteBucket(1, "b", {100 * kKiB}, 810);
    const std::string gate = StartGate();
    const auto stripe = Stripe(16);
    const uint64_t bucket = EncodeNotTaken(
        16, stripe, {Member(0, a.bucket), Member(1, b.bucket, gate)});
    ASSERT_NE(bucket, 0u);
    const std::vector<std::string> key{ec::ParityKey(stripe)};
    ASSERT_EQ(syncAwait(le::Delete(*c_[kP].local_engine(), key)).at(0),
              ErrorCode::OK);
    ExpectGoneParityReportedFailed(16, stripe, bucket);
}

// A result not taken (the master's queue full) is sent again until it is.
TEST_F(EcTest, AResultIsSentUntilTaken) {
    const auto a = WriteBucket(0, "a", {200 * kKiB}, 140);
    const auto b = WriteBucket(1, "b", {100 * kKiB}, 150);
    const std::string gate = StartGate();
    gated_.pass = 1;
    master_.QueueEcTask(
        Id(kP), Encode(13, Stripe(13),
                       {Member(0, a.bucket), Member(1, b.bucket, gate)}));
    ASSERT_TRUE(WaitFor([&] { return gated_.waiting.load() > 0; }));
    master_.ec_heartbeat_error = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    gated_.open = true;
    ASSERT_TRUE(
        WaitFor([&] { return Ec(kP).tasks_done[lm::kEcTaskEncode] == 1; }));
    // Refused a few times: not taken.
    const size_t asked = master_.EcRequests(Id(kP)).size();
    ASSERT_TRUE(WaitFor(
        [&] { return master_.EcRequests(Id(kP)).size() >= asked + 3; }));
    EXPECT_FALSE(master_.EcResult(Id(kP), 13));
    bool sent_again = false;
    for (const auto& r : master_.EcRequests(Id(kP))) {
        for (const auto& t : r.results) sent_again |= t.task_id == 13;
    }
    EXPECT_TRUE(sent_again);
    // The master records a request before it answers; the client counts
    // the failure once the answer is back.
    EXPECT_TRUE(WaitFor([&] { return Ec(kP).heartbeat_failures >= 3; }));
    master_.ec_heartbeat_error = ErrorCode::OK;
    auto r = Result(kP, 13);
    ASSERT_TRUE(r);
    EXPECT_EQ(r->error, 0);
    ExpectParity(*r, {{0, a.bucket}, {1, b.bucket}});
    // Taken: not sent again.
    const size_t now = master_.EcRequests(Id(kP)).size();
    ASSERT_TRUE(
        WaitFor([&] { return master_.EcRequests(Id(kP)).size() >= now + 3; }));
    const auto requests = master_.EcRequests(Id(kP));
    for (size_t i = now; i < requests.size(); ++i) {
        EXPECT_TRUE(requests[i].results.empty());
    }
}

// A master asking for a full report gets one.
TEST_F(EcTest, AFullReportWhenTheMasterAsks) {
    const uint64_t reports = master_.EcState(Id(0)).full_reports;
    master_.AskFullReport(Id(0));
    EXPECT_TRUE(
        WaitFor([&] { return master_.EcState(Id(0)).full_reports > reports; }));
    // The client counts it once the master's answer is back.
    EXPECT_TRUE(WaitFor([&] { return Ec(0).full_reports == reports + 1; }));
}

TEST_F(EcTest, Metrics) {
    const auto a = WriteBucket(0, "a", {90 * kKiB}, 160);
    const auto b = WriteBucket(1, "b", {50 * kKiB}, 170);
    master_.QueueEcTask(
        Id(kP),
        Encode(14, Stripe(14), {Member(0, a.bucket), Member(1, b.bucket)}));
    ASSERT_TRUE(Result(kP, 14));
    const std::string p = c_[kP].RenderMetrics();
    EXPECT_EQ(Metric(p, "mooncake_ec_active"), 1);
    EXPECT_EQ(
        Metric(p, "mooncake_ec_tasks_received_total", {"type=\"encode\""}), 1);
    EXPECT_EQ(Metric(p, "mooncake_ec_tasks_done_total", {"type=\"encode\""}),
              1);
    EXPECT_EQ(Metric(p, "mooncake_ec_tasks_failed_total", {"type=\"encode\""}),
              0);
    EXPECT_GT(Metric(p, "mooncake_ec_encode_read_bytes_total"), 0);
    EXPECT_GT(Metric(p, "mooncake_ec_parity_written_bytes_total"), 0);
    EXPECT_EQ(Metric(p, "mooncake_ec_parity_buckets"), 1);
    EXPECT_GE(Metric(p, "mooncake_ec_full_reports_total"), 1);
    EXPECT_GE(Metric(p, "mooncake_ec_heartbeats_total"), 1);
    EXPECT_EQ(Metric(p, "mooncake_ec_outbox_overflows_total"), 0);
    EXPECT_GE(Metric(p, "mooncake_ec_outbox_events"), 0);
    EXPECT_GE(
        Metric(p, "mooncake_client_rpc_count", {"rpc_name=\"EcHeartbeat\""}),
        1);
    EXPECT_GE(Metric(p, "mooncake_client_peer_rpc_count",
                     {"rpc_name=\"batch_read_bucket_ranges\""}),
              2);
    const std::string m = c_[1].RenderMetrics();
    EXPECT_GE(Metric(m, "mooncake_ec_range_serve_total", {"result=\"ok\""}), 2);
    EXPECT_GT(Metric(m, "mooncake_ec_range_serve_bytes_total"), 0);
    EXPECT_TRUE(WaitFor([&] {
        return Metric(c_[1].RenderMetrics(), "mooncake_ec_events_sent_total") >=
               1;
    }));
}

// A member that takes a chunk's read late (frozen with it in its socket,
// round 1): P gives up on it after 6 s and quarantines its receive chunk.
// The encodes after it never read into that chunk, and their parities are
// right, also with the late write landing while one is under way; the
// chunk given back once the member says it is done.
TEST_F(EcTest, AChunkAMemberMayStillWriteIntoIsNotUsedAgain) {
    const auto a = WriteBucket(0, "a", {200 * kKiB}, 180);
    const auto b = WriteBucket(1, "b", {150 * kKiB}, 190);
    // Its first body chunk.
    auto y = Freeze(1, kP, [](const lm::ReadBucketRangesRequest& r) {
        return r.ranges.size() == 1 && r.ranges[0].file_offset == 0;
    });
    const std::vector<lm::EcMember> members{Member(0, a.bucket),
                                            Member(1, b.bucket)};
    const std::vector<std::pair<size_t, lm::EcBucketInfo>> parity{
        {0, a.bucket}, {1, b.bucket}};
    master_.QueueEcTask(Id(kP), Encode(31, Stripe(31), members));
    ASSERT_TRUE(WaitFor([&] { return y->holding.load() == 1; }));
    ASSERT_TRUE(
        WaitFor([&] { return c_[kP].data()->GetEcQuarantine().reads == 1; }));
    const auto q = c_[kP].data()->GetEcQuarantine();
    EXPECT_EQ(q.bytes, 64 * kKiB);
    EXPECT_EQ(q.quarantined, 1u);
    EXPECT_EQ(Metric(c_[kP].RenderMetrics(), "mooncake_ec_quarantined_bytes"),
              64.0 * kKiB);
    // Done, its chunk read again into the other; or failed, the member
    // found down for that try: no parity then.
    auto r = Result(kP, 31);
    ASSERT_TRUE(r);
    if (r->error == 0) ExpectParity(*r, parity);
    // The member up again, still holding the read.
    ASSERT_TRUE(
        WaitFor([&] { return c_[kP].data()->GetStats().peers_down == 0; }));
    master_.QueueEcTask(Id(kP), Encode(32, Stripe(32), members));
    r = Result(kP, 32);
    ASSERT_TRUE(r);
    ASSERT_EQ(r->error, 0);
    ExpectParity(*r, parity);
    // Its late write lands while the next encode reads.
    y->thaw_on_next = true;
    master_.QueueEcTask(Id(kP), Encode(33, Stripe(33), members));
    r = Result(kP, 33);
    ASSERT_TRUE(r);
    ASSERT_EQ(r->error, 0);
    ExpectParity(*r, parity);
    EXPECT_TRUE(y->landed.load());
    y->ExpectNoneInto();
    // Its fence says it is done: the chunk given back.
    EXPECT_TRUE(WaitFor([&] {
        const auto now = c_[kP].data()->GetEcQuarantine();
        return now.reads == 0 && now.bytes == 0 && now.released == 1;
    }));
    const std::string m = c_[kP].RenderMetrics();
    EXPECT_EQ(Metric(m, "mooncake_ec_quarantined_bytes"), 0);
    EXPECT_EQ(Metric(m, "mooncake_ec_quarantines_total"), 1);
    EXPECT_EQ(Metric(m, "mooncake_ec_quarantine_releases_total"), 1);
}

// P with as many receive chunks as are in flight at once: none spare.
class EcFewChunksTest : public EcTest {
   protected:
    void Configure(size_t i, RealClient::Options& o) override {
        if (i == kP) o.ec.receive_chunks = 2;
    }
};

// Every receive chunk quarantined: an encode fails at once
// (BUFFER_OVERFLOW), no member left out for it; once they are given back,
// encodes go on.
TEST_F(EcFewChunksTest, AnEncodeWithoutAReceiveChunkFails) {
    const auto a = WriteBucket(0, "a", {200 * kKiB}, 200);
    const auto b = WriteBucket(1, "b", {150 * kKiB}, 210);
    const auto c = WriteBucket(1, "c", {150 * kKiB}, 220);
    // Y's first two reads of a first body chunk: both receive chunks.
    auto y = Freeze(
        1, kP,
        [](const lm::ReadBucketRangesRequest& r) {
            return r.ranges.size() == 1 && r.ranges[0].file_offset == 0;
        },
        2);
    // One held, read again (held too) or the member found down for that
    // try; then another stripe's, if need be.
    master_.QueueEcTask(
        Id(kP),
        Encode(41, Stripe(41), {Member(0, a.bucket), Member(1, b.bucket)}));
    ASSERT_TRUE(Result(kP, 41));
    if (c_[kP].data()->GetEcQuarantine().reads < 2) {
        ASSERT_TRUE(
            WaitFor([&] { return c_[kP].data()->GetStats().peers_down == 0; }));
        master_.QueueEcTask(
            Id(kP),
            Encode(42, Stripe(42), {Member(0, a.bucket), Member(1, c.bucket)}));
        ASSERT_TRUE(Result(kP, 42));
    }
    ASSERT_EQ(c_[kP].data()->GetEcQuarantine().reads, 2u);
    ASSERT_EQ(y->holding.load(), 2);
    const uint64_t dropped = Ec(kP).dropped_members;
    master_.QueueEcTask(
        Id(kP),
        Encode(43, Stripe(43), {Member(0, a.bucket), Member(1, b.bucket)}));
    auto r = Result(kP, 43);
    ASSERT_TRUE(r);
    EXPECT_EQ(r->error, static_cast<int32_t>(ErrorCode::BUFFER_OVERFLOW));
    EXPECT_TRUE(r->dropped_slots.empty());
    EXPECT_EQ(Ec(kP).dropped_members, dropped);
    EXPECT_FALSE(HasObject(kP, ec::ParityKey(Stripe(43))));
    // Thawed and done: both given back, encodes go on.
    y->thawed = true;
    ASSERT_TRUE(WaitFor([&] {
        const auto now = c_[kP].data()->GetEcQuarantine();
        return now.reads == 0 && now.released == 2;
    }));
    ASSERT_TRUE(
        WaitFor([&] { return c_[kP].data()->GetStats().peers_down == 0; }));
    master_.QueueEcTask(
        Id(kP),
        Encode(44, Stripe(44), {Member(0, a.bucket), Member(1, b.bucket)}));
    r = Result(kP, 44);
    ASSERT_TRUE(r);
    ASSERT_EQ(r->error, 0);
    ExpectParity(*r, {{0, a.bucket}, {1, b.bucket}});
}

// Encode reads paced: two 4 MiB reads at once (the burst), then each in its
// turn, 10 ms apart at 400 MiB/s; idle, the pace starts again.
TEST(EcPacerTest, ReadsTakeTheirTurnAtTheRate) {
    using std::chrono::duration;
    auto ms = [](auto d) { return duration<double, std::milli>(d).count(); };
    ec::Pacer pacer(400 * kMiB, 4 * kMiB);
    const auto t0 = std::chrono::steady_clock::now();
    EXPECT_EQ(ms(pacer.Take(t0, 4 * kMiB)), 0);
    EXPECT_EQ(ms(pacer.Take(t0, 4 * kMiB)), 0);
    EXPECT_NEAR(ms(pacer.Take(t0, 4 * kMiB)), 10, 1e-3);
    EXPECT_NEAR(ms(pacer.Take(t0 + 5ms, 2 * kMiB)), 15, 1e-3);
    EXPECT_EQ(ms(pacer.Take(t0 + 1s, 4 * kMiB)), 0);
    // 400 MiB asked at once: the last 4 MiB due 990 ms after the first,
    // let go the burst's 10 ms before.
    double last = 0;
    for (int i = 0; i < 100; ++i) last = ms(pacer.Take(t0 + 2s, 4 * kMiB));
    EXPECT_NEAR(last, 980, 1e-2);
}

// At most kInFlightChunks of P's reads in flight at once (R10): of an
// encode's four lanes (two members), two reading, the others waiting their
// turn.
TEST_F(EcTest, AtMostTwoChunksInFlight) {
    const auto b = WriteBucket(1, "b", {200 * kKiB}, 230);
    const auto c = WriteBucket(1, "c", {200 * kKiB}, 240);
    const std::string gate = StartGate();
    gated_.pass = 2;  // the meta regions' reads; the bodies' wait
    master_.QueueEcTask(
        Id(kP), Encode(51, Stripe(51),
                       {Member(1, b.bucket, gate), Member(1, c.bucket, gate)}));
    ASSERT_TRUE(WaitFor([&] { return gated_.waiting.load() == 2; }));
    std::this_thread::sleep_for(300ms);
    EXPECT_EQ(gated_.waiting.load(), 2);
    gated_.open = true;
    auto r = Result(kP, 51);
    ASSERT_TRUE(r);
    ASSERT_EQ(r->error, 0);
    ExpectParity(*r, {{1, b.bucket}, {1, c.bucket}});
}

// --------------------------------------------- the outbox, end to end

class EcOutboxEndToEndTest : public EcTest {
   protected:
    void Configure(size_t i, RealClient::Options& o) override {
        if (i != 0) return;
        o.ec.outbox_limit = 4;
        // Heartbeats far apart: what is sealed and gone between two of
        // them is never sent.
        o.ec.min_interval = 2s;
        o.ec.idle_interval = 2s;
    }
};

TEST_F(EcOutboxEndToEndTest, ABucketSealedAndGoneBetweenHeartbeatsIsNotTold) {
    const size_t before = master_.EcRequests(Id(0)).size();
    ASSERT_TRUE(
        WaitFor([&] { return master_.EcRequests(Id(0)).size() > before; }, 5s));
    // Just after a heartbeat: written and deleted before the next.
    std::vector<le::PutItem> items;
    std::string value = Pattern(64 * kKiB, 3);
    items.push_back({.key = DiskTier::StorageKey("default", "brief"),
                     .value = {le::Slice{value.data(), value.size()}}});
    auto put = syncAwait(
        le::PutWithLocations(*c_[0].local_engine(), std::move(items)));
    ASSERT_EQ(put.results.at(0), ErrorCode::OK);
    const uint64_t id = put.locations.at(0).bucket_id;
    const uint64_t files = c_[0].local_engine()->GetStats().file_count;
    syncAwait(le::Delete(*c_[0].local_engine(),
                         {DiskTier::StorageKey("default", "brief")}));
    ASSERT_TRUE(WaitFor(
        [&] { return c_[0].local_engine()->GetStats().file_count < files; }));
    const size_t now = master_.EcRequests(Id(0)).size();
    ASSERT_TRUE(
        WaitFor([&] { return master_.EcRequests(Id(0)).size() > now; }, 5s));
    for (const auto& r : master_.EcRequests(Id(0))) {
        for (const auto& e : r.events) EXPECT_NE(e.bucket.bucket_id, id);
    }
}

TEST_F(EcOutboxEndToEndTest, AnOverflowedOutboxIsMadeUpForByAFullReport) {
    master_.ec_heartbeat_error = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    const uint64_t reports = master_.EcState(Id(0)).full_reports;
    std::vector<uint64_t> written;
    for (int k = 0; k < 6; ++k) {
        std::vector<le::PutItem> items;
        std::string value = Pattern(16 * kKiB, 200 + k);
        items.push_back(
            {.key = DiskTier::StorageKey("default", "o" + std::to_string(k)),
             .value = {le::Slice{value.data(), value.size()}}});
        auto put = syncAwait(
            le::PutWithLocations(*c_[0].local_engine(), std::move(items)));
        ASSERT_EQ(put.results.at(0), ErrorCode::OK);
        written.push_back(put.locations.at(0).bucket_id);
    }
    ASSERT_TRUE(WaitFor([&] { return Ec(0).outbox_overflows >= 1; }));
    master_.ec_heartbeat_error = ErrorCode::OK;
    ASSERT_TRUE(
        WaitFor([&] { return master_.EcState(Id(0)).full_reports > reports; }));
    // The report's snapshot and the events after it (the next heartbeat,
    // 2 s on here): every bucket.
    EXPECT_TRUE(WaitFor([&] {
        const auto told = master_.EcState(Id(0)).buckets;
        auto listed = syncAwait(le::ListBuckets(*c_[0].local_engine()));
        if (!listed || told.size() != listed->size()) return false;
        for (uint64_t id : written) {
            if (!told.count(id)) return false;
        }
        return true;
    }));
    EXPECT_GE(Ec(0).outbox_overflows, 1u);
}

// ------------------------------------------------- parity eviction (R17)

// P's disk small, its engine's clock moved on by the test: buckets in
// minutes of their own, so that an eviction wave may keep some.
class EcEvictionTest : public EcTest {
   protected:
    void Configure(size_t i, RealClient::Options& o) override {
        if (i != kP) return;
        o.local_engine.capacity_bytes = 8 * kMiB;
        o.local_engine.clock = [this] {
            return std::chrono::system_clock::now() +
                   std::chrono::minutes(minutes_.load());
        };
    }
    // `n` buckets of 512 KiB written to P's disk; `told`: waiting for the
    // master to be told of each.
    void Fill(int n, const std::string& prefix, bool told = true) {
        for (int k = 0; k < n; ++k) {
            const std::string at = prefix + std::to_string(k) + "_";
            const std::vector<size_t> sizes(8, 64 * kKiB);
            if (told) {
                WriteBucket(kP, at, sizes, 300 + k);
            } else {
                PutBucket(kP, at, sizes, 300 + k);
            }
        }
    }
    std::atomic<int64_t> minutes_{0};
};

TEST_F(EcEvictionTest, AParityIsKeptWhileItsStripeIsReadThenEvicted) {
    const auto a = WriteBucket(0, "a", {256 * kKiB}, 400);
    const auto b = WriteBucket(1, "b", {200 * kKiB}, 410);
    const auto stripe = Stripe(20);
    master_.QueueEcTask(
        Id(kP), Encode(20, stripe, {Member(0, a.bucket), Member(1, b.bucket)}));
    auto r = Result(kP, 20);
    ASSERT_TRUE(r);
    ASSERT_EQ(r->error, 0);
    // The stripe's members read a minute ago, as the master says.
    master_.SetStripeIdle(stripe, 60000);
    minutes_ = 10;
    Fill(12, "x");  // 6 MiB, under the high watermark
    minutes_ = 20;
    Fill(2, "y");  // over it: a wave, the parity at its front
    ASSERT_TRUE(WaitFor([&] { return Ec(kP).stripe_idle_kept >= 1; }));
    const auto asked = master_.StripeIdleAsked();
    EXPECT_NE(std::find(asked.begin(), asked.end(), stripe), asked.end());
    EXPECT_TRUE(HasObject(kP, ec::ParityKey(stripe)));
    EXPECT_GE(c_[kP].local_engine()->GetStats().evict_kept_buckets, 1u);
    EXPECT_EQ(master_.EcState(Id(kP)).buckets.count(r->parity.parity_bucket_id),
              1u);
    // The stripe gone (-1): evicted when it comes to the front again.
    master_.SetStripeIdle(stripe, -1);
    minutes_ = 40;
    for (int round = 0; round < 40 && HasObject(kP, ec::ParityKey(stripe));
         ++round) {
        Fill(2, "z" + std::to_string(round) + "_");
    }
    EXPECT_FALSE(HasObject(kP, ec::ParityKey(stripe)));
    EXPECT_TRUE(WaitFor([&] {
        return master_.EcState(Id(kP)).buckets.count(
                   r->parity.parity_bucket_id) == 0;
    }));
    EXPECT_EQ(Ec(kP).parities, 0u);
    // Its key never went to the master; the data keys did.
    ExpectNoReservedKeyAtTheMaster();
    EXPECT_GT(master_.DiskKeysSeen().size(), 0u);
}

// The parity evicted (its stripe unknown to the master: EcStripeIdle -1)
// before the heartbeat that carries its encode's result is taken: the
// master is told of a failed encode, and of the parity bucket sealed and
// gone, never of a stripe live on it.
TEST_F(EcEvictionTest, AParityEvictedBeforeItsResultIsTakenIsReportedFailed) {
    const auto a = WriteBucket(0, "a", {256 * kKiB}, 820);
    const auto b = WriteBucket(1, "b", {200 * kKiB}, 830);
    const std::string gate = StartGate();
    const auto stripe = Stripe(21);
    const uint64_t bucket = EncodeNotTaken(
        21, stripe, {Member(0, a.bucket), Member(1, b.bucket, gate)});
    ASSERT_NE(bucket, 0u);
    // The heartbeats refused meanwhile: the buckets written are not told.
    minutes_ = 10;
    Fill(12, "x", /*told=*/false);
    minutes_ = 20;
    for (int round = 0; round < 40 && HasObject(kP, ec::ParityKey(stripe));
         ++round) {
        Fill(2, "y" + std::to_string(round) + "_", /*told=*/false);
    }
    ASSERT_FALSE(HasObject(kP, ec::ParityKey(stripe)));
    ExpectGoneParityReportedFailed(21, stripe, bucket);
    ExpectNoReservedKeyAtTheMaster();
}

// R3, 15.8: a parity of a stripe the master has degraded is kept at the
// front of an eviction wave whatever its members' last read, as read now,
// and asked of the master (its urgent queue); no longer degraded, evicted.
TEST_F(EcEvictionTest, ADegradedStripesParityIsKeptWhateverItsMembersIdle) {
    const auto a = WriteBucket(0, "a", {256 * kKiB}, 840);
    const auto b = WriteBucket(1, "b", {200 * kKiB}, 850);
    const auto stripe = Stripe(23);
    master_.QueueEcTask(
        Id(kP), Encode(23, stripe, {Member(0, a.bucket), Member(1, b.bucket)}));
    auto r = Result(kP, 23);
    ASSERT_TRUE(r);
    ASSERT_EQ(r->error, 0);
    // Its members not read for an hour: evicted, but for its stripe
    // degraded.
    master_.SetStripeIdle(stripe, 3600 * 1000);
    master_.SetDegraded(Id(kP), {stripe, Stripe(999)});
    ASSERT_TRUE(WaitFor([&] { return Ec(kP).degraded == 2; }));
    EXPECT_EQ(Metric(c_[kP].RenderMetrics(), "mooncake_ec_degraded_stripes"),
              2);
    minutes_ = 10;
    Fill(12, "x");
    minutes_ = 20;
    Fill(2, "y");
    ASSERT_TRUE(WaitFor([&] { return Ec(kP).degraded_kept >= 1; }));
    EXPECT_TRUE(HasObject(kP, ec::ParityKey(stripe)));
    EXPECT_EQ(Ec(kP).stripe_idle_kept, 0u);  // not for its members' reads
    const auto asked = master_.StripeIdleAsked();
    EXPECT_NE(std::find(asked.begin(), asked.end(), stripe), asked.end());
    EXPECT_GE(Metric(c_[kP].RenderMetrics(),
                     "mooncake_ec_degraded_parities_kept_total"),
              1);
    // No longer degraded (rebuilt, or past the cut-off): evicted when it
    // comes to the front again.
    master_.SetDegraded(Id(kP), {});
    ASSERT_TRUE(WaitFor([&] { return Ec(kP).degraded == 0; }));
    minutes_ = 40;
    for (int round = 0; round < 60 && HasObject(kP, ec::ParityKey(stripe));
         ++round) {
        Fill(2, "z" + std::to_string(round) + "_");
    }
    EXPECT_FALSE(HasObject(kP, ec::ParityKey(stripe)));
    EXPECT_TRUE(WaitFor([&] {
        return master_.EcState(Id(kP)).buckets.count(
                   r->parity.parity_bucket_id) == 0;
    }));
    ExpectNoReservedKeyAtTheMaster();
}

// Degraded and EcStripeIdle failing: kept all the same. Degraded as the
// last answer said, but no stripe any more (-1, newer): evicted (6).
TEST_F(EcEvictionTest, ADegradedStripesParityGoesOnceItIsNoStripe) {
    const auto a = WriteBucket(0, "a", {256 * kKiB}, 860);
    const auto b = WriteBucket(1, "b", {200 * kKiB}, 870);
    const auto stripe = Stripe(24);
    master_.QueueEcTask(
        Id(kP), Encode(24, stripe, {Member(0, a.bucket), Member(1, b.bucket)}));
    auto r = Result(kP, 24);
    ASSERT_TRUE(r);
    ASSERT_EQ(r->error, 0);
    master_.SetDegraded(Id(kP), {stripe});
    ASSERT_TRUE(WaitFor([&] { return Ec(kP).degraded == 1; }));
    master_.stripe_idle_error = ErrorCode::RPC_TIMEOUT;
    minutes_ = 10;
    Fill(12, "x");
    minutes_ = 20;
    Fill(2, "y");
    ASSERT_TRUE(WaitFor([&] { return Ec(kP).degraded_kept >= 1; }));
    EXPECT_TRUE(HasObject(kP, ec::ParityKey(stripe)));
    EXPECT_GE(Ec(kP).stripe_idle_failures, 1u);
    // The master answering again: no stripe (-1), whatever the list says.
    master_.stripe_idle_error = ErrorCode::OK;
    master_.SetStripeIdle(stripe, -1);
    const uint64_t kept = Ec(kP).degraded_kept;
    minutes_ = 40;
    for (int round = 0; round < 60 && HasObject(kP, ec::ParityKey(stripe));
         ++round) {
        Fill(2, "z" + std::to_string(round) + "_");
    }
    EXPECT_FALSE(HasObject(kP, ec::ParityKey(stripe)));
    EXPECT_EQ(Ec(kP).degraded_kept, kept);
    EXPECT_EQ(Ec(kP).degraded, 1u);
}

// ------------------------------------------------------------- EC off

// A master without EcHeartbeat (1.x before EC, or 2.0's older): EC off,
// probed every probe_interval, nothing else asked or told.
class EcOldMasterTest : public EcTest {
   protected:
    void ConfigureMaster() override { master_.ec_rpcs = false; }
    bool ExpectEcOn() const override { return false; }
};

TEST_F(EcOldMasterTest, OnlyProbes) {
    const auto probes = Ec(0).probes;
    std::this_thread::sleep_for(1s);
    EXPECT_GE(Ec(0).probes, probes + 2);  // every 300 ms here
    const auto e = Ec(0);
    EXPECT_EQ(e.state, 0);
    EXPECT_FALSE(e.ever_active);
    EXPECT_EQ(e.full_reports, 0u);
    EXPECT_EQ(e.events_sent, 0u);
    EXPECT_EQ(e.outbox, 0u);
    // Buckets written are not observed.
    std::string value = Pattern(64 * kKiB, 9);
    std::vector<le::PutItem> items;
    items.push_back({.key = DiskTier::StorageKey("default", "off"),
                     .value = {le::Slice{value.data(), value.size()}}});
    auto put = syncAwait(le::Put(*c_[0].local_engine(), std::move(items)));
    ASSERT_EQ(put.at(0), ErrorCode::OK);
    std::this_thread::sleep_for(300ms);
    EXPECT_EQ(Ec(0).outbox, 0u);
    EXPECT_EQ(Ec(0).events_sent, 0u);
    // Its metrics: the state only.
    const std::string text = c_[0].RenderMetrics();
    EXPECT_EQ(Metric(text, "mooncake_ec_active"), 0);
    size_t ec_lines = 0;
    std::istringstream lines(text);
    for (std::string line; std::getline(lines, line);) {
        if (line.rfind("mooncake_ec_", 0) == 0) ++ec_lines;
    }
    EXPECT_EQ(ec_lines, 1u);
}

class EcOffMasterTest : public EcTest {
   protected:
    void ConfigureMaster() override { master_.ec_enabled = false; }
    bool ExpectEcOn() const override { return false; }
};

// A master with EC off: asked every probe_interval, the probes empty.
TEST_F(EcOffMasterTest, OnlyProbesThenTurnsOnWithIt) {
    std::this_thread::sleep_for(700ms);
    const auto probes = master_.EcRequests(Id(0));
    EXPECT_GE(probes.size(), 2u);
    for (const auto& r : probes) {
        EXPECT_FALSE(r.full);
        EXPECT_TRUE(r.events.empty());
        EXPECT_TRUE(r.results.empty());
        EXPECT_TRUE(r.parities.empty());
        EXPECT_EQ(r.rpc_endpoint, Endpoint(0));
    }
    EXPECT_EQ(Ec(0).state, 0);
    // Turned on at the master (in prod: a restart with mem1_ssd_ecN): the
    // next probe finds it, and the client reports in full.
    master_.ec_enabled = true;
    for (size_t i = 0; i < kClients; ++i) {
        ASSERT_TRUE(WaitFor([&] {
            return Ec(i).state == 1 && master_.EcState(Id(i)).full_reports >= 1;
        }));
    }
}

// EC turned off while on: the client stops, and deletes its parities
// (section 10).
TEST_F(EcTest, TurnedOffAtTheMasterItsParitiesGo) {
    const auto a = WriteBucket(0, "a", {90 * kKiB}, 500);
    const auto b = WriteBucket(1, "b", {50 * kKiB}, 510);
    const auto stripe = Stripe(30);
    master_.QueueEcTask(
        Id(kP), Encode(30, stripe, {Member(0, a.bucket), Member(1, b.bucket)}));
    auto r = Result(kP, 30);
    ASSERT_TRUE(r);
    ASSERT_EQ(r->error, 0);
    master_.ec_enabled = false;
    ASSERT_TRUE(WaitFor([&] { return Ec(kP).state == 0; }));
    EXPECT_TRUE(WaitFor([&] { return !HasObject(kP, ec::ParityKey(stripe)); }));
    EXPECT_GE(Ec(kP).parities_deleted, 1u);
    EXPECT_FALSE(c_[kP].ec()->active());
}

// A bucket range read as another real client asks for one: the bytes of
// the file, a bucket of another seal tag not found and not written.
TEST_F(EcTest, ReadsBucketRangesForOthers) {
    const auto a = WriteBucket(1, "r", {100 * kKiB, 3 * kKiB}, 600);
    std::vector<char> dest(256 * kKiB + 4096);
    char* to = reinterpret_cast<char*>(
        (reinterpret_cast<uintptr_t>(dest.data()) + 4095) & ~uintptr_t(4095));
    ASSERT_EQ(te_[0]->registerLocalMemory(to, 256 * kKiB, "*", true, true), 0);
    std::memset(to, 0x5a, 256 * kKiB);
    coro_rpc::coro_rpc_client rpc;
    ASSERT_FALSE(syncAwait(rpc.connect(Endpoint(1), 3s)));
    auto read = [&](std::vector<lm::BucketRange> ranges) {
        lm::ReadBucketRangesRequest request{
            .ranges = std::move(ranges),
            .dest_endpoint = te_[0]->getLocalIpAndPort(),
            .operation_id = lm::NewUuid(),
            .priority = 2};
        auto r = syncAwait(
            rpc.call<&mooncake::RealClient::batch_read_bucket_ranges>(request));
        EXPECT_TRUE(r.has_value());
        return r.value_or(std::vector<int32_t>{});
    };
    const uint64_t at = 1000;  // not aligned: copied by the engine
    auto got =
        read({{.bucket_id = a.bucket.bucket_id,
               .seal_tag = a.bucket.seal_tag,
               .file_offset = at,
               .length = 50 * kKiB,
               .dest_addr = reinterpret_cast<uint64_t>(to)},
              {.bucket_id = a.bucket.bucket_id,
               .seal_tag = a.bucket.seal_tag,
               .file_offset = a.bucket.body_len,
               .length = a.bucket.meta_len,
               .dest_addr = reinterpret_cast<uint64_t>(to + 64 * kKiB)}});
    ASSERT_EQ(got, (std::vector<int32_t>{0, 0}));
    EXPECT_TRUE(std::string(to, 50 * kKiB) ==
                ReadFile(BucketFile(1, a.bucket.bucket_id), at, 50 * kKiB));
    EXPECT_TRUE(std::string(to + 64 * kKiB, a.bucket.meta_len) ==
                Meta(1, a.bucket));
    // Another bucket of its id: not found, not written.
    std::memset(to + 128 * kKiB, 0x5a, 4 * kKiB);
    got = read({{.bucket_id = a.bucket.bucket_id,
                 .seal_tag = a.bucket.seal_tag ^ 1,
                 .file_offset = 0,
                 .length = 4 * kKiB,
                 .dest_addr = reinterpret_cast<uint64_t>(to + 128 * kKiB)}});
    EXPECT_EQ(got, (std::vector<int32_t>{
                       static_cast<int32_t>(ErrorCode::OBJECT_NOT_FOUND)}));
    for (size_t k = 0; k < 4 * kKiB; ++k) {
        ASSERT_EQ(to[128 * kKiB + k], 0x5a);
    }
    // Past its end: refused.
    got = read({{.bucket_id = a.bucket.bucket_id,
                 .seal_tag = a.bucket.seal_tag,
                 .file_offset = a.bucket.body_len + a.bucket.meta_len,
                 .length = 1,
                 .dest_addr = reinterpret_cast<uint64_t>(to)}});
    EXPECT_EQ(got, (std::vector<int32_t>{
                       static_cast<int32_t>(ErrorCode::INVALID_PARAMS)}));
    // A fenced operation never runs.
    const lm::Uuid fenced = lm::NewUuid();
    auto f = syncAwait(
        rpc.call<&mooncake::RealClient::fence_remote_restore>(fenced));
    ASSERT_TRUE(f.has_value());
    EXPECT_EQ(f->status, lm::RemoteRestoreStatus::FAILED);
    lm::ReadBucketRangesRequest late{
        .ranges = {{.bucket_id = a.bucket.bucket_id,
                    .seal_tag = a.bucket.seal_tag,
                    .file_offset = 0,
                    .length = 4 * kKiB,
                    .dest_addr = reinterpret_cast<uint64_t>(to + 128 * kKiB)}},
        .dest_endpoint = te_[0]->getLocalIpAndPort(),
        .operation_id = fenced,
        .priority = 2};
    auto l = syncAwait(
        rpc.call<&mooncake::RealClient::batch_read_bucket_ranges>(late));
    ASSERT_TRUE(l.has_value());
    EXPECT_NE(l->at(0), 0);
    for (size_t k = 0; k < 4 * kKiB; ++k) {
        ASSERT_EQ(to[128 * kKiB + k], 0x5a);
    }
    te_[0]->unregisterLocalMemory(to);
}

// ------------------------------------------------- decode reads (PR 4)

TEST(EcDecodeSignalTest, OnlyAFailingHostOrDiskIsDecoded) {
    for (ErrorCode e : {ErrorCode::RPC_FAIL, ErrorCode::RPC_TIMEOUT,
                        ErrorCode::TRANSFER_FAIL, ErrorCode::LEASE_EXPIRED,
                        ErrorCode::FILE_READ_FAIL, ErrorCode::FILE_OPEN_FAIL}) {
        EXPECT_TRUE(DecodeSignal(e)) << toString(e);
    }
    // An eviction race, a bad request, what a live owner answers.
    for (ErrorCode e :
         {ErrorCode::OK, ErrorCode::OBJECT_NOT_FOUND, ErrorCode::INVALID_PARAMS,
          ErrorCode::NOT_SUPPORTED, ErrorCode::INTERNAL_ERROR}) {
        EXPECT_FALSE(DecodeSignal(e)) << toString(e);
    }
    EXPECT_EQ(HostPart("10.1.2.3:50052"), "10.1.2.3");
    EXPECT_EQ(HostPart("[fe80::1]:50052"), "fe80::1");
    EXPECT_EQ(HostPart("fe80::1"), "fe80::1");
    EXPECT_EQ(HostPart("host"), "host");
}

// Today's dummy client of a real client, as far as it sees it: its memory
// (a memfd) handed over the IPC socket, registered with the real client's
// TE, and its gets over the RPC port.
class DummyReader {
   public:
    DummyReader(int port, std::string ipc, size_t size)
        : ipc_(std::move(ipc)), size_(size) {
        id_ = lm::NewUuid();
        connected_ =
            !syncAwait(rpc_.connect("127.0.0.1:" + std::to_string(port), 3s));
        const int fd = memfd_create("dummy", MFD_CLOEXEC);
        if (fd < 0) return;
        if (ftruncate(fd, static_cast<off_t>(size)) == 0) {
            void* p =
                mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
            if (p != MAP_FAILED) {
                base_ = static_cast<char*>(p);
                status_ = Register(fd);
            }
        }
        close(fd);
    }
    ~DummyReader() {
        if (base_) munmap(base_, size_);
    }
    bool ok() const { return connected_ && base_ && status_ == 0; }
    char* at(size_t offset) { return base_ + offset; }
    // Each key into its slot of `slot` bytes, in order.
    std::vector<tl::expected<int64_t, ErrorCode>> Get(
        const std::vector<std::string>& keys, size_t slot) {
        std::vector<uint64_t> addrs;
        for (size_t i = 0; i < keys.size(); ++i) {
            addrs.push_back(reinterpret_cast<uint64_t>(base_ + i * slot));
        }
        auto r = syncAwait(
            rpc_.call<&mooncake::RealClient::batch_get_into_dummy_helper>(
                keys, addrs, std::vector<size_t>(keys.size(), slot),
                int32_t{-1}, id_));
        if (!r) {
            return {keys.size(), tl::make_unexpected(ErrorCode::RPC_FAIL)};
        }
        return std::move(r.value());
    }

   private:
    int32_t Register(int fd) {
        const int sock = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
        sockaddr_un addr{};
        addr.sun_family = AF_UNIX;
        std::memcpy(addr.sun_path + 1, ipc_.data(), ipc_.size());
        const socklen_t len = sizeof(sa_family_t) + 1 + ipc_.size();
        if (connect(sock, reinterpret_cast<sockaddr*>(&addr), len) != 0) {
            close(sock);
            return -2;
        }
        const uint32_t type = mooncake::IPC_SHM_REGISTER;
        send(sock, &type, sizeof(type), 0);
        mooncake::ShmRegisterRequest req{};
        req.client_id_first = id_.first;
        req.client_id_second = id_.second;
        req.dummy_base_addr = reinterpret_cast<uint64_t>(base_);
        req.shm_size = size_;
        req.is_local_buffer = false;
        iovec iov{&req, sizeof(req)};
        alignas(cmsghdr) char control[CMSG_SPACE(sizeof(int))] = {};
        msghdr msg{};
        msg.msg_iov = &iov;
        msg.msg_iovlen = 1;
        msg.msg_control = control;
        msg.msg_controllen = sizeof(control);
        cmsghdr* c = CMSG_FIRSTHDR(&msg);
        c->cmsg_level = SOL_SOCKET;
        c->cmsg_type = SCM_RIGHTS;
        c->cmsg_len = CMSG_LEN(sizeof(int));
        std::memcpy(CMSG_DATA(c), &fd, sizeof(fd));
        sendmsg(sock, &msg, 0);
        int32_t s = -3;
        recv(sock, &s, sizeof(s), MSG_WAITALL);
        close(sock);
        return s;
    }

    std::string ipc_;
    size_t size_;
    lm::Uuid id_{0, 0};
    coro_rpc::coro_rpc_client rpc_;
    bool connected_ = false;
    char* base_ = nullptr;
    int32_t status_ = -1;
};

// Values of client 0 (X) in buckets of stripes encoded on P (client 2), the
// stripes as the master's BatchGetReplicaListEc tells them, their keys on
// X's disk at the master; read by a dummy client of one of the three.
class EcDecodeTest : public EcTest {
   protected:
    static constexpr size_t kX = 0, kY = 1;
    static constexpr size_t kSlot = 512 * kKiB;  // a value's in a reader
    void TearDown() override {
        for (auto& d : readers_) d.reset();
        EcTest::TearDown();
    }
    DummyReader& Reader(size_t r) {
        auto& d = readers_[r];
        if (!d) {
            d = std::make_unique<DummyReader>(
                c_[r].rpc_port(), c_[r].ipc_socket_name(), 8 * kMiB);
            EXPECT_TRUE(d->ok()) << r;
        }
        return *d;
    }
    std::vector<tl::expected<int64_t, ErrorCode>> Read(
        size_t r, const std::vector<std::string>& keys) {
        DummyReader& d = Reader(r);
        std::memset(d.at(0), 0x5a, keys.size() * kSlot);
        return d.Get(keys, kSlot);
    }
    // w's values read by client r's dummy, each as it was written.
    void ExpectRead(size_t r, const Written& w) {
        auto got = Read(r, w.names);
        ASSERT_EQ(got.size(), w.names.size());
        for (size_t k = 0; k < got.size(); ++k) {
            ASSERT_TRUE(got[k].has_value())
                << "value " << k << ": " << toString(got[k].error());
            EXPECT_EQ(*got[k], static_cast<int64_t>(w.values[k].size()));
            EXPECT_TRUE(std::memcmp(Reader(r).at(k * kSlot), w.values[k].data(),
                                    w.values[k].size()) == 0)
                << "value " << k << " is not the one written";
        }
    }
    lm::ReplicaDescriptor DiskReplica(size_t owner, uint64_t size,
                                      const std::string& endpoint = "") {
        return {.id = ++replica_ids_,
                .descriptor_variant =
                    lm::LocalDiskDescriptor{
                        .client_id = Id(owner),
                        .object_size = size,
                        .transport_endpoint =
                            endpoint.empty() ? Endpoint(owner) : endpoint},
                .status = lm::ReplicaStatus::COMPLETE};
    }
    // w's values at the master: on `owner`'s disk, each where it is.
    void Register(size_t owner, const Written& w) {
        for (size_t k = 0; k < w.names.size(); ++k) {
            master_.AddObject(w.names[k],
                              DiskReplica(owner, w.values[k].size()));
            master_.SetEcLocation(w.names[k], Endpoint(owner),
                                  w.bucket.bucket_id, w.offsets[k]);
        }
    }
    // A stripe of `members`' buckets encoded on P, as the master tells it
    // from now on: their bodies from 0, the parity's XOR body past its
    // header and meta copies.
    lm::EcParityHeader Protect(
        uint64_t seq,
        const std::vector<std::pair<size_t, const Written*>>& members) {
        std::vector<lm::EcMember> task;
        for (const auto& m : members)
            task.push_back(Member(m.first, m.second->bucket));
        master_.QueueEcTask(Id(kP), Encode(seq, Stripe(seq), task));
        auto r = Result(kP, seq);
        EXPECT_TRUE(r && r->error == 0);
        if (!r) return {};
        const lm::EcParityHeader& h = r->parity;
        EXPECT_EQ(h.members.size(), members.size());
        EXPECT_GT(h.parity_offset, 0u);
        std::vector<FakeMaster::EcViewMember> view;
        for (const auto& m : h.members) {
            view.push_back({.endpoint = m.endpoint,
                            .bucket_id = m.bucket_id,
                            .offset = 0,
                            .body_len = m.body_len,
                            .seal_tag = m.seal_tag});
        }
        view.push_back({.endpoint = Endpoint(kP),
                        .bucket_id = h.parity_bucket_id,
                        .offset = h.parity_offset,
                        .body_len = h.xor_len,
                        .seal_tag = h.parity_seal_tag});
        master_.SetEcStripe(seq, std::move(view));
        return h;
    }
    // X's values with a bucket of Y's in a stripe, at the master.
    struct Scene {
        Written x, y;
    };
    Scene TwoMembers(uint64_t seq, const std::vector<size_t>& x_sizes,
                     const std::vector<size_t>& y_sizes, uint32_t seed) {
        Scene s{.x = WriteBucket(kX, "x" + std::to_string(seq) + "_", x_sizes,
                                 seed),
                .y = WriteBucket(kY, "y" + std::to_string(seq) + "_", y_sizes,
                                 seed + 100)};
        Protect(seq, {{kX, &s.x}, {kY, &s.y}});
        Register(kX, s.x);
        return s;
    }
    DataPath::Stats Data(size_t i) { return c_[i].data()->GetStats(); }

    std::array<std::unique_ptr<DummyReader>, kClients> readers_;
    uint64_t replica_ids_ = 5000;
};

// X gone mid-flight: the reader's connection to it is dead, its push fenced
// until it can no longer write (6 s), then the values decoded from Y's
// bucket (on the reader's own disk) and the parity; after it, X is known
// down and the values are decoded at once, nothing asked of it.
TEST_F(EcDecodeTest, AValueWhoseOwnerIsGoneIsDecoded) {
    const auto s =
        TwoMembers(41, {100 * kKiB, 37 * kKiB, 5000, 64 * kKiB},
                   {64 * kKiB, 64 * kKiB, 64 * kKiB, 3 * kKiB}, 1000);
    // X up: read from its disk, asked with the new query only.
    const uint64_t bgrl = master_.bgrl_calls();
    ExpectRead(kY, s.x);
    auto d = Data(kY);
    EXPECT_EQ(d.ec_decode_keys, 0u);
    EXPECT_EQ(d.remote_pushes, 1u);
    EXPECT_GE(master_.bgrl_ec_calls(), 1u);
    EXPECT_EQ(master_.bgrl_calls(), bgrl);
    const auto p_served = c_[kP].remote_read()->GetStats();
    c_[kX].Stop();
    const auto start = std::chrono::steady_clock::now();
    ExpectRead(kY, s.x);
    EXPECT_LT(std::chrono::steady_clock::now() - start, 7500ms);
    d = Data(kY);
    EXPECT_EQ(d.ec_decode_reads, 1u);
    EXPECT_EQ(d.ec_decode_keys, s.x.names.size());
    EXPECT_EQ(d.ec_decode_ok, s.x.names.size());
    EXPECT_EQ(d.ec_decode_failed, 0u);
    EXPECT_EQ(d.ec_decode_direct, 0u);
    EXPECT_EQ(d.ec_decode_waves, 1u);
    // The parity's ranges in one call; Y's from the reader's own disk.
    const auto p_now = c_[kP].remote_read()->GetStats();
    EXPECT_EQ(p_now.range_reads, p_served.range_reads + 1);
    uint64_t values = 0;
    for (const auto& v : s.x.values) values += v.size();
    EXPECT_EQ(p_now.range_bytes - p_served.range_bytes, values);
    EXPECT_GE(d.ec_decode_bytes, values);
    // Known down now: decoded at once, X not asked.
    const uint64_t pushes = d.remote_pushes;
    ExpectRead(kY, s.x);
    d = Data(kY);
    EXPECT_EQ(d.ec_decode_direct, s.x.names.size());
    EXPECT_EQ(d.ec_decode_ok, 2 * s.x.names.size());
    EXPECT_EQ(d.remote_pushes, pushes);
    // Its metrics.
    const std::string m = c_[kY].RenderMetrics();
    EXPECT_EQ(Metric(m, "mooncake_ec_decode_reads_total"), 2);
    EXPECT_EQ(Metric(m, "mooncake_ec_decode_keys_total"),
              2.0 * s.x.names.size());
    EXPECT_EQ(Metric(m, "mooncake_ec_decode_ok_total"), 2.0 * s.x.names.size());
    EXPECT_EQ(Metric(m, "mooncake_ec_decode_failed_total"), 0);
    EXPECT_EQ(Metric(m, "mooncake_ec_decode_direct_keys_total"),
              1.0 * s.x.names.size());
    EXPECT_EQ(Metric(m, "mooncake_ec_decode_latency_us_count"), 2);
    EXPECT_EQ(Metric(m, "mooncake_ec_decode_staging_wait_us_count"), 2);
    EXPECT_EQ(Metric(m, "mooncake_ec_decode_staging_bytes"),
              1.0 * EcAgent::kDecodeStagingBytes);
    EXPECT_EQ(Metric(m, "mooncake_ec_decode_staging_free_bytes"),
              1.0 * EcAgent::kDecodeStagingBytes);
    EXPECT_GE(Metric(m, "mooncake_client_rpc_count",
                     {"rpc_name=\"BatchGetReplicaListEc\""}),
              3);
    // Not misses nor failures: reads from other hosts' disks.
    EXPECT_EQ(d.get_misses, 0u);
    EXPECT_EQ(d.get_failures, 0u);
}

// k = 1: the parity is the member's copy; a reader outside the stripe reads
// it from P.
TEST_F(EcDecodeTest, AMirroredValueIsReadFromItsParity) {
    const auto x = WriteBucket(kX, "m", {150 * kKiB, 1, 4096}, 1200);
    Protect(42, {{kX, &x}});
    Register(kX, x);
    c_[kX].Stop();
    ExpectRead(kY, x);
    const auto d = Data(kY);
    EXPECT_EQ(d.ec_decode_ok, x.names.size());
    EXPECT_EQ(d.ec_decode_direct, 0u);  // its failure first, at once
}

// Its owner lost by the master (L > 0): decoded at once, though it is up;
// its disk not asked.
TEST_F(EcDecodeTest, AnOwnerLostByTheMasterIsNotReadFirst) {
    const auto s = TwoMembers(43, {80 * kKiB, 10 * kKiB}, {120 * kKiB}, 1300);
    master_.heartbeats = true;
    master_.SetHeartbeatLost(Endpoint(kX), 5000);
    ExpectRead(kP, s.x);  // the parity on the reader's disk, Y's at Y
    const auto d = Data(kP);
    EXPECT_EQ(d.ec_decode_direct, s.x.names.size());
    EXPECT_EQ(d.ec_decode_ok, s.x.names.size());
    EXPECT_EQ(d.remote_pushes + d.remote_pulls, 0u);
    const auto x_served = c_[kX].remote_read()->GetStats();
    EXPECT_EQ(x_served.pushes + x_served.pulls, 0u);
    EXPECT_GE(c_[kY].remote_read()->GetStats().range_reads, 2u);  // + encode
}

// Its owner found unreachable a moment ago (its lease): decoded at once,
// nothing refused (not asked). The reader's prober slow: X, up, would
// answer it.
class EcLeaseDecodeTest : public EcDecodeTest {
   protected:
    void Configure(size_t i, RealClient::Options& o) override {
        if (i == kY) o.peer_probe_every = 10s;
    }
};

TEST_F(EcLeaseDecodeTest, AnOwnerFoundDownIsNotReadFirst) {
    const auto s = TwoMembers(44, {80 * kKiB, 10 * kKiB}, {120 * kKiB}, 1400);
    Reader(kY);
    c_[kY].data()->MarkUnreachable(Endpoint(kX));
    ExpectRead(kY, s.x);
    const auto d = Data(kY);
    EXPECT_EQ(d.ec_decode_direct, s.x.names.size());
    EXPECT_EQ(d.peer_calls_refused, 0u);
    EXPECT_EQ(d.peer_keys_refused, 0u);
    EXPECT_EQ(c_[kX].remote_read()->GetStats().pushes, 0u);
}

// A value its owner no longer has (an eviction race): a miss, as without
// EC, not decoded.
TEST_F(EcDecodeTest, AValueGoneFromItsOwnerIsAMissNotDecoded) {
    const auto s = TwoMembers(45, {80 * kKiB, 10 * kKiB}, {120 * kKiB}, 1500);
    syncAwait(le::Delete(*c_[kX].local_engine(), {s.x.keys[0]}));
    auto got = Read(kY, {s.x.names[0]});
    ASSERT_FALSE(got[0].has_value());
    EXPECT_EQ(got[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    const auto d = Data(kY);
    EXPECT_EQ(d.ec_decode_keys, 0u);
    EXPECT_EQ(d.get_misses, 1u);
    EXPECT_GE(c_[kX].remote_read()->GetStats().pushes, 1u);
}

// D6: a memory replica on the owner's host that cannot be read (its TE gone)
// is decoded in the same get, its disk not asked; the next get decodes at
// once (the host known down by its memory).
TEST_F(EcDecodeTest, AFailedReadOfMemoryOnTheOwnersHostIsDecoded) {
    const auto s = TwoMembers(46, {80 * kKiB, 10 * kKiB}, {120 * kKiB}, 1600);
    for (size_t k = 0; k < s.x.names.size(); ++k) {
        master_.AddReplicaBefore(
            s.x.names[k],
            lm::ReplicaDescriptor{
                .id = 6000 + k,
                .descriptor_variant =
                    lm::MemoryDescriptor{
                        .buffer_descriptor = {.size_ = s.x.values[k].size(),
                                              .buffer_address_ = 0x10000,
                                              .protocol_ = "tcp",
                                              .transport_endpoint_ =
                                                  "127.0.0.1:1"}},
                .status = lm::ReplicaStatus::COMPLETE});
    }
    ExpectRead(kY, s.x);
    auto d = Data(kY);
    EXPECT_EQ(d.ec_decode_ok, s.x.names.size());
    // The first key's memory read failed (its handshake); the next ones'
    // host was known down by it then.
    EXPECT_LT(d.ec_decode_direct, s.x.names.size());
    EXPECT_EQ(c_[kX].remote_read()->GetStats().pushes, 0u);
    const uint64_t direct = d.ec_decode_direct;
    ExpectRead(kY, s.x);
    d = Data(kY);
    EXPECT_EQ(d.ec_decode_direct, direct + s.x.names.size());
    EXPECT_EQ(c_[kX].remote_read()->GetStats().pushes, 0u);
}

// Memory on another host than the disk replica's failing: as before (no
// second read of memory, 4.4.3), and the next get reads the disk.
TEST_F(EcDecodeTest, AFailedReadOfMemoryElsewhereIsNotDecoded) {
    const auto s = TwoMembers(47, {80 * kKiB}, {120 * kKiB}, 1700);
    master_.AddReplicaBefore(
        s.x.names[0],
        lm::ReplicaDescriptor{
            .id = 6100,
            .descriptor_variant =
                lm::MemoryDescriptor{
                    .buffer_descriptor = {.size_ = s.x.values[0].size(),
                                          .buffer_address_ = 0x10000,
                                          .protocol_ = "tcp",
                                          .transport_endpoint_ =
                                              "127.0.0.2:1"}},
            .status = lm::ReplicaStatus::COMPLETE});
    auto got = Read(kY, s.x.names);
    ASSERT_FALSE(got[0].has_value());
    EXPECT_EQ(got[0].error(), ErrorCode::TRANSFER_FAIL);
    EXPECT_EQ(Data(kY).ec_decode_keys, 0u);
    ExpectRead(kY, s.x);  // its memory down: X's disk
    EXPECT_EQ(Data(kY).ec_decode_keys, 0u);
    EXPECT_EQ(c_[kX].remote_read()->GetStats().pushes, 1u);
}

// A member shorter than where the value lies reads as zeros: not asked past
// its body; the parity, at its offset in P's bucket, all the way.
TEST_F(EcDecodeTest, AMemberShorterThanTheValueReadsAsZeros) {
    const auto s = TwoMembers(48, {64 * kKiB, 64 * kKiB, 64 * kKiB, 50 * kKiB},
                              {20 * kKiB}, 1800);
    // The first value runs past Y's body, the last ones lie past it.
    ASSERT_GT(s.y.bucket.body_len, s.x.offsets[0]);
    ASSERT_LT(s.y.bucket.body_len, s.x.offsets[0] + s.x.values[0].size());
    ASSERT_GE(s.x.offsets[3], s.y.bucket.body_len);
    uint64_t within = 0;  // of the values, the bytes within Y's body
    for (size_t k = 0; k < s.x.values.size(); ++k) {
        if (s.y.bucket.body_len > s.x.offsets[k]) {
            within += std::min<uint64_t>(s.x.values[k].size(),
                                         s.y.bucket.body_len - s.x.offsets[k]);
        }
    }
    master_.heartbeats = true;
    master_.SetHeartbeatLost(Endpoint(kX), 5000);
    const auto y_served = c_[kY].remote_read()->GetStats();
    ExpectRead(kP, s.x);
    EXPECT_EQ(Data(kP).ec_decode_ok, s.x.names.size());
    // Y asked for those bytes only, in one call.
    const auto y_now = c_[kY].remote_read()->GetStats();
    EXPECT_EQ(y_now.range_reads, y_served.range_reads + 1);
    EXPECT_EQ(y_now.range_bytes - y_served.range_bytes, within);
}

// Two hosts of the stripe down (beyond its design): one round, the values
// misses, at once.
TEST_F(EcDecodeTest, AnotherHostOfTheStripeDownTooIsAMissAfterOneRound) {
    const auto s = TwoMembers(49, {80 * kKiB, 10 * kKiB}, {120 * kKiB}, 1900);
    c_[kX].Stop();
    c_[kP].Stop();
    const auto start = std::chrono::steady_clock::now();
    auto got = Read(kY, s.x.names);
    EXPECT_LT(std::chrono::steady_clock::now() - start, 3s);
    for (const auto& g : got) {
        ASSERT_FALSE(g.has_value());
        EXPECT_EQ(g.error(), ErrorCode::OBJECT_NOT_FOUND);
    }
    const auto d = Data(kY);
    EXPECT_EQ(d.ec_decode_reads, 1u);
    EXPECT_EQ(d.ec_decode_failed, s.x.names.size());
    EXPECT_EQ(d.ec_decode_ok, 0u);
    EXPECT_EQ(d.get_misses, s.x.names.size());
}

// D2: the reader is X, its disk failing (its bucket file cut short): the
// values decoded from the others.
TEST_F(EcDecodeTest, ThisHostsDiskFailingIsDecoded) {
    const auto s =
        TwoMembers(50, {80 * kKiB, 10 * kKiB, 33 * kKiB}, {120 * kKiB}, 2000);
    Reader(kX);
    std::filesystem::resize_file(BucketFile(kX, s.x.bucket.bucket_id), 0);
    ExpectRead(kX, s.x);
    const auto d = Data(kX);
    EXPECT_GE(d.disk_read_failures, 1u);
    EXPECT_EQ(d.ec_decode_ok, s.x.names.size());
    EXPECT_EQ(d.ec_decode_direct, 0u);
}

// Another host's replica (another IP) in the listing: read rather than
// decoded, the first read failing (X's disk failing).
TEST_F(EcDecodeTest, AnotherHostsReplicaIsReadRatherThanDecoded) {
    const auto s = TwoMembers(51, {80 * kKiB, 10 * kKiB}, {120 * kKiB}, 2100);
    std::vector<le::PutItem> items;
    for (size_t k = 0; k < s.x.keys.size(); ++k) {
        items.push_back(
            {.key = s.x.keys[k],
             .value = {le::Slice{const_cast<char*>(s.x.values[k].data()),
                                 s.x.values[k].size()}}});
    }
    for (auto e :
         syncAwait(le::Put(*c_[kY].local_engine(), std::move(items)))) {
        ASSERT_EQ(e, ErrorCode::OK);
    }
    const std::string other = "127.0.0.2:" + std::to_string(c_[kY].rpc_port());
    for (size_t k = 0; k < s.x.names.size(); ++k) {
        master_.AddReplicaAfter(s.x.names[k],
                                DiskReplica(kY, s.x.values[k].size(), other));
    }
    // Its clock known at that address too: pushed from (push-deadline.md).
    ASSERT_TRUE(c_[kP].data()->WaitForPeerClock(other, 5s));
    std::filesystem::resize_file(BucketFile(kX, s.x.bucket.bucket_id), 0);
    ExpectRead(kP, s.x);
    const auto d = Data(kP);
    EXPECT_EQ(d.ec_decode_keys, 0u);
    EXPECT_EQ(d.ec_decode_reselected, s.x.names.size());
    EXPECT_GE(c_[kY].remote_read()->GetStats().pushes, 1u);
}

// The master in resync (no stripe told): nothing decoded, the read fails as
// without EC.
TEST_F(EcDecodeTest, WithoutItsStripeAValueIsNotDecoded) {
    const auto s = TwoMembers(52, {80 * kKiB}, {120 * kKiB}, 2200);
    master_.ec_views = false;
    c_[kX].Stop();
    auto got = Read(kY, s.x.names);
    ASSERT_FALSE(got[0].has_value());
    EXPECT_EQ(got[0].error(), ErrorCode::RPC_FAIL);
    EXPECT_EQ(Data(kY).ec_decode_keys, 0u);
}

// The decode staging smaller than a batch's ranges: the values wait for room
// in it, a few at a time (D5); one larger than all of it is a miss.
class EcSmallStagingTest : public EcDecodeTest {
   protected:
    void Configure(size_t i, RealClient::Options& o) override {
        if (i == kP) o.ec.decode_staging_bytes = 256 * kKiB;
    }
};

TEST_F(EcSmallStagingTest, ValuesWaitForRoomInTheDecodeStaging) {
    // X's values at 0, 64, 128, 192 and 256 KiB; Y's body past all of them:
    // 128 KiB of ranges each for the first four, 400 for the last.
    const auto s =
        TwoMembers(53, {64 * kKiB, 64 * kKiB, 64 * kKiB, 64 * kKiB, 200 * kKiB},
                   {256 * kKiB, 256 * kKiB}, 2300);
    master_.heartbeats = true;
    master_.SetHeartbeatLost(Endpoint(kX), 5000);
    auto got = Read(kP, s.x.names);
    for (size_t k = 0; k < 4; ++k) {
        ASSERT_TRUE(got[k].has_value()) << k;
        EXPECT_TRUE(std::memcmp(Reader(kP).at(k * kSlot), s.x.values[k].data(),
                                s.x.values[k].size()) == 0)
            << k;
    }
    ASSERT_FALSE(got[4].has_value());
    EXPECT_EQ(got[4].error(), ErrorCode::OBJECT_NOT_FOUND);
    const auto d = Data(kP);
    EXPECT_EQ(d.ec_decode_reads, 1u);
    EXPECT_EQ(d.ec_decode_waves, 2u);
    EXPECT_EQ(d.ec_decode_ok, 4u);
    EXPECT_EQ(d.ec_decode_failed, 1u);
    EXPECT_EQ(c_[kP].metrics()->ec_decode_staging_wait_us.Get().count, 2u);
    EXPECT_EQ(c_[kP].data()->GetEcStaging().free_bytes, 256 * kKiB);
}

// The staging held by the decode of one get (a member's ranges held at a gate):
// another's waits for room, in the staging's queue, then goes on.
TEST_F(EcSmallStagingTest, AGetWaitsForAnotherToFreeTheDecodeStaging) {
    const auto x = WriteBucket(kX, "q", {64 * kKiB, 64 * kKiB}, 2600);
    const auto y = WriteBucket(kY, "qy", {256 * kKiB}, 2700);
    const auto h = Protect(55, {{kX, &x}, {kY, &y}});
    Register(kX, x);
    // Y's ranges through the gate: 128 KiB a value, the whole staging for
    // the two.
    const std::string gate = StartGate();
    gated_.pass = 0;
    master_.SetEcStripe(55, {{.endpoint = Endpoint(kX),
                              .bucket_id = x.bucket.bucket_id,
                              .body_len = x.bucket.body_len,
                              .seal_tag = x.bucket.seal_tag},
                             {.endpoint = gate,
                              .bucket_id = y.bucket.bucket_id,
                              .body_len = y.bucket.body_len,
                              .seal_tag = y.bucket.seal_tag},
                             {.endpoint = Endpoint(kP),
                              .bucket_id = h.parity_bucket_id,
                              .offset = h.parity_offset,
                              .body_len = h.xor_len,
                              .seal_tag = h.parity_seal_tag}});
    master_.heartbeats = true;
    master_.SetHeartbeatLost(Endpoint(kX), 5000);
    DummyReader& first = Reader(kP);
    DummyReader second(c_[kP].rpc_port(), c_[kP].ipc_socket_name(), 8 * kMiB);
    ASSERT_TRUE(second.ok());
    std::vector<tl::expected<int64_t, ErrorCode>> a, b;
    std::thread one([&] { a = first.Get(x.names, kSlot); });
    ASSERT_TRUE(WaitFor([&] { return gated_.waiting.load() == 1; }));
    std::thread two([&] { b = second.Get(x.names, kSlot); });
    EXPECT_TRUE(
        WaitFor([&] { return c_[kP].data()->GetEcStaging().waiters == 1; }));
    EXPECT_EQ(c_[kP].data()->GetEcStaging().free_bytes, 0u);
    gated_.open = true;
    one.join();
    two.join();
    ASSERT_EQ(a.size(), 2u);
    ASSERT_EQ(b.size(), 2u);
    for (size_t k = 0; k < 2; ++k) {
        ASSERT_TRUE(a[k].has_value()) << k;
        ASSERT_TRUE(b[k].has_value()) << k;
        EXPECT_TRUE(std::memcmp(first.at(k * kSlot), x.values[k].data(),
                                x.values[k].size()) == 0);
        EXPECT_TRUE(std::memcmp(second.at(k * kSlot), x.values[k].data(),
                                x.values[k].size()) == 0);
    }
    const auto d = Data(kP);
    EXPECT_EQ(d.ec_decode_ok, 4u);
    EXPECT_EQ(d.ec_decode_waves, 2u);
    EXPECT_EQ(c_[kP].data()->GetEcStaging().waiters, 0u);
    EXPECT_EQ(c_[kP].data()->GetEcStaging().free_bytes, 256 * kKiB);
}

// A parity's host that takes a decode's read late (frozen with it in its
// socket, round 1): the reader gives up on it after 6 s, the value a miss,
// and quarantines its part of the decode staging. The decodes after it
// never read into that part and decode right, also with the late write
// landing while one is under way; the part given back once the host says
// it is done.
TEST_F(EcDecodeTest, StagingAnOwnerMayStillWriteIntoIsNotUsedAgain) {
    const auto s = TwoMembers(61, {100 * kKiB, 64 * kKiB, 30 * kKiB},
                              {120 * kKiB, 120 * kKiB}, 6100);
    master_.heartbeats = true;
    master_.SetHeartbeatLost(Endpoint(kX), 600000);  // decoded at once
    // P's first read: value 0's parity range.
    auto p =
        Freeze(kP, kY, [](const lm::ReadBucketRangesRequest&) { return true; });
    auto got = Read(kY, {s.x.names[0]});
    ASSERT_EQ(got.size(), 1u);
    EXPECT_FALSE(got[0].has_value());
    const auto q = c_[kY].data()->GetEcQuarantine();
    EXPECT_EQ(q.reads, 1u);
    EXPECT_EQ(q.bytes, 100 * kKiB);
    EXPECT_EQ(q.quarantined, 1u);
    const auto staging = c_[kY].data()->GetEcStaging();
    EXPECT_EQ(staging.free_bytes, staging.bytes - 100 * kKiB);
    EXPECT_EQ(Metric(c_[kY].RenderMetrics(), "mooncake_ec_quarantined_bytes"),
              100.0 * kKiB);
    // P up again, still holding it: X's values decode right.
    ASSERT_TRUE(WaitFor([&] { return Data(kY).peers_down == 0; }));
    ExpectRead(kY, s.x);
    // Its late write lands while the next decode reads.
    p->thaw_on_next = true;
    ExpectRead(kY, s.x);
    EXPECT_TRUE(p->landed.load());
    p->ExpectNoneInto();
    // Its fence says it is done: the part given back.
    EXPECT_TRUE(WaitFor([&] {
        const auto now = c_[kY].data()->GetEcQuarantine();
        return now.reads == 0 && now.bytes == 0 && now.released == 1;
    }));
    EXPECT_EQ(c_[kY].data()->GetEcStaging().free_bytes, staging.bytes);
    ExpectRead(kY, s.x);
    const auto d = Data(kY);
    EXPECT_EQ(d.ec_decode_ok, 3 * s.x.names.size());
    EXPECT_EQ(d.ec_decode_failed, 1u);
}

// The decode staging all but quarantined: a value it no longer has room
// for is a miss at once; one it has, decoded.
class EcQuarantinedStagingTest : public EcDecodeTest {
   protected:
    void Configure(size_t i, RealClient::Options& o) override {
        if (i == kY) o.ec.decode_staging_bytes = 256 * kKiB;
    }
};

TEST_F(EcQuarantinedStagingTest, AValueWithoutRoomIsAMiss) {
    const auto s =
        TwoMembers(62, {150 * kKiB, 64 * kKiB, 20 * kKiB}, {64 * kKiB}, 6200);
    master_.heartbeats = true;
    master_.SetHeartbeatLost(Endpoint(kX), 600000);
    auto p =
        Freeze(kP, kY, [](const lm::ReadBucketRangesRequest&) { return true; });
    // Value 0's parity range quarantined: the first 152 KiB of the 256
    // (whole units).
    auto got = Read(kY, {s.x.names[0]});
    ASSERT_FALSE(got.at(0).has_value());
    ASSERT_EQ(c_[kY].data()->GetEcQuarantine().bytes, 152 * kKiB);
    ASSERT_TRUE(WaitFor([&] { return Data(kY).peers_down == 0; }));
    const uint64_t failed = Data(kY).ec_decode_failed;
    got = Read(kY, s.x.names);
    ASSERT_EQ(got.size(), 3u);
    EXPECT_FALSE(got[0].has_value());  // 216 KiB of ranges, 104 left
    for (size_t k = 1; k < 3; ++k) {
        ASSERT_TRUE(got[k].has_value()) << k;
        EXPECT_TRUE(std::memcmp(Reader(kY).at(k * kSlot), s.x.values[k].data(),
                                s.x.values[k].size()) == 0)
            << k;
    }
    EXPECT_EQ(Data(kY).ec_decode_failed, failed + 1);
    p->thawed = true;
    EXPECT_TRUE(WaitFor(
        [&] { return c_[kY].data()->GetEcQuarantine().released == 1; }));
    ExpectRead(kY, s.x);
}

// A master with EC but without BatchGetReplicaListEc: asked once, then
// BatchGetReplicaList, as without EC.
class EcNoListMasterTest : public EcDecodeTest {
   protected:
    void ConfigureMaster() override { master_.ec_get_rpc = false; }
};

TEST_F(EcNoListMasterTest, GetsAskBatchGetReplicaListAndDecodeNothing) {
    const auto s = TwoMembers(54, {80 * kKiB, 10 * kKiB}, {120 * kKiB}, 2400);
    for (int round = 0; round < 3; ++round) ExpectRead(kY, s.x);
    const auto d = Data(kY);
    EXPECT_EQ(d.ec_list_unsupported, 1u);
    EXPECT_GE(master_.bgrl_calls(), 3u);
    EXPECT_EQ(master_.bgrl_ec_calls(), 0u);
    EXPECT_EQ(d.ec_decode_keys, 0u);
    EXPECT_EQ(d.get_failures, 0u);
}

// EC off at the master: gets as before (BatchGetReplicaList), a value
// whose owner is gone not decoded, no decode metric.
class EcOffDecodeTest : public EcDecodeTest {
   protected:
    void ConfigureMaster() override { master_.ec_enabled = false; }
    bool ExpectEcOn() const override { return false; }
};

TEST_F(EcOffDecodeTest, ReadsAsBeforeAndDecodesNothing) {
    // Written straight into X's engine: no bucket is reported with EC off.
    Written x;
    std::vector<le::PutItem> items;
    for (size_t k = 0; k < 2; ++k) {
        x.names.push_back("off" + std::to_string(k));
        x.keys.push_back(DiskTier::StorageKey("default", x.names.back()));
        x.values.push_back(Pattern(40 * kKiB, 2500 + uint32_t(k)));
    }
    for (size_t k = 0; k < 2; ++k) {
        items.push_back(
            {.key = x.keys[k],
             .value = {le::Slice{x.values[k].data(), x.values[k].size()}}});
    }
    auto put = syncAwait(
        le::PutWithLocations(*c_[kX].local_engine(), std::move(items)));
    for (auto e : put.results) ASSERT_EQ(e, ErrorCode::OK);
    for (const auto& l : put.locations) x.offsets.push_back(l.offset);
    x.bucket.bucket_id = put.locations[0].bucket_id;
    Register(kX, x);
    ExpectRead(kP, x);
    EXPECT_GE(master_.bgrl_calls(), 1u);
    EXPECT_EQ(master_.bgrl_ec_calls(), 0u);
    EXPECT_FALSE(c_[kP].data()->ec_reads());
    c_[kX].Stop();
    auto got = Read(kY, x.names);
    for (const auto& g : got) {
        ASSERT_FALSE(g.has_value());
        EXPECT_EQ(g.error(), ErrorCode::RPC_FAIL);
    }
    EXPECT_EQ(Data(kY).ec_decode_keys, 0u);
    EXPECT_EQ(master_.bgrl_ec_calls(), 0u);
    EXPECT_EQ(c_[kY].data()->GetEcStaging().bytes, 0u);  // never readied
    const std::string m = c_[kY].RenderMetrics();
    EXPECT_EQ(m.find("mooncake_ec_decode"), std::string::npos);
}

// ------------------------------------------------------ rebuilds (PR 5)

// `n` bytes of a file at `offset` inverted, on its disk.
void Damage(const std::string& path, uint64_t offset, size_t n) {
    const int fd = ::open(path.c_str(), O_RDWR);
    ASSERT_GE(fd, 0) << path;
    std::string bytes(n, '\0');
    ASSERT_EQ(::pread(fd, bytes.data(), n, static_cast<off_t>(offset)),
              static_cast<ssize_t>(n));
    for (auto& c : bytes) c = static_cast<char>(~c);
    ASSERT_EQ(::pwrite(fd, bytes.data(), n, static_cast<off_t>(offset)),
              static_cast<ssize_t>(n));
    ::fsync(fd);
    ::close(fd);
}

// X's bucket (client 0) in a stripe with Y's (client 1), its parity on P
// (client 2), X's values at the master on X's disk where they are; X's
// rebuild given to P as the master gives it (15.8).
class EcRebuildTest : public EcDecodeTest {
   protected:
    struct Scene {
        Written x, y;
        lm::EcParityHeader h;
    };
    Scene TwoMembersOnP(uint64_t seq, const std::vector<size_t>& x_sizes,
                        const std::vector<size_t>& y_sizes, uint32_t seed) {
        Scene s{.x = WriteBucket(kX, "x" + std::to_string(seq) + "_", x_sizes,
                                 seed),
                .y = WriteBucket(kY, "y" + std::to_string(seq) + "_", y_sizes,
                                 seed + 100),
                .h = {}};
        s.h = Protect(seq, {{kX, &s.x}, {kY, &s.y}});
        Register(kX, s.x);
        return s;
    }
    // The rebuild of member `slot` of h's stripe: its data members, then
    // the parity (its meta copy's offset that of the member's).
    lm::EcTask RebuildTask(uint64_t task_id, const lm::EcParityHeader& h,
                           uint32_t slot, int64_t deadline_ms = 60000) {
        lm::EcTask t{.task_id = task_id,
                     .type = lm::kEcTaskRebuild,
                     .stripe = h.id,
                     .members = h.members,
                     .slot = slot,
                     .bucket_id = 0,
                     .deadline_ms = deadline_ms};
        t.members.push_back(
            {.client_id = Id(kP),
             .endpoint = Endpoint(kP),
             .bucket_id = h.parity_bucket_id,
             .body_len = h.xor_len,
             .seal_tag = h.parity_seal_tag,
             .meta_off_in_parity = h.members.at(slot).meta_off_in_parity,
             .meta_len = h.members.at(slot).meta_len});
        return t;
    }
    // Client i's value of `key` (a read: an access), nullopt if none.
    std::optional<std::string> Value(size_t i, const std::string& key) {
        std::vector<char> out(c_[i].local_engine()->ReadCapacity(4 * kMiB));
        auto got = syncAwait(le::GetItems(
            *c_[i].local_engine(),
            {{.key = key, .dest = le::Slice{out.data(), out.size()}}}));
        if (got.at(0).result != ErrorCode::OK) return std::nullopt;
        return std::string(static_cast<const char*>(got[0].value.ptr),
                           got[0].value.size);
    }
    // Bytes of client i's bucket `id`, through its engine.
    std::optional<std::string> BucketBytes(size_t i, uint64_t id,
                                           uint64_t offset, uint64_t length) {
        auto listed = syncAwait(le::ListBuckets(*c_[i].local_engine()));
        if (!listed) return std::nullopt;
        auto b = std::find_if(
            listed->begin(), listed->end(),
            [&](const le::BucketInfo& info) { return info.bucket_id == id; });
        if (b == listed->end()) return std::nullopt;
        std::string out(length, '\0');
        std::vector<le::BucketRange> ranges{
            {.offset = offset, .dest = le::Slice{out.data(), out.size()}}};
        const ErrorCode e = syncAwait(
            le::ReadBucketRange(*c_[i].local_engine(), id, b->seal_tag,
                                std::move(ranges), le::Priority::kP2));
        if (e != ErrorCode::OK) return std::nullopt;
        return out;
    }
    // What the master was told of each of s.x's keys, the latest of its
    // ReplaceLocalDisk calls for s's stripe (and the tenant it was told
    // with); every call of P's for X's bucket.
    std::map<std::string, lm::ReplaceLocalDiskItem> Told(
        const Scene& s, std::map<std::string, std::string>* tenants = nullptr) {
        std::map<std::string, lm::ReplaceLocalDiskItem> told;
        for (const auto& c : master_.ReplaceCalls()) {
            if (c.stripe != s.h.id) continue;
            EXPECT_EQ(c.client_id, Id(kP));
            EXPECT_EQ(c.from_client_id, Id(kX));
            EXPECT_EQ(c.from_bucket_id, s.x.bucket.bucket_id);
            EXPECT_EQ(c.from_seal_tag, s.x.bucket.seal_tag);
            EXPECT_LE(c.items.size(), EcAgent::kReplaceBatch);
            for (const auto& item : c.items) {
                told[item.key] = item;
                if (tenants) (*tenants)[item.key] = c.tenant_id;
            }
        }
        return told;
    }
    // s.x's values on P but `absent`: each as written, the master told
    // where it is, P's there, and P's bucket holding it there; `absent` not
    // on P.
    void ExpectRebuilt(const Scene& s, const std::set<size_t>& absent = {}) {
        const auto told = Told(s);
        for (size_t k = 0; k < s.x.names.size(); ++k) {
            const auto value = Value(kP, s.x.keys[k]);
            if (absent.count(k)) {
                EXPECT_FALSE(value.has_value()) << "value " << k << " on P";
                continue;
            }
            ASSERT_TRUE(value.has_value()) << "value " << k << " not on P";
            EXPECT_TRUE(*value == s.x.values[k])
                << "value " << k << " not as written";
            auto item = told.find(s.x.names[k]);
            ASSERT_NE(item, told.end()) << "value " << k << " not told";
            const lm::ReplaceLocalDiskItem& i = item->second;
            EXPECT_EQ(i.size, s.x.values[k].size());
            EXPECT_GT(i.new_bucket_id, 0u);
            EXPECT_TRUE(BucketBytes(kP, i.new_bucket_id, i.new_offset,
                                    i.size) == s.x.values[k])
                << "value " << k << " not where the master was told";
            auto owner = master_.DiskOwnerOf(s.x.names[k]);
            ASSERT_TRUE(owner.has_value()) << k;
            EXPECT_EQ(owner->client_id, Id(kP)) << k;
            EXPECT_EQ(owner->endpoint, Endpoint(kP)) << k;
            ASSERT_TRUE(owner->location.has_value()) << k;
            EXPECT_EQ(owner->location->first, i.new_bucket_id) << k;
            EXPECT_EQ(owner->location->second, i.new_offset) << k;
        }
    }
    uint64_t Bytes(const Written& w) {
        uint64_t n = 0;
        for (const auto& v : w.values) n += v.size();
        return n;
    }
};

// X gone: its values, from Y's bucket and the parity, on P's disk as they
// were written, the master told where (one call, every key), the stripe's
// members' buckets read without an access; then read from P.
TEST_F(EcRebuildTest, RebuildsAMemberOnItsParitysHost) {
    // X's body longer than Y's: XORed with zeros past it. Odd sizes.
    const auto s =
        TwoMembersOnP(61, {100 * kKiB, 37 * kKiB, 5000, 64 * kKiB + 3, 1},
                      {64 * kKiB, 3000}, 3000);
    ASSERT_LT(s.y.bucket.body_len, s.x.bucket.body_len);
    c_[kX].Stop();
    const auto y_served = c_[kY].remote_read()->GetStats();
    master_.QueueEcTask(Id(kP), RebuildTask(1061, s.h, 0));
    auto r = Result(kP, 1061);
    ASSERT_TRUE(r);
    EXPECT_EQ(r->error, 0) << toString(static_cast<ErrorCode>(r->error));
    ExpectRebuilt(s);
    const auto calls = master_.ReplaceCalls();
    ASSERT_EQ(calls.size(), 1u);
    EXPECT_EQ(calls[0].stripe, s.h.id);
    EXPECT_EQ(calls[0].tenant_id, "default");
    EXPECT_EQ(calls[0].items.size(), s.x.names.size());
    // Y read as far as its body goes (shorter than X's); the parity here.
    const auto y_now = c_[kY].remote_read()->GetStats();
    EXPECT_GE(y_now.range_reads, y_served.range_reads + 1);
    EXPECT_EQ(y_now.range_bytes - y_served.range_bytes, s.y.bucket.body_len);
    for (const auto& k : s.y.keys) {
        auto o = Object(kY, k);
        ASSERT_TRUE(o);
        EXPECT_FALSE(o->read_since_write);
    }
    const auto e = Ec(kP);
    EXPECT_EQ(e.rebuilds, 1u);
    EXPECT_EQ(e.tasks_done[lm::kEcTaskRebuild], 1u);
    EXPECT_EQ(e.rebuild_keys, s.x.names.size());
    EXPECT_EQ(e.rebuild_bytes, Bytes(s.x));
    EXPECT_EQ(e.rebuild_crc_dropped, 0u);
    EXPECT_EQ(e.replace_results[lm::kReplaceReplaced], s.x.names.size());
    EXPECT_GE(e.rebuild_read_bytes,
              s.x.bucket.body_len + s.x.bucket.meta_len + s.y.bucket.body_len);
    const std::string m = c_[kP].RenderMetrics();
    EXPECT_EQ(Metric(m, "mooncake_ec_rebuild_tasks_total"), 1);
    EXPECT_EQ(Metric(m, "mooncake_ec_rebuild_ok_total"), 1);
    EXPECT_EQ(Metric(m, "mooncake_ec_rebuild_failed_total"), 0);
    EXPECT_EQ(Metric(m, "mooncake_ec_rebuild_keys_total"),
              1.0 * s.x.names.size());
    EXPECT_EQ(Metric(m, "mooncake_ec_rebuild_bytes_total"), 1.0 * Bytes(s.x));
    EXPECT_EQ(Metric(m, "mooncake_ec_rebuild_crc_dropped_keys_total"), 0);
    EXPECT_EQ(Metric(m, "mooncake_ec_rebuild_replace_results_total",
                     {"result=\"replaced\""}),
              1.0 * s.x.names.size());
    EXPECT_EQ(Metric(m, "mooncake_ec_rebuild_replace_results_total",
                     {"result=\"gone\""}),
              0);
    EXPECT_GE(Metric(m, "mooncake_client_rpc_count",
                     {"rpc_name=\"ReplaceLocalDisk\""}),
              1);
    // The bucket written: a data bucket of P's, told so.
    const auto told = Told(s);
    const uint64_t rebuilt = told.begin()->second.new_bucket_id;
    EXPECT_TRUE(WaitFor([&] {
        const auto st = master_.EcState(Id(kP));
        auto it = st.buckets.find(rebuilt);
        return it != st.buckets.end() && !it->second.parity;
    }));
    // A get finds them on P now, X down.
    ExpectRead(kY, s.x);
    ExpectNoReservedKeyAtTheMaster();
}

// X's reserved keys are its own: not rebuilt, not told. Its keys of two
// tenants: told a tenant at a time.
TEST_F(EcRebuildTest, AMembersReservedKeysAreNotRebuiltItsTenantsTold) {
    Written x;
    const std::string reserved = ReservedKeys::Key("rebuild_test");
    const std::string extra = Pattern(9000, 3333);
    std::vector<le::PutItem> items;
    items.push_back(
        {.key = reserved,
         .value = {le::Slice{const_cast<char*>(extra.data()), extra.size()}}});
    for (size_t k = 0; k < 3; ++k) {
        x.names.push_back("rk" + std::to_string(k));
        x.keys.push_back(
            DiskTier::StorageKey(k < 2 ? "default" : "other", x.names.back()));
        x.values.push_back(Pattern(20 * kKiB + k, 3300 + uint32_t(k)));
    }
    for (size_t k = 0; k < 3; ++k) {
        items.push_back(
            {.key = x.keys[k],
             .value = {le::Slice{x.values[k].data(), x.values[k].size()}}});
    }
    auto put = syncAwait(le::PutWithLocations(
        *c_[kX].local_engine(), std::move(items), le::Priority::kP1));
    for (auto e : put.results) ASSERT_EQ(e, ErrorCode::OK);
    const uint64_t id = put.locations[0].bucket_id;
    for (size_t k = 0; k < 3; ++k) {
        ASSERT_EQ(put.locations[k + 1].bucket_id, id);
        x.offsets.push_back(put.locations[k + 1].offset);
    }
    ASSERT_TRUE(WaitFor([&] {
        const auto st = master_.EcState(Id(kX));
        auto it = st.buckets.find(id);
        if (it == st.buckets.end()) return false;
        x.bucket = it->second;
        return true;
    }));
    const auto y = WriteBucket(kY, "ry", {80 * kKiB}, 3400);
    Scene s{.x = x, .y = y, .h = {}};
    s.h = Protect(62, {{kX, &s.x}, {kY, &s.y}});
    Register(kX, s.x);
    master_.QueueEcTask(Id(kP), RebuildTask(1062, s.h, 0));
    auto r = Result(kP, 1062);
    ASSERT_TRUE(r);
    EXPECT_EQ(r->error, 0) << toString(static_cast<ErrorCode>(r->error));
    ExpectRebuilt(s);
    EXPECT_FALSE(HasObject(kP, reserved));
    std::map<std::string, std::string> tenants;
    EXPECT_EQ(Told(s, &tenants).size(), 3u);
    EXPECT_EQ(tenants["rk0"], "default");
    EXPECT_EQ(tenants["rk1"], "default");
    EXPECT_EQ(tenants["rk2"], "other");
    EXPECT_EQ(master_.ReplaceCalls().size(), 2u);
    EXPECT_EQ(Ec(kP).rebuild_keys, 3u);
    EXPECT_EQ(Ec(kP).rebuild_crc_dropped, 0u);
}

// The master says a key is gone (deleted, written again): P deletes its
// copy; the others are P's. An answer of another kind: counted, the copy
// kept.
TEST_F(EcRebuildTest, AKeyGoneAtTheMasterIsDeletedHere) {
    const auto s = TwoMembersOnP(
        63, {40 * kKiB, 40 * kKiB, 40 * kKiB, 40 * kKiB}, {120 * kKiB}, 3500);
    master_.ForgetObject(s.x.names[0]);
    master_.SetReplaceResult(s.x.names[1], lm::kReplaceGone);
    master_.SetReplaceResult(s.x.names[3], 7);
    master_.QueueEcTask(Id(kP), RebuildTask(1063, s.h, 0));
    auto r = Result(kP, 1063);
    ASSERT_TRUE(r);
    EXPECT_EQ(r->error, 0) << toString(static_cast<ErrorCode>(r->error));
    EXPECT_FALSE(HasObject(kP, s.x.keys[0]));
    EXPECT_FALSE(HasObject(kP, s.x.keys[1]));
    EXPECT_TRUE(Value(kP, s.x.keys[2]) == s.x.values[2]);
    EXPECT_TRUE(Value(kP, s.x.keys[3]) == s.x.values[3]);
    EXPECT_EQ(Told(s).size(), 4u);  // all told: two gone, one of another kind
    auto owner = master_.DiskOwnerOf(s.x.names[2]);
    ASSERT_TRUE(owner);
    EXPECT_EQ(owner->client_id, Id(kP));
    const auto e = Ec(kP);
    EXPECT_EQ(e.replace_results[lm::kReplaceGone], 2u);
    EXPECT_EQ(e.replace_results[lm::kReplaceReplaced], 1u);
    EXPECT_EQ(e.replace_results[0], 1u);
    const std::string m = c_[kP].RenderMetrics();
    EXPECT_EQ(Metric(m, "mooncake_ec_rebuild_replace_results_total",
                     {"result=\"gone\""}),
              2);
    EXPECT_EQ(Metric(m, "mooncake_ec_rebuild_replace_results_total",
                     {"result=\"other\""}),
              1);
}

// k = 1 (a mirror): X's values from the parity alone, no member read.
TEST_F(EcRebuildTest, AMirroredMemberIsRebuiltFromItsParityAlone) {
    Scene s{.x = WriteBucket(kX, "m75_", {70 * kKiB, 1, 33 * kKiB}, 4700),
            .y = {},
            .h = {}};
    s.h = Protect(75, {{kX, &s.x}});
    Register(kX, s.x);
    c_[kX].Stop();
    const auto y_served = c_[kY].remote_read()->GetStats();
    master_.QueueEcTask(Id(kP), RebuildTask(1083, s.h, 0));
    auto r = Result(kP, 1083);
    ASSERT_TRUE(r);
    EXPECT_EQ(r->error, 0) << toString(static_cast<ErrorCode>(r->error));
    ExpectRebuilt(s);
    EXPECT_EQ(c_[kY].remote_read()->GetStats().range_reads,
              y_served.range_reads);
    EXPECT_EQ(Ec(kP).rebuild_read_bytes,
              s.x.bucket.body_len + s.x.bucket.meta_len);
}

// A member's bytes damaged on its disk: the values of X they go into fail
// their crc, and are neither written nor told; the others are.
TEST_F(EcRebuildTest, AValueNotAsItsRecordSaysIsDropped) {
    const auto s = TwoMembersOnP(64, {30 * kKiB, 30 * kKiB, 30 * kKiB},
                                 {120 * kKiB}, 3600);
    ASSERT_GT(s.y.bucket.body_len, s.x.offsets[1] + 200);
    Damage(BucketFile(kY, s.y.bucket.bucket_id), s.x.offsets[1] + 100, 16);
    master_.QueueEcTask(Id(kP), RebuildTask(1064, s.h, 0));
    auto r = Result(kP, 1064);
    ASSERT_TRUE(r);
    EXPECT_EQ(r->error, 0) << toString(static_cast<ErrorCode>(r->error));
    ExpectRebuilt(s, {1});
    const auto told = Told(s);
    EXPECT_EQ(told.count(s.x.names[1]), 0u);
    EXPECT_EQ(told.size(), 2u);
    // The master still has it on X: not P's.
    auto owner = master_.DiskOwnerOf(s.x.names[1]);
    ASSERT_TRUE(owner);
    EXPECT_EQ(owner->client_id, Id(kX));
    EXPECT_EQ(Ec(kP).rebuild_crc_dropped, 1u);
    EXPECT_EQ(Ec(kP).rebuild_keys, 2u);
    EXPECT_EQ(Metric(c_[kP].RenderMetrics(),
                     "mooncake_ec_rebuild_crc_dropped_keys_total"),
              1);
}

// Another member gone (its bucket evicted, deleted) or down: the task
// fails (OBJECT_NOT_FOUND), nothing written, nothing told.
TEST_F(EcRebuildTest, AnotherMemberGoneOrDownFailsIt) {
    const auto s =
        TwoMembersOnP(65, {30 * kKiB, 30 * kKiB}, {120 * kKiB}, 3700);
    auto deleted = syncAwait(le::Delete(*c_[kY].local_engine(), s.y.keys));
    for (auto e : deleted) ASSERT_EQ(e, ErrorCode::OK);
    master_.QueueEcTask(Id(kP), RebuildTask(1065, s.h, 0));
    auto r = Result(kP, 1065);
    ASSERT_TRUE(r);
    EXPECT_EQ(r->error, static_cast<int32_t>(ErrorCode::OBJECT_NOT_FOUND));
    for (const auto& k : s.x.keys) EXPECT_FALSE(HasObject(kP, k));
    EXPECT_TRUE(master_.ReplaceCalls().empty());
    EXPECT_EQ(Ec(kP).tasks_failed[lm::kEcTaskRebuild], 1u);
    EXPECT_EQ(
        Metric(c_[kP].RenderMetrics(), "mooncake_ec_rebuild_failed_total"), 1);
    // Its host down: the same.
    const auto t = TwoMembersOnP(66, {30 * kKiB}, {60 * kKiB}, 3800);
    c_[kY].Stop();
    master_.QueueEcTask(Id(kP), RebuildTask(1066, t.h, 0));
    auto down = Result(kP, 1066);
    ASSERT_TRUE(down);
    EXPECT_EQ(down->error, static_cast<int32_t>(ErrorCode::OBJECT_NOT_FOUND));
    for (const auto& k : t.x.keys) EXPECT_FALSE(HasObject(kP, k));
    EXPECT_TRUE(master_.ReplaceCalls().empty());
}

// A task that is not of this P's parity: its stripe's parity not here, of
// another bucket, members not the parity's, X the parity, X out of range.
TEST_F(EcRebuildTest, ATaskNotOfThisParityIsRefused) {
    const auto s = TwoMembersOnP(67, {30 * kKiB}, {40 * kKiB}, 3900);
    auto other = RebuildTask(1067, s.h, 0);
    other.stripe.seq += 1000;
    auto tag = RebuildTask(1068, s.h, 0);
    tag.members.back().seal_tag ^= 1;
    auto member = RebuildTask(1069, s.h, 0);
    member.members[1].seal_tag ^= 1;
    auto parity = RebuildTask(1070, s.h, 0);
    parity.slot = 2;
    auto past = RebuildTask(1071, s.h, 0);
    past.slot = 7;
    // One at a time: one given while another of its stripe waits is the
    // master's again, the other given up.
    const std::vector<std::pair<lm::EcTask, ErrorCode>> want = {
        {other, ErrorCode::OBJECT_NOT_FOUND},
        {tag, ErrorCode::OBJECT_NOT_FOUND},
        {member, ErrorCode::INVALID_PARAMS},
        {parity, ErrorCode::INVALID_PARAMS},
        {past, ErrorCode::INVALID_PARAMS}};
    for (const auto& [task, error] : want) {
        master_.QueueEcTask(Id(kP), task);
        auto r = Result(kP, task.task_id);
        ASSERT_TRUE(r) << task.task_id;
        EXPECT_EQ(r->error, static_cast<int32_t>(error)) << task.task_id;
    }
    for (const auto& k : s.x.keys) EXPECT_FALSE(HasObject(kP, k));
    EXPECT_TRUE(master_.ReplaceCalls().empty());
    EXPECT_EQ(Ec(kP).tasks_failed[lm::kEcTaskRebuild], 5u);
    // The parity is still there: the right task is done.
    master_.QueueEcTask(Id(kP), RebuildTask(1072, s.h, 0));
    auto r = Result(kP, 1072);
    ASSERT_TRUE(r);
    EXPECT_EQ(r->error, 0) << toString(static_cast<ErrorCode>(r->error));
    ExpectRebuilt(s);
}

// Given again (the master's timeout passed, its result lost): done from
// scratch, the master's replacement finding every key P's already.
TEST_F(EcRebuildTest, DoneAgainItChangesNothing) {
    const auto s = TwoMembersOnP(68, {50 * kKiB, 20 * kKiB, 70 * kKiB},
                                 {100 * kKiB}, 4000);
    master_.QueueEcTask(Id(kP), RebuildTask(1073, s.h, 0));
    auto first = Result(kP, 1073);
    ASSERT_TRUE(first);
    ASSERT_EQ(first->error, 0);
    ExpectRebuilt(s);
    const auto before = Told(s);
    master_.QueueEcTask(Id(kP), RebuildTask(1074, s.h, 0));
    auto again = Result(kP, 1074);
    ASSERT_TRUE(again);
    EXPECT_EQ(again->error, 0)
        << toString(static_cast<ErrorCode>(again->error));
    ExpectRebuilt(s);
    const auto e = Ec(kP);
    EXPECT_EQ(e.replace_results[lm::kReplaceReplaced], s.x.names.size());
    EXPECT_EQ(e.replace_results[lm::kReplaceAlreadyOnCaller], s.x.names.size());
    EXPECT_EQ(e.replace_results[lm::kReplaceGone], 0u);
    EXPECT_EQ(master_.ReplaceCalls().size(), 2u);
    // Written anew: the second's bucket, the first's values replaced.
    const auto after = Told(s);
    EXPECT_NE(after.begin()->second.new_bucket_id,
              before.begin()->second.new_bucket_id);
}

// The master not taking ReplaceLocalDisk (tried kReplaceAttempts times):
// the task fails, the values written but not P's. P restarted, nothing of
// it kept: given again, done from scratch.
TEST_F(EcRebuildTest, NotToldItIsDoneAgainAfterARestart) {
    const auto s =
        TwoMembersOnP(69, {50 * kKiB, 20 * kKiB}, {100 * kKiB}, 4100);
    master_.replace_error = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    master_.QueueEcTask(Id(kP), RebuildTask(1075, s.h, 0));
    auto r = Result(kP, 1075);
    ASSERT_TRUE(r);
    EXPECT_EQ(r->error,
              static_cast<int32_t>(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
    EXPECT_EQ(master_.ReplaceCalls().size(),
              static_cast<size_t>(EcAgent::kReplaceAttempts));
    for (size_t k = 0; k < s.x.names.size(); ++k) {
        EXPECT_TRUE(HasObject(kP, s.x.keys[k])) << k;
        auto owner = master_.DiskOwnerOf(s.x.names[k]);
        ASSERT_TRUE(owner);
        EXPECT_EQ(owner->client_id, Id(kX));
    }
    master_.replace_error = ErrorCode::OK;
    Restart(kP);
    master_.QueueEcTask(Id(kP), RebuildTask(1076, s.h, 0));
    auto again = Result(kP, 1076);
    ASSERT_TRUE(again);
    EXPECT_EQ(again->error, 0)
        << toString(static_cast<ErrorCode>(again->error));
    ExpectRebuilt(s);
    const auto e = Ec(kP);
    EXPECT_EQ(e.replace_results[lm::kReplaceReplaced] +
                  e.replace_results[lm::kReplaceAlreadyOnCaller],
              s.x.names.size());
}

// One rebuild at a time (7.4): the second waits for the first, held while
// it reads Y; both done.
TEST_F(EcRebuildTest, OneAtATime) {
    const auto s = TwoMembersOnP(70, {40 * kKiB}, {150 * kKiB}, 4200);
    const auto t = TwoMembersOnP(71, {30 * kKiB, 10 * kKiB}, {90 * kKiB}, 4300);
    const std::string gate = StartGate();
    gated_.pass = 0;
    auto first = RebuildTask(1077, s.h, 0);
    auto second = RebuildTask(1078, t.h, 0);
    first.members[1].endpoint = gate;
    second.members[1].endpoint = gate;
    master_.QueueEcTask(Id(kP), first);
    master_.QueueEcTask(Id(kP), second);
    ASSERT_TRUE(WaitFor([&] { return gated_.waiting.load() >= 1; }));
    std::this_thread::sleep_for(300ms);
    EXPECT_EQ(Ec(kP).rebuilds, 1u);
    const int held = gated_.calls.load();
    EXPECT_EQ(held, gated_.waiting.load());
    gated_.open = true;
    auto a = Result(kP, 1077);
    auto b = Result(kP, 1078);
    ASSERT_TRUE(a);
    ASSERT_TRUE(b);
    EXPECT_EQ(a->error, 0) << toString(static_cast<ErrorCode>(a->error));
    EXPECT_EQ(b->error, 0) << toString(static_cast<ErrorCode>(b->error));
    ExpectRebuilt(s);
    ExpectRebuilt(t);
    EXPECT_EQ(Ec(kP).rebuilds, 2u);
}

// Given again while it runs (another task id: the master's timeout passed):
// the older stops, never told; the newer is done.
TEST_F(EcRebuildTest, GivenAgainTheOlderStops) {
    const auto s = TwoMembersOnP(74, {40 * kKiB, 8 * kKiB}, {150 * kKiB}, 4600);
    const std::string gate = StartGate();
    gated_.pass = 0;
    auto older = RebuildTask(1081, s.h, 0);
    older.members[1].endpoint = gate;
    master_.QueueEcTask(Id(kP), older);
    ASSERT_TRUE(WaitFor([&] { return gated_.waiting.load() >= 1; }));
    const uint64_t dropped = Ec(kP).tasks_dropped;
    master_.QueueEcTask(Id(kP), RebuildTask(1082, s.h, 0));
    ASSERT_TRUE(WaitFor(
        [&] { return Ec(kP).tasks_received[lm::kEcTaskRebuild] == 2; }));
    gated_.open = true;
    auto r = Result(kP, 1082);
    ASSERT_TRUE(r);
    EXPECT_EQ(r->error, 0) << toString(static_cast<ErrorCode>(r->error));
    ExpectRebuilt(s);
    EXPECT_TRUE(WaitFor([&] { return Ec(kP).tasks_dropped == dropped + 1; }));
    EXPECT_FALSE(master_.EcResult(Id(kP), 1081).has_value());
    EXPECT_EQ(Ec(kP).rebuilds, 2u);
    EXPECT_EQ(master_.ReplaceCalls().size(), 1u);
}

// Past its deadline (deadline_ms from when P got it): it fails
// (LEASE_EXPIRED), nothing written, nothing told.
TEST_F(EcRebuildTest, PastItsDeadlineItFails) {
    const auto s = TwoMembersOnP(72, {40 * kKiB}, {150 * kKiB}, 4400);
    const std::string gate = StartGate();
    gated_.pass = 0;
    auto task = RebuildTask(1079, s.h, 0, /*deadline_ms=*/400);
    task.members[1].endpoint = gate;
    master_.QueueEcTask(Id(kP), task);
    ASSERT_TRUE(WaitFor([&] { return gated_.waiting.load() >= 1; }));
    std::this_thread::sleep_for(600ms);
    gated_.open = true;
    auto r = Result(kP, 1079);
    ASSERT_TRUE(r);
    EXPECT_EQ(r->error, static_cast<int32_t>(ErrorCode::LEASE_EXPIRED));
    for (const auto& k : s.x.keys) EXPECT_FALSE(HasObject(kP, k));
    EXPECT_TRUE(master_.ReplaceCalls().empty());
}

// A master without ReplaceLocalDisk: the rebuild fails (NOT_SUPPORTED),
// asked once; EC goes on.
class EcNoReplaceMasterTest : public EcRebuildTest {
   protected:
    void ConfigureMaster() override { master_.ec_replace_rpc = false; }
};

TEST_F(EcNoReplaceMasterTest, ARebuildFailsAndECGoesOn) {
    const auto s = TwoMembersOnP(73, {40 * kKiB}, {60 * kKiB}, 4500);
    master_.QueueEcTask(Id(kP), RebuildTask(1080, s.h, 0));
    auto r = Result(kP, 1080);
    ASSERT_TRUE(r);
    EXPECT_EQ(r->error, static_cast<int32_t>(ErrorCode::NOT_SUPPORTED));
    auto owner = master_.DiskOwnerOf(s.x.names[0]);
    ASSERT_TRUE(owner);
    EXPECT_EQ(owner->client_id, Id(kX));
    // Heartbeats again on a new connection.
    const size_t beats = master_.EcRequests(Id(kP)).size();
    EXPECT_TRUE(WaitFor(
        [&] { return master_.EcRequests(Id(kP)).size() >= beats + 2; }));
    EXPECT_EQ(Ec(kP).state, 1);
    EXPECT_TRUE(c_[kP].ec()->active());
}

// Read coalescing observe mode with EC-protected stripes (read-coalescing.md
// 3.4, 10.6): healthy EC first reads participate alongside unprotected SSD
// keys, only direct EC decode and post-failure EC rereads count under
// reason="ec", and memory-chosen replicas are not counted as skipped SSD reads.
class ObserveEcDecodeTest : public EcDecodeTest {
   protected:
    void Configure(size_t i, RealClient::Options& o) override {
        if (i == kY || i == kP) o.read_coalesce = ReadCoalesceMode::kObserve;
    }
};

TEST_F(ObserveEcDecodeTest, MixedBatchObservesPlainAndHealthyEc) {
    const auto s = TwoMembers(81, {80 * kKiB, 10 * kKiB}, {120 * kKiB}, 5100);
    const auto plain = WriteBucket(kX, "plain81_", {40 * kKiB}, 5200);
    master_.AddObject(plain.names[0], DiskReplica(kX, plain.values[0].size()));
    auto got = Read(kY, {plain.names[0], s.x.names[0], s.x.names[1]});
    ASSERT_EQ(got.size(), 3u);
    for (const auto& r : got) ASSERT_TRUE(r.has_value());
    EXPECT_EQ(std::memcmp(Reader(kY).at(0), plain.values[0].data(),
                          plain.values[0].size()),
              0);
    EXPECT_EQ(std::memcmp(Reader(kY).at(kSlot), s.x.values[0].data(),
                          s.x.values[0].size()),
              0);
    EXPECT_EQ(std::memcmp(Reader(kY).at(2 * kSlot), s.x.values[1].data(),
                          s.x.values[1].size()),
              0);
    const auto d = Data(kY);
    EXPECT_EQ(d.observed_remote_disk.keys, 3u);
    EXPECT_EQ(
        d.observed_remote_disk.bytes,
        plain.values[0].size() + s.x.values[0].size() + s.x.values[1].size());
    EXPECT_EQ(d.observed_local_disk.keys, 0u);
    EXPECT_EQ(d.coalesce_skipped_ec, 0u);
    EXPECT_EQ(d.coalesce_skipped_backup_read, 0u);
    EXPECT_EQ(d.observed_values_in_flight, 0u);
    EXPECT_EQ(d.observed_batches_in_flight, 0u);
    const std::string m = c_[kY].RenderMetrics();
    EXPECT_EQ(Metric(m, "mooncake_client_get_coalesce_skipped_keys_total",
                     {"reason=\"ec\""}),
              0);
    EXPECT_EQ(Metric(m, "mooncake_client_get_inflight_observed_keys_total",
                     {"source=\"ssd_remote\""}),
              3);
}

TEST_F(ObserveEcDecodeTest, DirectEcDecodeCountsSsdAndExcludesMemoryChosen) {
    const auto s = TwoMembers(82, {80 * kKiB, 10 * kKiB}, {120 * kKiB}, 5300);
    master_.heartbeats = true;
    master_.SetHeartbeatLost(Endpoint(kX), 5000);
    ExpectRead(kP, s.x);
    const auto dp = Data(kP);
    EXPECT_EQ(dp.ec_decode_direct, s.x.names.size());
    EXPECT_EQ(dp.observed_remote_disk.keys, 0u);
    EXPECT_EQ(dp.coalesce_skipped_ec, s.x.names.size());
    EXPECT_EQ(dp.observed_values_in_flight, 0u);
    EXPECT_EQ(dp.observed_batches_in_flight, 0u);

    // Striped key with a memory replica on the owner's host:
    // 1) First read chooses the memory replica (not yet known down), fails its
    //    handshake, and decodes: not an SSD read, so skipped stays 0.
    // 2) Second read avoids the known-down memory replica and reselects the
    //    owner's SSD replica before ChooseEc switches to direct decode: counts
    //    as 1 skipped SSD read.
    master_.heartbeats = false;
    const auto s2 = TwoMembers(83, {60 * kKiB}, {90 * kKiB}, 5400);
    master_.AddReplicaBefore(
        s2.x.names[0],
        lm::ReplicaDescriptor{
            .id = 9100,
            .descriptor_variant =
                lm::MemoryDescriptor{
                    .buffer_descriptor = {.size_ = s2.x.values[0].size(),
                                          .buffer_address_ = 0x10000,
                                          .protocol_ = "tcp",
                                          .transport_endpoint_ =
                                              "127.0.0.1:1"}},
            .status = lm::ReplicaStatus::COMPLETE});
    ExpectRead(kY, s2.x);
    auto dy = Data(kY);
    EXPECT_EQ(dy.ec_decode_ok, 1u);
    EXPECT_EQ(dy.ec_decode_direct, 0u);
    EXPECT_EQ(dy.observed_remote_disk.keys, 0u);
    EXPECT_EQ(dy.coalesce_skipped_ec, 0u);

    ExpectRead(kY, s2.x);
    dy = Data(kY);
    EXPECT_EQ(dy.ec_decode_ok, 2u);
    EXPECT_EQ(dy.ec_decode_direct, 1u);
    EXPECT_EQ(dy.observed_remote_disk.keys, 0u);
    EXPECT_EQ(dy.coalesce_skipped_ec, 1u);

    // 3) Direct decode when the chosen primary replica is still a memory
    //    replica (host lost via heartbeat, memory endpoint not marked down):
    //    does not increment coalesce_skipped_ec.
    master_.heartbeats = true;
    const auto s3 = TwoMembers(84, {50 * kKiB}, {70 * kKiB}, 5500);
    master_.AddReplicaBefore(
        s3.x.names[0],
        lm::ReplicaDescriptor{
            .id = 9101,
            .descriptor_variant =
                lm::MemoryDescriptor{
                    .buffer_descriptor = {.size_ = s3.x.values[0].size(),
                                          .buffer_address_ = 0x20000,
                                          .protocol_ = "tcp",
                                          .transport_endpoint_ =
                                              "127.0.0.1:2"}},
            .status = lm::ReplicaStatus::COMPLETE});
    ExpectRead(kY, s3.x);
    dy = Data(kY);
    EXPECT_EQ(dy.ec_decode_ok, 3u);
    EXPECT_EQ(dy.ec_decode_direct, 2u);
    EXPECT_EQ(dy.observed_remote_disk.keys, 0u);
    EXPECT_EQ(dy.coalesce_skipped_ec, 1u);
    EXPECT_EQ(dy.observed_values_in_flight, 0u);
    EXPECT_EQ(dy.observed_batches_in_flight, 0u);
}

class CoalesceEcDecodeTest : public EcDecodeTest {
   protected:
    void Configure(size_t i, RealClient::Options& o) override {
        if (i == kY) o.read_coalesce = ReadCoalesceMode::kOn;
    }
};

TEST_F(CoalesceEcDecodeTest,
       MixedBatchCoalescesHealthyEcAndDecodesOnHostFailure) {
    const auto s = TwoMembers(85, {80 * kKiB, 10 * kKiB}, {120 * kKiB}, 5600);
    const auto plain = WriteBucket(kX, "plain85_", {40 * kKiB}, 5700);
    master_.AddObject(plain.names[0], DiskReplica(kX, plain.values[0].size()));
    auto got = Read(kY, {plain.names[0], s.x.names[0], s.x.names[1]});
    ASSERT_EQ(got.size(), 3u);
    for (const auto& r : got) ASSERT_TRUE(r.has_value());
    EXPECT_EQ(std::memcmp(Reader(kY).at(0), plain.values[0].data(),
                          plain.values[0].size()),
              0);
    EXPECT_EQ(std::memcmp(Reader(kY).at(kSlot), s.x.values[0].data(),
                          s.x.values[0].size()),
              0);
    EXPECT_EQ(std::memcmp(Reader(kY).at(2 * kSlot), s.x.values[1].data(),
                          s.x.values[1].size()),
              0);
    auto d = Data(kY);
    EXPECT_EQ(d.coalesce_skipped_ec, 0u);
    EXPECT_EQ(d.coalesce_flights_in_flight, 0u);
    EXPECT_EQ(d.coalesce_waiters_in_flight, 0u);
    const std::string m = c_[kY].RenderMetrics();
    EXPECT_EQ(m.find("mooncake_client_get_inflight_"), std::string::npos);
    EXPECT_EQ(Metric(m, "mooncake_client_get_coalesce_skipped_keys_total",
                     {"reason=\"ec\""}),
              0);

    // Owner fails without prior heartbeat_lost: concurrent reads enter the
    // coalescing path first, leader abandons and decodes via ec_round, and any
    // waiter falls back cleanly without double-decoding.
    DummyReader r1(c_[kY].rpc_port(), c_[kY].ipc_socket_name(), 8 * kMiB);
    DummyReader r2(c_[kY].rpc_port(), c_[kY].ipc_socket_name(), 8 * kMiB);
    ASSERT_TRUE(r1.ok() && r2.ok());
    std::memset(r1.at(0), 0x5a, s.x.names.size() * kSlot);
    std::memset(r2.at(0), 0x5a, s.x.names.size() * kSlot);

    c_[kX].Stop();
    std::vector<tl::expected<int64_t, ErrorCode>> got1, got2;
    std::thread t1([&] { got1 = r1.Get(s.x.names, kSlot); });
    std::thread t2([&] { got2 = r2.Get(s.x.names, kSlot); });
    t1.join();
    t2.join();

    ASSERT_EQ(got1.size(), s.x.names.size());
    ASSERT_EQ(got2.size(), s.x.names.size());
    for (size_t k = 0; k < s.x.names.size(); ++k) {
        ASSERT_TRUE(got1[k].has_value())
            << "r1 value " << k << ": " << toString(got1[k].error());
        ASSERT_TRUE(got2[k].has_value())
            << "r2 value " << k << ": " << toString(got2[k].error());
        EXPECT_EQ(std::memcmp(r1.at(k * kSlot), s.x.values[k].data(),
                              s.x.values[k].size()),
                  0);
        EXPECT_EQ(std::memcmp(r2.at(k * kSlot), s.x.values[k].data(),
                              s.x.values[k].size()),
                  0);
    }
    d = Data(kY);
    EXPECT_EQ(d.ec_decode_ok, 2 * s.x.names.size());
    EXPECT_EQ(d.ec_decode_failed, 0u);
    EXPECT_EQ(d.get_misses, 0u);
    EXPECT_EQ(d.get_failures, 0u);
    EXPECT_EQ(d.coalesce_flights_in_flight, 0u);
    EXPECT_EQ(d.coalesce_waiters_in_flight, 0u);

    // Owner is now known down: next read takes direct EC decode and counts
    // skipped{reason="ec"}.
    const uint64_t skipped_before = d.coalesce_skipped_ec;
    const uint64_t direct_before = d.ec_decode_direct;
    ExpectRead(kY, s.x);
    d = Data(kY);
    EXPECT_EQ(d.ec_decode_direct, direct_before + s.x.names.size());
    EXPECT_EQ(d.coalesce_skipped_ec, skipped_before + s.x.names.size());
    EXPECT_EQ(d.coalesce_flights_in_flight, 0u);
    EXPECT_EQ(d.coalesce_waiters_in_flight, 0u);
}

}  // namespace
}  // namespace mooncake::v2::real_client
