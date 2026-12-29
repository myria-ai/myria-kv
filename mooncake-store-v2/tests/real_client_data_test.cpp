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

// The real client's data path, step 2: a stand-in for today's dummy client
// (a coro_rpc client of the mooncake::RealClient stub, and the abstract
// socket that takes its memory) against a stand-in master, with the memory
// engine in process (replicas copied in this host) and a peer TE (replicas
// moved by TE). Compatibility with the real 1.x dummy client and master is
// checked end to end outside the unit tests (real-client.md 8).
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <condition_variable>
#include <cstring>
#include <filesystem>
#include <set>
#include <sstream>
#include <future>
#include <thread>

#include <async_simple/coro/SyncAwait.h>
#include <gtest/gtest.h>
#include <ylt/coro_http/coro_http_client.hpp>
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "dummy/wire.h"
#include "real_client/remote_read.h"
#include "fake_etcd.h"
#include "fake_master.h"
#include "mooncake_v2/common/prometheus.h"
#include "mooncake_v2/common/version.h"
#include "mooncake_v2/local_engine/local_engine_coro.h"
#include "mooncake_v2/master_router/master_router.h"
#include "mooncake_v2/real_client/real_client.h"
#include "config.h"  // transfer engine: globalConfig
#include "transfer_engine.h"

namespace mooncake::v2::real_client {
namespace {

using namespace std::chrono_literals;
using testing::FakeMaster;
namespace me = memory_engine;
namespace le = local_engine;
constexpr uint64_t kMiB = 1ull << 20;
constexpr uint64_t kValue = 64 * 1024;

std::unique_ptr<TransferEngine> NewTcpEngine() {
    auto engine = std::make_unique<TransferEngine>(false);
    if (engine->init("P2PHANDSHAKE", "127.0.0.1:12345", "127.0.0.1", 12345) !=
        0) {
        return nullptr;
    }
    if (engine->installTransport("tcp", nullptr) == nullptr) return nullptr;
    return engine;
}

// Today's dummy client, as far as the real client sees it.
class Dummy {
   public:
    Dummy(int port, std::string ipc) : ipc_(std::move(ipc)) {
        id = lm::NewUuid();
        auto ec = async_simple::coro::syncAwait(
            rpc_.connect("127.0.0.1:" + std::to_string(port), 3s));
        connected = !ec;
    }
    ~Dummy() {
        for (auto& [base, size] : maps_) munmap(base, size);
    }

    // Shared memory handed to the real client; its address here.
    char* Share(size_t size, bool local_buffer = false) {
        const int fd = memfd_create("dummy", MFD_CLOEXEC);
        if (fd < 0 || ftruncate(fd, size) != 0) return nullptr;
        char* base = static_cast<char*>(
            mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0));
        maps_.emplace_back(base, size);
        status = Register(fd, base, size, local_buffer);
        close(fd);
        return base;
    }

    template <auto func, typename... Args>
    auto Call(Args&&... args) {
        auto r = async_simple::coro::syncAwait(
            rpc_.call<func>(std::forward<Args>(args)...));
        EXPECT_TRUE(r.has_value()) << r.error().msg;
        return std::move(r.value());
    }

    std::vector<tl::expected<void, ErrorCode>> Put(
        std::vector<std::string> keys, std::vector<char*> bufs, size_t size,
        lm::ReplicateConfig config = {}) {
        std::vector<uint64_t> addrs;
        for (char* b : bufs) addrs.push_back(reinterpret_cast<uint64_t>(b));
        return Call<&mooncake::RealClient::batch_put_from_dummy_helper>(
            keys, addrs, std::vector<size_t>(keys.size(), size), config,
            int32_t{-1}, id);
    }
    std::vector<tl::expected<int64_t, ErrorCode>> Get(
        std::vector<std::string> keys, std::vector<char*> bufs, size_t size) {
        std::vector<uint64_t> addrs;
        for (char* b : bufs) addrs.push_back(reinterpret_cast<uint64_t>(b));
        return Call<&mooncake::RealClient::batch_get_into_dummy_helper>(
            keys, addrs, std::vector<size_t>(keys.size(), size), int32_t{-1},
            id);
    }
    bool TryGet(std::vector<std::string> keys, std::vector<char*> bufs,
                size_t size) {
        std::vector<uint64_t> addrs;
        for (char* b : bufs) addrs.push_back(reinterpret_cast<uint64_t>(b));
        auto r = async_simple::coro::syncAwait(
            rpc_.call<&mooncake::RealClient::batch_get_into_dummy_helper>(
                keys, addrs, std::vector<size_t>(keys.size(), size),
                int32_t{-1}, id));
        return r.has_value();
    }

    lm::Uuid id;
    bool connected = false;
    int32_t status = -1;  // of the last registration

   private:
    int32_t Register(int fd, char* base, size_t size, bool local_buffer) {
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
        req.client_id_first = id.first;
        req.client_id_second = id.second;
        req.dummy_base_addr = reinterpret_cast<uint64_t>(base);
        req.shm_size = size;
        req.is_local_buffer = local_buffer;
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
    coro_rpc::coro_rpc_client rpc_;
    std::vector<std::pair<char*, size_t>> maps_;
};

void Fill(char* p, size_t size, int seed) {
    for (size_t i = 0; i < size; ++i) p[i] = static_cast<char>(seed * 31 + i);
}
bool Same(const char* p, size_t size, int seed) {
    for (size_t i = 0; i < size; ++i) {
        if (p[i] != static_cast<char>(seed * 31 + i)) return false;
    }
    return true;
}

// The value of the first sample of `name` with all of `labels`; -1 if none.
double Value(const std::string& text, const std::string& name,
             std::vector<std::string> labels = {});

class DataPathTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        te_ = NewTcpEngine().release();
        peer_ = NewTcpEngine().release();
    }
    static void TearDownTestSuite() {
        delete peer_;
        delete te_;
    }
    void SetUp() override {
        ASSERT_TRUE(te_ && peer_);
        ASSERT_TRUE(master_.Start());
        char tmpl[] = "/tmp/rc_data_XXXXXX";
        dir_ = mkdtemp(tmpl);
        RealClient::Options o;
        o.master_server_address = master_.address();
        o.local_hostname = "10.0.0.1:12345";
        o.transfer_engine = te_;
        o.rpc_port = 0;
        o.ipc_socket_name =
            "rc_data_" + std::to_string(getpid()) + "_" +
            ::testing::UnitTest::GetInstance()->current_test_info()->name();
        o.local_engine_type = "memory";
        o.local_engine.capacity_bytes = 16 * kMiB;
        o.in_process_memory = me::Options{.size_bytes = 32 * kMiB,
                                          .numa_nodes = {me::kNoNumaBinding},
                                          .transfer_engine = te_,
                                          .protocol = "tcp"};
        o.memory_grace = 0ms;
        o.ping_interval = 50ms;
        o.dummy_ttl = dummy_ttl_;
        o.disk_tier = false;  // DiskTierTest below
        Configure(o);
        options_ = o;
        ASSERT_TRUE(client_.Start(o));
        // The master knows the client (first ping) before the calls; one
        // giving nothing registers nothing (ClientOnlyTest).
        if (client_.session()) {
            ASSERT_TRUE(master_.WaitFor(
                [&] { return client_.session()->GetState().healthy; }));
        }
        dummy_ = std::make_unique<Dummy>(client_.rpc_port(),
                                         client_.ipc_socket_name());
        ASSERT_TRUE(dummy_->connected);
        buf_ = dummy_->Share(8 * kMiB);
        ASSERT_EQ(dummy_->status, 0);
    }
    void TearDown() override {
        dummy_.reset();
        client_.Stop();
        master_.Stop();
        std::filesystem::remove_all(dir_);
    }
    std::vector<std::string> Keys(int n, const std::string& p = "k") {
        std::vector<std::string> keys;
        for (int i = 0; i < n; ++i) keys.push_back(p + std::to_string(i));
        return keys;
    }
    std::vector<char*> Bufs(int n, size_t at = 0) {
        std::vector<char*> bufs;
        for (int i = 0; i < n; ++i) bufs.push_back(buf_ + at + i * kValue);
        return bufs;
    }
    // A peer host's segment, in `peer_`'s TE, mounted on the master.
    lm::Segment PeerSegment(std::vector<char>& memory, bool registered = true) {
        if (registered) {
            EXPECT_EQ(peer_->registerLocalMemory(memory.data(), memory.size(),
                                                 kWildcardLocation, true, true),
                      0);
        }
        lm::Segment s{.id = lm::NewUuid(),
                      .name = "peer",
                      .base = reinterpret_cast<uintptr_t>(memory.data()),
                      .size = memory.size(),
                      .te_endpoint = peer_->getLocalIpAndPort(),
                      .protocol = "tcp",
                      .host_id = ""};
        master_.AddSegment(s);
        return s;
    }

    static TransferEngine* te_;
    static TransferEngine* peer_;
    virtual void Configure(RealClient::Options&) {}

    std::chrono::seconds dummy_ttl_{60};
    RealClient::Options options_;
    FakeMaster master_;
    std::string dir_;
    RealClient client_;
    std::unique_ptr<Dummy> dummy_;
    char* buf_ = nullptr;
};

TransferEngine* DataPathTest::te_ = nullptr;
TransferEngine* DataPathTest::peer_ = nullptr;

TEST_F(DataPathTest, PutAndGetWithinThisHost) {
    const auto keys = Keys(8);
    for (int i = 0; i < 8; ++i) Fill(buf_ + i * kValue, kValue, i);
    auto put = dummy_->Put(keys, Bufs(8), kValue);
    for (const auto& r : put) EXPECT_TRUE(r.has_value());
    // In the memory engine's segment, where the master put it.
    auto local = client_.memory()->local();
    ASSERT_TRUE(local);
    for (int i = 0; i < 8; ++i) {
        const auto replica = master_.ReplicaOf(keys[i]);  // a copy
        const auto& d = replica->memory()->buffer_descriptor;
        EXPECT_EQ(d.transport_endpoint_, local->te_endpoint);
        EXPECT_TRUE(Same(local->At(d.buffer_address_, kValue), kValue, i));
    }
    EXPECT_EQ(master_.last_config.host_id, "10.0.0.1");  // as 1.x
    EXPECT_EQ(master_.last_tenant, "default");

    auto got = dummy_->Get(keys, Bufs(8, 4 * kMiB), kValue);
    for (int i = 0; i < 8; ++i) {
        ASSERT_TRUE(got[i].has_value());
        EXPECT_EQ(*got[i], static_cast<int64_t>(kValue));
        EXPECT_TRUE(Same(buf_ + 4 * kMiB + i * kValue, kValue, i));
    }
    const auto stats = client_.data()->GetStats();
    EXPECT_EQ(stats.local_copy_bytes, 16 * kValue);
    EXPECT_EQ(stats.transfer_bytes, 0u);
}

TEST_F(DataPathTest, PeerReplicasGoThroughTe) {
    std::vector<char> memory(4 * kMiB);
    const auto peer = PeerSegment(memory);
    master_.allocate_on = peer.id;
    const auto keys = Keys(4);
    for (int i = 0; i < 4; ++i) Fill(buf_ + i * kValue, kValue, 10 + i);
    for (const auto& r : dummy_->Put(keys, Bufs(4), kValue)) {
        EXPECT_TRUE(r.has_value());
    }
    for (int i = 0; i < 4; ++i) {
        const auto replica = master_.ReplicaOf(keys[i]);
        const auto& d = replica->memory()->buffer_descriptor;
        EXPECT_TRUE(
            Same(reinterpret_cast<char*>(d.buffer_address_), kValue, 10 + i));
    }
    auto got = dummy_->Get(keys, Bufs(4, 4 * kMiB), kValue);
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(got[i].has_value());
        EXPECT_TRUE(Same(buf_ + 4 * kMiB + i * kValue, kValue, 10 + i));
    }
    EXPECT_EQ(client_.data()->GetStats().transfer_bytes, 8 * kValue);
    peer_->unregisterLocalMemory(memory.data());
}

TEST_F(DataPathTest, FailedTransferRevokesThePut) {
    std::vector<char> memory(4 * kMiB);
    const auto peer = PeerSegment(memory, /*registered=*/false);
    master_.allocate_on = peer.id;
    auto put = dummy_->Put(Keys(2), Bufs(2), kValue);
    for (const auto& r : put) {
        ASSERT_FALSE(r.has_value());
        EXPECT_EQ(r.error(), ErrorCode::TRANSFER_FAIL);
    }
    EXPECT_EQ(master_.Count("BatchPutRevoke"), 2u);
    EXPECT_EQ(master_.Count("BatchPutEnd"), 0u);
    EXPECT_FALSE(master_.ReplicaOf("k0"));
}

TEST_F(DataPathTest, PutOfAnExistingKeySucceeds) {
    ASSERT_TRUE(dummy_->Put({"x"}, Bufs(1), kValue)[0].has_value());
    auto again = dummy_->Put({"x"}, Bufs(1), kValue);
    EXPECT_TRUE(again[0].has_value());  // 1.x's put semantics
}

TEST_F(DataPathTest, MissesAndBadRequests) {
    ASSERT_TRUE(dummy_->Put({"small"}, Bufs(1), kValue)[0].has_value());
    // On another host's disk, whose real client is gone (nothing listens).
    lm::ReplicaDescriptor ssd{
        .id = 99,
        .descriptor_variant =
            lm::LocalDiskDescriptor{.client_id = {1, 2},
                                    .object_size = kValue,
                                    .transport_endpoint = "127.0.0.1:1"},
        .status = lm::ReplicaStatus::COMPLETE};
    master_.AddObject("on_ssd", ssd);
    // In a replica type this client does not read.
    lm::ReplicaDescriptor dfs{
        .id = 98,
        .descriptor_variant =
            lm::DiskDescriptor{.file_path = "/x", .object_size = kValue},
        .status = lm::ReplicaStatus::COMPLETE};
    master_.AddObject("on_dfs", dfs);
    char outside[64];
    std::vector<uint64_t> addrs = {
        reinterpret_cast<uint64_t>(buf_), reinterpret_cast<uint64_t>(buf_),
        reinterpret_cast<uint64_t>(buf_), reinterpret_cast<uint64_t>(outside)};
    auto got = dummy_->Call<&mooncake::RealClient::batch_get_into_dummy_helper>(
        std::vector<std::string>{"missing", "small", "on_ssd", "small",
                                 "on_dfs"},
        std::vector<uint64_t>{addrs[0], addrs[1], addrs[2], addrs[3], addrs[0]},
        std::vector<size_t>{kValue, 100, kValue, 64, kValue}, int32_t{-1},
        dummy_->id);
    EXPECT_EQ(got[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(got[1].error(), ErrorCode::INVALID_PARAMS);  // buffer too small
    EXPECT_EQ(got[2].error(), ErrorCode::RPC_FAIL);        // owner gone
    EXPECT_EQ(got[3].error(), ErrorCode::INVALID_PARAMS);  // not shared
    EXPECT_EQ(got[4].error(), ErrorCode::OBJECT_NOT_FOUND);
    const auto stats = client_.data()->GetStats();
    EXPECT_EQ(stats.ssd_only_misses, 1u);
    EXPECT_EQ(stats.remote_disk_failures, 1u);
    // Again: the owner is known to be gone, the read fails at once.
    const auto again_start = std::chrono::steady_clock::now();
    auto again = dummy_->Get({"on_ssd"}, Bufs(1), kValue);
    EXPECT_EQ(again[0].error(), ErrorCode::RPC_FAIL);
    EXPECT_LT(std::chrono::steady_clock::now() - again_start, 1s);
    // An unknown dummy client.
    auto unknown =
        dummy_->Call<&mooncake::RealClient::batch_get_into_dummy_helper>(
            std::vector<std::string>{"small"}, std::vector<uint64_t>{addrs[0]},
            std::vector<size_t>{kValue}, int32_t{-1}, lm::Uuid{7, 7});
    EXPECT_EQ(unknown[0].error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(DataPathTest, ReadOutlivingItsLeaseFails) {
    ASSERT_TRUE(dummy_->Put({"l"}, Bufs(1), kValue)[0].has_value());
    master_.lease_ttl_ms = 0;
    auto got = dummy_->Get({"l"}, Bufs(1, 4 * kMiB), kValue);
    EXPECT_EQ(got[0].error(), ErrorCode::LEASE_EXPIRED);
}

TEST_F(DataPathTest, ValuesInSeveralParts) {
    Fill(buf_, kValue, 3);
    const size_t half = kValue / 2;
    auto put = dummy_->Call<
        &mooncake::RealClient::batch_put_from_multi_buffers_dummy_helper>(
        std::vector<std::string>{"m"},
        std::vector<std::vector<uint64_t>>{
            {reinterpret_cast<uint64_t>(buf_),
             reinterpret_cast<uint64_t>(buf_ + half)}},
        std::vector<std::vector<size_t>>{{half, kValue - half}},
        lm::ReplicateConfig{}, int32_t{-1}, dummy_->id);
    ASSERT_TRUE(put[0].has_value());
    // Read back into two parts, the second half first.
    char* out = buf_ + 4 * kMiB;
    auto got = dummy_->Call<
        &mooncake::RealClient::batch_get_into_multi_buffers_dummy_helper>(
        std::vector<std::string>{"m"},
        std::vector<std::vector<uint64_t>>{
            {reinterpret_cast<uint64_t>(out + half),
             reinterpret_cast<uint64_t>(out)}},
        std::vector<std::vector<size_t>>{{half, kValue - half}}, false,
        int32_t{-1}, dummy_->id);
    ASSERT_TRUE(got[0].has_value());
    EXPECT_EQ(std::memcmp(out + half, buf_, half), 0);
    EXPECT_EQ(std::memcmp(out, buf_ + half, kValue - half), 0);
}

// sglang's warm-up: put of bytes, then get through the local buffer.
TEST_F(DataPathTest, PutOfBytesAndGetThroughTheLocalBuffer) {
    char* local = dummy_->Share(1 * kMiB, /*local_buffer=*/true);
    ASSERT_EQ(dummy_->status, 0);
    const std::string value(100000, 'w');
    auto put = dummy_->Call<&mooncake::RealClient::put_dummy_helper>(
        std::string("warm"), std::span<const char>(value.data(), value.size()),
        lm::ReplicateConfig{}, dummy_->id);
    ASSERT_TRUE(put.has_value());
    auto got = dummy_->Call<&mooncake::RealClient::acquire_buffer_dummy>(
        std::string("warm"), dummy_->id);
    ASSERT_TRUE(got.has_value());
    const auto [addr, size] = *got;
    EXPECT_EQ(size, value.size());
    EXPECT_GE(addr, reinterpret_cast<uint64_t>(local));
    EXPECT_EQ(std::string(reinterpret_cast<char*>(addr), size), value);
    EXPECT_TRUE(dummy_
                    ->Call<&mooncake::RealClient::release_buffer_dummy>(
                        addr, dummy_->id)
                    .has_value());
}

TEST_F(DataPathTest, ExistAndRemoveAll) {
    ASSERT_TRUE(dummy_->Put({"e"}, Bufs(1), kValue)[0].has_value());
    auto one =
        dummy_->Call<&mooncake::RealClient::isExist_internal>(std::string("e"));
    EXPECT_TRUE(one.has_value() && *one);
    auto many = dummy_->Call<&mooncake::RealClient::batchIsExist_internal>(
        std::vector<std::string>{"e", "nope"});
    EXPECT_TRUE(*many[0]);
    EXPECT_FALSE(*many[1]);
    auto removed =
        dummy_->Call<&mooncake::RealClient::removeAll_internal>(false);
    ASSERT_TRUE(removed.has_value());
    EXPECT_EQ(*removed, 1);
}

TEST_F(DataPathTest, PingAndUnregister) {
    auto ping = dummy_->Call<&mooncake::RealClient::ping>(dummy_->id);
    ASSERT_TRUE(ping.has_value());
    EXPECT_EQ(ping->client_status, lm::ClientStatus::OK);
    EXPECT_EQ(client_.registry()->GetStats().mappings, 1u);
    EXPECT_TRUE(
        dummy_
            ->Call<&mooncake::RealClient::unregister_shm_buffer_internal>(
                reinterpret_cast<uint64_t>(buf_), dummy_->id)
            .has_value());
    EXPECT_EQ(client_.registry()->GetStats().mappings, 0u);
    // Its memory is gone for the real client.
    auto put = dummy_->Put({"after"}, Bufs(1), kValue);
    EXPECT_EQ(put[0].error(), ErrorCode::INVALID_PARAMS);
}

// Its master away (a failover, a master down): the dummy clients' pings
// are answered OK all the same, so that they do not drop their connection
// to register their memory again, which is the real client's, not the
// master's (real-client.md 9 item 12). /health tells.
TEST_F(DataPathTest, PingsAreOkWithTheMasterAway) {
    master_.Stop();
    ASSERT_TRUE(master_.WaitFor(
        [&] { return !client_.session()->GetState().healthy; }));
    auto ping = dummy_->Call<&mooncake::RealClient::ping>(dummy_->id);
    ASSERT_TRUE(ping.has_value());
    EXPECT_EQ(ping->client_status, lm::ClientStatus::OK);
    EXPECT_FALSE(client_.Health().first);
    EXPECT_EQ(client_.registry()->GetStats().mappings, 1u);
}

// The master restarts at the same address: the IO threads' connections to
// it broke, and each reconnects before its next call, none failing.
TEST_F(DataPathTest, AMasterRestartAtTheSameAddressFailsNoCall) {
    ASSERT_TRUE(dummy_->Put({"before"}, Bufs(1), kValue)[0].has_value());
    const auto port = static_cast<unsigned short>(
        std::stoi(master_.address().substr(master_.address().rfind(':') + 1)));
    const uint64_t reconnects = client_.session()->GetState().reconnects;
    master_.Stop();
    ASSERT_TRUE(master_.WaitFor(
        [&] { return client_.session()->GetState().reconnects > reconnects; }));
    ASSERT_TRUE(master_.Start(port));
    ASSERT_TRUE(
        master_.WaitFor([&] { return client_.session()->GetState().healthy; }));
    for (int i = 0; i < 8; ++i) {
        auto put = dummy_->Put({"after" + std::to_string(i)}, Bufs(1), kValue);
        EXPECT_TRUE(put[0].has_value())
            << i << ": " << toString(put[0].error());
    }
}

// ------------------------------------------- what this host gives, if any

// Neither memory nor disk (architecture.md 6.1): a real client that only
// reads and writes, belonging to no cluster.
class ClientOnlyTest : public DataPathTest {
   protected:
    void Configure(RealClient::Options& o) override {
        o.in_process_memory.reset();
        o.local_engine_type = "none";
    }
};

TEST_F(ClientOnlyTest, RegistersNothingYetReadsAndWrites) {
    EXPECT_EQ(client_.session(), nullptr);
    EXPECT_EQ(client_.memory(), nullptr);
    EXPECT_EQ(client_.local_engine(), nullptr);
    std::vector<char> memory(4 * kMiB);
    const auto peer = PeerSegment(memory);
    master_.allocate_on = peer.id;
    const auto keys = Keys(4);
    for (int i = 0; i < 4; ++i) Fill(buf_ + i * kValue, kValue, 20 + i);
    for (const auto& r : dummy_->Put(keys, Bufs(4), kValue)) {
        EXPECT_TRUE(r.has_value());
    }
    auto got = dummy_->Get(keys, Bufs(4, 4 * kMiB), kValue);
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(got[i].has_value());
        EXPECT_TRUE(Same(buf_ + 4 * kMiB + i * kValue, kValue, 20 + i));
    }
    // Nothing of this host's registered, no heartbeat; healthy as the
    // masters are found.
    std::this_thread::sleep_for(200ms);  // 4 pings' time, were there any
    EXPECT_EQ(master_.pings(), 0u);
    EXPECT_EQ(master_.Count("MountSegment"), 0u);
    EXPECT_EQ(master_.Count("ReMountSegment"), 0u);
    EXPECT_TRUE(client_.Health().first);
    const std::string text = client_.RenderMetrics();
    EXPECT_EQ(text.find("mooncake_client_master_connected"), std::string::npos);
    EXPECT_NE(text.find("mooncake_master_router_ready"), std::string::npos);
    peer_->unregisterLocalMemory(memory.data());
}

TEST_F(ClientOnlyTest, ANewInstanceIdEachStart) {
    const auto first = client_.client_id();
    dummy_.reset();
    client_.Stop();
    ASSERT_TRUE(client_.Start(options_));
    EXPECT_NE(client_.client_id(), first);
}

TEST_F(ClientOnlyTest, TheDiskTierNeedsALocalEngine) {
    auto o = options_;
    o.disk_tier = true;
    o.ipc_socket_name += "_disk";
    RealClient other;
    auto started = other.Start(o);
    ASSERT_FALSE(started);
    EXPECT_EQ(started.error(), ErrorCode::INVALID_PARAMS);
}

// Memory in this process, no local engine: the memory registered and
// written, the instance id not kept.
class NoLocalEngineTest : public DataPathTest {
   protected:
    void Configure(RealClient::Options& o) override {
        o.local_engine_type = "none";
    }
};

TEST_F(NoLocalEngineTest, ItsMemoryIsRegisteredAndUsed) {
    ASSERT_NE(client_.session(), nullptr);
    EXPECT_EQ(client_.local_engine(), nullptr);
    const auto keys = Keys(4);
    for (int i = 0; i < 4; ++i) Fill(buf_ + i * kValue, kValue, 30 + i);
    for (const auto& r : dummy_->Put(keys, Bufs(4), kValue)) {
        EXPECT_TRUE(r.has_value());
    }
    auto local = client_.memory()->local();
    ASSERT_TRUE(local);
    for (int i = 0; i < 4; ++i) {
        const auto replica = master_.ReplicaOf(keys[i]);
        ASSERT_TRUE(replica);
        EXPECT_EQ(replica->memory()->buffer_descriptor.transport_endpoint_,
                  local->te_endpoint);
    }
    auto got = dummy_->Get(keys, Bufs(4, 4 * kMiB), kValue);
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(got[i].has_value());
        EXPECT_TRUE(Same(buf_ + 4 * kMiB + i * kValue, kValue, 30 + i));
    }
}

class SilentDummyTest : public DataPathTest {
   protected:
    SilentDummyTest() { dummy_ttl_ = std::chrono::seconds(1); }
};

TEST_F(SilentDummyTest, LosesItsMemoryAfterTheTtl) {
    EXPECT_EQ(client_.registry()->GetStats().mappings, 1u);
    ASSERT_TRUE(master_.WaitFor(
        [&] { return client_.registry()->GetStats().mappings == 0; }));
    // Released off the IO threads, unregistered from TE.
    ASSERT_TRUE(master_.WaitFor(
        [&] { return client_.registry()->GetStats().retired == 0; }));
}

TEST_F(SilentDummyTest, PingsKeepItsMemory) {
    for (int i = 0; i < 15; ++i) {
        dummy_->Call<&mooncake::RealClient::ping>(dummy_->id);
        std::this_thread::sleep_for(100ms);
    }
    EXPECT_EQ(client_.registry()->GetStats().mappings, 1u);
}

// ------------------------------------------------------------ disk tier

// The disk tier (real-client.md 6.2) against the stand-in master: a bucket
// engine in the test's directory, heartbeats 50 ms apart.
class DiskTierTest : public DataPathTest {
   protected:
    void SetUp() override {
        DataPathTest::SetUp();
        if (HasFatalFailure()) return;
        if (client_.disk()) {
            ASSERT_TRUE(master_.WaitFor(
                [&] { return client_.disk()->GetStats().registered; }));
        }
    }
    void Configure(RealClient::Options& o) override {
        o.disk_tier = true;
        o.peer_down_for = 300ms;
        o.peer_probe_every = 100ms;
        o.local_engine_type = "bucket";
        o.local_engine.path = dir_ + "/disk";
        o.local_engine.capacity_bytes = disk_capacity_;
        o.local_engine.sq_poll_idle_ms = 0;
        o.local_engine.worker_threads = 1;
        o.local_engine.bucket_max_keys = 8;
        o.disk.heartbeat_interval = 50ms;
        o.disk.retry_min = 20ms;
        o.disk.retry_max = 100ms;
        o.disk.rescan_batch_keys = 5;
        o.disk.rescan_batch_interval = 0ms;
    }
    // Puts `n` keys from this host's memory and waits until they are on
    // this disk.
    std::vector<std::string> PutAndOffload(int n, const std::string& p = "d") {
        EXPECT_TRUE(master_.WaitFor(
            [&] { return client_.disk()->GetStats().registered; }));
        const auto keys = Keys(n, p);
        for (int i = 0; i < n; ++i) Fill(buf_ + i * kValue, kValue, 40 + i);
        for (const auto& r : dummy_->Put(keys, Bufs(n), kValue)) {
            EXPECT_TRUE(r.has_value());
        }
        EXPECT_TRUE(master_.WaitFor([&] {
            for (const auto& k : keys) {
                if (!master_.DiskReplicaOf(k)) return false;
            }
            return true;
        }));
        return keys;
    }
    bool RescanDone(uint64_t rescans) {
        return master_.WaitFor([&] {
            const auto s = client_.disk()->GetStats();
            return s.rescans >= rescans && !s.rescan_running;
        });
    }
    void Restart() {
        dummy_.reset();
        client_.Stop();
        ASSERT_TRUE(client_.Start(options_));
        ASSERT_TRUE(master_.WaitFor(
            [&] { return client_.session()->GetState().healthy; }));
        dummy_ = std::make_unique<Dummy>(client_.rpc_port(),
                                         client_.ipc_socket_name());
        buf_ = dummy_->Share(8 * kMiB);
        ASSERT_EQ(dummy_->status, 0);
    }

    uint64_t disk_capacity_ = 64 * kMiB;
};

TEST_F(DiskTierTest, MountsAndReportsCapacity) {
    ASSERT_TRUE(
        master_.WaitFor([&] { return master_.HasDisk(client_.client_id()); }));
    EXPECT_TRUE(master_.WaitFor([&] {
        return master_.DiskCapacity(client_.client_id()) ==
               static_cast<int64_t>(disk_capacity_);
    }));
    // A new disk: registered, and its (empty) rescan done.
    EXPECT_TRUE(RescanDone(1));
    EXPECT_TRUE(client_.disk()->GetStats().registered);
}

TEST_F(DiskTierTest, OffloadsFromThisHostsSegmentAndReadsBack) {
    ASSERT_TRUE(RescanDone(1));
    ASSERT_NE(client_.coalesce_copy_workers(), nullptr);
    EXPECT_EQ(client_.coalesce_copy_workers()->size(),
              options_.coalesce_copy_worker_threads);
    const uint64_t unaligned =
        client_.local_engine()->GetStats().unaligned_write_bytes;
    const auto keys = PutAndOffload(8);
    const auto meta = master_.last_disk_meta;
    EXPECT_EQ(meta.data_size, static_cast<int64_t>(kValue));
    EXPECT_EQ(meta.bucket_id, 0);  // 1.x's bucket fields: not computed
    EXPECT_EQ(meta.transport_endpoint,
              "10.0.0.1:" + std::to_string(client_.rpc_port()));
    const auto disk = client_.disk()->GetStats();
    EXPECT_EQ(disk.offloaded, 8u);
    EXPECT_EQ(disk.offload_failures, 0u);
    // Written at kP1, straight from the segment.
    auto le_stats = client_.local_engine()->GetStats();
    EXPECT_GE(le_stats.priorities[1].started_ops, 1u);
    EXPECT_EQ(le_stats.unaligned_write_bytes, unaligned);

    // Memory evicted: the get reads this disk, at kP0.
    for (const auto& k : keys) master_.DropMemoryReplica(k);
    auto got = dummy_->Get(keys, Bufs(8, 4 * kMiB), kValue);
    for (int i = 0; i < 8; ++i) {
        ASSERT_TRUE(got[i].has_value()) << toString(got[i].error());
        EXPECT_EQ(*got[i], static_cast<int64_t>(kValue));
        EXPECT_TRUE(Same(buf_ + 4 * kMiB + i * kValue, kValue, 40 + i));
    }
    const auto data = client_.data()->GetStats();
    EXPECT_EQ(data.disk_reads, 8u);
    EXPECT_EQ(data.disk_read_bytes, 8 * kValue);
    EXPECT_GE(client_.local_engine()->GetStats().priorities[0].started_ops, 8u);
}

TEST_F(DiskTierTest, ReadsThisDiskIntoSeveralParts) {
    const auto keys = PutAndOffload(1, "parts");
    master_.DropMemoryReplica(keys[0]);
    char* out = buf_ + 4 * kMiB;
    const size_t half = kValue / 2;
    auto got = dummy_->Call<
        &mooncake::RealClient::batch_get_into_multi_buffers_dummy_helper>(
        keys,
        std::vector<std::vector<uint64_t>>{
            {reinterpret_cast<uint64_t>(out + half),
             reinterpret_cast<uint64_t>(out)}},
        std::vector<std::vector<size_t>>{{half, kValue - half}}, false,
        int32_t{-1}, dummy_->id);
    ASSERT_TRUE(got[0].has_value());
    EXPECT_EQ(std::memcmp(out + half, buf_, half), 0);
    EXPECT_EQ(std::memcmp(out, buf_ + half, kValue - half), 0);
}

// Puts `n` values of `size` bytes packed back to back from the start of
// buf_, as sglang's host pool lays its pages out, offloads them and drops
// their memory replicas; then gets them packed into buf_ + `to`.
std::vector<tl::expected<int64_t, ErrorCode>> PackedRoundTrip(
    Dummy& dummy, FakeMaster& master, char* buf, int n, size_t size, size_t to,
    const std::string& p) {
    std::vector<std::string> keys;
    std::vector<char*> from, into;
    for (int i = 0; i < n; ++i) {
        keys.push_back(p + std::to_string(i));
        Fill(buf + i * size, size, 60 + i);
        from.push_back(buf + i * size);
        into.push_back(buf + to + i * size);
    }
    for (const auto& r : dummy.Put(keys, from, size))
        EXPECT_TRUE(r.has_value());
    EXPECT_TRUE(master.WaitFor([&] {
        for (const auto& k : keys) {
            if (!master.DiskReplicaOf(k)) return false;
        }
        return true;
    }));
    for (const auto& k : keys) master.DropMemoryReplica(k);
    return dummy.Get(keys, into, size);
}

// sglang's pages are packed: most start off the engine's alignment and none
// holds the blocks of a value not a whole number of them. Each is read into
// the read staging, aligned, and copied out on a read worker; the engine
// copies nothing (it would on its own workers, behind bucket assembly), and
// nothing past a page is written.
TEST_F(DiskTierTest, UnalignedPagesAreReadThroughTheReadStaging) {
    const uint64_t align = client_.local_engine()->ZeroCopyAlignment();
    ASSERT_GT(align, 0u);
    const size_t size = kValue + 100;  // not a multiple of any alignment
    constexpr int kN = 8;
    const size_t to = 4 * kMiB;
    char* guard = buf_ + to + kN * size;
    std::memset(guard, 'g', 4096);
    const uint64_t engine_copied =
        client_.local_engine()->GetStats().unaligned_read_bytes;
    auto got = PackedRoundTrip(*dummy_, master_, buf_, kN, size, to, "u");
    for (int i = 0; i < kN; ++i) {
        ASSERT_TRUE(got[i].has_value())
            << i << ": " << toString(got[i].error());
        EXPECT_EQ(*got[i], static_cast<int64_t>(size));
        EXPECT_TRUE(Same(buf_ + to + i * size, size, 60 + i)) << i;
    }
    EXPECT_EQ(std::string(guard, 4096), std::string(4096, 'g'));
    EXPECT_EQ(client_.local_engine()->GetStats().unaligned_read_bytes,
              engine_copied);
    EXPECT_EQ(client_.data()->GetStats().disk_reads, uint64_t{kN});
    EXPECT_EQ(client_.data()->GetStats().disk_staged_bytes, kN * size);
    // All of it back once the get answered.
    EXPECT_EQ(client_.read_staging_free_bytes(), options_.read_staging_bytes);
}

// A page aligned and a whole number of the engine's blocks is read straight
// into, through no staging.
TEST_F(DiskTierTest, AlignedWholePagesAreReadInPlace) {
    const uint64_t engine_copied =
        client_.local_engine()->GetStats().unaligned_read_bytes;
    auto got =
        PackedRoundTrip(*dummy_, master_, buf_, 4, kValue, 4 * kMiB, "w");
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(got[i].has_value());
        EXPECT_TRUE(Same(buf_ + 4 * kMiB + i * kValue, kValue, 60 + i)) << i;
    }
    EXPECT_EQ(client_.local_engine()->GetStats().unaligned_read_bytes,
              engine_copied);
    EXPECT_EQ(client_.data()->GetStats().disk_staged_bytes, 0u);
    EXPECT_EQ(client_.read_staging_free_bytes(), options_.read_staging_bytes);
}

// A batch needing more read staging than there is reads through buffers of
// its own, as before the read staging.
class SmallReadStagingTest : public DiskTierTest {
   protected:
    void Configure(RealClient::Options& o) override {
        DiskTierTest::Configure(o);
        o.read_staging_bytes = 64 * 1024;
    }
};

TEST_F(SmallReadStagingTest, ABatchLargerThanTheReadStagingStillReads) {
    const size_t size = kValue + 100;
    auto got = PackedRoundTrip(*dummy_, master_, buf_, 4, size, 4 * kMiB, "s");
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(got[i].has_value()) << toString(got[i].error());
        EXPECT_TRUE(Same(buf_ + 4 * kMiB + i * size, size, 60 + i)) << i;
    }
    EXPECT_EQ(client_.read_staging_free_bytes(), options_.read_staging_bytes);
}

TEST_F(DiskTierTest, AKeyGoneFromThisDiskReadsAsMissing) {
    const auto keys = PutAndOffload(1, "gone");
    master_.DropMemoryReplica(keys[0]);
    // Deleted behind the master's back: its listing is stale.
    ASSERT_EQ(async_simple::coro::syncAwait(
                  le::Delete(*client_.local_engine(),
                             {DiskTier::StorageKey("default", keys[0])}))
                  .at(0),
              ErrorCode::OK);
    auto got = dummy_->Get(keys, Bufs(1, 4 * kMiB), kValue);
    ASSERT_FALSE(got[0].has_value());
    EXPECT_EQ(got[0].error(), ErrorCode::OBJECT_NOT_FOUND);
}

// Read coalescing's observe mode (read-coalescing.md 3.4): reads as
// without it; counts the SSD reads that met reads of the same values in
// flight, and nothing stays in flight once read.
class ObserveDiskTest : public DiskTierTest {
   protected:
    void Configure(RealClient::Options& o) override {
        DiskTierTest::Configure(o);
        o.read_coalesce = ReadCoalesceMode::kObserve;
    }
    double Observed(const std::string& series) {
        return Value(client_.RenderMetrics(),
                     "mooncake_client_get_inflight_" + series,
                     {"source=\"ssd_local\""});
    }
};

TEST_F(ObserveDiskTest, ReadsAsWithoutAndCountsWhatItRead) {
    ASSERT_TRUE(RescanDone(1));
    EXPECT_EQ(client_.coalesce_copy_workers(), nullptr);
    const auto keys = PutAndOffload(8);
    for (const auto& k : keys) master_.DropMemoryReplica(k);
    // One after the other: none met another in flight (the first's values
    // and batch left flight once read).
    for (int round = 0; round < 2; ++round) {
        std::memset(buf_ + 4 * kMiB, 0, 8 * kValue);
        auto got = dummy_->Get(keys, Bufs(8, 4 * kMiB), kValue);
        for (int i = 0; i < 8; ++i) {
            ASSERT_TRUE(got[i].has_value()) << toString(got[i].error());
            EXPECT_TRUE(Same(buf_ + 4 * kMiB + i * kValue, kValue, 40 + i));
        }
    }
    EXPECT_EQ(Observed("observed_keys_total"), 16);
    EXPECT_EQ(Observed("observed_bytes_total"), 16.0 * kValue);
    EXPECT_EQ(Observed("dup_keys_total"), 0);
    EXPECT_EQ(Observed("dup_batch_keys_total"), 0);
    const std::string m = client_.RenderMetrics();
    EXPECT_EQ(Value(m, "mooncake_client_get_inflight_observed_keys_total",
                    {"source=\"ssd_remote\""}),
              0);
    EXPECT_EQ(Value(m, "mooncake_client_get_coalesce_skipped_keys_total",
                    {"reason=\"ec\""}),
              0);
    auto st = client_.data()->GetStats();
    EXPECT_EQ(st.disk_reads, 16u);
    EXPECT_EQ(st.observed_local_disk.keys, 16u);
    EXPECT_EQ(st.observed_local_disk.bytes, 16u * kValue);
    EXPECT_EQ(st.observed_local_disk.dup_keys, 0u);
    EXPECT_EQ(st.observed_local_disk.dup_batch_keys, 0u);
    EXPECT_EQ(st.observed_remote_disk.keys, 0u);
    EXPECT_EQ(st.coalesce_skipped_ec, 0u);
    EXPECT_EQ(st.coalesce_skipped_backup_read, 0u);
    EXPECT_EQ(st.observed_values_in_flight, 0u);
    EXPECT_EQ(st.observed_batches_in_flight, 0u);

    // A missing local SSD value leaves nothing in flight.
    ASSERT_EQ(
        syncAwait(le::Delete(*client_.local_engine(),
                             {DiskTier::StorageKey("default", keys[0])}))[0],
        ErrorCode::OK);
    auto miss = dummy_->Get({keys[0]}, Bufs(1, 4 * kMiB), kValue);
    ASSERT_FALSE(miss[0].has_value());
    EXPECT_EQ(miss[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    st = client_.data()->GetStats();
    EXPECT_EQ(st.observed_local_disk.keys, 17u);
    EXPECT_EQ(st.observed_values_in_flight, 0u);
    EXPECT_EQ(st.observed_batches_in_flight, 0u);
}

TEST_F(DiskTierTest, ObserveMetricsOmittedWhenOff) {
    dummy_.reset();
    client_.Stop();
    options_.read_coalesce = ReadCoalesceMode::kOff;
    ASSERT_TRUE(client_.Start(options_));
    ASSERT_TRUE(
        master_.WaitFor([&] { return client_.session()->GetState().healthy; }));
    dummy_ =
        std::make_unique<Dummy>(client_.rpc_port(), client_.ipc_socket_name());
    ASSERT_TRUE(dummy_->connected);
    buf_ = dummy_->Share(8 * kMiB);
    ASSERT_EQ(dummy_->status, 0);
    EXPECT_EQ(client_.coalesce_copy_workers(), nullptr);
    const auto keys = PutAndOffload(2);
    for (const auto& k : keys) master_.DropMemoryReplica(k);
    auto got = dummy_->Get(keys, Bufs(2, 4 * kMiB), kValue);
    for (const auto& r : got) ASSERT_TRUE(r.has_value());
    const std::string m = client_.RenderMetrics();
    EXPECT_EQ(m.find("mooncake_client_get_inflight_"), std::string::npos);
    EXPECT_EQ(m.find("mooncake_client_get_coalesced_"), std::string::npos);
    EXPECT_EQ(m.find("mooncake_client_get_coalesce_fallbacks_total"),
              std::string::npos);
    EXPECT_EQ(m.find("mooncake_client_get_coalesce_copy_us"),
              std::string::npos);
    EXPECT_EQ(m.find("mooncake_client_get_coalesce_skipped_keys_total"),
              std::string::npos);
    const auto st = client_.data()->GetStats();
    EXPECT_EQ(st.observed_local_disk.keys, 0u);
    EXPECT_EQ(st.observed_values_in_flight, 0u);
    EXPECT_EQ(st.observed_batches_in_flight, 0u);
}

// Dummy clients reading the same values at once: every read right, and once
// they all ended nothing is in flight (a read alone after them meets none).
TEST_F(ObserveDiskTest, ConcurrentReadersLeaveNothingInFlight) {
    ASSERT_TRUE(RescanDone(1));
    const auto keys = PutAndOffload(8);
    for (const auto& k : keys) master_.DropMemoryReplica(k);
    constexpr int kReaders = 3, kRounds = 10;
    std::vector<std::unique_ptr<Dummy>> dummies;
    std::vector<char*> bases;
    for (int r = 0; r < kReaders; ++r) {
        dummies.push_back(std::make_unique<Dummy>(client_.rpc_port(),
                                                  client_.ipc_socket_name()));
        bases.push_back(dummies.back()->Share(8 * kValue));
        ASSERT_EQ(dummies.back()->status, 0);
    }
    std::atomic<int> wrong{0};
    std::vector<std::thread> threads;
    for (int r = 0; r < kReaders; ++r) {
        threads.emplace_back([&, r] {
            std::vector<char*> bufs;
            for (int i = 0; i < 8; ++i) bufs.push_back(bases[r] + i * kValue);
            for (int round = 0; round < kRounds; ++round) {
                std::memset(bases[r], 0, 8 * kValue);
                auto got = dummies[r]->Get(keys, bufs, kValue);
                for (int i = 0; i < 8; ++i) {
                    if (!got[i] || !Same(bufs[i], kValue, 40 + i)) ++wrong;
                }
            }
        });
    }
    for (auto& t : threads) t.join();
    EXPECT_EQ(wrong.load(), 0);
    const double observed = Observed("observed_keys_total");
    EXPECT_EQ(observed, kReaders * kRounds * 8);
    EXPECT_LE(Observed("dup_keys_total"), observed);
    const double dups = Observed("dup_keys_total");
    const double batch_dups = Observed("dup_batch_keys_total");
    auto got = dummy_->Get(keys, Bufs(8, 4 * kMiB), kValue);
    for (const auto& g : got) ASSERT_TRUE(g.has_value());
    EXPECT_EQ(Observed("observed_keys_total"), observed + 8);
    EXPECT_EQ(Observed("dup_keys_total"), dups);
    EXPECT_EQ(Observed("dup_batch_keys_total"), batch_dups);
}

TEST_F(DiskTierTest, EvictionTellsTheMasterFirst) {
    // Room for about 60 values: 200 evict most of them.
    dummy_.reset();
    client_.Stop();
    options_.local_engine.capacity_bytes = 4 * kMiB;
    ASSERT_TRUE(client_.Start(options_));
    ASSERT_TRUE(
        master_.WaitFor([&] { return client_.session()->GetState().healthy; }));
    dummy_ =
        std::make_unique<Dummy>(client_.rpc_port(), client_.ipc_socket_name());
    buf_ = dummy_->Share(8 * kMiB);
    std::vector<std::string> all;
    for (int round = 0; round < 25; ++round) {
        auto keys = Keys(8, "e" + std::to_string(round) + "_");
        for (int i = 0; i < 8; ++i) Fill(buf_ + i * kValue, kValue, round + i);
        for (const auto& r : dummy_->Put(keys, Bufs(8), kValue)) {
            ASSERT_TRUE(r.has_value());
        }
        all.insert(all.end(), keys.begin(), keys.end());
    }
    ASSERT_TRUE(master_.WaitFor([&] { return master_.disk_evictions() > 0; }));
    ASSERT_TRUE(master_.WaitFor([&] {
        const auto s = client_.disk()->GetStats();
        return s.offloaded + s.offload_failures == all.size();
    }));
    // Whatever the master lists on this disk is on it, once the keys
    // evicted while being registered reached the master too.
    EXPECT_TRUE(master_.WaitFor([&] {
        for (const auto& k : all) {
            if (!master_.DiskReplicaOf(k)) continue;
            std::vector<char> out(client_.local_engine()->ReadCapacity(kValue));
            auto got = async_simple::coro::syncAwait(
                le::Get(*client_.local_engine(),
                        {{.key = DiskTier::StorageKey("default", k),
                          .dest = le::Slice{out.data(), out.size()}}}));
            if (got.at(0) != ErrorCode::OK) return false;
        }
        return true;
    }));
    EXPECT_GT(client_.disk()->GetStats().evicted_keys, 0u);
    EXPECT_EQ(client_.disk()->GetStats().refused_notices, 0u);
    // How long they went unread (1.x #30): seconds, written and never read.
    // Read once the last notices are through: a notice's keys count in
    // evicted_keys as the master takes them, in the idle histogram and
    // never_read just after (those evicted while registering: in the
    // histogram at once, in evicted_keys once told late), so they agree
    // only between notices.
    DiskTier::Stats d;
    std::string text;
    ASSERT_TRUE(master_.WaitFor([&] {
        d = client_.disk()->GetStats();
        text = client_.RenderMetrics();
        const double n = static_cast<double>(d.evicted_keys);
        return client_.disk()->GetStats().evicted_keys == d.evicted_keys &&
               Value(text, "mooncake_ssd_evicted_key_idle_seconds_count") ==
                   n &&
               Value(text, "mooncake_ssd_evicted_keys_never_read_total") == n;
    }));
    const double idle =
        Value(text, "mooncake_ssd_evicted_key_idle_seconds_count");
    EXPECT_EQ(idle, static_cast<double>(d.evicted_keys));
    EXPECT_EQ(Value(text, "mooncake_ssd_evicted_key_idle_seconds_bucket",
                    {"le=\"60.000000\""}),
              idle);
    EXPECT_EQ(Value(text, "mooncake_ssd_evicted_keys_never_read_total"), idle);
    EXPECT_EQ(Value(text, "mooncake_ssd_evicted_keys_no_access_record_total"),
              0);
    EXPECT_GE(Value(text, "mooncake_ssd_evicted_key_idle_max_seconds"), 0);
    EXPECT_LE(Value(text, "mooncake_ssd_evicted_key_idle_max_seconds"), 60);
    EXPECT_LE(Value(text, "mooncake_ssd_evicted_key_idle_min_seconds"),
              Value(text, "mooncake_ssd_evicted_key_idle_max_seconds"));
}

// An LRU disk's notices go in buckets as BatchEvictDiskReplicaIfIdle when
// the master has it; a bucket the master keeps stays on the disk, listed and
// readable, and the rest is evicted as before.
TEST_F(DiskTierTest, EvictionInBucketsLetsTheMasterKeepOne) {
    dummy_.reset();
    client_.Stop();
    options_.local_engine.capacity_bytes = 4 * kMiB;
    options_.local_engine.eviction_order = le::EvictionOrder::kLru;
    // Kept whatever the idle time asked (this one knows of a memory hit).
    master_.keep_once = {"i0_0"};
    ASSERT_TRUE(client_.Start(options_));
    ASSERT_TRUE(
        master_.WaitFor([&] { return client_.session()->GetState().healthy; }));
    dummy_ =
        std::make_unique<Dummy>(client_.rpc_port(), client_.ipc_socket_name());
    buf_ = dummy_->Share(8 * kMiB);
    // The first bucket on the disk and registered before any eviction.
    std::vector<std::string> all = PutAndOffload(8, "i0_");
    for (int round = 1; round < 25; ++round) {
        auto keys = Keys(8, "i" + std::to_string(round) + "_");
        for (int i = 0; i < 8; ++i) Fill(buf_ + i * kValue, kValue, round + i);
        for (const auto& r : dummy_->Put(keys, Bufs(8), kValue)) {
            ASSERT_TRUE(r.has_value());
        }
        all.insert(all.end(), keys.begin(), keys.end());
    }
    ASSERT_TRUE(master_.WaitFor([&] {
        const auto s = client_.disk()->GetStats();
        return master_.disk_evictions() > 0 &&
               s.offloaded + s.offload_failures == all.size();
    }));
    ASSERT_TRUE(
        master_.WaitFor([&] { return master_.if_idle_kept_groups() == 1; }));
    ASSERT_TRUE(master_.WaitFor([&] {
        return client_.local_engine()->GetStats().evict_kept_buckets == 1;
    }));
    const auto d = client_.disk()->GetStats();
    EXPECT_EQ(d.evict_if_idle, 1);
    EXPECT_GT(d.if_idle_notices, 0u);
    EXPECT_EQ(d.if_idle_kept_groups, 1u);
    EXPECT_GE(d.if_idle_kept_keys, 1u);
    EXPECT_LE(d.if_idle_kept_keys, 8u);
    EXPECT_EQ(d.refused_notices, 0u);
    EXPECT_GT(master_.if_idle_calls(), 0u);
    // Whatever the master lists on this disk is on it.
    EXPECT_TRUE(master_.WaitFor([&] {
        for (const auto& k : all) {
            if (!master_.DiskReplicaOf(k)) continue;
            std::vector<char> out(client_.local_engine()->ReadCapacity(kValue));
            auto got = async_simple::coro::syncAwait(
                le::Get(*client_.local_engine(),
                        {{.key = DiskTier::StorageKey("default", k),
                          .dest = le::Slice{out.data(), out.size()}}}));
            if (got.at(0) != ErrorCode::OK) return false;
        }
        return true;
    }));
    const std::string text = client_.RenderMetrics();
    EXPECT_EQ(Value(text, "mooncake_ssd_evict_if_idle"), 1);
    EXPECT_EQ(Value(text, "mooncake_ssd_if_idle_kept_groups_total"), 1);
    EXPECT_EQ(Value(text, "mooncake_local_engine_evict_kept_buckets_total"), 1);
    EXPECT_GT(Value(text, "mooncake_local_engine_evict_kept_bytes_total"), 0);
    EXPECT_GE(Value(text, "mooncake_local_engine_evict_front_age_seconds"), 0);
    const auto reuse = client_.local_engine()->GetStats();
    EXPECT_EQ(Value(text, "mooncake_local_engine_evict_kept_reads_total"),
              reuse.evict_kept_reads);
    EXPECT_EQ(Value(text, "mooncake_local_engine_evict_kept_first_reads_total"),
              reuse.evict_kept_first_reads);
}

// A master without BatchEvictDiskReplicaIfIdle (before 2026-11): the probe
// tells, and notices go as BatchEvictDiskReplica, evicting as before.
TEST_F(DiskTierTest, AnOlderMasterGetsTheOldNotices) {
    dummy_.reset();
    client_.Stop();
    const auto port = static_cast<unsigned short>(
        std::stoi(master_.address().substr(master_.address().rfind(':') + 1)));
    master_.Stop();
    master_.evict_if_idle = false;
    ASSERT_TRUE(master_.Start(port));
    options_.local_engine.capacity_bytes = 4 * kMiB;
    options_.local_engine.eviction_order = le::EvictionOrder::kLru;
    ASSERT_TRUE(client_.Start(options_));
    ASSERT_TRUE(
        master_.WaitFor([&] { return client_.session()->GetState().healthy; }));
    dummy_ =
        std::make_unique<Dummy>(client_.rpc_port(), client_.ipc_socket_name());
    buf_ = dummy_->Share(8 * kMiB);
    // Ensure the first bucket is written and registered before eviction runs,
    // so NoticeGroups reaches the HasEvictIfIdle probe even on fast NVMe disks.
    std::vector<std::string> all = PutAndOffload(8, "o0_");
    for (int round = 1; round < 25; ++round) {
        auto keys = Keys(8, "o" + std::to_string(round) + "_");
        for (int i = 0; i < 8; ++i) Fill(buf_ + i * kValue, kValue, round + i);
        for (const auto& r : dummy_->Put(keys, Bufs(8), kValue)) {
            ASSERT_TRUE(r.has_value());
        }
        all.insert(all.end(), keys.begin(), keys.end());
    }
    ASSERT_TRUE(master_.WaitFor([&] {
        const auto s = client_.disk()->GetStats();
        return master_.disk_evictions() > 0 &&
               s.offloaded + s.offload_failures == all.size();
    }));
    const auto d = client_.disk()->GetStats();
    EXPECT_EQ(d.evict_if_idle, 0);
    EXPECT_EQ(d.if_idle_notices, 0u);
    EXPECT_GT(d.evicted_keys, 0u);
    EXPECT_EQ(d.refused_notices, 0u);
    EXPECT_EQ(master_.if_idle_calls(), 0u);
    EXPECT_GT(master_.Count("BatchEvictDiskReplica"), 0u);
    EXPECT_EQ(client_.local_engine()->GetStats().evict_kept_buckets, 0u);
    EXPECT_EQ(Value(client_.RenderMetrics(), "mooncake_ssd_evict_if_idle"), 0);
}

TEST_F(DiskTierTest, ARefusedNoticeKeepsTheKeys) {
    dummy_.reset();
    client_.Stop();
    options_.local_engine.capacity_bytes = 2 * kMiB;
    ASSERT_TRUE(client_.Start(options_));
    ASSERT_TRUE(
        master_.WaitFor([&] { return client_.session()->GetState().healthy; }));
    dummy_ =
        std::make_unique<Dummy>(client_.rpc_port(), client_.ipc_socket_name());
    buf_ = dummy_->Share(8 * kMiB);
    // Registered first (24 of 64 KiB: under the high watermark) ...
    std::vector<std::string> all = PutAndOffload(24, "old");
    master_.evict_error = ErrorCode::RPC_TIMEOUT;
    // ... then more, which need those evicted.
    for (int round = 0; round < 3; ++round) {
        auto keys = Keys(8, "r" + std::to_string(round) + "_");
        for (const auto& r : dummy_->Put(keys, Bufs(8), kValue)) {
            ASSERT_TRUE(r.has_value());
        }
        all.insert(all.end(), keys.begin(), keys.end());
    }
    ASSERT_TRUE(master_.WaitFor(
        [&] { return client_.disk()->GetStats().refused_notices > 0; }));
    // Nothing the master lists is gone from the disk.
    auto listed_on_disk = [&] {
        for (const auto& k : all) {
            if (!master_.DiskReplicaOf(k)) continue;
            std::vector<char> out(client_.local_engine()->ReadCapacity(kValue));
            auto got = async_simple::coro::syncAwait(
                le::Get(*client_.local_engine(),
                        {{.key = DiskTier::StorageKey("default", k),
                          .dest = le::Slice{out.data(), out.size()}}}));
            if (got.at(0) != ErrorCode::OK) return false;
        }
        return true;
    };
    EXPECT_TRUE(listed_on_disk());
    // The puts that needed the room failed, answered as such (data_size
    // < 0); the master answering again, the rest stays consistent.
    master_.evict_error = ErrorCode::OK;
    ASSERT_TRUE(master_.WaitFor([&] {
        const auto s = client_.disk()->GetStats();
        return s.offloaded + s.offload_failures == all.size() &&
               listed_on_disk();
    }));
    EXPECT_GT(client_.disk()->GetStats().offload_failures, 0u);
    EXPECT_EQ(master_.nacks(), client_.disk()->GetStats().offload_failures);
}

TEST_F(DiskTierTest, AMasterThatLostTheDiskGetsItBackWithARescan) {
    const auto keys = PutAndOffload(8, "lost");
    ASSERT_TRUE(RescanDone(1));
    master_.ForgetDisks();  // a master restart
    ASSERT_TRUE(master_.WaitFor([&] {
        return master_.HasDisk(client_.client_id()) &&
               master_.DiskReplicaCount() == keys.size();
    }));
    ASSERT_TRUE(RescanDone(2));
    EXPECT_EQ(client_.disk()->GetStats().rescanned_keys, keys.size());
    // Readable from the disk again.
    auto got = dummy_->Get(keys, Bufs(8, 4 * kMiB), kValue);
    for (int i = 0; i < 8; ++i) {
        ASSERT_TRUE(got[i].has_value());
        EXPECT_TRUE(Same(buf_ + 4 * kMiB + i * kValue, kValue, 40 + i));
    }
}

// Erasure coding on (erasure-coding.md 4.2, R13): what NotifyOffloadSuccess
// registers says where each value is, offloaded or rescanned. Off (the
// other DiskTierTests' master has no EcHeartbeat): 0 and 0, as before.
class EcLocationTest : public DiskTierTest {
   protected:
    void SetUp() override {
        master_.ec_rpcs = true;
        DiskTierTest::SetUp();
    }
    void Configure(RealClient::Options& o) override {
        DiskTierTest::Configure(o);
        o.ec.min_interval = 50ms;
        o.ec.idle_interval = 200ms;
        o.ec.probe_interval = 300ms;
        o.ec.retry = 50ms;
    }
    void ExpectLocations(const std::vector<std::string>& keys) {
        auto all =
            async_simple::coro::syncAwait(le::ScanAll(*client_.local_engine()));
        ASSERT_TRUE(all);
        for (const auto& k : keys) {
            auto meta = master_.DiskMetaOf(k);
            ASSERT_TRUE(meta) << k;
            auto o = std::find_if(
                all->begin(), all->end(), [&](const le::ObjectInfo& info) {
                    return info.key == DiskTier::StorageKey("default", k);
                });
            ASSERT_NE(o, all->end()) << k;
            EXPECT_NE(o->bucket_id, 0u);
            EXPECT_EQ(meta->bucket_id, static_cast<int64_t>(o->bucket_id)) << k;
            EXPECT_EQ(meta->offset, static_cast<int64_t>(o->offset)) << k;
        }
    }
};

TEST_F(EcLocationTest, OffloadsAndRescansSayWhereValuesAre) {
    ASSERT_TRUE(master_.WaitFor([&] { return client_.ec()->active(); }));
    ASSERT_TRUE(RescanDone(1));
    const auto keys = PutAndOffload(8, "loc");
    ExpectLocations(keys);
    // A master that lost the disk: the rescan registers them again, with
    // where they are.
    master_.ForgetDisks();
    ASSERT_TRUE(master_.WaitFor([&] {
        return master_.HasDisk(client_.client_id()) &&
               master_.DiskReplicaCount() == keys.size();
    }));
    ASSERT_TRUE(RescanDone(2));
    ExpectLocations(keys);
}

TEST_F(DiskTierTest, WithoutEcNoLocationIsSent) {
    ASSERT_TRUE(RescanDone(1));
    const auto keys = PutAndOffload(8, "noloc");
    for (const auto& k : keys) {
        auto meta = master_.DiskMetaOf(k);
        ASSERT_TRUE(meta) << k;
        EXPECT_EQ(meta->bucket_id, 0);
        EXPECT_EQ(meta->offset, 0);
    }
    // The master has no EcHeartbeat: EC off, its state the only metric.
    ASSERT_TRUE(client_.ec());
    EXPECT_TRUE(
        master_.WaitFor([&] { return client_.ec()->GetStats().state == 0; }));
    EXPECT_FALSE(client_.ec()->GetStats().ever_active);
    const std::string text = client_.RenderMetrics();
    EXPECT_EQ(Value(text, "mooncake_ec_active"), 0);
    EXPECT_EQ(text.find("mooncake_ec_outbox"), std::string::npos);
}

// A rescan registers rescan_batch_keys keys per call whatever batches the
// engine hands them out in (1024 keys each), as 1.x does.
class DiskTierRescanBatchTest : public DiskTierTest {
   protected:
    void Configure(RealClient::Options& o) override {
        DiskTierTest::Configure(o);
        o.local_engine.bucket_max_keys = 256;
        o.disk.rescan_batch_keys = 2000;
    }
};

TEST_F(DiskTierRescanBatchTest, RegistersRescanBatchKeysPerCall) {
    ASSERT_TRUE(RescanDone(1));
    // Values the master has not heard of, put straight into the engine.
    constexpr int kKeys = 3000;
    std::vector<char> value(64, 'v');
    std::vector<le::PutItem> items;
    for (int i = 0; i < kKeys; ++i) {
        items.push_back(
            {.key = DiskTier::StorageKey("default", "rb_" + std::to_string(i)),
             .value = {le::Slice{value.data(), value.size()}}});
    }
    for (ErrorCode e : async_simple::coro::syncAwait(
             le::Put(*client_.local_engine(), std::move(items)))) {
        ASSERT_EQ(e, ErrorCode::OK);
    }
    const size_t before = master_.Count("NotifyOffloadSuccess");
    master_.ForgetDisks();  // a master restart: a rescan of them all
    ASSERT_TRUE(master_.WaitFor(
        [&] { return master_.DiskReplicaCount() == size_t{kKeys}; }));
    ASSERT_TRUE(RescanDone(2));
    // 2000 and 1000, not one call per engine batch (1024, 1024, 952).
    EXPECT_EQ(master_.Count("NotifyOffloadSuccess") - before, 2u);
    EXPECT_EQ(client_.disk()->GetStats().rescanned_keys, size_t{kKeys});
}

TEST_F(DiskTierTest, ARestartTheMasterSurvivedSkipsTheRescan) {
    const auto keys = PutAndOffload(8, "keep");
    ASSERT_TRUE(RescanDone(1));
    const size_t mounts = master_.Count("MountLocalDiskSegment");
    Restart();
    ASSERT_TRUE(
        master_.WaitFor([&] { return client_.disk()->GetStats().registered; }));
    EXPECT_EQ(client_.disk()->GetStats().rescans, 0u);
    EXPECT_EQ(master_.Count("MountLocalDiskSegment"), mounts);
    EXPECT_EQ(master_.DiskReplicaCount(), keys.size());
}

TEST_F(DiskTierTest, ARestartTheMasterForgotRescans) {
    const auto keys = PutAndOffload(8, "forgot");
    ASSERT_TRUE(RescanDone(1));
    dummy_.reset();
    client_.Stop();
    master_.ForgetDisks();
    ASSERT_TRUE(client_.Start(options_));
    ASSERT_TRUE(RescanDone(1));
    EXPECT_EQ(master_.DiskReplicaCount(), keys.size());
}

// Its master found through etcd, as Simple HA's: a failover. The disk
// tier's calls held by the old leader, gone silent (a crashed master
// tearing down, a host cut off), fail as soon as master-router tells of the
// new one, not at their timeout (10 s), and the disk is at the new leader
// within a heartbeat or two (real-client.md 9 item 13).
class DiskTierFailoverTest : public DiskTierTest {
   protected:
    void Configure(RealClient::Options& o) override {
        DiskTierTest::Configure(o);
        ASSERT_TRUE(etcd_.started());
        etcd_.Put("mooncake-store/c1/master_view", master_.address());
        o.master_server_address = etcd_.address();
        o.cluster_id = "c1";
    }
    testing::FakeEtcd etcd_;
};

TEST_F(DiskTierFailoverTest, ItsCallsToALeaderLeftFailAtOnce) {
    ASSERT_TRUE(RescanDone(1));
    FakeMaster second;
    ASSERT_TRUE(second.Start());
    const uint64_t failures = client_.disk()->GetStats().heartbeat_failures;
    master_.frozen = true;
    // A heartbeat (the disk's every 50 ms, the session's) held by it, the
    // rest behind it.
    ASSERT_TRUE(master_.WaitFor([&] { return master_.held.load() > 0; }, 3s));
    std::this_thread::sleep_for(200ms);
    const auto start = std::chrono::steady_clock::now();
    etcd_.Delete("mooncake-store/c1/master_view");
    etcd_.Put("mooncake-store/c1/master_view", second.address());
    ASSERT_TRUE(second.WaitFor(
        [&] { return second.Count("MountLocalDiskSegment") > 0; }, 5s));
    EXPECT_LT(std::chrono::steady_clock::now() - start, 1s);
    EXPECT_GT(client_.disk()->GetStats().heartbeat_failures, failures);
    master_.frozen = false;
}

TEST_F(DiskTierTest, RemoveAllClearsTheDisk) {
    PutAndOffload(4, "clear");
    ASSERT_GE(client_.local_engine()->GetStats().object_count, 4u);
    master_.RequestRemoveAll(client_.client_id());
    ASSERT_TRUE(master_.WaitFor(
        [&] { return client_.disk()->GetStats().remove_alls == 1; }));
    ASSERT_TRUE(master_.WaitFor(
        [&] { return client_.local_engine()->GetStats().object_count == 0; }));
}

TEST_F(DiskTierTest, PromotionReadsIntoThisHostsSegment) {
    const auto keys = PutAndOffload(1, "promote");
    master_.DropMemoryReplica(keys[0]);
    master_.QueuePromotion(client_.client_id(), keys[0], kValue);
    ASSERT_TRUE(master_.WaitFor(
        [&] { return master_.Count("NotifyPromotionSuccess") == 1; }));
    EXPECT_EQ(master_.last_preferred,
              std::vector<std::string>{"10.0.0.1:12345"});
    const auto replica = master_.ReplicaOf(keys[0]);
    ASSERT_TRUE(replica && replica->memory());
    const auto local = client_.memory()->local();
    ASSERT_TRUE(local);
    const auto& d = replica->memory()->buffer_descriptor;
    EXPECT_EQ(d.transport_endpoint_, local->te_endpoint);
    EXPECT_TRUE(Same(local->At(d.buffer_address_, kValue), kValue, 40));
    EXPECT_EQ(client_.disk()->GetStats().promotions, 1u);
    EXPECT_GE(client_.local_engine()->GetStats().priorities[2].started_ops, 1u);
}

TEST_F(DiskTierTest, PromotionToAnotherHostGoesThroughTe) {
    const auto keys = PutAndOffload(1, "far");
    std::vector<char> memory(4 * kMiB);
    const auto peer = PeerSegment(memory);
    master_.DropMemoryReplica(keys[0]);
    master_.allocate_on = peer.id;
    master_.QueuePromotion(client_.client_id(), keys[0], kValue);
    ASSERT_TRUE(master_.WaitFor(
        [&] { return master_.Count("NotifyPromotionSuccess") == 1; }));
    const auto replica = master_.ReplicaOf(keys[0]);
    ASSERT_TRUE(replica && replica->memory());
    EXPECT_TRUE(Same(reinterpret_cast<char*>(
                         replica->memory()->buffer_descriptor.buffer_address_),
                     kValue, 40));
    peer_->unregisterLocalMemory(memory.data());
}

TEST_F(DiskTierTest, AFailedPromotionReleasesTheMastersSlot) {
    master_.QueuePromotion(client_.client_id(), "not_on_disk", kValue);
    ASSERT_TRUE(master_.WaitFor(
        [&] { return master_.Count("NotifyPromotionFailure") == 1; }));
    EXPECT_EQ(client_.disk()->GetStats().promotion_failures, 1u);
}

// ------------------------------------------------- other hosts' disks

// Values on another host's disk (real-client.md 3.3): an owner, a second
// real client with its own TE (peer_), its memory engine and its disk; the
// client under test (te_) reads from it.
class RemoteDiskTest : public DiskTierTest {
   protected:
    void SetUp() override {
        DiskTierTest::SetUp();
        if (HasFatalFailure()) return;
        RealClient::Options o = options_;
        o.local_hostname = "127.0.0.1:12346";  // its disk: 127.0.0.1:<port>
        o.transfer_engine = peer_;
        o.in_process_memory->transfer_engine = peer_;
        o.ipc_socket_name += "_owner";
        o.local_engine.path = dir_ + "/owner_disk";
        o.staging_bytes = owner_staging_bytes_;
        owner_options_ = o;
        ASSERT_TRUE(owner_.Start(o));
        ASSERT_TRUE(master_.WaitFor([&] {
            return owner_.session()->GetState().healthy &&
                   master_.SegmentOf(owner_.client_id()) &&
                   owner_.disk()->GetStats().registered;
        }));
        // Its clock known, as after a first read: pushed to from the first
        // read of the tests (push-deadline.md; ClockOwnerTest below).
        if (know_owners_clock_) {
            ASSERT_TRUE(client_.data()->WaitForPeerClock(OwnerEndpoint(), 5s));
        }
    }
    void TearDown() override {
        owner_.Stop();
        DiskTierTest::TearDown();
    }
    // Puts `n` values into the owner's memory; they go to its disk, and
    // leave memory.
    std::vector<std::string> OnOwnersDisk(int n, const std::string& p) {
        master_.allocate_on = master_.SegmentOf(owner_.client_id());
        const auto keys = Keys(n, p);
        for (int i = 0; i < n; ++i) Fill(buf_ + i * kValue, kValue, 70 + i);
        for (const auto& r : dummy_->Put(keys, Bufs(n), kValue)) {
            EXPECT_TRUE(r.has_value());
        }
        master_.allocate_on.reset();
        EXPECT_TRUE(master_.WaitFor([&] {
            for (const auto& k : keys) {
                auto d = master_.DiskReplicaOf(k);
                if (!d || d->local_disk()->client_id != owner_.client_id()) {
                    return false;
                }
            }
            return true;
        }));
        for (const auto& k : keys) master_.DropMemoryReplica(k);
        return keys;
    }
    void ExpectRead(const std::vector<std::string>& keys) {
        const int n = static_cast<int>(keys.size());
        std::memset(buf_ + 4 * kMiB, 0, n * kValue);
        auto got = dummy_->Get(keys, Bufs(n, 4 * kMiB), kValue);
        for (int i = 0; i < n; ++i) {
            ASSERT_TRUE(got[i].has_value()) << toString(got[i].error());
            EXPECT_EQ(*got[i], static_cast<int64_t>(kValue));
            EXPECT_TRUE(Same(buf_ + 4 * kMiB + i * kValue, kValue, 70 + i))
                << i;
        }
    }
    size_t OwnerStagingFree() {
        return owner_.remote_read() ? owner_.staging_free_bytes() : 0;
    }
    std::string OwnerEndpoint() {
        return "127.0.0.1:" + std::to_string(owner_.rpc_port());
    }
    // The owner's real client restarted where it was, its disk kept: the
    // reader's connections to it closed by it.
    void RestartOwner(const std::vector<std::string>& keys) {
        const int port = owner_.rpc_port();
        owner_.Stop();
        RealClient::Options o = owner_options_;
        o.rpc_port = port;
        ASSERT_TRUE(owner_.Start(o));
        ASSERT_EQ(owner_.rpc_port(), port);
        ASSERT_TRUE(master_.WaitFor([&] {
            if (!owner_.session()->GetState().healthy ||
                !owner_.disk()->GetStats().registered) {
                return false;
            }
            for (const auto& k : keys) {
                auto d = master_.DiskReplicaOf(k);
                if (!d || d->local_disk()->client_id != owner_.client_id()) {
                    return false;
                }
            }
            return true;
        }));
    }

    RealClient::Options owner_options_;
    RealClient owner_;
    size_t owner_staging_bytes_ = 8 * kMiB;
    bool know_owners_clock_ = true;
};

// An owner whose real client takes connections and answers nothing, as one
// cut off or powered off looks (real-client.md 9.8): its listening socket
// is never accepted from. Reads of its disk fail within seconds, and the
// next ones at once.
class SilentOwnerTest : public DiskTierTest,
                        public ::testing::WithParamInterface<bool> {
   protected:
    void Configure(RealClient::Options& o) override {
        DiskTierTest::Configure(o);
        o.remote_push = GetParam();
        o.peer_down_for = 10s;  // down throughout
        o.peer_probe_every = 10s;  // no probe in the test
    }
    void SetUp() override {
        silent_ = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        socklen_t len = sizeof(addr);
        ASSERT_EQ(bind(silent_, reinterpret_cast<sockaddr*>(&addr), len), 0);
        ASSERT_EQ(listen(silent_, 64), 0);
        ASSERT_EQ(
            getsockname(silent_, reinterpret_cast<sockaddr*>(&addr), &len), 0);
        endpoint_ = "127.0.0.1:" + std::to_string(ntohs(addr.sin_port));
        DiskTierTest::SetUp();
    }
    void TearDown() override {
        DiskTierTest::TearDown();
        if (silent_ >= 0) close(silent_);
    }
    // `key` as on the silent owner's disk.
    void OnSilentDisk(const std::string& key) {
        master_.AddObject(
            key, lm::ReplicaDescriptor{.id = 1,
                                       .descriptor_variant =
                                           lm::LocalDiskDescriptor{
                                               .client_id = {7, 7},
                                               .object_size = kValue,
                                               .transport_endpoint = endpoint_},
                                       .status = lm::ReplicaStatus::COMPLETE});
    }
    // How long a get of `key` took; it fails.
    std::chrono::milliseconds FailedGet(const std::string& key) {
        const auto start = std::chrono::steady_clock::now();
        auto got = dummy_->Get({key}, Bufs(1, 4 * kMiB), kValue);
        const auto took = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start);
        EXPECT_FALSE(got[0].has_value());
        return took;
    }

    int silent_ = -1;
    std::string endpoint_;
};

TEST_P(SilentOwnerTest, FailsWithinSecondsThenAtOnce) {
    ASSERT_TRUE(RescanDone(1));
    OnSilentDisk("s1");
    OnSilentDisk("s2");
    // Push: the capabilities go unanswered (1 s); pull: the read is watched
    // and its probe goes unanswered (2 s + 1 s). Not the 60 s of a read.
    const auto first = FailedGet("s1");
    EXPECT_LT(first, std::chrono::milliseconds(GetParam() ? 2500 : 4500));
    EXPECT_GE(first, std::chrono::milliseconds(GetParam() ? 900 : 2900));
    // Known to be unreachable: at once, without a call.
    EXPECT_LT(FailedGet("s2"), std::chrono::milliseconds(300));
    EXPECT_EQ(client_.data()->GetStats().peer_probes, 0u);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.peers_found_unreachable, 1u);
    EXPECT_GE(d.peer_calls_refused, 1u);
    EXPECT_EQ(d.remote_fences, 0u);  // no push went out: nothing to fence
    // The rest of the data path is not held up.
    const auto keys = PutAndOffload(2, "beside");
    auto got = dummy_->Get(keys, Bufs(2, 4 * kMiB), kValue);
    for (const auto& r : got) EXPECT_TRUE(r.has_value());
}

// The owner stays silent: probed in the background, each probe going
// unanswered (1 s) renews its lease; no get waits for one, past
// peer_down_for too.
class SilentOwnerProbeTest : public SilentOwnerTest {
   protected:
    void Configure(RealClient::Options& o) override {
        SilentOwnerTest::Configure(o);
        o.peer_down_for = 300ms;
        o.peer_probe_every = 100ms;
    }
};

TEST_P(SilentOwnerProbeTest, ProbesUnansweredKeepItDown) {
    ASSERT_TRUE(RescanDone(1));
    OnSilentDisk("s1");
    client_.data()->MarkUnreachable(endpoint_);
    // Past peer_down_for, more than once: each get fails at once.
    for (int i = 0; i < 6; ++i) {
        EXPECT_LT(FailedGet("s1"), std::chrono::milliseconds(200)) << i;
        std::this_thread::sleep_for(250ms);
    }
    const auto d = client_.data()->GetStats();
    EXPECT_GE(d.peer_probes, 1u);
    EXPECT_EQ(d.peer_probes_answered, 0u);
    EXPECT_EQ(d.peers_found_unreachable, 1u);  // renewed, not tripped again
    EXPECT_EQ(d.peers_down, 1u);
    EXPECT_GE(d.peer_calls_refused, 6u);
    EXPECT_GE(d.peer_keys_refused, 6u);  // one key a get
    EXPECT_EQ(d.remote_fences, 0u);  // no read went out
}

INSTANTIATE_TEST_SUITE_P(PushAndPull, SilentOwnerProbeTest, ::testing::Bool(),
                         [](const auto& info) {
                             return info.param ? "Push" : "Pull";
                         });

// An owner that takes a push and then goes silent (its one server thread
// stuck: the push, the probe and the fences unanswered), as one cut off
// mid-read looks. The read ends lm::kPushReleaseAfter after it was sent,
// not the 60 s of a fence given up, nor however long the owner is gone.
class SilentPushOwnerTest : public DiskTierTest {
   protected:
    struct StuckOwner : mooncake::RealClient::PeerBackend {
        std::atomic<int> pushes{0};
        async_simple::coro::Lazy<lm::BatchGetIntoOffloadObjectV2Response> Push(
            std::vector<std::string>, std::vector<int64_t>, std::string,
            std::vector<std::vector<lm::OffloadDestinationSlice>>, lm::Uuid id,
            lm::OffloadDestinationVersion) override {
            ++pushes;
            std::this_thread::sleep_for(9s);  // the server thread with it
            co_return lm::BatchGetIntoOffloadObjectV2Response{
                .error_code = 0,
                .operation_id = id,
                .status = lm::RemoteRestoreStatus::FAILED};
        }
        lm::QueryRemoteRestoreResponse Fence(const lm::Uuid&) override {
            return {.status = lm::RemoteRestoreStatus::RUNNING};
        }
        async_simple::coro::Lazy<
            tl::expected<lm::BatchGetOffloadObjectResponse, ErrorCode>>
        Pull(std::vector<std::string>, std::vector<int64_t>) override {
            co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        bool Release(uint64_t) override { return false; }
    };
    void Configure(RealClient::Options& o) override {
        DiskTierTest::Configure(o);
        o.peer_down_for = 10s;
    }
    void SetUp() override {
        server_ = std::make_unique<coro_rpc::coro_rpc_server>(1, 0);
        stub_.SetPeerBackend(&owner_);
        server_->register_handler<
            &mooncake::RealClient::get_offload_capabilities,
            &mooncake::RealClient::batch_get_into_offload_object_v3,
            &mooncake::RealClient::batch_get_into_offload_object_v2,
            &mooncake::RealClient::fence_remote_restore,
            &mooncake::RealClient::batch_get_offload_object,
            &mooncake::RealClient::release_offload_buffer>(&stub_);
        ASSERT_FALSE(server_->async_start().hasResult());
        endpoint_ = "127.0.0.1:" + std::to_string(server_->port());
        DiskTierTest::SetUp();
    }
    void TearDown() override {
        DiskTierTest::TearDown();
        server_->stop();
    }
    mooncake::RealClient stub_;
    StuckOwner owner_;
    std::unique_ptr<coro_rpc::coro_rpc_server> server_;
    std::string endpoint_;
};

TEST_F(SilentPushOwnerTest, ItsBuffersAreFreeAfterTheDeadline) {
    ASSERT_TRUE(RescanDone(1));
    master_.AddObject(
        "p1", lm::ReplicaDescriptor{
                  .id = 1,
                  .descriptor_variant =
                      lm::LocalDiskDescriptor{.client_id = {7, 7},
                                              .object_size = kValue,
                                              .transport_endpoint = endpoint_},
                  .status = lm::ReplicaStatus::COMPLETE});
    const auto start = std::chrono::steady_clock::now();
    auto got = dummy_->Get({"p1"}, Bufs(1, 4 * kMiB), kValue);
    const auto took = std::chrono::steady_clock::now() - start;
    EXPECT_FALSE(got[0].has_value());
    EXPECT_EQ(owner_.pushes.load(), 1);  // pushed: the capabilities known
    EXPECT_GE(took, lm::kPushReleaseAfter);
    EXPECT_LT(took, lm::kPushReleaseAfter + 1500ms);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.remote_fences, 1u);
    EXPECT_EQ(d.peers_found_unreachable, 1u);
    EXPECT_EQ(d.remote_pulls, 0u);  // not pulled from an owner gone silent
}

// An owner whose real client does not serve other hosts' reads yet (its
// disk not open: tens of seconds for a big one) or any more (stopping)
// says so to the capabilities' call, an error: the reader neither keeps
// "no push" for it nor, as the call is its probe, takes it for up. Its
// reads fail at once meanwhile; once it serves, they are pushed
// (real-client.md 9 item 11).
class StartingOwnerTest : public DiskTierTest {
   protected:
    struct Owner : mooncake::RealClient::PeerBackend {
        std::atomic<int> pushes{0}, pulls{0};
        async_simple::coro::Lazy<lm::BatchGetIntoOffloadObjectV2Response> Push(
            std::vector<std::string>, std::vector<int64_t>, std::string,
            std::vector<std::vector<lm::OffloadDestinationSlice>>, lm::Uuid id,
            lm::OffloadDestinationVersion) override {
            ++pushes;
            co_return lm::BatchGetIntoOffloadObjectV2Response{
                .error_code = 0,
                .operation_id = id,
                .status = lm::RemoteRestoreStatus::SUCCEEDED};
        }
        lm::QueryRemoteRestoreResponse Fence(const lm::Uuid&) override {
            return {.status = lm::RemoteRestoreStatus::FAILED};
        }
        async_simple::coro::Lazy<
            tl::expected<lm::BatchGetOffloadObjectResponse, ErrorCode>>
        Pull(std::vector<std::string>, std::vector<int64_t>) override {
            ++pulls;
            co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        bool Release(uint64_t) override { return false; }
    };
    void SetUp() override {
        // No backend yet: as a real client starting.
        server_ = std::make_unique<coro_rpc::coro_rpc_server>(1, 0);
        server_->register_handler<
            &mooncake::RealClient::get_offload_capabilities,
            &mooncake::RealClient::batch_get_into_offload_object_v3,
            &mooncake::RealClient::batch_get_into_offload_object_v2,
            &mooncake::RealClient::fence_remote_restore,
            &mooncake::RealClient::batch_get_offload_object,
            &mooncake::RealClient::release_offload_buffer>(&stub_);
        ASSERT_FALSE(server_->async_start().hasResult());
        endpoint_ = "127.0.0.1:" + std::to_string(server_->port());
        DiskTierTest::SetUp();
    }
    void TearDown() override {
        DiskTierTest::TearDown();
        server_->stop();
    }
    tl::expected<int64_t, ErrorCode> Read() {
        return dummy_->Get({"s1"}, Bufs(1, 4 * kMiB), kValue)[0];
    }
    mooncake::RealClient stub_;
    Owner owner_;
    std::unique_ptr<coro_rpc::coro_rpc_server> server_;
    std::string endpoint_;
};

TEST_F(StartingOwnerTest, ReadsFailAtOnceUntilItServesThenArePushed) {
    ASSERT_TRUE(RescanDone(1));
    {
        coro_rpc::coro_rpc_client rpc;
        ASSERT_FALSE(
            async_simple::coro::syncAwait(rpc.connect(endpoint_, 3s)));
        auto caps = async_simple::coro::syncAwait(
            rpc.call<&mooncake::RealClient::get_offload_capabilities>());
        ASSERT_FALSE(caps.has_value());
        EXPECT_EQ(caps.error().code.val(),
                  mooncake::RealClient::kNotServingPeers);
    }
    master_.AddObject(
        "s1", lm::ReplicaDescriptor{
                  .id = 1,
                  .descriptor_variant =
                      lm::LocalDiskDescriptor{.client_id = {7, 7},
                                              .object_size = kValue,
                                              .transport_endpoint = endpoint_},
                  .status = lm::ReplicaStatus::COMPLETE});
    EXPECT_FALSE(Read().has_value());
    EXPECT_EQ(client_.data()->GetStats().peers_found_unreachable, 1u);
    // Past its lease (300 ms here) still down: each probe is told it does
    // not serve. Its reads fail at once.
    std::this_thread::sleep_for(500ms);
    EXPECT_EQ(client_.data()->GetStats().peers_back, 0u);
    const uint64_t refused = client_.data()->GetStats().peer_keys_refused;
    EXPECT_FALSE(Read().has_value());
    EXPECT_EQ(client_.data()->GetStats().peer_keys_refused, refused + 1);
    // It serves: the next probe finds it, and its reads are pushed.
    stub_.SetPeerBackend(&owner_);
    ASSERT_TRUE(master_.WaitFor(
        [&] { return client_.data()->GetStats().peers_back == 1; }, 3s));
    EXPECT_TRUE(Read().has_value());
    EXPECT_EQ(owner_.pushes.load(), 1);
    EXPECT_EQ(owner_.pulls.load(), 0);
    stub_.SetPeerBackend(nullptr);
}

// An owner whose real client takes deadlines on its clock (v4,
// push-deadline.md), a stand-in whose wall clock is skewed at will: pulled
// from until the reader knows its clock (3 samples at once), then pushed to
// with a deadline on it; pulled from again while its clock moves, or it
// refuses as its clock stepped, until 4 samples agree. An owner without it
// is pushed to with v3, as before, its clock never asked.
class ClockOwnerTest : public DiskTierTest {
   protected:
    struct Owner : mooncake::RealClient::PeerBackend {
        std::atomic<bool> takes{true}, refusing{false};
        std::atomic<int64_t> skew_us{0};
        std::atomic<int> v3{0}, v4{0}, pulls{0}, clocks{0};
        std::atomic<int64_t> deadline{0}, wall_then{0};
        int64_t Wall() const {
            return std::chrono::duration_cast<std::chrono::microseconds>(
                       std::chrono::system_clock::now().time_since_epoch())
                       .count() +
                   skew_us.load();
        }
        async_simple::coro::Lazy<lm::BatchGetIntoOffloadObjectV2Response> Push(
            std::vector<std::string>, std::vector<int64_t>, std::string,
            std::vector<std::vector<lm::OffloadDestinationSlice>>, lm::Uuid id,
            lm::OffloadDestinationVersion) override {
            ++v3;
            co_return lm::BatchGetIntoOffloadObjectV2Response{
                .error_code = 0,
                .operation_id = id,
                .status = lm::RemoteRestoreStatus::SUCCEEDED};
        }
        bool TakesOwnerDeadlines() const override { return takes; }
        async_simple::coro::Lazy<lm::BatchGetIntoOffloadObjectV4Response>
        PushByOwnerDeadline(lm::BatchGetIntoOffloadObjectV4Request r) override {
            ++v4;
            deadline = r.deadline_owner_us;
            wall_then = Wall();
            const bool refuse = refusing.load();
            co_return lm::BatchGetIntoOffloadObjectV4Response{
                .error_code = static_cast<int32_t>(
                    refuse ? ErrorCode::CLOCK_STEPPED : ErrorCode::OK),
                .operation_id = r.operation_id,
                .status = refuse ? lm::RemoteRestoreStatus::FAILED
                                 : lm::RemoteRestoreStatus::SUCCEEDED};
        }
        tl::expected<lm::PeerClockResponse, ErrorCode> PeerClock() override {
            ++clocks;
            return lm::PeerClockResponse{.wall_us = Wall(),
                                         .refusing = refusing.load()};
        }
        lm::QueryRemoteRestoreResponse Fence(const lm::Uuid&) override {
            return {.status = lm::RemoteRestoreStatus::FAILED};
        }
        async_simple::coro::Lazy<
            tl::expected<lm::BatchGetOffloadObjectResponse, ErrorCode>>
        Pull(std::vector<std::string>, std::vector<int64_t>) override {
            ++pulls;
            co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        bool Release(uint64_t) override { return false; }
    };
    void SetUp() override {
        server_ = std::make_unique<coro_rpc::coro_rpc_server>(1, 0);
        stub_.SetPeerBackend(&owner_);
        server_->register_handler<
            &mooncake::RealClient::get_offload_capabilities,
            &mooncake::RealClient::batch_get_into_offload_object_v4,
            &mooncake::RealClient::peer_clock,
            &mooncake::RealClient::batch_get_into_offload_object_v3,
            &mooncake::RealClient::batch_get_into_offload_object_v2,
            &mooncake::RealClient::fence_remote_restore,
            &mooncake::RealClient::batch_get_offload_object,
            &mooncake::RealClient::release_offload_buffer>(&stub_);
        ASSERT_FALSE(server_->async_start().hasResult());
        endpoint_ = "127.0.0.1:" + std::to_string(server_->port());
        DiskTierTest::SetUp();
        if (HasFatalFailure()) return;
        ASSERT_TRUE(RescanDone(1));
        master_.AddObject("c1", lm::ReplicaDescriptor{
                                    .id = 1,
                                    .descriptor_variant =
                                        lm::LocalDiskDescriptor{
                                            .client_id = {7, 7},
                                            .object_size = kValue,
                                            .transport_endpoint = endpoint_},
                                    .status = lm::ReplicaStatus::COMPLETE});
    }
    void TearDown() override {
        DiskTierTest::TearDown();
        server_->stop();
    }
    // Pushed reads succeed (nothing written); pulled ones fail.
    bool Read() {
        return dummy_->Get({"c1"}, Bufs(1, 4 * kMiB), kValue)[0].has_value();
    }
    PeerClocks::State State() {
        return client_.data()->PeerClockState(endpoint_);
    }
    bool WaitForState(PeerClocks::State state,
                      std::chrono::milliseconds within) {
        return master_.WaitFor([&] { return State() == state; }, within);
    }
    // The deadline of the last v4 push, from when the owner took it, on its
    // clock: under lm::kPushWriteDeadline − lm::kPushClockTolerance, less
    // the drift allowed since the sample it rests on (one at most
    // lm::kPushClockSampleEvery old, and a little), and never under
    // lm::kPushMinWriteBudget.
    void ExpectDeadline() {
        const int64_t left = owner_.deadline.load() - owner_.wall_then.load();
        const int64_t most =
            (lm::kPushWriteDeadline.count() - lm::kPushClockTolerance.count()) *
            1000;
        const int64_t drift = (lm::kPushClockSampleEvery.count() + 1000) *
                              lm::kPushClockMaxSlewPpm / 1000;
        EXPECT_LE(left, most);
        EXPECT_GE(left, most - drift - 50 * 1000);
        EXPECT_GE(left, lm::kPushMinWriteBudget.count() * 1000 - 50 * 1000);
    }
    mooncake::RealClient stub_;
    Owner owner_;
    std::unique_ptr<coro_rpc::coro_rpc_server> server_;
    std::string endpoint_;
};

TEST_F(ClockOwnerTest, PulledFromUntilItsClockIsKnownThenPushedWithADeadline) {
    owner_.skew_us = 5'000'000;  // 5 s ahead, for good: no matter
    EXPECT_FALSE(Read());        // pulled: its clock not known yet
    EXPECT_EQ(owner_.pulls.load(), 1);
    EXPECT_EQ(owner_.v4.load(), 0);
    ASSERT_TRUE(WaitForState(PeerClocks::State::kStable, 3s));
    EXPECT_GE(owner_.clocks.load(), 3);
    EXPECT_TRUE(Read());
    EXPECT_EQ(owner_.v4.load(), 1);
    EXPECT_EQ(owner_.v3.load(), 0);
    EXPECT_EQ(owner_.pulls.load(), 1);
    ExpectDeadline();
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.push_fallback_unknown, 1u);
    EXPECT_EQ(d.push_fallback_unstable, 0u);
    EXPECT_EQ(d.clocks.owners[static_cast<size_t>(PeerClocks::State::kStable)],
              1u);
    const std::string m = client_.RenderMetrics();
    EXPECT_EQ(
        Value(m, "mooncake_client_push_clock_state", {"state=\"stable\""}), 1);
    EXPECT_EQ(Value(m, "mooncake_client_push_fallback_pulls_total",
                    {"reason=\"clock_unknown\""}),
              1);
    EXPECT_GE(
        Value(m, "mooncake_client_peer_rpc_count", {"rpc_name=\"peer_clock\""}),
        3);
}

TEST_F(ClockOwnerTest, AnOwnerRefusingAsItsClockSteppedIsPulledFrom) {
    ASSERT_TRUE(client_.data()->WaitForPeerClock(endpoint_, 3s));
    EXPECT_TRUE(Read());
    owner_.refusing = true;
    EXPECT_FALSE(Read());  // refused, then pulled
    EXPECT_EQ(owner_.v4.load(), 2);
    EXPECT_EQ(owner_.pulls.load(), 1);
    EXPECT_EQ(State(), PeerClocks::State::kUnstable);
    EXPECT_FALSE(Read());  // pulled at once, not pushed
    EXPECT_EQ(owner_.v4.load(), 2);
    EXPECT_EQ(owner_.pulls.load(), 2);
    auto d = client_.data()->GetStats();
    EXPECT_EQ(d.push_fallback_owner_stepped, 1u);
    EXPECT_EQ(d.push_fallback_unstable, 1u);
    // Its samples say it refuses: unstable while it does.
    std::this_thread::sleep_for(lm::kPushClockUnstableSampleEvery * 4 + 500ms);
    EXPECT_EQ(State(), PeerClocks::State::kUnstable);
    owner_.refusing = false;
    ASSERT_TRUE(WaitForState(PeerClocks::State::kStable,
                             lm::kPushClockUnstableSampleEvery * 6));
    EXPECT_TRUE(Read());
    EXPECT_EQ(owner_.v4.load(), 3);
    ExpectDeadline();
}

TEST_F(ClockOwnerTest, AnOwnersClockThatMovesIsPulledFromUntilItHolds) {
    ASSERT_TRUE(client_.data()->WaitForPeerClock(endpoint_, 3s));
    EXPECT_TRUE(Read());
    owner_.skew_us = 2'000'000;  // its clock stepped 2 s
    ASSERT_TRUE(WaitForState(PeerClocks::State::kUnstable,
                             lm::kPushClockSampleEvery + 2s));
    EXPECT_FALSE(Read());
    EXPECT_EQ(owner_.v4.load(), 1);
    EXPECT_EQ(client_.data()->GetStats().push_fallback_unstable, 1u);
    // Four samples agree on the new offset: pushed to again.
    ASSERT_TRUE(WaitForState(PeerClocks::State::kStable,
                             lm::kPushClockUnstableSampleEvery * 6));
    EXPECT_TRUE(Read());
    EXPECT_EQ(owner_.v4.load(), 2);
    ExpectDeadline();
}

TEST_F(ClockOwnerTest, AnOwnerWithoutItIsPushedToWithV3AsBefore) {
    owner_.takes = false;
    {
        coro_rpc::coro_rpc_client rpc;
        ASSERT_FALSE(async_simple::coro::syncAwait(rpc.connect(endpoint_, 3s)));
        auto caps = async_simple::coro::syncAwait(
            rpc.call<&mooncake::RealClient::get_offload_capabilities>());
        ASSERT_TRUE(caps.has_value());
        EXPECT_EQ(caps->capabilities & lm::kOffloadCapabilityPushOwnerDeadline,
                  0u);
    }
    EXPECT_TRUE(Read());  // the first read pushed, as before
    EXPECT_TRUE(Read());
    std::this_thread::sleep_for(300ms);
    EXPECT_EQ(owner_.v3.load(), 2);
    EXPECT_EQ(owner_.v4.load(), 0);
    EXPECT_EQ(owner_.pulls.load(), 0);
    EXPECT_EQ(owner_.clocks.load(), 0);  // its clock never asked
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.push_fallback_unknown + d.push_fallback_unstable, 0u);
    EXPECT_EQ(d.clocks.owners[0] + d.clocks.owners[1] + d.clocks.owners[2], 0u);
}

// Pulls only (remote_push off): as before, no clock asked.
class ClockOwnerPullTest : public ClockOwnerTest {
   protected:
    void Configure(RealClient::Options& o) override {
        ClockOwnerTest::Configure(o);
        o.remote_push = false;
    }
};

TEST_F(ClockOwnerPullTest, NothingOfItWithRemotePushOff) {
    EXPECT_FALSE(Read());
    EXPECT_FALSE(Read());
    std::this_thread::sleep_for(300ms);
    EXPECT_EQ(owner_.pulls.load(), 2);
    EXPECT_EQ(owner_.v3.load() + owner_.v4.load(), 0);
    EXPECT_EQ(owner_.clocks.load(), 0);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.push_fallback_unknown, 0u);
}

INSTANTIATE_TEST_SUITE_P(PushAndPull, SilentOwnerTest, ::testing::Bool(),
                         [](const auto& info) {
                             return info.param ? "Push" : "Pull";
                         });

TEST_F(RemoteDiskTest, PushedFromAnotherHostsDisk) {
    const auto keys = OnOwnersDisk(20, "push");  // two groups at the owner
    ExpectRead(keys);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.remote_pushes, 1u);
    EXPECT_EQ(d.remote_pulls, 0u);
    EXPECT_EQ(d.remote_disk_reads, 1u);
    EXPECT_EQ(d.remote_disk_bytes, 20 * kValue);
    const auto o = owner_.remote_read()->GetStats();
    EXPECT_EQ(o.pushes, 1u);
    EXPECT_EQ(o.pushed_bytes, 20 * kValue);
    // Read at kP0 at the owner, into its staging buffer.
    EXPECT_GE(owner_.local_engine()->GetStats().priorities[0].started_ops, 20u);
    // A second read: the owner's capability is known, one call.
    ExpectRead(keys);
    EXPECT_EQ(owner_.remote_read()->GetStats().pushes, 2u);
}

// The owner fetches what its TE knows of the reader's memory again before
// pushing into it once the reader registered more (a dummy client's new
// segment may be mapped where an old one was, under another rkey), and
// only then (real-client.md 9 item 6).
TEST_F(RemoteDiskTest, TheOwnerFetchesTheReadersMemoryAgainAfterARegistration) {
    const auto keys = OnOwnersDisk(4, "fresh");
    auto refreshes = [&] {
        return owner_.remote_read()->GetStats().destination_refreshes;
    };
    ExpectRead(keys);
    EXPECT_EQ(refreshes(), 1u);  // the first push from this reader
    ExpectRead(keys);
    EXPECT_EQ(refreshes(), 1u);  // nothing registered since
    ASSERT_NE(dummy_->Share(kMiB), nullptr);
    ASSERT_EQ(dummy_->status, 0);
    ExpectRead(keys);
    EXPECT_EQ(refreshes(), 2u);
    EXPECT_EQ(owner_.remote_read()->GetStats().destination_refresh_failures,
              0u);
    EXPECT_EQ(client_.data()->GetStats().remote_pulls, 0u);
}

// Its real client restarted where it was: the reader's connection to it
// (one, one IO thread) was closed by it, which TCP tells at the next call
// on it. A push lost so is fenced on a new connection, unknown there, so
// failed for good, and sent again; read as if nothing had happened
// (real-client.md 9 item 10).
class OwnerRestartTest : public RemoteDiskTest {
   protected:
    void Configure(RealClient::Options& o) override {
        RemoteDiskTest::Configure(o);
        o.io_threads = 1;  // one connection to the owner, used again
    }
};

TEST_F(OwnerRestartTest, APushLostOnTheOldConnectionIsSentAgain) {
    const auto keys = OnOwnersDisk(4, "again");
    ExpectRead(keys);
    RestartOwner(keys);
    ExpectRead(keys);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.remote_resends, 1u);
    EXPECT_EQ(d.remote_fences, 1u);
    EXPECT_EQ(d.remote_pushes, 2u);
    EXPECT_EQ(d.remote_pulls, 0u);
    EXPECT_EQ(d.remote_disk_failures, 0u);
    EXPECT_EQ(d.peers_found_unreachable, 0u);
    EXPECT_EQ(owner_.remote_read()->GetStats().fences, 1u);
}

// What the owner takes is asked again on a new connection to it, its
// process maybe another (a rollback to 1.x: pulled from), not kept for the
// endpoint for good (real-client.md 9 item 11).
TEST_F(OwnerRestartTest, ItsCapabilitiesAreAskedAgainOnANewConnection) {
    const auto keys = OnOwnersDisk(4, "caps");
    auto asked = [&] {
        return Value(client_.RenderMetrics(), "mooncake_client_peer_rpc_count",
                     {"rpc_name=\"get_offload_capabilities\""});
    };
    ExpectRead(keys);
    ExpectRead(keys);
    EXPECT_EQ(asked(), 1);  // known for the connection
    RestartOwner(keys);
    ExpectRead(keys);  // on the old connection, sent again on a new one
    ExpectRead(keys);
    EXPECT_EQ(asked(), 2);
    EXPECT_EQ(client_.data()->GetStats().remote_pulls, 0u);
}

// A pull (an owner that does not push) is sent again at once.
class OwnerRestartPullTest : public OwnerRestartTest {
   protected:
    void Configure(RealClient::Options& o) override {
        OwnerRestartTest::Configure(o);
        o.remote_push = false;
    }
};

TEST_F(OwnerRestartPullTest, APullOnTheOldConnectionIsSentAgain) {
    const auto keys = OnOwnersDisk(4, "again");
    ExpectRead(keys);
    RestartOwner(keys);
    ExpectRead(keys);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.remote_resends, 1u);
    EXPECT_EQ(d.remote_pulls, 2u);
    EXPECT_EQ(d.remote_disk_failures, 0u);
}

// Observing coalescing on remote disk reads (read-coalescing.md 3.4): the
// reader counts its groups' reads and nothing stays in flight once read.
class ObserveRemoteDiskTest : public RemoteDiskTest {
   protected:
    void Configure(RealClient::Options& o) override {
        RemoteDiskTest::Configure(o);
        o.read_coalesce = ReadCoalesceMode::kObserve;
    }
};

TEST_F(ObserveRemoteDiskTest, ReaderCountsRemotePushReads) {
    const auto keys = OnOwnersDisk(20, "obs");  // two groups at the owner
    ExpectRead(keys);
    ExpectRead(keys);
    const std::string reader = client_.RenderMetrics();
    const std::string remote = "source=\"ssd_remote\"";
    EXPECT_EQ(Value(reader, "mooncake_client_get_inflight_observed_keys_total",
                    {remote}),
              40);
    EXPECT_EQ(
        Value(reader, "mooncake_client_get_inflight_dup_keys_total", {remote}),
        0);
    EXPECT_EQ(Value(reader, "mooncake_client_get_inflight_dup_batch_keys_total",
                    {remote}),
              0);
    const auto rs = client_.data()->GetStats();
    EXPECT_EQ(rs.observed_remote_disk.keys, 40u);
    EXPECT_EQ(rs.observed_remote_disk.bytes, 40u * kValue);
    EXPECT_EQ(rs.observed_remote_disk.dup_keys, 0u);
    EXPECT_EQ(rs.observed_remote_disk.dup_batch_keys, 0u);
    EXPECT_EQ(rs.observed_values_in_flight, 0u);
    EXPECT_EQ(rs.observed_batches_in_flight, 0u);
    EXPECT_EQ(owner_.remote_read()->GetStats().pushes, 2u);
}

class ObserveRemotePullTest : public ObserveRemoteDiskTest {
   protected:
    void Configure(RealClient::Options& o) override {
        ObserveRemoteDiskTest::Configure(o);
        o.remote_push = false;
    }
};

TEST_F(ObserveRemotePullTest, ReaderCountsRemotePullReads) {
    const auto keys = OnOwnersDisk(8, "obspull");
    ExpectRead(keys);
    ExpectRead(keys);
    const auto rs = client_.data()->GetStats();
    EXPECT_EQ(rs.remote_pulls, 2u);
    EXPECT_EQ(rs.observed_remote_disk.keys, 16u);
    EXPECT_EQ(rs.observed_remote_disk.bytes, 16u * kValue);
    EXPECT_EQ(rs.observed_remote_disk.dup_keys, 0u);
    EXPECT_EQ(rs.observed_remote_disk.dup_batch_keys, 0u);
    EXPECT_EQ(rs.observed_values_in_flight, 0u);
    EXPECT_EQ(rs.observed_batches_in_flight, 0u);
    EXPECT_EQ(owner_.remote_read()->GetStats().pulls, 2u);
}

// An owner found unreachable is probed in the background, with an empty
// call that holds no buffer on either side, not with a read; answered, its
// lease ends at once, before peer_down_for, without a read to trigger it.

TEST_F(RemoteDiskTest, AnUnreachableOwnerIsProbedInTheBackground) {
    const auto keys = OnOwnersDisk(4, "probe");
    ExpectRead(keys);  // connected, its capabilities known
    const auto served = [&] {
        const auto o = owner_.remote_read()->GetStats();
        return o.pushes + o.pulls;
    };
    const uint64_t before = served();
    client_.data()->MarkUnreachable(OwnerEndpoint());
    // Down: refused, nothing sent.
    auto got = dummy_->Get(keys, Bufs(4, 4 * kMiB), kValue);
    for (const auto& r : got) EXPECT_FALSE(r.has_value());
    EXPECT_EQ(served(), before);
    // Back within a probe's interval, not peer_down_for: no get needed.
    ASSERT_TRUE(master_.WaitFor(
        [&] { return client_.data()->GetStats().peers_down == 0; }));
    const auto d = client_.data()->GetStats();
    EXPECT_GE(d.peer_probes, 1u);
    EXPECT_EQ(d.peer_probes_answered, 1u);
    EXPECT_EQ(d.peers_back, 1u);
    ExpectRead(keys);
    EXPECT_EQ(served(), before + 1);
}

// Stopped, nothing probes: past peer_down_for the first read probes first,
// as before the background probes.
TEST_F(RemoteDiskTest, WithoutAProberTheFirstReadProbes) {
    const auto keys = OnOwnersDisk(2, "noprober");
    ExpectRead(keys);
    client_.data()->Stop();  // no prober starts from here on
    client_.data()->MarkUnreachable(OwnerEndpoint());
    std::this_thread::sleep_for(options_.peer_down_for + 50ms);
    EXPECT_EQ(client_.data()->GetStats().peer_probes, 0u);
    ExpectRead(keys);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.peer_probes, 1u);
    EXPECT_EQ(d.peer_probes_answered, 1u);
}

// The owner's real client down (cut off from it alone, or restarting) is
// not its memory down: its memory engine is reached by TE, apart, and may
// outlive the real client in its own process.
TEST_F(RemoteDiskTest, ItsMemoryIsReadWhileItsRealClientIsDown) {
    master_.allocate_on = master_.SegmentOf(owner_.client_id());
    const auto keys = Keys(2, "mem");
    for (int i = 0; i < 2; ++i) Fill(buf_ + i * kValue, kValue, 50 + i);
    for (const auto& r : dummy_->Put(keys, Bufs(2), kValue)) {
        ASSERT_TRUE(r.has_value());
    }
    master_.allocate_on.reset();
    client_.data()->MarkUnreachable(OwnerEndpoint());
    auto got = dummy_->Get(keys, Bufs(2, 4 * kMiB), kValue);
    for (int i = 0; i < 2; ++i) {
        ASSERT_TRUE(got[i].has_value());
        EXPECT_TRUE(Same(buf_ + 4 * kMiB + i * kValue, kValue, 50 + i));
    }
    EXPECT_EQ(client_.data()->GetStats().memory_peers_down, 0u);
}

TEST_F(RemoteDiskTest, AKeyTheOwnerNoLongerHasIsAMiss) {
    const auto keys = OnOwnersDisk(2, "gone");
    ASSERT_EQ(async_simple::coro::syncAwait(
                  le::Delete(*owner_.local_engine(),
                             {DiskTier::StorageKey("default", keys[1])}))
                  .at(0),
              ErrorCode::OK);
    auto got = dummy_->Get(keys, Bufs(2, 4 * kMiB), kValue);
    // One call for both: the owner's answer is the batch's.
    for (const auto& g : got) {
        ASSERT_FALSE(g.has_value());
        EXPECT_EQ(g.error(), ErrorCode::OBJECT_NOT_FOUND);
    }
    EXPECT_EQ(client_.data()->GetStats().remote_pulls, 0u);  // no fallback
}

class RemotePullTest : public RemoteDiskTest {
   protected:
    void Configure(RealClient::Options& o) override {
        DiskTierTest::Configure(o);
        o.remote_push = false;  // as a 1.x reader that does not push
    }
};

TEST_F(RemotePullTest, PulledFromAnotherHostsDisk) {
    const auto keys = OnOwnersDisk(6, "pull");
    ExpectRead(keys);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.remote_pushes, 0u);
    EXPECT_EQ(d.remote_pulls, 1u);
    EXPECT_EQ(owner_.remote_read()->GetStats().pulls, 1u);
    // Released: the owner's staging buffer is whole again.
    EXPECT_TRUE(master_.WaitFor([&] {
        return owner_.remote_read()->GetStats().pulls_expired == 0 &&
               OwnerStagingFree() == 8 * kMiB;
    }));
}

// A group larger than the owner's staging buffer (2 MiB here; 40 values
// of 64 KiB, each in a slot of more) is pulled in chunks of its push
// groups' size (16 values, 8 MiB), all at once: each one block of that
// buffer, read and released as a pull of its own. As one, it could never
// be read; nor hold up, waiting for room, the reads behind it.
class PullChunkTest : public RemoteDiskTest,
                      public ::testing::WithParamInterface<bool> {
   protected:
    PullChunkTest() {
        owner_staging_bytes_ = 2 * kMiB;
        know_owners_clock_ = false;
    }
    void Configure(RealClient::Options& o) override {
        RemoteDiskTest::Configure(o);
        o.remote_push = GetParam();
    }
};

TEST_P(PullChunkTest, AGroupLargerThanTheOwnersStagingIsPulledInChunks) {
    const auto keys = OnOwnersDisk(40, "chunk");
    // Pushing, the owner's clock not known yet: pulled (the fallback).
    ExpectRead(keys);
    auto d = client_.data()->GetStats();
    EXPECT_EQ(d.remote_pulls, 1u);  // one group
    EXPECT_EQ(d.remote_pushes, 0u);
    EXPECT_EQ(d.remote_disk_failures, 0u);
    EXPECT_EQ(d.push_fallback_unknown, GetParam() ? 1u : 0u);
    EXPECT_EQ(owner_.remote_read()->GetStats().pulls, 3u);  // 16 + 16 + 8
    EXPECT_EQ(owner_.remote_read()->GetStats().pull_failures, 0u);
    EXPECT_TRUE(master_.WaitFor(
        [&] { return OwnerStagingFree() == owner_staging_bytes_; }));
    if (!GetParam()) return;
    // Its clock known: pushed, in groups as ever.
    ASSERT_TRUE(client_.data()->WaitForPeerClock(OwnerEndpoint(), 5s));
    ExpectRead(keys);
    d = client_.data()->GetStats();
    EXPECT_EQ(d.remote_pushes, 1u);
    EXPECT_EQ(d.remote_pulls, 1u);
    EXPECT_EQ(owner_.remote_read()->GetStats().pushes, 1u);
}

INSTANTIATE_TEST_SUITE_P(PushAndPull, PullChunkTest, ::testing::Bool(),
                         [](const auto& info) {
                             return info.param ? "Push" : "Pull";
                         });

// The owner, as a 1.x reader sees it: its RPCs called directly.
class OwnerRpcTest : public RemoteDiskTest {
   protected:
    template <auto func, typename... Args>
    auto Call(Args&&... args) {
        if (!rpc_) {
            rpc_ = std::make_unique<coro_rpc::coro_rpc_client>();
            EXPECT_FALSE(async_simple::coro::syncAwait(
                rpc_->connect(OwnerEndpoint(), 3s)));
        }
        auto r = async_simple::coro::syncAwait(
            rpc_->call<func>(std::forward<Args>(args)...));
        EXPECT_TRUE(r.has_value()) << r.error().msg;
        return std::move(r.value());
    }
    // The reader's address of the dummy client's `p`: its mapping, the one
    // registered with its TE.
    uint64_t Mapped(char* p, size_t size) {
        auto view = client_.registry()->Translate(
            dummy_->id, reinterpret_cast<uint64_t>(p), size);
        EXPECT_TRUE(view.has_value());
        return view ? reinterpret_cast<uint64_t>(view->ptr) : 0;
    }
    std::unique_ptr<coro_rpc::coro_rpc_client> rpc_;
};

TEST_F(OwnerRpcTest, AdvertisesPushWithinADeadline) {
    auto caps = Call<&mooncake::RealClient::get_offload_capabilities>();
    // Bit 0 as 1.x's; bit 1 its pushes bounded in time, bit 2 v3's
    // refreshes, bit 3 v4's deadlines on its clock, bit 4 v5/v2 read priority
    // (1.x ignores them).
    EXPECT_EQ(caps.capabilities, lm::kOffloadCapabilityPipelinedRemoteRead |
                                     lm::kOffloadCapabilityPushDeadline |
                                     lm::kOffloadCapabilityPushRefresh |
                                     lm::kOffloadCapabilityPushOwnerDeadline |
                                     lm::kOffloadCapabilityReadPriority);
}

// v4 (push-deadline.md 2.3): the reader's deadline on the owner's wall
// clock, past it nothing written, as for a push taken late; before it,
// written as v3.
TEST_F(OwnerRpcTest, APushPastTheReadersDeadlineOnItsClockWritesNothing) {
    const auto keys = OnOwnersDisk(1, "v4");
    auto push = [&](int64_t deadline) {
        std::memset(buf_ + 4 * kMiB, 0x5a, kValue);
        return Call<&mooncake::RealClient::batch_get_into_offload_object_v4>(
            lm::BatchGetIntoOffloadObjectV4Request{
                .keys = {DiskTier::StorageKey("default", keys[0])},
                .sizes = {kValue},
                .destination_endpoint = te_->getLocalIpAndPort(),
                .destinations = {{{.pointer = Mapped(buf_ + 4 * kMiB, kValue),
                                   .size = kValue}}},
                .operation_id = lm::NewUuid(),
                .destination_version = {lm::NewUuid(), 1},
                .deadline_owner_us = deadline});
    };
    auto wall = [&] { return owner_.push_clock()->WallUs(); };
    const auto start = std::chrono::steady_clock::now();
    auto past = push(wall() - 1000);
    EXPECT_LT(std::chrono::steady_clock::now() - start, 1s);  // not waited
    EXPECT_EQ(past.status, lm::RemoteRestoreStatus::FAILED);
    EXPECT_EQ(past.error_code, static_cast<int32_t>(ErrorCode::LEASE_EXPIRED));
    for (size_t k = 0; k < kValue; ++k) {
        ASSERT_EQ(buf_[4 * kMiB + k], 0x5a) << k;  // untouched
    }
    auto o = owner_.remote_read()->GetStats();
    EXPECT_EQ(o.owner_deadline_misses, 1u);
    EXPECT_EQ(o.push_deadline_misses, 1u);
    EXPECT_EQ(o.clock_step_refusals, 0u);
    auto in_time = push(wall() + 2000 * 1000);
    EXPECT_EQ(in_time.status, lm::RemoteRestoreStatus::SUCCEEDED);
    EXPECT_TRUE(Same(buf_ + 4 * kMiB, kValue, 70));
    // A deadline far off: its own still holds (written, at once here).
    auto far = push(wall() + 3600LL * 1000 * 1000);
    EXPECT_EQ(far.status, lm::RemoteRestoreStatus::SUCCEEDED);
    o = owner_.remote_read()->GetStats();
    EXPECT_EQ(o.owner_deadline_misses, 1u);
    const std::string m = owner_.RenderMetrics();
    EXPECT_EQ(Value(m, "mooncake_client_push_owner_deadline_refused_total",
                    {"reason=\"deadline\""}),
              1);
}

// Its own clock stepped (push-deadline.md 2.4): v4 pushes refused for
// lm::kPushClockStepRefusal with CLOCK_STEPPED, nothing written, and
// peer_clock says so; v3 as before.
TEST_F(OwnerRpcTest, AStepOfItsClockRefusesPushesWithDeadlines) {
    const auto keys = OnOwnersDisk(1, "step");
    auto wall = [&] { return owner_.push_clock()->WallUs(); };
    auto before = Call<&mooncake::RealClient::peer_clock>();
    ASSERT_TRUE(before.has_value());
    EXPECT_FALSE(before->refusing);
    EXPECT_LT(std::abs(before->wall_us - wall()), 1000 * 1000);
    owner_.push_clock()->SetSkew({.ms = -2000});
    auto after = Call<&mooncake::RealClient::peer_clock>();
    ASSERT_TRUE(after.has_value());
    EXPECT_TRUE(after->refusing);
    std::memset(buf_ + 4 * kMiB, 0x5a, kValue);
    const std::vector<std::vector<lm::OffloadDestinationSlice>> dest{
        {{.pointer = Mapped(buf_ + 4 * kMiB, kValue), .size = kValue}}};
    const lm::Uuid id = lm::NewUuid();
    auto refused =
        Call<&mooncake::RealClient::batch_get_into_offload_object_v4>(
            lm::BatchGetIntoOffloadObjectV4Request{
                .keys = {DiskTier::StorageKey("default", keys[0])},
                .sizes = {kValue},
                .destination_endpoint = te_->getLocalIpAndPort(),
                .destinations = dest,
                .operation_id = id,
                .destination_version = {lm::NewUuid(), 1},
                .deadline_owner_us = wall() + 2000 * 1000});
    EXPECT_EQ(refused.status, lm::RemoteRestoreStatus::FAILED);
    EXPECT_EQ(refused.error_code,
              static_cast<int32_t>(ErrorCode::CLOCK_STEPPED));
    for (size_t k = 0; k < kValue; ++k) {
        ASSERT_EQ(buf_[4 * kMiB + k], 0x5a) << k;  // untouched
    }
    // Recorded: its fence says so, nothing to wait for.
    auto fenced = Call<&mooncake::RealClient::fence_remote_restore>(id);
    EXPECT_EQ(fenced.status, lm::RemoteRestoreStatus::FAILED);
    EXPECT_EQ(fenced.error_code,
              static_cast<int32_t>(ErrorCode::CLOCK_STEPPED));
    // v3 is not refused.
    auto v3 = Call<&mooncake::RealClient::batch_get_into_offload_object_v3>(
        std::vector<std::string>{DiskTier::StorageKey("default", keys[0])},
        std::vector<int64_t>{kValue}, te_->getLocalIpAndPort(), dest,
        lm::NewUuid(), lm::OffloadDestinationVersion{lm::NewUuid(), 1});
    EXPECT_EQ(v3.status, lm::RemoteRestoreStatus::SUCCEEDED);
    const auto o = owner_.remote_read()->GetStats();
    EXPECT_EQ(o.clock_step_refusals, 1u);
    EXPECT_EQ(o.clock_steps, 1u);
}

TEST_F(OwnerRpcTest, PullReadRelease) {
    const auto keys = OnOwnersDisk(3, "rpc");
    std::vector<std::string> storage;
    for (const auto& k : keys)
        storage.push_back(DiskTier::StorageKey("default", k));
    auto pulled = Call<&mooncake::RealClient::batch_get_offload_object>(
        storage, std::vector<int64_t>(3, kValue));
    ASSERT_TRUE(pulled.has_value());
    EXPECT_EQ(pulled->transfer_engine_addr, peer_->getLocalIpAndPort());
    EXPECT_EQ(pulled->gc_ttl_ms, 5000u);
    ASSERT_EQ(pulled->pointers.size(), 3u);
    // Read with our TE from the owner's buffer, as a 1.x reader does.
    std::vector<DataPath::Move> moves;
    for (int i = 0; i < 3; ++i) {
        moves.push_back({.local = reinterpret_cast<char*>(
                             Mapped(buf_ + 4 * kMiB + i * kValue, kValue)),
                         .remote = pulled->pointers[i],
                         .length = kValue});
    }
    ASSERT_EQ(async_simple::coro::syncAwait(client_.data()->RemoteTransfer(
                  false, pulled->transfer_engine_addr, moves)),
              ErrorCode::OK);
    for (int i = 0; i < 3; ++i) {
        EXPECT_TRUE(Same(buf_ + 4 * kMiB + i * kValue, kValue, 70 + i));
    }
    EXPECT_TRUE(
        Call<&mooncake::RealClient::release_offload_buffer>(pulled->batch_id));
    EXPECT_FALSE(
        Call<&mooncake::RealClient::release_offload_buffer>(pulled->batch_id));
    EXPECT_EQ(OwnerStagingFree(), 8 * kMiB);
}

TEST_F(OwnerRpcTest, AnUnreleasedPullIsFreedAfterItsTtl) {
    const auto keys = OnOwnersDisk(1, "ttl");
    auto pulled = Call<&mooncake::RealClient::batch_get_offload_object>(
        std::vector<std::string>{DiskTier::StorageKey("default", keys[0])},
        std::vector<int64_t>{kValue});
    ASSERT_TRUE(pulled.has_value());
    EXPECT_LT(OwnerStagingFree(), 8 * kMiB);
    ASSERT_TRUE(master_.WaitFor(
        [&] { return owner_.remote_read()->GetStats().pulls_expired == 1; }));
    EXPECT_EQ(OwnerStagingFree(), 8 * kMiB);
}

TEST_F(OwnerRpcTest, AFencedPushNeverWrites) {
    const auto keys = OnOwnersDisk(1, "fence");
    const lm::Uuid id = lm::NewUuid();
    // The reader gave up on the call before it arrived.
    auto fenced = Call<&mooncake::RealClient::fence_remote_restore>(id);
    EXPECT_EQ(fenced.status, lm::RemoteRestoreStatus::FAILED);
    std::memset(buf_ + 4 * kMiB, 0x5a, kValue);
    auto pushed = Call<&mooncake::RealClient::batch_get_into_offload_object_v2>(
        std::vector<std::string>{DiskTier::StorageKey("default", keys[0])},
        std::vector<int64_t>{kValue}, te_->getLocalIpAndPort(),
        std::vector<std::vector<lm::OffloadDestinationSlice>>{
            {{.pointer = Mapped(buf_ + 4 * kMiB, kValue), .size = kValue}}},
        id);
    EXPECT_EQ(pushed.status, lm::RemoteRestoreStatus::FAILED);
    for (size_t k = 0; k < kValue; ++k) {
        ASSERT_EQ(buf_[4 * kMiB + k], 0x5a) << k;  // untouched
    }
    // A push that ran: a retry, or a fence, answers its outcome.
    const lm::Uuid ran = lm::NewUuid();
    auto ok = Call<&mooncake::RealClient::batch_get_into_offload_object_v2>(
        std::vector<std::string>{DiskTier::StorageKey("default", keys[0])},
        std::vector<int64_t>{kValue}, te_->getLocalIpAndPort(),
        std::vector<std::vector<lm::OffloadDestinationSlice>>{
            {{.pointer = Mapped(buf_ + 4 * kMiB, kValue), .size = kValue}}},
        ran);
    EXPECT_EQ(ok.status, lm::RemoteRestoreStatus::SUCCEEDED);
    EXPECT_TRUE(Same(buf_ + 4 * kMiB, kValue, 70));
    EXPECT_EQ(Call<&mooncake::RealClient::fence_remote_restore>(ran).status,
              lm::RemoteRestoreStatus::SUCCEEDED);
}

// v3 says what the destinations are among: the reader's description is
// fetched again when it registered more since, or is another process; a
// version known, or none (v2), is written as it is.
TEST_F(OwnerRpcTest, TheReadersDescriptionIsFetchedWhenItRegisteredMore) {
    const auto keys = OnOwnersDisk(1, "ver");
    const std::vector<std::string> one{
        DiskTier::StorageKey("default", keys[0])};
    auto dest = [&] {
        std::memset(buf_ + 4 * kMiB, 0, kValue);
        return std::vector<std::vector<lm::OffloadDestinationSlice>>{
            {{.pointer = Mapped(buf_ + 4 * kMiB, kValue), .size = kValue}}};
    };
    auto push = [&](lm::OffloadDestinationVersion v) {
        auto r = Call<&mooncake::RealClient::batch_get_into_offload_object_v3>(
            one, std::vector<int64_t>{kValue}, te_->getLocalIpAndPort(), dest(),
            lm::NewUuid(), v);
        EXPECT_EQ(r.status, lm::RemoteRestoreStatus::SUCCEEDED);
        EXPECT_TRUE(Same(buf_ + 4 * kMiB, kValue, 70));
        return owner_.remote_read()->GetStats().destination_refreshes;
    };
    const lm::Uuid reader = lm::NewUuid();
    EXPECT_EQ(push({reader, 1}), 1u);  // its first push here
    EXPECT_EQ(push({reader, 1}), 1u);
    EXPECT_EQ(push({reader, 3}), 2u);
    EXPECT_EQ(push({reader, 2}), 2u);         // older than known
    EXPECT_EQ(push({lm::NewUuid(), 1}), 3u);  // the reader restarted
    auto v2 = Call<&mooncake::RealClient::batch_get_into_offload_object_v2>(
        one, std::vector<int64_t>{kValue}, te_->getLocalIpAndPort(), dest(),
        lm::NewUuid());
    EXPECT_EQ(v2.status, lm::RemoteRestoreStatus::SUCCEEDED);
    EXPECT_TRUE(Same(buf_ + 4 * kMiB, kValue, 70));
    EXPECT_EQ(owner_.remote_read()->GetStats().destination_refreshes, 3u);
}

// A reader whose description cannot be fetched is not written into: the
// push fails cleanly, and the reader pulls.
TEST_F(OwnerRpcTest, AReaderThatCannotBeFetchedIsNotWrittenInto) {
    const auto keys = OnOwnersDisk(1, "nofetch");
    auto r = Call<&mooncake::RealClient::batch_get_into_offload_object_v3>(
        std::vector<std::string>{DiskTier::StorageKey("default", keys[0])},
        std::vector<int64_t>{kValue}, std::string("127.0.0.1:1"),
        std::vector<std::vector<lm::OffloadDestinationSlice>>{
            {{.pointer = 4096, .size = kValue}}},
        lm::NewUuid(), lm::OffloadDestinationVersion{lm::NewUuid(), 1});
    EXPECT_EQ(r.status, lm::RemoteRestoreStatus::FAILED);
    EXPECT_EQ(r.error_code, static_cast<int32_t>(ErrorCode::TRANSFER_FAIL));
    const auto o = owner_.remote_read()->GetStats();
    EXPECT_EQ(o.destination_refreshes, 0u);
    EXPECT_EQ(o.destination_refresh_failures, 1u);
}

// A push that cannot start writing within lm::kPushWriteDeadline writes
// nothing: the reader may already use its buffer again. Here it waits for
// room in the staging buffer, which pulls hold until they expire (5 s).
TEST_F(OwnerRpcTest, APushPastItsDeadlineWritesNothing) {
    const auto keys = OnOwnersDisk(2, "late");
    const std::vector<std::string> one{
        DiskTier::StorageKey("default", keys[0])};
    // Pulls not released fill the staging buffer.
    while (OwnerStagingFree() >= 2 * kValue) {
        auto pulled = Call<&mooncake::RealClient::batch_get_offload_object>(
            one, std::vector<int64_t>{kValue});
        ASSERT_TRUE(pulled.has_value());
    }
    // Two values, one group: more than is left.
    std::memset(buf_ + 4 * kMiB, 0x5a, 2 * kValue);
    const auto start = std::chrono::steady_clock::now();
    auto pushed = Call<&mooncake::RealClient::batch_get_into_offload_object_v2>(
        std::vector<std::string>{DiskTier::StorageKey("default", keys[0]),
                                 DiskTier::StorageKey("default", keys[1])},
        std::vector<int64_t>{kValue, kValue}, te_->getLocalIpAndPort(),
        std::vector<std::vector<lm::OffloadDestinationSlice>>{
            {{.pointer = Mapped(buf_ + 4 * kMiB, kValue), .size = kValue}},
            {{.pointer = Mapped(buf_ + 4 * kMiB + kValue, kValue),
              .size = kValue}}},
        lm::NewUuid());
    EXPECT_GE(std::chrono::steady_clock::now() - start, lm::kPushWriteDeadline);
    EXPECT_EQ(pushed.status, lm::RemoteRestoreStatus::FAILED);
    EXPECT_EQ(pushed.error_code,
              static_cast<int32_t>(ErrorCode::LEASE_EXPIRED));
    for (size_t k = 0; k < 2 * kValue; ++k) {
        ASSERT_EQ(buf_[4 * kMiB + k], 0x5a) << k;  // untouched
    }
    EXPECT_EQ(owner_.remote_read()->GetStats().push_deadline_misses, 1u);
}

TEST_F(OwnerRpcTest, ABadPushIsRefused) {
    const auto keys = OnOwnersDisk(1, "bad");
    // Destinations shorter than the value.
    auto r = Call<&mooncake::RealClient::batch_get_into_offload_object_v2>(
        std::vector<std::string>{DiskTier::StorageKey("default", keys[0])},
        std::vector<int64_t>{kValue}, te_->getLocalIpAndPort(),
        std::vector<std::vector<lm::OffloadDestinationSlice>>{
            {{.pointer = Mapped(buf_ + 4 * kMiB, kValue), .size = kValue - 1}}},
        lm::NewUuid());
    EXPECT_EQ(r.status, lm::RemoteRestoreStatus::FAILED);
    EXPECT_EQ(r.error_code, static_cast<int32_t>(ErrorCode::INVALID_PARAMS));
    // A size other than the value's.
    auto pulled = Call<&mooncake::RealClient::batch_get_offload_object>(
        std::vector<std::string>{DiskTier::StorageKey("default", keys[0])},
        std::vector<int64_t>{kValue + 1});
    EXPECT_FALSE(pulled.has_value());
    EXPECT_EQ(OwnerStagingFree(), 8 * kMiB);
}


// ------------------------------------------------ metrics (real-client.md 10)

// The value of the first sample of `name` whose labels include each of
// `labels`; -1 if none.
double Value(const std::string& text, const std::string& name,
             std::vector<std::string> labels) {
    size_t at = 0;
    while (at < text.size()) {
        size_t end = text.find('\n', at);
        if (end == std::string::npos) end = text.size();
        const std::string line = text.substr(at, end - at);
        at = end + 1;
        if (line.empty() || line[0] == '#') continue;
        if (line.compare(0, name.size(), name) != 0) continue;
        const char next = line.size() > name.size() ? line[name.size()] : 0;
        if (next != '{' && next != ' ') continue;
        const size_t space = line.rfind(' ');
        const std::string series = line.substr(0, space);
        bool all = true;
        for (const auto& l : labels) {
            all &= series.find(l) != std::string::npos;
        }
        if (all) return std::stod(line.substr(space + 1));
    }
    return -1;
}

std::pair<int, std::string> HttpGet(int port, const std::string& path) {
    coro_http::coro_http_client http;
    auto got = async_simple::coro::syncAwait(
        http.async_get("http://127.0.0.1:" + std::to_string(port) + path));
    return {got.status, std::string(got.resp_body)};
}

class MetricsTest : public DataPathTest {
   protected:
    void Configure(RealClient::Options& o) override {
        o.http_port = 0;
        o.cluster_id = "c1";
    }
};

// Served on --http_port under 1.x's names and labels, every sample with
// them (1.x leaves them off a histogram's _sum and _count).
TEST_F(MetricsTest, ServedUnderOneXsNames) {
    ASSERT_NE(client_.http_port(), 0);
    const auto keys = Keys(8);
    for (const auto& r : dummy_->Put(keys, Bufs(8), kValue)) {
        ASSERT_TRUE(r.has_value());
    }
    for (const auto& r : dummy_->Get(keys, Bufs(8, 4 * kMiB), kValue)) {
        ASSERT_TRUE(r.has_value());
    }
    EXPECT_FALSE(dummy_->Get({"nope"}, Bufs(1, 4 * kMiB), kValue)[0]);

    auto [status, text] = HttpGet(client_.http_port(), "/metrics");
    ASSERT_EQ(status, 200);
    const std::string common = "{client_mode=\"real\",cluster_id=\"c1\"";
    auto v = [&](const std::string& name,
                 std::vector<std::string> labels = {}) {
        labels.push_back(common);
        return Value(text, name, labels);
    };
    auto rpc = [](const char* name) {
        return std::string("rpc_name=\"") + name + "\"";
    };
    EXPECT_EQ(v("mooncake_build_info",
                {std::string("git_commit=\"") + GitCommit() + "\""}),
              1);
    EXPECT_EQ(v("mooncake_client_rpc_count", {rpc("BatchPutStart")}), 1);
    EXPECT_EQ(v("mooncake_client_rpc_count", {rpc("BatchPutEnd")}), 1);
    EXPECT_EQ(v("mooncake_client_rpc_count", {rpc("BatchGetReplicaList")}), 2);
    EXPECT_GE(v("mooncake_client_rpc_count", {rpc("Ping")}), 1);
    EXPECT_EQ(
        v("mooncake_client_rpc_latency_count", {rpc("BatchGetReplicaList")}),
        2);
    EXPECT_EQ(v("mooncake_client_rpc_latency_bucket",
                {rpc("BatchPutStart"), "le=\"+Inf\""}),
              1);
    EXPECT_EQ(v("mooncake_transfer_write_bytes"), 8 * kValue);
    EXPECT_EQ(v("mooncake_transfer_read_bytes"), 8 * kValue);
    EXPECT_EQ(v("mooncake_transfer_batch_put_latency_count"), 1);
    EXPECT_EQ(v("mooncake_transfer_batch_get_latency_count"), 2);
    EXPECT_EQ(v("mooncake_transfer_batch_get_latency_bucket",
                {"le=\"20000000.000000\""}),
              2);
    EXPECT_EQ(v("mooncake_transfer_get_latency_count"), 0);
    EXPECT_EQ(v("mooncake_transfer_write_operation_count",
                {"op_name=\"batch_put_from\""}),
              1);
    EXPECT_EQ(v("mooncake_transfer_write_operation_bytes",
                {"op_name=\"batch_put_from\""}),
              8 * kValue);
    EXPECT_EQ(v("mooncake_transfer_read_operation_count",
                {"op_name=\"batch_get_into\""}),
              2);
    EXPECT_EQ(v("mooncake_transfer_read_operation_bytes",
                {"op_name=\"batch_get_into\""}),
              8 * kValue);
    EXPECT_EQ(v("mooncake_client_get_keys_total", {"source=\"memory_local\""}),
              8);
    EXPECT_EQ(v("mooncake_client_get_keys_total", {"source=\"miss\""}), 1);
    EXPECT_EQ(v("mooncake_client_get_keys_total", {"source=\"memory_remote\""}),
              0);
    // Each source's part of a batch get: the 8 keys' batch copied them all;
    // the batch of the missing key read nothing.
    const char* kParts = "mooncake_transfer_batch_get_source_latency_count";
    EXPECT_EQ(v(kParts, {"source=\"memory_local\""}), 1);
    EXPECT_EQ(v(kParts, {"source=\"memory_remote\""}), 0);
    EXPECT_EQ(v(kParts, {"source=\"ssd_local\""}), 0);
    EXPECT_EQ(v(kParts, {"source=\"ssd_remote\""}), 0);
    EXPECT_LE(v("mooncake_transfer_batch_get_source_latency_sum",
                {"source=\"memory_local\""}),
              v("mooncake_transfer_batch_get_latency_sum"));
    // The parts are 2.0's own, on the fine buckets; the whole batch stays
    // on 1.x's, which a 1.x client's series are summed with by `le`.
    auto buckets = [&](const std::string& name, const std::string& label) {
        size_t n = 0;
        for (size_t at = text.find(name + "_bucket{"); at != std::string::npos;
             at = text.find(name + "_bucket{", at + 1)) {
            const size_t end = text.find('\n', at);
            n += text.substr(at, end - at).find(label) != std::string::npos;
        }
        return n;
    };
    EXPECT_EQ(buckets("mooncake_transfer_batch_get_source_latency",
                      "source=\"memory_local\""),
              prom::kFineLatencyBucketsUs.size() + 1);
    EXPECT_EQ(buckets("mooncake_transfer_batch_get_latency", "le="),
              prom::kLatencyBucketsUs.size() + 1);
    EXPECT_EQ(v("mooncake_client_id_reused"), 0);  // a new id: in memory
    EXPECT_EQ(v("mooncake_client_master_connected"), 1);
    EXPECT_EQ(v("mooncake_client_memory_segment_registered"), 1);
    EXPECT_EQ(v("mooncake_local_engine_capacity_bytes"), 16 * kMiB);
    // The in-process memory engine's own.
    EXPECT_EQ(Value(text, "mooncake_memory_engine_registered"), 1);
    // Dropped: read and write in one histogram, and quantiles that do not
    // add up across hosts.
    EXPECT_EQ(text.find("mooncake_ssd_total"), std::string::npos);
    EXPECT_EQ(text.find("summary"), std::string::npos);

    auto [hstatus, health] = HttpGet(client_.http_port(), "/health");
    EXPECT_EQ(hstatus, 200);
    EXPECT_EQ(health, "{\"status\":\"healthy\",\"code\":0}");  // as 1.x
}

// GET /router: what master-router routes by; with ?key=, that key's
// route. One master here (no etcd): every vnode on it.
TEST_F(MetricsTest, TheRouterPageSaysWhereKeysGo) {
    auto [status, page] = HttpGet(client_.http_port(), "/router");
    ASSERT_EQ(status, 200);
    EXPECT_NE(page.find("\"ready\":true"), std::string::npos) << page;
    EXPECT_NE(page.find("\"root_cluster_id\":\"c1\""), std::string::npos);
    EXPECT_NE(page.find("\"table_version\":0"), std::string::npos);
    EXPECT_NE(page.find("\"cluster_id\":\"c1\",\"address\":\"" +
                        master_.address() + "\",\"leader\":\"" +
                        master_.address() + "\""),
              std::string::npos)
        << page;
    EXPECT_NE(page.find("\"vnodes\":4096"), std::string::npos);
    auto [kstatus, key] = HttpGet(client_.http_port(), "/router?key=k%2F1");
    ASSERT_EQ(kstatus, 200);
    EXPECT_NE(key.find("\"key\":\"k/1\",\"vnode\":" +
                       std::to_string(master_router::VnodeOf("k/1"))),
              std::string::npos)
        << key;
    EXPECT_NE(key.find("\"cluster\":{\"cluster_id\":\"c1\""),
              std::string::npos);
    EXPECT_NE(key.find("\"previous\":null"), std::string::npos);
}

TEST_F(MetricsTest, UnhealthyWithoutTheMaster) {
    master_.Stop();
    ASSERT_TRUE(master_.WaitFor(
        [&] { return !client_.session()->GetState().healthy; }));
    auto [status, health] = HttpGet(client_.http_port(), "/health");
    EXPECT_EQ(status, 503);
    EXPECT_EQ(health, "{\"status\":\"master_unreachable\",\"code\":2}");
    EXPECT_EQ(Value(client_.RenderMetrics(), "mooncake_client_master_connected"),
              0);
}

// Leases on other hosts' memory (real-client.md 9.8): a host whose reads
// failed in TE, or whose TE did not take a handshake, is down; its keys
// then fail at once, not given to TE, while its TE port is probed in the
// background.
class MemoryLeaseTest : public DataPathTest {
   protected:
    void Configure(RealClient::Options& o) override {
        o.peer_down_for = 300ms;
        o.peer_probe_every = 100ms;
        o.peer_forget_after = 1500ms;
    }
    void TearDown() override {
        mooncake::globalConfig().conn_pause_ttl_ms = saved_pause_;
        DataPathTest::TearDown();
    }
    // `key` in a memory replica at `te_endpoint`, `address` there.
    void InMemoryAt(const std::string& key, const std::string& te_endpoint,
                    uintptr_t address) {
        master_.AddObject(
            key, lm::ReplicaDescriptor{
                     .id = 1,
                     .descriptor_variant = lm::MemoryDescriptor{
                         .buffer_descriptor = {.size_ = kValue,
                                               .buffer_address_ = address,
                                               .protocol_ = "tcp",
                                               .transport_endpoint_ =
                                                   te_endpoint}},
                     .status = lm::ReplicaStatus::COMPLETE});
    }
    // Gets `keys`; how long it took.
    std::chrono::milliseconds GetAll(const std::vector<std::string>& keys,
                                     bool ok) {
        const auto start = std::chrono::steady_clock::now();
        auto got = dummy_->Get(keys, Bufs(keys.size(), 4 * kMiB), kValue);
        const auto took = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start);
        for (const auto& r : got) {
            EXPECT_EQ(r.has_value(), ok);
            if (!ok && !r) {
                EXPECT_EQ(r.error(), ErrorCode::TRANSFER_FAIL);
            }
        }
        return took;
    }
    const int saved_pause_ = mooncake::globalConfig().conn_pause_ttl_ms;
};

// Reads that fail in TE put the host down: the keys there of the next get fail
// at once and nothing goes to TE; its TE port answering, it is back, and
// the next read tells again.
TEST_F(MemoryLeaseTest, FailedReadsPutTheHostDownAndTheProbeBringsItBack) {
    std::vector<char> memory(4 * kMiB);  // not registered with peer_'s TE
    const std::string at = peer_->getLocalIpAndPort();
    const auto base = reinterpret_cast<uintptr_t>(memory.data());
    InMemoryAt("m0", at, base);
    InMemoryAt("m1", at, base + kValue);
    GetAll({"m0", "m1"}, false);
    auto d = client_.data()->GetStats();
    EXPECT_EQ(d.memory_peers_found_unreachable, 1u);
    const uint64_t moved = d.transfer_bytes;
    // Down: at once, TE not asked. Asked once per get, not per key.
    mooncake::globalConfig().conn_pause_ttl_ms = 60000;  // held down
    EXPECT_LT(GetAll({"m0", "m1"}, false), 100ms);
    d = client_.data()->GetStats();
    EXPECT_EQ(d.transfer_bytes, moved);
    EXPECT_EQ(d.memory_reads_refused, 1u);
    EXPECT_EQ(d.memory_peers_down, 1u);
    // TE's own pause after the failed reads is not over: not probed, still
    // down past peer_down_for.
    std::this_thread::sleep_for(options_.peer_down_for * 2);
    d = client_.data()->GetStats();
    EXPECT_EQ(d.memory_probes, 0u);
    EXPECT_EQ(d.memory_peers_down, 1u);
    // TE's pause over: back at the next probe, with no read.
    mooncake::globalConfig().conn_pause_ttl_ms = 0;
    ASSERT_TRUE(master_.WaitFor(
        [&] { return client_.data()->GetStats().memory_peers_down == 0; }));
    EXPECT_EQ(client_.data()->GetStats().memory_peers_back, 1u);
    // The next read goes to TE, fails, and puts it down again.
    GetAll({"m0"}, false);
    d = client_.data()->GetStats();
    EXPECT_GT(d.transfer_bytes, moved);
    EXPECT_EQ(d.memory_peers_found_unreachable, 2u);
}

// A host down for no fault of its reads (a probe found it gone, say): its
// keys fail at once, other hosts' and this host's are read as ever; back,
// it is read again.
TEST_F(MemoryLeaseTest, OnlyTheHostDownFailsAtOnce) {
    std::vector<char> memory(4 * kMiB);
    const auto peer = PeerSegment(memory);
    master_.allocate_on = peer.id;
    for (int i = 0; i < 2; ++i) Fill(buf_ + i * kValue, kValue, 30 + i);
    const auto remote = Keys(2, "r");
    for (const auto& r : dummy_->Put(remote, Bufs(2), kValue)) {
        ASSERT_TRUE(r.has_value());
    }
    master_.allocate_on = master_.SegmentOf(client_.client_id());
    const auto here = Keys(2, "h");
    for (const auto& r : dummy_->Put(here, Bufs(2), kValue)) {
        ASSERT_TRUE(r.has_value());
    }
    master_.allocate_on.reset();
    mooncake::globalConfig().conn_pause_ttl_ms = 60000;  // held down
    client_.data()->MarkMemoryUnreachable(peer_->getLocalIpAndPort());
    auto got = dummy_->Get({"r0", "h0", "r1", "h1"}, Bufs(4, 4 * kMiB), kValue);
    EXPECT_FALSE(got[0].has_value());
    EXPECT_TRUE(got[1].has_value());
    EXPECT_FALSE(got[2].has_value());
    EXPECT_TRUE(got[3].has_value());
    mooncake::globalConfig().conn_pause_ttl_ms = 0;
    ASSERT_TRUE(master_.WaitFor(
        [&] { return client_.data()->GetStats().memory_peers_down == 0; }));
    got = dummy_->Get(remote, Bufs(2, 4 * kMiB), kValue);
    for (int i = 0; i < 2; ++i) {
        ASSERT_TRUE(got[i].has_value());
        EXPECT_TRUE(Same(buf_ + 4 * kMiB + i * kValue, kValue, 30 + i));
    }
    const std::string text = client_.RenderMetrics();
    EXPECT_EQ(Value(text, "mooncake_peer_lease_trips_total", {"of=\"memory\""}),
              1);
    EXPECT_EQ(
        Value(text, "mooncake_peer_lease_releases_total", {"of=\"memory\""}), 1);
    EXPECT_EQ(Value(text, "mooncake_peer_lease_refused_total",
                    {"of=\"memory\"", "op=\"get\""}),
              1);
    EXPECT_EQ(Value(text, "mooncake_peer_lease_refused_keys_total",
                    {"of=\"memory\"", "op=\"get\""}),
              2);
    EXPECT_EQ(Value(text, "mooncake_peer_lease_refused_total",
                    {"of=\"memory\"", "op=\"put\""}),
              0);
    EXPECT_EQ(Value(text, "mooncake_peer_lease_down", {"of=\"memory\""}), 0);
    EXPECT_EQ(Value(text, "mooncake_peer_lease_trips_total", {"of=\"disk\""}),
              0);
    peer_->unregisterLocalMemory(memory.data());
}

// Puts as gets: keys allocated on a host down fail at once and are
// revoked, given to no TE, while the rest of the batch is written; writes
// that fail in TE put the host down too.
TEST_F(MemoryLeaseTest, PutsToAHostDownFailAtOnce) {
    std::vector<char> memory(4 * kMiB);
    const auto peer = PeerSegment(memory);
    mooncake::globalConfig().conn_pause_ttl_ms = 60000;  // held down
    client_.data()->MarkMemoryUnreachable(peer_->getLocalIpAndPort());
    const uint64_t moved = client_.data()->GetStats().transfer_bytes;
    // Round robin: about half on the peer, half here.
    const auto keys = Keys(8, "p");
    for (int i = 0; i < 8; ++i) Fill(buf_ + i * kValue, kValue, 40 + i);
    const auto start = std::chrono::steady_clock::now();
    auto put = dummy_->Put(keys, Bufs(8), kValue);
    EXPECT_LT(std::chrono::steady_clock::now() - start, 200ms);
    size_t on_peer = 0;
    for (int i = 0; i < 8; ++i) {
        auto r = master_.ReplicaOf(keys[i]);
        if (!put[i]) {
            EXPECT_EQ(put[i].error(), ErrorCode::TRANSFER_FAIL);
            EXPECT_FALSE(r);  // revoked
            ++on_peer;
        } else {
            ASSERT_TRUE(r);
            EXPECT_NE(r->memory()->buffer_descriptor.transport_endpoint_,
                      peer_->getLocalIpAndPort());
        }
    }
    EXPECT_GT(on_peer, 0u);
    EXPECT_LT(on_peer, 8u);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.transfer_bytes, moved);  // nothing given to TE
    EXPECT_EQ(d.memory_writes_refused, 1u);
    EXPECT_EQ(d.memory_write_keys_refused, on_peer);
    EXPECT_EQ(master_.Count("BatchPutRevoke"), on_peer);  // a count a key
    const std::string text = client_.RenderMetrics();
    EXPECT_EQ(Value(text, "mooncake_peer_lease_refused_keys_total",
                    {"of=\"memory\"", "op=\"put\""}),
              static_cast<double>(on_peer));
    peer_->unregisterLocalMemory(memory.data());
}

TEST_F(MemoryLeaseTest, FailedWritesPutTheHostDown) {
    std::vector<char> memory(4 * kMiB);
    const auto peer = PeerSegment(memory, /*registered=*/false);
    master_.allocate_on = peer.id;
    for (const auto& r : dummy_->Put(Keys(2), Bufs(2), kValue)) {
        EXPECT_FALSE(r.has_value());
    }
    auto d = client_.data()->GetStats();
    EXPECT_EQ(d.memory_peers_found_unreachable, 1u);
    const uint64_t moved = d.transfer_bytes;
    mooncake::globalConfig().conn_pause_ttl_ms = 60000;  // held down
    for (const auto& r : dummy_->Put(Keys(2, "q"), Bufs(2), kValue)) {
        ASSERT_FALSE(r.has_value());
        EXPECT_EQ(r.error(), ErrorCode::TRANSFER_FAIL);
    }
    d = client_.data()->GetStats();
    EXPECT_EQ(d.transfer_bytes, moved);
    EXPECT_EQ(d.memory_write_keys_refused, 2u);
}

// No TE at the address (its handshake fails): down at once, the next get
// does not try the handshake again.
TEST_F(MemoryLeaseTest, AFailedHandshakePutsTheHostDown) {
    // A port nothing listens on.
    const int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t len = sizeof(addr);
    ASSERT_EQ(bind(fd, reinterpret_cast<sockaddr*>(&addr), len), 0);
    ASSERT_EQ(getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len), 0);
    close(fd);
    const std::string at = "127.0.0.1:" + std::to_string(ntohs(addr.sin_port));
    InMemoryAt("x0", at, 4096);
    GetAll({"x0"}, false);
    auto d = client_.data()->GetStats();
    EXPECT_EQ(d.memory_peers_found_unreachable, 1u);
    EXPECT_LT(GetAll({"x0"}, false), 100ms);
    // Probed, refused, renewed: still down past peer_down_for.
    std::this_thread::sleep_for(options_.peer_down_for * 2);
    d = client_.data()->GetStats();
    EXPECT_EQ(d.memory_peers_down, 1u);
    EXPECT_GE(d.memory_probes, 2u);
    EXPECT_EQ(d.memory_probes_answered, 0u);
    EXPECT_EQ(d.memory_peers_found_unreachable, 1u);
    // No get asks for it (a restarted engine listens elsewhere): forgotten
    // after peer_forget_after, its probes over.
    ASSERT_TRUE(master_.WaitFor(
        [&] { return client_.data()->GetStats().memory_peers_down == 0; }));
    d = client_.data()->GetStats();
    EXPECT_EQ(d.memory_peers_forgotten, 1u);
    EXPECT_EQ(d.memory_peers_back, 0u);
    std::this_thread::sleep_for(options_.peer_probe_every * 3);
    EXPECT_EQ(client_.data()->GetStats().memory_probes, d.memory_probes);
    // Asked for again: tried as a host up, found down again.
    GetAll({"x0"}, false);
    EXPECT_EQ(client_.data()->GetStats().memory_peers_found_unreachable, 2u);
}

TEST_F(MetricsTest, ReplicasInAnotherHostsMemory) {
    std::vector<char> memory(4 * kMiB);
    const auto peer = PeerSegment(memory);
    master_.allocate_on = peer.id;
    const auto keys = Keys(4);
    for (const auto& r : dummy_->Put(keys, Bufs(4), kValue)) {
        ASSERT_TRUE(r.has_value());
    }
    for (const auto& r : dummy_->Get(keys, Bufs(4, 4 * kMiB), kValue)) {
        ASSERT_TRUE(r.has_value());
    }
    const std::string text = client_.RenderMetrics();
    EXPECT_EQ(Value(text, "mooncake_client_get_keys_total",
                    {"source=\"memory_remote\""}),
              4);
    EXPECT_EQ(Value(text, "mooncake_transfer_batch_get_source_latency_count",
                    {"source=\"memory_remote\""}),
              1);
    EXPECT_EQ(Value(text, "mooncake_transfer_batch_get_source_latency_count",
                    {"source=\"memory_local\""}),
              0);
    EXPECT_EQ(Value(text, "mooncake_transfer_read_bytes"), 4 * kValue);
    EXPECT_EQ(Value(text, "mooncake_transfer_write_bytes"), 4 * kValue);
    peer_->unregisterLocalMemory(memory.data());
}

// Offload writes and this disk's reads, as 1.x's BatchOffload and
// BatchLoad; the disk tier's own; the client id kept across a restart.
TEST_F(DiskTierTest, Metrics) {
    ASSERT_TRUE(RescanDone(1));
    EXPECT_EQ(Value(client_.RenderMetrics(), "mooncake_client_id_reused"), 0);
    const auto keys = PutAndOffload(8);
    for (const auto& k : keys) master_.DropMemoryReplica(k);
    for (const auto& r : dummy_->Get(keys, Bufs(8, 4 * kMiB), kValue)) {
        ASSERT_TRUE(r.has_value());
    }
    const std::string text = client_.RenderMetrics();
    // Nothing evicted yet: the idle metrics at 0 already (they count in
    // rate() from the first eviction), the extremes not yet.
    EXPECT_EQ(Value(text, "mooncake_ssd_evicted_key_idle_seconds_count"), 0);
    EXPECT_EQ(Value(text, "mooncake_ssd_evicted_key_idle_seconds_bucket",
                    {"le=\"+Inf\""}),
              0);
    EXPECT_EQ(Value(text, "mooncake_ssd_evicted_keys_never_read_total"), 0);
    EXPECT_EQ(Value(text, "mooncake_ssd_evicted_keys_no_access_record_total"),
              0);
    EXPECT_EQ(Value(text, "mooncake_ssd_evicted_key_idle_max_seconds"), -1);
    EXPECT_EQ(Value(text, "mooncake_ssd_write_ops_total"), 8);
    EXPECT_EQ(Value(text, "mooncake_ssd_write_bytes_total"), 8 * kValue);
    EXPECT_GE(Value(text, "mooncake_ssd_write_latency_us_count"), 1);
    EXPECT_EQ(Value(text, "mooncake_ssd_read_ops_total"), 8);
    EXPECT_EQ(Value(text, "mooncake_ssd_read_bytes_total"), 8 * kValue);
    EXPECT_EQ(Value(text, "mooncake_ssd_read_latency_us_count"), 1);
    EXPECT_EQ(Value(text, "mooncake_client_get_keys_total",
                    {"source=\"ssd_local\""}),
              8);
    // The batch's part from this disk, its moves out of staging included:
    // at least the disk's own time.
    EXPECT_EQ(Value(text, "mooncake_transfer_batch_get_source_latency_count",
                    {"source=\"ssd_local\""}),
              1);
    EXPECT_GE(Value(text, "mooncake_transfer_batch_get_source_latency_sum",
                    {"source=\"ssd_local\""}),
              Value(text, "mooncake_ssd_read_latency_us_sum"));
    EXPECT_EQ(Value(text, "mooncake_ssd_registered"), 1);
    EXPECT_EQ(Value(text, "mooncake_ssd_offload_failures_total"), 0);
    EXPECT_EQ(Value(text, "mooncake_client_rpc_count",
                    {"rpc_name=\"NotifyOffloadSuccess\""}),
              Value(text, "mooncake_client_rpc_latency_count",
                    {"rpc_name=\"NotifyOffloadSuccess\""}));
    EXPECT_GE(Value(text, "mooncake_local_engine_disk_started_ops_total",
                    {"priority=\"p1\""}),
              1);
    EXPECT_GE(Value(text, "mooncake_local_engine_disk_queue_wait_us_count",
                    {"priority=\"p0\""}),
              8);
    // The values, and the reserved keys (the instance id ...).
    EXPECT_GT(Value(text, "mooncake_local_engine_objects"), 8);
    Restart();
    EXPECT_EQ(Value(client_.RenderMetrics(), "mooncake_client_id_reused"), 1);
}

TEST_F(RemoteDiskTest, Metrics) {
    const auto keys = OnOwnersDisk(20, "m");
    ExpectRead(keys);
    const std::string reader = client_.RenderMetrics();
    EXPECT_EQ(Value(reader, "mooncake_remote_ssd_read_batches_total",
                    {"mode=\"push\"", "result=\"ok\""}),
              1);
    EXPECT_EQ(Value(reader, "mooncake_remote_ssd_read_batches_total",
                    {"mode=\"pull\"", "result=\"ok\""}),
              0);
    EXPECT_EQ(Value(reader, "mooncake_remote_ssd_read_bytes_total"),
              20 * kValue);
    EXPECT_EQ(Value(reader, "mooncake_remote_ssd_read_latency_us_count"), 1);
    EXPECT_EQ(Value(reader, "mooncake_client_get_keys_total",
                    {"source=\"ssd_remote\""}),
              20);
    EXPECT_EQ(Value(reader, "mooncake_transfer_batch_get_source_latency_count",
                    {"source=\"ssd_remote\""}),
              1);
    EXPECT_GE(Value(reader, "mooncake_transfer_batch_get_source_latency_sum",
                    {"source=\"ssd_remote\""}),
              Value(reader, "mooncake_remote_ssd_read_latency_us_sum"));
    // v4: a 2.0 owner takes it (lm::kOffloadCapabilityPushOwnerDeadline),
    // its clock known (RemoteDiskTest::SetUp).
    EXPECT_EQ(Value(reader, "mooncake_client_peer_rpc_count",
                    {"rpc_name=\"batch_get_into_offload_object_v4\""}),
              1);
    EXPECT_EQ(Value(reader, "mooncake_client_peer_rpc_count",
                    {"rpc_name=\"batch_get_into_offload_object_v3\""}),
              -1);
    EXPECT_EQ(Value(reader, "mooncake_client_peer_rpc_count",
                    {"rpc_name=\"get_offload_capabilities\""}),
              1);
    EXPECT_EQ(Value(reader, "mooncake_remote_ssd_read_resends_total"), 0);
    const std::string owner = owner_.RenderMetrics();
    EXPECT_EQ(Value(owner, "mooncake_remote_ssd_serve_total",
                    {"mode=\"push\"", "result=\"ok\""}),
              1);
    // The reader's first push here: its memory's description fetched.
    EXPECT_EQ(Value(owner, "mooncake_remote_ssd_serve_refreshes_total"), 1);
    EXPECT_EQ(Value(owner, "mooncake_remote_ssd_serve_bytes_total",
                    {"mode=\"push\""}),
              20 * kValue);
    // Its disk read for the reader. The push is not a memory replica's
    // transfer (as 1.x, which counts those only), on either side.
    EXPECT_EQ(Value(owner, "mooncake_ssd_read_ops_total"), 20);
    EXPECT_EQ(Value(owner, "mooncake_transfer_write_bytes"), 0);
    EXPECT_EQ(Value(reader, "mooncake_transfer_read_bytes"), 0);
    EXPECT_EQ(Value(owner, "mooncake_staging_bytes"), 8 * kMiB);
    EXPECT_EQ(Value(owner, "mooncake_staging_free_bytes"), 8 * kMiB);
    EXPECT_EQ(Value(owner, "mooncake_staging_waiters"), 0);
}

// ------------------------------------------------------- several masters

// Two masters (master-router.md 6): the root A, this client's home, on a
// fake etcd, and B, given in the vnode table as host:port; vnodes below
// 2048 are A's. B allocates in a peer host's memory.
class MultiMasterTest : public DataPathTest {
   protected:
    void Configure(RealClient::Options& o) override {
        ASSERT_TRUE(etcd_.started());
        ASSERT_TRUE(other_.Start());
        etcd_.Put("mooncake-store/A/master_view", master_.address());
        etcd_.Put("mooncake-store/A/vnode_table", TableJson(split_));
        o.master_server_address = etcd_.address();
        o.cluster_id = "A";
    }
    void TearDown() override {
        DataPathTest::TearDown();
        other_.Stop();
        if (!memory_.empty()) peer_->unregisterLocalMemory(memory_.data());
    }
    // B listed in both; its range left out when it has no vnode (an empty
    // one is not a table master-router takes).
    std::string TableJson(int split) {
        return "{\"version\":1,\"masters\":{\"A\":\"" + etcd_.address() +
               "\",\"B\":\"" + other_.address() +
               "\"},\"vnodes\":[{\"from\":0,\"to\":" +
               std::to_string(split - 1) + ",\"master\":\"A\"}" +
               (split < 4096 ? ",{\"from\":" + std::to_string(split) +
                                   ",\"to\":4095,\"master\":\"B\"}"
                             : std::string()) +
               "]}";
    }
    // B's segment: another host's memory.
    void GiveBASegment() {
        memory_.resize(4 * kMiB);
        ASSERT_EQ(peer_->registerLocalMemory(memory_.data(), memory_.size(),
                                             kWildcardLocation, true, true),
                  0);
        other_.AddSegment(
            lm::Segment{.id = lm::NewUuid(),
                        .name = "peer-b",
                        .base = reinterpret_cast<uintptr_t>(memory_.data()),
                        .size = memory_.size(),
                        .te_endpoint = peer_->getLocalIpAndPort(),
                        .protocol = "tcp",
                        .host_id = ""});
    }
    static bool OnA(const std::string& key) {
        return master_router::VnodeOf(key) < 2048;
    }

    int split_ = 2048;
    testing::FakeEtcd etcd_;
    FakeMaster other_;
    std::vector<char> memory_;
};

// Each sample line's label names, unique: Prometheus refuses the whole
// scrape for one name twice (the router's per-cluster samples once carried
// cluster_id, which every sample has when the client has a cluster id).
// Empty: none twice; else the first line with one.
std::string ALabelTwice(const std::string& text) {
    std::istringstream lines(text);
    std::string line;
    while (std::getline(lines, line)) {
        if (line.empty() || line[0] == '#') continue;
        const size_t open = line.find('{');
        if (open == std::string::npos) continue;
        const size_t close = line.find('}', open);
        std::set<std::string> names;
        size_t at = open + 1;
        while (at < close) {
            const size_t eq = line.find('=', at);
            if (eq == std::string::npos || eq > close) break;
            if (!names.insert(line.substr(at, eq - at)).second) return line;
            // Past the quoted value (escapes: \" inside).
            size_t end = eq + 2;
            while (end < close &&
                   !(line[end] == '"' && line[end - 1] != '\\')) {
                ++end;
            }
            at = end + 2;  // past '"' and ','
        }
    }
    return "";
}

// With a cluster id (every sample labelled with it) and two clusters in
// the table: every line a sample Prometheus takes.
TEST_F(MultiMasterTest, EveryMetricHasEachLabelOnce) {
    const std::string text = client_.RenderMetrics();
    ASSERT_NE(text.find("cluster_id=\"A\""), std::string::npos);
    ASSERT_NE(text.find("master_cluster_id=\"B\""), std::string::npos);
    EXPECT_EQ(ALabelTwice(text), "");
    EXPECT_NE(ALabelTwice("m{a=\"1\",a=\"2\"} 1\n"), "");
    EXPECT_EQ(ALabelTwice("m{a=\"x,b=\\\"y\",b=\"2\"} 1\n"), "");
}

// A's leader gone silent with calls in flight: they fail as soon as
// master-router tells of its new leader, not at their timeout (10 s), and
// the next ones go to the new one.
TEST_F(MultiMasterTest, CallsInFlightToAFrozenLeaderFailAtOnce) {
    std::vector<std::string> on_a;
    for (const auto& k : Keys(64, "fz")) {
        if (OnA(k)) on_a.push_back(k);
    }
    ASSERT_GE(on_a.size(), 4u);
    on_a.resize(4);
    master_.frozen = true;
    auto put = std::async(std::launch::async,
                          [&] { return dummy_->Put(on_a, Bufs(4), kValue); });
    ASSERT_TRUE(master_.WaitFor([&] { return master_.held.load() > 0; }, 3s));
    std::this_thread::sleep_for(100ms);  // the put's start held too
    const auto start = std::chrono::steady_clock::now();
    etcd_.Delete("mooncake-store/A/master_view");
    etcd_.Put("mooncake-store/A/master_view", other_.address());
    ASSERT_EQ(put.wait_for(2s), std::future_status::ready);
    EXPECT_LT(std::chrono::steady_clock::now() - start, 1s);
    for (const auto& r : put.get()) {
        ASSERT_FALSE(r.has_value());
        EXPECT_EQ(r.error(), ErrorCode::RPC_FAIL);
    }
    // Wait for the session to remount this host's segment on the new leader.
    ASSERT_TRUE(
        other_.WaitFor([&] { return other_.Count("ReMountSegment") > 0; }));
    // The next ones, at the new leader.
    for (const auto& r : dummy_->Put(on_a, Bufs(4), kValue)) {
        EXPECT_TRUE(r.has_value()) << toString(r.error());
    }
    EXPECT_TRUE(other_.ReplicaOf(on_a[0]).has_value());
    master_.frozen = false;
}

// A's new leader not listening yet, as 1.x's Simple HA leader for a moment
// after it put its master_view (~250 ms in the test env, 2026-11-19): its
// calls wait for it rather than fail (for kMasterRetryAfter after a
// connection refused).
TEST_F(MultiMasterTest, ANewLeaderNotListeningYetIsWaitedFor) {
    std::vector<std::string> on_a;
    for (const auto& k : Keys(64, "nl")) {
        if (OnA(k)) on_a.push_back(k);
    }
    ASSERT_GE(on_a.size(), 4u);
    on_a.resize(4);
    FakeMaster third;
    ASSERT_TRUE(third.Start());
    const std::string address = third.address();
    const auto port = static_cast<unsigned short>(
        std::stoi(address.substr(address.rfind(':') + 1)));
    third.Stop();
    etcd_.Put("mooncake-store/A/master_view", address);
    ASSERT_TRUE(master_.WaitFor([&] {
        auto route = client_.router()->Get("A");
        return route && route->leader == address;
    }));
    auto listening = std::async(std::launch::async, [&] {
        std::this_thread::sleep_for(300ms);
        return third.Start(port);
    });
    const auto start = std::chrono::steady_clock::now();
    const auto found =
        dummy_->Call<&mooncake::RealClient::batchIsExist_internal>(on_a);
    EXPECT_GE(std::chrono::steady_clock::now() - start, 250ms);
    ASSERT_TRUE(listening.get());
    ASSERT_EQ(found.size(), on_a.size());
    for (const auto& r : found) {
        ASSERT_TRUE(r.has_value()) << toString(r.error());
        EXPECT_FALSE(*r);
    }
    EXPECT_EQ(client_.data()->GetStats().keys_without_master, 0u);
}

TEST_F(MultiMasterTest, EachKeyGoesToItsVnodesMaster) {
    GiveBASegment();
    const auto keys = Keys(32);
    size_t on_a = 0;
    for (const auto& k : keys) on_a += OnA(k);
    ASSERT_GT(on_a, 0u);
    ASSERT_LT(on_a, keys.size());
    for (int i = 0; i < 32; ++i) Fill(buf_ + i * kValue, kValue, i);
    for (const auto& r : dummy_->Put(keys, Bufs(32), kValue)) {
        EXPECT_TRUE(r.has_value());
    }
    // Each key on its own master only, started and ended there.
    for (const auto& k : keys) {
        EXPECT_EQ(master_.ReplicaOf(k).has_value(), OnA(k)) << k;
        EXPECT_EQ(other_.ReplicaOf(k).has_value(), !OnA(k)) << k;
    }
    EXPECT_EQ(master_.Count("BatchPutEnd"), on_a);
    EXPECT_EQ(other_.Count("BatchPutEnd"), keys.size() - on_a);
    // Read back from both, in order.
    auto got = dummy_->Get(keys, Bufs(32, 4 * kMiB), kValue);
    for (int i = 0; i < 32; ++i) {
        ASSERT_TRUE(got[i].has_value()) << keys[i];
        EXPECT_TRUE(Same(buf_ + 4 * kMiB + i * kValue, kValue, i)) << keys[i];
    }
    std::vector<std::string> asked = keys;
    asked.push_back("absent");
    auto exist =
        dummy_->Call<&mooncake::RealClient::batchIsExist_internal>(asked);
    ASSERT_EQ(exist.size(), asked.size());
    for (size_t i = 0; i < keys.size(); ++i) EXPECT_TRUE(*exist[i]) << keys[i];
    EXPECT_FALSE(*exist.back());
    // RemoveAll on every master: the objects of both.
    auto removed =
        dummy_->Call<&mooncake::RealClient::removeAll_internal>(false);
    ASSERT_TRUE(removed.has_value());
    EXPECT_EQ(*removed, static_cast<int64_t>(keys.size()));
    EXPECT_FALSE(other_.ReplicaOf(keys[on_a == 0 ? 0 : 1]).has_value());
    const auto stats = client_.data()->GetStats();
    EXPECT_GE(stats.split_batches, 3u);  // the put, the get, the exist
    EXPECT_EQ(stats.keys_without_master, 0u);
}

// A batch of one key (sorted on the IO thread) and one of many (on a
// worker) split alike; the get of one key alone goes to its master only.
TEST_F(MultiMasterTest, SmallAndBigBatchesSplitAlike) {
    GiveBASegment();
    const auto keys = Keys(64, "big");
    for (const auto& r : dummy_->Put(keys, Bufs(64), kValue / 4)) {
        EXPECT_TRUE(r.has_value());
    }
    for (const auto& k : keys) {
        EXPECT_EQ(other_.ReplicaOf(k).has_value(), !OnA(k)) << k;
    }
    std::string on_b;
    for (const auto& k : keys) {
        if (!OnA(k)) on_b = k;
    }
    ASSERT_FALSE(on_b.empty());
    const size_t a_gets = master_.Count("BatchGetReplicaList");
    auto got = dummy_->Get({on_b}, Bufs(1, 4 * kMiB), kValue / 4);
    ASSERT_TRUE(got[0].has_value());
    EXPECT_EQ(master_.Count("BatchGetReplicaList"), a_gets);
}

// B gone: its keys fail at once, A's go on.
TEST_F(MultiMasterTest, AMasterGoneFailsOnlyItsKeys) {
    other_.Stop();
    const auto keys = Keys(32);
    auto put = dummy_->Put(keys, Bufs(32), kValue);
    size_t failed = 0;
    for (size_t i = 0; i < keys.size(); ++i) {
        EXPECT_EQ(put[i].has_value(), OnA(keys[i])) << keys[i];
        if (!put[i]) {
            EXPECT_EQ(put[i].error(), ErrorCode::RPC_FAIL);
            ++failed;
        }
    }
    EXPECT_EQ(client_.data()->GetStats().keys_without_master, failed);
    // Within kMasterRetryAfter: not connected to again, failed at once.
    const auto start = std::chrono::steady_clock::now();
    auto again = dummy_->Get(keys, Bufs(32, 4 * kMiB), kValue);
    EXPECT_LT(std::chrono::steady_clock::now() - start, 500ms);
    for (size_t i = 0; i < keys.size(); ++i) {
        EXPECT_EQ(again[i].has_value(), OnA(keys[i])) << keys[i];
    }
    // RemoveAll: A's removed, the error told.
    auto removed =
        dummy_->Call<&mooncake::RealClient::removeAll_internal>(false);
    EXPECT_FALSE(removed.has_value());
    EXPECT_FALSE(master_.ReplicaOf(keys[0]).has_value());
}

// ------------------------------------------------ a scaling's transition

// B's vnodes moved to A (master-router.md 3.2): the table names B as their
// previous cluster. What B has is read there when A does not have it, A
// asked first; puts go to A only; A's own keys never go to B.
class TransitionTest : public MultiMasterTest {
   protected:
    // Every vnode on A; B's former ones with previous B.
    std::string Moved() {
        return "{\"version\":2,\"masters\":{\"A\":\"" + etcd_.address() +
               "\",\"B\":\"" + other_.address() +
               "\"},\"vnodes\":[{\"from\":0,\"to\":2047,\"master\":\"A\"},"
               "{\"from\":2048,\"to\":4095,\"master\":\"A\",\"previous\":"
               "\"B\"}]}";
    }
    // Keys written under the first table (split at 2048), then the
    // transition taken.
    std::vector<std::string> WrittenThenMoved(int n) {
        GiveBASegment();
        auto keys = Keys(n, "mv");
        for (int i = 0; i < n; ++i) Fill(buf_ + i * kValue, kValue, i);
        for (const auto& r : dummy_->Put(keys, Bufs(n), kValue)) {
            EXPECT_TRUE(r.has_value());
        }
        etcd_.Put("mooncake-store/A/vnode_table", Moved());
        EXPECT_TRUE(master_.WaitFor(
            [&] { return client_.router()->GetStats().table_version == 2; }));
        return keys;
    }
};

TEST_F(TransitionTest, WhatTheOldClusterHasIsReadThere) {
    const auto keys = WrittenThenMoved(32);
    size_t on_b = 0;
    for (const auto& k : keys) on_b += !OnA(k);
    ASSERT_GT(on_b, 0u);
    ASSERT_LT(on_b, keys.size());
    // Every key read back, byte for byte, in order.
    auto got = dummy_->Get(keys, Bufs(32, 4 * kMiB), kValue);
    for (int i = 0; i < 32; ++i) {
        ASSERT_TRUE(got[i].has_value()) << keys[i];
        EXPECT_TRUE(Same(buf_ + 4 * kMiB + i * kValue, kValue, i)) << keys[i];
    }
    auto exist = dummy_->Call<&mooncake::RealClient::batchIsExist_internal>(
        std::vector<std::string>(keys));
    for (size_t i = 0; i < keys.size(); ++i) EXPECT_TRUE(*exist[i]) << keys[i];
    auto d = client_.data()->GetStats();
    EXPECT_EQ(d.previous_lookups, 2 * on_b);  // the get, the exist
    EXPECT_EQ(d.previous_hits, 2 * on_b);
    EXPECT_EQ(d.previous_failures, 0u);
    using Op = DataPath::PreviousOp;
    for (Op op : {Op::kGet, Op::kExist}) {
        const auto& p = d.previous_by_op[static_cast<size_t>(op)];
        EXPECT_EQ(p.lookups, on_b) << DataPath::ToString(op);
        EXPECT_EQ(p.hits, on_b) << DataPath::ToString(op);
    }
    EXPECT_EQ(d.previous_by_op[static_cast<size_t>(Op::kSize)].lookups, 0u);
    // Read from there: of the gets' hits.
    EXPECT_EQ(d.get_keys_from_previous, on_b);
    EXPECT_EQ(d.split_batches, 1u);  // the first put only: all on A now
    const std::string text = client_.RenderMetrics();
    EXPECT_EQ(Value(text, "mooncake_client_previous_hits_total", {"op=\"get\""}),
              on_b);
    EXPECT_EQ(Value(text, "mooncake_client_previous_hits_total", {"op=\"exist\""}),
              on_b);
    EXPECT_EQ(Value(text, "mooncake_client_previous_lookups_total", {"op=\"size\""}),
              0);
    EXPECT_EQ(Value(text, "mooncake_client_get_keys_from_previous_total"), on_b);
    EXPECT_EQ(Value(text, "mooncake_client_get_keys_total", {"source=\"miss\""}),
              0);
}

TEST_F(TransitionTest, NewWritesGoToTheNewClusterAndAreReadThere) {
    const auto old = WrittenThenMoved(32);
    auto keys = Keys(32, "nw");
    std::vector<std::string> moving;
    for (const auto& k : keys) {
        if (!OnA(k)) moving.push_back(k);
    }
    ASSERT_GE(moving.size(), 2u);
    for (const auto& r : dummy_->Put(moving, Bufs(moving.size()), kValue)) {
        EXPECT_TRUE(r.has_value());
    }
    for (const auto& k : moving) {
        EXPECT_TRUE(master_.ReplicaOf(k).has_value()) << k;
        EXPECT_FALSE(other_.ReplicaOf(k).has_value()) << k;
    }
    // Found at A: B not asked.
    const size_t b_lists = other_.Count("BatchGetReplicaList");
    auto got = dummy_->Get(moving, Bufs(moving.size(), 4 * kMiB), kValue);
    for (const auto& r : got) EXPECT_TRUE(r.has_value());
    EXPECT_EQ(other_.Count("BatchGetReplicaList"), b_lists);
    // A key nowhere: asked at both, a miss.
    auto absent =
        dummy_->Get({moving[0] + "-absent"}, Bufs(1, 4 * kMiB), kValue);
    if (!OnA(moving[0] + "-absent")) {
        EXPECT_EQ(other_.Count("BatchGetReplicaList"), b_lists + 1);
    }
    ASSERT_FALSE(absent[0].has_value());
    EXPECT_EQ(absent[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    // RemoveAll goes to B as well: it is in the table.
    std::string on_b;
    for (const auto& k : old) {
        if (!OnA(k)) on_b = k;
    }
    ASSERT_TRUE(other_.ReplicaOf(on_b).has_value());
    auto removed =
        dummy_->Call<&mooncake::RealClient::removeAll_internal>(false);
    ASSERT_TRUE(removed.has_value());
    EXPECT_FALSE(other_.ReplicaOf(on_b).has_value());
    EXPECT_FALSE(master_.ReplicaOf(moving[0]).has_value());
}

// The old cluster gone during the transition: its keys are misses, not
// errors, at once; the new cluster's go on.
TEST_F(TransitionTest, TheOldClusterGoneMakesMissesNotErrors) {
    const auto keys = WrittenThenMoved(32);
    other_.Stop();
    const auto start = std::chrono::steady_clock::now();
    auto got = dummy_->Get(keys, Bufs(32, 4 * kMiB), kValue);
    EXPECT_LT(std::chrono::steady_clock::now() - start, 2s);
    size_t missed = 0;
    for (size_t i = 0; i < keys.size(); ++i) {
        if (OnA(keys[i])) {
            EXPECT_TRUE(got[i].has_value()) << keys[i];
            continue;
        }
        ASSERT_FALSE(got[i].has_value()) << keys[i];
        EXPECT_EQ(got[i].error(), ErrorCode::OBJECT_NOT_FOUND) << keys[i];
        ++missed;
    }
    auto exist = dummy_->Call<&mooncake::RealClient::batchIsExist_internal>(
        std::vector<std::string>(keys));
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_TRUE(exist[i].has_value()) << keys[i];
        EXPECT_EQ(*exist[i], OnA(keys[i])) << keys[i];
    }
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.previous_failures, 2 * missed);
    EXPECT_EQ(d.previous_hits, 0u);
}

// Every vnode on the home master, though two are listed: nothing split,
// nothing asked of B.
class OneOfTwoMastersTest : public MultiMasterTest {
   protected:
    void Configure(RealClient::Options& o) override {
        split_ = 4096;
        MultiMasterTest::Configure(o);
    }
};

TEST_F(OneOfTwoMastersTest, NothingIsSplit) {
    const auto keys = Keys(32);
    for (const auto& r : dummy_->Put(keys, Bufs(32), kValue)) {
        EXPECT_TRUE(r.has_value());
    }
    for (const auto& k : keys) EXPECT_TRUE(master_.ReplicaOf(k).has_value());
    EXPECT_EQ(other_.Count("BatchPutStart"), 0u);
    EXPECT_EQ(client_.data()->GetStats().split_batches, 0u);
}

// ------------------------------------------------- cross-host replicas
// mooncake-2.0/cross-host-replica.md: a put given two memory replicas on two
// hosts (the master's mem2_ssd2) commits those written (4.3); a get passes
// over a replica whose owner is lost (4.2); a read of another host's disk
// that fails, or with pulls is slow, is read from another replica (4.4).

lm::ReplicaDescriptor DiskReplicaAt(const std::string& endpoint,
                                    uint64_t id = 900) {
    return lm::ReplicaDescriptor{
        .id = id,
        .descriptor_variant =
            lm::LocalDiskDescriptor{.client_id = {7, 7},
                                    .object_size = kValue,
                                    .transport_endpoint = endpoint},
        .status = lm::ReplicaStatus::COMPLETE};
}

// 4.3: puts with a second replica on another host.
class CrossHostPutTest : public MemoryLeaseTest {
   protected:
    lm::Uuid ThisHost() { return *master_.SegmentOf(client_.client_id()); }
    // Puts `n` keys, each OK; their values seeded 20 + i.
    std::vector<std::string> PutAll(int n, const std::string& p) {
        const auto keys = Keys(n, p);
        for (int i = 0; i < n; ++i) Fill(buf_ + i * kValue, kValue, 20 + i);
        for (const auto& r : dummy_->Put(keys, Bufs(n), kValue)) {
            EXPECT_TRUE(r.has_value()) << (r ? "" : toString(r.error()));
        }
        return keys;
    }
    void ExpectGet(const std::vector<std::string>& keys) {
        const int n = static_cast<int>(keys.size());
        auto got = dummy_->Get(keys, Bufs(n, 4 * kMiB), kValue);
        for (int i = 0; i < n; ++i) {
            ASSERT_TRUE(got[i].has_value()) << toString(got[i].error());
            EXPECT_TRUE(Same(buf_ + 4 * kMiB + i * kValue, kValue, 20 + i));
        }
    }
};

TEST_F(CrossHostPutTest, BothReplicasAreWrittenAndCommitted) {
    std::vector<char> memory(4 * kMiB);
    const auto peer = PeerSegment(memory);
    master_.allocate_on = ThisHost();
    master_.second_on = peer.id;
    const auto keys = PutAll(2, "both");
    ASSERT_TRUE(master_.last_outcome);
    EXPECT_EQ(master_.last_outcome->succeeded.size(), 2u);
    EXPECT_TRUE(master_.last_outcome->failed.empty());
    // The last key's outcome names both of its replicas.
    EXPECT_EQ(std::set<uint64_t>(master_.last_outcome->succeeded.begin(),
                                 master_.last_outcome->succeeded.end()),
              (std::set<uint64_t>{master_.ReplicaOf(keys[1])->id,
                                  master_.SecondReplicaOf(keys[1])->id}));
    for (int i = 0; i < 2; ++i) {
        const auto second = master_.SecondReplicaOf(keys[i]);
        ASSERT_TRUE(second);
        EXPECT_TRUE(
            Same(reinterpret_cast<char*>(
                     second->memory()->buffer_descriptor.buffer_address_),
                 kValue, 20 + i));
    }
    EXPECT_EQ(client_.data()->GetStats().partial_puts, 0u);
    ExpectGet(keys);
    peer_->unregisterLocalMemory(memory.data());
}

TEST_F(CrossHostPutTest, ASecondReplicaFailingLeavesTheFirst) {
    std::vector<char> memory(4 * kMiB);
    const auto peer = PeerSegment(memory, /*registered=*/false);
    master_.allocate_on = ThisHost();
    master_.second_on = peer.id;
    const auto keys = PutAll(2, "second");
    ASSERT_TRUE(master_.last_outcome);
    EXPECT_EQ(master_.last_outcome->succeeded.size(), 1u);
    EXPECT_EQ(master_.last_outcome->failed.size(), 1u);
    // The one written is the one kept: this host's.
    EXPECT_EQ(master_.last_outcome->succeeded[0],
              master_.ReplicaOf(keys[1])->id);
    EXPECT_NE(master_.last_outcome->failed[0], master_.ReplicaOf(keys[1])->id);
    for (const auto& k : keys) {
        EXPECT_FALSE(master_.SecondReplicaOf(k));
        EXPECT_EQ(master_.ReplicaOf(k)
                      ->memory()
                      ->buffer_descriptor.transport_endpoint_,
                  client_.memory()->local()->te_endpoint);
    }
    EXPECT_EQ(client_.data()->GetStats().partial_puts, 2u);
    EXPECT_EQ(master_.Count("BatchPutRevoke"), 0u);
    ExpectGet(keys);
}

TEST_F(CrossHostPutTest, AFirstReplicaFailingLeavesTheSecond) {
    std::vector<char> memory(4 * kMiB);
    const auto peer = PeerSegment(memory, /*registered=*/false);
    master_.allocate_on = peer.id;
    master_.second_on = ThisHost();
    const auto keys = PutAll(2, "first");
    for (const auto& k : keys) {
        EXPECT_EQ(master_.ReplicaOf(k)
                      ->memory()
                      ->buffer_descriptor.transport_endpoint_,
                  client_.memory()->local()->te_endpoint);
    }
    EXPECT_EQ(client_.data()->GetStats().partial_puts, 2u);
    ExpectGet(keys);
}

// A host whose memory is down: its replica fails at once, not given to TE,
// and the put is committed with the other.
TEST_F(CrossHostPutTest, AReplicaOnAHostDownIsNotWaitedFor) {
    std::vector<char> memory(4 * kMiB);
    const auto peer = PeerSegment(memory);
    mooncake::globalConfig().conn_pause_ttl_ms = 60000;  // held down
    client_.data()->MarkMemoryUnreachable(peer.te_endpoint);
    master_.allocate_on = ThisHost();
    master_.second_on = peer.id;
    const auto start = std::chrono::steady_clock::now();
    const auto keys = PutAll(2, "down");
    EXPECT_LT(std::chrono::steady_clock::now() - start, 500ms);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.memory_write_keys_refused, 2u);
    EXPECT_EQ(d.transfer_bytes, 0u);
    EXPECT_EQ(d.partial_puts, 2u);
    ExpectGet(keys);
    peer_->unregisterLocalMemory(memory.data());
}

TEST_F(CrossHostPutTest, BothFailingRevokesThePut) {
    std::vector<char> a(4 * kMiB), b(4 * kMiB);
    master_.allocate_on = PeerSegment(a, /*registered=*/false).id;
    master_.second_on = PeerSegment(b, /*registered=*/false).id;
    for (const auto& r : dummy_->Put(Keys(2, "none"), Bufs(2), kValue)) {
        ASSERT_FALSE(r.has_value());
        EXPECT_EQ(r.error(), ErrorCode::TRANSFER_FAIL);
    }
    EXPECT_EQ(master_.Count("BatchPutRevoke"), 2u);
    EXPECT_EQ(master_.Count("BatchPutEnd"), 0u);
}

// As 1.x: a PutEnd the master refuses fails the put; it is not revoked.
TEST_F(CrossHostPutTest, APutEndRefusedFailsThePut) {
    std::vector<char> memory(4 * kMiB);
    const auto peer = PeerSegment(memory);
    master_.allocate_on = ThisHost();
    master_.second_on = peer.id;
    master_.put_end_error = ErrorCode::INVALID_PARAMS;
    for (const auto& r : dummy_->Put(Keys(2, "end"), Bufs(2), kValue)) {
        ASSERT_FALSE(r.has_value());
        EXPECT_EQ(r.error(), ErrorCode::INVALID_PARAMS);
    }
    EXPECT_EQ(master_.Count("BatchPutRevoke"), 0u);
    peer_->unregisterLocalMemory(memory.data());
}

// One replica, as before: written or failed whole, no outcome sent.
TEST_F(CrossHostPutTest, APutOfOneReplicaSendsNoOutcome) {
    master_.allocate_on = ThisHost();
    PutAll(2, "one");
    EXPECT_FALSE(master_.last_outcome);
    EXPECT_EQ(master_.Count("BatchPutEnd"), 2u);
}

// 4.2: this host's copy is read as ever while the other host is lost or
// down; nothing is chosen again for the other's fault.
TEST_F(CrossHostPutTest, ThisHostsCopyIsReadWhileTheOtherHostIsDown) {
    std::vector<char> memory(4 * kMiB);
    const auto peer = PeerSegment(memory);
    master_.allocate_on = peer.id;  // listed first: the other host's
    master_.second_on = ThisHost();
    const auto keys = PutAll(2, "mine");
    master_.heartbeats = true;
    master_.SetHeartbeatLost(peer.te_endpoint, 4000);
    mooncake::globalConfig().conn_pause_ttl_ms = 60000;  // held down
    client_.data()->MarkMemoryUnreachable(peer.te_endpoint);
    const uint64_t moved = client_.data()->GetStats().transfer_bytes;
    ExpectGet(keys);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.replicas_reselected, 0u);
    EXPECT_EQ(d.memory_reads_refused, 0u);
    EXPECT_EQ(d.transfer_bytes, moved);  // copied here, not through TE
    peer_->unregisterLocalMemory(memory.data());
}

// 4.2, memory: a replica in another host's memory, its owner lost by the
// master or its memory down, passed over for this host's disk.
class ReplicaChoiceTest : public DiskTierTest {
   protected:
    void TearDown() override {
        mooncake::globalConfig().conn_pause_ttl_ms = saved_pause_;
        DiskTierTest::TearDown();
    }
    // `n` keys on this host's disk (seeded 40 + i), each also in
    // `memory` at the peer (seeded 90 + i), listed first.
    std::vector<std::string> OnDiskAndPeerMemory(int n,
                                                 std::vector<char>& memory) {
        EXPECT_EQ(peer_->registerLocalMemory(memory.data(), memory.size(),
                                             kWildcardLocation, true, true),
                  0);
        const auto keys = PutAndOffload(n, "c");
        for (int i = 0; i < n; ++i) {
            master_.DropMemoryReplica(keys[i]);
            char* at = memory.data() + i * kValue;
            Fill(at, kValue, 90 + i);
            master_.AddReplicaBefore(
                keys[i], lm::ReplicaDescriptor{
                             .id = 800u + i,
                             .descriptor_variant =
                                 lm::MemoryDescriptor{
                                     .buffer_descriptor =
                                         {.size_ = kValue,
                                          .buffer_address_ =
                                              reinterpret_cast<uintptr_t>(at),
                                          .protocol_ = "tcp",
                                          .transport_endpoint_ =
                                              peer_->getLocalIpAndPort()}},
                             .status = lm::ReplicaStatus::COMPLETE});
        }
        return keys;
    }
    // Reads `keys`: each seeded `seed` + i.
    void ExpectRead(const std::vector<std::string>& keys, int seed) {
        const int n = static_cast<int>(keys.size());
        std::memset(buf_ + 4 * kMiB, 0, n * kValue);
        auto got = dummy_->Get(keys, Bufs(n, 4 * kMiB), kValue);
        for (int i = 0; i < n; ++i) {
            ASSERT_TRUE(got[i].has_value()) << toString(got[i].error());
            EXPECT_TRUE(Same(buf_ + 4 * kMiB + i * kValue, kValue, seed + i))
                << i;
        }
    }
    const int saved_pause_ = mooncake::globalConfig().conn_pause_ttl_ms;
};

TEST_F(ReplicaChoiceTest, AMemoryReplicaWhoseOwnerIsLostIsPassedOver) {
    ASSERT_TRUE(RescanDone(1));
    std::vector<char> memory(4 * kMiB);
    const auto keys = OnDiskAndPeerMemory(2, memory);
    ExpectRead(keys, 90);  // the peer's memory first, as 1.x
    EXPECT_EQ(client_.data()->GetStats().replicas_reselected, 0u);
    // Lost by the master: this host's disk.
    master_.heartbeats = true;
    master_.SetHeartbeatLost(peer_->getLocalIpAndPort(), 4000);
    ExpectRead(keys, 40);
    EXPECT_EQ(client_.data()->GetStats().replicas_reselected, 2u);
    // Online again: its memory again.
    master_.SetHeartbeatLost(peer_->getLocalIpAndPort(), 0);
    ExpectRead(keys, 90);
    EXPECT_EQ(client_.data()->GetStats().replicas_reselected, 2u);
    peer_->unregisterLocalMemory(memory.data());
}

TEST_F(ReplicaChoiceTest, AMemoryReplicaOnAHostDownIsPassedOver) {
    ASSERT_TRUE(RescanDone(1));
    std::vector<char> memory(4 * kMiB);
    const auto keys = OnDiskAndPeerMemory(2, memory);
    mooncake::globalConfig().conn_pause_ttl_ms = 60000;  // held down
    client_.data()->MarkMemoryUnreachable(peer_->getLocalIpAndPort());
    ExpectRead(keys, 40);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.replicas_reselected, 2u);
    // Passed over, not refused: no request went to it.
    EXPECT_EQ(d.memory_reads_refused, 0u);
    EXPECT_EQ(d.memory_read_keys_refused, 0u);
    peer_->unregisterLocalMemory(memory.data());
}

// None will do: the one there is, read.
TEST_F(ReplicaChoiceTest, ALostOwnersOnlyReplicaIsStillRead) {
    std::vector<char> memory(4 * kMiB);
    const auto peer = PeerSegment(memory);
    master_.allocate_on = peer.id;
    const auto keys = Keys(2, "only");
    for (int i = 0; i < 2; ++i) Fill(buf_ + i * kValue, kValue, 40 + i);
    for (const auto& r : dummy_->Put(keys, Bufs(2), kValue)) {
        ASSERT_TRUE(r.has_value());
    }
    master_.heartbeats = true;
    master_.SetHeartbeatLost(peer.te_endpoint, 4000);
    ExpectRead(keys, 40);
    EXPECT_EQ(client_.data()->GetStats().replicas_reselected, 0u);
    peer_->unregisterLocalMemory(memory.data());
}

// 4.2, disk: another host's disk replica listed first, its owner lost or
// its real client down, passed over for the next host's.
class DiskReplicaChoiceTest : public RemoteDiskTest {
   protected:
    void Configure(RealClient::Options& o) override {
        RemoteDiskTest::Configure(o);
        o.backup_read = false;  // only the choice
    }
    const std::string gone_ = "127.0.0.1:1";
};

TEST_F(DiskReplicaChoiceTest, AnOwnerLostByTheMasterIsPassedOver) {
    const auto keys = OnOwnersDisk(3, "lost");
    for (const auto& k : keys)
        master_.AddReplicaBefore(k, DiskReplicaAt(gone_));
    master_.heartbeats = true;
    master_.SetHeartbeatLost(gone_, 5000);
    ExpectRead(keys);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.replicas_reselected, 3u);
    EXPECT_EQ(d.peer_calls_refused, 0u);
}

TEST_F(DiskReplicaChoiceTest, AnOwnerDownIsPassedOverAndNotAsked) {
    const auto keys = OnOwnersDisk(3, "down");
    for (const auto& k : keys)
        master_.AddReplicaBefore(k, DiskReplicaAt(gone_));
    client_.data()->MarkUnreachable(gone_);
    ExpectRead(keys);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.replicas_reselected, 3u);
    EXPECT_EQ(d.peer_calls_refused, 0u);  // passed over, not refused
    EXPECT_EQ(d.peer_keys_refused, 0u);
}

// The usual failover: a copy in a lost host's memory, listed first, passed
// over for the other host's disk (another kind, another host), and its
// memory never asked.
TEST_F(DiskReplicaChoiceTest, ALostHostsMemoryIsPassedOverForAnothersDisk) {
    const auto keys = OnOwnersDisk(3, "mem");
    for (size_t i = 0; i < keys.size(); ++i) {
        master_.AddReplicaBefore(
            keys[i],
            lm::ReplicaDescriptor{
                .id = 810 + i,
                .descriptor_variant =
                    lm::MemoryDescriptor{
                        .buffer_descriptor = {.size_ = kValue,
                                              .buffer_address_ = 0x1000,
                                              .protocol_ = "tcp",
                                              .transport_endpoint_ = gone_}},
                .status = lm::ReplicaStatus::COMPLETE});
    }
    master_.heartbeats = true;
    master_.SetHeartbeatLost(gone_, 5000);
    ExpectRead(keys);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.replicas_reselected, 3u);
    EXPECT_EQ(d.memory_reads_refused, 0u);
    EXPECT_EQ(d.memory_peers_found_unreachable, 0u);  // TE never asked
}

// Every disk replica's owner lost: the plain choice kept (the first), as
// 1.x; its read fails, nothing chosen again.
TEST_F(DiskReplicaChoiceTest, EveryOwnerLostKeepsThePlainChoice) {
    const auto keys = OnOwnersDisk(2, "all");
    for (const auto& k : keys)
        master_.AddReplicaBefore(k, DiskReplicaAt(gone_));
    master_.heartbeats = true;
    master_.SetHeartbeatLost(gone_, 5000);
    master_.SetHeartbeatLost(OwnerEndpoint(), 5000);
    auto got = dummy_->Get(keys, Bufs(2, 4 * kMiB), kValue);
    for (const auto& r : got) EXPECT_FALSE(r.has_value());
    EXPECT_EQ(client_.data()->GetStats().replicas_reselected, 0u);
}

// 4.4: Backup Read. A stand-in owner listed first for keys on owner_'s disk:
// it fails, or is slow, as the test says.
class BackupReadTest : public RemoteDiskTest {
   protected:
    struct FailingOwner : mooncake::RealClient::PeerBackend {
        std::atomic<int> pushes{0}, pulls{0}, releases{0}, fences{0};
        std::atomic<ErrorCode> push_error{ErrorCode::OBJECT_NOT_FOUND};
        // The push's answer; RUNNING: fenced, running until fence_until.
        std::atomic<lm::RemoteRestoreStatus> push_status{
            lm::RemoteRestoreStatus::FAILED};
        std::atomic<int> push_sleep_ms{0};
        std::chrono::steady_clock::time_point fence_until{};
        std::atomic<int> fence_running_ms{0};
        std::atomic<ErrorCode> fence_error{ErrorCode::LEASE_EXPIRED};
        std::atomic<ErrorCode> pull_error{ErrorCode::INTERNAL_ERROR};
        std::atomic<int> pull_sleep_ms{0};
        // Set: pulls answer this (each key's value at pointers[i]) instead.
        std::optional<lm::BatchGetOffloadObjectResponse> pull_answer;
        std::mutex mutex;
        async_simple::coro::Lazy<lm::BatchGetIntoOffloadObjectV2Response> Push(
            std::vector<std::string>, std::vector<int64_t>, std::string,
            std::vector<std::vector<lm::OffloadDestinationSlice>>, lm::Uuid id,
            lm::OffloadDestinationVersion) override {
            ++pushes;
            std::this_thread::sleep_for(
                std::chrono::milliseconds(push_sleep_ms.load()));
            {
                std::lock_guard lock(mutex);
                fence_until =
                    std::chrono::steady_clock::now() +
                    std::chrono::milliseconds(fence_running_ms.load());
            }
            const auto status = push_status.load();
            co_return lm::BatchGetIntoOffloadObjectV2Response{
                .error_code = static_cast<int32_t>(
                    status == lm::RemoteRestoreStatus::FAILED
                        ? push_error.load()
                        : ErrorCode::OK),
                .operation_id = id,
                .status = status};
        }
        lm::QueryRemoteRestoreResponse Fence(const lm::Uuid&) override {
            ++fences;
            std::lock_guard lock(mutex);
            if (push_status == lm::RemoteRestoreStatus::RUNNING &&
                std::chrono::steady_clock::now() < fence_until) {
                return {.status = lm::RemoteRestoreStatus::RUNNING};
            }
            return {.error_code = static_cast<int32_t>(fence_error.load()),
                    .status = lm::RemoteRestoreStatus::FAILED};
        }
        async_simple::coro::Lazy<
            tl::expected<lm::BatchGetOffloadObjectResponse, ErrorCode>>
        Pull(std::vector<std::string>, std::vector<int64_t>) override {
            ++pulls;
            // The server thread with it: as an owner that does not answer.
            std::this_thread::sleep_for(
                std::chrono::milliseconds(pull_sleep_ms.load()));
            {
                std::lock_guard lock(mutex);
                if (pull_answer) co_return *pull_answer;
            }
            co_return tl::make_unexpected(pull_error.load());
        }
        bool Release(uint64_t) override {
            ++releases;
            return true;
        }
    };
    // A stand-in owner's real client, serving reads of its disk with a
    // FailingOwner; `pushes` false: as 1.x's, which says nothing of pushes.
    struct StandIn {
        mooncake::RealClient stub;
        FailingOwner owner;
        std::unique_ptr<coro_rpc::coro_rpc_server> server;
        std::string endpoint;
        bool Start(bool pushes) {
            server = std::make_unique<coro_rpc::coro_rpc_server>(1, 0);
            stub.SetPeerBackend(&owner);
            if (pushes) {
                server->register_handler<
                    &mooncake::RealClient::get_offload_capabilities,
                    &mooncake::RealClient::batch_get_into_offload_object_v3,
                    &mooncake::RealClient::batch_get_into_offload_object_v2,
                    &mooncake::RealClient::fence_remote_restore>(&stub);
            }
            server->register_handler<
                &mooncake::RealClient::batch_get_offload_object,
                &mooncake::RealClient::release_offload_buffer>(&stub);
            if (server->async_start().hasResult()) return false;
            endpoint = "127.0.0.1:" + std::to_string(server->port());
            return true;
        }
        ~StandIn() {
            if (server) server->stop();
        }
    };
    virtual bool StandInPushes() const { return true; }
    void SetUp() override {
        ASSERT_TRUE(first_.Start(StandInPushes()));
        stand_in_endpoint_ = first_.endpoint;
        RemoteDiskTest::SetUp();
    }
    void TearDown() override {
        RemoteDiskTest::TearDown();
        UnregisterValues();
    }
    // `n` values in memory registered with peer_'s TE, seeded `seed` + i;
    // a pull's answer pointing at them, freed by the owner after `gc_ttl_ms`.
    lm::BatchGetOffloadObjectResponse ValuesAt(int n, int seed,
                                               uint64_t gc_ttl_ms) {
        auto& memory = *values_.emplace_back(
            std::make_unique<std::vector<char>>(4 * kMiB));
        EXPECT_EQ(peer_->registerLocalMemory(memory.data(), memory.size(),
                                             kWildcardLocation, true, true),
                  0);
        lm::BatchGetOffloadObjectResponse r{
            .batch_id = 77,
            .pointers = {},
            .transfer_engine_addr = peer_->getLocalIpAndPort(),
            .gc_ttl_ms = gc_ttl_ms};
        for (int i = 0; i < n; ++i) {
            char* at = memory.data() + i * kValue;
            Fill(at, kValue, seed + i);
            r.pointers.push_back(reinterpret_cast<uint64_t>(at));
        }
        return r;
    }
    void UnregisterValues() {
        for (auto& m : values_) peer_->unregisterLocalMemory(m->data());
        values_.clear();
    }
    // `n` keys on owner_'s disk, each also on the stand-in's, listed first.
    std::vector<std::string> StandInFirst(int n, const std::string& p) {
        const auto keys = OnOwnersDisk(n, p);
        for (const auto& k : keys) {
            master_.AddReplicaBefore(k, DiskReplicaAt(stand_in_endpoint_));
        }
        return keys;
    }
    // How long reading `keys` took; each read, and right.
    std::chrono::milliseconds TimedRead(const std::vector<std::string>& keys) {
        const auto start = std::chrono::steady_clock::now();
        ExpectRead(keys);
        return std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start);
    }

    StandIn first_;
    FailingOwner& stand_in_ = first_.owner;
    std::string stand_in_endpoint_;
    std::vector<std::unique_ptr<std::vector<char>>> values_;
};

// 4.4.2, pushes: a push that failed (the owner no longer has the values) is
// read again from the other host's disk.
TEST_F(BackupReadTest, AFailedPushIsReadFromTheOtherHost) {
    const auto keys = StandInFirst(3, "push");
    EXPECT_LT(TimedRead(keys), 2000ms);
    EXPECT_EQ(stand_in_.pushes.load(), 1);
    EXPECT_EQ(stand_in_.pulls.load(), 0);  // not after OBJECT_NOT_FOUND
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.backup_reads_on_failure, 3u);
    EXPECT_EQ(d.backup_reads_won, 3u);
    EXPECT_EQ(d.backup_reads_on_slow, 0u);
}

// A push that fell back to a pull is not read again, the pull failing too.
TEST_F(BackupReadTest, APushThatFellBackToAPullIsNotReadAgain) {
    stand_in_.push_error = ErrorCode::INTERNAL_ERROR;  // pulled after
    const auto keys = StandInFirst(2, "fell");
    auto got = dummy_->Get(keys, Bufs(2, 4 * kMiB), kValue);
    for (const auto& r : got) EXPECT_FALSE(r.has_value());
    EXPECT_EQ(stand_in_.pulls.load(), 1);
    EXPECT_EQ(client_.data()->GetStats().backup_reads_on_failure, 0u);
}

// The owner's lease on the values over (it may have evicted them; the
// other host has them): read again, not pulled from it.
TEST_F(BackupReadTest, AnExpiredLeaseIsReadFromTheOtherHost) {
    stand_in_.push_error = ErrorCode::LEASE_EXPIRED;
    const auto keys = StandInFirst(2, "lease");
    ExpectRead(keys);
    EXPECT_EQ(stand_in_.pulls.load(), 0);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.backup_reads_on_failure, 2u);
    EXPECT_EQ(d.backup_reads_won, 2u);
}

// A push the owner may still be writing: read again only once its fence
// says it is over, never while the owner can still write the parts.
TEST_F(BackupReadTest, APushStillRunningIsReadAgainOnlyAfterItsFence) {
    stand_in_.push_status = lm::RemoteRestoreStatus::RUNNING;
    stand_in_.fence_running_ms = 800;
    const auto keys = StandInFirst(2, "fence");
    const auto took = TimedRead(keys);
    EXPECT_GE(took, 800ms);
    EXPECT_GE(stand_in_.fences.load(), 2);  // asked while it ran
    const auto d = client_.data()->GetStats();
    EXPECT_GE(d.remote_fences, 1u);
    EXPECT_EQ(d.backup_reads_on_failure, 2u);
    EXPECT_EQ(d.backup_reads_won, 2u);
}

// With pushes, slow is not a failure: no second read, however long the
// owner takes (cross-host-replica.md 4.4.2).
TEST_F(BackupReadTest, ASlowPushIsNotReadAgain) {
    stand_in_.push_status = lm::RemoteRestoreStatus::SUCCEEDED;
    stand_in_.push_sleep_ms = 1300;  // past the 1000 ms threshold
    const auto keys = StandInFirst(2, "slow");
    const auto start = std::chrono::steady_clock::now();
    auto got = dummy_->Get(keys, Bufs(2, 4 * kMiB), kValue);
    EXPECT_GE(std::chrono::steady_clock::now() - start, 1300ms);
    for (const auto& r : got) EXPECT_TRUE(r.has_value());  // as it said
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(stand_in_.pushes.load(), 1);
    EXPECT_EQ(d.backup_reads_on_slow, 0u);
    EXPECT_EQ(d.backup_reads_on_failure, 0u);
}

// One round only: the second read failing too (another host gone), the
// key fails with its error, though a third host has the value.
TEST_F(BackupReadTest, ASecondReadThatFailsIsNotReadAThirdTime) {
    const auto keys = OnOwnersDisk(1, "third");
    master_.AddReplicaBefore(keys[0], DiskReplicaAt(stand_in_endpoint_));
    master_.AddReplicaBefore(keys[0], DiskReplicaAt("127.0.0.1:1", 901));
    auto got = dummy_->Get(keys, Bufs(1, 4 * kMiB), kValue);
    ASSERT_FALSE(got[0].has_value());
    EXPECT_EQ(got[0].error(), ErrorCode::RPC_FAIL);  // the second read's
    EXPECT_EQ(stand_in_.pushes.load(), 1);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.backup_reads_on_failure, 1u);
    EXPECT_EQ(d.backup_reads_won, 0u);
}

// No other replica: nothing read again, the push's error stands.
TEST_F(BackupReadTest, AKeyWithNoOtherReplicaIsNotReadAgain) {
    master_.AddObject("solo", DiskReplicaAt(stand_in_endpoint_));
    auto got = dummy_->Get({"solo"}, Bufs(1, 4 * kMiB), kValue);
    ASSERT_FALSE(got[0].has_value());
    EXPECT_EQ(got[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(client_.data()->GetStats().backup_reads_on_failure, 0u);
}

// Only another host's disk is read again (4.4.3): a failed read of another
// host's memory is not, though the value is on a disk too.
TEST_F(BackupReadTest, AFailedMemoryReadIsNotReadAgain) {
    std::vector<char> memory(4 * kMiB);  // not registered with peer_'s TE
    const auto keys = OnOwnersDisk(2, "memfail");
    for (size_t i = 0; i < keys.size(); ++i) {
        master_.AddReplicaBefore(
            keys[i],
            lm::ReplicaDescriptor{
                .id = 820 + i,
                .descriptor_variant =
                    lm::MemoryDescriptor{
                        .buffer_descriptor = {.size_ = kValue,
                                              .buffer_address_ =
                                                  reinterpret_cast<uintptr_t>(
                                                      memory.data()) +
                                                  i * kValue,
                                              .protocol_ = "tcp",
                                              .transport_endpoint_ =
                                                  peer_->getLocalIpAndPort()}},
                .status = lm::ReplicaStatus::COMPLETE});
    }
    auto got = dummy_->Get(keys, Bufs(2, 4 * kMiB), kValue);
    for (const auto& r : got) {
        ASSERT_FALSE(r.has_value());
        EXPECT_EQ(r.error(), ErrorCode::TRANSFER_FAIL);
    }
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.backup_reads_on_failure, 0u);
    EXPECT_EQ(d.remote_pushes, 0u);  // the disk not asked
}

// 4.4.2 under --remote_push: an owner that does not push (1.x's) is
// pulled from; that pull failing is read again, as a failed push is.
class BackupReadOldOwnerTest : public BackupReadTest {
   protected:
    bool StandInPushes() const override { return false; }
};

TEST_F(BackupReadOldOwnerTest, AFailedPullIsReadFromTheOtherHost) {
    const auto keys = StandInFirst(2, "old");
    ExpectRead(keys);
    EXPECT_EQ(stand_in_.pushes.load(), 0);
    EXPECT_EQ(stand_in_.pulls.load(), 1);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.backup_reads_on_failure, 2u);
    EXPECT_EQ(d.backup_reads_won, 2u);
    EXPECT_EQ(d.backup_reads_on_slow, 0u);
}

// A slow pull from it is waited for: no slow-triggered second read under
// --remote_push, even when it pulls (cross-host-replica.md 4.4.3).
TEST_F(BackupReadOldOwnerTest, ASlowPullIsNotReadAgain) {
    stand_in_.pull_answer = ValuesAt(2, 70, 60000);
    stand_in_.pull_sleep_ms = 1300;
    const auto keys = StandInFirst(2, "oldslow");
    EXPECT_GE(TimedRead(keys), 1300ms);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.backup_reads_on_slow, 0u);
    EXPECT_EQ(d.backup_reads_on_failure, 0u);
    EXPECT_TRUE(master_.WaitFor([&] { return stand_in_.releases == 1; }));
}

class BackupReadOffTest : public BackupReadTest {
   protected:
    void Configure(RealClient::Options& o) override {
        BackupReadTest::Configure(o);
        o.backup_read = false;
    }
};

TEST_F(BackupReadOffTest, AFailedPushIsNotReadAgain) {
    const auto keys = StandInFirst(2, "off");
    auto got = dummy_->Get(keys, Bufs(2, 4 * kMiB), kValue);
    for (const auto& r : got) {
        ASSERT_FALSE(r.has_value());
        EXPECT_EQ(r.error(), ErrorCode::OBJECT_NOT_FOUND);
    }
    EXPECT_EQ(client_.data()->GetStats().backup_reads_on_failure, 0u);
}

// 4.4.1, pulls (remote_push off): as 1.x, the backup asked at once when the
// owner fails, and after the threshold when it does not answer.
class BackupPullTest : public BackupReadTest {
   protected:
    void Configure(RealClient::Options& o) override {
        BackupReadTest::Configure(o);
        o.remote_push = false;
        o.backup_read_threshold = 300ms;
    }
};

TEST_F(BackupPullTest, AFailedPullIsAskedOfTheBackupAtOnce) {
    const auto keys = StandInFirst(3, "pf");
    EXPECT_LT(TimedRead(keys), 280ms);  // before the threshold
    EXPECT_EQ(stand_in_.pulls.load(), 1);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.backup_reads_on_failure, 3u);
    EXPECT_EQ(d.backup_reads_on_slow, 0u);
    EXPECT_EQ(d.backup_reads_won, 3u);
    EXPECT_TRUE(master_.WaitFor([&] {
        return owner_.remote_read()->GetStats().pulls_expired == 0 &&
               OwnerStagingFree() == 8 * kMiB;
    }));  // the backup's buffer released
}

TEST_F(BackupPullTest, ASlowPullIsAskedOfTheBackupAfterTheThreshold) {
    stand_in_.pull_sleep_ms = 1500;
    const auto keys = StandInFirst(3, "ps");
    const auto took = TimedRead(keys);
    EXPECT_GE(took, 300ms);
    EXPECT_LT(took, 1200ms);  // not waiting for the owner
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.backup_reads_on_slow, 3u);
    EXPECT_EQ(d.backup_reads_on_failure, 0u);
    EXPECT_EQ(d.backup_reads_won, 3u);
    // The owner answering late (failing here) changes nothing.
    std::this_thread::sleep_for(1500ms);
    EXPECT_EQ(client_.data()->GetStats().backup_reads_won, 3u);
    // The backup's buffer given back once read from.
    EXPECT_TRUE(master_.WaitFor([&] {
        return owner_.remote_read()->GetStats().pulls_expired == 0 &&
               OwnerStagingFree() == 8 * kMiB;
    }));
}

TEST_F(BackupPullTest, AnOwnerThatAnswersIsReadAndNoBackupAsked) {
    const auto keys = OnOwnersDisk(3, "pa");
    for (const auto& k : keys) {
        master_.AddReplicaAfter(k, DiskReplicaAt(stand_in_endpoint_));
    }
    TimedRead(keys);
    EXPECT_EQ(stand_in_.pulls.load(), 0);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.backup_reads_on_failure + d.backup_reads_on_slow, 0u);
}

TEST_F(BackupPullTest, BothFailingFailsTheRead) {
    master_.AddObject("both", DiskReplicaAt(stand_in_endpoint_));
    master_.AddReplicaAfter("both", DiskReplicaAt("127.0.0.1:1", 901));
    auto got = dummy_->Get({"both"}, Bufs(1, 4 * kMiB), kValue);
    EXPECT_FALSE(got[0].has_value());
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.backup_reads_on_failure, 1u);
    EXPECT_EQ(d.backup_reads_won, 0u);
}

// The owner answered its first phase in time and its second phase failed
// (the owner's buffer outlived): as 1.x, the backup is not asked then, and
// the key fails; the owner's buffer is given back.
TEST_F(BackupPullTest, AnOwnerWhoseSecondPhaseFailsIsNotBackedUp) {
    stand_in_.pull_answer = ValuesAt(2, 5, /*gc_ttl_ms=*/1);
    stand_in_.pull_sleep_ms = 20;  // past its gc_ttl_ms by the move
    const auto keys = StandInFirst(2, "move");
    auto got = dummy_->Get(keys, Bufs(2, 4 * kMiB), kValue);
    for (const auto& r : got) {
        ASSERT_FALSE(r.has_value());
        EXPECT_EQ(r.error(), ErrorCode::TRANSFER_FAIL);
    }
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.backup_reads_on_failure + d.backup_reads_on_slow, 0u);
    EXPECT_TRUE(master_.WaitFor([&] { return stand_in_.releases == 1; }));
    EXPECT_EQ(OwnerStagingFree(), 8 * kMiB);  // the backup never asked
}

// Two hosts both answering (4.4.1's settling): the owner slow, so the
// backup is asked; the backup answers first, but its second phase fails;
// the key is not given up, and is read from the owner when it answers.
// Each buffer is given back.
class BackupPullRaceTest : public BackupPullTest {
   protected:
    void SetUp() override {
        ASSERT_TRUE(second_.Start(/*pushes=*/true));
        BackupPullTest::SetUp();
    }
    StandIn second_;
};

TEST_F(BackupPullRaceTest, ABackupWhoseSecondPhaseFailsLeavesTheKeyToTheOwner) {
    stand_in_.pull_answer = ValuesAt(2, 70, 60000);
    stand_in_.pull_sleep_ms = 700;  // past the 300 ms threshold
    second_.owner.pull_answer = ValuesAt(2, 5, /*gc_ttl_ms=*/1);
    second_.owner.pull_sleep_ms = 20;
    const auto keys = Keys(2, "race");
    for (size_t i = 0; i < keys.size(); ++i) {
        master_.AddObject(keys[i], DiskReplicaAt(stand_in_endpoint_, 900 + i));
        master_.AddReplicaAfter(keys[i],
                                DiskReplicaAt(second_.endpoint, 950 + i));
    }
    EXPECT_GE(TimedRead(keys), 700ms);  // the owner's values, 70 + i
    EXPECT_EQ(second_.owner.pulls.load(), 1);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.backup_reads_on_slow, 2u);
    EXPECT_EQ(d.backup_reads_won, 0u);  // the owner's, in the end
    EXPECT_TRUE(master_.WaitFor([&] {
        return stand_in_.releases == 1 && second_.owner.releases == 1;
    }));
}

// The other way round: the owner answers first and its second phase fails
// after the backup was asked (slow); the key is read from the backup.
TEST_F(BackupPullRaceTest, AnOwnerWhoseSecondPhaseFailsIsReadFromTheBackup) {
    stand_in_.pull_answer = ValuesAt(2, 5, /*gc_ttl_ms=*/1);
    stand_in_.pull_sleep_ms = 400;  // past the threshold, then fails moving
    second_.owner.pull_answer = ValuesAt(2, 70, 60000);
    second_.owner.pull_sleep_ms = 600;  // answers after the owner
    const auto keys = Keys(2, "race2");
    for (size_t i = 0; i < keys.size(); ++i) {
        master_.AddObject(keys[i], DiskReplicaAt(stand_in_endpoint_, 900 + i));
        master_.AddReplicaAfter(keys[i],
                                DiskReplicaAt(second_.endpoint, 950 + i));
    }
    EXPECT_GE(TimedRead(keys), 900ms);  // 300 ms + the backup's 600 ms
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.backup_reads_on_slow, 2u);
    EXPECT_EQ(d.backup_reads_won, 2u);
    EXPECT_TRUE(master_.WaitFor([&] {
        return stand_in_.releases == 1 && second_.owner.releases == 1;
    }));
}

// ------------------------------------------------- batched promote: priority,
// staging reserve isolation, and batched promotion reusing DataPath/StagingPool

TEST(StagingPoolReserveTest, TryAcquireLowPriorityRespectsP0Reserve) {
    StagingPool pool(64 * 1024, /*reserved_for_p0=*/32 * 1024);
    ASSERT_TRUE(pool.ok());
    EXPECT_EQ(pool.size(), 64u * 1024);
    EXPECT_EQ(pool.reserved_bytes(), 32u * 1024);

    // Low priority can consume up to (size - reserved) = 32 KiB.
    auto b1 = pool.TryAcquireLowPriority(16 * 1024);
    ASSERT_NE(b1.ptr, nullptr);
    auto b2 = pool.TryAcquireLowPriority(16 * 1024);
    ASSERT_NE(b2.ptr, nullptr);
    EXPECT_EQ(pool.free_bytes(), 32u * 1024);

    // At the reserve boundary, any further low-priority request fails fast.
    auto b3 = pool.TryAcquireLowPriority(4096);
    EXPECT_EQ(b3.ptr, nullptr);

    // Foreground P0 Acquire still succeeds immediately out of the reserve.
    auto p0 = async_simple::coro::syncAwait(pool.Acquire(32 * 1024));
    ASSERT_NE(p0.ptr, nullptr);
    EXPECT_EQ(pool.free_bytes(), 0u);

    pool.Free(p0);
    pool.Free(b2);
    pool.Free(b1);
    EXPECT_EQ(pool.free_bytes(), 64u * 1024);
}

TEST(StagingPoolReserveTest, TryAcquireDoesNotJumpAheadOfQueuedP0Waiter) {
    StagingPool pool(64 * 1024, /*reserved_for_p0=*/16 * 1024);
    ASSERT_TRUE(pool.ok());
    // Hold 32 KiB so 32 KiB remains free.
    auto held = async_simple::coro::syncAwait(pool.Acquire(32 * 1024));
    ASSERT_NE(held.ptr, nullptr);

    // Start a P0 Acquire(48 KiB) that must wait for `held` to be freed.
    StagingPool::Block waiter_block;
    std::atomic<bool> done{false};
    std::thread waiter([&] {
        waiter_block = async_simple::coro::syncAwait(pool.Acquire(48 * 1024));
        done.store(true);
    });
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (pool.waiters() == 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(1ms);
    }
    ASSERT_EQ(pool.waiters(), 1u);

    // Even though 32 KiB - 4 KiB >= 16 KiB reserve, a queued P0 waiter blocks
    // low-priority TryAcquire so it cannot starve P0.
    auto low = pool.TryAcquireLowPriority(4096);
    EXPECT_EQ(low.ptr, nullptr);

    pool.Free(held);
    waiter.join();
    ASSERT_TRUE(done.load());
    ASSERT_NE(waiter_block.ptr, nullptr);
    pool.Free(waiter_block);
}

TEST_F(DiskTierTest, BatchPromotionLocalAlignedAndUnaligned) {
    ASSERT_TRUE(master_.WaitFor(
        [&] { return client_.disk()->GetStats().registered; }));
    // 24 keys > default promote_batch_keys (16), using an unaligned size so
    // non-first allocations test the ZeroCopyAlignment staged-copy path too.
    constexpr int kCount = 24;
    constexpr uint64_t kUnalignedSize = 5000;
    const auto keys = Keys(kCount, "bp_local");
    for (int i = 0; i < kCount; ++i) {
        Fill(buf_ + i * kValue, kUnalignedSize, 10 + i);
    }
    for (const auto& r : dummy_->Put(keys, Bufs(kCount), kUnalignedSize)) {
        ASSERT_TRUE(r.has_value());
    }
    ASSERT_TRUE(master_.WaitFor([&] {
        for (const auto& k : keys) {
            if (!master_.DiskReplicaOf(k)) return false;
        }
        return true;
    }));
    const uint64_t fg_ssd_before = client_.metrics()->ssd_read_ops.load();
    const uint64_t p2_before =
        client_.local_engine()->GetStats().priorities[2].started_ops;

    for (const auto& k : keys) {
        master_.DropMemoryReplica(k);
        master_.QueuePromotion(client_.client_id(), k, kUnalignedSize);
    }
    ASSERT_TRUE(master_.WaitFor([&] {
        return client_.disk()->GetStats().promotions ==
               static_cast<uint64_t>(kCount);
    }));

    const auto stats = client_.disk()->GetStats();
    EXPECT_EQ(stats.promotion_failures, 0u);
    EXPECT_GE(stats.promotion_batches, 2u);
    EXPECT_EQ(stats.promotion_bytes, static_cast<uint64_t>(kCount) * kUnalignedSize);
    EXPECT_EQ(stats.batch_promotion_rpc, 1);
    EXPECT_GE(master_.Count("BatchPromotionAllocStart"), 2u);
    EXPECT_GE(master_.Count("BatchNotifyPromotionSuccess"), 2u);
    EXPECT_EQ(master_.promoting_count(), 0u);
    // Promotion runs at kP2 and does not pollute foreground ssd_read_ops.
    EXPECT_GE(client_.local_engine()->GetStats().priorities[2].started_ops -
                  p2_before,
              static_cast<uint64_t>(kCount));
    EXPECT_EQ(client_.metrics()->ssd_read_ops.load(), fg_ssd_before);

    const auto local = client_.memory()->local();
    ASSERT_TRUE(local);
    for (int i = 0; i < kCount; ++i) {
        const auto replica = master_.ReplicaOf(keys[i]);
        ASSERT_TRUE(replica && replica->memory()) << keys[i];
        const auto& d = replica->memory()->buffer_descriptor;
        EXPECT_TRUE(Same(local->At(d.buffer_address_, kUnalignedSize),
                         kUnalignedSize, 10 + i))
            << keys[i];
    }
}

TEST_F(DiskTierTest, BatchPromotionRemoteMultiKeyReusesStagingAndGroupsRdma) {
    constexpr int kCount = 12;
    const auto keys = PutAndOffload(kCount, "bp_remote");
    std::vector<char> memory(8 * kMiB);
    const auto peer = PeerSegment(memory);
    master_.allocate_on = peer.id;
    const size_t staging_before = client_.staging_free_bytes();
    for (const auto& k : keys) {
        master_.DropMemoryReplica(k);
        master_.QueuePromotion(client_.client_id(), k, kValue);
    }
    ASSERT_TRUE(master_.WaitFor([&] {
        return client_.disk()->GetStats().promotions ==
               static_cast<uint64_t>(kCount);
    }));
    EXPECT_EQ(client_.disk()->GetStats().promotion_failures, 0u);
    EXPECT_EQ(master_.promoting_count(), 0u);
    EXPECT_EQ(client_.staging_free_bytes(), staging_before);
    for (int i = 0; i < kCount; ++i) {
        const auto replica = master_.ReplicaOf(keys[i]);
        ASSERT_TRUE(replica && replica->memory()) << keys[i];
        EXPECT_TRUE(Same(reinterpret_cast<char*>(
                             replica->memory()->buffer_descriptor.buffer_address_),
                         kValue, 40 + i))
            << keys[i];
    }
    peer_->unregisterLocalMemory(memory.data());
}

TEST_F(DiskTierTest, BatchPromotionPartialFailureReleasesAllProcessingSlots) {
    const auto keys = PutAndOffload(3, "bp_part");
    master_.DropMemoryReplica(keys[0]);
    master_.DropMemoryReplica(keys[1]);
    master_.DropMemoryReplica(keys[2]);
    // Commit failure on keys[2] must still call NotifyPromotionFailure to
    // release its staged slot on the master.
    master_.fail_promotion_commit.insert(keys[2]);
    master_.QueuePromotion(client_.client_id(), keys[0], kValue);
    master_.QueuePromotion(client_.client_id(), "bp_missing_key", kValue);
    master_.QueuePromotion(client_.client_id(), keys[1], kValue);
    master_.QueuePromotion(client_.client_id(), keys[2], kValue);

    ASSERT_TRUE(master_.WaitFor([&] {
        const auto s = client_.disk()->GetStats();
        return s.promotions == 2u && s.promotion_failures == 2u;
    }));
    EXPECT_EQ(master_.promoting_count(), 0u);
    EXPECT_GE(master_.Count("BatchNotifyPromotionFailure"), 1u);
}

class LegacyMasterPromotionTest : public DiskTierTest {
   protected:
    void SetUp() override {
        master_.batch_promotion_rpc = false;
        DiskTierTest::SetUp();
    }
};

TEST_F(LegacyMasterPromotionTest, FallsBackToSingleKeyPromotionRpcs) {
    const auto keys = PutAndOffload(4, "bp_legacy");
    for (const auto& k : keys) {
        master_.DropMemoryReplica(k);
        master_.QueuePromotion(client_.client_id(), k, kValue);
    }
    ASSERT_TRUE(master_.WaitFor(
        [&] { return client_.disk()->GetStats().promotions == 4u; }));
    EXPECT_EQ(client_.disk()->GetStats().batch_promotion_rpc, 0);
    EXPECT_EQ(master_.Count("BatchPromotionAllocStart"), 0u);
    EXPECT_EQ(master_.Count("PromotionAllocStart"), 4u);
    EXPECT_EQ(master_.Count("NotifyPromotionSuccess"), 4u);
    EXPECT_EQ(master_.promoting_count(), 0u);
}

class TightStagingPromotionTest : public DiskTierTest {
   protected:
    void Configure(RealClient::Options& o) override {
        DiskTierTest::Configure(o);
        // Entire staging buffer reserved for P0 -> low-priority staged
        // promotion must fail fast without blocking P0.
        o.staging_bytes = 256 * 1024;
        o.staging_p0_reserve_bytes = 256 * 1024;
        o.read_staging_bytes = 256 * 1024;
        o.read_staging_p0_reserve_bytes = 256 * 1024;
    }
};

TEST_F(TightStagingPromotionTest,
       LowPriorityStagedPromotionAndLocalReadFailFastAtReserve) {
    const auto keys = PutAndOffload(2, "tight");
    std::vector<char> memory(4 * kMiB);
    const auto peer = PeerSegment(memory);
    master_.allocate_on = peer.id;
    master_.DropMemoryReplica(keys[0]);
    master_.DropMemoryReplica(keys[1]);
    master_.QueuePromotion(client_.client_id(), keys[0], kValue);

    ASSERT_TRUE(master_.WaitFor([&] {
        return client_.disk()->GetStats().promotion_staging_rejects >= 1u &&
               client_.disk()->GetStats().promotion_failures >= 1u;
    }));
    EXPECT_EQ(master_.promoting_count(), 0u);

    // Local low-priority DataPath::Get into an unaligned buffer hits
    // read_staging_ P0 reserve and fails fast with UNAVAILABLE_IN_CURRENT_STATUS
    // while P0 Get still succeeds.
    std::vector<char> unaligned(kValue + 64);
    char* unaligned_ptr = unaligned.data() + 17;
    auto low_got = async_simple::coro::syncAwait(
        client_.data()
            ->Get({keys[1]}, {{{unaligned_ptr, kValue}}}, /*single=*/false,
                  le::Priority::kP2)
            .via(client_.io()->control()));
    ASSERT_EQ(low_got.size(), 1u);
    ASSERT_FALSE(low_got[0].has_value());
    EXPECT_EQ(low_got[0].error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_GE(client_.data()->GetStats().low_priority_staging_rejects, 1u);

    auto p0_got = async_simple::coro::syncAwait(
        client_.data()
            ->Get({keys[1]}, {{{unaligned_ptr, kValue}}}, /*single=*/false,
                  le::Priority::kP0)
            .via(client_.io()->control()));
    ASSERT_EQ(p0_got.size(), 1u);
    ASSERT_TRUE(p0_got[0].has_value());
    EXPECT_EQ(*p0_got[0], static_cast<int64_t>(kValue));
    EXPECT_TRUE(Same(unaligned_ptr, kValue, 41));

    peer_->unregisterLocalMemory(memory.data());
}

TEST_F(RemoteDiskTest, LowPriorityPushAndLocalGetPassPriorityAndIsolateMetrics) {
    const auto keys = OnOwnersDisk(2, "prio_push");
    std::vector<char> dest(2 * kValue);
    ASSERT_EQ(te_->registerLocalMemory(dest.data(), dest.size(), "*", false,
                                       false),
              0);
    const uint64_t owner_p2_before =
        owner_.local_engine()->GetStats().priorities[2].started_ops;
    const uint64_t owner_fg_ssd_before = owner_.metrics()->ssd_read_ops.load();
    const uint64_t reader_fg_get_before =
        client_.metrics()
            ->get_keys[static_cast<size_t>(GetSource::kSsdRemote)]
            .load();

    auto res = async_simple::coro::syncAwait(
        client_.data()
            ->Get(keys, {{{dest.data(), kValue}}, {{dest.data() + kValue, kValue}}},
                  /*single=*/false, le::Priority::kP2)
            .via(client_.io()->control()));
    ASSERT_EQ(res.size(), 2u);
    for (size_t i = 0; i < 2; ++i) {
        ASSERT_TRUE(res[i].has_value()) << toString(res[i].error());
        EXPECT_EQ(*res[i], static_cast<int64_t>(kValue));
        EXPECT_TRUE(Same(dest.data() + i * kValue, kValue, 70 + i));
    }

    // Owner executed the remote SSD read at kP2 and neither side polluted
    // foreground get/SSD SLI metrics.
    EXPECT_GE(
        owner_.local_engine()->GetStats().priorities[2].started_ops -
            owner_p2_before,
        2u);
    EXPECT_EQ(owner_.metrics()->ssd_read_ops.load(), owner_fg_ssd_before);
    EXPECT_EQ(client_.metrics()
                  ->get_keys[static_cast<size_t>(GetSource::kSsdRemote)]
                  .load(),
              reader_fg_get_before);
    te_->unregisterLocalMemory(dest.data(), false);
}

class RemoteDiskPullPriorityTest : public RemoteDiskTest {
   protected:
    void Configure(RealClient::Options& o) override {
        DiskTierTest::Configure(o);
        o.remote_push = false;
    }
};

TEST_F(RemoteDiskPullPriorityTest, LowPriorityPullUsesV2AndIsolatesMetrics) {
    const auto keys = OnOwnersDisk(2, "prio_pull");
    std::vector<char> dest(2 * kValue);
    ASSERT_EQ(te_->registerLocalMemory(dest.data(), dest.size(), "*", false,
                                       false),
              0);
    const uint64_t owner_p2_before =
        owner_.local_engine()->GetStats().priorities[2].started_ops;
    const uint64_t owner_fg_ssd_before = owner_.metrics()->ssd_read_ops.load();

    auto res = async_simple::coro::syncAwait(
        client_.data()
            ->Get(keys, {{{dest.data(), kValue}}, {{dest.data() + kValue, kValue}}},
                  /*single=*/false, le::Priority::kP2)
            .via(client_.io()->control()));
    ASSERT_EQ(res.size(), 2u);
    for (size_t i = 0; i < 2; ++i) {
        ASSERT_TRUE(res[i].has_value()) << toString(res[i].error());
        EXPECT_EQ(*res[i], static_cast<int64_t>(kValue));
        EXPECT_TRUE(Same(dest.data() + i * kValue, kValue, 70 + i));
    }
    EXPECT_GE(
        owner_.local_engine()->GetStats().priorities[2].started_ops -
            owner_p2_before,
        2u);
    EXPECT_EQ(owner_.metrics()->ssd_read_ops.load(), owner_fg_ssd_before);
    te_->unregisterLocalMemory(dest.data(), false);
}

class RemoteDiskTightStagingTest : public RemoteDiskTest {
   protected:
    void SetUp() override {
        owner_staging_bytes_ = 256 * 1024;
        DiskTierTest::SetUp();
        if (HasFatalFailure()) return;
        RealClient::Options o = options_;
        o.local_hostname = "127.0.0.1:12346";
        o.transfer_engine = peer_;
        o.in_process_memory->transfer_engine = peer_;
        o.ipc_socket_name += "_owner";
        o.local_engine.path = dir_ + "/owner_disk";
        o.staging_bytes = owner_staging_bytes_;
        // Entire owner staging reserved for P0 -> low-priority remote push
        // must reject fast with UNAVAILABLE_IN_CURRENT_STATUS without falling
        // back to pull, while P0 push still succeeds.
        o.staging_p0_reserve_bytes = owner_staging_bytes_;
        owner_options_ = o;
        ASSERT_TRUE(owner_.Start(o));
        ASSERT_TRUE(master_.WaitFor([&] {
            return owner_.session()->GetState().healthy &&
                   master_.SegmentOf(owner_.client_id()) &&
                   owner_.disk()->GetStats().registered;
        }));
        ASSERT_TRUE(client_.data()->WaitForPeerClock(OwnerEndpoint(), 5s));
    }
};

TEST_F(RemoteDiskTightStagingTest,
       LowPriorityRemotePushRejectsFastWithoutFallbackWhileP0Succeeds) {
    const auto keys = OnOwnersDisk(1, "tight_remote");
    std::vector<char> dest(kValue);
    ASSERT_EQ(
        te_->registerLocalMemory(dest.data(), dest.size(), "*", false, false),
        0);
    const uint64_t pulls_before = client_.data()->GetStats().remote_pulls;

    auto low = async_simple::coro::syncAwait(
        client_.data()
            ->Get(keys, {{{dest.data(), kValue}}}, /*single=*/false,
                  le::Priority::kP2)
            .via(client_.io()->control()));
    ASSERT_EQ(low.size(), 1u);
    ASSERT_FALSE(low[0].has_value());
    EXPECT_EQ(low[0].error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_GE(owner_.remote_read()->GetStats().low_priority_staging_rejects,
              1u);
    // Must not fall back to pull on UNAVAILABLE_IN_CURRENT_STATUS.
    EXPECT_EQ(client_.data()->GetStats().remote_pulls, pulls_before);

    // P0 foreground read still succeeds out of the P0 reserve.
    auto p0 = async_simple::coro::syncAwait(
        client_.data()
            ->Get(keys, {{{dest.data(), kValue}}}, /*single=*/false,
                  le::Priority::kP0)
            .via(client_.io()->control()));
    ASSERT_EQ(p0.size(), 1u);
    ASSERT_TRUE(p0[0].has_value()) << toString(p0[0].error());
    EXPECT_EQ(*p0[0], static_cast<int64_t>(kValue));
    EXPECT_TRUE(Same(dest.data(), kValue, 70));
    te_->unregisterLocalMemory(dest.data(), false);
}

TEST_F(ClockOwnerTest, LowPriorityFallsBackToV4PushAndV1PullOnLegacyPeer) {
    // ClockOwnerTest::Owner advertises v4 (PushOwnerDeadline) without
    // kOffloadCapabilityReadPriority: low-priority DataPath::Get must fall
    // back cleanly to v4 push, and to v1 pull when the peer refuses v4.
    ASSERT_TRUE(client_.data()->WaitForPeerClock(endpoint_, 5s));
    const std::string key = "legacy_peer_prio";
    master_.AddObject(
        key,
        lm::ReplicaDescriptor{
            .id = 700,
            .descriptor_variant = lm::LocalDiskDescriptor{
                .client_id = lm::NewUuid(),
                .object_size = kValue,
                .transport_endpoint = endpoint_},
            .status = lm::ReplicaStatus::COMPLETE});
    std::vector<char> dest(kValue);
    auto r1 = async_simple::coro::syncAwait(
        client_.data()
            ->Get({key}, {{{dest.data(), kValue}}}, /*single=*/false,
                  le::Priority::kP2)
            .via(client_.io()->control()));
    ASSERT_EQ(r1.size(), 1u);
    ASSERT_TRUE(r1[0].has_value()) << toString(r1[0].error());
    EXPECT_EQ(owner_.v4.load(), 1);
    EXPECT_EQ(owner_.pulls.load(), 0);

    // When the legacy peer refuses v4 (clock stepped), low-priority read falls
    // back to legacy v1 pull cleanly without calling v2 pull.
    owner_.refusing = true;
    auto r2 = async_simple::coro::syncAwait(
        client_.data()
            ->Get({key}, {{{dest.data(), kValue}}}, /*single=*/false,
                  le::Priority::kP2)
            .via(client_.io()->control()));
    ASSERT_EQ(r2.size(), 1u);
    EXPECT_GE(owner_.pulls.load(), 1);
}

class PartialStagingPromotionTest : public DiskTierTest {
   protected:
    void Configure(RealClient::Options& o) override {
        DiskTierTest::Configure(o);
        // 256 KiB staging with 128 KiB reserved for P0 -> 128 KiB headroom for
        // low-priority promotion: fits 1 remote key (64 KiB + ReadCapacity),
        // not 2 keys at once (~136 KiB).
        o.staging_bytes = 256 * 1024;
        o.staging_p0_reserve_bytes = 128 * 1024;
        o.disk.promote_max_inflight_groups = 1;
        o.disk.promote_max_inflight_bytes = 256 * 1024;
    }
};

TEST_F(PartialStagingPromotionTest,
       HeadroomCapSplitsBatchSoBothKeysPromoteWithoutSelfCollision) {
    const auto keys = PutAndOffload(2, "part_stg");
    std::vector<char> memory(4 * kMiB);
    const auto peer = PeerSegment(memory);
    master_.allocate_on = peer.id;
    master_.DropMemoryReplica(keys[0]);
    master_.DropMemoryReplica(keys[1]);
    master_.QueuePromotion(client_.client_id(), keys[0], kValue);
    master_.QueuePromotion(client_.client_id(), keys[1], kValue);

    ASSERT_TRUE(master_.WaitFor([&] {
        const auto s = client_.disk()->GetStats();
        return s.promotions + s.promotion_failures == 2u;
    }));
    const auto s = client_.disk()->GetStats();
    EXPECT_EQ(s.promotions, 2u);
    EXPECT_EQ(s.promotion_failures, 0u);
    EXPECT_GE(s.promotion_batches, 2u);
    EXPECT_EQ(master_.promoting_count(), 0u);
    EXPECT_EQ(client_.staging_free_bytes(), 256u * 1024);
    peer_->unregisterLocalMemory(memory.data());
}

class ObserveBackupReadTest : public BackupReadTest {
   protected:
    void Configure(RealClient::Options& o) override {
        BackupReadTest::Configure(o);
        o.read_coalesce = ReadCoalesceMode::kObserve;
    }
};

TEST_F(ObserveBackupReadTest, FailedPushBackupReadIsCountedAsSkipped) {
    const auto keys = StandInFirst(3, "obsbr");
    ExpectRead(keys);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.backup_reads_on_failure, 3u);
    EXPECT_EQ(d.observed_remote_disk.keys, 3u);
    EXPECT_EQ(d.coalesce_skipped_backup_read, 3u);
    EXPECT_EQ(d.coalesce_skipped_ec, 0u);
    EXPECT_EQ(d.observed_values_in_flight, 0u);
    EXPECT_EQ(d.observed_batches_in_flight, 0u);
    EXPECT_EQ(Value(client_.RenderMetrics(),
                    "mooncake_client_get_coalesce_skipped_keys_total",
                    {"reason=\"backup_read\""}),
              3);
}

class ObserveBackupPullTest : public BackupPullTest {
   protected:
    void Configure(RealClient::Options& o) override {
        BackupPullTest::Configure(o);
        o.read_coalesce = ReadCoalesceMode::kObserve;
    }
};

TEST_F(ObserveBackupPullTest, FailedPullBackupReadIsCountedAsSkipped) {
    const auto keys = StandInFirst(3, "obsbp");
    ExpectRead(keys);
    const auto d = client_.data()->GetStats();
    EXPECT_EQ(d.backup_reads_on_failure, 3u);
    EXPECT_EQ(d.observed_remote_disk.keys, 3u);
    EXPECT_EQ(d.coalesce_skipped_backup_read, 3u);
    EXPECT_EQ(d.observed_values_in_flight, 0u);
    EXPECT_EQ(d.observed_batches_in_flight, 0u);
    EXPECT_EQ(Value(client_.RenderMetrics(),
                    "mooncake_client_get_coalesce_skipped_keys_total",
                    {"reason=\"backup_read\""}),
              3);
}

// Deterministic remote SSD reader overlap: suspends Push RPC handlers with
// OneShot so multiple remote reads overlap without blocking the server thread.
TEST_F(ObserveBackupReadTest, RemoteReaderDeterministicOverlapAndWindow) {
    struct GatedPeer : mooncake::RealClient::PeerBackend {
        std::mutex mutex;
        std::condition_variable cv;
        std::vector<std::shared_ptr<OneShot>> gates;
        async_simple::coro::Lazy<lm::BatchGetIntoOffloadObjectV2Response> Push(
            std::vector<std::string>, std::vector<int64_t>, std::string,
            std::vector<std::vector<lm::OffloadDestinationSlice>>, lm::Uuid id,
            lm::OffloadDestinationVersion) override {
            auto gate = std::make_shared<OneShot>();
            {
                std::lock_guard lock(mutex);
                gates.push_back(gate);
            }
            cv.notify_all();
            co_await gate->Wait();
            co_return lm::BatchGetIntoOffloadObjectV2Response{
                .error_code = static_cast<int32_t>(ErrorCode::OBJECT_NOT_FOUND),
                .operation_id = id,
                .status = lm::RemoteRestoreStatus::FAILED};
        }
        lm::QueryRemoteRestoreResponse Fence(const lm::Uuid&) override {
            return {
                .error_code = static_cast<int32_t>(ErrorCode::LEASE_EXPIRED),
                .status = lm::RemoteRestoreStatus::FAILED};
        }
        async_simple::coro::Lazy<
            tl::expected<lm::BatchGetOffloadObjectResponse, ErrorCode>>
        Pull(std::vector<std::string>, std::vector<int64_t>) override {
            co_return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        }
        bool Release(uint64_t) override { return true; }
        bool WaitCalls(size_t n) {
            std::unique_lock lock(mutex);
            return cv.wait_for(lock, 5s, [&] { return gates.size() >= n; });
        }
        void ReleaseOne(size_t i) {
            std::shared_ptr<OneShot> g;
            {
                std::lock_guard lock(mutex);
                g = gates.at(i);
            }
            g->Set();
        }
        void ReleaseAll() {
            std::vector<std::shared_ptr<OneShot>> all;
            {
                std::lock_guard lock(mutex);
                all = gates;
            }
            for (auto& g : all) g->Set();
        }
    };

    mooncake::RealClient stub;
    GatedPeer gated;
    coro_rpc::coro_rpc_server server(1, 0);
    stub.SetPeerBackend(&gated);
    server.register_handler<
        &mooncake::RealClient::get_offload_capabilities,
        &mooncake::RealClient::batch_get_into_offload_object_v3,
        &mooncake::RealClient::batch_get_into_offload_object_v2,
        &mooncake::RealClient::fence_remote_restore,
        &mooncake::RealClient::batch_get_offload_object,
        &mooncake::RealClient::release_offload_buffer>(&stub);
    ASSERT_FALSE(server.async_start().hasResult());
    const std::string ep = "127.0.0.1:" + std::to_string(server.port());
    master_.AddObject("rk1", DiskReplicaAt(ep, 980));
    master_.AddObject("rk2", DiskReplicaAt(ep, 981));

    auto make_dummy = [&] {
        auto d = std::make_unique<Dummy>(client_.rpc_port(),
                                         client_.ipc_socket_name());
        char* base = d->Share(2 * kValue);
        EXPECT_EQ(d->status, 0);
        return std::pair{std::move(d), base};
    };
    auto [d1, b1] = make_dummy();
    auto [d2, b2] = make_dummy();
    auto [d3, b3] = make_dummy();

    std::thread t1([&] {
        auto r = d1->Get({"rk1", "rk2"}, {b1, b1 + kValue}, kValue);
        EXPECT_FALSE(r[0].has_value());
        EXPECT_FALSE(r[1].has_value());
    });
    ASSERT_TRUE(gated.WaitCalls(1));
    auto st = client_.data()->GetStats();
    EXPECT_EQ(st.observed_remote_disk.keys, 2u);
    EXPECT_EQ(st.observed_remote_disk.dup_keys, 0u);
    EXPECT_EQ(st.observed_remote_disk.dup_batch_keys, 0u);
    EXPECT_EQ(st.observed_values_in_flight, 2u);
    EXPECT_EQ(st.observed_batches_in_flight, 1u);

    std::thread t2([&] {
        auto r = d2->Get({"rk2", "rk1"}, {b2, b2 + kValue}, kValue);
        EXPECT_FALSE(r[0].has_value());
        EXPECT_FALSE(r[1].has_value());
    });
    ASSERT_TRUE(gated.WaitCalls(2));
    st = client_.data()->GetStats();
    EXPECT_EQ(st.observed_remote_disk.keys, 4u);
    EXPECT_EQ(st.observed_remote_disk.dup_keys, 2u);
    EXPECT_EQ(st.observed_remote_disk.dup_bytes, 2u * kValue);
    EXPECT_EQ(st.observed_remote_disk.dup_batch_keys, 2u);
    EXPECT_EQ(st.observed_remote_disk.dup_batch_bytes, 2u * kValue);

    // Release leader #1 while follower #2 stays in flight.
    gated.ReleaseOne(0);
    t1.join();
    st = client_.data()->GetStats();
    EXPECT_EQ(st.observed_values_in_flight, 0u);
    EXPECT_EQ(st.observed_batches_in_flight, 0u);

    // #3 arriving while follower #2 is still blocked sees no overlap.
    std::thread t3([&] {
        auto r = d3->Get({"rk1", "rk2"}, {b3, b3 + kValue}, kValue);
        EXPECT_FALSE(r[0].has_value());
        EXPECT_FALSE(r[1].has_value());
    });
    ASSERT_TRUE(gated.WaitCalls(3));
    st = client_.data()->GetStats();
    EXPECT_EQ(st.observed_remote_disk.keys, 6u);
    EXPECT_EQ(st.observed_remote_disk.dup_keys, 2u);
    EXPECT_EQ(st.observed_remote_disk.dup_batch_keys, 2u);

    gated.ReleaseAll();
    t2.join();
    t3.join();
    st = client_.data()->GetStats();
    EXPECT_EQ(st.observed_values_in_flight, 0u);
    EXPECT_EQ(st.observed_batches_in_flight, 0u);
    server.stop();
}

// Reader whole-batch SSD coalescing end-to-end (read-coalescing.md 3.5).
class CoalesceDiskTest : public DiskTierTest {
   protected:
    void Configure(RealClient::Options& o) override {
        DiskTierTest::Configure(o);
        o.read_coalesce = ReadCoalesceMode::kOn;
    }
};

TEST_F(CoalesceDiskTest, ReadsRightAndRendersOnlyOnModeMetrics) {
    ASSERT_TRUE(RescanDone(1));
    ASSERT_NE(client_.coalesce_copy_workers(), nullptr);
    EXPECT_EQ(client_.coalesce_copy_workers()->size(),
              options_.coalesce_copy_worker_threads);
    const auto keys = PutAndOffload(4);
    for (const auto& k : keys) master_.DropMemoryReplica(k);
    std::memset(buf_ + 4 * kMiB, 0, 4 * kValue);
    auto got = dummy_->Get(keys, Bufs(4, 4 * kMiB), kValue);
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(got[i].has_value()) << toString(got[i].error());
        EXPECT_TRUE(Same(buf_ + 4 * kMiB + i * kValue, kValue, 40 + i));
    }
    const std::string m = client_.RenderMetrics();
    EXPECT_EQ(m.find("mooncake_client_get_inflight_"), std::string::npos);
    EXPECT_EQ(Value(m, "mooncake_client_get_coalesced_keys_total",
                    {"source=\"ssd_local\""}),
              0);
    EXPECT_EQ(Value(m, "mooncake_client_get_coalesced_keys_total",
                    {"source=\"ssd_remote\""}),
              0);
    EXPECT_EQ(Value(m, "mooncake_client_get_coalesce_fallbacks_total"), 0);
    EXPECT_NE(m.find("mooncake_client_get_coalesce_copy_us_count"),
              std::string::npos);
    EXPECT_EQ(Value(m, "mooncake_client_get_coalesce_skipped_keys_total",
                    {"reason=\"fallback\""}),
              0);
    const auto st = client_.data()->GetStats();
    EXPECT_EQ(st.coalesce_flights_in_flight, 0u);
    EXPECT_EQ(st.coalesce_waiters_in_flight, 0u);
}

TEST_F(CoalesceDiskTest, RespectsExplicitCoalesceCopyWorkerThreads) {
    dummy_.reset();
    client_.Stop();

    options_.read_worker_threads = 4;
    options_.coalesce_copy_worker_threads = 2;
    options_.read_coalesce = ReadCoalesceMode::kOn;
    ASSERT_TRUE(client_.Start(options_));
    ASSERT_NE(client_.coalesce_copy_workers(), nullptr);
    EXPECT_EQ(client_.coalesce_copy_workers()->size(), 2u);
    client_.Stop();

    options_.coalesce_copy_worker_threads = 0;
    ASSERT_TRUE(client_.Start(options_));
    ASSERT_NE(client_.coalesce_copy_workers(), nullptr);
    EXPECT_EQ(client_.coalesce_copy_workers()->size(), 0u);
    client_.Stop();

    options_.coalesce_copy_worker_threads = 2;
    options_.read_coalesce = ReadCoalesceMode::kObserve;
    ASSERT_TRUE(client_.Start(options_));
    EXPECT_EQ(client_.coalesce_copy_workers(), nullptr);
    client_.Stop();

    options_.read_coalesce = ReadCoalesceMode::kOff;
    ASSERT_TRUE(client_.Start(options_));
    EXPECT_EQ(client_.coalesce_copy_workers(), nullptr);
}

class CoalesceBackupReadTest : public BackupReadTest {
   protected:
    void Configure(RealClient::Options& o) override {
        BackupReadTest::Configure(o);
        o.read_coalesce = ReadCoalesceMode::kOn;
    }
};

// Delegates real Push/Pull to `target`, pausing each Push on a OneShot gate
// so multiple concurrent readers deterministically coalesce on a real SSD.
struct GatedForwardPeer : mooncake::RealClient::PeerBackend {
    explicit GatedForwardPeer(PeerBackend* target, bool fail_push = false)
        : target_(target), fail_push_(fail_push) {}
    async_simple::coro::Lazy<lm::BatchGetIntoOffloadObjectV2Response> Push(
        std::vector<std::string> keys, std::vector<int64_t> sizes,
        std::string ep,
        std::vector<std::vector<lm::OffloadDestinationSlice>> dests,
        lm::Uuid id, lm::OffloadDestinationVersion ver) override {
        auto gate = std::make_shared<OneShot>();
        {
            std::lock_guard lock(mutex_);
            gates_.push_back(gate);
        }
        cv_.notify_all();
        co_await gate->Wait();
        if (fail_push_) {
            co_return lm::BatchGetIntoOffloadObjectV2Response{
                .error_code = static_cast<int32_t>(ErrorCode::OBJECT_NOT_FOUND),
                .operation_id = id,
                .status = lm::RemoteRestoreStatus::FAILED};
        }
        co_return co_await target_->Push(std::move(keys), std::move(sizes),
                                         std::move(ep), std::move(dests), id,
                                         ver);
    }
    lm::QueryRemoteRestoreResponse Fence(const lm::Uuid& id) override {
        return target_ ? target_->Fence(id)
                       : lm::QueryRemoteRestoreResponse{
                             .error_code =
                                 static_cast<int32_t>(ErrorCode::LEASE_EXPIRED),
                             .status = lm::RemoteRestoreStatus::FAILED};
    }
    async_simple::coro::Lazy<
        tl::expected<lm::BatchGetOffloadObjectResponse, ErrorCode>>
    Pull(std::vector<std::string> keys, std::vector<int64_t> sizes) override {
        if (!target_) {
            co_return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        }
        co_return co_await target_->Pull(std::move(keys), std::move(sizes));
    }
    bool Release(uint64_t id) override {
        return target_ ? target_->Release(id) : true;
    }
    bool WaitCalls(size_t n) {
        std::unique_lock lock(mutex_);
        return cv_.wait_for(lock, 5s, [&] { return gates_.size() >= n; });
    }
    size_t calls() {
        std::lock_guard lock(mutex_);
        return gates_.size();
    }
    void ReleaseAll() {
        std::vector<std::shared_ptr<OneShot>> all;
        {
            std::lock_guard lock(mutex_);
            all = gates_;
        }
        for (auto& g : all) g->Set();
    }

    PeerBackend* target_;
    bool fail_push_;
    std::mutex mutex_;
    std::condition_variable cv_;
    std::vector<std::shared_ptr<OneShot>> gates_;
};

TEST_F(CoalesceBackupReadTest, RemotePushCoalescesAndDeliversExactBytes) {
    const auto keys = OnOwnersDisk(2, "rcok");
    mooncake::RealClient stub;
    GatedForwardPeer proxy(owner_.remote_read());
    coro_rpc::coro_rpc_server server(1, 0);
    stub.SetPeerBackend(&proxy);
    server.register_handler<
        &mooncake::RealClient::get_offload_capabilities,
        &mooncake::RealClient::batch_get_into_offload_object_v3,
        &mooncake::RealClient::batch_get_into_offload_object_v2,
        &mooncake::RealClient::fence_remote_restore,
        &mooncake::RealClient::batch_get_offload_object,
        &mooncake::RealClient::release_offload_buffer>(&stub);
    ASSERT_FALSE(server.async_start().hasResult());
    const std::string ep = "127.0.0.1:" + std::to_string(server.port());
    for (size_t i = 0; i < keys.size(); ++i) {
        master_.AddObject(keys[i], DiskReplicaAt(ep, 985 + i));
    }

    auto make_dummy = [&] {
        auto d = std::make_unique<Dummy>(client_.rpc_port(),
                                         client_.ipc_socket_name());
        char* base = d->Share(2 * kValue);
        EXPECT_EQ(d->status, 0);
        return std::pair{std::move(d), base};
    };
    auto [d1, b1] = make_dummy();
    auto [d2, b2] = make_dummy();
    std::memset(b1, 0, 2 * kValue);
    std::memset(b2, 0, 2 * kValue);

    std::thread t1([&] {
        auto r = d1->Get(keys, {b1, b1 + kValue}, kValue);
        ASSERT_TRUE(r[0] && r[1]);
    });
    ASSERT_TRUE(proxy.WaitCalls(1));

    // Reversed key order joins the same remote batch flight.
    std::thread t2([&] {
        auto r = d2->Get({keys[1], keys[0]}, {b2, b2 + kValue}, kValue);
        ASSERT_TRUE(r[0] && r[1]);
    });
    ASSERT_TRUE(master_.WaitFor([&] {
        return client_.data()->GetStats().coalesce_waiters_in_flight == 1u;
    }));
    EXPECT_EQ(proxy.calls(), 1u);

    proxy.ReleaseAll();
    t1.join();
    t2.join();
    EXPECT_TRUE(Same(b1, kValue, 70));
    EXPECT_TRUE(Same(b1 + kValue, kValue, 71));
    EXPECT_TRUE(Same(b2, kValue, 71));
    EXPECT_TRUE(Same(b2 + kValue, kValue, 70));

    EXPECT_EQ(proxy.calls(), 1u);
    EXPECT_EQ(owner_.remote_read()->GetStats().pushes, 1u);
    const auto st = client_.data()->GetStats();
    EXPECT_EQ(st.remote_pushes, 1u);
    EXPECT_EQ(st.coalesced_remote_disk_keys, 2u);
    EXPECT_EQ(st.coalesced_remote_disk_bytes, 2u * kValue);
    EXPECT_EQ(st.coalesce_fallbacks, 0u);
    EXPECT_EQ(st.coalesce_flights_in_flight, 0u);
    EXPECT_EQ(st.coalesce_waiters_in_flight, 0u);
    EXPECT_EQ(Value(client_.RenderMetrics(),
                    "mooncake_client_get_coalesced_keys_total",
                    {"source=\"ssd_remote\""}),
              2);
    server.stop();
}

TEST_F(CoalesceBackupReadTest, CrossJoinAcrossTwoOwnersDoesNotDeadlock) {
    const auto keys_a = OnOwnersDisk(2, "rcxa");
    const auto keys_b = OnOwnersDisk(2, "rcxb");
    mooncake::RealClient stub_a, stub_b;
    GatedForwardPeer proxy_a(owner_.remote_read()),
        proxy_b(owner_.remote_read());
    coro_rpc::coro_rpc_server srv_a(1, 0), srv_b(1, 0);
    auto reg = [](coro_rpc::coro_rpc_server& s, mooncake::RealClient& st,
                  mooncake::RealClient::PeerBackend* p) {
        st.SetPeerBackend(p);
        s.register_handler<
            &mooncake::RealClient::get_offload_capabilities,
            &mooncake::RealClient::batch_get_into_offload_object_v3,
            &mooncake::RealClient::batch_get_into_offload_object_v2,
            &mooncake::RealClient::fence_remote_restore,
            &mooncake::RealClient::batch_get_offload_object,
            &mooncake::RealClient::release_offload_buffer>(&st);
        return !s.async_start().hasResult();
    };
    ASSERT_TRUE(reg(srv_a, stub_a, &proxy_a));
    ASSERT_TRUE(reg(srv_b, stub_b, &proxy_b));
    const std::string ep_a = "127.0.0.1:" + std::to_string(srv_a.port());
    const std::string ep_b = "127.0.0.1:" + std::to_string(srv_b.port());
    for (size_t i = 0; i < 2; ++i) {
        master_.AddObject(keys_a[i], DiskReplicaAt(ep_a, 990 + i));
        master_.AddObject(keys_b[i], DiskReplicaAt(ep_b, 994 + i));
    }

    auto make_dummy = [&] {
        auto d = std::make_unique<Dummy>(client_.rpc_port(),
                                         client_.ipc_socket_name());
        char* base = d->Share(4 * kValue);
        EXPECT_EQ(d->status, 0);
        return std::pair{std::move(d), base};
    };
    auto [d1, b1] = make_dummy();
    auto [d2, b2] = make_dummy();
    auto [d3, b3] = make_dummy();

    // d2 leads B; d1 leads A while waiting on B; d3 joins d1's A.
    // Releasing A alone must let d3 finish while B is still gated (proving a
    // mixed leader/waiter publishes its own flight without waiting on joined
    // flights, preventing cross-join deadlocks).
    std::thread t2([&] {
        auto r = d2->Get(keys_b, {b2, b2 + kValue}, kValue);
        ASSERT_TRUE(r[0] && r[1]);
    });
    ASSERT_TRUE(proxy_b.WaitCalls(1));

    std::thread t1([&] {
        auto r = d1->Get({keys_a[0], keys_a[1], keys_b[0], keys_b[1]},
                         {b1, b1 + kValue, b1 + 2 * kValue, b1 + 3 * kValue},
                         kValue);
        for (const auto& x : r) ASSERT_TRUE(x.has_value());
    });
    ASSERT_TRUE(proxy_a.WaitCalls(1));
    ASSERT_TRUE(master_.WaitFor([&] {
        return client_.data()->GetStats().coalesce_waiters_in_flight == 1u;
    }));

    std::thread t3([&] {
        auto r = d3->Get(keys_a, {b3, b3 + kValue}, kValue);
        ASSERT_TRUE(r[0] && r[1]);
    });
    ASSERT_TRUE(master_.WaitFor([&] {
        return client_.data()->GetStats().coalesce_waiters_in_flight == 2u;
    }));
    proxy_a.ReleaseAll();
    t3.join();
    proxy_b.ReleaseAll();
    t1.join();
    t2.join();

    EXPECT_EQ(proxy_a.calls(), 1u);
    EXPECT_EQ(proxy_b.calls(), 1u);
    EXPECT_TRUE(Same(b1, kValue, 70));
    EXPECT_TRUE(Same(b1 + kValue, kValue, 71));
    EXPECT_TRUE(Same(b1 + 2 * kValue, kValue, 70));
    EXPECT_TRUE(Same(b1 + 3 * kValue, kValue, 71));
    EXPECT_TRUE(Same(b2, kValue, 70));
    EXPECT_TRUE(Same(b2 + kValue, kValue, 71));
    EXPECT_TRUE(Same(b3, kValue, 70));
    EXPECT_TRUE(Same(b3 + kValue, kValue, 71));
    EXPECT_EQ(client_.data()->GetStats().coalesced_remote_disk_keys, 4u);
    EXPECT_EQ(client_.data()->GetStats().coalesce_flights_in_flight, 0u);
    srv_a.stop();
    srv_b.stop();
}

TEST_F(CoalesceBackupReadTest, FailedRemotePushFallsBackAndBothWinViaBackup) {
    const auto keys = OnOwnersDisk(2, "rcfb");
    mooncake::RealClient stub;
    GatedForwardPeer failing(nullptr, /*fail_push=*/true);
    coro_rpc::coro_rpc_server server(1, 0);
    stub.SetPeerBackend(&failing);
    server.register_handler<
        &mooncake::RealClient::get_offload_capabilities,
        &mooncake::RealClient::batch_get_into_offload_object_v3,
        &mooncake::RealClient::batch_get_into_offload_object_v2,
        &mooncake::RealClient::fence_remote_restore,
        &mooncake::RealClient::batch_get_offload_object,
        &mooncake::RealClient::release_offload_buffer>(&stub);
    ASSERT_FALSE(server.async_start().hasResult());
    const std::string ep = "127.0.0.1:" + std::to_string(server.port());
    for (const auto& k : keys) {
        master_.AddReplicaBefore(k, DiskReplicaAt(ep));
    }

    auto make_dummy = [&] {
        auto d = std::make_unique<Dummy>(client_.rpc_port(),
                                         client_.ipc_socket_name());
        char* base = d->Share(2 * kValue);
        EXPECT_EQ(d->status, 0);
        return std::pair{std::move(d), base};
    };
    auto [d1, b1] = make_dummy();
    auto [d2, b2] = make_dummy();

    std::thread t1([&] {
        auto r = d1->Get(keys, {b1, b1 + kValue}, kValue);
        ASSERT_TRUE(r[0] && r[1]);
    });
    ASSERT_TRUE(failing.WaitCalls(1));
    std::thread t2([&] {
        auto r = d2->Get(keys, {b2, b2 + kValue}, kValue);
        ASSERT_TRUE(r[0] && r[1]);
    });
    ASSERT_TRUE(master_.WaitFor([&] {
        return client_.data()->GetStats().coalesce_waiters_in_flight == 1u;
    }));
    // Release leader's failing push; waiter falls back and triggers a second
    // failing push before winning via Backup Read from owner_.
    failing.ReleaseAll();
    ASSERT_TRUE(failing.WaitCalls(2));
    failing.ReleaseAll();
    t1.join();
    t2.join();

    EXPECT_TRUE(Same(b1, kValue, 70));
    EXPECT_TRUE(Same(b1 + kValue, kValue, 71));
    EXPECT_TRUE(Same(b2, kValue, 70));
    EXPECT_TRUE(Same(b2 + kValue, kValue, 71));
    const auto st = client_.data()->GetStats();
    EXPECT_EQ(st.gets,
              4u);  // counted once per key, fallback not double-counted
    EXPECT_EQ(st.coalesce_fallbacks, 2u);
    EXPECT_EQ(st.coalesce_skipped_fallback, 2u);
    EXPECT_EQ(st.coalesce_skipped_backup_read, 4u);
    EXPECT_EQ(st.coalesce_flights_in_flight, 0u);
    EXPECT_EQ(st.coalesce_waiters_in_flight, 0u);
    server.stop();
}

TEST_F(CoalesceBackupReadTest, RealClientStopWithInFlightCoalescedWaiters) {
    const auto keys_a = OnOwnersDisk(2, "rcsa");
    const auto keys_b = OnOwnersDisk(2, "rcsb");
    mooncake::RealClient stub_a, stub_b;
    GatedForwardPeer proxy_a(nullptr, /*fail_push=*/true),
        proxy_b(nullptr, /*fail_push=*/true);
    coro_rpc::coro_rpc_server srv_a(1, 0), srv_b(1, 0);
    auto reg = [](coro_rpc::coro_rpc_server& s, mooncake::RealClient& st,
                  mooncake::RealClient::PeerBackend* p) {
        st.SetPeerBackend(p);
        s.register_handler<
            &mooncake::RealClient::get_offload_capabilities,
            &mooncake::RealClient::batch_get_into_offload_object_v3,
            &mooncake::RealClient::batch_get_into_offload_object_v2,
            &mooncake::RealClient::fence_remote_restore,
            &mooncake::RealClient::batch_get_offload_object,
            &mooncake::RealClient::release_offload_buffer>(&st);
        return !s.async_start().hasResult();
    };
    ASSERT_TRUE(reg(srv_a, stub_a, &proxy_a));
    ASSERT_TRUE(reg(srv_b, stub_b, &proxy_b));
    const std::string ep_a = "127.0.0.1:" + std::to_string(srv_a.port());
    const std::string ep_b = "127.0.0.1:" + std::to_string(srv_b.port());
    for (size_t i = 0; i < 2; ++i) {
        master_.AddObject(keys_a[i], DiskReplicaAt(ep_a, 996 + i));
        master_.AddObject(keys_b[i], DiskReplicaAt(ep_b, 998 + i));
    }

    auto make_dummy = [&] {
        auto d = std::make_unique<Dummy>(client_.rpc_port(),
                                         client_.ipc_socket_name());
        char* base = d->Share(4 * kValue);
        EXPECT_EQ(d->status, 0);
        return std::pair{std::move(d), base};
    };
    auto [d1, b1] = make_dummy();
    auto [d2, b2] = make_dummy();
    auto [d3, b3] = make_dummy();
    auto [d4, b4] = make_dummy();

    // d1 leads A, d2 leads B, d3 joins A, d4 joins BOTH A and B (leaving
    // d4's second waiter ticket unawaited while suspended on the first).
    std::thread t1(
        [&] { (void)d1->TryGet(keys_a, {b1, b1 + kValue}, kValue); });
    std::thread t2(
        [&] { (void)d2->TryGet(keys_b, {b2, b2 + kValue}, kValue); });
    ASSERT_TRUE(proxy_a.WaitCalls(1));
    ASSERT_TRUE(proxy_b.WaitCalls(1));

    std::thread t3(
        [&] { (void)d3->TryGet(keys_a, {b3, b3 + kValue}, kValue); });
    std::thread t4([&] {
        (void)d4->TryGet({keys_a[0], keys_a[1], keys_b[0], keys_b[1]},
                         {b4, b4 + kValue, b4 + 2 * kValue, b4 + 3 * kValue},
                         kValue);
    });
    ASSERT_TRUE(master_.WaitFor([&] {
        return client_.data()->GetStats().coalesce_waiters_in_flight == 3u;
    }));

    // Stop RealClient with both leaders and all three waiter tickets in flight.
    std::promise<void> stopped;
    std::thread stopper([&] {
        client_.Stop();
        stopped.set_value();
    });
    ASSERT_EQ(stopped.get_future().wait_for(15s), std::future_status::ready);
    stopper.join();

    proxy_a.ReleaseAll();
    proxy_b.ReleaseAll();
    t1.join();
    t2.join();
    t3.join();
    t4.join();
    srv_a.stop();
    srv_b.stop();
}

}  // namespace
}  // namespace mooncake::v2::real_client
