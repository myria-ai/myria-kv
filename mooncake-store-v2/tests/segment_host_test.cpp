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

// The memory engine handing its segment to the real client: in process, and
// over the unix socket as when it runs in a process of its own (both ends in
// this test process).
#include "mooncake_v2/memory_engine/segment_host.h"

#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

#include <gtest/gtest.h>

#include "transfer_engine.h"

namespace mooncake::v2::memory_engine {
namespace {

using namespace std::chrono_literals;
constexpr uint64_t kMiB = 1ull << 20;

class FakeHost : public SegmentHost {
   public:
    void OnRegister(const HostedSegment& segment,
                    std::function<void(ErrorCode)> done) override {
        std::lock_guard lock(mutex_);
        segments.push_back(segment);
        // The mapping is usable while the host is asked.
        if (segment.local_base) {
            std::memcpy(segment.local_base + 100, "from the host", 13);
        }
        Answer(register_result, std::move(done));
        cv_.notify_all();
    }
    void OnUnregister(std::chrono::milliseconds grace,
                      std::function<void(ErrorCode)> done) override {
        std::lock_guard lock(mutex_);
        last_grace = grace;
        ++unregisters;
        Answer(unregister_result, std::move(done));
        cv_.notify_all();
    }
    ~FakeHost() override {
        for (auto& t : threads_) t.join();
    }
    void OnLost() override {
        std::lock_guard lock(mutex_);
        ++lost;
        cv_.notify_all();
    }
    bool WaitFor(const std::function<bool()>& done) {
        std::unique_lock lock(mutex_);
        return cv_.wait_for(lock, 10s, done);
    }

    ErrorCode register_result = ErrorCode::OK;
    ErrorCode unregister_result = ErrorCode::OK;
    // Answer from another thread, as after a master RPC.
    bool answer_async = false;
    std::vector<HostedSegment> segments;
    std::chrono::milliseconds last_grace{-1};
    int unregisters = 0;
    int lost = 0;

   private:
    void Answer(ErrorCode code, std::function<void(ErrorCode)> done) {
        if (!answer_async) {
            done(code);
            return;
        }
        threads_.emplace_back([code, done = std::move(done)] {
            std::this_thread::sleep_for(5ms);
            done(code);
        });
    }

    std::mutex mutex_;
    std::condition_variable cv_;
    std::vector<std::thread> threads_;
};

// A unix socket bound to `path`, not listening; -1 on failure.
int BoundSocket(const std::string& path) {
    const int fd = socket(AF_UNIX, SOCK_SEQPACKET, 0);
    sockaddr_un addr;
    std::memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    std::strncpy(addr.sun_path, path.c_str(), sizeof(addr.sun_path) - 1);
    if (fd < 0 ||
        bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        if (fd >= 0) close(fd);
        return -1;
    }
    return fd;
}

std::unique_ptr<TransferEngine> NewTcpEngine() {
    auto engine = std::make_unique<TransferEngine>(false);
    if (engine->init("P2PHANDSHAKE", "127.0.0.1:12345", "127.0.0.1", 12345) !=
        0) {
        return nullptr;
    }
    if (engine->installTransport("tcp", nullptr) == nullptr) return nullptr;
    return engine;
}

class SegmentHostTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() { te_ = NewTcpEngine().release(); }
    static void TearDownTestSuite() {
        delete te_;
        te_ = nullptr;
    }
    void SetUp() override {
        ASSERT_NE(te_, nullptr);
        path_ = "/tmp/me_sock_" + std::to_string(getpid()) + "_" +
                ::testing::UnitTest::GetInstance()->current_test_info()->name();
        // Parameterized tests are named "Name/Param".
        std::replace(path_.begin() + 5, path_.end(), '/', '_');
    }
    void TearDown() override { ::unlink(path_.c_str()); }
    Options TcpOptions(uint64_t size = 4 * kMiB) {
        return Options{.size_bytes = size,
                       .numa_nodes = {kNoNumaBinding},
                       .transfer_engine = te_,
                       .protocol = "tcp"};
    }

    static TransferEngine* te_;
    std::string path_;
    FakeHost host_;
};

TransferEngine* SegmentHostTest::te_ = nullptr;

// ------------------------------------------------- both forms of the engine
//
// What the real client sees must not depend on where the engine runs: these
// run with the engine in the real client's process and in its own.

enum class Form { kInProcess, kSocket };

class HandoverTest : public SegmentHostTest,
                     public ::testing::WithParamInterface<Form> {
   protected:
    void SetUp() override {
        SegmentHostTest::SetUp();
        if (GetParam() == Form::kInProcess) {
            registrar_ = std::make_unique<InProcessRegistrar>(&host_, &engine_);
            return;
        }
        ASSERT_TRUE(listener_.Listen(path_, &host_));
        auto socket = std::make_unique<SocketRegistrar>(&engine_);
        ASSERT_TRUE(socket->Start(path_));
        registrar_ = std::move(socket);
    }
    void TearDown() override {
        engine_.Close(0ms);  // before the registrar goes
        registrar_.reset();
        listener_.Close();
        SegmentHostTest::TearDown();
    }
    tl::expected<void, ErrorCode> Open(uint64_t size = 4 * kMiB) {
        return engine_.Open(TcpOptions(size), registrar_.get());
    }

    MemoryEngineListener listener_;
    std::unique_ptr<SegmentRegistrar> registrar_;
    MemoryEngine engine_;
};

TEST_P(HandoverTest, HandsOverTheSegment) {
    // Several memfds: 16 of 4 MiB.
    ASSERT_TRUE(Open(64 * kMiB));
    ASSERT_EQ(host_.segments.size(), 1u);
    const HostedSegment& got = host_.segments[0];
    const SegmentInfo& info = engine_.segment();
    EXPECT_EQ(got.info.segment_id, info.segment_id);
    EXPECT_EQ(got.info.base, info.base);
    EXPECT_EQ(got.info.size, info.size);
    EXPECT_EQ(got.info.location, info.location);
    EXPECT_EQ(got.info.te_endpoint, info.te_endpoint);
    EXPECT_EQ(got.info.protocol, info.protocol);
    EXPECT_EQ(got.info.alignment, info.alignment);
    ASSERT_EQ(got.regions.size(), engine_.layout().regions.size());
    for (size_t i = 0; i < got.regions.size(); ++i) {
        EXPECT_EQ(got.regions[i].offset, engine_.layout().regions[i].offset);
        EXPECT_EQ(got.regions[i].size, engine_.layout().regions[i].size);
        EXPECT_EQ(got.regions[i].numa_node,
                  engine_.layout().regions[i].numa_node);
    }
    // The same memory, both ways, across a file boundary and to the end.
    char* engine_base = static_cast<char*>(engine_.layout().base);
    EXPECT_EQ(std::string(engine_base + 100, 13), "from the host");
    std::memcpy(engine_base + 4 * kMiB - 3, "engine", 6);
    EXPECT_EQ(std::string(got.local_base + 4 * kMiB - 3, 6), "engine");
    std::memcpy(got.local_base + info.size - 8, "the end", 7);
    EXPECT_EQ(std::string(engine_base + info.size - 8, 7), "the end");
}

TEST_P(HandoverTest, RefusedRegistrationFailsOpen) {
    host_.register_result = ErrorCode::INTERNAL_ERROR;
    auto opened = Open();
    ASSERT_FALSE(opened);
    EXPECT_EQ(opened.error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(engine_.layout().base, nullptr);
    // The freed segment is not offered again; the next Open is served.
    host_.register_result = ErrorCode::OK;
    ASSERT_TRUE(Open());
    ASSERT_EQ(host_.segments.size(), 2u);
    EXPECT_NE(host_.segments[0].info.segment_id,
              host_.segments[1].info.segment_id);
    EXPECT_EQ(host_.segments[1].info.segment_id, engine_.segment().segment_id);
}

TEST_P(HandoverTest, CloseUnregistersThroughTheHost) {
    ASSERT_TRUE(Open());
    engine_.Close(1500ms);
    EXPECT_EQ(host_.unregisters, 1);
    EXPECT_EQ(host_.last_grace, 1500ms);
    EXPECT_EQ(engine_.layout().base, nullptr);
    EXPECT_EQ(host_.lost, 0);
}

TEST_P(HandoverTest, CloseFreesIfTheHostFailsToUnregister) {
    host_.unregister_result = ErrorCode::INTERNAL_ERROR;
    ASSERT_TRUE(Open());
    engine_.Close(0ms);
    EXPECT_EQ(host_.unregisters, 1);
    EXPECT_EQ(engine_.layout().base, nullptr);
}

TEST_P(HandoverTest, EachOpenRegistersANewSegment) {
    ASSERT_TRUE(Open());
    engine_.Close(0ms);
    ASSERT_TRUE(Open());
    ASSERT_EQ(host_.segments.size(), 2u);
    EXPECT_NE(host_.segments[0].info.segment_id,
              host_.segments[1].info.segment_id);
    EXPECT_EQ(host_.segments[1].info.segment_id, engine_.segment().segment_id);
    EXPECT_EQ(std::string(host_.segments[1].local_base + 100, 13),
              "from the host");
    EXPECT_EQ(host_.unregisters, 1);
}

TEST_P(HandoverTest, HostMayAnswerFromAnotherThread) {
    host_.answer_async = true;
    ASSERT_TRUE(Open());
    engine_.Close(0ms);
    EXPECT_EQ(host_.unregisters, 1);
}

INSTANTIATE_TEST_SUITE_P(BothForms, HandoverTest,
                         ::testing::Values(Form::kInProcess, Form::kSocket),
                         [](const ::testing::TestParamInfo<Form>& info) {
                             return info.param == Form::kInProcess
                                        ? "InProcess"
                                        : "Socket";
                         });

// -------------------------------------------------- engine in its own process

TEST_F(SegmentHostTest, OpenWaitsForARealClient) {
    MemoryEngine engine;
    SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(path_));  // nobody listens yet
    auto opened = std::async(std::launch::async, [&] {
        return engine.Open(TcpOptions(), &registrar).has_value();
    });
    EXPECT_EQ(opened.wait_for(300ms), std::future_status::timeout);
    MemoryEngineListener listener;
    ASSERT_TRUE(listener.Listen(path_, &host_));
    EXPECT_TRUE(opened.get());
    ASSERT_EQ(host_.segments.size(), 1u);
    // Its own mapping of the same memory.
    EXPECT_NE(host_.segments[0].local_base, engine.layout().base);
    engine.Close(0ms);  // before the registrar goes
}

TEST_F(SegmentHostTest, StopWhileOpenWaitsFailsIt) {
    MemoryEngine engine;
    SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(path_));
    auto opened = std::async(std::launch::async, [&] {
        return engine.Open(TcpOptions(), &registrar);
    });
    std::this_thread::sleep_for(100ms);
    registrar.Stop();
    auto result = opened.get();
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

// A real client that restarts gets the same segment, its data intact: the
// engine reconnects.
TEST_F(SegmentHostTest, RestartedRealClientGetsTheSameSegment) {
    MemoryEngine engine;
    SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(path_));
    auto first = std::make_unique<MemoryEngineListener>();
    ASSERT_TRUE(first->Listen(path_, &host_));
    ASSERT_TRUE(engine.Open(TcpOptions(), &registrar));
    std::memcpy(host_.segments[0].local_base + 9000, "kept", 4);
    first.reset();  // the real client exits (or crashes)
    for (int i = 0; i < 500 && registrar.connected(); ++i) {
        std::this_thread::sleep_for(10ms);
    }
    EXPECT_FALSE(registrar.connected());
    EXPECT_EQ(host_.lost, 0);  // the engine is still there

    FakeHost second_host;
    MemoryEngineListener second;
    ASSERT_TRUE(second.Listen(path_, &second_host));
    ASSERT_TRUE(
        second_host.WaitFor([&] { return second_host.segments.size() == 1; }));
    const HostedSegment& again = second_host.segments[0];
    EXPECT_EQ(again.info.segment_id, engine.segment().segment_id);
    EXPECT_EQ(again.info.base, engine.segment().base);
    EXPECT_EQ(std::string(again.local_base + 9000, 4), "kept");
    engine.Close(0ms);
    EXPECT_EQ(second_host.unregisters, 1);
}

// A real client that crashed leaves its socket file: the next one replaces
// it, and the engine finds it there.
TEST_F(SegmentHostTest, CrashedRealClientsSocketFileIsReplaced) {
    const int stale = BoundSocket(path_);
    ASSERT_GE(stale, 0);
    close(stale);  // bound, never listened: as after a crash
    MemoryEngineListener listener;
    ASSERT_TRUE(listener.Listen(path_, &host_));
    MemoryEngine engine;
    SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(path_));
    ASSERT_TRUE(engine.Open(TcpOptions(), &registrar));
    engine.Close(0ms);
}

TEST_F(SegmentHostTest, SecondRealClientCannotTakeTheSocket) {
    MemoryEngineListener listener;
    ASSERT_TRUE(listener.Listen(path_, &host_));
    FakeHost other_host;
    MemoryEngineListener other;
    auto listened = other.Listen(path_, &other_host);
    ASSERT_FALSE(listened);
    EXPECT_EQ(listened.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    // The first still gets its engine.
    MemoryEngine engine;
    SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(path_));
    ASSERT_TRUE(engine.Open(TcpOptions(), &registrar));
    EXPECT_EQ(host_.segments.size(), 1u);
    engine.Close(0ms);
}

TEST_F(SegmentHostTest, SecondEngineIsRefused) {
    MemoryEngineListener listener;
    ASSERT_TRUE(listener.Listen(path_, &host_));
    MemoryEngine engine;
    SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(path_));
    ASSERT_TRUE(engine.Open(TcpOptions(), &registrar));

    MemoryEngine other;
    SocketRegistrar other_registrar(&other);
    ASSERT_TRUE(other_registrar.Start(path_));
    auto opened = std::async(std::launch::async, [&] {
        return other.Open(TcpOptions(), &other_registrar);
    });
    EXPECT_EQ(opened.wait_for(500ms), std::future_status::timeout);
    other_registrar.Stop();
    EXPECT_FALSE(opened.get());
    EXPECT_EQ(host_.segments.size(), 1u);
    engine.Close(0ms);
    EXPECT_EQ(host_.lost, 0);
}

// A real client that cannot decode the engine's messages (or the other way
// round) answers with an error: Open fails instead of waiting forever.
TEST_F(SegmentHostTest, IncompatibleRealClientFailsOpen) {
    const int server = BoundSocket(path_);
    ASSERT_GE(server, 0);
    ASSERT_EQ(listen(server, 1), 0);
    MemoryEngine engine;
    SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(path_));
    auto opened = std::async(std::launch::async, [&] {
        return engine.Open(TcpOptions(), &registrar);
    });
    const int conn = accept(server, nullptr, nullptr);
    ASSERT_GE(conn, 0);
    // Take the register message, its fds closed with the socket.
    char buffer[4096];
    ASSERT_GT(recv(conn, buffer, sizeof(buffer), 0), 0);
    const char reply[] = "not a mooncake message";
    ASSERT_GT(send(conn, reply, sizeof(reply), 0), 0);
    auto result = opened.get();
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    close(conn);
    close(server);
}

// An engine exiting after it unregistered is not a loss.
TEST_F(SegmentHostTest, ExitAfterUnregisteringIsNotALoss) {
    MemoryEngineListener listener;
    ASSERT_TRUE(listener.Listen(path_, &host_));
    MemoryEngine engine;
    SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(path_));
    ASSERT_TRUE(engine.Open(TcpOptions(), &registrar));
    engine.Close(0ms);
    registrar.Stop();  // the engine process exits
    for (int i = 0; i < 500 && listener.connected(); ++i) {
        std::this_thread::sleep_for(10ms);
    }
    EXPECT_FALSE(listener.connected());
    EXPECT_EQ(host_.lost, 0);
}

TEST_F(SegmentHostTest, CloseWithoutARealClientStillFrees) {
    MemoryEngine engine;
    SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(path_));
    {
        MemoryEngineListener listener;
        ASSERT_TRUE(listener.Listen(path_, &host_));
        ASSERT_TRUE(engine.Open(TcpOptions(), &registrar));
    }
    for (int i = 0; i < 500 && registrar.connected(); ++i) {
        std::this_thread::sleep_for(10ms);
    }
    engine.Close(0ms);  // Unregister fails: nobody to ask
    EXPECT_EQ(engine.layout().base, nullptr);
    EXPECT_EQ(host_.unregisters, 0);
}

// The engine going away without unregistering (crash, kill): the real
// client unmounts the segment at once, then takes the restarted engine's
// new segment.
TEST_F(SegmentHostTest, EngineLossIsReportedAndARestartServed) {
    MemoryEngineListener listener;
    ASSERT_TRUE(listener.Listen(path_, &host_));
    {
        MemoryEngine engine;
        SocketRegistrar registrar(&engine);
        ASSERT_TRUE(registrar.Start(path_));
        ASSERT_TRUE(engine.Open(TcpOptions(), &registrar));
        registrar.Stop();  // the socket closes as when the process dies
        EXPECT_TRUE(host_.WaitFor([&] { return host_.lost == 1; }));
        // The engine itself is still open here; it frees on Close
        // (Unregister fails: the registrar is stopped).
        engine.Close(0ms);
    }
    MemoryEngine restarted;
    SocketRegistrar registrar(&restarted);
    ASSERT_TRUE(registrar.Start(path_));
    ASSERT_TRUE(restarted.Open(TcpOptions(), &registrar));
    ASSERT_EQ(host_.segments.size(), 2u);
    EXPECT_NE(host_.segments[1].info.segment_id,
              host_.segments[0].info.segment_id);
    EXPECT_EQ(host_.segments[1].info.segment_id,
              restarted.segment().segment_id);
    restarted.Close(0ms);
    EXPECT_EQ(host_.unregisters, 1);
    EXPECT_EQ(host_.lost, 1);
}

// A segment registered again on one connection (the engine closed and
// opened again) is reported lost like the first.
TEST_F(SegmentHostTest, SecondSegmentOnOneConnectionIsReportedLost) {
    MemoryEngineListener listener;
    ASSERT_TRUE(listener.Listen(path_, &host_));
    MemoryEngine engine;
    SocketRegistrar registrar(&engine);
    ASSERT_TRUE(registrar.Start(path_));
    ASSERT_TRUE(engine.Open(TcpOptions(), &registrar));
    engine.Close(0ms);
    ASSERT_TRUE(engine.Open(TcpOptions(), &registrar));
    registrar.Stop();
    EXPECT_TRUE(host_.WaitFor([&] { return host_.lost == 1; }));
    engine.Close(0ms);
}

}  // namespace
}  // namespace mooncake::v2::memory_engine
