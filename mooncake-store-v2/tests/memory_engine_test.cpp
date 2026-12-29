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

// Memory engine tests. Two transfer engines over TCP in one process: one
// holds the segment, the other plays a peer host reading and writing it.
#include "mooncake_v2/memory_engine/memory_engine.h"

#include <dirent.h>
#include <fcntl.h>
#include <numa.h>
#include <numaif.h>
#include <sys/mman.h>
#include <unistd.h>

#include <atomic>
#include <cstring>
#include <fstream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "transfer_engine.h"

namespace mooncake::v2::memory_engine {
namespace {

using std::chrono::milliseconds;

constexpr uint64_t kMiB = 1ull << 20;

std::unique_ptr<TransferEngine> NewTcpEngine() {
    auto engine = std::make_unique<TransferEngine>(false);
    if (engine->init("P2PHANDSHAKE", "127.0.0.1:12345", "127.0.0.1", 12345) !=
        0) {
        return nullptr;
    }
    if (engine->installTransport("tcp", nullptr) == nullptr) return nullptr;
    return engine;
}

// The peer: reads and writes a remote segment through its own engine.
class Peer {
   public:
    bool Init() {
        engine_ = NewTcpEngine();
        if (!engine_) return false;
        buffer_.resize(8 * kMiB);
        return engine_->registerLocalMemory(buffer_.data(), buffer_.size(),
                                            kWildcardLocation, true, true) == 0;
    }
    ~Peer() {
        if (engine_) engine_->unregisterLocalMemory(buffer_.data());
    }

    // Reads `size` bytes at `remote_addr` of the segment at `endpoint`.
    bool Read(const std::string& endpoint, uint64_t remote_addr, size_t size,
              std::string* out) {
        if (!Transfer(endpoint, TransferRequest::READ, remote_addr, size)) {
            return false;
        }
        out->assign(buffer_.data(), size);
        return true;
    }
    bool Write(const std::string& endpoint, uint64_t remote_addr,
               const std::string& data) {
        std::memcpy(buffer_.data(), data.data(), data.size());
        return Transfer(endpoint, TransferRequest::WRITE, remote_addr,
                        data.size());
    }

   private:
    bool Transfer(const std::string& endpoint, TransferRequest::OpCode op,
                  uint64_t remote_addr, size_t size) {
        const SegmentHandle segment = engine_->openSegment(endpoint);
        if (segment == static_cast<SegmentHandle>(-1)) return false;
        const BatchID batch = engine_->allocateBatchID(1);
        TransferRequest request;
        request.opcode = op;
        request.source = buffer_.data();
        request.target_id = segment;
        request.target_offset = remote_addr;
        request.length = size;
        if (!engine_->submitTransfer(batch, {request}).ok()) {
            engine_->freeBatchID(batch);
            return false;
        }
        bool ok = false;
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (std::chrono::steady_clock::now() < deadline) {
            TransferStatus status;
            if (!engine_->getTransferStatus(batch, 0, status).ok()) break;
            if (status.s == Transport::TransferStatusEnum::COMPLETED) {
                ok = true;
                break;
            }
            if (status.s == Transport::TransferStatusEnum::FAILED) break;
            std::this_thread::sleep_for(milliseconds(1));
        }
        engine_->freeBatchID(batch);
        return ok;
    }

    std::unique_ptr<TransferEngine> engine_;
    std::vector<char> buffer_;
};

// Answers with configured results; can run a check while it is asked.
class FakeRegistrar : public SegmentRegistrar {
   public:
    void Register(const SegmentInfo& segment,
                  std::function<void(ErrorCode)> done) override {
        ++registers;
        registered = segment;
        if (on_register) on_register(segment);
        Answer(register_result, std::move(done));
    }
    void Unregister(milliseconds grace,
                    std::function<void(ErrorCode)> done) override {
        ++unregisters;
        last_grace = grace;
        if (on_unregister) on_unregister();
        if (!answer_unregister) {
            unanswered_ = std::move(done);
            return;
        }
        Answer(unregister_result, std::move(done));
    }
    ~FakeRegistrar() override {
        for (auto& t : threads_) t.join();
        // An answer after Close gave up waiting is dropped.
        if (unanswered_) unanswered_(ErrorCode::OK);
    }

    ErrorCode register_result = ErrorCode::OK;
    ErrorCode unregister_result = ErrorCode::OK;
    // Answer from another thread, as an RPC would.
    bool answer_async = true;
    // A stuck master: Unregister never answers (until destruction).
    bool answer_unregister = true;
    std::function<void(const SegmentInfo&)> on_register;
    std::function<void()> on_unregister;
    int registers = 0;
    int unregisters = 0;
    SegmentInfo registered;
    milliseconds last_grace{-1};

   private:
    void Answer(ErrorCode code, std::function<void(ErrorCode)> done) {
        if (!answer_async) {
            done(code);
            return;
        }
        threads_.emplace_back([code, done = std::move(done)] {
            std::this_thread::sleep_for(milliseconds(5));
            done(code);
        });
    }
    std::vector<std::thread> threads_;
    std::function<void(ErrorCode)> unanswered_;
};

bool Mapped(void* addr) {
    std::ifstream maps("/proc/self/maps");
    std::string line;
    const uintptr_t a = reinterpret_cast<uintptr_t>(addr);
    while (std::getline(maps, line)) {
        uintptr_t lo = 0, hi = 0;
        if (std::sscanf(line.c_str(), "%lx-%lx", &lo, &hi) == 2 && lo <= a &&
            a < hi) {
            return true;
        }
    }
    return false;
}

bool FdOpen(int fd) { return fd >= 0 && fcntl(fd, F_GETFD) != -1; }

// Maps the segment's files end to end elsewhere, as the real client does
// when the engine runs in its own process.
char* MapAll(const Layout& layout) {
    void* base = mmap(nullptr, layout.size, PROT_NONE,
                      MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
    if (base == MAP_FAILED) return nullptr;
    for (const auto& f : layout.files) {
        if (mmap(static_cast<char*>(base) + f.offset, f.size,
                 PROT_READ | PROT_WRITE, MAP_SHARED | MAP_FIXED, f.fd,
                 0) == MAP_FAILED) {
            munmap(base, layout.size);
            return nullptr;
        }
    }
    return static_cast<char*>(base);
}

size_t OpenFdCount() {
    size_t n = 0;
    DIR* dir = opendir("/proc/self/fd");
    while (dirent* e = readdir(dir)) n += e->d_name[0] != '.';
    closedir(dir);
    return n;
}

// The engines are shared by the whole suite: tearing one down takes about a
// second.
class MemoryEngineTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        te_ = NewTcpEngine().release();
        peer_ = new Peer;
        if (!peer_->Init()) {
            delete peer_;
            peer_ = nullptr;
        }
    }
    static void TearDownTestSuite() {
        delete peer_;
        delete te_;
        peer_ = nullptr;
        te_ = nullptr;
    }
    void SetUp() override {
        ASSERT_NE(te_, nullptr);
        ASSERT_NE(peer_, nullptr);
    }
    Options TcpOptions(uint64_t size) {
        return Options{.size_bytes = size,
                       .numa_nodes = {kNoNumaBinding},
                       .transfer_engine = te_,
                       .protocol = "tcp"};
    }

    static TransferEngine* te_;
    static Peer* peer_;
    FakeRegistrar registrar_;
};

TransferEngine* MemoryEngineTest::te_ = nullptr;
Peer* MemoryEngineTest::peer_ = nullptr;

TEST_F(MemoryEngineTest, RoundsTheSizeAndAlignsTheBase) {
    MemoryEngine engine;
    ASSERT_TRUE(engine.Open(TcpOptions(5 * kMiB), &registrar_));
    const Layout& layout = engine.layout();
    EXPECT_EQ(layout.size, 8 * kMiB);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(layout.base) % kSegmentAlignment, 0u);
    ASSERT_EQ(layout.regions.size(), 1u);
    EXPECT_EQ(layout.regions[0].offset, 0u);
    EXPECT_EQ(layout.regions[0].size, 8 * kMiB);
    EXPECT_EQ(layout.regions[0].numa_node, kNoNumaBinding);
    ASSERT_FALSE(layout.files.empty());
    EXPECT_LE(layout.files.size(), kSegmentFiles);
    uint64_t covered = 0;
    for (const auto& f : layout.files) {
        EXPECT_TRUE(FdOpen(f.fd));
        EXPECT_EQ(f.offset, covered);  // end to end
        covered += f.size;
    }
    EXPECT_EQ(covered, layout.size);

    const SegmentInfo& segment = engine.segment();
    EXPECT_EQ(segment.base, reinterpret_cast<uint64_t>(layout.base));
    EXPECT_EQ(segment.size, 8 * kMiB);
    EXPECT_EQ(segment.location, kWildcardLocation);
    EXPECT_EQ(segment.te_endpoint, te_->getLocalIpAndPort());
    EXPECT_EQ(segment.protocol, "tcp");
    EXPECT_EQ(segment.alignment, 4096u);
    EXPECT_NE(segment.segment_id, SegmentId{});
    EXPECT_EQ(registrar_.registers, 1);
    EXPECT_EQ(registrar_.registered.segment_id, segment.segment_id);
    EXPECT_TRUE(engine.GetStats().registered);
}

TEST_F(MemoryEngineTest, EachOpenGetsANewSegmentId) {
    MemoryEngine engine;
    ASSERT_TRUE(engine.Open(TcpOptions(4 * kMiB), &registrar_));
    const SegmentId first = engine.segment().segment_id;
    engine.Close(milliseconds{0});
    ASSERT_TRUE(engine.Open(TcpOptions(4 * kMiB), &registrar_));
    EXPECT_NE(engine.segment().segment_id, first);
}

TEST_F(MemoryEngineTest, PeerReadsAndWritesTheSegment) {
    MemoryEngine engine;
    ASSERT_TRUE(engine.Open(TcpOptions(8 * kMiB), &registrar_));
    char* base = static_cast<char*>(engine.layout().base);
    const std::string endpoint = engine.segment().te_endpoint;
    const uint64_t remote = engine.segment().base;

    for (uint64_t offset : {uint64_t{0}, 4 * kMiB - 100, 8 * kMiB - 4096}) {
        const std::string mine = "local@" + std::to_string(offset);
        std::memcpy(base + offset, mine.data(), mine.size());
        std::string got;
        ASSERT_TRUE(peer_->Read(endpoint, remote + offset, mine.size(), &got));
        EXPECT_EQ(got, mine);

        const std::string theirs = "peer@" + std::to_string(offset);
        ASSERT_TRUE(peer_->Write(endpoint, remote + offset, theirs));
        EXPECT_EQ(std::string(base + offset, theirs.size()), theirs);
    }
}

// What the real client does when the engine runs in its own process: map the
// memfds itself, translating replica addresses by offset.
TEST_F(MemoryEngineTest, AnotherMappingOfTheMemfdSharesTheMemory) {
    MemoryEngine engine;
    // Several files: a replica across their boundary reads whole.
    ASSERT_TRUE(engine.Open(TcpOptions(256 * kMiB), &registrar_));
    const Layout& layout = engine.layout();
    ASSERT_GT(layout.files.size(), 1u);
    void* other = MapAll(layout);
    ASSERT_NE(other, nullptr);
    ASSERT_NE(other, layout.base);

    const uint64_t replica = engine.segment().base + 12345;
    char* mine = static_cast<char*>(other) + (replica - engine.segment().base);
    std::memcpy(mine, "via the real client", 19);
    std::string got;
    ASSERT_TRUE(peer_->Read(engine.segment().te_endpoint, replica, 19, &got));
    EXPECT_EQ(got, "via the real client");

    ASSERT_TRUE(
        peer_->Write(engine.segment().te_endpoint, replica, "from a peer"));
    EXPECT_EQ(std::string(mine, 11), "from a peer");

    // Across the first two files' boundary.
    const uint64_t edge = layout.files[1].offset - 8;
    std::memcpy(static_cast<char*>(other) + edge, "0123456789abcdef", 16);
    ASSERT_TRUE(peer_->Read(engine.segment().te_endpoint,
                            engine.segment().base + edge, 16, &got));
    EXPECT_EQ(got, "0123456789abcdef");
    munmap(other, layout.size);
}

TEST_F(MemoryEngineTest, SegmentIsReachableBeforeItIsRegistered) {
    bool reachable = false;
    registrar_.on_register = [&](const SegmentInfo& segment) {
        reachable =
            peer_->Write(segment.te_endpoint, segment.base, "before mount");
    };
    MemoryEngine engine;
    ASSERT_TRUE(engine.Open(TcpOptions(4 * kMiB), &registrar_));
    EXPECT_TRUE(reachable);
    EXPECT_EQ(std::string(static_cast<char*>(engine.layout().base), 12),
              "before mount");
}

TEST_F(MemoryEngineTest, RefusedRegistrationLeavesNothingBehind) {
    void* base = nullptr;
    registrar_.register_result = ErrorCode::INTERNAL_ERROR;
    registrar_.on_register = [&](const SegmentInfo& segment) {
        base = reinterpret_cast<void*>(segment.base);
    };
    MemoryEngine engine;
    const size_t fds = OpenFdCount();
    auto opened = engine.Open(TcpOptions(4 * kMiB), &registrar_);
    ASSERT_FALSE(opened);
    EXPECT_EQ(opened.error(), ErrorCode::INTERNAL_ERROR);
    ASSERT_NE(base, nullptr);
    EXPECT_FALSE(Mapped(base));
    EXPECT_EQ(OpenFdCount(), fds);
    EXPECT_EQ(engine.layout().base, nullptr);
    EXPECT_EQ(registrar_.unregisters, 0);
    EXPECT_FALSE(engine.GetStats().registered);
}

TEST_F(MemoryEngineTest, CloseUnregistersBeforeFreeing) {
    MemoryEngine engine;
    ASSERT_TRUE(engine.Open(TcpOptions(4 * kMiB), &registrar_));
    const SegmentInfo segment = engine.segment();
    void* base = engine.layout().base;
    const int memfd = engine.layout().files.at(0).fd;
    bool reachable_while_unregistering = false;
    registrar_.on_unregister = [&] {
        reachable_while_unregistering =
            Mapped(base) &&
            peer_->Write(segment.te_endpoint, segment.base, "still here");
    };
    engine.Close(milliseconds{1500});
    EXPECT_EQ(registrar_.unregisters, 1);
    EXPECT_EQ(registrar_.last_grace, milliseconds{1500});
    EXPECT_TRUE(reachable_while_unregistering);
    EXPECT_FALSE(Mapped(base));
    EXPECT_FALSE(FdOpen(memfd));
    // The memory is unregistered from TE: the peer is refused.
    EXPECT_FALSE(peer_->Write(segment.te_endpoint, segment.base, "too late"));
}

TEST_F(MemoryEngineTest, CloseFreesEvenIfUnregisterFails) {
    registrar_.unregister_result = ErrorCode::INTERNAL_ERROR;
    MemoryEngine engine;
    ASSERT_TRUE(engine.Open(TcpOptions(4 * kMiB), &registrar_));
    void* base = engine.layout().base;
    engine.Close(milliseconds{0});
    EXPECT_EQ(registrar_.unregisters, 1);
    EXPECT_FALSE(Mapped(base));
    EXPECT_EQ(engine.layout().base, nullptr);
}

TEST_F(MemoryEngineTest, CloseFreesIfUnregisterDoesNotAnswer) {
    registrar_.answer_unregister = false;
    MemoryEngine engine;
    ASSERT_TRUE(engine.Open(TcpOptions(4 * kMiB), &registrar_));
    void* base = engine.layout().base;
    const auto start = std::chrono::steady_clock::now();
    engine.Close(milliseconds{100});
    const auto took = std::chrono::steady_clock::now() - start;
    EXPECT_GE(took, milliseconds{100} + kUnregisterMargin);
    EXPECT_LT(took, milliseconds{100} + kUnregisterMargin + milliseconds{3000});
    EXPECT_EQ(registrar_.unregisters, 1);
    EXPECT_FALSE(Mapped(base));
    EXPECT_FALSE(engine.GetStats().registered);
}

TEST_F(MemoryEngineTest, StatsFollowTheState) {
    MemoryEngine engine;
    EXPECT_EQ(engine.GetStats().state, Stats::State::kClosed);
    Stats while_registering;
    registrar_.on_register = [&](const SegmentInfo&) {
        while_registering = engine.GetStats();
    };
    Stats while_unregistering;
    registrar_.on_unregister = [&] { while_unregistering = engine.GetStats(); };
    ASSERT_TRUE(engine.Open(TcpOptions(8 * kMiB), &registrar_));
    EXPECT_EQ(while_registering.state, Stats::State::kOpening);
    EXPECT_FALSE(while_registering.registered);
    EXPECT_EQ(while_registering.segment_id, engine.segment().segment_id);
    const Stats open = engine.GetStats();
    EXPECT_EQ(open.state, Stats::State::kOpen);
    EXPECT_TRUE(open.registered);
    EXPECT_EQ(open.size_bytes, 8 * kMiB);
    EXPECT_EQ(open.segment_id, engine.segment().segment_id);
    ASSERT_EQ(open.regions.size(), 1u);
    EXPECT_EQ(open.regions[0].size, 8 * kMiB);
    engine.Close(milliseconds{0});
    EXPECT_EQ(while_unregistering.state, Stats::State::kClosing);
    EXPECT_TRUE(while_unregistering.registered);
    const Stats closed = engine.GetStats();
    EXPECT_EQ(closed.state, Stats::State::kClosed);
    EXPECT_FALSE(closed.registered);
    EXPECT_EQ(closed.size_bytes, 0u);
}

// A metrics thread reads the stats while Open and Close run.
TEST_F(MemoryEngineTest, StatsAreReadableFromAnyThread) {
    MemoryEngine engine;
    std::atomic<bool> done{false};
    std::atomic<uint64_t> reads{0};
    std::thread reader([&] {
        while (!done.load()) {
            const Stats stats = engine.GetStats();
            (void)stats.regions.size();
            reads.fetch_add(1);
        }
    });
    for (int i = 0; i < 3; ++i) {
        ASSERT_TRUE(engine.Open(TcpOptions(4 * kMiB), &registrar_));
        engine.Close(milliseconds{0});
    }
    done.store(true);
    reader.join();
    EXPECT_GT(reads.load(), 0u);
}

TEST_F(MemoryEngineTest, RegistrarMayAnswerInline) {
    registrar_.answer_async = false;
    MemoryEngine engine;
    ASSERT_TRUE(engine.Open(TcpOptions(4 * kMiB), &registrar_));
    engine.Close(milliseconds{0});
    EXPECT_EQ(registrar_.unregisters, 1);
}

TEST_F(MemoryEngineTest, DestructorCloses) {
    void* base = nullptr;
    {
        MemoryEngine engine;
        ASSERT_TRUE(engine.Open(TcpOptions(4 * kMiB), &registrar_));
        base = engine.layout().base;
    }
    EXPECT_EQ(registrar_.unregisters, 1);
    EXPECT_FALSE(Mapped(base));
}

TEST_F(MemoryEngineTest, CloseIsIdempotent) {
    MemoryEngine engine;
    engine.Close(milliseconds{0});
    ASSERT_TRUE(engine.Open(TcpOptions(4 * kMiB), &registrar_));
    engine.Close(milliseconds{0});
    engine.Close(milliseconds{0});
    EXPECT_EQ(registrar_.unregisters, 1);
}

TEST_F(MemoryEngineTest, RejectsBadOptions) {
    MemoryEngine engine;
    auto expect_invalid = [&](const Options& options,
                              SegmentRegistrar* registrar) {
        auto opened = engine.Open(options, registrar);
        ASSERT_FALSE(opened);
        EXPECT_EQ(opened.error(), ErrorCode::INVALID_PARAMS);
    };
    Options options = TcpOptions(0);
    expect_invalid(options, &registrar_);
    options = TcpOptions(4 * kMiB);
    expect_invalid(options, nullptr);
    options.transfer_engine = nullptr;
    expect_invalid(options, &registrar_);
    options = TcpOptions(4 * kMiB);
    options.protocol = "cxl";
    expect_invalid(options, &registrar_);
    options = TcpOptions(4 * kMiB);
    options.numa_nodes = {numa_available() < 0 ? 0 : numa_max_node() + 1};
    expect_invalid(options, &registrar_);
    options.numa_nodes = {0, 0};
    expect_invalid(options, &registrar_);
    EXPECT_EQ(registrar_.registers, 0);

    ASSERT_TRUE(engine.Open(TcpOptions(4 * kMiB), &registrar_));
    expect_invalid(TcpOptions(4 * kMiB), &registrar_);
    EXPECT_EQ(registrar_.registers, 1);
}

TEST_F(MemoryEngineTest, ReopeningLeaksNothing) {
    MemoryEngine engine;
    ASSERT_TRUE(engine.Open(TcpOptions(4 * kMiB), &registrar_));
    engine.Close(milliseconds{0});
    const size_t fds = OpenFdCount();
    for (int i = 0; i < 20; ++i) {
        ASSERT_TRUE(engine.Open(TcpOptions(4 * kMiB), &registrar_));
        engine.Close(milliseconds{0});
    }
    EXPECT_EQ(OpenFdCount(), fds);
}

std::vector<int> CandidateNodesOrEmpty() {
    auto nodes = ResolveNumaNodes({});
    return nodes ? *nodes : std::vector<int>{};
}

TEST(ResolveNumaNodesTest, DefaultIsEveryUsableNodeOrNoneWhenOne) {
    auto nodes = ResolveNumaNodes({});
    ASSERT_TRUE(nodes);
    if (numa_available() < 0 || numa_num_configured_nodes() <= 1) {
        EXPECT_TRUE(nodes->empty());
    } else {
        EXPECT_GE(nodes->size(), 2u);
    }
    auto unbound = ResolveNumaNodes({kNoNumaBinding});
    ASSERT_TRUE(unbound);
    EXPECT_TRUE(unbound->empty());
}

// The node each page of [addr, addr + size) sits on, one page per region.
int NodeOf(void* addr) {
    void* pages[1] = {addr};
    int status[1] = {-1};
    if (move_pages(0, 1, pages, nullptr, status, 0) != 0) return -1;
    return status[0];
}

TEST_F(MemoryEngineTest, SplitsEvenlyAcrossNumaNodes) {
    const std::vector<int> nodes = CandidateNodesOrEmpty();
    if (nodes.size() < 2) {
        GTEST_SKIP() << "needs at least two NUMA nodes";
    }
    Options options = TcpOptions(64 * kMiB);
    options.numa_nodes = {};
    MemoryEngine engine;
    ASSERT_TRUE(engine.Open(options, &registrar_));
    const Layout& layout = engine.layout();
    ASSERT_EQ(layout.regions.size(), nodes.size());
    EXPECT_EQ(layout.size % (kSegmentAlignment * nodes.size()), 0u);
    // Open faulted every page in.
    std::memset(layout.base, 1, layout.size);
    for (size_t i = 0; i < nodes.size(); ++i) {
        const Region& region = layout.regions[i];
        EXPECT_EQ(region.numa_node, nodes[i]);
        EXPECT_EQ(region.size, layout.size / nodes.size());
        EXPECT_EQ(region.offset, i * region.size);
        char* start = static_cast<char*>(layout.base) + region.offset;
        EXPECT_EQ(NodeOf(start), nodes[i]);
        EXPECT_EQ(NodeOf(start + region.size - 4096), nodes[i]);
    }
    // The rdma location names the nodes; tcp gets the wildcard.
    EXPECT_EQ(engine.segment().location, kWildcardLocation);
}

TEST_F(MemoryEngineTest, BindsToASingleListedNode) {
    const std::vector<int> nodes = CandidateNodesOrEmpty();
    if (nodes.size() < 2) {
        GTEST_SKIP() << "needs at least two NUMA nodes";
    }
    Options options = TcpOptions(8 * kMiB);
    options.numa_nodes = {nodes.back()};
    MemoryEngine engine;
    ASSERT_TRUE(engine.Open(options, &registrar_));
    ASSERT_EQ(engine.layout().regions.size(), 1u);
    EXPECT_EQ(engine.layout().regions[0].numa_node, nodes.back());
    std::memset(engine.layout().base, 1, engine.layout().size);
    EXPECT_EQ(NodeOf(engine.layout().base), nodes.back());
}

// The real client's mapping of the memfd follows the engine's binding: it is
// the memfd's shared policy, not the mapping's.
TEST_F(MemoryEngineTest, AnotherMappingFollowsTheBinding) {
    const std::vector<int> nodes = CandidateNodesOrEmpty();
    if (nodes.size() < 2) {
        GTEST_SKIP() << "needs at least two NUMA nodes";
    }
    Options options = TcpOptions(8 * kMiB);
    options.numa_nodes = {nodes.back()};
    MemoryEngine engine;
    ASSERT_TRUE(engine.Open(options, &registrar_));
    void* other = MapAll(engine.layout());
    ASSERT_NE(other, nullptr);
    std::memset(other, 1, engine.layout().size);
    EXPECT_EQ(NodeOf(other), nodes.back());
    // Each mapping has page tables of its own: the engine's mapping only
    // sees the page (move_pages says -ENOENT before) once it touches it.
    volatile char touched = *static_cast<char*>(engine.layout().base);
    EXPECT_EQ(touched, 1);
    EXPECT_EQ(NodeOf(engine.layout().base), nodes.back());
    munmap(other, engine.layout().size);
}

}  // namespace
}  // namespace mooncake::v2::memory_engine
