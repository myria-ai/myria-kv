#include "client_identity.h"

#include <gtest/gtest.h>
#include <sys/file.h>
#include <sys/wait.h>
#include <unistd.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>

#include <deque>
#include <filesystem>
#include <fstream>
#include <sstream>

#include <set>

#include "storage_backend.h"

namespace mooncake {
namespace {

namespace fs = std::filesystem;

class ClientIdentityTest : public ::testing::Test {
   protected:
    void SetUp() override {
        dir_ =
            fs::temp_directory_path() /
            ("client_identity_test_" + std::to_string(getpid()) + "_" +
             ::testing::UnitTest::GetInstance()->current_test_info()->name());
        fs::remove_all(dir_);
        fs::create_directories(dir_);
    }
    void TearDown() override { fs::remove_all(dir_); }

    void WriteRaw(const std::string& content) {
        std::ofstream out(dir_ / kClientIdentityFileName);
        out << content;
    }

    std::string ReadRaw() {
        std::ifstream in(dir_ / kClientIdentityFileName);
        std::stringstream ss;
        ss << in.rdbuf();
        return ss.str();
    }

    static ClientIdentity Sample() {
        ClientIdentity identity;
        identity.source = ClientIdentitySource::kClient;
        identity.client_id =
            UUID{10181946910053150041ULL, 5944405268689361288ULL};
        identity.host = "100.70.1.18";
        identity.offload_port = 41459;
        identity.te_endpoint = "100.70.1.18:16256";
        identity.memory_segments.push_back(
            {UUID{5135038886994181065ULL, 14403569400600022675ULL},
             "100.70.1.18:13043"});
        identity.retired_segments.push_back(UUID{7, 8});
        identity.resync_complete = true;
        identity.written_at_ms = 1762400000000;
        return identity;
    }

    fs::path dir_;
};

TEST_F(ClientIdentityTest, MissingFileReadsAsNoIdentity) {
    auto result = ReadClientIdentity(dir_.string());
    ASSERT_TRUE(result.has_value()) << result.error();
    EXPECT_FALSE(result->has_value());
}

TEST_F(ClientIdentityTest, WriteThenReadRoundTrips) {
    const auto written = Sample();
    ASSERT_TRUE(WriteClientIdentity(dir_.string(), written).has_value());

    auto result = ReadClientIdentity(dir_.string());
    ASSERT_TRUE(result.has_value()) << result.error();
    ASSERT_TRUE(result->has_value());
    const auto& read = **result;
    EXPECT_EQ(read.source, ClientIdentitySource::kClient);
    EXPECT_EQ(read.client_id, written.client_id);
    EXPECT_EQ(read.host, written.host);
    EXPECT_EQ(read.offload_port, written.offload_port);
    EXPECT_EQ(read.te_endpoint, written.te_endpoint);
    ASSERT_EQ(read.memory_segments.size(), 1u);
    EXPECT_EQ(read.memory_segments[0].id, written.memory_segments[0].id);
    EXPECT_EQ(read.memory_segments[0].name, written.memory_segments[0].name);
    ASSERT_EQ(read.retired_segments.size(), 1u);
    EXPECT_EQ(read.retired_segments[0], written.retired_segments[0]);
    EXPECT_TRUE(read.resync_complete);
    EXPECT_EQ(read.written_at_ms, written.written_at_ms);

    auto incomplete = written;
    incomplete.resync_complete = false;
    ASSERT_TRUE(WriteClientIdentity(dir_.string(), incomplete).has_value());
    result = ReadClientIdentity(dir_.string());
    ASSERT_TRUE(result.has_value() && result->has_value());
    EXPECT_FALSE((*result)->resync_complete);
}

// The pre-upgrade tool writes the file from Python; ids are the
// "first-second" strings the master admin API returns.
TEST_F(ClientIdentityTest, ReadsTheFileThePreUpgradeToolWrites) {
    WriteRaw(R"({
  "version": 1,
  "source": "preupgrade",
  "client_id": "10181946910053150041-5944405268689361288",
  "host": "100.70.1.18",
  "offload_port": 41459,
  "te_endpoint": "100.70.1.18:16256",
  "memory_segments": [
    {"id": "5135038886994181065-14403569400600022675",
     "name": "100.70.1.18:13043"}
  ],
  "retired_segments": [],
  "written_at_ms": 1762400000000,
  "tool_note": "fields the client does not know are ignored"
})");
    auto result = ReadClientIdentity(dir_.string());
    ASSERT_TRUE(result.has_value()) << result.error();
    ASSERT_TRUE(result->has_value());
    EXPECT_EQ((*result)->source, ClientIdentitySource::kPreUpgrade);
    EXPECT_EQ((*result)->client_id,
              (UUID{10181946910053150041ULL, 5944405268689361288ULL}));
    EXPECT_EQ((*result)->offload_port, 41459);
    ASSERT_EQ((*result)->memory_segments.size(), 1u);
    EXPECT_TRUE((*result)->retired_segments.empty());
    // A file without resync_complete (the tool's first version, or a
    // client before the field) is read as not known complete: a successor
    // reuses the id and rescans.
    EXPECT_FALSE((*result)->resync_complete);
}

TEST_F(ClientIdentityTest, MalformedFilesAreRejected) {
    const std::string valid_tail =
        R"("host": "h", "offload_port": 40000, "te_endpoint": "h:16000",
           "memory_segments": [], "retired_segments": [], "written_at_ms": 1})";
    const std::vector<std::pair<std::string, std::string>> cases = {
        {"not json", "{"},
        {"empty", ""},
        {"unknown version",
         R"({"version": 2, "source": "client", "client_id": "1-2", )" +
             valid_tail},
        {"unknown source",
         R"({"version": 1, "source": "other", "client_id": "1-2", )" +
             valid_tail},
        {"bad client id",
         R"({"version": 1, "source": "client", "client_id": "12", )" +
             valid_tail},
        {"zero client id",
         R"({"version": 1, "source": "client", "client_id": "0-0", )" +
             valid_tail},
        {"port out of range",
         R"({"version": 1, "source": "client", "client_id": "1-2",
             "host": "h", "offload_port": 70000, "te_endpoint": "h:1",
             "memory_segments": [], "retired_segments": [],
             "written_at_ms": 1})"},
        {"zero port",
         R"({"version": 1, "source": "client", "client_id": "1-2",
             "host": "h", "offload_port": 0, "te_endpoint": "h:1",
             "memory_segments": [], "retired_segments": [],
             "written_at_ms": 1})"},
        {"empty host",
         R"({"version": 1, "source": "client", "client_id": "1-2",
             "host": "", "offload_port": 40000, "te_endpoint": "h:1",
             "memory_segments": [], "retired_segments": [],
             "written_at_ms": 1})"},
        {"bad segment id",
         R"({"version": 1, "source": "client", "client_id": "1-2",
             "host": "h", "offload_port": 40000, "te_endpoint": "h:1",
             "memory_segments": [{"id": "x", "name": "h:1"}],
             "retired_segments": [], "written_at_ms": 1})"},
        {"bad retired id",
         R"({"version": 1, "source": "client", "client_id": "1-2",
             "host": "h", "offload_port": 40000, "te_endpoint": "h:1",
             "memory_segments": [], "retired_segments": ["-"],
             "written_at_ms": 1})"},
    };
    for (const auto& [name, content] : cases) {
        WriteRaw(content);
        auto result = ReadClientIdentity(dir_.string());
        ASSERT_FALSE(result.has_value()) << name;
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS) << name;
    }
}

TEST_F(ClientIdentityTest, WriteReplacesTheFileAndLeavesNoTemporary) {
    auto first = Sample();
    ASSERT_TRUE(WriteClientIdentity(dir_.string(), first).has_value());
    auto second = Sample();
    second.client_id = UUID{1, 2};
    second.memory_segments.clear();
    second.retired_segments = {UUID{3, 4}, UUID{5, 6}};
    ASSERT_TRUE(WriteClientIdentity(dir_.string(), second).has_value());

    auto result = ReadClientIdentity(dir_.string());
    ASSERT_TRUE(result.has_value() && result->has_value());
    EXPECT_EQ((*result)->client_id, (UUID{1, 2}));
    EXPECT_TRUE((*result)->memory_segments.empty());
    EXPECT_EQ((*result)->retired_segments.size(), 2u);

    for (const auto& entry : fs::directory_iterator(dir_)) {
        EXPECT_EQ(entry.path().filename(), kClientIdentityFileName)
            << "left behind: " << entry.path();
    }
}

TEST_F(ClientIdentityTest, WriteFailsWhenTheDirectoryIsMissing) {
    auto result = WriteClientIdentity((dir_ / "missing").string(), Sample());
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::FILE_WRITE_FAIL);
}

TEST_F(ClientIdentityTest, DirectoryLockIsExclusive) {
    auto first = ClientDirectoryLock::Acquire(dir_.string());
    ASSERT_TRUE(first.has_value()) << first.error();

    // flock is per open file description: a second open in the same process
    // conflicts the same way another process would.
    auto second = ClientDirectoryLock::Acquire(dir_.string());
    ASSERT_FALSE(second.has_value());
    EXPECT_EQ(second.error(), ErrorCode::FILE_LOCK_FAIL);

    *first = ClientDirectoryLock();  // release
    auto third = ClientDirectoryLock::Acquire(dir_.string());
    EXPECT_TRUE(third.has_value());
}

TEST_F(ClientIdentityTest, DirectoryLockIsReleasedWhenTheHolderExits) {
    int ready[2];
    ASSERT_EQ(pipe(ready), 0);
    const pid_t child = fork();
    ASSERT_GE(child, 0);
    if (child == 0) {
        close(ready[0]);
        auto lock = ClientDirectoryLock::Acquire(dir_.string());
        char c = lock.has_value() ? '1' : '0';
        (void)!write(ready[1], &c, 1);
        pause();  // killed below, the way a client is
        _exit(0);
    }
    close(ready[1]);
    char c = 0;
    ASSERT_EQ(read(ready[0], &c, 1), 1);
    close(ready[0]);
    ASSERT_EQ(c, '1');

    EXPECT_FALSE(ClientDirectoryLock::Acquire(dir_.string()).has_value());
    kill(child, SIGKILL);
    int status = 0;
    waitpid(child, &status, 0);
    EXPECT_TRUE(ClientDirectoryLock::Acquire(dir_.string()).has_value());
}

TEST_F(ClientIdentityTest, LockFailsWhenTheDirectoryIsMissing) {
    auto lock = ClientDirectoryLock::Acquire((dir_ / "missing").string());
    ASSERT_FALSE(lock.has_value());
    EXPECT_EQ(lock.error(), ErrorCode::FILE_OPEN_FAIL);
}

// Both files live in the SSD directory: the bucket backend must neither
// load them nor delete them as orphans.
TEST_F(ClientIdentityTest, BucketBackendKeepsTheIdentityAndLockFiles) {
    auto lock = ClientDirectoryLock::Acquire(dir_.string());
    ASSERT_TRUE(lock.has_value());
    ASSERT_TRUE(WriteClientIdentity(dir_.string(), Sample()).has_value());

    FileStorageConfig config;
    config.storage_filepath = dir_.string();
    BucketBackendConfig bucket_config;
    BucketStorageBackend backend(config, bucket_config);
    ASSERT_TRUE(backend.Init().has_value());

    EXPECT_TRUE(fs::exists(dir_ / kClientIdentityFileName));
    EXPECT_TRUE(fs::exists(dir_ / kClientDirectoryLockFileName));
    auto result = ReadClientIdentity(dir_.string());
    ASSERT_TRUE(result.has_value() && result->has_value());
}

// ---- reuse checks that need no master ----

ClientIdentity ReusableIdentity() {
    ClientIdentity identity;
    identity.client_id = UUID{11, 12};
    identity.host = "100.70.1.18";
    identity.offload_port = 41459;
    identity.te_endpoint = "100.70.1.18:16256";
    identity.memory_segments = {{UUID{21, 22}, "100.70.1.18:13043"},
                                {UUID{23, 24}, "100.70.1.18:13044"}};
    identity.retired_segments = {UUID{25, 26}, UUID{21, 22}};
    return identity;
}

ClientIdReuseLocalFacts MatchingFacts() {
    ClientIdReuseLocalFacts facts;
    facts.host = "100.70.1.18";
    facts.bound_offload_port = 41459;
    facts.ssd_capacity_bytes = 4LL << 40;
    return facts;
}

TEST(ClientIdReuseCheckTest, MatchingFactsAllowReuse) {
    EXPECT_EQ(CheckClientIdReusable(ReusableIdentity(), MatchingFacts()),
              ClientIdReuseResult::kReused);
}

TEST(ClientIdReuseCheckTest, EachMismatchHasItsOwnResult) {
    const auto identity = ReusableIdentity();
    {
        auto facts = MatchingFacts();
        facts.host = "100.70.1.19";
        EXPECT_EQ(CheckClientIdReusable(identity, facts),
                  ClientIdReuseResult::kHostChanged);
    }
    {
        auto facts = MatchingFacts();
        facts.bound_offload_port = 41460;
        EXPECT_EQ(CheckClientIdReusable(identity, facts),
                  ClientIdReuseResult::kOffloadPortUnavailable);
    }
    {
        auto facts = MatchingFacts();
        facts.bound_offload_port.reset();
        EXPECT_EQ(CheckClientIdReusable(identity, facts),
                  ClientIdReuseResult::kNotApplicable);
    }
    {
        auto facts = MatchingFacts();
        facts.ssd_capacity_bytes = 0;
        EXPECT_EQ(CheckClientIdReusable(identity, facts),
                  ClientIdReuseResult::kNotApplicable);
    }
    {
        auto facts = MatchingFacts();
        facts.fixed_te_endpoint = identity.te_endpoint;
        EXPECT_EQ(CheckClientIdReusable(identity, facts),
                  ClientIdReuseResult::kTransferEndpointUnchanged);
        facts.fixed_te_endpoint = "100.70.1.18:13999";
        EXPECT_EQ(CheckClientIdReusable(identity, facts),
                  ClientIdReuseResult::kReused);
    }
}

TEST(ClientIdReuseCheckTest, ResultsHaveDistinctNames) {
    std::set<std::string> names;
    for (auto result :
         {ClientIdReuseResult::kReused, ClientIdReuseResult::kNotApplicable,
          ClientIdReuseResult::kDirectoryLocked,
          ClientIdReuseResult::kNoIdentityFile,
          ClientIdReuseResult::kIdentityUnreadable,
          ClientIdReuseResult::kHostChanged,
          ClientIdReuseResult::kOffloadPortUnavailable,
          ClientIdReuseResult::kTransferEndpointUnchanged,
          ClientIdReuseResult::kRegistrationGone,
          ClientIdReuseResult::kMasterUnavailable}) {
        EXPECT_TRUE(names.insert(ClientIdReuseResultName(result)).second);
    }
}

// ---- the master half ----

class FakeReuseOps : public ClientIdReuseMasterOps {
   public:
    tl::expected<void, ErrorCode> ProbeLocalDisk(
        const UUID& client_id, int64_t capacity_bytes) override {
        probes.push_back({client_id, capacity_bytes});
        return Next(probe_answers);
    }
    tl::expected<void, ErrorCode> UnmountSegment(
        const UUID& client_id, const UUID& segment_id) override {
        unmounts.push_back({client_id, segment_id});
        auto it = unmount_answers.find(segment_id);
        if (it == unmount_answers.end()) {
            return {};
        }
        return Next(it->second);
    }

    // Answers in order; the last one repeats. Empty means OK.
    std::deque<ErrorCode> probe_answers;
    std::map<UUID, std::deque<ErrorCode>> unmount_answers;
    std::vector<std::pair<UUID, int64_t>> probes;
    std::vector<std::pair<UUID, UUID>> unmounts;

   private:
    static tl::expected<void, ErrorCode> Next(std::deque<ErrorCode>& answers) {
        if (answers.empty()) {
            return {};
        }
        const ErrorCode answer = answers.front();
        if (answers.size() > 1) {
            answers.pop_front();
        }
        if (answer == ErrorCode::OK) {
            return {};
        }
        return tl::make_unexpected(answer);
    }
};

struct RecordedSleeps {
    std::vector<std::chrono::milliseconds> sleeps;
    ClientIdReuseRetryPolicy Policy(int attempts = 4) {
        ClientIdReuseRetryPolicy policy;
        policy.attempts = attempts;
        policy.initial_backoff = std::chrono::milliseconds(10);
        policy.max_backoff = std::chrono::milliseconds(25);
        policy.sleep = [this](std::chrono::milliseconds d) {
            sleeps.push_back(d);
        };
        return policy;
    }
};

TEST(ClientIdReuseMasterTest, ProbesThenUnmountsEverySegmentOnce) {
    FakeReuseOps ops;
    RecordedSleeps sleeps;
    const auto identity = ReusableIdentity();
    auto decision = ReuseClientIdOnMaster(identity, 4096, ops, sleeps.Policy());

    EXPECT_EQ(decision.result, ClientIdReuseResult::kReused);
    EXPECT_EQ(decision.client_id, identity.client_id);
    ASSERT_EQ(ops.probes.size(), 1u);
    EXPECT_EQ(ops.probes[0].first, identity.client_id);
    EXPECT_EQ(ops.probes[0].second, 4096);

    // The previous process's segments and the ones it had retired, each
    // once, all as the reused id.
    std::set<UUID> unmounted;
    for (const auto& [client_id, segment_id] : ops.unmounts) {
        EXPECT_EQ(client_id, identity.client_id);
        EXPECT_TRUE(unmounted.insert(segment_id).second);
    }
    EXPECT_EQ(unmounted,
              (std::set<UUID>{UUID{21, 22}, UUID{23, 24}, UUID{25, 26}}));
    // Only the previous process's segments are carried forward.
    EXPECT_EQ(decision.retired_segments,
              (std::vector<UUID>{UUID{21, 22}, UUID{23, 24}}));
    EXPECT_TRUE(sleeps.sleeps.empty());
}

TEST(ClientIdReuseMasterTest, GoneRegistrationIsNotReusedAndNothingUnmounted) {
    FakeReuseOps ops;
    ops.probe_answers = {ErrorCode::SEGMENT_NOT_FOUND};
    RecordedSleeps sleeps;
    auto decision =
        ReuseClientIdOnMaster(ReusableIdentity(), 4096, ops, sleeps.Policy());
    EXPECT_EQ(decision.result, ClientIdReuseResult::kRegistrationGone);
    EXPECT_EQ(ops.probes.size(), 1u);
    EXPECT_TRUE(ops.unmounts.empty());
    EXPECT_TRUE(decision.retired_segments.empty());
}

TEST(ClientIdReuseMasterTest, TransientProbeErrorsAreRetriedWithBackoff) {
    FakeReuseOps ops;
    ops.probe_answers = {ErrorCode::RPC_TIMEOUT, ErrorCode::RPC_FAIL,
                         ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS,
                         ErrorCode::OK};
    RecordedSleeps sleeps;
    auto decision =
        ReuseClientIdOnMaster(ReusableIdentity(), 4096, ops, sleeps.Policy(4));
    EXPECT_EQ(decision.result, ClientIdReuseResult::kReused);
    EXPECT_EQ(ops.probes.size(), 4u);
    EXPECT_EQ(sleeps.sleeps,
              (std::vector<std::chrono::milliseconds>{
                  std::chrono::milliseconds(10), std::chrono::milliseconds(20),
                  std::chrono::milliseconds(25)}));
}

TEST(ClientIdReuseMasterTest, ProbeGivesUpAfterTheLastAttempt) {
    FakeReuseOps ops;
    ops.probe_answers = {ErrorCode::RPC_TIMEOUT};
    RecordedSleeps sleeps;
    auto decision =
        ReuseClientIdOnMaster(ReusableIdentity(), 4096, ops, sleeps.Policy(3));
    EXPECT_EQ(decision.result, ClientIdReuseResult::kMasterUnavailable);
    EXPECT_EQ(ops.probes.size(), 3u);
    EXPECT_TRUE(ops.unmounts.empty());
}

TEST(ClientIdReuseMasterTest, PermanentProbeErrorIsNotRetried) {
    FakeReuseOps ops;
    ops.probe_answers = {ErrorCode::UNABLE_OFFLOAD};
    RecordedSleeps sleeps;
    auto decision =
        ReuseClientIdOnMaster(ReusableIdentity(), 4096, ops, sleeps.Policy());
    EXPECT_EQ(decision.result, ClientIdReuseResult::kMasterUnavailable);
    EXPECT_EQ(ops.probes.size(), 1u);
}

// An old master sweeps the whole table inside UnmountSegment, so the first
// request times out and a repeated one finds the segment being unmounted.
TEST(ClientIdReuseMasterTest, UnmountInProgressOrGoneCountsAsDone) {
    FakeReuseOps ops;
    ops.unmount_answers[UUID{21, 22}] = {
        ErrorCode::RPC_TIMEOUT, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS};
    ops.unmount_answers[UUID{23, 24}] = {ErrorCode::SEGMENT_NOT_FOUND};
    RecordedSleeps sleeps;
    auto decision =
        ReuseClientIdOnMaster(ReusableIdentity(), 4096, ops, sleeps.Policy());
    EXPECT_EQ(decision.result, ClientIdReuseResult::kReused);
    EXPECT_EQ(sleeps.sleeps.size(), 1u);
}

TEST(ClientIdReuseMasterTest, FailedUnmountPreventsReuse) {
    for (const ErrorCode answer :
         {ErrorCode::RPC_TIMEOUT, ErrorCode::INVALID_PARAMS}) {
        FakeReuseOps ops;
        ops.unmount_answers[UUID{23, 24}] = {answer};
        RecordedSleeps sleeps;
        auto decision = ReuseClientIdOnMaster(ReusableIdentity(), 4096, ops,
                                              sleeps.Policy(3));
        EXPECT_EQ(decision.result, ClientIdReuseResult::kMasterUnavailable)
            << toString(answer);
    }
}

// ---- ports ----

bool CanBind(uint16_t port) {
    const int fd = socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(port);
    const bool ok =
        bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0;
    close(fd);
    return ok;
}

uint16_t UnusedPort() {
    const int fd = socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
    socklen_t len = sizeof(addr);
    getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len);
    close(fd);
    return ntohs(addr.sin_port);
}

TEST(PortReservationTest, HeldPortsCannotBeBoundUntilReleased) {
    const uint16_t port = UnusedPort();
    ASSERT_TRUE(CanBind(port));
    {
        PortReservation reservation({port});
        EXPECT_EQ(reservation.held(), (std::vector<uint16_t>{port}));
        EXPECT_FALSE(CanBind(port));
    }
    EXPECT_TRUE(CanBind(port));
}

TEST(PortReservationTest, PortsInUseAreSkipped) {
    const uint16_t free_port = UnusedPort();
    PortReservation taken({free_port});
    PortReservation reservation({free_port, 0});
    EXPECT_TRUE(reservation.held().empty());
}

TEST(PortsToAvoidTest, TakesTheTransferEngineAndSegmentPorts) {
    auto identity = ReusableIdentity();
    identity.memory_segments.push_back({UUID{27, 28}, "no-port-here"});
    auto ports = PortsToAvoid(identity);
    std::sort(ports.begin(), ports.end());
    EXPECT_EQ(ports, (std::vector<uint16_t>{13043, 13044, 16256}));
}

}  // namespace
}  // namespace mooncake
