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

// The real client's command line and environment as 1.x deployments give
// them (command_line.h): 1.x's sizes, unknown flags and 1.x's variables
// left out, 1.x's SSD tier settings taken.
#include "mooncake_v2/real_client/command_line.h"

#include <limits>
#include <string>
#include <vector>

#include <gflags/gflags.h>
#include <gtest/gtest.h>

DEFINE_string(cl_test_text, "", "A string flag of this test");
DEFINE_bool(cl_test_switch, false, "A bool flag of this test");

namespace mooncake::v2::real_client {
namespace {

TEST(ParseByteSizeTest, AsOneXParsesIt) {
    constexpr uint64_t kGiB = uint64_t{1} << 30;
    EXPECT_EQ(ParseByteSize("4 GB"), 4 * kGiB);  // 1.x's default
    EXPECT_EQ(ParseByteSize("16GB"), 16 * kGiB);
    EXPECT_EQ(ParseByteSize(" 1.5 gb "), 3 * kGiB / 2);
    EXPECT_EQ(ParseByteSize("512 MB"), 512u << 20);
    EXPECT_EQ(ParseByteSize("2t"), 2 * 1024 * kGiB);
    EXPECT_EQ(ParseByteSize("64K"), 64u << 10);
    EXPECT_EQ(ParseByteSize("1048576"), 1048576u);
    EXPECT_EQ(ParseByteSize("100 B"), 100u);
    EXPECT_EQ(ParseByteSize("infinite"), std::numeric_limits<uint64_t>::max());
    for (const char* bad : {"", "  ", "GB", "-1 GB", "4 GiB", "4 PB", "x"}) {
        EXPECT_FALSE(ParseByteSize(bad)) << bad;
    }
}

TEST(ParseReadCoalesceTest, AcceptsOffObserveAndOn) {
    EXPECT_EQ(ParseReadCoalesce("off"), ReadCoalesceMode::kOff);
    EXPECT_EQ(ParseReadCoalesce("observe"), ReadCoalesceMode::kObserve);
    EXPECT_EQ(ParseReadCoalesce("on"), ReadCoalesceMode::kOn);
    for (const char* bad : {"", "OFF", "OBSERVE", "ON", "true", "false", "1",
                            "on ", "observe ", "invalid"}) {
        EXPECT_FALSE(ParseReadCoalesce(bad)) << bad;
    }
}

struct Args {
    explicit Args(std::vector<std::string> args) : strings(std::move(args)) {
        for (auto& s : strings) pointers.push_back(s.data());
        pointers.push_back(nullptr);
        argc = static_cast<int>(strings.size());
    }
    std::vector<std::string> Left() const {
        return {pointers.begin(), pointers.begin() + argc};
    }
    std::vector<std::string> strings;
    std::vector<char*> pointers;
    int argc = 0;
};

TEST(DropUnknownFlagsTest, DropsLegacyOneXFlags) {
    Args a({"client", "--cl_test_text=x", "--threads=80", "--metadata_server",
            "P2PHANDSHAKE", "--cl_test_switch", "-local_buffer_size=1 GB",
            "--enable_offload", "--memory_numa_nodes=auto", "--cl_test_text",
            "y", "--nocl_test_switch", "--", "--after"});
    const auto dropped = DropUnknownFlags(&a.argc, a.pointers.data());
    EXPECT_EQ(dropped, (std::vector<std::string>{
                           "--threads=80", "--metadata_server P2PHANDSHAKE",
                           "-local_buffer_size=1 GB", "--enable_offload",
                           "--memory_numa_nodes=auto"}));
    EXPECT_EQ(a.Left(), (std::vector<std::string>{
                            "client", "--cl_test_text=x", "--cl_test_switch",
                            "--cl_test_text", "y", "--nocl_test_switch", "--",
                            "--after"}));
    EXPECT_EQ(a.pointers[a.argc], nullptr);
    // What is left parses cleanly.
    char** argv = a.pointers.data();
    gflags::ParseCommandLineFlags(&a.argc, &argv, true);
    EXPECT_EQ(FLAGS_cl_test_text, "y");
    EXPECT_FALSE(FLAGS_cl_test_switch);
}

TEST(DropUnknownFlagsTest, KeepsUnrecognizedFlagsForFailFast) {
    Args a({"client", "--cl_test_text=x", "--threads=80",
            "--nothing_like_it", "--global_segmnt_size=10GB"});
    const auto dropped = DropUnknownFlags(&a.argc, a.pointers.data());
    EXPECT_EQ(dropped, (std::vector<std::string>{"--threads=80"}));
    EXPECT_EQ(a.Left(),
              (std::vector<std::string>{"client", "--cl_test_text=x",
                                        "--nothing_like_it",
                                        "--global_segmnt_size=10GB"}));
}

TEST(IgnoredEnvironmentTest, OneXsVariablesBut2_0s) {
    std::vector<std::string> vars = {
        "MOONCAKE_OFFLOAD_FILE_STORAGE_PATH=/data/ssd",  // read (below)
        "MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES=1024",  // read
        "MOONCAKE_BLOCK_IO_THREADS=80",
        "MC_STORE_MEMCPY=1",
        "MC_STORE_CLUSTER_ID=cluster-01",     // 2.0's
        "MC_STORE_RPC_CLIENT_IO_THREADS=16",  // the RPC client's
        "MOONCAKE_AWS_REGION=x",              // the transfer engine's
        "MOONCAKE_OFFLOAD_BACKUP_READ=0",     // read (Backup Read)
        "MOONCAKE_OFFLOAD_BACKUP_READ_THRESHOLD_MS=500",  // read
        "MC_GID_INDEX=3",  // the transfer engine's
        "PATH=/usr/bin",
    };
    std::vector<char*> environ;
    for (auto& v : vars) environ.push_back(v.data());
    environ.push_back(nullptr);
    EXPECT_EQ(IgnoredEnvironment(environ.data()),
              (std::vector<std::string>{"MOONCAKE_BLOCK_IO_THREADS=80",
                                        "MC_STORE_MEMCPY=1"}));
}

struct Environ {
    explicit Environ(std::vector<std::string> v) : vars(std::move(v)) {
        for (auto& var : vars) pointers.push_back(var.data());
        pointers.push_back(nullptr);
    }
    char** get() { return pointers.data(); }
    std::vector<std::string> vars;
    std::vector<char*> pointers;
};

TEST(OneXDiskEnvironmentTest, TakesProdsSettings) {
    // Typical 1.x production deployment settings, path set per instance.
    Environ env({"MOONCAKE_OFFLOAD_FILE_STORAGE_PATH=/data/kv-storage/x",
                 "MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE=4398046511104",
                 "MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES=4398046511104",
                 "MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS=2",
                 "MOONCAKE_OFFLOAD_BUCKET_EVICTION_POLICY=lru", "PATH=/bin"});
    const auto d = ReadOneXDiskEnvironment(env.get());
    EXPECT_EQ(d.path, "/data/kv-storage/x");
    EXPECT_EQ(d.capacity_bytes, uint64_t{4} << 40);
    EXPECT_EQ(d.heartbeat_s, 2u);
    EXPECT_TRUE(d.bad.empty());
}

TEST(OneXDiskEnvironmentTest, TheSmallerCapacityAndTheNewNameWin) {
    Environ both({"MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES=3000",
                  "MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE=2000"});
    EXPECT_EQ(ReadOneXDiskEnvironment(both.get()).capacity_bytes, 2000u);
    Environ names({"MOONCAKE_BUCKET_MAX_TOTAL_SIZE=500",
                   "MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE=700"});
    EXPECT_EQ(ReadOneXDiskEnvironment(names.get()).capacity_bytes, 700u);
    Environ old_name({"MOONCAKE_BUCKET_MAX_TOTAL_SIZE=500"});
    EXPECT_EQ(ReadOneXDiskEnvironment(old_name.get()).capacity_bytes, 500u);
    Environ limit({"MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES=900"});
    EXPECT_EQ(ReadOneXDiskEnvironment(limit.get()).capacity_bytes, 900u);
}

TEST(OneXDiskEnvironmentTest, LeavesOutWhatIsNotUsable) {
    Environ env({"MOONCAKE_OFFLOAD_FILE_STORAGE_PATH=",
                 "MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES=4TB",
                 "MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE=0",
                 "MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS=-1"});
    const auto d = ReadOneXDiskEnvironment(env.get());
    EXPECT_FALSE(d.path);
    EXPECT_FALSE(d.capacity_bytes);
    EXPECT_FALSE(d.heartbeat_s);
    EXPECT_EQ(d.bad.size(), 4u);
    Environ none({"PATH=/bin"});
    const auto n = ReadOneXDiskEnvironment(none.get());
    EXPECT_FALSE(n.path || n.capacity_bytes || n.heartbeat_s);
    EXPECT_TRUE(n.bad.empty());
}

TEST(BackupReadEnvironmentTest, OnAt1000MsUnlessSaidOtherwise) {
    Environ none({"PATH=/usr/bin"});
    const auto d = ReadBackupReadEnvironment(none.get());
    EXPECT_TRUE(d.enabled);
    EXPECT_EQ(d.threshold_ms, 1000u);
    EXPECT_FALSE(d.threshold_set);
    EXPECT_TRUE(d.bad.empty());
    for (const char* off : {"0", "false", "No", "OFF"}) {
        Environ e({std::string("MOONCAKE_OFFLOAD_BACKUP_READ=") + off});
        EXPECT_FALSE(ReadBackupReadEnvironment(e.get()).enabled) << off;
    }
    Environ on({"MOONCAKE_OFFLOAD_BACKUP_READ=true",
                "MOONCAKE_OFFLOAD_BACKUP_READ_THRESHOLD_MS=250"});
    const auto o = ReadBackupReadEnvironment(on.get());
    EXPECT_TRUE(o.enabled);
    EXPECT_EQ(o.threshold_ms, 250u);
    EXPECT_TRUE(o.threshold_set);
}

TEST(BackupReadEnvironmentTest, LeavesOutWhatIsNotUsable) {
    Environ e({"MOONCAKE_OFFLOAD_BACKUP_READ=maybe",
               "MOONCAKE_OFFLOAD_BACKUP_READ_THRESHOLD_MS=0"});
    const auto b = ReadBackupReadEnvironment(e.get());
    EXPECT_TRUE(b.enabled);
    EXPECT_EQ(b.threshold_ms, 1000u);
    EXPECT_FALSE(b.threshold_set);
    EXPECT_EQ(b.bad, (std::vector<std::string>{
                         "MOONCAKE_OFFLOAD_BACKUP_READ=maybe",
                         "MOONCAKE_OFFLOAD_BACKUP_READ_THRESHOLD_MS=0"}));
}

}  // namespace
}  // namespace mooncake::v2::real_client
