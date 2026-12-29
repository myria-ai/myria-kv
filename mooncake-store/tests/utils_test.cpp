#include "utils.h"
#include "random.h"

#include <cstdint>
#include <future>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <random>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <errno.h>
#include <numa.h>
#include <numaif.h>
#include <algorithm>
#include <cstring>
#include <string>
#include <vector>

#include <gflags/gflags.h>

DECLARE_string(memory_numa_nodes);

using namespace mooncake;

TEST(RandomTest, ReusesEngineWithinThread) {
    EXPECT_EQ(&threadLocalRandomEngine(), &threadLocalRandomEngine());
}

TEST(RandomTest, UsesDifferentEngineAcrossThreads) {
    auto* main_engine = &threadLocalRandomEngine();
    std::promise<RandomEngine*> worker_address;
    std::promise<void> release_worker;
    auto release_future = release_worker.get_future();

    std::thread worker([&] {
        worker_address.set_value(&threadLocalRandomEngine());
        release_future.wait();
    });

    EXPECT_NE(main_engine, worker_address.get_future().get());
    release_worker.set_value();
    worker.join();
}

TEST(RandomTest, RandomIndexStaysWithinBounds) {
    std::mt19937_64 engine(42);
    for (size_t i = 0; i < 10000; ++i) {
        EXPECT_LT(randomIndex(17, engine), 17);
    }
}

TEST(RandomTest, ExplicitEngineIsDeterministic) {
    std::mt19937_64 first(42);
    std::mt19937_64 second(42);
    for (size_t i = 0; i < 100; ++i) {
        EXPECT_EQ(randomIndex(1000, first), randomIndex(1000, second));
    }
}

TEST(RandomTest, RandomUniformIncludesRequestedBounds) {
    std::mt19937_64 engine(42);
    for (size_t i = 0; i < 10000; ++i) {
        int value = randomUniform(-5, 9, engine);
        EXPECT_GE(value, -5);
        EXPECT_LE(value, 9);
    }
    EXPECT_EQ(randomUniform(7, 7, engine), 7);
}

TEST(RandomTest, RandomUniformSupportsNarrowIntegers) {
    std::mt19937_64 engine(42);
    for (size_t i = 0; i < 1000; ++i) {
        auto signed_value = randomUniform<int8_t>(-5, 9, engine);
        EXPECT_GE(signed_value, -5);
        EXPECT_LE(signed_value, 9);

        auto unsigned_value = randomUniform<uint8_t>(2, 7, engine);
        EXPECT_GE(unsigned_value, 2);
        EXPECT_LE(unsigned_value, 7);
    }
    EXPECT_FALSE(randomUniform<bool>(false, false, engine));
    EXPECT_TRUE(randomUniform<bool>(true, true, engine));
}

TEST(RandomTest, RejectsInvalidBounds) {
    std::mt19937_64 engine(42);
    EXPECT_THROW(randomIndex(0, engine), std::invalid_argument);
    EXPECT_THROW(randomUniform(2, 1, engine), std::invalid_argument);
}

TEST(UtilsTest, ByteSizeToString) {
    EXPECT_EQ(byte_size_to_string(999), "999 B");
    EXPECT_EQ(byte_size_to_string(2048), "2.00 KB");
    EXPECT_EQ(byte_size_to_string(5ULL * 1024 * 1024 + 1234), "5.00 MB");
    EXPECT_EQ(byte_size_to_string(15ULL * 1024 * 1024 * 1024), "15.00 GB");
    EXPECT_EQ(byte_size_to_string(0), "0 B");
    EXPECT_EQ(byte_size_to_string(1), "1 B");
    EXPECT_EQ(byte_size_to_string(1024), "1.00 KB");
    EXPECT_EQ(byte_size_to_string(1024 * 1024), "1.00 MB");
    EXPECT_EQ(byte_size_to_string(1024ULL * 1024 * 1024), "1.00 GB");
    EXPECT_EQ(byte_size_to_string(1024ULL * 1024 * 1024 * 1024), "1.00 TB");
    EXPECT_EQ(byte_size_to_string(15 * 1024 + 134), "15.13 KB");
    EXPECT_EQ(byte_size_to_string(15 * 1024 * 1024 + 44048), "15.04 MB");
}

TEST(UtilsTest, StringToByteSize) {
    auto parsed = try_string_to_byte_size("16 MB");
    ASSERT_TRUE(parsed.has_value());
    EXPECT_EQ(parsed.value(), 16ULL * 1024 * 1024);

    parsed = try_string_to_byte_size("0");
    ASSERT_TRUE(parsed.has_value());
    EXPECT_EQ(parsed.value(), 0);

    EXPECT_FALSE(try_string_to_byte_size("-5").has_value());
    EXPECT_FALSE(try_string_to_byte_size("16XB").has_value());
    EXPECT_EQ(string_to_byte_size("-5"), 0);
}

TEST(UtilsTest, IsPortAvailable) {
    // Find an available port
    int test_port = -1;
    for (int port = 50000; port < 50010; ++port) {
        if (isPortAvailable(port)) {
            test_port = port;
            break;
        }
    }
    ASSERT_NE(test_port, -1) << "Could not find available port for testing";

    // Initially the port should be available
    EXPECT_TRUE(isPortAvailable(test_port));

    // Bind to the port to make it unavailable
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_NE(sock, -1);

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(test_port);

    ASSERT_EQ(bind(sock, (struct sockaddr*)&addr, sizeof(addr)), 0);
    ASSERT_EQ(listen(sock, 1), 0);

    // Now the port should be unavailable
    EXPECT_FALSE(isPortAvailable(test_port));

    // Clean up
    close(sock);

    // Port should be available again
    EXPECT_TRUE(isPortAvailable(test_port));
}

TEST(UtilsTest, IsPortAvailableWithBindingConflict) {
    // Find an available port
    int test_port = -1;
    for (int port = 40000; port < 40010; ++port) {
        if (isPortAvailable(port)) {
            test_port = port;
            break;
        }
    }

    ASSERT_NE(test_port, -1) << "Could not find available port for testing";

    // Initially the port should be available
    EXPECT_TRUE(isPortAvailable(test_port));

    // Bind to the port to make it unavailable
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_NE(sock, -1);

    int opt = 1;
    setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(test_port);

    ASSERT_EQ(bind(sock, (struct sockaddr*)&addr, sizeof(addr)), 0);
    ASSERT_EQ(listen(sock, 1), 0);

    // Now the port should be unavailable
    EXPECT_FALSE(isPortAvailable(test_port));

    // Clean up
    close(sock);

    // Port should be available again
    EXPECT_TRUE(isPortAvailable(test_port));
}

TEST(UtilsTest, AutoPortBinderMultipleInstances) {
    // Test that multiple binders get different ports
    AutoPortBinder binder1;
    AutoPortBinder binder2;

    int port1 = binder1.getPort();
    int port2 = binder2.getPort();

    EXPECT_GT(port1, 0);
    EXPECT_GT(port2, 0);

    EXPECT_GE(port1, 12300);  // Should be in default range
    EXPECT_LE(port1, 14300);
    EXPECT_GE(port2, 12300);  // Should be in default range
    EXPECT_LE(port2, 14300);

    // If both successfully bound, they should have different ports
    EXPECT_NE(port1, port2);
}

TEST(UtilsTest, GetInterfaceIPv4AddressLoopback) {
    auto address = GetInterfaceIPv4Address("lo");
    ASSERT_TRUE(address.has_value()) << address.error();
    EXPECT_EQ(address.value(), "127.0.0.1");
}

TEST(UtilsTest, GetInterfaceIPv4AddressMissingInterface) {
    auto address = GetInterfaceIPv4Address("mooncake_missing_if");
    ASSERT_FALSE(address.has_value());
    EXPECT_NE(address.error().find("not found"), std::string::npos);
}

TEST(UtilsTest, AutoPortBinderRAII) {
    // Test RAII behavior - port should be released when binder is destroyed
    int port;
    {
        AutoPortBinder binder;
        port = binder.getPort();
        EXPECT_GT(port, 0);  // Should successfully get a port

        // Try to bind to the same port - should fail due to conflict
        int test_socket = socket(AF_INET, SOCK_STREAM, 0);
        ASSERT_GE(test_socket, 0);

        sockaddr_in addr = {};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = INADDR_ANY;
        addr.sin_port = htons(port);

        // This should fail because port is already bound by AutoPortBinder
        int bind_result = bind(test_socket, (sockaddr*)&addr, sizeof(addr));
        EXPECT_EQ(bind_result, -1);    // Should fail
        EXPECT_EQ(errno, EADDRINUSE);  // Should be "address already in use"

        close(test_socket);

    }  // AutoPortBinder destroyed here, port should be released

    // Now try to bind to the same port again - should succeed
    int test_socket2 = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(test_socket2, 0);

    sockaddr_in addr2 = {};
    addr2.sin_family = AF_INET;
    addr2.sin_addr.s_addr = INADDR_ANY;
    addr2.sin_port = htons(port);

    // This should succeed because port was released
    int bind_result2 = bind(test_socket2, (sockaddr*)&addr2, sizeof(addr2));
    EXPECT_EQ(bind_result2, 0);  // Should succeed

    close(test_socket2);
}

TEST(UtilsTest, AutoPortBinderCustomRange) {
    // Test custom port range
    AutoPortBinder binder(50000, 50100);
    int port = binder.getPort();

    EXPECT_GE(port, 50000);
    EXPECT_LE(port, 50100);
}

TEST(MemoryNumaPolicyTest, ParsesKeywords) {
    using Mode = MemoryNumaPolicy::Mode;
    std::string error;
    for (const char *value : {"", "  ", "auto", "AUTO", " auto "}) {
        auto policy = ParseMemoryNumaPolicy(value, &error);
        ASSERT_TRUE(policy.has_value()) << value;
        EXPECT_EQ(policy->mode, Mode::kAuto) << value;
    }
    auto none = ParseMemoryNumaPolicy("None", &error);
    ASSERT_TRUE(none.has_value());
    EXPECT_EQ(none->mode, Mode::kNone);
    auto all = ParseMemoryNumaPolicy("all", &error);
    ASSERT_TRUE(all.has_value());
    EXPECT_EQ(all->mode, Mode::kAll);
    EXPECT_TRUE(all->nodes.empty());
}

TEST(MemoryNumaPolicyTest, ParsesNodeListSortedAndUnique) {
    std::string error;
    auto policy = ParseMemoryNumaPolicy(" 3, 1 ,1,0 ", &error);
    ASSERT_TRUE(policy.has_value()) << error;
    EXPECT_EQ(policy->mode, MemoryNumaPolicy::Mode::kList);
    EXPECT_EQ(policy->nodes, (std::vector<int>{0, 1, 3}));

    auto single = ParseMemoryNumaPolicy("2", &error);
    ASSERT_TRUE(single.has_value()) << error;
    EXPECT_EQ(single->nodes, (std::vector<int>{2}));
}

TEST(MemoryNumaPolicyTest, RejectsMalformedValues) {
    for (const char *value :
         {"0,", ",0", "0,,1", "-1", "0-3", "x", "0;1", "all,0", "1.5"}) {
        std::string error;
        EXPECT_FALSE(ParseMemoryNumaPolicy(value, &error).has_value()) << value;
        EXPECT_FALSE(error.empty()) << value;
    }
}

TEST(MemoryNumaPolicyTest, CandidateNodesAreAllowed) {
    if (numa_available() < 0) GTEST_SKIP() << "NUMA is unavailable";
    const std::vector<int> nodes = GetMemoryNumaCandidateNodes();
    ASSERT_FALSE(nodes.empty());
    EXPECT_TRUE(std::is_sorted(nodes.begin(), nodes.end()));
    for (int node : nodes) {
        EXPECT_TRUE(IsNumaNodeAllowedForMemory(node)) << node;
    }
    EXPECT_FALSE(IsNumaNodeAllowedForMemory(-1));
    EXPECT_FALSE(IsNumaNodeAllowedForMemory(numa_max_node() + 1));
}

// Each region of a NUMA-segmented buffer lands on its node, and the base is
// slab-aligned so a cachelib master accepts it as a segment.
TEST(MemoryNumaPolicyTest, NumaSegmentsAreAlignedAndPlacedPerRegion) {
    if (numa_available() < 0) GTEST_SKIP() << "NUMA is unavailable";
    const std::vector<int> nodes = GetMemoryNumaCandidateNodes();
    ASSERT_FALSE(nodes.empty());

    const size_t page_size = static_cast<size_t>(getpagesize());
    const size_t region_size = 8ULL * 1024 * 1024;
    const size_t total_size = region_size * nodes.size();
    void *ptr = allocate_buffer_numa_segments(total_size, nodes, page_size);
    ASSERT_NE(ptr, nullptr);
    EXPECT_EQ(
        reinterpret_cast<uintptr_t>(ptr) % facebook::cachelib::Slab::kSize, 0u);

    auto *bytes = static_cast<char *>(ptr);
    for (size_t i = 0; i < nodes.size(); ++i) {
        for (size_t offset : {size_t{0}, region_size / 2, region_size - 1}) {
            char *addr = bytes + i * region_size + offset;
            *addr = 1;  // fault the page in under the region's policy
            int node = -1;
            ASSERT_EQ(get_mempolicy(&node, nullptr, 0, addr,
                                    MPOL_F_NODE | MPOL_F_ADDR),
                      0)
                << strerror(errno);
            EXPECT_EQ(node, nodes[i]) << "region " << i << " offset " << offset;
        }
    }
    // Same size the Store's HugepageSegmentDeleter frees with.
    free_buffer_mmap_memory(ptr, total_size);
}

TEST(MemoryNumaPolicyTest, ExplicitFlagWinsOverFileAndEnvironment) {
    auto s = SelectMemoryNumaSetting("0,1", /*flag_explicit=*/true,
                                     std::string("2"), "m.yaml", "all");
    EXPECT_EQ(s.value, "0,1");
    EXPECT_EQ(s.source, "--memory_numa_nodes");
    EXPECT_EQ(s.Describe(), "--memory_numa_nodes=0,1");
    // Explicitly set to the default value still counts as explicit.
    s = SelectMemoryNumaSetting("auto", /*flag_explicit=*/true, std::nullopt,
                                "", "all");
    EXPECT_EQ(s.value, "auto");
    EXPECT_EQ(s.source, "--memory_numa_nodes");
}

TEST(MemoryNumaPolicyTest, ConfigFileWinsOverEnvironment) {
    auto s = SelectMemoryNumaSetting("auto", /*flag_explicit=*/false,
                                     std::string("0,1"), "m.yaml", "all");
    EXPECT_EQ(s.value, "0,1");
    EXPECT_EQ(s.source, "m.yaml");
    EXPECT_EQ(s.Describe(), "m.yaml: memory_numa_nodes=0,1");
}

TEST(MemoryNumaPolicyTest, EnvironmentWinsOverFlagDefault) {
    auto s = SelectMemoryNumaSetting("auto", /*flag_explicit=*/false,
                                     std::nullopt, "", "all");
    EXPECT_EQ(s.value, "all");
    EXPECT_EQ(s.source, "MC_STORE_MEMORY_NUMA_NODES");
    EXPECT_EQ(s.Describe(), "MC_STORE_MEMORY_NUMA_NODES=all");
    // Set but empty is still "set"; it parses as auto.
    s = SelectMemoryNumaSetting("auto", /*flag_explicit=*/false, std::nullopt,
                                "", "");
    EXPECT_EQ(s.value, "");
    EXPECT_EQ(s.source, "MC_STORE_MEMORY_NUMA_NODES");
}

TEST(MemoryNumaPolicyTest, FallsBackToFlagDefault) {
    auto s = SelectMemoryNumaSetting("auto", /*flag_explicit=*/false,
                                     std::nullopt, "", nullptr);
    EXPECT_EQ(s.value, "auto");
    EXPECT_EQ(s.source, "default");
}

// Memory interleaved across the nodes unless set otherwise: the kernel's NUMA
// balancing migrates the pages of an unbound master between the nodes its
// threads run on, and the eviction steps wait for those faults.
TEST(MemoryNumaPolicyTest, DefaultIsAll) {
    EXPECT_EQ(FLAGS_memory_numa_nodes, "all");
    auto s = SelectMemoryNumaSetting(FLAGS_memory_numa_nodes,
                                     /*flag_explicit=*/false, std::nullopt, "",
                                     nullptr);
    EXPECT_EQ(s.value, "all");
    EXPECT_TRUE(s.IsDefault());
    EXPECT_FALSE(SelectMemoryNumaSetting("all", /*flag_explicit=*/true,
                                         std::nullopt, "", nullptr)
                     .IsDefault());
}

// A default that cannot be applied keeps the inherited policy, so that a
// process that started before the default was all still starts; a value set
// explicitly fails startup.
TEST(MemoryNumaPolicyTest, UnusableDefaultKeepsTheInheritedPolicy) {
    if (numa_available() < 0) GTEST_SKIP() << "NUMA is unavailable";
    const std::string missing = std::to_string(numa_max_node() + 1);
    EXPECT_TRUE(ApplyProcessMemoryNumaPolicy({missing, "default"}));
    EXPECT_FALSE(
        ApplyProcessMemoryNumaPolicy({missing, "--memory_numa_nodes"}));
    EXPECT_FALSE(
        ApplyProcessMemoryNumaPolicy({missing, "MC_STORE_MEMORY_NUMA_NODES"}));
    EXPECT_FALSE(ProcessMemoryNumaPolicyApplied());
}

TEST(MemoryNumaPolicyTest, ResolvesNodes) {
    if (numa_available() < 0) GTEST_SKIP() << "NUMA is unavailable";
    std::string error;
    auto auto_nodes =
        ResolveMemoryNumaNodes(*ParseMemoryNumaPolicy("auto", &error), "t");
    ASSERT_TRUE(auto_nodes.has_value());
    EXPECT_TRUE(auto_nodes->empty());
    auto all =
        ResolveMemoryNumaNodes(*ParseMemoryNumaPolicy("all", &error), "t");
    ASSERT_TRUE(all.has_value()) << all.error();
    EXPECT_EQ(*all, GetMemoryNumaCandidateNodes());
    auto missing = ResolveMemoryNumaNodes(
        *ParseMemoryNumaPolicy(std::to_string(numa_max_node() + 1), &error),
        "t");
    EXPECT_FALSE(missing.has_value());
}

// Memory policy is per thread, so these run on their own thread to leave the
// test runner's policy alone.
TEST(MemoryNumaPolicyTest, TaskInterleavePolicyIsReadBackAndLimitsAll) {
    if (numa_available() < 0) GTEST_SKIP() << "NUMA is unavailable";
    const std::vector<int> all_nodes = GetMemoryNumaCandidateNodes();
    ASSERT_FALSE(all_nodes.empty());
    const std::vector<int> subset{all_nodes.front()};

    std::thread([&] {
        EXPECT_FALSE(GetTaskMemPolicyNodes().has_value());
        std::string error;
        ASSERT_TRUE(SetTaskNumaInterleave(subset, &error)) << error;
        auto task_nodes = GetTaskMemPolicyNodes();
        ASSERT_TRUE(task_nodes.has_value());
        EXPECT_EQ(*task_nodes, subset);
        // "all" stays within the nodes numactl --interleave would give.
        EXPECT_EQ(GetMemoryNumaCandidateNodes(), subset);
        // Threads created afterwards inherit the policy.
        std::thread([&] {
            auto inherited = GetTaskMemPolicyNodes();
            ASSERT_TRUE(inherited.has_value());
            EXPECT_EQ(*inherited, subset);
        }).join();
    }).join();
}
