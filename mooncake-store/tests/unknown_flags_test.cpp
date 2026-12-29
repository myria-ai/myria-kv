#include "unknown_flags.h"

#include <gflags/gflags.h>
#include <gtest/gtest.h>

#include <string>
#include <vector>

DEFINE_string(uf_test_text, "", "A string flag of this test");
DEFINE_bool(uf_test_switch, true, "A bool flag of this test");

namespace mooncake {
namespace {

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

TEST(DropUnknownFlagsTest, TakesOutWhatNoFlagIsNamedAfter) {
    Args a({"master", "--uf_test_text=x", "--threads=80", "--metadata_server",
            "P2PHANDSHAKE", "--uf_test_switch", "-local_buffer_size=1 GB",
            "--enable_cross_shard_lru_eviction", "--uf_test_text", "y",
            "--nouf_test_switch", "--nothing_like_it", "--", "--after"});
    const auto dropped = DropUnknownFlags(&a.argc, a.pointers.data());
    EXPECT_EQ(dropped,
              (std::vector<std::string>{
                  "--threads=80", "--metadata_server P2PHANDSHAKE",
                  "-local_buffer_size=1 GB",
                  "--enable_cross_shard_lru_eviction", "--nothing_like_it"}));
    EXPECT_EQ(a.Left(), (std::vector<std::string>{
                            "master", "--uf_test_text=x", "--uf_test_switch",
                            "--uf_test_text", "y", "--nouf_test_switch", "--",
                            "--after"}));
    EXPECT_EQ(a.pointers[a.argc], nullptr);
    // What is left parses.
    char** argv = a.pointers.data();
    gflags::ParseCommandLineFlags(&a.argc, &argv, true);
    EXPECT_EQ(FLAGS_uf_test_text, "y");
    EXPECT_FALSE(FLAGS_uf_test_switch);
}

TEST(UnknownFlagNameTest, NameWithoutDashesOrValue) {
    EXPECT_EQ(UnknownFlagName("--simple_ha_peer_address=a:1"),
              "simple_ha_peer_address");
    EXPECT_EQ(UnknownFlagName("-simple_ha_peer_address a:1"),
              "simple_ha_peer_address");
    EXPECT_EQ(UnknownFlagName("--nothing_like_it"), "nothing_like_it");
}

}  // namespace
}  // namespace mooncake
