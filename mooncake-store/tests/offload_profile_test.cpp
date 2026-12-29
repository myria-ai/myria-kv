#include "offload_profile.h"

#include <chrono>
#include <cstdint>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <glog/logging.h>
#include <gtest/gtest.h>

namespace mooncake {
namespace {

class ProfileLogSink : public google::LogSink {
   public:
    void send(google::LogSeverity severity, const char* full_filename,
              const char* base_filename, int line, const struct ::tm* tm_time,
              const char* message, size_t message_len) override {
        (void)full_filename;
        (void)base_filename;
        (void)line;
        (void)tm_time;
        std::string msg(message, message_len);
        if (msg.find("OFFLOAD_PROFILE") == std::string::npos) {
            return;
        }
        std::lock_guard<std::mutex> lock(mutex_);
        lines_.emplace_back(severity, std::move(msg));
    }

    std::vector<std::pair<google::LogSeverity, std::string>> Take() {
        std::lock_guard<std::mutex> lock(mutex_);
        return std::exchange(lines_, {});
    }

   private:
    std::mutex mutex_;
    std::vector<std::pair<google::LogSeverity, std::string>> lines_;
};

class OffloadProfileTest : public ::testing::Test {
   protected:
    void SetUp() override { google::AddLogSink(&sink_); }
    void TearDown() override { google::RemoveLogSink(&sink_); }

    static OffloadProfileSite::Options MakeOptions(
        std::chrono::milliseconds interval, uint64_t slow_threshold_us,
        bool detail) {
        return OffloadProfileSite::Options{
            .interval = interval,
            .slow_threshold_us = slow_threshold_us,
            .detail = detail,
        };
    }

    ProfileLogSink sink_;
};

TEST_F(OffloadProfileTest, SummaryAggregatesOneLinePerInterval) {
    OffloadProfileSite site(
        "test_site",
        MakeOptions(std::chrono::milliseconds(200), 1000000, false));

    for (uint64_t keys = 1; keys <= 3; ++keys) {
        site.Record({{"keys", keys}, {"total_us", keys * 10}}, keys * 10);
    }
    EXPECT_TRUE(sink_.Take().empty());

    std::this_thread::sleep_for(std::chrono::milliseconds(250));
    site.Record({{"keys", 4}, {"total_us", 40}}, 40);
    auto lines = sink_.Take();
    ASSERT_EQ(lines.size(), 1u);
    EXPECT_EQ(lines[0].first, google::GLOG_INFO);
    const std::string& summary = lines[0].second;
    EXPECT_EQ(summary.rfind("OFFLOAD_PROFILE_SUMMARY test_site ", 0), 0u)
        << summary;
    EXPECT_NE(summary.find(" count=4 slow=0 "), std::string::npos) << summary;
    EXPECT_NE(summary.find(" keys=2.5/4"), std::string::npos) << summary;
    EXPECT_NE(summary.find(" total_us=25.0/40"), std::string::npos) << summary;

    // The window restarts after a summary.
    site.Record({{"keys", 1}, {"total_us", 10}}, 10);
    EXPECT_TRUE(sink_.Take().empty());
}

TEST_F(OffloadProfileTest, SlowOperationIsLoggedInFullAtWarning) {
    OffloadProfileSite site(
        "test_site", MakeOptions(std::chrono::milliseconds(200), 100, false));

    site.Record({{"keys", 1}, {"total_us", 99}}, 99);
    EXPECT_TRUE(sink_.Take().empty());

    site.Record({{"keys", 2}, {"total_us", 150}}, 150);
    auto lines = sink_.Take();
    ASSERT_EQ(lines.size(), 1u);
    EXPECT_EQ(lines[0].first, google::GLOG_WARNING);
    EXPECT_EQ(lines[0].second, "OFFLOAD_PROFILE test_site keys=2 total_us=150");

    std::this_thread::sleep_for(std::chrono::milliseconds(250));
    site.Record({{"keys", 3}, {"total_us", 30}}, 30);
    lines = sink_.Take();
    ASSERT_EQ(lines.size(), 1u);
    EXPECT_NE(lines[0].second.find(" count=3 slow=1 "), std::string::npos)
        << lines[0].second;
}

TEST_F(OffloadProfileTest, SamplesWithoutDurationAreNeverSlow) {
    OffloadProfileSite site(
        "gate", MakeOptions(std::chrono::milliseconds(0), 0, false));

    site.Record({{"local_selected", true}, {"remote_selected", false}});
    auto lines = sink_.Take();
    ASSERT_EQ(lines.size(), 1u);
    EXPECT_EQ(lines[0].first, google::GLOG_INFO);
    EXPECT_NE(lines[0].second.find(" slow=0 "), std::string::npos)
        << lines[0].second;
    EXPECT_NE(
        lines[0].second.find(" local_selected=1.0/1 remote_selected=0.0/0"),
        std::string::npos)
        << lines[0].second;
}

TEST_F(OffloadProfileTest, DetailModeLogsEveryOperationWithoutSummary) {
    OffloadProfileSite site(
        "test_site", MakeOptions(std::chrono::milliseconds(0), 1000000, true));

    site.Record({{"keys", 1}, {"total_us", 10}}, 10);
    site.Record({{"keys", 2}, {"total_us", 20}}, 20);
    auto lines = sink_.Take();
    ASSERT_EQ(lines.size(), 2u);
    EXPECT_EQ(lines[0].first, google::GLOG_INFO);
    EXPECT_EQ(lines[0].second, "OFFLOAD_PROFILE test_site keys=1 total_us=10");
    EXPECT_EQ(lines[1].second, "OFFLOAD_PROFILE test_site keys=2 total_us=20");
}

TEST_F(OffloadProfileTest, MismatchedFieldCountIsNotAggregated) {
    OffloadProfileSite site(
        "test_site",
        MakeOptions(std::chrono::milliseconds(200), 1000000, false));

    site.Record({{"keys", 1}, {"total_us", 10}}, 10);
    site.Record({{"keys", 100}}, 10);
    std::this_thread::sleep_for(std::chrono::milliseconds(250));
    site.Record({{"keys", 3}, {"total_us", 30}}, 30);

    std::string summary;
    for (const auto& [severity, line] : sink_.Take()) {
        if (line.rfind("OFFLOAD_PROFILE_SUMMARY", 0) == 0) {
            summary = line;
        }
    }
    EXPECT_NE(summary.find(" count=2 "), std::string::npos) << summary;
    EXPECT_NE(summary.find(" keys=2.0/3"), std::string::npos) << summary;
}

TEST(OffloadProfileFieldTest, NegativeSignedValuesClampToZero) {
    EXPECT_EQ(OffloadProfileField("x", int64_t{-5}).value, 0u);
    EXPECT_EQ(OffloadProfileField("x", int64_t{7}).value, 7u);
    EXPECT_EQ(OffloadProfileField("x", true).value, 1u);
    EXPECT_EQ(OffloadProfileField("x", size_t{9}).value, 9u);
}

}  // namespace
}  // namespace mooncake
