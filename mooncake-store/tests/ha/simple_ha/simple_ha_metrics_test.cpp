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

#include "ha/simple_ha/simple_ha_metrics.h"

#include <gtest/gtest.h>

#include <chrono>
#include <string>
#include <thread>

#include "ha_metric_manager.h"

namespace mooncake::ha::simple_ha {
namespace {

size_t CountOccurrences(const std::string& text, const std::string& needle) {
    size_t count = 0;
    for (size_t pos = text.find(needle); pos != std::string::npos;
         pos = text.find(needle, pos + needle.size())) {
        ++count;
    }
    return count;
}

// Its own binary: no node runs here, so nothing has enabled the export yet.
// The checks run in one test because Enable() cannot be undone.
TEST(SimpleHAMetricsTest, ExportedOnlyOnceEnabled) {
    auto& metrics = SimpleHAMetrics::instance();
    ASSERT_FALSE(metrics.enabled());
    // A master without Simple HA keeps its HA metrics output.
    metrics.promotions_total.inc();
    EXPECT_TRUE(metrics.Serialize().empty());
    EXPECT_EQ(
        HAMetricManager::instance().serialize_metrics().find("simple_ha_"),
        std::string::npos);

    metrics.Enable();
    const std::string text = metrics.Serialize();
    // Every metric is exported from the start, including those still at 0.
    EXPECT_EQ(CountOccurrences(text, "# TYPE simple_ha_"), 67u);
    EXPECT_NE(text.find("# TYPE simple_ha_wal_bytes gauge"),
              std::string::npos);
    EXPECT_NE(text.find("simple_ha_wal_bytes 0"), std::string::npos);
    EXPECT_NE(text.find("# TYPE simple_ha_peer_probe_stuck gauge"),
              std::string::npos);
    EXPECT_NE(text.find("simple_ha_peer_probe_stuck 0"), std::string::npos);
    EXPECT_NE(text.find("# TYPE simple_ha_resigns_total counter"),
              std::string::npos);
    EXPECT_NE(text.find("simple_ha_promotions_total 1"), std::string::npos);
    EXPECT_NE(text.find("# TYPE simple_ha_wal_apply_failures_total counter"),
              std::string::npos);

    // Exported with the HA metrics on /metrics.
    const std::string ha_text = HAMetricManager::instance().serialize_metrics();
    EXPECT_EQ(CountOccurrences(ha_text, "# TYPE simple_ha_"), 67u);
    EXPECT_NE(ha_text.find("# TYPE ha_standby_state"), std::string::npos);
}

// The host line names the CPU, the usable cores and the allocator, so a
// stage-time measurement can be scaled to another host.
TEST(SimpleHAMetricsTest, DescribesTheHostForScaling) {
    const std::string host = DescribeHostForScaling();
    EXPECT_NE(host.find("cpu=\""), std::string::npos) << host;
    EXPECT_EQ(host.find("cpu=\"unknown\""), std::string::npos) << host;
    EXPECT_NE(host.find(", usable_cpus="), std::string::npos) << host;
    EXPECT_EQ(host.find("usable_cpus=-1"), std::string::npos) << host;
    EXPECT_NE(host.find(", allocator="), std::string::npos) << host;
}

TEST(SimpleHAMetricsTest, StageTimerAddsMicroseconds) {
    ylt::metric::counter_t counter("stage_timer_test_us", "test");
    StageTimer timer;
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    timer.AddTo(counter);
    EXPECT_GE(counter.value(), 20000);
    EXPECT_LT(counter.value(), 2000000);
    // AddTo restarts the timer.
    const int64_t first = counter.value();
    timer.AddTo(counter);
    EXPECT_LT(counter.value() - first, 20000);
}

}  // namespace
}  // namespace mooncake::ha::simple_ha
