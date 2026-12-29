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

// The memory engine's metrics: their text and its health; the server for
// its own process (common/metrics_server.h); the Prometheus helpers.
#include "mooncake_v2/memory_engine/metrics.h"

#include <algorithm>
#include <atomic>
#include <string>

#include <gtest/gtest.h>
#include <ylt/coro_http/coro_http_client.hpp>

#include "mooncake_v2/common/metrics_server.h"
#include "mooncake_v2/common/prometheus.h"
#include "mooncake_v2/common/version.h"
#include "mooncake_v2/common/ylt_log.h"

namespace mooncake::v2::memory_engine {
namespace {

bool Has(const std::string& text, const std::string& line) {
    return text.find("\n" + line + "\n") != std::string::npos ||
           text.rfind(line + "\n", 0) == 0;
}

TEST(MetricsTest, RendersAnOpenEngine) {
    Stats stats{
        .state = Stats::State::kOpen,
        .segment_id = SegmentId{.high = 0x1234, .low = 0xabcd},
        .size_bytes = 8ull << 30,
        .regions = {Region{.offset = 0, .size = 4ull << 30, .numa_node = 0},
                    Region{.offset = 4ull << 30,
                           .size = 4ull << 30,
                           .numa_node = 1}},
        .populate_time = std::chrono::milliseconds{1500},
        .te_register_time = std::chrono::milliseconds{250},
        .registered = true};
    RegistrarStats registrar{.connected = true,
                             .connections = 2,
                             .registrations = 2,
                             .registration_failures = 1};
    const std::string text = RenderMetrics(stats, &registrar);
    for (const char* line : {
             "mooncake_memory_engine_state{state=\"closed\"} 0",
             "mooncake_memory_engine_state{state=\"opening\"} 0",
             "mooncake_memory_engine_state{state=\"open\"} 1",
             "mooncake_memory_engine_state{state=\"closing\"} 0",
             "mooncake_memory_engine_segment_info{segment_id="
             "\"0000000000001234-000000000000abcd\"} 1",
             "mooncake_memory_engine_segment_bytes 8589934592",
             "mooncake_memory_engine_region_bytes{numa_node=\"0\"} 4294967296",
             "mooncake_memory_engine_region_bytes{numa_node=\"1\"} 4294967296",
             "mooncake_memory_engine_populate_seconds 1.5",
             "mooncake_memory_engine_te_register_seconds 0.25",
             "mooncake_memory_engine_registered 1",
             "mooncake_memory_engine_real_client_connected 1",
             "mooncake_memory_engine_real_client_connections_total 2",
             "mooncake_memory_engine_registrations_total 2",
             "mooncake_memory_engine_registration_failures_total 1",
             "# TYPE mooncake_memory_engine_registrations_total counter",
         }) {
        EXPECT_TRUE(Has(text, line)) << line << "\nin:\n" << text;
    }
}

// In the real client's process: the engine's own lines only.
TEST(MetricsTest, InProcessLeavesOutTheRegistrar) {
    const std::string text = RenderMetrics(Stats{});
    EXPECT_TRUE(Has(text, "mooncake_memory_engine_state{state=\"closed\"} 1"));
    EXPECT_TRUE(Has(text, "mooncake_memory_engine_segment_bytes 0"));
    EXPECT_EQ(text.find("segment_info{"), std::string::npos);
    EXPECT_EQ(text.find("real_client"), std::string::npos);
}

struct Response {
    int status = 0;
    std::string body;
};

Response Get(uint16_t port, const std::string& path) {
    coro_http::coro_http_client client;
    auto got = async_simple::coro::syncAwait(
        client.async_get("http://127.0.0.1:" + std::to_string(port) + path));
    // The body points into the client's buffer.
    return Response{got.status, std::string(got.resp_body)};
}

TEST(MetricsTest, HealthyWhileOpen) {
    auto [opening_ok, opening] = Health(Stats{.state = Stats::State::kOpening});
    EXPECT_FALSE(opening_ok);
    EXPECT_EQ(opening, "{\"status\":\"opening\"}");
    auto [open_ok, open] = Health(Stats{.state = Stats::State::kOpen});
    EXPECT_TRUE(open_ok);
    EXPECT_EQ(open, "{\"status\":\"open\"}");
}

TEST(MetricsTest, ServerServesMetricsAndHealth) {
    std::atomic<bool> healthy{false};
    MetricsServer server;
    ASSERT_TRUE(server.Start(
        "test", 0, [] { return std::string("some_metric 1\n"); },
        [&] {
            return std::pair{healthy.load(),
                             std::string(healthy ? "{\"status\":\"open\"}"
                                                 : "{\"status\":\"opening\"}")};
        }));
    ASSERT_NE(server.port(), 0);

    auto metrics = Get(server.port(), "/metrics");
    EXPECT_EQ(metrics.status, 200);
    EXPECT_EQ(metrics.body, "some_metric 1\n");

    auto health = Get(server.port(), "/health");
    EXPECT_EQ(health.status, 503);
    EXPECT_EQ(health.body, "{\"status\":\"opening\"}");
    healthy = true;
    health = Get(server.port(), "/health");
    EXPECT_EQ(health.status, 200);
    EXPECT_EQ(health.body, "{\"status\":\"open\"}");

    const uint16_t port = server.port();
    server.Stop();
    EXPECT_NE(Get(port, "/metrics").status, 200);
}

// A page the process adds: the request's query, URL-decoded; 503 when not
// ok.
TEST(MetricsTest, ServerServesAddedPages) {
    MetricsServer server;
    server.AddPage("/page", [](const MetricsServer::Query& query) {
        const std::string key = query("key");
        return std::pair{key != "no", "{\"key\":\"" + key + "\"}"};
    });
    ASSERT_TRUE(server.Start(
        "test", 0, [] { return std::string(); },
        [] { return std::pair{true, std::string()}; }));
    auto page = Get(server.port(), "/page");
    EXPECT_EQ(page.status, 200);
    EXPECT_EQ(page.body, "{\"key\":\"\"}");
    page = Get(server.port(), "/page?key=a%2Fb%20c");
    EXPECT_EQ(page.status, 200);
    EXPECT_EQ(page.body, "{\"key\":\"a/b c\"}");
    page = Get(server.port(), "/page?key=no");
    EXPECT_EQ(page.status, 503);
    EXPECT_EQ(Get(server.port(), "/other").status, 404);
}

TEST(MetricsTest, PortInUseFailsStart) {
    MetricsServer first;
    ASSERT_TRUE(first.Start(
        "test", 0, [] { return std::string(); },
        [] { return std::pair{true, std::string()}; }));
    MetricsServer second;
    EXPECT_FALSE(second.Start(
        "test", first.port(), [] { return std::string(); },
        [] { return std::pair{true, std::string()}; }));
}

// Buckets as `le` (a value on a bound is in it), cumulative, written as 1.x
// writes them; _sum and _count with the labels too.
TEST(PrometheusTest, HistogramAsOneXWritesIt) {
    const std::vector<uint64_t> bounds = {10, 100};
    prom::Histogram h(bounds);
    for (uint64_t v : {5, 10, 11, 100, 1000}) h.Observe(v);
    prom::Writer w(prom::Writer::Label("client_mode", "real"));
    w.Header("x_latency", "histogram", "help");
    w.HistogramSamples("x_latency", h, prom::Writer::Label("op", "a\"b"));
    const std::string text = w.Take();
    for (const char* line : {
             "x_latency_bucket{client_mode=\"real\",op=\"a\\\"b\","
             "le=\"10.000000\"} 2",
             "x_latency_bucket{client_mode=\"real\",op=\"a\\\"b\","
             "le=\"100.000000\"} 4",
             "x_latency_bucket{client_mode=\"real\",op=\"a\\\"b\","
             "le=\"+Inf\"} 5",
             "x_latency_sum{client_mode=\"real\",op=\"a\\\"b\"} 1126",
             "x_latency_count{client_mode=\"real\",op=\"a\\\"b\"} 5",
         }) {
        EXPECT_TRUE(Has(text, line)) << line << "\nin:\n" << text;
    }
}

// 2.0's fine latency buckets: 50 us to 20 s, each about 1.25 times the
// one before, so that no stretch is coarse (1.x's go from 20 ms straight to
// 50 ms).
TEST(PrometheusTest, FineBucketsGrowByTheFactor) {
    const auto& b = prom::kFineLatencyBucketsUs;
    ASSERT_EQ(b.size(), 59u);
    EXPECT_EQ(b.front(), 50u);
    EXPECT_GE(b.back(), 20'000'000u);
    EXPECT_LT(b[b.size() - 2], 20'000'000u);
    for (size_t k = 1; k < b.size(); ++k) {
        const double ratio = static_cast<double>(b[k]) / b[k - 1];
        EXPECT_GE(ratio, 1.2) << k;
        EXPECT_LE(ratio, 1.3) << k;
    }
    EXPECT_EQ(
        std::count_if(b.begin(), b.end(),
                      [](uint64_t x) { return x > 20'000 && x < 50'000; }),
        4);
    // Rounding to whole units never repeats a bound.
    EXPECT_EQ(prom::ExponentialBuckets(1, 1.1, 3),
              (std::vector<uint64_t>{1, 2, 3}));
}

TEST(PrometheusTest, BuildInfoNamesTheBuild) {
    // Configured from this checkout (or MOONCAKE_GIT_COMMIT): a commit.
    const std::string commit = GitCommit();
    EXPECT_NE(commit, "unknown");
    EXPECT_GE(commit.size(), 40u);
    EXPECT_EQ(std::string(DisplayVersion()),
              std::string(Version()) + " (git: " + commit.substr(0, 12) +
                  (commit.ends_with("-dirty") ? "-dirty" : "") + ")");
    prom::Writer w(prom::Writer::Label("client_mode", "real"));
    prom::BuildInfo(w);
    const std::string line =
        "mooncake_build_info{client_mode=\"real\","
        "version=\"" +
        std::string(Version()) + "\",git_commit=\"" + commit + "\"} 1";
    const std::string text = w.Take();
    EXPECT_TRUE(Has(text, line)) << line << "\nin:\n" << text;
}

// What the 2.0 binaries call first thing: unconfigured, easylog keeps every
// coro_rpc record (TRACE here, NDEBUG being undefined) in a queue nothing
// drains.
TEST(YltLogTest, WarnsAtOnceAndKeepsNothingBelow) {
    ConfigureYltLog();
    auto& log = easylog::logger<>::instance();
    EXPECT_FALSE(log.check_severity(easylog::Severity::TRACE));
    EXPECT_FALSE(log.check_severity(easylog::Severity::INFO));
    EXPECT_TRUE(log.check_severity(easylog::Severity::WARN));
    EXPECT_FALSE(log.get_async());
}

TEST(PrometheusTest, ByLabelMakesEachOnceAndKeepsThem) {
    prom::ByLabel<std::atomic<uint64_t>> counts(
        [] { return std::make_unique<std::atomic<uint64_t>>(0); });
    counts.At("b") += 2;
    counts.At("a") += 1;
    counts.At("b") += 3;
    std::vector<std::pair<std::string, uint64_t>> seen;
    counts.ForEach([&](const std::string& label, const auto& v) {
        seen.emplace_back(label, v.load());
    });
    EXPECT_EQ(seen, (std::vector<std::pair<std::string, uint64_t>>{
                        {"a", 1}, {"b", 5}}));
}

}  // namespace
}  // namespace mooncake::v2::memory_engine
