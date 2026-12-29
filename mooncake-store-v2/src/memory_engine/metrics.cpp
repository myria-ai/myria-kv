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

#include "mooncake_v2/memory_engine/metrics.h"

#include <sstream>

namespace mooncake::v2::memory_engine {

namespace {

constexpr const char* kPrefix = "mooncake_memory_engine_";

class Writer {
   public:
    void Header(const char* name, const char* type, const char* help) {
        out_ << "# HELP " << kPrefix << name << ' ' << help << '\n'
             << "# TYPE " << kPrefix << name << ' ' << type << '\n';
    }
    template <typename T>
    void Sample(const char* name, T value, const std::string& labels = "") {
        out_ << kPrefix << name;
        if (!labels.empty()) out_ << '{' << labels << '}';
        out_ << ' ' << value << '\n';
    }
    template <typename T>
    void Metric(const char* name, const char* type, const char* help, T value) {
        Header(name, type, help);
        Sample(name, value);
    }
    std::string Take() { return out_.str(); }

   private:
    std::ostringstream out_;
};

}  // namespace

std::string RenderMetrics(const Stats& engine,
                          const RegistrarStats* registrar) {
    using State = Stats::State;
    Writer w;
    w.Header("state", "gauge", "Engine state: 1 for the current one.");
    for (State state :
         {State::kClosed, State::kOpening, State::kOpen, State::kClosing}) {
        w.Sample("state", engine.state == state ? 1 : 0,
                 std::string("state=\"") + ToString(state) + "\"");
    }
    w.Header("segment_info", "gauge",
             "The segment being served, by id (to match the master's).");
    if (engine.segment_id != SegmentId{}) {
        w.Sample("segment_info", 1,
                 "segment_id=\"" + engine.segment_id.ToString() + "\"");
    }
    w.Metric("segment_bytes", "gauge", "Size of the segment.",
             engine.size_bytes);
    w.Header("region_bytes", "gauge",
             "Bytes of the segment bound to each NUMA node (-1: unbound).");
    for (const Region& region : engine.regions) {
        w.Sample("region_bytes", region.size,
                 "numa_node=\"" + std::to_string(region.numa_node) + "\"");
    }
    w.Metric("populate_seconds", "gauge",
             "Faulting the segment's pages in at open.",
             engine.populate_time.count() / 1000.0);
    w.Metric("te_register_seconds", "gauge",
             "Registering the segment with the transfer engine at open.",
             engine.te_register_time.count() / 1000.0);
    w.Metric("registered", "gauge",
             "1 while the segment is registered with the master.",
             engine.registered ? 1 : 0);
    if (registrar != nullptr) {
        w.Metric("real_client_connected", "gauge",
                 "1 while connected to the real client.",
                 registrar->connected ? 1 : 0);
        w.Metric("real_client_connections_total", "counter",
                 "Connections made to the real client.",
                 registrar->connections);
        w.Metric("registrations_total", "counter",
                 "Registrations of the segment the real client accepted.",
                 registrar->registrations);
        w.Metric("registration_failures_total", "counter",
                 "Registrations refused, or answers that could not be "
                 "decoded.",
                 registrar->registration_failures);
    }
    return w.Take();
}

std::pair<bool, std::string> Health(const Stats& engine) {
    return {engine.state == Stats::State::kOpen,
            std::string("{\"status\":\"") + ToString(engine.state) + "\"}"};
}

}  // namespace mooncake::v2::memory_engine
