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

// The memory engine's metrics (memory-engine.md, 4.5). In its own process
// MetricsServer (common/metrics_server.h) serves them on --metrics_port; in
// the real client's process the real client appends RenderMetrics to its
// own and opens no port of the engine's.
#pragma once

#include <cstdint>
#include <string>
#include <utility>

#include "mooncake_v2/memory_engine/memory_engine.h"
#include "mooncake_v2/memory_engine/segment_host.h"

namespace mooncake::v2::memory_engine {

// Prometheus text format, names prefixed mooncake_memory_engine_. The
// registrar's lines only if `registrar` is set (in its own process).
std::string RenderMetrics(const Stats& engine,
                          const RegistrarStats* registrar = nullptr);

// Its /health body: {"status":...}, healthy while open. A readiness probe
// (the engine opens for tens of seconds and waits for its real client), not
// a liveness one.
std::pair<bool, std::string> Health(const Stats& engine);

}  // namespace mooncake::v2::memory_engine
