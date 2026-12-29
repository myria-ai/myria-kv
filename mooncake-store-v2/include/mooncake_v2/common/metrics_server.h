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

// The HTTP endpoint of a 2.0 process's metrics: /metrics and /health, and
// any page the process adds.
#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "mooncake_v2/common/error_code.h"

namespace mooncake::v2 {

// Serves, on every address:
//   GET /metrics  what `render` returns (Prometheus text format);
//   GET /health   the JSON body `health` returns, 200 while healthy, 503
//                 otherwise;
//   GET <path>    each page added: the JSON body it returns for the
//                 request's query, 200, or 503 when it says not ok.
// One thread of its own.
class MetricsServer {
   public:
    MetricsServer();
    ~MetricsServer();  // Stop()

    // `port` 0: any free one (tests); see port(). `who` names the process
    // in the log.
    tl::expected<void, ErrorCode> Start(
        std::string who, uint16_t port, std::function<std::string()> render,
        std::function<std::pair<bool, std::string>()> health);
    // Before Start. `query(name)`: that parameter, URL-decoded; empty when
    // absent.
    using Query = std::function<std::string(std::string_view name)>;
    using Page = std::function<std::pair<bool, std::string>(const Query&)>;
    void AddPage(std::string path, Page page);
    uint16_t port() const;
    void Stop();

   private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace mooncake::v2
