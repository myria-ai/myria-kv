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

// ylt's own log (easylog), which coro_rpc and coro_http write to.
#pragma once

#include <ylt/easylog.hpp>

namespace mooncake::v2 {

// Call first thing in main. Unconfigured, easylog queues every record for a
// writer thread that only easylog::init_log starts, so the records pile up
// for good; and this repo's Release flags leave NDEBUG undefined
// (mooncake-common/common.cmake), which makes easylog's default level TRACE:
// coro_rpc writes about eight records per call. In a staging cluster
// that held the real client serving sglang at +4.7 GiB/h (about 2.7 KB per
// dummy call). As 1.x (mooncake::init_ylt_log_level): WARN; and written at
// once to the console rather than queued, so that ylt's warnings are seen.
inline void ConfigureYltLog() {
    easylog::set_min_severity(easylog::Severity::WARN);
    easylog::set_async(false);
}

}  // namespace mooncake::v2
