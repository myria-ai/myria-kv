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

#include "mooncake_v2/local_engine/local_engine.h"

#include "local_engine/bucket_local_engine.h"
#include "local_engine/memory_local_engine.h"

namespace mooncake::v2::local_engine {

tl::expected<std::unique_ptr<LocalEngine>, ErrorCode> CreateLocalEngine(
    std::string_view type) {
    if (type == "memory") {
        return std::make_unique<MemoryLocalEngine>();
    }
    if (type == "bucket") {
        return std::make_unique<BucketLocalEngine>();
    }
    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
}

}  // namespace mooncake::v2::local_engine
