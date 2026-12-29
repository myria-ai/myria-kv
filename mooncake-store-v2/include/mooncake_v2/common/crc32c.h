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

// CRC-32C (Castagnoli). The table-driven fallback is copied from
// mooncake-store/include/crc32c.h @ 5039f673; 2.0 adds the SSE4.2 path,
// since every value written gets one (and every value read, with the local
// engine's verify_reads).
#pragma once

#include <cstddef>
#include <cstdint>

namespace mooncake::v2 {

// CRC-32C of `len` bytes, continuing from `crc` (0 to start).
uint32_t Crc32cExtend(uint32_t crc, const void* data, size_t len);

inline uint32_t Crc32c(const void* data, size_t len) {
    return Crc32cExtend(0, data, len);
}

}  // namespace mooncake::v2
