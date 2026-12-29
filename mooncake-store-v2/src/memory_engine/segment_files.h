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

// The memfds a segment is made of, and mapping them as one range. Shared by
// the memory engine and by the real client's connection to it.
#pragma once

#include <cstdint>
#include <vector>

#include "mooncake_v2/memory_engine/memory_engine.h"

namespace mooncake::v2::memory_engine::detail {

// Creates the memfds for a segment of `size` bytes: kSegmentFiles of them at
// most, each a multiple of kSegmentAlignment long but the last. Empty on
// failure (nothing left open).
std::vector<SegmentFile> CreateFiles(uint64_t size);

// Maps `files`, which cover [0, size) end to end, shared and contiguously at
// a base aligned to `alignment`. nullptr on failure, nothing left mapped.
char* MapFiles(const std::vector<SegmentFile>& files, uint64_t size,
               uint64_t alignment);

// Unmaps [base, base + size) if base is set and closes the files, the last
// references to their pages: freeing them takes several threads.
void UnmapAndClose(char* base, uint64_t size,
                   const std::vector<SegmentFile>& files);

}  // namespace mooncake::v2::memory_engine::detail
