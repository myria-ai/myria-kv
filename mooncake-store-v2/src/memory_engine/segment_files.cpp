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

#include "memory_engine/segment_files.h"

#include <sys/mman.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <thread>

#include <glog/logging.h>

namespace mooncake::v2::memory_engine::detail {

namespace {

// Threads that free the pages at close; as many as fault them in at Open.
constexpr unsigned kReleaseThreads = 32;

uint64_t AlignUp(uint64_t value, uint64_t alignment) {
    return (value + alignment - 1) / alignment * alignment;
}

}  // namespace

std::vector<SegmentFile> CreateFiles(uint64_t size) {
    const uint64_t file_size =
        AlignUp((size + kSegmentFiles - 1) / kSegmentFiles, kSegmentAlignment);
    std::vector<SegmentFile> files;
    for (uint64_t offset = 0; offset < size; offset += file_size) {
        SegmentFile file{.offset = offset,
                         .size = std::min(file_size, size - offset)};
        file.fd = memfd_create("mooncake_segment", MFD_CLOEXEC);
        if (file.fd < 0 ||
            ftruncate(file.fd, static_cast<off_t>(file.size)) != 0) {
            PLOG(ERROR) << "memory engine: creating a " << file.size
                        << " byte memfd";
            if (file.fd >= 0) close(file.fd);
            UnmapAndClose(nullptr, 0, files);
            return {};
        }
        files.push_back(file);
    }
    return files;
}

char* MapFiles(const std::vector<SegmentFile>& files, uint64_t size,
               uint64_t alignment) {
    // Reserve address space with room to align, map the files over it, trim
    // the rest (as 1.x's allocate_buffer_numa_segments does for one map).
    const uint64_t reserve_size = size + alignment;
    void* reserved = mmap(nullptr, reserve_size, PROT_NONE,
                          MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
    if (reserved == MAP_FAILED) {
        PLOG(ERROR) << "reserving " << reserve_size
                    << " bytes of address space";
        return nullptr;
    }
    const uintptr_t start = reinterpret_cast<uintptr_t>(reserved);
    const uintptr_t end = start + reserve_size;
    const uintptr_t aligned = AlignUp(start, alignment);
    if (aligned > start) munmap(reserved, aligned - start);
    if (end > aligned + size) {
        munmap(reinterpret_cast<void*>(aligned + size), end - aligned - size);
    }
    char* base = reinterpret_cast<char*>(aligned);
    for (const auto& file : files) {
        if (file.offset + file.size > size ||
            mmap(base + file.offset, file.size, PROT_READ | PROT_WRITE,
                 MAP_SHARED | MAP_FIXED, file.fd, 0) == MAP_FAILED) {
            LOG(ERROR) << "mapping segment file at " << file.offset << ": "
                       << strerror(errno);
            // The range is ours (reserved above): unmap all of it.
            munmap(base, size);
            return nullptr;
        }
    }
    return base;
}

void UnmapAndClose(char* base, uint64_t size,
                   const std::vector<SegmentFile>& files) {
    std::atomic<size_t> next{0};
    auto work = [&] {
        for (size_t i; (i = next.fetch_add(1)) < files.size();) {
            const SegmentFile& file = files[i];
            if (base != nullptr) munmap(base + file.offset, file.size);
            if (file.fd >= 0) close(file.fd);
        }
    };
    const unsigned threads =
        static_cast<unsigned>(std::min<size_t>(kReleaseThreads, files.size()));
    std::vector<std::thread> pool;
    for (unsigned i = 1; i < threads; ++i) pool.emplace_back(work);
    work();
    for (auto& t : pool) t.join();
    // Anything of the range the files did not cover (a failed MapFiles
    // leaves none, but be sure).
    if (base != nullptr && files.empty()) munmap(base, size);
}

}  // namespace mooncake::v2::memory_engine::detail
