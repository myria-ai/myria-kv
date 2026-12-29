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

#include "mooncake_v2/memory_engine/memory_engine.h"

#include <errno.h>
#include <numa.h>
#include <numaif.h>
#include <sys/mman.h>
#include <sys/random.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cinttypes>
#include <cstdio>
#include <cstring>
#include <future>
#include <memory>
#include <optional>
#include <thread>

#include <glog/logging.h>

#include "memory_engine/segment_files.h"
#include "memory_location.h"
#include "transfer_engine.h"

namespace mooncake::v2::memory_engine {

namespace {

uint64_t AlignUp(uint64_t value, uint64_t alignment) {
    return (value + alignment - 1) / alignment * alignment;
}

std::string JoinNodes(const std::vector<int>& nodes) {
    std::string out;
    for (size_t i = 0; i < nodes.size(); ++i) {
        if (i) out += ",";
        out += std::to_string(nodes[i]);
    }
    return out;
}

// Copied from mooncake-store/src/utils.cpp (IsNumaNodeAllowedForMemory).
bool NodeAllowedForMemory(int node) {
    if (numa_available() < 0 || node < 0 || node > numa_max_node()) {
        return false;
    }
    struct bitmask* allowed = numa_get_mems_allowed();
    const bool in_allowed =
        allowed != nullptr && numa_bitmask_isbitset(allowed, node);
    if (allowed != nullptr) numa_bitmask_free(allowed);
    return in_allowed && numa_node_size64(node, nullptr) > 0;
}

// Copied from mooncake-store/src/utils.cpp (GetTaskMemPolicyNodes): the nodes
// of the inherited task memory policy (numactl --membind, --interleave), if
// it names any.
std::optional<std::vector<int>> TaskMemPolicyNodes() {
    if (numa_available() < 0) return std::nullopt;
    struct bitmask* mask = numa_allocate_nodemask();
    int mode = 0;
    // maxnode is size + 1, as libnuma passes it: the kernel uses maxnode - 1.
    if (get_mempolicy(&mode, mask->maskp, mask->size + 1, nullptr, 0) != 0) {
        numa_free_nodemask(mask);
        return std::nullopt;
    }
    // The low bits hold the mode; MPOL_F_STATIC_NODES and friends sit above.
    constexpr int kModeMask = 0xff;
    constexpr int kPreferredMany = 5;       // MPOL_PREFERRED_MANY
    constexpr int kWeightedInterleave = 6;  // MPOL_WEIGHTED_INTERLEAVE
    const int base_mode = mode & kModeMask;
    std::optional<std::vector<int>> nodes;
    if (base_mode == MPOL_BIND || base_mode == MPOL_INTERLEAVE ||
        base_mode == kPreferredMany || base_mode == kWeightedInterleave) {
        nodes.emplace();
        for (int node = 0; node <= numa_max_node(); ++node) {
            if (numa_bitmask_isbitset(mask, node)) nodes->push_back(node);
        }
    }
    numa_free_nodemask(mask);
    return nodes;
}

// Copied from mooncake-store/src/utils.cpp (GetMemoryNumaCandidateNodes):
// nodes with memory and CPUs that the process may use, within an inherited
// task policy.
std::vector<int> CandidateNodes() {
    std::vector<int> nodes;
    if (numa_available() < 0) return nodes;
    const std::optional<std::vector<int>> policy_nodes = TaskMemPolicyNodes();
    struct bitmask* cpus = numa_allocate_cpumask();
    for (int node = 0; node <= numa_max_node(); ++node) {
        if (!NodeAllowedForMemory(node)) continue;
        if (policy_nodes.has_value() &&
            !std::binary_search(policy_nodes->begin(), policy_nodes->end(),
                                node)) {
            continue;
        }
        numa_bitmask_clearall(cpus);
        if (numa_node_to_cpus(node, cpus) == 0 &&
            numa_bitmask_weight(cpus) > 0) {
            nodes.push_back(node);
        }
    }
    numa_free_cpumask(cpus);
    return nodes;
}

SegmentId NewSegmentId() {
    uint64_t words[2] = {0, 0};
    size_t got = 0;
    while (got < sizeof(words)) {
        const ssize_t n = getrandom(reinterpret_cast<char*>(words) + got,
                                    sizeof(words) - got, 0);
        if (n < 0) {
            if (errno == EINTR) continue;
            PLOG(FATAL) << "getrandom";
        }
        got += static_cast<size_t>(n);
    }
    return SegmentId{.high = words[0], .low = words[1]};
}

bool BindRegion(void* addr, uint64_t size, int node) {
    struct bitmask* mask = numa_allocate_nodemask();
    numa_bitmask_setbit(mask, node);
    // maxnode is size + 1, as libnuma passes it.
    const long rc =
        mbind(addr, size, MPOL_BIND, mask->maskp, mask->size + 1, 0);
    const int saved_errno = errno;
    numa_free_nodemask(mask);
    if (rc != 0) {
        LOG(ERROR) << "memory engine: mbind to NUMA node " << node
                   << " failed: " << strerror(saved_errno);
        return false;
    }
    return true;
}

// Threads that fault the segment's pages in before TE registration, and the
// unit they take at a time. Left to ibv_reg_mr, they are faulted in on one
// thread: measured on 256 GiB, one memfd took 64 s against 9 s for
// anonymous memory. In kSegmentFiles memfds they fault in in parallel.
constexpr unsigned kPopulateThreads = 32;
constexpr uint64_t kPopulateChunk = 1ull << 30;

// Faults in every page of [base, base + size), in parallel, by writing a
// zero to it: pages land on the node their region's policy names. Faster
// than MADV_POPULATE_WRITE (measured on 64 GiB in 64 memfds: 1.4 s against 3.9 s
// with 32 threads), and the same on kernels before 5.14. Out of memory on a
// bound node is SIGBUS here, as it would be in ibv_reg_mr.
void Populate(char* base, uint64_t size) {
    const uint64_t chunks = (size + kPopulateChunk - 1) / kPopulateChunk;
    const unsigned threads =
        static_cast<unsigned>(std::min<uint64_t>(kPopulateThreads, chunks));
    std::atomic<uint64_t> next{0};
    const long page = sysconf(_SC_PAGESIZE);
    auto work = [&] {
        for (uint64_t c; (c = next.fetch_add(1)) < chunks;) {
            volatile char* start = base + c * kPopulateChunk;
            const uint64_t length =
                std::min(kPopulateChunk, size - c * kPopulateChunk);
            for (uint64_t off = 0; off < length; off += page) start[off] = 0;
        }
    };
    std::vector<std::thread> pool;
    for (unsigned i = 1; i < threads; ++i) pool.emplace_back(work);
    work();
    for (auto& t : pool) t.join();
}

// Starts an operation and waits for its result, `timeout` at most if set:
// nullopt then. A late result is dropped.
std::optional<ErrorCode> WaitFor(
    const std::function<void(std::function<void(ErrorCode)>)>& start,
    std::optional<std::chrono::milliseconds> timeout = std::nullopt) {
    auto done = std::make_shared<std::promise<ErrorCode>>();
    auto result = done->get_future();
    start([done](ErrorCode code) { done->set_value(code); });
    if (timeout && result.wait_for(*timeout) != std::future_status::ready) {
        return std::nullopt;
    }
    return result.get();
}

}  // namespace

std::string SegmentId::ToString() const {
    char buf[40];
    std::snprintf(buf, sizeof(buf), "%016" PRIx64 "-%016" PRIx64, high, low);
    return buf;
}

tl::expected<std::vector<int>, ErrorCode> ResolveNumaNodes(
    const std::vector<int>& requested) {
    if (requested.size() == 1 && requested[0] == kNoNumaBinding) {
        return std::vector<int>{};
    }
    if (requested.empty()) {
        std::vector<int> nodes = CandidateNodes();
        // One node (or none known): nothing to split, leave it unbound.
        if (nodes.size() <= 1) return std::vector<int>{};
        return nodes;
    }
    std::vector<int> sorted = requested;
    std::sort(sorted.begin(), sorted.end());
    if (std::adjacent_find(sorted.begin(), sorted.end()) != sorted.end()) {
        LOG(ERROR) << "memory engine: NUMA node listed twice in ["
                   << JoinNodes(requested) << "]";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    for (int node : requested) {
        if (!NodeAllowedForMemory(node)) {
            LOG(ERROR) << "memory engine: NUMA node " << node
                       << " does not exist, has no memory, or is not in this "
                          "process's mems_allowed";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }
    return requested;
}

MemoryEngine::MemoryEngine() = default;

MemoryEngine::~MemoryEngine() { Close(std::chrono::milliseconds{0}); }

tl::expected<void, ErrorCode> MemoryEngine::Open(const Options& options,
                                                 SegmentRegistrar* registrar) {
    if (layout_.base != nullptr) {
        LOG(ERROR) << "memory engine: already open";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (options.size_bytes == 0 || options.transfer_engine == nullptr ||
        registrar == nullptr ||
        (options.protocol != "rdma" && options.protocol != "tcp")) {
        LOG(ERROR) << "memory engine: invalid options (size "
                   << options.size_bytes << ", protocol " << options.protocol
                   << ")";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto nodes = ResolveNumaNodes(options.numa_nodes);
    if (!nodes) return tl::make_unexpected(nodes.error());

    options_ = options;
    registrar_ = registrar;
    const uint64_t parts = std::max<size_t>(1, nodes->size());
    const uint64_t size =
        AlignUp(options.size_bytes, kSegmentAlignment * parts);
    UpdateStats([&](Stats& s) {
        s = Stats{};
        s.state = Stats::State::kOpening;
        s.size_bytes = size;
    });

    layout_.files = detail::CreateFiles(size);
    if (layout_.files.empty()) {
        Release();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    layout_.base = detail::MapFiles(layout_.files, size, kSegmentAlignment);
    if (layout_.base == nullptr) {
        Release();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    layout_.size = size;

    // Bind before anything touches a page: pages are placed by the policy in
    // force when they are faulted in (by TE registration under RDMA).
    const uint64_t region_size = size / parts;
    for (uint64_t i = 0; i < parts; ++i) {
        Region region{.offset = i * region_size, .size = region_size};
        if (!nodes->empty()) {
            region.numa_node = (*nodes)[i];
            if (!BindRegion(static_cast<char*>(layout_.base) + region.offset,
                            region.size, region.numa_node)) {
                Release();
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
        }
        layout_.regions.push_back(region);
    }

    // RDMA picks a NIC near each region from a "segments:" location (TE's
    // memory_location.h splits the buffer evenly, as above).
    const std::string location = options.protocol == "rdma" && !nodes->empty()
                                     ? buildSegmentsLocation(4096, *nodes)
                                     : kWildcardLocation;
    const auto populate_start = std::chrono::steady_clock::now();
    Populate(static_cast<char*>(layout_.base), size);
    populate_time_ = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - populate_start);
    const auto start = std::chrono::steady_clock::now();
    const int rc = options.transfer_engine->registerLocalMemory(
        layout_.base, size, location, /*remote_accessible=*/true,
        /*update_metadata=*/true);
    te_register_time_ = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start);
    if (rc != 0) {
        LOG(ERROR) << "memory engine: registering " << size
                   << " bytes with TE failed, rc=" << rc;
        Release();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    te_registered_ = true;
    UpdateStats([&](Stats& s) {
        s.regions = layout_.regions;
        s.populate_time = populate_time_;
        s.te_register_time = te_register_time_;
    });

    segment_ = SegmentInfo{
        .segment_id = NewSegmentId(),
        .base = reinterpret_cast<uint64_t>(layout_.base),
        .size = size,
        .location = location,
        .te_endpoint = options.transfer_engine->getLocalIpAndPort(),
        .protocol = options.protocol,
    };
    UpdateStats([&](Stats& s) { s.segment_id = segment_.segment_id; });
    const ErrorCode registered = *WaitFor(
        [&](auto done) { registrar_->Register(segment_, std::move(done)); });
    if (registered != ErrorCode::OK) {
        LOG(ERROR) << "memory engine: registering segment "
                   << segment_.segment_id.ToString()
                   << " failed: " << toString(registered);
        Release();
        return tl::make_unexpected(registered);
    }
    registered_ = true;
    UpdateStats([](Stats& s) {
        s.state = Stats::State::kOpen;
        s.registered = true;
    });
    LOG(INFO) << "memory engine: segment " << segment_.segment_id.ToString()
              << " open, " << size << " bytes at " << layout_.base
              << ", NUMA nodes [" << JoinNodes(*nodes) << "], location "
              << location << ", populated in " << populate_time_.count()
              << " ms, TE registration " << te_register_time_.count() << " ms";
    return {};
}

void MemoryEngine::Close(std::chrono::milliseconds grace) {
    if (layout_.base == nullptr && layout_.files.empty()) return;
    UpdateStats([](Stats& s) { s.state = Stats::State::kClosing; });
    if (registered_) {
        const std::optional<ErrorCode> unregistered = WaitFor(
            [&](auto done) { registrar_->Unregister(grace, std::move(done)); },
            grace + kUnregisterMargin);
        if (!unregistered) {
            LOG(WARNING) << "memory engine: unregistering segment "
                         << segment_.segment_id.ToString() << " took over "
                         << (grace + kUnregisterMargin).count()
                         << " ms; freeing it anyway";
        } else if (*unregistered != ErrorCode::OK) {
            LOG(WARNING) << "memory engine: unregistering segment "
                         << segment_.segment_id.ToString()
                         << " failed: " << toString(*unregistered)
                         << "; freeing it anyway";
        }
        registered_ = false;
        UpdateStats([](Stats& s) { s.registered = false; });
    }
    Release();
}

void MemoryEngine::Release() {
    if (te_registered_) {
        const int rc = options_.transfer_engine->unregisterLocalMemory(
            layout_.base, /*update_metadata=*/true);
        if (rc != 0) {
            LOG(WARNING) << "memory engine: unregistering the memory from TE "
                            "failed, rc="
                         << rc;
        }
        te_registered_ = false;
    }
    detail::UnmapAndClose(static_cast<char*>(layout_.base), layout_.size,
                          layout_.files);
    layout_ = Layout{};
    segment_ = SegmentInfo{};
    registrar_ = nullptr;
    te_register_time_ = std::chrono::milliseconds{0};
    populate_time_ = std::chrono::milliseconds{0};
    UpdateStats([](Stats& s) { s = Stats{}; });
}

void MemoryEngine::UpdateStats(const std::function<void(Stats&)>& update) {
    std::lock_guard lock(stats_mutex_);
    update(stats_);
}

Stats MemoryEngine::GetStats() const {
    std::lock_guard lock(stats_mutex_);
    return stats_;
}

const char* ToString(Stats::State state) {
    switch (state) {
        case Stats::State::kClosed:
            return "closed";
        case Stats::State::kOpening:
            return "opening";
        case Stats::State::kOpen:
            return "open";
        case Stats::State::kClosing:
            return "closing";
    }
    return "unknown";
}

}  // namespace mooncake::v2::memory_engine
