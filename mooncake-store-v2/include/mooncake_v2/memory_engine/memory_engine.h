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

// Memory engine: holds the global segment of the 2.0 mooncake client.
//
// It allocates the segment as a memfd, splits it evenly across NUMA nodes,
// registers it with a Transfer Engine (TE) so that peers reach it by RDMA,
// and registers the segment through a SegmentRegistrar until it closes. It
// does not allocate space inside the segment (the master does), and it does
// not read or write the data. See
// docs/source/design/store/mooncake-2.0/memory-engine.md.
//
// The same code runs in its own process (the default) or inside the real
// client's process; only the registrar and the way the memory reaches the
// real client differ. MemoryEngine starts no thread while open; Open faults
// the pages in with a few short-lived ones.
#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "mooncake_v2/common/error_code.h"

namespace mooncake {
class TransferEngine;
}

namespace mooncake::v2::memory_engine {

// Unique per Open; a remount after a restart of the registrar keeps it.
struct SegmentId {
    uint64_t high = 0;
    uint64_t low = 0;
    bool operator==(const SegmentId&) const = default;
    std::string ToString() const;
};

// What is registered. Phase 1: the real client turns it into today's mount
// request.
struct SegmentInfo {
    SegmentId segment_id;
    // Start of the segment in the memory engine's process. Replica addresses
    // the master hands out are in this address space.
    uint64_t base = 0;
    uint64_t size = 0;
    // The location the segment was registered with in TE.
    std::string location;
    // Handshake address (ip:port) of the TE the segment is registered with.
    std::string te_endpoint;
    std::string protocol;
    // Alignment the master should allocate buffers at. Phase 1's master does
    // not support it and ignores it.
    uint64_t alignment = 4096;
};

// Registers the segment. Phase 1: implemented by the real client, which
// mounts with today's master protocol. Phase 2: talks to the master directly.
// Callbacks may run on any thread.
class SegmentRegistrar {
   public:
    virtual ~SegmentRegistrar() = default;
    // Registers the segment and keeps it registered (heartbeats, remount when
    // the master asks or after a failover) until Unregister. `done` runs once,
    // after the first registration succeeded or failed.
    virtual void Register(const SegmentInfo& segment,
                          std::function<void(ErrorCode)> done) = 0;
    // Has the master unmount the segment: no new allocations at once, the
    // unmount itself after `grace`. Once `done` runs the master routes no
    // reads or writes to the segment.
    virtual void Unregister(std::chrono::milliseconds grace,
                            std::function<void(ErrorCode)> done) = 0;
};

// The segment's size is rounded up to a multiple of this per node: the base
// and every region are slab aligned, as a cachelib master requires.
inline constexpr uint64_t kSegmentAlignment = 4ull << 20;

// The segment is this many memfds at most, mapped end to end. Pages of one
// memfd are faulted in one at a time whatever the number of threads (they
// all go into one file's page cache); with many files they are faulted in
// as fast as anonymous memory (measured: 64 GiB, 32 threads, 4.2 s with 64
// files, 13.4 s with one). Within the 253 fds one unix socket message can
// carry.
inline constexpr uint64_t kSegmentFiles = 64;

// One memfd of the segment: bytes [offset, offset + size) of it.
struct SegmentFile {
    int fd = -1;
    uint64_t offset = 0;
    uint64_t size = 0;
};

struct Options {
    uint64_t size_bytes = 0;
    // NUMA nodes to split the segment across, evenly and in this order.
    // Empty: every node that has memory and CPUs and that the process may
    // use (1.x's default "all"); when that is a single node, the segment is
    // not bound. {kNoNumaBinding}: not bound, pages go where first touched.
    std::vector<int> numa_nodes;
    // Must stay valid until Close. Phase 1 in one process: the real client's.
    TransferEngine* transfer_engine = nullptr;
    // "rdma" or "tcp" (tests).
    std::string protocol = "rdma";
};

inline constexpr int kNoNumaBinding = -1;

// How much longer than its grace Close waits for the registrar to unregister
// the segment: the master RPCs around the grace (1.x retries its unmount
// three times). An exit is not held up by a stuck master beyond it.
inline constexpr std::chrono::milliseconds kUnregisterMargin{5000};

// A part of the segment bound to one NUMA node.
struct Region {
    uint64_t offset = 0;  // from the start of the segment
    uint64_t size = 0;
    int numa_node = kNoNumaBinding;
};

struct Layout {
    // The memfds backing the segment, in offset order, owned by the engine.
    // Standalone, they are passed to the real client, which maps them
    // itself, end to end.
    std::vector<SegmentFile> files;
    // Where the segment is mapped in this process.
    void* base = nullptr;
    uint64_t size = 0;
    // In offset order, end to end.
    std::vector<Region> regions;
};

struct Stats {
    enum class State { kClosed, kOpening, kOpen, kClosing };
    State state = State::kClosed;
    // Set once Open has generated it.
    SegmentId segment_id;
    uint64_t size_bytes = 0;
    std::vector<Region> regions;
    // Faulting in every page at Open, in parallel, then registering the
    // memory with TE (which pins it under RDMA).
    std::chrono::milliseconds populate_time{0};
    std::chrono::milliseconds te_register_time{0};
    bool registered = false;
};

class MemoryEngine {
   public:
    MemoryEngine();
    ~MemoryEngine();  // Close(0 ms) if still open
    MemoryEngine(const MemoryEngine&) = delete;
    MemoryEngine& operator=(const MemoryEngine&) = delete;

    // Allocates and binds the segment, registers it with TE, then registers
    // the segment through `registrar` and waits until that is done. On
    // failure nothing is left allocated or registered. Must not be called on
    // a thread the registrar needs to run its callbacks. `registrar` must
    // stay valid until Close.
    tl::expected<void, ErrorCode> Open(const Options& options,
                                       SegmentRegistrar* registrar);

    // Unregisters the segment through the registrar and waits, `grace`
    // included, kUnregisterMargin longer at most; then unregisters the
    // memory from TE and frees it. If the registrar fails or does not answer
    // in time (the master is unreachable or stuck), the memory is freed
    // anyway: peers then fail on the unregistered memory instead of reading
    // anything wrong, and the master drops the segment at its client TTL.
    void Close(std::chrono::milliseconds grace);

    // Valid between a successful Open and Close; unchanged in between.
    const Layout& layout() const { return layout_; }
    const SegmentInfo& segment() const { return segment_; }
    // Any thread, at any time (a metrics thread while Open waits).
    Stats GetStats() const;

   private:
    void Release();
    void UpdateStats(const std::function<void(Stats&)>& update);

    Options options_;
    SegmentRegistrar* registrar_ = nullptr;
    Layout layout_;
    SegmentInfo segment_;
    bool te_registered_ = false;
    bool registered_ = false;
    std::chrono::milliseconds te_register_time_{0};
    std::chrono::milliseconds populate_time_{0};
    mutable std::mutex stats_mutex_;
    Stats stats_;  // guarded by stats_mutex_
};

const char* ToString(Stats::State state);

// The NUMA nodes Options::numa_nodes resolves to, after the defaults: empty
// means the segment is not bound. Fails for a node that does not exist, has
// no memory, or is outside the process's mems_allowed.
tl::expected<std::vector<int>, ErrorCode> ResolveNumaNodes(
    const std::vector<int>& requested);

}  // namespace mooncake::v2::memory_engine
