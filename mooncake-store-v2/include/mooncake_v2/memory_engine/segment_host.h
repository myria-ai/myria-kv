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

// How the real client receives the memory engine's segment, the same in both
// of the engine's forms (memory-engine.md, 3.3 and 4.4):
//  - in its own process (the default): the real client listens on a unix
//    socket (MemoryEngineListener) and the engine connects to it, as a dummy
//    client does: SocketRegistrar sends the segment, its memfds attached,
//    and reconnects and sends it again whenever the connection drops (a real
//    client restart). Phase 2's registrar connects to the master the same
//    way, only to another peer;
//  - in the real client's process: InProcessRegistrar hands it over
//    directly.
// In phase 1 the real client registers the segment with the master on the
// engine's behalf (today's mount protocol): SegmentHost is where it does so.
#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "mooncake_v2/memory_engine/memory_engine.h"

namespace mooncake::v2::memory_engine {

// A segment as the real client sees it.
struct HostedSegment {
    SegmentInfo info;
    // The segment mapped in this process: replica addresses (in the
    // engine's address space, from info.base) map to
    // local_base + (address - info.base).
    char* local_base = nullptr;
    std::vector<Region> regions;
};

// Implemented by the real client. Calls come from one thread at a time; the
// `done` callbacks may be called from any thread.
class SegmentHost {
   public:
    virtual ~SegmentHost() = default;
    // Register the segment (phase 1: mount it with the master and keep it
    // mounted). Called again, with the same segment id, after a real client
    // restart, and must then remount the same segment. A restarted engine
    // registers a new segment (a new id) after OnLost.
    virtual void OnRegister(const HostedSegment& segment,
                            std::function<void(ErrorCode)> done) = 0;
    // The engine is closing: have the master unmount the segment (graceful,
    // within `grace`); `done` once it routes nothing there.
    virtual void OnUnregister(std::chrono::milliseconds grace,
                              std::function<void(ErrorCode)> done) = 0;
    // The engine went away without unregistering (crashed, killed): unmount
    // the segment at once. Stop using local_base before returning; the
    // mapping is removed then, which frees the memory.
    virtual void OnLost() = 0;
};

// The engine in the real client's process.
class InProcessRegistrar : public SegmentRegistrar {
   public:
    InProcessRegistrar(SegmentHost* host, const MemoryEngine* engine)
        : host_(host), engine_(engine) {}
    void Register(const SegmentInfo& segment,
                  std::function<void(ErrorCode)> done) override;
    void Unregister(std::chrono::milliseconds grace,
                    std::function<void(ErrorCode)> done) override;

   private:
    SegmentHost* host_;
    const MemoryEngine* engine_;
};

// What SocketRegistrar has done, for metrics. Counts since it started.
struct RegistrarStats {
    bool connected = false;      // to the real client, now
    uint64_t connections = 0;    // connections made
    uint64_t registrations = 0;  // registrations the real client accepted
    uint64_t registration_failures = 0;  // refused or not decodable
};

// The engine side of the socket: connects to the real client's socket at
// `path` and keeps reconnecting while it is down (kReconnectMin to
// kReconnectMax apart). Register waits until a real client has answered;
// each later connection (a restarted real client) is sent the segment
// again. One thread of its own.
class SocketRegistrar : public SegmentRegistrar {
   public:
    static constexpr std::chrono::milliseconds kReconnectMin{100};
    static constexpr std::chrono::milliseconds kReconnectMax{2000};

    explicit SocketRegistrar(const MemoryEngine* engine) : engine_(engine) {}
    ~SocketRegistrar() override;  // Stop()

    // Starts connecting. Fails only on a bad path: nobody listening there
    // yet is waited for.
    tl::expected<void, ErrorCode> Start(const std::string& path);
    // Fails a Register or Unregister still waiting with
    // UNAVAILABLE_IN_CURRENT_STATUS, disconnects and stops the thread. Any
    // thread.
    void Stop();

    void Register(const SegmentInfo& segment,
                  std::function<void(ErrorCode)> done) override;
    // Fails at once if no real client is connected.
    void Unregister(std::chrono::milliseconds grace,
                    std::function<void(ErrorCode)> done) override;

    bool connected() const { return conn_.load() >= 0; }
    // Any thread.
    RegistrarStats GetStats() const;

   private:
    void Run();
    void OnConnected(int conn);
    // False if the message could not be decoded.
    bool OnMessage(const std::vector<char>& message);
    void OnDisconnected();
    bool Send(const std::vector<char>& message, const std::vector<int>& fds);

    const MemoryEngine* engine_;
    std::string path_;
    int wake_fd_ = -1;
    std::atomic<int> conn_{-1};
    std::atomic<uint64_t> connections_{0};
    std::atomic<uint64_t> registrations_{0};
    std::atomic<uint64_t> registration_failures_{0};
    std::thread thread_;
    std::mutex mutex_;  // guards the state below and sends
    std::optional<SegmentInfo> segment_;
    std::function<void(ErrorCode)> register_done_;
    std::function<void(ErrorCode)> unregister_done_;
    bool stopped_ = false;
};

// The real client side of the socket: listens for the memory engine. One
// engine at a time; another one connecting meanwhile is refused. When the
// engine goes, it waits for the next (a restarted engine, a new segment).
// One thread of its own.
class MemoryEngineListener {
   public:
    ~MemoryEngineListener();  // Close()
    // Listens at `path`. Fails if another real client listens there; a
    // socket file nobody listens on (left by a crash) is replaced.
    tl::expected<void, ErrorCode> Listen(const std::string& path,
                                         SegmentHost* host);
    // Stops listening, disconnects and unmaps the segment; the engine keeps
    // it and sends it to the next real client that listens. Not from a
    // SegmentHost call. The host must answer every OnRegister/OnUnregister
    // before it.
    void Close();

    bool connected() const { return connected_.load(); }

   private:
    void Run();
    void Serve(const std::vector<char>& message, std::vector<int>* passed);
    void Disconnect();
    void Unmap();
    // Sends on connection `generation` only: an answer for an engine that
    // has gone is dropped.
    // `unregistered`: the answer to OnUnregister, recorded with it.
    bool Send(uint64_t generation, const std::vector<char>& message,
              bool unregistered = false);

    SegmentHost* host_ = nullptr;
    std::string path_;
    int listen_fd_ = -1;
    int wake_fd_ = -1;
    std::thread thread_;
    std::atomic<bool> connected_{false};
    std::mutex send_mutex_;  // guards conn_ and generation_ for Send
    int conn_ = -1;
    uint64_t generation_ = 0;
    // Touched by the listener's thread only, and by Close after it.
    char* mapped_ = nullptr;
    uint64_t mapped_size_ = 0;
    std::vector<SegmentFile> files_;
    // Set by the host's OnUnregister answer, on any thread; cleared by each
    // Register.
    std::atomic<bool> unregistered_{false};
};

}  // namespace mooncake::v2::memory_engine
