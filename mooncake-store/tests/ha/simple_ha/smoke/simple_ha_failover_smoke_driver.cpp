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

// Simple HA failover smoke driver (process level, manual; not a ctest).
//
// Driven by run_failover_smoke.sh against two Simple HA masters:
//  1. checks that the standby does not listen on its client RPC port, mounts
//     a segment on the leader and writes <num_keys> keys;
//  2. keeps the client alive with pings until the leader process is gone;
//  3. waits for the survivor to open its client RPC port and serve, then
//     checks that every key is served
//     from its original replica buffer (promotion restore), that the client
//     is asked to remount once (NEED_REMOUNT -> ReMountSegment -> OK), and
//     that a new allocation does not overlap a restored range.
//
// Only master metadata is exercised; the segment is never registered with a
// transfer engine and no payload is moved.
//
// Usage: simple_ha_failover_smoke_driver <leader> <survivor> <num_keys>
// Prints one status line per step and "RESULT PASS" / "RESULT FAIL".

#include <arpa/inet.h>
#include <glog/logging.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <iostream>
#include <map>
#include <string>
#include <thread>

#include "master_client.h"
#include "types.h"

using namespace mooncake;
using namespace std::chrono_literals;

namespace {

constexpr size_t kValueSize = 4096;
constexpr auto kSurvivorWait = 60s;

uintptr_t BufferAddress(const Replica::Descriptor& replica) {
    return replica.get_memory_descriptor().buffer_descriptor.buffer_address_;
}

// True when a TCP connection to the IPv4 "host:port" address succeeds.
bool TcpPortOpen(const std::string& address) {
    const auto colon = address.rfind(':');
    if (colon == std::string::npos) {
        return false;
    }
    sockaddr_in target{};
    target.sin_family = AF_INET;
    target.sin_port =
        htons(static_cast<uint16_t>(std::stoi(address.substr(colon + 1))));
    if (inet_pton(AF_INET, address.substr(0, colon).c_str(),
                  &target.sin_addr) != 1) {
        return false;
    }
    const int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        return false;
    }
    const bool open = connect(fd, reinterpret_cast<const sockaddr*>(&target),
                              sizeof(target)) == 0;
    close(fd);
    return open;
}

}  // namespace

int main(int argc, char** argv) {
    google::InitGoogleLogging(argv[0]);
    if (argc != 4) {
        std::cerr << "usage: " << argv[0]
                  << " <leader> <survivor> <num_keys>\n";
        return 2;
    }
    const std::string leader_addr = argv[1];
    const std::string survivor_addr = argv[2];
    const int num_keys = std::stoi(argv[3]);
    const UUID client_id = generate_uuid();

    MasterClient leader(client_id);
    if (leader.Connect(leader_addr) != ErrorCode::OK) {
        std::cout << "FAIL connect leader" << std::endl;
        return 1;
    }
    // As with the existing HA, the standby does not listen on its client
    // RPC port.
    if (TcpPortOpen(survivor_addr)) {
        std::cout << "FAIL standby client RPC port is open" << std::endl;
        return 1;
    }
    std::cout << "STANDBY_CLIENT_PORT closed" << std::endl;
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "smoke-segment";
    segment.base = 0x300000000;
    segment.size = 64 << 20;
    segment.te_endpoint = "127.0.0.1:17777";
    segment.protocol = "tcp";
    if (auto mount = leader.MountSegment(segment); !mount) {
        std::cout << "FAIL mount " << toString(mount.error()) << std::endl;
        return 1;
    }

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {segment.name};
    std::map<std::string, uintptr_t> addresses;
    for (int i = 0; i < num_keys; ++i) {
        const std::string key = "smoke-key-" + std::to_string(i);
        auto start = leader.PutStart(key, {kValueSize}, config);
        if (!start || start->empty() || !(*start)[0].is_memory_replica()) {
            std::cout << "FAIL put_start " << key << std::endl;
            return 1;
        }
        if (auto end = leader.PutEnd(ObjectMeta{key, std::nullopt},
                                     ReplicaType::MEMORY);
            !end) {
            std::cout << "FAIL put_end " << key << std::endl;
            return 1;
        }
        addresses[key] = BufferAddress((*start)[0]);
    }
    std::cout << "WROTE " << addresses.size() << " keys" << std::endl;

    // Keep the client alive on the leader until it disappears.
    while (leader.Ping()) {
        std::this_thread::sleep_for(500ms);
    }
    const auto gone = std::chrono::steady_clock::now();
    std::cout << "LEADER_GONE" << std::endl;

    // A standby has no client RPC listener: the survivor accepts connections
    // only once it serves. Polled with plain TCP connects, so the measured
    // time does not include the client pool's 1s reconnect steps.
    while (!TcpPortOpen(survivor_addr)) {
        if (std::chrono::steady_clock::now() - gone > kSurvivorWait) {
            std::cout << "FAIL survivor never opened its client RPC port"
                      << std::endl;
            return 1;
        }
        std::this_thread::sleep_for(20ms);
    }
    MasterClient survivor(client_id);
    while (true) {
        const ErrorCode connected = survivor.Connect(survivor_addr);
        if (connected == ErrorCode::OK) {
            break;
        }
        if (std::chrono::steady_clock::now() - gone > kSurvivorWait) {
            std::cout << "FAIL connect survivor, last_error="
                      << toString(connected) << std::endl;
            return 1;
        }
        std::this_thread::sleep_for(100ms);
    }
    // The survivor rejects requests until its promotion restore finished.
    const std::string probe_key = addresses.begin()->first;
    while (true) {
        auto replicas = survivor.GetReplicaList(probe_key);
        if (replicas) {
            break;
        }
        if (std::chrono::steady_clock::now() - gone > kSurvivorWait) {
            std::cout << "FAIL survivor never served, last_error="
                      << toString(replicas.error()) << std::endl;
            return 1;
        }
        std::this_thread::sleep_for(100ms);
    }
    const auto serving_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - gone)
            .count();
    std::cout << "SURVIVOR_SERVING after_ms=" << serving_ms << std::endl;

    int matched = 0;
    for (const auto& [key, address] : addresses) {
        auto replicas = survivor.GetReplicaList(key);
        if (replicas && !replicas->replicas.empty() &&
            replicas->replicas[0].is_memory_replica() &&
            BufferAddress(replicas->replicas[0]) == address) {
            ++matched;
        } else {
            std::cout << "MISMATCH " << key << std::endl;
        }
    }
    std::cout << "MATCHED " << matched << "/" << addresses.size() << std::endl;

    auto ping = survivor.Ping();
    const bool asked_to_remount =
        ping && ping->client_status == ClientStatus::NEED_REMOUNT;
    std::cout << "PING_BEFORE_REMOUNT "
              << (asked_to_remount ? "NEED_REMOUNT" : "unexpected")
              << std::endl;
    auto remount = survivor.ReMountSegment({segment});
    std::cout << "REMOUNT " << (remount ? "OK" : toString(remount.error()))
              << std::endl;
    ping = survivor.Ping();
    const bool remounted = ping && ping->client_status == ClientStatus::OK;
    std::cout << "PING_AFTER_REMOUNT " << (remounted ? "OK" : "unexpected")
              << std::endl;

    // A new write on the survivor must not reuse a restored range.
    const std::string fresh_key = "smoke-after-failover";
    auto fresh = survivor.PutStart(fresh_key, {kValueSize}, config);
    bool overlap = !fresh || fresh->empty();
    if (!overlap) {
        const uintptr_t fresh_address = BufferAddress((*fresh)[0]);
        for (const auto& [key, address] : addresses) {
            if (fresh_address < address + kValueSize &&
                address < fresh_address + kValueSize) {
                overlap = true;
            }
        }
        (void)survivor.PutEnd(ObjectMeta{fresh_key, std::nullopt},
                              ReplicaType::MEMORY);
    }
    std::cout << "FRESH_ALLOCATION " << (overlap ? "OVERLAP" : "OK")
              << std::endl;

    const bool ok = matched == num_keys && asked_to_remount &&
                    remount.has_value() && remounted && !overlap;
    std::cout << (ok ? "RESULT PASS" : "RESULT FAIL") << std::endl;
    return ok ? 0 : 1;
}
