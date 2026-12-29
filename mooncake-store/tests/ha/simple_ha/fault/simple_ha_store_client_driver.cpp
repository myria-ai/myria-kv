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

// Simple HA fault injection: a real store client (process level, manual; not a
// ctest).
//
// Driven by run_fault_injection.py. Unlike simple_ha_fault_driver, which calls
// MasterClient directly, this runs mooncake::Client the way an application
// does: it follows the leader key through the HA backend (etcd://...), pings
// the master from its storage heartbeat thread, remounts on NEED_REMOUNT, and
// moves data through the transfer engine (TCP with the P2P handshake; the
// replicas are on its own segment, so reads and writes are local copies). It
// mounts one memory segment and writes and reads objects on it.
//
// The RPC timeouts are coro_rpc's defaults (30s) unless MC_RPC_TIMEOUT_MS /
// MC_RPC_CONNECT_TIMEOUT_MS are set; MC_STORE_CLUSTER_ID selects the cluster.
//
// Usage: simple_ha_store_client_driver <master_entry>
// Prints "READY" once the segment is mounted, then reads one command per stdin
// line and answers one line on stdout ("OK ..." or "FAIL ..."):
//   put <prefix> <count>      OK ok=<n> failed=<n>; keys "<prefix>-<i>"
//   verify <prefix> <count>   OK found=<n> missing=<n> mismatched=<n>
//                             errors=<n>; a missing key is OBJECT_NOT_FOUND,
//                             an error any other failure
//   quit

#include <glog/logging.h>

#include <cstdint>
#include <cstring>
#include <iostream>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <vector>

#include "allocator.h"
#include "client_service.h"
#include "types.h"
#include "utils.h"

using namespace mooncake;

namespace {

constexpr size_t kSegmentSize = 64 * 1024 * 1024;
constexpr size_t kBufferSize = 16 * 1024 * 1024;
constexpr size_t kValueSize = 4096;

// The value of `key`: bytes derived from the key, so a read checks content.
std::string ValueOf(const std::string& key) {
    std::string value(kValueSize, '\0');
    uint64_t state = std::hash<std::string>{}(key) | 1;
    for (auto& byte : value) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        byte = static_cast<char>(state);
    }
    return value;
}

class StoreClientDriver {
   public:
    bool Start(const std::string& master_entry) {
        auto client = Client::Create("localhost", "P2PHANDSHAKE", "tcp",
                                     std::nullopt, master_entry);
        if (!client.has_value()) {
            std::cout << "FAIL create" << std::endl;
            return false;
        }
        client_ = *client;
        buffer_ = std::make_unique<SimpleAllocator>(kBufferSize);
        auto registered = client_->RegisterLocalMemory(
            buffer_->getBase(), kBufferSize, "cpu:0", false, false);
        if (!registered) {
            std::cout << "FAIL register " << toString(registered.error())
                      << std::endl;
            return false;
        }
        segment_ = allocate_buffer_allocator_memory(kSegmentSize);
        if (segment_ == nullptr) {
            std::cout << "FAIL allocate" << std::endl;
            return false;
        }
        auto mounted = client_->MountSegment(segment_, kSegmentSize, "tcp");
        if (!mounted) {
            std::cout << "FAIL mount " << toString(mounted.error())
                      << std::endl;
            return false;
        }
        return true;
    }

    ~StoreClientDriver() {
        client_.reset();
        buffer_.reset();
        if (segment_ != nullptr) {
            free_memory("", segment_);
        }
    }

    std::string Handle(const std::string& line) {
        std::istringstream in(line);
        std::string command;
        std::string prefix;
        int count = 0;
        in >> command >> prefix >> count;
        if (command == "put") {
            return Put(prefix, count);
        }
        if (command == "verify") {
            return Verify(prefix, count);
        }
        return "FAIL unknown command";
    }

   private:
    std::string Put(const std::string& prefix, int count) {
        int ok = 0;
        int failed = 0;
        void* staging = buffer_->allocate(kValueSize);
        for (int i = 0; i < count; ++i) {
            const std::string key = prefix + "-" + std::to_string(i);
            const std::string value = ValueOf(key);
            std::memcpy(staging, value.data(), value.size());
            std::vector<Slice> slices{Slice{staging, value.size()}};
            ReplicateConfig config;
            config.replica_num = 1;
            auto put = client_->Put(key, slices, config);
            if (put) {
                ++ok;
            } else {
                ++failed;
                LOG(WARNING) << "put failed, key=" << key
                             << ", error=" << toString(put.error());
            }
        }
        buffer_->deallocate(staging, kValueSize);
        return "OK ok=" + std::to_string(ok) +
               " failed=" + std::to_string(failed);
    }

    std::string Verify(const std::string& prefix, int count) {
        int found = 0;
        int missing = 0;
        int mismatched = 0;
        int errors = 0;
        void* staging = buffer_->allocate(kValueSize);
        for (int i = 0; i < count; ++i) {
            const std::string key = prefix + "-" + std::to_string(i);
            auto query = client_->Query(key);
            if (!query) {
                if (query.error() == ErrorCode::OBJECT_NOT_FOUND) {
                    ++missing;
                } else {
                    ++errors;
                    LOG(WARNING) << "query failed, key=" << key
                                 << ", error=" << toString(query.error());
                }
                continue;
            }
            std::memset(staging, 0, kValueSize);
            std::vector<Slice> slices{Slice{staging, kValueSize}};
            auto get = client_->Get(key, *query, slices);
            if (!get) {
                ++errors;
                LOG(WARNING) << "get failed, key=" << key
                             << ", error=" << toString(get.error());
                continue;
            }
            const std::string value = ValueOf(key);
            if (std::memcmp(staging, value.data(), value.size()) == 0) {
                ++found;
            } else {
                ++mismatched;
            }
        }
        buffer_->deallocate(staging, kValueSize);
        return "OK found=" + std::to_string(found) +
               " missing=" + std::to_string(missing) +
               " mismatched=" + std::to_string(mismatched) +
               " errors=" + std::to_string(errors);
    }

    std::shared_ptr<Client> client_;
    std::unique_ptr<SimpleAllocator> buffer_;
    void* segment_{nullptr};
};

}  // namespace

int main(int argc, char** argv) {
    google::InitGoogleLogging(argv[0]);
    FLAGS_logtostderr = 1;
    if (argc != 2) {
        std::cerr << "usage: " << argv[0] << " <master_entry>\n";
        return 2;
    }
    StoreClientDriver driver;
    if (!driver.Start(argv[1])) {
        return 1;
    }
    std::cout << "READY" << std::endl;
    std::string line;
    while (std::getline(std::cin, line)) {
        if (line == "quit") {
            break;
        }
        std::cout << driver.Handle(line) << std::endl;
    }
    return 0;
}
