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

// Stand-in for the real client against mooncake_memory_engine_v2: listens
// on --socket for the engine, maps the segment it is sent and answers its
// registration, then stays until killed or the engine closes.
//   --fill=1    write each page's offset into its first 8 bytes (as the
//               rdma check's hold role does), for a peer to verify
//   --verify=1  check the region the rdma check's peer role writes
#include <signal.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <future>
#include <map>
#include <string>
#include <thread>

#include "mooncake_v2/memory_engine/segment_host.h"

namespace me = mooncake::v2::memory_engine;
using mooncake::v2::ErrorCode;

namespace {

constexpr uint64_t kPage = 4096;
constexpr uint64_t kWriteRegion = 1ull << 30;
constexpr uint64_t kWriteRegionSize = 256ull << 20;

class Host : public me::SegmentHost {
   public:
    Host(bool fill, bool verify) : fill_(fill), verify_(verify) {}
    void OnRegister(const me::HostedSegment& s,
                    std::function<void(ErrorCode)> done) override {
        if (fill_) {
            for (uint64_t off = 0; off < s.info.size; off += kPage) {
                std::memcpy(s.local_base + off, &off, sizeof(off));
            }
        }
        if (verify_) {
            uint64_t bad = 0;
            for (uint64_t off = kWriteRegion;
                 off < kWriteRegion + kWriteRegionSize; off += kPage) {
                uint64_t got;
                std::memcpy(&got, s.local_base + off, sizeof(got));
                bad += got != ~off;
            }
            std::printf("client: peer-written region %s (%llu bad pages)\n",
                        bad ? "WRONG" : "ok",
                        static_cast<unsigned long long>(bad));
        }
        std::printf(
            "SEGMENT id=%s endpoint=%s base=%llu size=%llu files "
            "mapped at %p\n",
            s.info.segment_id.ToString().c_str(), s.info.te_endpoint.c_str(),
            static_cast<unsigned long long>(s.info.base),
            static_cast<unsigned long long>(s.info.size),
            static_cast<void*>(s.local_base));
        std::fflush(stdout);
        done(ErrorCode::OK);
    }
    void OnUnregister(std::chrono::milliseconds grace,
                      std::function<void(ErrorCode)> done) override {
        std::printf("client: unregister, grace %lld ms\n",
                    static_cast<long long>(grace.count()));
        std::fflush(stdout);
        done(ErrorCode::OK);
        finished.set_value();
    }
    void OnLost() override {
        std::printf("client: engine lost\n");
        std::fflush(stdout);
        finished.set_value();
    }
    std::promise<void> finished;

   private:
    bool fill_, verify_;
};

}  // namespace

int main(int argc, char** argv) {
    std::map<std::string, std::string> args;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        auto eq = a.find('=');
        if (a.rfind("--", 0) == 0 && eq != std::string::npos) {
            args[a.substr(2, eq - 2)] = a.substr(eq + 1);
        }
    }
    Host host(args["fill"] == "1", args["verify"] == "1");
    me::MemoryEngineListener listener;
    if (!listener.Listen(args["socket"], &host)) {
        std::fprintf(stderr, "client: cannot listen on %s\n",
                     args["socket"].c_str());
        return 1;
    }
    host.finished.get_future().wait();
    listener.Close();
    std::printf("client: done\n");
    return 0;
}
