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

// RDMA check of the memory engine across two hosts.
//
//   hold: opens a segment (the memory engine's memfd, or --anon=1 for 1.x's
//     anonymous private memory), fills every page's first 8 bytes with its
//     offset, prints a READY line with the endpoint and base, waits for
//     --hold_seconds, then checks what the peer wrote and closes.
//   peer: reads pages back over RDMA and checks them, writes a region, then
//     measures random READ and WRITE throughput in prod-sized objects.
//
// Both: --device=<RDMA device> --ip=<address on that device>.
#include <numaif.h>
#include <sys/mman.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "mooncake_v2/memory_engine/memory_engine.h"
#include "transfer_engine.h"

namespace me = mooncake::v2::memory_engine;
using mooncake::TransferEngine;
using mooncake::TransferRequest;
using mooncake::TransferStatus;
using mooncake::Transport;
using mooncake::v2::ErrorCode;
using Clock = std::chrono::steady_clock;

namespace {

constexpr uint64_t kGiB = 1ull << 30;
constexpr uint64_t kPage = 4096;
// Peer writes go here (offsets into the segment), with ~offset per page.
constexpr uint64_t kWriteRegion = 1ull << 30;
constexpr uint64_t kWriteRegionSize = 256ull << 20;

std::map<std::string, std::string> Args(int argc, char** argv) {
    std::map<std::string, std::string> args;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        auto eq = a.find('=');
        if (a.rfind("--", 0) != 0 || eq == std::string::npos) {
            std::fprintf(stderr, "bad argument %s\n", a.c_str());
            std::exit(2);
        }
        args[a.substr(2, eq - 2)] = a.substr(eq + 1);
    }
    return args;
}

double Seconds(Clock::time_point since) {
    return std::chrono::duration<double>(Clock::now() - since).count();
}

std::unique_ptr<TransferEngine> NewRdmaEngine(const std::string& device,
                                              const std::string& ip) {
    auto engine = std::make_unique<TransferEngine>(false);
    engine->getLocalTopology()->discover({device});
    if (engine->init("P2PHANDSHAKE", ip + ":12345", ip, 12345) != 0) {
        return nullptr;
    }
    if (engine->installTransport("rdma", nullptr) == nullptr) return nullptr;
    return engine;
}

class NoopRegistrar : public me::SegmentRegistrar {
   public:
    void Register(const me::SegmentInfo&,
                  std::function<void(ErrorCode)> done) override {
        done(ErrorCode::OK);
    }
    void Unregister(std::chrono::milliseconds,
                    std::function<void(ErrorCode)> done) override {
        done(ErrorCode::OK);
    }
};

// Pages per NUMA node of [base, base + size), from a sample of pages.
std::string NodeCounts(char* base, uint64_t size) {
    constexpr size_t kSamples = 4096;
    std::vector<void*> pages;
    for (size_t i = 0; i < kSamples; ++i) {
        pages.push_back(base + (size / kSamples) * i);
    }
    std::vector<int> status(pages.size(), -1);
    if (move_pages(0, pages.size(), pages.data(), nullptr, status.data(), 0) !=
        0) {
        return "move_pages failed";
    }
    std::map<int, size_t> counts;
    for (int s : status) ++counts[s];
    std::string out;
    for (auto [node, n] : counts) {
        out += "node" + std::to_string(node) + "=" + std::to_string(n) + " ";
    }
    return out + "(of " + std::to_string(kSamples) + " sampled pages)";
}

int Hold(const std::map<std::string, std::string>& args) {
    const uint64_t size = std::stoull(args.at("size_gb")) * kGiB;
    const bool anon = args.count("anon") && args.at("anon") == "1";
    const double hold_seconds = std::stod(args.at("hold_seconds"));
    auto te = NewRdmaEngine(args.at("device"), args.at("ip"));
    if (!te) return 1;

    const auto open_start = Clock::now();
    char* base = nullptr;
    uint64_t te_ms = 0, populate_ms = 0;
    me::MemoryEngine engine;
    NoopRegistrar registrar;
    void* anon_ptr = nullptr;
    if (anon) {
        // 1.x: anonymous private memory split across the nodes with mbind,
        // then registered with TE.
        auto nodes = me::ResolveNumaNodes({}).value();
        anon_ptr = mmap(nullptr, size, PROT_READ | PROT_WRITE,
                        MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
        if (anon_ptr == MAP_FAILED) return 1;
        base = static_cast<char*>(anon_ptr);
        const uint64_t part = size / std::max<size_t>(1, nodes.size());
        for (size_t i = 0; i < nodes.size(); ++i) {
            unsigned long mask = 1ul << nodes[i];
            mbind(base + i * part, part, MPOL_BIND, &mask, sizeof(mask) * 8, 0);
        }
        std::string location = mooncake::kWildcardLocation;
        if (nodes.size() > 1) {
            location = mooncake::buildSegmentsLocation(4096, nodes);
        }
        const auto t = Clock::now();
        if (te->registerLocalMemory(base, size, location, true, true) != 0) {
            return 1;
        }
        te_ms = static_cast<uint64_t>(Seconds(t) * 1000);
    } else {
        auto opened = engine.Open(me::Options{.size_bytes = size,
                                              .transfer_engine = te.get(),
                                              .protocol = "rdma"},
                                  &registrar);
        if (!opened) return 1;
        base = static_cast<char*>(engine.layout().base);
        te_ms =
            static_cast<uint64_t>(engine.GetStats().te_register_time.count());
        populate_ms =
            static_cast<uint64_t>(engine.GetStats().populate_time.count());
    }
    const double open_s = Seconds(open_start);
    std::printf(
        "hold %s: open %.1f s (populate %llu ms, TE registration %llu ms), "
        "%s\n",
        anon ? "anon" : "memfd", open_s,
        static_cast<unsigned long long>(populate_ms),
        static_cast<unsigned long long>(te_ms), NodeCounts(base, size).c_str());

    const auto fill = Clock::now();
    for (uint64_t off = 0; off < size; off += kPage) {
        std::memcpy(base + off, &off, sizeof(off));
    }
    std::printf("hold: filled in %.1f s\n", Seconds(fill));
    std::printf(
        "READY endpoint=%s base=%llu size=%llu\n",
        te->getLocalIpAndPort().c_str(),
        static_cast<unsigned long long>(reinterpret_cast<uintptr_t>(base)),
        static_cast<unsigned long long>(size));
    std::fflush(stdout);

    std::this_thread::sleep_for(std::chrono::duration<double>(hold_seconds));
    uint64_t bad = 0;
    for (uint64_t off = kWriteRegion; off < kWriteRegion + kWriteRegionSize;
         off += kPage) {
        uint64_t got;
        std::memcpy(&got, base + off, sizeof(got));
        bad += got != ~off;
    }
    std::printf("hold: peer-written region %s (%llu bad pages)\n",
                bad ? "WRONG" : "ok", static_cast<unsigned long long>(bad));
    const auto close_start = Clock::now();
    if (anon) {
        te->unregisterLocalMemory(base);
        munmap(anon_ptr, size);
    } else {
        engine.Close(std::chrono::milliseconds{0});
    }
    std::printf("hold: closed in %.1f s\n", Seconds(close_start));
    return bad ? 1 : 0;
}

// Keeps `inflight` batches of `batch` objects going at random offsets for
// `seconds`; returns GiB/s.
double Throughput(TransferEngine& te, mooncake::SegmentHandle segment,
                  uint64_t remote_base, uint64_t remote_size, char* local,
                  TransferRequest::OpCode op, size_t object, size_t batch,
                  size_t inflight, double seconds, uint64_t* failures) {
    std::mt19937_64 rng(42);
    const uint64_t slots = (remote_size - kWriteRegion - kWriteRegionSize) /
                           object;  // stay clear of the checked region
    struct Slot {
        mooncake::BatchID id = 0;
        bool busy = false;
    };
    std::vector<Slot> slot(inflight);
    uint64_t bytes = 0;
    const auto start = Clock::now();
    auto submit = [&](size_t s) {
        std::vector<TransferRequest> requests(batch);
        for (size_t i = 0; i < batch; ++i) {
            const uint64_t k = rng() % slots;
            requests[i].opcode = op;
            requests[i].source = local + (s * batch + i) * object;
            requests[i].target_id = segment;
            requests[i].target_offset =
                remote_base + kWriteRegion + kWriteRegionSize + k * object;
            requests[i].length = object;
        }
        slot[s].id = te.allocateBatchID(batch);
        if (!te.submitTransfer(slot[s].id, requests).ok()) {
            ++*failures;
            te.freeBatchID(slot[s].id);
            return;
        }
        slot[s].busy = true;
    };
    for (size_t s = 0; s < inflight; ++s) submit(s);
    while (true) {
        const bool stop = Seconds(start) >= seconds;
        bool any = false;
        for (size_t s = 0; s < inflight; ++s) {
            if (!slot[s].busy) continue;
            any = true;
            bool done = true;
            for (size_t i = 0; i < batch; ++i) {
                TransferStatus status;
                te.getTransferStatus(slot[s].id, i, status);
                if (status.s == Transport::TransferStatusEnum::FAILED) {
                    ++*failures;
                } else if (status.s !=
                           Transport::TransferStatusEnum::COMPLETED) {
                    done = false;
                    break;
                }
            }
            if (!done) continue;
            te.freeBatchID(slot[s].id);
            slot[s].busy = false;
            bytes += batch * object;
            if (!stop) submit(s);
        }
        if (stop && !any) break;
    }
    return bytes / Seconds(start) / kGiB;
}

int Peer(const std::map<std::string, std::string>& args) {
    auto te = NewRdmaEngine(args.at("device"), args.at("ip"));
    if (!te) return 1;
    const std::string endpoint = args.at("endpoint");
    const uint64_t remote_base = std::stoull(args.at("base"));
    const uint64_t remote_size = std::stoull(args.at("size"));
    const size_t object = 419840, batch = 16, inflight = 64;
    const uint64_t local_size = object * batch * inflight;
    void* local = nullptr;
    if (posix_memalign(&local, kPage, local_size) != 0) return 1;
    std::memset(local, 0, local_size);
    if (te->registerLocalMemory(local, local_size, mooncake::kWildcardLocation,
                                true, true) != 0) {
        return 1;
    }
    char* buf = static_cast<char*>(local);
    const mooncake::SegmentHandle segment = te->openSegment(endpoint);

    auto one = [&](TransferRequest::OpCode op, uint64_t offset, size_t length,
                   char* at) {
        TransferRequest request;
        request.opcode = op;
        request.source = at;
        request.target_id = segment;
        request.target_offset = remote_base + offset;
        request.length = length;
        const auto id = te->allocateBatchID(1);
        if (!te->submitTransfer(id, {request}).ok()) return false;
        TransferStatus status;
        while (true) {
            te->getTransferStatus(id, 0, status);
            if (status.s == Transport::TransferStatusEnum::COMPLETED ||
                status.s == Transport::TransferStatusEnum::FAILED) {
                break;
            }
        }
        te->freeBatchID(id);
        return status.s == Transport::TransferStatusEnum::COMPLETED;
    };

    // Correctness: pages spread over the whole segment, first and last ones
    // included (each NUMA region and their boundary).
    std::mt19937_64 rng(7);
    uint64_t checked = 0, wrong = 0, failed = 0, peer_written = 0;
    std::vector<uint64_t> offsets = {0, remote_size / 2 - kPage,
                                     remote_size / 2, remote_size - kPage};
    for (int i = 0; i < 2000; ++i) {
        offsets.push_back((rng() % (remote_size / kPage)) * kPage);
    }
    for (uint64_t off : offsets) {
        if (!one(TransferRequest::READ, off, kPage, buf)) {
            ++failed;
            continue;
        }
        uint64_t got;
        std::memcpy(&got, buf, sizeof(got));
        // A page of the region this tool writes holds ~offset once an
        // earlier run wrote it.
        const bool in_region =
            off >= kWriteRegion && off < kWriteRegion + kWriteRegionSize;
        if (in_region && got == ~off) {
            ++peer_written;
        } else {
            wrong += got != off;
        }
        ++checked;
    }
    std::printf(
        "peer: read %llu pages, %llu wrong, %llu failed (%llu in the region "
        "an earlier run wrote, holding its values)\n",
        static_cast<unsigned long long>(checked),
        static_cast<unsigned long long>(wrong),
        static_cast<unsigned long long>(failed),
        static_cast<unsigned long long>(peer_written));
    // The region the holder checks: ~offset per page.
    bool written = true;
    for (uint64_t off = 0; off < kWriteRegionSize; off += local_size) {
        const uint64_t n =
            std::min<uint64_t>(local_size, kWriteRegionSize - off);
        for (uint64_t p = 0; p < n; p += kPage) {
            const uint64_t v = ~(kWriteRegion + off + p);
            std::memcpy(buf + p, &v, sizeof(v));
        }
        written &= one(TransferRequest::WRITE, kWriteRegion + off, n, buf);
    }
    std::printf("peer: wrote the checked region: %s\n",
                written ? "ok" : "FAILED");

    const bool quick = args.count("quick") && args.at("quick") == "1";
    for (auto op : {TransferRequest::READ, TransferRequest::WRITE}) {
        if (quick) break;
        uint64_t failures = 0;
        const double gibps =
            Throughput(*te, segment, remote_base, remote_size, buf, op, object,
                       batch, inflight, 20, &failures);
        std::printf(
            "peer: %s %.2f GiB/s (%zu x %zu B objects, %zu in flight)"
            ", %llu failures\n",
            op == TransferRequest::READ ? "READ" : "WRITE", gibps, batch,
            object, inflight, static_cast<unsigned long long>(failures));
    }
    te->unregisterLocalMemory(local);
    return wrong || failed || !written ? 1 : 0;
}

}  // namespace

int main(int argc, char** argv) {
    auto args = Args(argc, argv);
    const std::string role = args["role"];
    if (role == "hold") return Hold(args);
    if (role == "peer") return Peer(args);
    std::fprintf(stderr, "--role=hold|peer\n");
    return 2;
}
