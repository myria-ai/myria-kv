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

// Simple HA fault injection client (process level, manual; not a ctest).
//
// Driven by run_fault_injection.py against two Simple HA masters. It acts as
// a store client on master metadata only (the segment is never registered
// with a transfer engine and no payload moves): it mounts one segment on the
// serving master, pings it every 500ms and remounts on NEED_REMOUNT, and
// writes and verifies keys on request. Only the serving master listens on
// its client RPC port, so the driver finds it by trying both nodes.
//
// Set MC_RPC_TIMEOUT_MS / MC_RPC_CONNECT_TIMEOUT_MS so a request to a frozen
// master fails quickly instead of after the 30s default.
//
// Usage: simple_ha_fault_driver <addr_0> <addr_1>
//            [<segment_name> <segment_base> <te_endpoint>]
// (a second driver needs its own segment name, base and endpoint).
// One command per stdin line, one reply line on stdout ("OK ..." or
// "FAIL ..."):
//   wait_serving <timeout_ms>        OK node=<i> after_ms=<t>
//   put <prefix> <count>             OK ok=<n> failed=<n>
//   writer_start <prefix> <interval_ms>
//   writer_stop                      OK ok=<n> failed=<n>
//   dump_acks <path>                 OK acks=<n>; lines "<key> <node>
//   <unix_ms>" verify <timeout_ms> <path>       OK node=<i> found=<n>
//   missing=<n>
//                                    mismatched=<n>; missing and mismatched
//                                    keys in <path> ("<key> <node> <unix_ms>")
//   probe_write <node> <key>         OK | FAIL <error>; that node only
//   bulk_put <prefix> <count> <batch>
//                                    OK ok=<n> failed=<n> ms=<t>; keys
//                                    "<prefix>-<i>" in batches, not listed by
//                                    dump_acks or checked by verify
//   verify_bulk <timeout_ms> <prefix>
//                                    OK node=<i> found=<n> missing=<n>
//                                    mismatched=<n> for the bulk keys written
//                                    with that prefix
//   bulk_writer_start <prefix> <batch> <interval_ms>
//                                    writes a batch every interval
//   bulk_writer_stop                 OK ok=<n> failed=<n>
//   mount_disk                       OK node=<i>; mounts this client's
//                                    local disk (offloading on) and reports
//                                    its capacity, as an SSD store does
//   register_disk <prefix> <count> <batch> [<pause_ms> [<first>]]
//                                    OK ok=<n> failed=<n> ms=<t>
//                                    batches=<n> batch_p50_ms=<t>
//                                    batch_p99_ms=<t> batch_max_ms=<t>;
//                                    registers keys "<prefix>-<i>" (i from
//                                    <first>) as held only on this client's
//                                    local disk, <batch> per
//                                    NotifyOffloadSuccess and <pause_ms>
//                                    between two, as a rescan does
//   evict_disk <prefix> <first> <count>
//                                    OK ok=<n> not_found=<n> failed=<n>
//                                    ms=<t>: one BatchEvictDiskReplica of
//                                    these keys, as an SSD watermark eviction
//                                    sends
//   lat_start <name> <op> <interval_ms> [<prefix> <count>]
//                                    times <op> in a loop, on a connection of
//                                    its own: ping; exist, get (a random key
//                                    "<prefix>-<i>", i < count); put (a new
//                                    key); remount (this client's segment:
//                                    takes the client and snapshot locks
//                                    exclusively); mount_disk; report_ssd;
//                                    notify (registers one new disk key
//                                    "<prefix>-<seq>": a keyed request)
//   lat_stop <name> [<path>]         OK n=<n> failed=<n> p50_us=<t>
//                                    p90_us=<t> p99_us=<t> p999_us=<t>
//                                    max_us=<t> max_at_ms=<unix ms>; samples
//                                    to <path>, "<unix_ms> <us> <ok>" lines
//   unmount_segment_id <id>          OK ms=<t>: unmounts segment <id>
//                                    ("<first>-<second>") of this client, as a
//                                    client reusing its id does for the
//                                    segments of its previous process
//   info                             OK client_id=<id> segment_id=<id>
//   count_keys <timeout_ms> <prefix> <count>
//                                    OK node=<i> memory=<n> disk_mine=<n>
//                                    disk_other=<n> missing=<n> errors=<n>
//                                    for keys "<prefix>-<i>" on the serving
//                                    node: with a memory replica, with a
//                                    LOCAL_DISK replica of this client or of
//                                    another, with no replica
//   offload_stats                    OK heartbeats=<n> tasks=<n> ok=<n>
//                                    failed=<n> last_tasks=<n>
//   offload_idle <timeout_ms>        OK after_ms=<t>: once a heartbeat that
//                                    began after the command took no task
//   quit
//
// bulk_put takes an optional <pause_ms> after <batch>: the pause between two
// batches.
//
// Environment, for scale runs: MC_DRIVER_SEGMENT_SIZE (bytes of the
// segment's address space, default 8 GiB), MC_DRIVER_BULK_VALUE_SIZE (bytes
// of a bulk_put object, default 1024), MC_DRIVER_DISK_VALUE_SIZE (bytes of a
// register_disk object, default 1024), MC_DRIVER_HEARTBEAT_MS (default 500),
// MC_DRIVER_CLIENT_ID ("<first>-<second>": run as that client, as a
// restarted client reusing its id does), MC_DRIVER_OFFLOAD_MS (default 0,
// off): every that many milliseconds the driver takes its offload tasks
// (OffloadObjectHeartbeat) and reports them written to its disk
// (NotifyOffloadSuccess, 20,000 keys per call), as an SSD store's heartbeat
// does; until then the master holds each memory replica it queued for
// offload, and cannot evict it.

#include <arpa/inet.h>
#include <glog/logging.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "master_client.h"
#include "types.h"

using namespace mooncake;
using namespace std::chrono_literals;

namespace {

constexpr size_t kValueSize = 4096;
// Bulk keys are smaller, so a million of them fit the segment.
constexpr size_t kBulkValueSize = 1024;

int64_t UnixMillis() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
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

uintptr_t BufferAddress(const Replica::Descriptor& replica) {
    return replica.get_memory_descriptor().buffer_descriptor.buffer_address_;
}

struct Ack {
    std::string key;
    int node;
    int64_t unix_ms;
    uintptr_t address;
};

uint64_t EnvU64(const char* name, uint64_t fallback) {
    const char* value = std::getenv(name);
    return value != nullptr && *value != '\0' ? std::stoull(value, nullptr, 0)
                                              : fallback;
}

std::string IdString(const UUID& id) {
    return std::to_string(id.first) + "-" + std::to_string(id.second);
}

// "<first>-<second>", as IdString prints it.
UUID ParseId(const std::string& text) {
    const auto dash = text.find('-');
    return {std::stoull(text.substr(0, dash)),
            std::stoull(text.substr(dash + 1))};
}

UUID ClientIdFromEnv() {
    const char* value = std::getenv("MC_DRIVER_CLIENT_ID");
    return value != nullptr && *value != '\0' ? ParseId(value)
                                              : generate_uuid();
}

// Spreads consecutive numbers over the key space.
uint64_t Mix(uint64_t x) {
    x ^= x >> 33;
    x *= 0xff51afd7ed558ccdULL;
    x ^= x >> 33;
    return x;
}

// "<name>p50<unit>=.. <name>p90<unit>=.. <name>p99<unit>=.. <name>p999<unit>=..
// <name>max<unit>=.." of `values` (sorted in place).
std::string Percentiles(std::vector<int64_t>& values, const std::string& name,
                        const std::string& unit) {
    std::sort(values.begin(), values.end());
    const auto at = [&](double q) -> int64_t {
        if (values.empty()) {
            return 0;
        }
        return values[std::min(values.size() - 1,
                               static_cast<size_t>(q * values.size()))];
    };
    std::string text;
    for (const auto& [label, q] :
         std::vector<std::pair<std::string, double>>{{"p50", 0.5},
                                                     {"p90", 0.9},
                                                     {"p99", 0.99},
                                                     {"p999", 0.999},
                                                     {"max", 1.0}}) {
        text += (text.empty() ? "" : " ") + name + label + unit + "=" +
                std::to_string(at(q));
    }
    return text;
}

// Times one master operation in a loop, on connections of its own (one per
// node), so it waits only for what its I/O thread and the master make it
// wait for.
class LatencyProbe {
   public:
    // Returns the error of a failed call, or "" when the master answered.
    using Op = std::function<std::string(MasterClient&, uint64_t seq)>;

    LatencyProbe(const UUID& client_id,
                 const std::array<std::string, 2>& addresses,
                 std::function<int()> serving_node, Op op,
                 std::chrono::milliseconds interval)
        : addresses_(addresses),
          serving_node_(std::move(serving_node)),
          op_(std::move(op)),
          interval_(interval) {
        for (auto& client : clients_) {
            client = std::make_unique<MasterClient>(client_id);
        }
        thread_ = std::thread([this] { Run(); });
    }

    ~LatencyProbe() { Stop(); }

    void Stop() {
        running_.store(false);
        if (thread_.joinable()) {
            thread_.join();
        }
    }

    // Stops the loop; writes the samples to `path` unless empty.
    std::string Report(const std::string& path) {
        Stop();
        std::vector<int64_t> us;
        us.reserve(samples_.size());
        int64_t max_us = -1;
        int64_t max_at = 0;
        uint64_t failed = 0;
        std::ofstream out;
        if (!path.empty()) {
            out.open(path);
        }
        for (const auto& sample : samples_) {
            us.push_back(sample.us);
            if (sample.us > max_us) {
                max_us = sample.us;
                max_at = sample.unix_ms;
            }
            failed += !sample.ok;
            if (out.is_open()) {
                out << sample.unix_ms << " " << sample.us << " " << sample.ok
                    << "\n";
            }
        }
        std::string reply = "OK n=" + std::to_string(samples_.size()) +
                            " failed=" + std::to_string(failed) + " " +
                            Percentiles(us, "", "_us") +
                            " max_at_ms=" + std::to_string(max_at);
        if (!errors_.empty()) {
            reply += " errors=";
            for (const auto& [error, count] : errors_) {
                reply += error + ":" + std::to_string(count) + ",";
            }
            reply.pop_back();
        }
        return reply;
    }

   private:
    struct Sample {
        int64_t unix_ms;
        int64_t us;
        bool ok;
    };

    bool Connect(int node) {
        if (connected_[node]) {
            return true;
        }
        if (!TcpPortOpen(addresses_[node]) ||
            clients_[node]->Connect(addresses_[node]) != ErrorCode::OK) {
            return false;
        }
        connected_[node] = true;
        return true;
    }

    void Run() {
        for (uint64_t seq = 0; running_.load(); ++seq) {
            const int node = serving_node_();
            if (node < 0 || !Connect(node)) {
                std::this_thread::sleep_for(interval_);
                continue;
            }
            const int64_t unix_ms = UnixMillis();
            const auto start = std::chrono::steady_clock::now();
            const std::string error = op_(*clients_[node], seq);
            const int64_t us =
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - start)
                    .count();
            samples_.push_back({unix_ms, us, error.empty()});
            if (!error.empty()) {
                ++errors_[error];
            }
            std::this_thread::sleep_for(interval_);
        }
    }

    const std::array<std::string, 2> addresses_;
    const std::function<int()> serving_node_;
    const Op op_;
    const std::chrono::milliseconds interval_;
    std::array<std::unique_ptr<MasterClient>, 2> clients_;
    std::array<bool, 2> connected_{false, false};
    std::atomic<bool> running_{true};
    // Written by the loop only; read after Stop().
    std::vector<Sample> samples_;
    std::map<std::string, uint64_t> errors_;
    std::thread thread_;
};

class Driver {
   public:
    Driver(std::string addr_0, std::string addr_1, std::string segment_name,
           uint64_t segment_base, std::string te_endpoint)
        : addresses_{std::move(addr_0), std::move(addr_1)},
          client_id_(ClientIdFromEnv()),
          bulk_value_size_(EnvU64("MC_DRIVER_BULK_VALUE_SIZE", kBulkValueSize)),
          disk_value_size_(EnvU64("MC_DRIVER_DISK_VALUE_SIZE", kBulkValueSize)),
          heartbeat_interval_(EnvU64("MC_DRIVER_HEARTBEAT_MS", 500)),
          offload_interval_ms_(EnvU64("MC_DRIVER_OFFLOAD_MS", 0)) {
        for (auto& client : clients_) {
            client = std::make_unique<MasterClient>(client_id_);
        }
        segment_.id = generate_uuid();
        segment_.name = std::move(segment_name);
        segment_.base = segment_base;
        // Address space only: the driver never registers the memory.
        segment_.size = EnvU64("MC_DRIVER_SEGMENT_SIZE", 8ULL << 30);
        segment_.te_endpoint = std::move(te_endpoint);
        segment_.protocol = "tcp";
        config_.replica_num = 1;
        config_.preferred_segments = {segment_.name};
        heartbeat_ = std::thread([this] { HeartbeatLoop(); });
        if (offload_interval_ms_ > 0) {
            offload_ = std::thread([this] { OffloadLoop(); });
        }
    }

    ~Driver() {
        StopWriter();
        StopBulkWriter();
        probes_.clear();
        stopping_.store(true);
        if (heartbeat_.joinable()) {
            heartbeat_.join();
        }
        if (offload_.joinable()) {
            offload_.join();
        }
    }

    std::string Handle(const std::string& line) {
        std::istringstream in(line);
        std::string command;
        in >> command;
        if (command == "wait_serving") {
            int64_t timeout_ms = 0;
            in >> timeout_ms;
            const auto start = std::chrono::steady_clock::now();
            const int node = WaitServing(std::chrono::milliseconds(timeout_ms));
            if (node < 0) {
                return "FAIL timeout";
            }
            return "OK node=" + std::to_string(node) +
                   " after_ms=" + std::to_string(ElapsedMs(start));
        }
        if (command == "put") {
            std::string prefix;
            int count = 0;
            in >> prefix >> count;
            int ok = 0;
            int failed = 0;
            for (int i = 0; i < count; ++i) {
                if (Put(prefix + "-" + std::to_string(i))) {
                    ++ok;
                } else {
                    ++failed;
                }
            }
            return "OK ok=" + std::to_string(ok) +
                   " failed=" + std::to_string(failed);
        }
        if (command == "writer_start") {
            std::string prefix;
            int64_t interval_ms = 0;
            in >> prefix >> interval_ms;
            StartWriter(prefix, std::chrono::milliseconds(interval_ms));
            return "OK";
        }
        if (command == "writer_stop") {
            StopWriter();
            return "OK ok=" + std::to_string(writer_ok_.load()) +
                   " failed=" + std::to_string(writer_failed_.load());
        }
        if (command == "dump_acks") {
            std::string path;
            in >> path;
            std::ofstream out(path);
            std::lock_guard<std::mutex> lock(acks_mutex_);
            for (const auto& ack : acks_) {
                out << ack.key << " " << ack.node << " " << ack.unix_ms << "\n";
            }
            return "OK acks=" + std::to_string(acks_.size());
        }
        if (command == "verify") {
            int64_t timeout_ms = 0;
            std::string path;
            in >> timeout_ms >> path;
            return Verify(std::chrono::milliseconds(timeout_ms), path);
        }
        if (command == "probe_write") {
            int node = 0;
            std::string key;
            in >> node >> key;
            return ProbeWrite(node, key);
        }
        if (command == "bulk_put") {
            std::string prefix;
            uint64_t count = 0;
            size_t batch = 0;
            int64_t pause_ms = 0;
            in >> prefix >> count >> batch;
            if (!(in >> pause_ms)) {
                pause_ms = 0;
            }
            return BulkPut(prefix, count, batch,
                           std::chrono::milliseconds(pause_ms));
        }
        if (command == "verify_bulk") {
            int64_t timeout_ms = 0;
            std::string prefix;
            in >> timeout_ms >> prefix;
            return VerifyBulk(std::chrono::milliseconds(timeout_ms), prefix);
        }
        if (command == "bulk_writer_start") {
            std::string prefix;
            size_t batch = 0;
            int64_t interval_ms = 0;
            in >> prefix >> batch >> interval_ms;
            StartBulkWriter(prefix, batch,
                            std::chrono::milliseconds(interval_ms));
            return "OK";
        }
        if (command == "bulk_writer_stop") {
            StopBulkWriter();
            return "OK ok=" + std::to_string(bulk_writer_ok_.load()) +
                   " failed=" + std::to_string(bulk_writer_failed_.load());
        }
        if (command == "mount_disk") {
            return MountDisk();
        }
        if (command == "register_disk") {
            std::string prefix;
            uint64_t count = 0;
            size_t batch = 0;
            int64_t pause_ms = 0;
            uint64_t first = 0;
            in >> prefix >> count >> batch;
            if (!(in >> pause_ms)) {
                pause_ms = 0;
            } else if (!(in >> first)) {
                first = 0;
            }
            return RegisterDisk(prefix, first, count,
                                std::max<size_t>(batch, 1), pause_ms);
        }
        if (command == "evict_disk") {
            std::string prefix;
            uint64_t first = 0;
            uint64_t count = 0;
            in >> prefix >> first >> count;
            return EvictDisk(prefix, first, count);
        }
        if (command == "lat_start") {
            std::string name;
            std::string op;
            int64_t interval_ms = 0;
            std::string prefix = "probe";
            uint64_t count = 1;
            in >> name >> op >> interval_ms;
            if (in >> prefix) {
                in >> count;
            }
            return StartProbe(name, op, std::chrono::milliseconds(interval_ms),
                              prefix, std::max<uint64_t>(count, 1));
        }
        if (command == "lat_stop") {
            std::string name;
            std::string path;
            in >> name >> path;
            auto it = probes_.find(name);
            if (it == probes_.end()) {
                return "FAIL no probe " + name;
            }
            std::string reply = it->second->Report(path);
            probes_.erase(it);
            return reply;
        }
        if (command == "unmount_segment_id") {
            std::string id;
            in >> id;
            return UnmountSegmentId(ParseId(id));
        }
        if (command == "offload_stats") {
            return "OK heartbeats=" +
                   std::to_string(offload_heartbeats_.load()) +
                   " tasks=" + std::to_string(offload_tasks_.load()) +
                   " ok=" + std::to_string(offload_ok_.load()) +
                   " failed=" + std::to_string(offload_failed_.load()) +
                   " last_tasks=" + std::to_string(offload_last_tasks_.load());
        }
        if (command == "offload_idle") {
            int64_t timeout_ms = 0;
            in >> timeout_ms;
            const auto start = std::chrono::steady_clock::now();
            const auto deadline = start + std::chrono::milliseconds(timeout_ms);
            // A heartbeat that began after now: the one in progress may have
            // taken its tasks before the last put.
            const uint64_t after = offload_heartbeats_.load() + 1;
            while (!(offload_heartbeats_.load() > after &&
                     offload_last_tasks_.load() == 0)) {
                if (offload_interval_ms_ == 0 ||
                    std::chrono::steady_clock::now() >= deadline) {
                    return "FAIL timeout";
                }
                std::this_thread::sleep_for(50ms);
            }
            return "OK after_ms=" + std::to_string(ElapsedMs(start));
        }
        if (command == "info") {
            return "OK client_id=" + IdString(client_id_) +
                   " segment_id=" + IdString(segment_.id) +
                   " segment=" + segment_.name;
        }
        if (command == "count_keys") {
            int64_t timeout_ms = 0;
            std::string prefix;
            uint64_t count = 0;
            in >> timeout_ms >> prefix >> count;
            return CountKeys(std::chrono::milliseconds(timeout_ms), prefix,
                             count);
        }
        return "FAIL unknown command";
    }

   private:
    std::string MountDisk() {
        const int node = WaitServing(10s);
        if (node < 0) {
            return "FAIL no serving node";
        }
        auto mount = clients_[node]->MountLocalDiskSegment(client_id_, true);
        if (!mount) {
            return "FAIL " + toString(mount.error());
        }
        auto capacity =
            clients_[node]->ReportSsdCapacity(client_id_, int64_t{1} << 40);
        if (!capacity) {
            return "FAIL " + toString(capacity.error());
        }
        return "OK node=" + std::to_string(node);
    }

    std::string RegisterDisk(const std::string& prefix, uint64_t first,
                             uint64_t count, size_t batch, int64_t pause_ms) {
        const auto start = std::chrono::steady_clock::now();
        uint64_t ok = 0;
        uint64_t failed = 0;
        std::string first_error;
        std::vector<int64_t> batch_ms;
        for (uint64_t begin = first; begin < first + count; begin += batch) {
            const uint64_t end =
                std::min<uint64_t>(first + count, begin + batch);
            std::vector<OffloadTaskItem> tasks;
            std::vector<StorageObjectMetadata> metadatas;
            tasks.reserve(end - begin);
            metadatas.reserve(end - begin);
            for (uint64_t i = begin; i < end; ++i) {
                tasks.push_back(OffloadTaskItem{
                    .tenant_id = TenantId::Default().value(),
                    .key = prefix + "-" + std::to_string(i),
                    .size = static_cast<int64_t>(disk_value_size_)});
                StorageObjectMetadata metadata;
                metadata.data_size = disk_value_size_;
                metadata.transport_endpoint = segment_.te_endpoint;
                metadatas.push_back(std::move(metadata));
            }
            bool registered = false;
            const int node = WaitServing(10s);
            if (node >= 0) {
                const auto call_start = std::chrono::steady_clock::now();
                auto result = clients_[node]->NotifyOffloadSuccess(
                    client_id_, tasks, metadatas);
                batch_ms.push_back(ElapsedMs(call_start));
                registered = result.has_value();
                if (!registered && first_error.empty()) {
                    first_error = toString(result.error());
                }
            } else if (first_error.empty()) {
                first_error = "NO_SERVING_NODE";
            }
            (registered ? ok : failed) += end - begin;
            if (pause_ms > 0) {
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(pause_ms));
            }
        }
        const size_t batches = batch_ms.size();
        std::string reply = "OK ok=" + std::to_string(ok) +
                            " failed=" + std::to_string(failed) +
                            " ms=" + std::to_string(ElapsedMs(start)) +
                            " batches=" + std::to_string(batches) + " " +
                            Percentiles(batch_ms, "batch_", "_ms");
        if (!first_error.empty()) {
            reply += " first_error=" + first_error;
        }
        return reply;
    }

    std::string EvictDisk(const std::string& prefix, uint64_t first,
                          uint64_t count) {
        const int node = WaitServing(10s);
        if (node < 0) {
            return "FAIL no serving node";
        }
        std::vector<std::string> keys;
        keys.reserve(count);
        for (uint64_t i = first; i < first + count; ++i) {
            keys.push_back(prefix + "-" + std::to_string(i));
        }
        const auto start = std::chrono::steady_clock::now();
        const auto results = clients_[node]->BatchEvictDiskReplica(
            keys, ReplicaType::LOCAL_DISK);
        const int64_t ms = ElapsedMs(start);
        uint64_t ok = 0;
        uint64_t not_found = 0;
        uint64_t failed = 0;
        std::map<std::string, uint64_t> errors;
        for (const auto& result : results) {
            if (result.has_value()) {
                ++ok;
            } else if (result.error() == ErrorCode::OBJECT_NOT_FOUND) {
                ++not_found;
            } else {
                ++failed;
                ++errors[toString(result.error())];
            }
        }
        std::string reply = "OK ok=" + std::to_string(ok) +
                            " not_found=" + std::to_string(not_found) +
                            " failed=" + std::to_string(failed) +
                            " answers=" + std::to_string(results.size()) +
                            " ms=" + std::to_string(ms);
        if (!errors.empty()) {
            reply += " errors=";
            for (const auto& [error, n] : errors) {
                reply += error + ":" + std::to_string(n) + ",";
            }
            reply.pop_back();
        }
        return reply;
    }

    std::string UnmountSegmentId(const UUID& segment_id) {
        const int node = WaitServing(10s);
        if (node < 0) {
            return "FAIL no serving node";
        }
        const auto start = std::chrono::steady_clock::now();
        auto result = clients_[node]->UnmountSegment(segment_id);
        const int64_t ms = ElapsedMs(start);
        return (result ? std::string("OK")
                       : "FAIL " + toString(result.error())) +
               " ms=" + std::to_string(ms);
    }

    LatencyProbe::Op MakeOp(const std::string& op, const std::string& prefix,
                            uint64_t count) {
        const auto error_of = [](const auto& result) {
            return result.has_value() ? std::string()
                                      : toString(result.error());
        };
        // A key that does not exist is an answer, not a failure.
        const auto answer_of = [](const auto& result) {
            return result.has_value() ||
                           result.error() == ErrorCode::OBJECT_NOT_FOUND
                       ? std::string()
                       : toString(result.error());
        };
        if (op == "ping") {
            return [error_of](MasterClient& client, uint64_t) {
                return error_of(client.Ping());
            };
        }
        if (op == "exist") {
            return
                [answer_of, prefix, count](MasterClient& client, uint64_t seq) {
                    return answer_of(client.ExistKey(
                        prefix + "-" + std::to_string(Mix(seq) % count)));
                };
        }
        if (op == "get") {
            return
                [answer_of, prefix, count](MasterClient& client, uint64_t seq) {
                    return answer_of(client.GetReplicaList(
                        prefix + "-" + std::to_string(Mix(seq) % count)));
                };
        }
        if (op == "put") {
            return [this, prefix](MasterClient& client, uint64_t seq) {
                const std::string key = prefix + "-" + std::to_string(seq);
                auto start = client.PutStart(key, {kValueSize}, config_);
                if (!start) {
                    return toString(start.error());
                }
                auto end = client.PutEnd(ObjectMeta{key, std::nullopt},
                                         ReplicaType::MEMORY);
                return end ? std::string() : toString(end.error());
            };
        }
        if (op == "remount") {
            return [this, error_of](MasterClient& client, uint64_t) {
                return error_of(client.ReMountSegment({segment_}));
            };
        }
        if (op == "mount_disk") {
            return [this, error_of](MasterClient& client, uint64_t) {
                return error_of(client.MountLocalDiskSegment(client_id_, true));
            };
        }
        if (op == "report_ssd") {
            return [this, error_of](MasterClient& client, uint64_t) {
                return error_of(
                    client.ReportSsdCapacity(client_id_, int64_t{1} << 40));
            };
        }
        if (op == "notify") {
            return [this, error_of, prefix](MasterClient& client,
                                            uint64_t seq) {
                std::vector<OffloadTaskItem> tasks{OffloadTaskItem{
                    .tenant_id = TenantId::Default().value(),
                    .key = prefix + "-" + std::to_string(seq),
                    .size = static_cast<int64_t>(disk_value_size_)}};
                StorageObjectMetadata metadata;
                metadata.data_size = disk_value_size_;
                metadata.transport_endpoint = segment_.te_endpoint;
                const std::vector<StorageObjectMetadata> metadatas{metadata};
                return error_of(
                    client.NotifyOffloadSuccess(client_id_, tasks, metadatas));
            };
        }
        return nullptr;
    }

    std::string StartProbe(const std::string& name, const std::string& op,
                           std::chrono::milliseconds interval,
                           const std::string& prefix, uint64_t count) {
        if (probes_.count(name) != 0) {
            return "FAIL probe " + name + " exists";
        }
        auto fn = MakeOp(op, prefix, count);
        if (!fn) {
            return "FAIL unknown op " + op;
        }
        if (WaitServing(10s) < 0) {
            return "FAIL no serving node";
        }
        probes_[name] = std::make_unique<LatencyProbe>(
            client_id_, addresses_, [this] { return serving_.load(); },
            std::move(fn), interval);
        return "OK";
    }

    std::string CountKeys(std::chrono::milliseconds timeout,
                          const std::string& prefix, uint64_t count) {
        const int node = WaitServing(timeout);
        if (node < 0) {
            return "FAIL no serving node";
        }
        uint64_t memory = 0;
        uint64_t disk_mine = 0;
        uint64_t disk_other = 0;
        uint64_t missing = 0;
        uint64_t errors = 0;
        for (uint64_t i = 0; i < count; ++i) {
            auto list = clients_[node]->GetReplicaList(prefix + "-" +
                                                       std::to_string(i));
            if (!list) {
                if (list.error() == ErrorCode::OBJECT_NOT_FOUND) {
                    ++missing;
                } else {
                    ++errors;
                }
                continue;
            }
            bool has_memory = false;
            bool has_mine = false;
            bool has_other = false;
            for (const auto& replica : list->replicas) {
                if (replica.is_memory_replica()) {
                    has_memory = true;
                } else if (replica.is_local_disk_replica()) {
                    if (replica.get_local_disk_descriptor().client_id ==
                        client_id_) {
                        has_mine = true;
                    } else {
                        has_other = true;
                    }
                }
            }
            memory += has_memory;
            disk_mine += has_mine;
            disk_other += has_other;
            missing += !has_memory && !has_mine && !has_other;
        }
        return "OK node=" + std::to_string(node) +
               " memory=" + std::to_string(memory) +
               " disk_mine=" + std::to_string(disk_mine) +
               " disk_other=" + std::to_string(disk_other) +
               " missing=" + std::to_string(missing) +
               " errors=" + std::to_string(errors);
    }

    static int64_t ElapsedMs(std::chrono::steady_clock::time_point start) {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
                   std::chrono::steady_clock::now() - start)
            .count();
    }

    // Connects lazily: the pool cannot connect while the port is closed.
    bool EnsureConnected(int node) {
        std::lock_guard<std::mutex> lock(connect_mutex_);
        if (connected_[node]) {
            return true;
        }
        if (!TcpPortOpen(addresses_[node]) ||
            clients_[node]->Connect(addresses_[node]) != ErrorCode::OK) {
            return false;
        }
        connected_[node] = true;
        return true;
    }

    // One pass over both nodes, the last serving one first. Returns the node
    // that answered Ping (OK or NEED_REMOUNT), or -1.
    int FindServingOnce() {
        const int first = serving_.load() < 0 ? 0 : serving_.load();
        for (const int node : {first, 1 - first}) {
            if (!TcpPortOpen(addresses_[node]) || !EnsureConnected(node)) {
                continue;
            }
            auto ping = clients_[node]->Ping();
            if (!ping) {
                continue;
            }
            serving_.store(node);
            if (!mounted_.load()) {
                if (clients_[node]->MountSegment(segment_)) {
                    mounted_.store(true);
                }
            } else if (ping->client_status == ClientStatus::NEED_REMOUNT) {
                Remount(node);
            }
            return node;
        }
        serving_.store(-1);
        return -1;
    }

    int WaitServing(std::chrono::milliseconds timeout) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (true) {
            const int node = FindServingOnce();
            if (node >= 0 && mounted_.load()) {
                return node;
            }
            if (std::chrono::steady_clock::now() >= deadline) {
                return -1;
            }
            std::this_thread::sleep_for(20ms);
        }
    }

    void Remount(int node) {
        auto remount = clients_[node]->ReMountSegment({segment_});
        LOG(INFO) << "fault driver: remount on node " << node << ": "
                  << (remount ? "OK" : toString(remount.error()));
    }

    void HeartbeatLoop() {
        while (!stopping_.load()) {
            const int node = serving_.load();
            if (node >= 0) {
                auto ping = clients_[node]->Ping();
                if (!ping) {
                    serving_.store(-1);
                } else if (ping->client_status == ClientStatus::NEED_REMOUNT) {
                    Remount(node);
                }
            } else if (mounted_.load()) {
                FindServingOnce();
            }
            std::this_thread::sleep_for(
                std::chrono::milliseconds(heartbeat_interval_));
        }
    }

    void OffloadLoop() {
        auto next = std::chrono::steady_clock::now();
        while (!stopping_.load()) {
            next += std::chrono::milliseconds(offload_interval_ms_);
            while (!stopping_.load() &&
                   std::chrono::steady_clock::now() < next) {
                std::this_thread::sleep_for(20ms);
            }
            const int node = serving_.load();
            if (node < 0 || stopping_.load()) {
                continue;
            }
            auto tasks =
                clients_[node]->OffloadObjectHeartbeat(client_id_, true);
            if (!tasks) {
                offload_last_tasks_.store(0);
                offload_heartbeats_.fetch_add(1);
                continue;
            }
            constexpr size_t kNotifyBatch = 20'000;
            for (size_t begin = 0; begin < tasks->size();
                 begin += kNotifyBatch) {
                const size_t end =
                    std::min(tasks->size(), begin + kNotifyBatch);
                std::vector<OffloadTaskItem> chunk(tasks->begin() + begin,
                                                   tasks->begin() + end);
                std::vector<StorageObjectMetadata> metadatas(chunk.size());
                for (size_t i = 0; i < chunk.size(); ++i) {
                    metadatas[i].data_size = chunk[i].size;
                    metadatas[i].transport_endpoint = segment_.te_endpoint;
                }
                auto result = clients_[node]->NotifyOffloadSuccess(
                    client_id_, chunk, metadatas);
                (result ? offload_ok_ : offload_failed_)
                    .fetch_add(chunk.size());
            }
            offload_tasks_.fetch_add(tasks->size());
            offload_last_tasks_.store(tasks->size());
            offload_heartbeats_.fetch_add(1);
        }
    }

    bool PutOn(int node, const std::string& key, std::string* error) {
        auto start = clients_[node]->PutStart(key, {kValueSize}, config_);
        if (!start || start->empty() || !(*start)[0].is_memory_replica()) {
            if (error) {
                *error = start ? "no memory replica" : toString(start.error());
            }
            return false;
        }
        auto end = clients_[node]->PutEnd(ObjectMeta{key, std::nullopt},
                                          ReplicaType::MEMORY);
        if (!end) {
            if (error) {
                *error = toString(end.error());
            }
            return false;
        }
        std::lock_guard<std::mutex> lock(acks_mutex_);
        acks_.push_back({key, node, UnixMillis(), BufferAddress((*start)[0])});
        return true;
    }

    bool Put(const std::string& key) {
        int node = serving_.load();
        if (node < 0) {
            node = FindServingOnce();
        }
        if (node < 0 || !mounted_.load()) {
            return false;
        }
        if (PutOn(node, key, nullptr)) {
            return true;
        }
        // The node may have stopped serving; look again next time.
        serving_.store(-1);
        return false;
    }

    void StartWriter(const std::string& prefix,
                     std::chrono::milliseconds interval) {
        StopWriter();
        writer_ok_.store(0);
        writer_failed_.store(0);
        writer_running_.store(true);
        writer_ = std::thread([this, prefix, interval] {
            for (uint64_t seq = 0; writer_running_.load(); ++seq) {
                if (Put(prefix + "-" + std::to_string(seq))) {
                    writer_ok_.fetch_add(1);
                } else {
                    writer_failed_.fetch_add(1);
                }
                std::this_thread::sleep_for(interval);
            }
        });
    }

    void StopWriter() {
        writer_running_.store(false);
        if (writer_.joinable()) {
            writer_.join();
        }
    }

    std::string Verify(std::chrono::milliseconds timeout,
                       const std::string& path) {
        const int node = WaitServing(timeout);
        if (node < 0) {
            return "FAIL no serving node";
        }
        std::ofstream out(path);
        std::vector<Ack> acks;
        {
            std::lock_guard<std::mutex> lock(acks_mutex_);
            acks = acks_;
        }
        int found = 0;
        int missing = 0;
        int mismatched = 0;
        for (const auto& ack : acks) {
            auto replicas = clients_[node]->GetReplicaList(ack.key);
            if (!replicas || replicas->replicas.empty()) {
                ++missing;
                out << ack.key << " " << ack.node << " " << ack.unix_ms
                    << " missing\n";
                continue;
            }
            const auto& replica = replicas->replicas[0];
            if (!replica.is_memory_replica() ||
                BufferAddress(replica) != ack.address) {
                ++mismatched;
                out << ack.key << " " << ack.node << " " << ack.unix_ms
                    << " mismatched\n";
                continue;
            }
            ++found;
        }
        return "OK node=" + std::to_string(node) +
               " found=" + std::to_string(found) +
               " missing=" + std::to_string(missing) +
               " mismatched=" + std::to_string(mismatched);
    }

    // Writes keys "<prefix>-<first>" .. "<prefix>-<first + count - 1>" on
    // the serving node in batches and records their buffer addresses (0 =
    // not written). Returns the number of keys written.
    uint64_t PutBatches(const std::string& prefix, uint64_t first,
                        uint64_t count, size_t batch, uint64_t* failed) {
        const int node = serving_.load();
        if (node < 0 || !mounted_.load() || batch == 0) {
            *failed += count;
            return 0;
        }
        ReplicateConfig config = config_;
        std::vector<std::string> keys;
        std::vector<std::vector<uint64_t>> slices;
        std::vector<ObjectMeta> metas;
        std::vector<std::pair<uint64_t, uintptr_t>> started;
        uint64_t ok = 0;
        for (uint64_t begin = first; begin < first + count; begin += batch) {
            const uint64_t n = std::min<uint64_t>(batch, first + count - begin);
            keys.clear();
            for (uint64_t i = 0; i < n; ++i) {
                keys.push_back(prefix + "-" + std::to_string(begin + i));
            }
            slices.assign(n, {bulk_value_size_});
            auto starts = clients_[node]->BatchPutStart(keys, slices, config);
            metas.clear();
            started.clear();
            for (uint64_t i = 0; i < n; ++i) {
                if (i < starts.size() && starts[i] && !starts[i]->empty() &&
                    (*starts[i])[0].is_memory_replica()) {
                    metas.push_back(ObjectMeta{keys[i], std::nullopt});
                    started.emplace_back(begin + i,
                                         BufferAddress((*starts[i])[0]));
                } else {
                    ++*failed;
                }
            }
            if (metas.empty()) {
                continue;
            }
            auto ends = clients_[node]->BatchPutEnd(metas, ReplicaType::MEMORY);
            std::lock_guard<std::mutex> lock(bulk_mutex_);
            auto& addresses = bulk_[prefix];
            if (addresses.size() < first + count) {
                addresses.resize(first + count, 0);
            }
            for (size_t j = 0; j < started.size(); ++j) {
                if (j < ends.size() && ends[j]) {
                    addresses[started[j].first] = started[j].second;
                    ++ok;
                } else {
                    ++*failed;
                }
            }
        }
        return ok;
    }

    std::string BulkPut(const std::string& prefix, uint64_t count, size_t batch,
                        std::chrono::milliseconds pause) {
        if (WaitServing(10s) < 0) {
            return "FAIL no serving node";
        }
        const auto start = std::chrono::steady_clock::now();
        uint64_t failed = 0;
        uint64_t ok = 0;
        if (pause.count() == 0) {
            ok = PutBatches(prefix, 0, count, batch, &failed);
        } else {
            for (uint64_t first = 0; first < count; first += batch) {
                ok += PutBatches(prefix, first,
                                 std::min<uint64_t>(batch, count - first),
                                 batch, &failed);
                std::this_thread::sleep_for(pause);
            }
        }
        return "OK ok=" + std::to_string(ok) +
               " failed=" + std::to_string(failed) +
               " ms=" + std::to_string(ElapsedMs(start));
    }

    std::string VerifyBulk(std::chrono::milliseconds timeout,
                           const std::string& prefix) {
        const int node = WaitServing(timeout);
        if (node < 0) {
            return "FAIL no serving node";
        }
        std::vector<uintptr_t> addresses;
        {
            std::lock_guard<std::mutex> lock(bulk_mutex_);
            addresses = bulk_[prefix];
        }
        constexpr size_t kBatch = 1000;
        uint64_t found = 0;
        uint64_t missing = 0;
        uint64_t mismatched = 0;
        std::map<std::string, uint64_t> errors;
        std::vector<std::string> keys;
        std::vector<uintptr_t> expected;
        for (size_t begin = 0; begin < addresses.size(); begin += kBatch) {
            keys.clear();
            expected.clear();
            for (size_t i = begin;
                 i < std::min(addresses.size(), begin + kBatch); ++i) {
                if (addresses[i] != 0) {
                    keys.push_back(prefix + "-" + std::to_string(i));
                    expected.push_back(addresses[i]);
                }
            }
            if (keys.empty()) {
                continue;
            }
            auto replicas = clients_[node]->BatchGetReplicaList(keys);
            for (size_t i = 0; i < keys.size(); ++i) {
                if (i >= replicas.size() || !replicas[i] ||
                    replicas[i]->replicas.empty()) {
                    ++missing;
                    ++errors[i >= replicas.size() ? "no_answer"
                             : !replicas[i] ? toString(replicas[i].error())
                                            : "no_replica"];
                    continue;
                }
                const auto& replica = replicas[i]->replicas[0];
                if (!replica.is_memory_replica() ||
                    BufferAddress(replica) != expected[i]) {
                    ++mismatched;
                    continue;
                }
                ++found;
            }
        }
        std::string reply = "OK node=" + std::to_string(node) +
                            " found=" + std::to_string(found) +
                            " missing=" + std::to_string(missing) +
                            " mismatched=" + std::to_string(mismatched);
        // Why keys were missing, e.g. "errors=OBJECT_NOT_FOUND:3".
        if (!errors.empty()) {
            reply += " errors=";
            for (const auto& [error, count] : errors) {
                reply += error + ":" + std::to_string(count) + ",";
            }
            reply.pop_back();
        }
        return reply;
    }

    void StartBulkWriter(const std::string& prefix, size_t batch,
                         std::chrono::milliseconds interval) {
        StopBulkWriter();
        bulk_writer_ok_.store(0);
        bulk_writer_failed_.store(0);
        bulk_writer_running_.store(true);
        bulk_writer_ = std::thread([this, prefix, batch, interval] {
            for (uint64_t first = 0; bulk_writer_running_.load();
                 first += batch) {
                uint64_t failed = 0;
                bulk_writer_ok_.fetch_add(
                    PutBatches(prefix, first, batch, batch, &failed));
                bulk_writer_failed_.fetch_add(failed);
                if (failed != 0) {
                    serving_.store(-1);
                }
                std::this_thread::sleep_for(
                    failed != 0 ? std::max(interval, 20ms) : interval);
            }
        });
    }

    void StopBulkWriter() {
        bulk_writer_running_.store(false);
        if (bulk_writer_.joinable()) {
            bulk_writer_.join();
        }
    }

    std::string ProbeWrite(int node, const std::string& key) {
        if (node < 0 || node > 1) {
            return "FAIL bad node";
        }
        if (!TcpPortOpen(addresses_[node])) {
            return "FAIL port closed";
        }
        if (!EnsureConnected(node)) {
            return "FAIL connect";
        }
        std::string error;
        if (PutOn(node, key, &error)) {
            return "OK";
        }
        return "FAIL " + error;
    }

    const std::array<std::string, 2> addresses_;
    const UUID client_id_;
    const uint64_t bulk_value_size_;
    const uint64_t disk_value_size_;
    const uint64_t heartbeat_interval_;
    const uint64_t offload_interval_ms_;
    std::map<std::string, std::unique_ptr<LatencyProbe>> probes_;
    std::array<std::unique_ptr<MasterClient>, 2> clients_;
    std::mutex connect_mutex_;
    std::array<bool, 2> connected_{false, false};
    Segment segment_;
    ReplicateConfig config_;

    std::atomic<int> serving_{-1};
    std::atomic<bool> mounted_{false};
    std::atomic<bool> stopping_{false};
    std::thread heartbeat_;

    std::thread offload_;
    std::atomic<uint64_t> offload_heartbeats_{0};
    std::atomic<uint64_t> offload_tasks_{0};
    std::atomic<uint64_t> offload_ok_{0};
    std::atomic<uint64_t> offload_failed_{0};
    std::atomic<uint64_t> offload_last_tasks_{0};

    std::atomic<bool> writer_running_{false};
    std::atomic<uint64_t> writer_ok_{0};
    std::atomic<uint64_t> writer_failed_{0};
    std::thread writer_;

    std::mutex acks_mutex_;
    std::vector<Ack> acks_;

    // Buffer addresses of the bulk keys by prefix, indexed by key number.
    std::mutex bulk_mutex_;
    std::map<std::string, std::vector<uintptr_t>> bulk_;
    std::atomic<bool> bulk_writer_running_{false};
    std::atomic<uint64_t> bulk_writer_ok_{0};
    std::atomic<uint64_t> bulk_writer_failed_{0};
    std::thread bulk_writer_;
};

}  // namespace

int main(int argc, char** argv) {
    google::InitGoogleLogging(argv[0]);
    if (argc != 3 && argc != 6) {
        std::cerr << "usage: " << argv[0]
                  << " <addr_0> <addr_1> [<segment_name> <segment_base> "
                     "<te_endpoint>]\n";
        return 2;
    }
    Driver driver(argv[1], argv[2], argc == 6 ? argv[3] : "fault-segment",
                  argc == 6 ? std::stoull(argv[4], nullptr, 0) : 0x300000000,
                  argc == 6 ? argv[5] : "127.0.0.1:17778");
    std::cout << "READY" << std::endl;
    std::string line;
    while (std::getline(std::cin, line)) {
        if (line == "quit") {
            break;
        }
        if (line.empty()) {
            continue;
        }
        std::cout << driver.Handle(line) << std::endl;
    }
    return 0;
}
