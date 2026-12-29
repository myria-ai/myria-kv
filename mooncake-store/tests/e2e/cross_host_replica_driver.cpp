// Public-API RealClient process for cross_host_replica_e2e.py. No fake storage
// or transfer hooks: put, batch_get_into, SSD offload and heartbeat use the
// normal client implementation. It also compiles against pre-feature 8e2fbd13.
#include <glog/logging.h>

#include <algorithm>
#include <chrono>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>
#include <vector>

#include "real_client.h"

namespace {
constexpr size_t kValueSize = 64 * 1024;

int64_t ElapsedUs(std::chrono::steady_clock::time_point start) {
    return std::chrono::duration_cast<std::chrono::microseconds>(
               std::chrono::steady_clock::now() - start)
        .count();
}

std::string Value(const std::string& key) {
    std::string result(kValueSize, '\0');
    for (size_t i = 0; i < result.size(); ++i) {
        result[i] = static_cast<char>(key[i % key.size()] ^ (i % 251));
    }
    return result;
}

// A template keeps the same driver buildable on the baseline, which does not
// have heartbeat metadata. The fallback is used only by --mode off.
template <class Query>
void PrintHeartbeat(const Query& query, size_t i, const std::string& endpoint) {
    if constexpr (requires { query.HeartbeatOf(i); }) {
        const auto heartbeat = query.HeartbeatOf(i);
        const auto host = heartbeat.host_id.empty()
                              ? endpoint.substr(0, endpoint.rfind(':'))
                              : heartbeat.host_id;
        std::cout << ",\"host\":" << std::quoted(host)
                  << ",\"lost_ms\":" << heartbeat.heartbeat_lost_ms;
    } else {
        std::cout << ",\"host\":"
                  << std::quoted(endpoint.substr(0, endpoint.rfind(':')))
                  << ",\"lost_ms\":0";
    }
}

void Query(mooncake::RealClient& client, const std::string& key) {
    auto results = client.batch_query({key});
    if (results.size() != 1 || !results[0]) {
        std::cout << "{\"ok\":false,\"error\":\"query_failed\"}" << std::endl;
        return;
    }
    const auto& result = *results[0];
    std::cout << "{\"ok\":true,\"replicas\":[";
    for (size_t i = 0; i < result.replicas.size(); ++i) {
        const auto& replica = result.replicas[i];
        std::string endpoint;
        const char* type = "other";
        if (replica.is_memory_replica()) {
            type = "memory";
            endpoint = replica.get_memory_descriptor()
                           .buffer_descriptor.transport_endpoint_;
        } else if (replica.is_local_disk_replica()) {
            type = "disk";
            endpoint = replica.get_local_disk_descriptor().transport_endpoint;
        }
        if (i) std::cout << ',';
        std::cout << "{\"id\":" << replica.id
                  << ",\"type\":" << std::quoted(type)
                  << ",\"endpoint\":" << std::quoted(endpoint);
        PrintHeartbeat(result, i, endpoint);
        std::cout << '}';
    }
    std::cout << "]}" << std::endl;
}

// Exercise the public Client batch API on this real TCP client, independently
// of which RealClient convenience wrappers accept the same-node option.
void BatchWrite(const std::shared_ptr<mooncake::Client>& client,
                const std::string& prefix, const std::string& preferred,
                bool same_node) {
    std::vector<std::string> keys{prefix + "-0", prefix + "-1"};
    std::vector<std::string> values{Value(keys[0]), Value(keys[1])};
    std::vector<std::vector<mooncake::Slice>> slices;
    std::vector<void*> registered;
    for (auto& value : values) {
        if (!client->RegisterLocalMemory(value.data(), value.size(), "cpu:0",
                                         false, false)) {
            std::cout << "{\"ok\":false,\"error\":\"register\"}" << std::endl;
            for (void* address : registered) {
                client->unregisterLocalMemory(address, false);
            }
            return;
        }
        registered.push_back(value.data());
        slices.push_back({{value.data(), value.size()}});
    }
    mooncake::ReplicateConfig config;
    config.replica_num = 1;
    config.prefer_alloc_in_same_node = same_node;
    config.preferred_segment = preferred;
    const auto started = std::chrono::steady_clock::now();
    const auto results = same_node ? client->BatchPut(keys, slices, config)
                                   : client->BatchUpsert(keys, slices, config);
    const auto elapsed_us = ElapsedUs(started);
    bool ok = results.size() == keys.size();
    std::ostringstream codes;
    for (size_t i = 0; i < results.size(); ++i) {
        if (i) codes << ',';
        ok = ok && results[i].has_value();
        codes << std::quoted(results[i] ? "OK" : toString(results[i].error()));
    }
    std::cout << "{\"ok\":" << (ok ? "true" : "false") << ",\"results\":["
              << codes.str() << "],\"elapsed_us\":" << elapsed_us << '}'
              << std::endl;
    for (auto& value : values)
        client->unregisterLocalMemory(value.data(), false);
}

}  // namespace

int main(int argc, char** argv) {
    google::InitGoogleLogging(argv[0]);
    FLAGS_logtostderr = 1;
    if (argc != 5) {
        std::cerr
            << "usage: cross_host_replica_driver HOST MASTER SSD HTTP_PORT\n";
        return 2;
    }
    auto client = mooncake::RealClient::create();
    auto setup =
        client->setup_internal(argv[1], "P2PHANDSHAKE", 64 << 20, 16 << 20,
                               "tcp", "", argv[2], nullptr, "", 0, true, true,
                               argv[3], "default", true, std::stoi(argv[4]), 0);
    if (!setup) return 1;
    std::vector<char> buffer(kValueSize);
    if (client->register_buffer(buffer.data(), buffer.size()) != 0) return 1;
    std::cout << "{\"ready\":true}" << std::endl;
    std::string line;
    while (std::getline(std::cin, line)) {
        std::istringstream input(line);
        std::string command, key, preferred;
        input >> command >> key >> preferred;
        if (command == "quit") break;
        if (key.empty()) return 2;
        if (command == "query") {
            Query(*client, key);
            continue;
        }
        if (command == "batch_same_node" || command == "batch_upsert") {
            BatchWrite(client->client_, key, preferred,
                       command == "batch_same_node");
            continue;
        }
        const auto expected = Value(key);
        if (command == "put" || command == "upsert") {
            mooncake::ReplicateConfig config;
            config.replica_num = 1;
            config.preferred_segment = preferred;
            const auto started = std::chrono::steady_clock::now();
            const int result = command == "put"
                                   ? client->put(key, expected, config)
                                   : client->upsert(key, expected, config);
            std::cout << "{\"ok\":" << (result == 0 ? "true" : "false")
                      << ",\"rc\":" << result
                      << ",\"elapsed_us\":" << ElapsedUs(started) << '}'
                      << std::endl;
        } else if (command == "get") {
            std::fill(buffer.begin(), buffer.end(), '\0');
            const auto started = std::chrono::steady_clock::now();
            const auto result =
                client->batch_get_into({key}, {buffer.data()}, {buffer.size()});
            const auto elapsed_us = ElapsedUs(started);
            const auto bytes = result.empty() ? -1 : result[0];
            const bool equal =
                bytes == static_cast<int64_t>(kValueSize) &&
                std::memcmp(buffer.data(), expected.data(), kValueSize) == 0;
            std::cout << "{\"ok\":" << (equal ? "true" : "false")
                      << ",\"bytes\":" << bytes
                      << ",\"elapsed_us\":" << elapsed_us << '}' << std::endl;
        } else {
            return 2;
        }
    }
    client->unregister_buffer(buffer.data());
    return 0;
}
