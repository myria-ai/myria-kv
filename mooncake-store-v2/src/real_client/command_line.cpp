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

#include "mooncake_v2/real_client/command_line.h"

#include <algorithm>
#include <cctype>
#include <cstdlib>
#include <limits>

#include <gflags/gflags.h>

namespace mooncake::v2::real_client {

namespace {

// 1.x's variables of its SSD tier that ReadOneXDiskEnvironment takes.
constexpr std::string_view kStoragePath = "MOONCAKE_OFFLOAD_FILE_STORAGE_PATH";
constexpr std::string_view kTotalSizeLimit =
    "MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES";
constexpr std::string_view kBucketMaxTotal =
    "MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE";
constexpr std::string_view kBucketMaxTotalOld =
    "MOONCAKE_BUCKET_MAX_TOTAL_SIZE";
constexpr std::string_view kHeartbeat =
    "MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS";

constexpr std::string_view kBackupRead = "MOONCAKE_OFFLOAD_BACKUP_READ";
constexpr std::string_view kBackupReadThreshold =
    "MOONCAKE_OFFLOAD_BACKUP_READ_THRESHOLD_MS";

bool IsOneXDiskVariable(std::string_view name) {
    return name == kStoragePath || name == kTotalSizeLimit ||
           name == kBucketMaxTotal || name == kBucketMaxTotalOld ||
           name == kHeartbeat;
}

// A positive decimal number, as 1.x reads them (whole value, no unit).
std::optional<uint64_t> PositiveNumber(std::string_view text) {
    if (text.empty() || text.size() > 20) return std::nullopt;
    uint64_t value = 0;
    for (char c : text) {
        if (c < '0' || c > '9') return std::nullopt;
        const uint64_t digit = static_cast<uint64_t>(c - '0');
        if (value > (std::numeric_limits<uint64_t>::max() - digit) / 10) {
            return std::nullopt;
        }
        value = value * 10 + digit;
    }
    if (value == 0) return std::nullopt;
    return value;
}

}  // namespace

BackupReadEnvironment ReadBackupReadEnvironment(char** environ) {
    BackupReadEnvironment out;
    for (char** e = environ; e && *e; ++e) {
        const std::string_view var = *e;
        const size_t eq = var.find('=');
        if (eq == std::string_view::npos) continue;
        const std::string_view name = var.substr(0, eq);
        const std::string_view value = var.substr(eq + 1);
        if (name == kBackupRead) {
            std::string lower(value);
            std::transform(lower.begin(), lower.end(), lower.begin(),
                           [](unsigned char c) { return std::tolower(c); });
            if (lower == "0" || lower == "false" || lower == "no" ||
                lower == "off") {
                out.enabled = false;
            } else if (lower != "1" && lower != "true" && lower != "yes" &&
                       lower != "on") {
                out.bad.emplace_back(var);
            }
        } else if (name == kBackupReadThreshold) {
            if (const auto ms = PositiveNumber(value)) {
                out.threshold_ms = *ms;
                out.threshold_set = true;
            } else {
                out.bad.emplace_back(var);
            }
        }
    }
    return out;
}

OneXDiskEnvironment ReadOneXDiskEnvironment(char** environ) {
    OneXDiskEnvironment out;
    std::optional<uint64_t> total_limit, bucket_max, bucket_max_old;
    for (char** e = environ; e && *e; ++e) {
        const std::string_view var = *e;
        const size_t eq = var.find('=');
        if (eq == std::string_view::npos) continue;
        const std::string_view name = var.substr(0, eq);
        const std::string_view value = var.substr(eq + 1);
        if (!IsOneXDiskVariable(name)) continue;
        if (name == kStoragePath) {
            if (value.empty()) {
                out.bad.emplace_back(var);
            } else {
                out.path = std::string(value);
            }
            continue;
        }
        const auto number = PositiveNumber(value);
        if (!number || (name == kHeartbeat &&
                        *number > std::numeric_limits<uint32_t>::max())) {
            out.bad.emplace_back(var);
            continue;
        }
        if (name == kTotalSizeLimit) total_limit = number;
        if (name == kBucketMaxTotal) bucket_max = number;
        if (name == kBucketMaxTotalOld) bucket_max_old = number;
        if (name == kHeartbeat)
            out.heartbeat_s = static_cast<uint32_t>(*number);
    }
    // 1.x's bucket backend takes the new name over the old one.
    if (!bucket_max) bucket_max = bucket_max_old;
    if (total_limit && bucket_max) {
        out.capacity_bytes = std::min(*total_limit, *bucket_max);
    } else {
        out.capacity_bytes = total_limit ? total_limit : bucket_max;
    }
    return out;
}

std::optional<uint64_t> ParseByteSize(std::string_view text) {
    auto is_space = [](char c) {
        return c == ' ' || c == '\t' || c == '\r' || c == '\n';
    };
    while (!text.empty() && is_space(text.front())) text.remove_prefix(1);
    while (!text.empty() && is_space(text.back())) text.remove_suffix(1);
    if (text.empty()) return std::nullopt;
    if (text == "infinite") return std::numeric_limits<uint64_t>::max();
    const std::string s(text);
    char* end = nullptr;
    const double value = std::strtod(s.c_str(), &end);
    if (end == s.c_str() || !(value >= 0)) return std::nullopt;
    std::string unit(end);
    while (!unit.empty() && is_space(unit.front())) unit.erase(0, 1);
    for (char& c : unit) {
        c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
    }
    double scale;
    if (unit.empty() || unit == "B") {
        scale = 1;
    } else if (unit == "K" || unit == "KB") {
        scale = 1024.0;
    } else if (unit == "M" || unit == "MB") {
        scale = 1024.0 * 1024;
    } else if (unit == "G" || unit == "GB") {
        scale = 1024.0 * 1024 * 1024;
    } else if (unit == "T" || unit == "TB") {
        scale = 1024.0 * 1024 * 1024 * 1024;
    } else {
        return std::nullopt;
    }
    const double bytes = value * scale;
    if (bytes >= 18446744073709551616.0) return std::nullopt;  // 2^64
    return static_cast<uint64_t>(bytes);
}

std::optional<ReadCoalesceMode> ParseReadCoalesce(std::string_view text) {
    if (text == "off") return ReadCoalesceMode::kOff;
    if (text == "observe") return ReadCoalesceMode::kObserve;
    if (text == "on") return ReadCoalesceMode::kOn;
    return std::nullopt;
}

std::vector<std::string> DropUnknownFlags(int* argc, char** argv) {
    // Legacy 1.x mooncake_client flags not read by Store v2. Only flags on
    // this allowlist are dropped; typos and genuinely unknown flags remain in
    // argv so gflags fails fast.
    auto is_legacy_value_flag = [](std::string_view n) {
        return n == "metadata_server" || n == "local_buffer_size" ||
               n == "threads" || n == "offload_rpc_port" ||
               n == "memory_numa_nodes" || n == "mmap_arena_pool_size";
    };
    auto is_legacy_bool_flag = [](std::string_view n) {
        if (n.rfind("no", 0) == 0) n.remove_prefix(2);
        return n == "enable_offload" || n == "start_offload_rpc_server" ||
               n == "use_mmap_arena_allocator";
    };

    std::vector<std::string> dropped;
    int out = 1;
    int i = 1;
    for (; i < *argc; ++i) {
        const std::string_view arg = argv[i];
        if (arg == "--") break;
        if (arg.size() < 2 || arg[0] != '-') {
            argv[out++] = argv[i];  // not a flag
            continue;
        }
        std::string_view body = arg.substr(arg[1] == '-' ? 2 : 1);
        const size_t eq = body.find('=');
        const std::string name(body.substr(0, eq));
        gflags::CommandLineFlagInfo info;
        bool known = gflags::GetCommandLineFlagInfo(name.c_str(), &info);
        bool negated = false;  // --noflag
        if (!known && eq == std::string_view::npos &&
            name.rfind("no", 0) == 0) {
            negated = known =
                gflags::GetCommandLineFlagInfo(name.substr(2).c_str(), &info) &&
                info.type == "bool";
        }
        if (known) {
            argv[out++] = argv[i];
            // "--name value": the value is the flag's.
            if (eq == std::string_view::npos && !negated &&
                info.type != "bool" && i + 1 < *argc) {
                argv[out++] = argv[++i];
            }
            continue;
        }
        const bool legacy_value = is_legacy_value_flag(name);
        const bool legacy_bool = !legacy_value && is_legacy_bool_flag(name);
        if (!legacy_value && !legacy_bool) {
            // Leave unrecognized flags for gflags so typos fail fast.
            argv[out++] = argv[i];
            continue;
        }
        std::string written(arg);
        if (legacy_value && eq == std::string_view::npos && i + 1 < *argc &&
            argv[i + 1][0] != '-') {
            written += ' ';
            written += argv[++i];
        }
        dropped.push_back(std::move(written));
    }
    for (; i < *argc; ++i) argv[out++] = argv[i];
    *argc = out;
    argv[out] = nullptr;
    return dropped;
}

std::vector<std::string> IgnoredEnvironment(char** environ) {
    // Read by 2.0 (MC_STORE_CLUSTER_ID) or by what it links (the RPC
    // client's I/O threads, the transfer engine's S3 settings).
    auto read = [](std::string_view name) {
        return name == "MC_STORE_CLUSTER_ID" ||
               name == "MC_STORE_RPC_CLIENT_IO_THREADS" ||
               name.rfind("MOONCAKE_AWS_", 0) == 0 ||
               IsOneXDiskVariable(name) || name == kBackupRead ||
               name == kBackupReadThreshold;
    };
    std::vector<std::string> out;
    for (char** e = environ; e && *e; ++e) {
        const std::string_view var = *e;
        const std::string_view name = var.substr(0, var.find('='));
        if ((name.rfind("MOONCAKE_", 0) == 0 ||
             name.rfind("MC_STORE_", 0) == 0) &&
            !read(name)) {
            out.emplace_back(var);
        }
    }
    return out;
}

}  // namespace mooncake::v2::real_client
