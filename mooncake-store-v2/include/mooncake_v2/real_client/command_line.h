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

// The real client's command line and environment, as 1.x deployments give
// them (real-client.md 3.5): sizes written as 1.x writes them, and what 2.0
// does not read (1.x's other flags, its environment) logged and left out
// rather than failing the start, so that a deployment's command line runs
// unchanged and its leftovers show in the log.
#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "mooncake_v2/real_client/client_metrics.h"

namespace mooncake::v2::real_client {

// "4 GB", "1.5GB", "512 mb", "1048576" (bytes), "infinite": as 1.x's
// try_string_to_byte_size (units K/KB, M/MB, G/GB, T/TB, B; powers of 1024,
// any case). Nothing for anything else.
std::optional<uint64_t> ParseByteSize(std::string_view text);

// --read_coalesce (mooncake-2.0/read-coalescing.md 3.4, 3.5): "off",
// "observe", or "on"; nullopt for anything else.
std::optional<ReadCoalesceMode> ParseReadCoalesce(std::string_view text);

// Takes out of argv known legacy 1.x flags that Store v2 no longer reads
// (with their following value when written as "--name value"), returning them
// as written so startup can warn instead of failing. Truly unknown/misspelled
// flags are left in argv so gflags::ParseCommandLineFlags fails fast. Nothing
// after "--" is looked at.
std::vector<std::string> DropUnknownFlags(int* argc, char** argv);

// 1.x's settings of its SSD tier, as 1.x deployments give them: in the
// environment, the path set per instance. 2.0 takes each of them when its
// flag is not given, so that such a deployment runs unchanged.
struct OneXDiskEnvironment {
    // MOONCAKE_OFFLOAD_FILE_STORAGE_PATH: --local_engine_path.
    std::optional<std::string> path;
    // The smaller of MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES (the capacity
    // 1.x reports to the master) and MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE
    // (or MOONCAKE_BUCKET_MAX_TOTAL_SIZE: where 1.x evicts), in bytes:
    // --local_engine_capacity_gb.
    std::optional<uint64_t> capacity_bytes;
    // MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS: --offload_heartbeat_s.
    std::optional<uint32_t> heartbeat_s;
    // Those of them set to what is not a positive number (or an empty
    // path), as "NAME=value": not taken.
    std::vector<std::string> bad;
};
OneXDiskEnvironment ReadOneXDiskEnvironment(char** environ);

// 1.x's Backup Read settings (mooncake-2.0/cross-host-replica.md 4.4),
// read as 1.x reads them: MOONCAKE_OFFLOAD_BACKUP_READ on unless 0, false,
// no or off (any case); MOONCAKE_OFFLOAD_BACKUP_READ_THRESHOLD_MS a
// positive number of milliseconds, 1000 otherwise.
struct BackupReadEnvironment {
    bool enabled = true;
    uint64_t threshold_ms = 1000;
    bool threshold_set = false;  // a usable threshold was given
    // Those set to what is not usable, as "NAME=value": not taken.
    std::vector<std::string> bad;
};
BackupReadEnvironment ReadBackupReadEnvironment(char** environ);

// The variables in `environ` (NAME=value) that configured 1.x's real client
// and that 2.0 does not read: MOONCAKE_* and MC_STORE_*, those 2.0 or the
// transfer engine reads left out (and those of ReadOneXDiskEnvironment).
// As "NAME=value".
std::vector<std::string> IgnoredEnvironment(char** environ);

}  // namespace mooncake::v2::real_client
