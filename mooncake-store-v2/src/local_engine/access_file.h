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

// The bucket engine's access file (local-engine.md 4.4): the latest access
// of each bucket that may be evicted, written about once a minute under
// kLru, so that a restart keeps the eviction order the reads made instead
// of falling back to the write times.
//
// Two files in the engine's directory, written in turn, each a whole
// snapshot: a header and one record per bucket. The file of an odd sequence
// number is access.1, of an even one access.0; a write truncates the older
// file and writes it whole in one write, then fdatasync. A write cut short
// (a crash) leaves that file failing its crc, and the other one, the
// snapshot before, is used. The bucket files' recovery takes only names it
// parses (bucket_format::ParseFileName), so it never sees these.
//
// Header, 32 bytes, little-endian: magic, version (u32 each), sequence
// number, record count (u64 each), crc32c of the records, crc32c of the
// header's first 28 bytes (u32 each). Record, 12 bytes: bucket id (u64),
// latest access in seconds since the epoch (u32).
#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace mooncake::v2::local_engine::access_file {

inline constexpr uint32_t kMagic = 0x414c434dU;  // "MCLA"
inline constexpr uint32_t kVersion = 1;
inline constexpr size_t kHeaderBytes = 32;
inline constexpr size_t kRecordBytes = 12;
inline constexpr int kFiles = 2;

struct Record {
    uint64_t bucket_id = 0;
    uint32_t access_s = 0;
};

struct Snapshot {
    uint64_t seq = 0;
    std::vector<Record> records;
};

// "access.0" or "access.1": the one sequence number `seq` is written to.
std::string FileName(uint64_t seq);

// Seconds since the epoch, clamped to what a record holds.
uint32_t ToSeconds(std::chrono::system_clock::time_point t);
std::chrono::system_clock::time_point FromSeconds(uint32_t s);

// The bytes of a file.
std::string Encode(uint64_t seq, const std::vector<Record>& records);
// A file's bytes; nullopt unless whole and unchanged. Bytes past the
// records are ignored.
std::optional<Snapshot> Decode(std::string_view data);

// The newest whole snapshot in `dir`; nullopt if neither file is (absent,
// damaged, or unreadable).
std::optional<Snapshot> Load(const std::string& dir);
// Writes `data` (Encode's) as the file of sequence number `seq` in `dir`,
// truncating it first, and syncs it. Blocking: for Close. False if any
// step failed.
bool WriteNow(const std::string& dir, uint64_t seq, std::string_view data);

}  // namespace mooncake::v2::local_engine::access_file
