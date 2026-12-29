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

#include "local_engine/access_file.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <limits>

#include "mooncake_v2/common/crc32c.h"

namespace mooncake::v2::local_engine::access_file {
namespace {

template <typename T>
void Put(char*& p, T value) {
    std::memcpy(p, &value, sizeof(value));
    p += sizeof(value);
}

template <typename T>
T Get(const char*& p) {
    T value;
    std::memcpy(&value, p, sizeof(value));
    p += sizeof(value);
    return value;
}

// The whole file at `path`; nullopt if it cannot be read.
std::optional<std::string> ReadFile(const std::string& path) {
    const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        return std::nullopt;
    }
    struct stat st{};
    if (::fstat(fd, &st) != 0 || st.st_size < 0) {
        ::close(fd);
        return std::nullopt;
    }
    std::string data(static_cast<size_t>(st.st_size), '\0');
    size_t done = 0;
    while (done < data.size()) {
        const ssize_t n = ::pread(fd, data.data() + done, data.size() - done,
                                  static_cast<off_t>(done));
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;
        done += static_cast<size_t>(n);
    }
    ::close(fd);
    data.resize(done);
    return data;
}

}  // namespace

std::string FileName(uint64_t seq) {
    return "access." + std::to_string(seq % kFiles);
}

uint32_t ToSeconds(std::chrono::system_clock::time_point t) {
    const int64_t s =
        std::chrono::floor<std::chrono::seconds>(t.time_since_epoch()).count();
    return static_cast<uint32_t>(
        std::clamp<int64_t>(s, 0, std::numeric_limits<uint32_t>::max()));
}

std::chrono::system_clock::time_point FromSeconds(uint32_t s) {
    return std::chrono::system_clock::time_point(std::chrono::seconds(s));
}

std::string Encode(uint64_t seq, const std::vector<Record>& records) {
    std::string data(kHeaderBytes + records.size() * kRecordBytes, '\0');
    char* p = data.data() + kHeaderBytes;
    for (const Record& r : records) {
        Put(p, r.bucket_id);
        Put(p, r.access_s);
    }
    const uint32_t records_crc =
        Crc32c(data.data() + kHeaderBytes, data.size() - kHeaderBytes);
    p = data.data();
    Put(p, kMagic);
    Put(p, kVersion);
    Put(p, seq);
    Put(p, static_cast<uint64_t>(records.size()));
    Put(p, records_crc);
    Put(p, Crc32c(data.data(), kHeaderBytes - sizeof(uint32_t)));
    return data;
}

std::optional<Snapshot> Decode(std::string_view data) {
    if (data.size() < kHeaderBytes) {
        return std::nullopt;
    }
    const char* p = data.data();
    const auto magic = Get<uint32_t>(p);
    const auto version = Get<uint32_t>(p);
    const auto seq = Get<uint64_t>(p);
    const auto count = Get<uint64_t>(p);
    const auto records_crc = Get<uint32_t>(p);
    const auto header_crc = Get<uint32_t>(p);
    if (magic != kMagic || version != kVersion ||
        header_crc != Crc32c(data.data(), kHeaderBytes - sizeof(uint32_t)) ||
        count > (data.size() - kHeaderBytes) / kRecordBytes) {
        return std::nullopt;
    }
    const size_t length = static_cast<size_t>(count) * kRecordBytes;
    if (records_crc != Crc32c(data.data() + kHeaderBytes, length)) {
        return std::nullopt;
    }
    Snapshot snapshot;
    snapshot.seq = seq;
    snapshot.records.resize(static_cast<size_t>(count));
    for (Record& r : snapshot.records) {
        r.bucket_id = Get<uint64_t>(p);
        r.access_s = Get<uint32_t>(p);
    }
    return snapshot;
}

std::optional<Snapshot> Load(const std::string& dir) {
    std::optional<Snapshot> newest;
    for (uint64_t i = 0; i < static_cast<uint64_t>(kFiles); ++i) {
        auto data = ReadFile(dir + "/" + FileName(i));
        if (!data) continue;
        auto snapshot = Decode(*data);
        // A file holds only the sequence numbers of its own index.
        if (!snapshot || snapshot->seq % kFiles != i) continue;
        if (!newest || snapshot->seq > newest->seq) {
            newest = std::move(snapshot);
        }
    }
    return newest;
}

bool WriteNow(const std::string& dir, uint64_t seq, std::string_view data) {
    const std::string path = dir + "/" + FileName(seq);
    const int fd =
        ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) {
        return false;
    }
    size_t done = 0;
    bool ok = true;
    while (done < data.size()) {
        const ssize_t n = ::pwrite(fd, data.data() + done, data.size() - done,
                                   static_cast<off_t>(done));
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) {
            ok = false;
            break;
        }
        done += static_cast<size_t>(n);
    }
    ok = ok && ::fdatasync(fd) == 0;
    return ::close(fd) == 0 && ok;
}

}  // namespace mooncake::v2::local_engine::access_file
