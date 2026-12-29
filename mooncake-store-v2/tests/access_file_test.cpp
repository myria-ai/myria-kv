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

// The bucket engine's access file (access_file.h): its format, and which of
// the two files is used.
#include "local_engine/access_file.h"

#include <gtest/gtest.h>
#include <stdlib.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <limits>
#include <string>
#include <vector>

namespace mooncake::v2::local_engine::access_file {
namespace {

using namespace std::chrono_literals;

bool Same(const std::vector<Record>& a, const std::vector<Record>& b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) {
        if (a[i].bucket_id != b[i].bucket_id || a[i].access_s != b[i].access_s)
            return false;
    }
    return true;
}

const std::vector<Record> kRecords = {
    {.bucket_id = 1, .access_s = 100},
    {.bucket_id = (uint64_t{1} << 52) + 3, .access_s = 1800000000},
    {.bucket_id = 7, .access_s = 0},
};

TEST(AccessFileTest, RoundTrips) {
    const std::string data = Encode(42, kRecords);
    EXPECT_EQ(data.size(), kHeaderBytes + 3 * kRecordBytes);
    auto snapshot = Decode(data);
    ASSERT_TRUE(snapshot.has_value());
    EXPECT_EQ(snapshot->seq, 42u);
    EXPECT_TRUE(Same(snapshot->records, kRecords));
    auto empty = Decode(Encode(5, {}));
    ASSERT_TRUE(empty.has_value());
    EXPECT_EQ(empty->seq, 5u);
    EXPECT_TRUE(empty->records.empty());
}

TEST(AccessFileTest, RejectsDamageAndIgnoresBytesPastTheRecords) {
    const std::string data = Encode(3, kRecords);
    for (size_t at : {size_t{0}, size_t{4}, size_t{8}, size_t{16}, size_t{24},
                      size_t{28}, kHeaderBytes, data.size() - 1}) {
        std::string bad = data;
        bad[at] ^= 0x01;
        EXPECT_FALSE(Decode(bad).has_value()) << at;
    }
    EXPECT_FALSE(Decode(data.substr(0, data.size() - 1)).has_value());
    EXPECT_FALSE(Decode(data.substr(0, kHeaderBytes - 1)).has_value());
    EXPECT_FALSE(Decode("").has_value());
    auto longer = Decode(data + std::string(100, 'x'));
    ASSERT_TRUE(longer.has_value());
    EXPECT_TRUE(Same(longer->records, kRecords));
}

TEST(AccessFileTest, SecondsAreClamped) {
    using std::chrono::system_clock;
    EXPECT_EQ(ToSeconds(system_clock::time_point{} + 1500ms), 1u);
    EXPECT_EQ(ToSeconds(system_clock::time_point{} - 1s), 0u);
    EXPECT_EQ(ToSeconds(system_clock::time_point::max()),
              std::numeric_limits<uint32_t>::max());
    EXPECT_EQ(FromSeconds(9), system_clock::time_point{} + 9s);
}

class AccessFileDirTest : public ::testing::Test {
   protected:
    void SetUp() override {
        char dir[] = "/tmp/access_file_test.XXXXXX";
        ASSERT_NE(::mkdtemp(dir), nullptr);
        dir_ = dir;
    }
    void TearDown() override { std::filesystem::remove_all(dir_); }

    void Damage(uint64_t seq) {
        std::fstream f(dir_ + "/" + FileName(seq),
                       std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(static_cast<std::streamoff>(kHeaderBytes));
        f.put('!');
    }

    std::string dir_;
};

TEST_F(AccessFileDirTest, TheNewestWholeFileIsUsed) {
    EXPECT_FALSE(Load(dir_).has_value());
    const std::vector<Record> older = {{.bucket_id = 1, .access_s = 10}};
    ASSERT_TRUE(WriteNow(dir_, 1, Encode(1, older)));
    EXPECT_EQ(FileName(1), "access.1");
    ASSERT_TRUE(WriteNow(dir_, 2, Encode(2, kRecords)));
    EXPECT_EQ(FileName(2), "access.0");
    auto loaded = Load(dir_);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(loaded->seq, 2u);
    EXPECT_TRUE(Same(loaded->records, kRecords));
    // The newest cut short: the one before.
    Damage(2);
    loaded = Load(dir_);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(loaded->seq, 1u);
    EXPECT_TRUE(Same(loaded->records, older));
    Damage(1);
    EXPECT_FALSE(Load(dir_).has_value());
}

TEST_F(AccessFileDirTest, AWriteTruncatesTheFile) {
    std::vector<Record> many(1000, Record{.bucket_id = 5, .access_s = 6});
    ASSERT_TRUE(WriteNow(dir_, 4, Encode(4, many)));
    ASSERT_TRUE(WriteNow(dir_, 6, Encode(6, kRecords)));
    EXPECT_EQ(std::filesystem::file_size(dir_ + "/" + FileName(6)),
              kHeaderBytes + kRecords.size() * kRecordBytes);
    auto loaded = Load(dir_);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(loaded->seq, 6u);
}

TEST_F(AccessFileDirTest, ASequenceNumberInTheOtherFileIsIgnored) {
    // A file renamed or copied by hand: seq 3 belongs in access.1.
    const std::string data = Encode(3, kRecords);
    std::ofstream(dir_ + "/access.0", std::ios::binary)
        .write(data.data(), static_cast<std::streamsize>(data.size()));
    EXPECT_FALSE(Load(dir_).has_value());
}

}  // namespace
}  // namespace mooncake::v2::local_engine::access_file
