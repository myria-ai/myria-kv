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

// Tests particular to the bucket engine: its file format, recovery, and what
// it does with damaged files. The shared rules are in
// local_engine_conformance_test.cpp.
#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/resource.h>

#include <cstring>
#include <fstream>
#include <iterator>
#include <tuple>
#include <poll.h>
#include <stdlib.h>
#include <unistd.h>

#include <async_simple/coro/Lazy.h>

#include <condition_variable>
#include <filesystem>
#include <functional>
#include <future>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "local_engine/access_file.h"
#include "local_engine/bucket_format.h"
#include "local_engine/bucket_local_engine.h"
#include "mooncake_v2/common/crc32c.h"
#include "mooncake_v2/local_engine/eviction_idle.h"
#include "mooncake_v2/local_engine/local_engine.h"
#include "mooncake_v2/local_engine/local_engine_coro.h"

namespace mooncake::v2::local_engine {
namespace {

using namespace std::chrono_literals;
namespace fmt = bucket_format;

TEST(Crc32cTest, MatchesKnownValues) {
    // RFC 3720 test vectors.
    EXPECT_EQ(Crc32c("123456789", 9), 0xE3069283u);
    std::string zeros(32, '\0');
    EXPECT_EQ(Crc32c(zeros.data(), zeros.size()), 0x8A9136AAu);
    // Extending in pieces gives the same value.
    EXPECT_EQ(Crc32cExtend(Crc32c("1234", 4), "56789", 5), 0xE3069283u);
}

// Bit by bit, as the polynomial defines it.
uint32_t ReferenceCrc32c(const void* data, size_t len) {
    const auto* p = static_cast<const uint8_t*>(data);
    uint32_t c = 0xFFFFFFFFu;
    for (size_t i = 0; i < len; ++i) {
        c ^= p[i];
        for (int k = 0; k < 8; ++k)
            c = (c & 1) ? (c >> 1) ^ 0x82F63B78u : c >> 1;
    }
    return c ^ 0xFFFFFFFFu;
}

TEST(Crc32cTest, MatchesTheReferenceAtEveryBlockBoundary) {
    // Lengths around the three-block steps (3 * 256 B .. 3 * 64 KiB), the
    // prod value sizes, and odd start addresses.
    std::vector<char> data(3 * 65536 * 2 + 4096);
    uint64_t x = 88172645463325252ULL;
    for (auto& c : data) {
        x ^= x << 13, x ^= x >> 7, x ^= x << 17;
        c = static_cast<char>(x);
    }
    std::vector<size_t> lengths;
    for (size_t n = 0; n < 1100; ++n) lengths.push_back(n);
    for (size_t block = 256; block <= 65536; block *= 2) {
        for (size_t n : {3 * block - 1, 3 * block, 3 * block + 1, 6 * block + 7,
                         4 * block + 3}) {
            lengths.push_back(n);
        }
    }
    lengths.push_back(84480);
    lengths.push_back(377856);
    lengths.push_back(data.size() - 8);
    for (size_t start : {0, 1, 3, 8}) {
        for (size_t n : lengths) {
            if (start + n > data.size()) continue;
            ASSERT_EQ(Crc32c(data.data() + start, n),
                      ReferenceCrc32c(data.data() + start, n))
                << "start " << start << " length " << n;
        }
    }
    // Extending across a block boundary gives the value of the whole.
    const size_t half = 3 * 4096 + 5;
    EXPECT_EQ(
        Crc32cExtend(Crc32c(data.data(), half), data.data() + half, 3 * 65536),
        ReferenceCrc32c(data.data(), half + 3 * 65536));
}

TEST(BucketFormatTest, TrailerRoundTripsAndRejectsDamage) {
    fmt::Trailer trailer{.entry_count = 3,
                         .bucket_id = 42,
                         .meta_offset = 8192,
                         .meta_len = 123,
                         .meta_crc = 0xdeadbeef};
    std::vector<char> block(fmt::kBlock);
    fmt::EncodeTrailer(trailer, block.data());
    EXPECT_EQ(fmt::DecodeTrailer(block.data()), trailer);
    block[20] ^= 1;
    EXPECT_FALSE(fmt::DecodeTrailer(block.data()).has_value());
}

TEST(BucketFormatTest, MetaRoundTrips) {
    std::vector<fmt::Record> records = {{.key = "a",
                                         .meta = "m",
                                         .offset = 0,
                                         .size = 5,
                                         .value_crc = 7,
                                         .ttl_ms = 0,
                                         .write_time_ms = 100},
                                        {.key = "bb",
                                         .meta = "",
                                         .offset = 4096,
                                         .size = 4097,
                                         .value_crc = 9,
                                         .ttl_ms = fmt::kForeverTtlMs,
                                         .write_time_ms = 200}};
    std::vector<char> region(fmt::EncodedMetaSize(records));
    fmt::EncodeMeta(records, region.data());
    auto decoded = fmt::DecodeMeta({region.data(), region.size()}, 2);
    ASSERT_TRUE(decoded.has_value());
    EXPECT_EQ(*decoded, records);
    EXPECT_FALSE(fmt::DecodeMeta({region.data(), region.size() - 1}, 2));
    EXPECT_FALSE(fmt::DecodeMeta({region.data(), region.size()}, 3));
    // Without the count (a copy of the region): every record it holds, and
    // nothing past the last.
    auto all = fmt::DecodeMeta({region.data(), region.size()});
    ASSERT_TRUE(all.has_value());
    EXPECT_EQ(*all, records);
    EXPECT_FALSE(fmt::DecodeMeta({region.data(), region.size() - 1}));
    region.push_back('\0');
    EXPECT_FALSE(fmt::DecodeMeta({region.data(), region.size()}));
    auto none = fmt::DecodeMeta(std::string_view());
    ASSERT_TRUE(none.has_value());
    EXPECT_TRUE(none->empty());
}

TEST(BucketFormatTest, LayoutAlignsEveryPart) {
    auto layout = fmt::PlanLayout({1, 4096, 4097}, 10, 4096);
    EXPECT_EQ(layout.offsets, (std::vector<uint64_t>{0, 4096, 8192}));
    EXPECT_EQ(layout.meta_offset, 16384u);
    EXPECT_EQ(layout.file_size, 16384u + 4096 + 4096);
}

// Values start at multiples of the unit; the meta region still on a block.
TEST(BucketFormatTest, LayoutPacksValuesAtTheUnit) {
    auto layout = fmt::PlanLayout({419840, 76032, 84480, 1}, 10, 512);
    EXPECT_EQ(layout.offsets, (std::vector<uint64_t>{0, 419840, 419840 + 76288,
                                                     419840 + 76288 + 84480}));
    EXPECT_EQ(layout.meta_offset, fmt::AlignUp(419840 + 76288 + 84480 + 512));
    EXPECT_EQ(layout.file_size, layout.meta_offset + 4096 + 4096);
}

TEST(BucketFormatTest, FileNames) {
    EXPECT_EQ(fmt::FileName(0x2a), "000000000000002a.bkt");
    EXPECT_EQ(fmt::ParseFileName("000000000000002a.bkt"), 0x2au);
    EXPECT_FALSE(fmt::ParseFileName("000000000000002a.meta"));
    EXPECT_FALSE(fmt::ParseFileName("2a.bkt"));
}

// Records what is noticed and agrees.
class NoticeLog : public EvictionListener {
   public:
    void OnEvicting(std::vector<ObjectInfo> items, EvictDone done) override {
        {
            std::lock_guard lock(mutex_);
            for (auto& item : items) keys_.push_back(item.key);
        }
        done(ErrorCode::OK);
    }
    std::vector<std::string> keys() {
        std::lock_guard lock(mutex_);
        return keys_;
    }

   private:
    std::mutex mutex_;
    std::vector<std::string> keys_;
};

// Notices in groups (OnEvictingGroups): what was asked, and keeps the groups
// with a key of `hot` accessed less than min_idle ago, or every group with
// `keep_all` while min_idle > 0.
class GroupLog : public EvictionListener {
   public:
    struct Call {
        bool groups = false;
        std::vector<uint32_t> sizes;
        std::chrono::milliseconds min_idle{0};
    };
    void OnEvicting(std::vector<ObjectInfo> items, EvictDone done) override {
        {
            std::lock_guard lock(mutex_);
            calls_.push_back({.groups = false});
            for (auto& item : items) evicted_.push_back(item.key);
        }
        done(ErrorCode::OK);
    }
    void OnEvictingGroups(std::vector<ObjectInfo> items,
                          std::vector<uint32_t> group_sizes,
                          std::chrono::milliseconds min_idle,
                          EvictGroupsDone done) override {
        std::vector<KeptGroup> kept;
        {
            std::lock_guard lock(mutex_);
            calls_.push_back(
                {.groups = true, .sizes = group_sizes, .min_idle = min_idle});
            size_t at = 0;
            for (uint32_t g = 0; g < group_sizes.size(); ++g) {
                std::optional<std::chrono::milliseconds> idle;
                const size_t end = at + group_sizes[g];
                for (size_t i = at; i < end; ++i) {
                    if (keep_all) idle = std::chrono::milliseconds(0);
                    if (auto it = hot.find(items[i].key); it != hot.end()) {
                        idle = it->second;
                    }
                }
                if (idle && *idle < min_idle) {
                    kept.push_back({.group = g, .idle = *idle});
                } else {
                    for (size_t i = at; i < end; ++i) {
                        evicted_.push_back(items[i].key);
                    }
                }
                at = end;
            }
        }
        done(ErrorCode::OK, std::move(kept));
    }
    std::vector<Call> calls() {
        std::lock_guard lock(mutex_);
        return calls_;
    }
    std::vector<std::string> evicted() {
        std::lock_guard lock(mutex_);
        return evicted_;
    }
    // Set before the engine notices.
    std::map<std::string, std::chrono::milliseconds> hot;
    bool keep_all = false;

   private:
    std::mutex mutex_;
    std::vector<Call> calls_;
    std::vector<std::string> evicted_;
};

// Holds every notice until the test answers it.
class HeldNotices : public EvictionListener {
   public:
    void OnEvicting(std::vector<ObjectInfo> items, EvictDone done) override {
        std::lock_guard lock(mutex_);
        for (auto& item : items) items_.push_back(std::move(item));
        held_.push_back(std::move(done));
    }
    size_t held() const {
        std::lock_guard lock(mutex_);
        return held_.size();
    }
    void AnswerAll(ErrorCode result) {
        std::vector<EvictDone> held;
        {
            std::lock_guard lock(mutex_);
            held.swap(held_);
        }
        for (auto& done : held) done(result);
    }
    std::vector<ObjectInfo> items() const {
        std::lock_guard lock(mutex_);
        return items_;
    }

   private:
    mutable std::mutex mutex_;
    std::vector<EvictDone> held_;
    std::vector<ObjectInfo> items_;
};

// Bucket events in the order the engine tells them, each with what its
// file looked like then; and the pages of listings, in the same order (the
// IO thread runs both).
class BucketLog : public BucketObserver {
   public:
    enum class Kind { kSealed, kGone, kPage };
    struct Entry {
        Kind kind = Kind::kSealed;
        uint64_t bucket_id = 0;
        // kSealed: the bucket told; kPage: the page.
        std::vector<BucketInfo> buckets;
        // kSealed, kGone: whether its file was there, and its size; and
        // for kSealed its trailer as the file has it, and the crc its
        // trailer block holds.
        bool file_there = false;
        uint64_t file_size = 0;
        std::optional<fmt::Trailer> trailer;
        uint32_t stored_crc = 0;
        std::thread::id thread;
    };

    void OnSealed(const BucketInfo& bucket) override {
        Entry entry{.kind = Kind::kSealed,
                    .bucket_id = bucket.bucket_id,
                    .buckets = {bucket}};
        Look(entry);
        Add(std::move(entry));
    }
    void OnGone(uint64_t bucket_id) override {
        Entry entry{.kind = Kind::kGone, .bucket_id = bucket_id};
        Look(entry);
        Add(std::move(entry));
    }
    void Page(std::vector<BucketInfo> page) {
        Add(Entry{.kind = Kind::kPage, .buckets = std::move(page)});
    }

    std::vector<Entry> entries() const {
        std::lock_guard lock(mutex_);
        return entries_;
    }
    // The ids of the entries of `kind`, in order.
    std::vector<uint64_t> Ids(Kind kind) const {
        std::vector<uint64_t> ids;
        for (const auto& entry : entries()) {
            if (entry.kind == kind) ids.push_back(entry.bucket_id);
        }
        return ids;
    }
    // The buckets sealed, by id.
    std::map<uint64_t, BucketInfo> Sealed() const {
        std::map<uint64_t, BucketInfo> sealed;
        for (const auto& entry : entries()) {
            if (entry.kind == Kind::kSealed) {
                sealed[entry.bucket_id] = entry.buckets.at(0);
            }
        }
        return sealed;
    }
    void Clear() {
        std::lock_guard lock(mutex_);
        entries_.clear();
    }

    // Of the engine; set before it opens.
    std::string dir;

   private:
    void Look(Entry& entry) const {
        entry.thread = std::this_thread::get_id();
        const std::string path = dir + "/" + fmt::FileName(entry.bucket_id);
        std::error_code error;
        entry.file_size = std::filesystem::file_size(path, error);
        entry.file_there = !error;
        if (entry.kind != Kind::kSealed || !entry.file_there ||
            entry.file_size < fmt::kBlock) {
            return;
        }
        std::string block(fmt::kBlock, '\0');
        std::ifstream in(path, std::ios::binary);
        in.seekg(static_cast<std::streamoff>(entry.file_size - fmt::kBlock));
        in.read(block.data(), static_cast<std::streamsize>(block.size()));
        entry.trailer = fmt::DecodeTrailer(block.data());
        // magic, version, entry_count, bucket_id, meta_offset, meta_len and
        // meta_crc: 44 bytes, then the trailer's crc.
        std::memcpy(&entry.stored_crc, block.data() + 44, 4);
    }
    void Add(Entry entry) {
        std::lock_guard lock(mutex_);
        entries_.push_back(std::move(entry));
    }

    mutable std::mutex mutex_;
    std::vector<Entry> entries_;
};

// A value of `size` bytes that differ from one place to the next.
std::string Pattern(size_t size, int seed) {
    std::string value(size, '\0');
    for (size_t k = 0; k < size; ++k) {
        value[k] = static_cast<char>(k * 31 + (k >> 9) + seed * 7);
    }
    return value;
}

// Memory aligned to a block, `size` bytes long.
std::unique_ptr<char, decltype(&std::free)> AlignedMemory(size_t size) {
    void* raw = nullptr;
    if (::posix_memalign(&raw, fmt::kBlock, size) != 0) raw = nullptr;
    return {static_cast<char*>(raw), &std::free};
}

class BucketEngineTest : public ::testing::Test {
   protected:
    void SetUp() override {
        char dir[] = "/tmp/bucket_engine_test.XXXXXX";
        ASSERT_NE(::mkdtemp(dir), nullptr);
        dir_ = dir;
        bucket_log_.dir = dir_;
        Reopen();
    }

    void TearDown() override {
        engine_.reset();
        std::filesystem::remove_all(dir_);
    }

    void Reopen(size_t bucket_max_keys = 500, uint64_t disk_bytes_limit = 0) {
        if (engine_) {
            engine_->Close();
        }
        engine_ = std::move(CreateLocalEngine("bucket").value());
        Options options;
        options.path = dir_;
        options.capacity_bytes = capacity_;
        options.bucket_max_keys = bucket_max_keys;
        options.disk_bytes_limit = disk_bytes_limit;
        options.verify_reads = verify_reads_;
        options.fixed_buffers = fixed_buffers_;
        options.max_open_files = max_open_files_;
        options.worker_threads = worker_threads_;
        options.free_disk_bytes = free_disk_bytes_;
        options.eviction_order = eviction_order_;
        options.sq_poll_idle_ms = sq_poll_idle_ms_;
        options.expected_keys = expected_keys_;
        options.high_watermark = high_watermark_;
        options.low_watermark = low_watermark_;
        if (bucket_max_bytes_ > 0) {
            options.bucket_max_bytes = bucket_max_bytes_;
        }
        options.clock = [this] { return now_; };
        ASSERT_TRUE(engine_->Open(options, listener_).has_value());
        if (observe_) {
            engine_->SetBucketObserver(&bucket_log_);
        }
    }

    // Waits until `lazy` finishes; its result is set on an engine thread.
    template <typename T>
    T Run(async_simple::coro::Lazy<T> lazy) {
        std::mutex mutex;
        std::condition_variable cv;
        std::optional<T> out;
        std::move(lazy).start([&](async_simple::Try<T> result) {
            std::lock_guard lock(mutex);
            out = std::move(result.value());
            cv.notify_all();
        });
        std::unique_lock lock(mutex);
        cv.wait_for(lock, 10s, [&] { return out.has_value(); });
        EXPECT_TRUE(out.has_value());
        return out ? std::move(*out) : T{};
    }

    // Waits until `done` holds, at most 10 s.
    static bool WaitFor(const std::function<bool()>& done) {
        const auto deadline = std::chrono::steady_clock::now() + 10s;
        while (!done()) {
            if (std::chrono::steady_clock::now() > deadline) return false;
            std::this_thread::sleep_for(1ms);
        }
        return true;
    }

    // Puts all of `values` in one request.
    std::vector<ErrorCode> PutAll(
        const std::vector<std::pair<std::string, std::string>>& values,
        Ttl ttl = kTtlAuto, const std::string& meta = "") {
        std::vector<PutItem> items;
        for (const auto& [key, value] : values) {
            PutItem item{.key = key, .meta = meta, .ttl = ttl};
            item.value.push_back(
                Slice{const_cast<char*>(value.data()), value.size()});
            items.push_back(std::move(item));
        }
        return Run(Put(*engine_, std::move(items)));
    }

    // As PutAll, with where each value went.
    PutOutcome PutWithLocs(
        const std::vector<std::pair<std::string, std::string>>& values,
        Ttl ttl = kTtlAuto) {
        std::vector<PutItem> items;
        for (const auto& [key, value] : values) {
            PutItem item{.key = key, .ttl = ttl};
            item.value.push_back(
                Slice{const_cast<char*>(value.data()), value.size()});
            items.push_back(std::move(item));
        }
        return Run(PutWithLocations(*engine_, std::move(items)));
    }

    // Every bucket, by id.
    std::map<uint64_t, BucketInfo> ListAll() {
        std::map<uint64_t, BucketInfo> by_id;
        auto all = Run(ListBuckets(*engine_));
        EXPECT_TRUE(all.has_value());
        if (all) {
            for (const auto& bucket : *all) by_id[bucket.bucket_id] = bucket;
        }
        return by_id;
    }

    ErrorCode ReadRange(const BucketInfo& bucket,
                        std::vector<BucketRange> ranges,
                        Priority priority = Priority::kP0) {
        return Run(ReadBucketRange(*engine_, bucket.bucket_id, bucket.seal_tag,
                                   std::move(ranges), priority));
    }

    // A bucket's whole file, read plainly.
    std::string FileBytes(uint64_t bucket_id) {
        std::ifstream in(dir_ + "/" + fmt::FileName(bucket_id),
                         std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(in), {});
    }

    // BucketLocalEngine::RaiseAccessForTest, waited for: whether it moved
    // the bucket.
    bool RaiseAccess(const std::string& key,
                     std::chrono::system_clock::time_point when) {
        auto moved = std::make_shared<std::promise<bool>>();
        auto future = moved->get_future();
        static_cast<BucketLocalEngine*>(engine_.get())
            ->RaiseAccessForTest(key, when,
                                 [moved](bool m) { moved->set_value(m); });
        EXPECT_EQ(future.wait_for(10s), std::future_status::ready);
        return future.wait_for(0s) == std::future_status::ready && future.get();
    }

    // BucketLocalEngine::WriteAccessFileForTest, waited for.
    bool WriteAccessFile() {
        auto written = std::make_shared<std::promise<bool>>();
        auto future = written->get_future();
        static_cast<BucketLocalEngine*>(engine_.get())
            ->WriteAccessFileForTest(
                [written](bool w) { written->set_value(w); });
        EXPECT_EQ(future.wait_for(10s), std::future_status::ready);
        return future.wait_for(0s) == std::future_status::ready && future.get();
    }
    // The newest access file in dir_, decoded; its sequence number.
    std::optional<access_file::Snapshot> NewestAccessFile() {
        return access_file::Load(dir_);
    }
    void DamageAccessFile(uint64_t seq) {
        const std::string path = dir_ + "/" + access_file::FileName(seq);
        const int fd = ::open(path.c_str(), O_WRONLY);
        ASSERT_GE(fd, 0);
        ASSERT_EQ(::pwrite(fd, "!", 1, access_file::kHeaderBytes), 1);
        ::close(fd);
    }

    std::pair<ErrorCode, std::string> GetOne(const std::string& key,
                                             size_t size) {
        // The value where the engine says it is in a buffer of `size`.
        std::string buffer(size, '\0');
        auto got =
            Run(GetItems(*engine_, {{.key = key,
                                     .dest = {buffer.data(), buffer.size()}}}))
                .at(0);
        if (got.result != ErrorCode::OK) return {got.result, buffer};
        return {got.result,
                std::string(static_cast<char*>(got.value.ptr), got.value.size)};
    }

    // The records of a closed engine's bucket file, read back plainly.
    std::vector<fmt::Record> FileRecords(const std::string& name) {
        const std::string path = dir_ + "/" + name;
        std::string data;
        {
            std::ifstream in(path, std::ios::binary);
            data.assign(std::istreambuf_iterator<char>(in), {});
        }
        auto trailer =
            fmt::DecodeTrailer(data.data() + data.size() - fmt::kBlock);
        if (!trailer) return {};
        auto records = fmt::DecodeMeta(
            {data.data() + trailer->meta_offset, trailer->meta_len},
            trailer->entry_count);
        return records ? *records : std::vector<fmt::Record>{};
    }

    // Writes a bucket file by hand, each value at the offset given.
    void WriteBucketFile(
        uint64_t id,
        const std::vector<std::tuple<std::string, std::string, uint64_t>>&
            values) {
        std::vector<fmt::Record> records;
        uint64_t end = 0;
        for (const auto& [key, value, offset] : values) {
            records.push_back(
                fmt::Record{.key = key,
                            .offset = offset,
                            .size = value.size(),
                            .value_crc = Crc32c(value.data(), value.size()),
                            .write_time_ms = 1});
            end = std::max<uint64_t>(end, offset + value.size());
        }
        const size_t meta_len = fmt::EncodedMetaSize(records);
        const uint64_t meta_offset = fmt::AlignUp(end);
        std::string file(meta_offset + fmt::AlignUp(meta_len) + fmt::kBlock,
                         '\0');
        for (const auto& [key, value, offset] : values) {
            std::memcpy(file.data() + offset, value.data(), value.size());
        }
        fmt::EncodeMeta(records, file.data() + meta_offset);
        fmt::EncodeTrailer(
            fmt::Trailer{
                .entry_count = static_cast<uint32_t>(records.size()),
                .bucket_id = id,
                .meta_offset = meta_offset,
                .meta_len = meta_len,
                .meta_crc = Crc32c(file.data() + meta_offset, meta_len)},
            file.data() + file.size() - fmt::kBlock);
        std::ofstream(dir_ + "/" + fmt::FileName(id), std::ios::binary)
            .write(file.data(), static_cast<std::streamsize>(file.size()));
    }

    std::map<std::string, ObjectInfo> ScanByKey() {
        std::map<std::string, ObjectInfo> by_key;
        auto all = Run(ScanAll(*engine_));
        for (auto& info : *all) by_key[info.key] = info;
        return by_key;
    }

    std::vector<std::string> Files() {
        std::vector<std::string> names;
        for (const auto& entry : std::filesystem::directory_iterator(dir_)) {
            names.push_back(entry.path().filename().string());
        }
        std::sort(names.begin(), names.end());
        return names;
    }

    std::string dir_;
    bool verify_reads_ = false;
    std::vector<Slice> fixed_buffers_;
    size_t max_open_files_ = 0;
    size_t worker_threads_ = 4;
    std::function<std::optional<uint64_t>()> free_disk_bytes_;
    uint64_t capacity_ = 1 << 20;
    double high_watermark_ = 1.0;
    double low_watermark_ = 1.0;
    uint64_t bucket_max_bytes_ = 0;  // 0: the engine's default
    EvictionOrder eviction_order_ = EvictionOrder::kFifo;
    unsigned sq_poll_idle_ms_ = 0;
    uint64_t expected_keys_ = 0;
    EvictionListener* listener_ = nullptr;
    // Reopen sets bucket_log_ as the observer. It outlives the engine.
    bool observe_ = false;
    BucketLog bucket_log_;
    std::chrono::system_clock::time_point now_ =
        std::chrono::system_clock::time_point{} + 1000h;
    std::unique_ptr<LocalEngine> engine_;
};

TEST_F(BucketEngineTest, OnePutIsOneFileWithTheExpectedLayout) {
    const std::string a(10, 'a'), b(5000, 'b');
    ASSERT_EQ(PutAll({{"a", a}, {"b", b}}),
              (std::vector<ErrorCode>{ErrorCode::OK, ErrorCode::OK}));
    auto files = Files();
    ASSERT_EQ(files.size(), 1u);
    EXPECT_EQ(files[0], fmt::FileName(1));
    // a and b each from a multiple of the unit, then the meta region and the
    // trailer one block each.
    const uint64_t unit = engine_->GetStats().zero_copy_alignment;
    const auto size = std::filesystem::file_size(dir_ + "/" + files[0]);
    EXPECT_EQ(size,
              fmt::AlignUp(fmt::AlignUp(10, unit) + fmt::AlignUp(5000, unit)) +
                  2 * fmt::kBlock);
    EXPECT_EQ(engine_->GetStats().disk_bytes, size);
    EXPECT_EQ(engine_->GetStats().used_bytes, 5010u);
    EXPECT_EQ(GetOne("b", 5000).second, b);
}

// The disk queue sees each request at its priority: a bucket body is one
// write, a value one read.
TEST_F(BucketEngineTest, DiskIoGoesThroughTheQueueAtItsPriority) {
    const std::string value(100000, 'p');
    std::vector<PutItem> items;
    items.push_back(PutItem{.key = "k"});
    items[0].value.push_back(
        Slice{const_cast<char*>(value.data()), value.size()});
    ASSERT_EQ(Run(Put(*engine_, std::move(items), Priority::kP1)).at(0),
              ErrorCode::OK);
    auto stats = engine_->GetStats();
    EXPECT_EQ(stats.priorities[1].started_ops, 1u);
    EXPECT_GE(stats.priorities[1].started_bytes, value.size());
    EXPECT_EQ(stats.priorities[0].started_ops, 0u);

    std::string out(value.size(), '\0');
    auto got =
        Run(Get(*engine_, {{.key = "k", .dest = Slice{out.data(), out.size()}}},
                Priority::kP2));
    ASSERT_EQ(got.at(0), ErrorCode::OK);
    EXPECT_EQ(out, value);
    stats = engine_->GetStats();
    EXPECT_GE(stats.priorities[2].started_ops, 1u);
    EXPECT_EQ(stats.priorities[2].queue_wait.count(),
              stats.priorities[2].started_ops);
    EXPECT_EQ(stats.disk_read_service.count(), stats.priorities[2].started_ops);
    EXPECT_EQ(stats.priorities[0].started_ops, 0u);
    // Nothing left queued or in flight.
    for (const auto& p : stats.priorities) {
        EXPECT_EQ(p.queued_ops, 0u);
        EXPECT_EQ(p.queued_bytes, 0u);
    }
    EXPECT_EQ(stats.disk_reads_in_flight, 0u);
    EXPECT_EQ(stats.disk_writes_in_flight, 0u);
}

// A bucket over kWriteChunkBytes is written in chunks, each an I/O of the
// disk queue: values straight from the caller's memory and copied ones, one
// of them larger than a chunk (split inside an iovec), all read back, and
// again after a reopen (recovery reads the trailer written after them).
TEST_F(BucketEngineTest, ABucketIsWrittenInChunks) {
    constexpr size_t kChunk = BucketLocalEngine::kWriteChunkBytes;
    capacity_ = 64 << 20;
    ASSERT_NO_FATAL_FAILURE(Reopen());
    const size_t unit = engine_->GetStats().zero_copy_alignment;
    // Aligned memory: values written straight.
    std::unique_ptr<char, decltype(&::free)> memory(
        static_cast<char*>(::aligned_alloc(4096, 16 << 20)), &::free);
    std::vector<std::pair<std::string, std::string>> values;
    std::vector<PutItem> items;
    size_t at = 0;
    auto add = [&](const std::string& key, size_t size, bool straight) {
        std::string v(size, '\0');
        for (size_t k = 0; k < size; ++k) {
            v[k] = static_cast<char>(k * 7 + key.size() * 13 + key.back());
        }
        char* p = memory.get() + at + (straight ? 0 : 1);  // odd: copied
        std::memcpy(p, v.data(), size);
        at += (size + 2 * unit) / unit * unit;
        PutItem item{.key = key};
        item.value.push_back(Slice{p, size});
        items.push_back(std::move(item));
        values.emplace_back(key, std::move(v));
    };
    add("big", kChunk + kChunk / 2 + 777, true);  // spans chunks
    for (int i = 0; i < 6; ++i) {
        add("s" + std::to_string(i), 420 * 1024 + i * 1000, i % 2 == 0);
    }
    const uint64_t before = engine_->GetStats().priorities[1].started_ops;
    auto results = Run(Put(*engine_, std::move(items), Priority::kP1));
    for (auto r : results) ASSERT_EQ(r, ErrorCode::OK);
    ASSERT_EQ(Files().size(), 1u);  // one bucket
    const auto stats = engine_->GetStats();
    const uint64_t body =
        std::filesystem::file_size(dir_ + "/" + Files()[0]) - fmt::kBlock;
    EXPECT_EQ(stats.priorities[1].started_ops - before,
              (body + kChunk - 1) / kChunk);
    EXPECT_GE(stats.priorities[1].started_ops - before, 3u);
    EXPECT_EQ(stats.disk_writes_in_flight, 0u);
    for (int round = 0; round < 2; ++round) {
        for (const auto& [key, value] : values) {
            EXPECT_EQ(GetOne(key, value.size()).second, value) << key;
        }
        Reopen();
    }
}

TEST_F(BucketEngineTest, ZeroWeightIsRefused) {
    auto engine = std::move(CreateLocalEngine("bucket").value());
    Options options;
    options.path = dir_ + "/other";
    options.capacity_bytes = capacity_;
    options.direct_io = false;
    options.priority_weights = {16, 0, 1};
    EXPECT_EQ(engine->Open(options, nullptr).error(),
              ErrorCode::INVALID_PARAMS);
}

TEST_F(BucketEngineTest, BucketsSplitByTtlAndKeyLimit) {
    Reopen(/*bucket_max_keys=*/2);
    std::vector<PutItem> items;
    const std::string v = "v";
    auto add = [&](std::string key, Ttl ttl) {
        PutItem item{.key = std::move(key), .ttl = ttl};
        item.value.push_back(Slice{const_cast<char*>(v.data()), 1});
        items.push_back(std::move(item));
    };
    add("a", kTtlAuto);
    add("b", 5min);
    add("c", kTtlAuto);
    add("d", kTtlAuto);
    auto results = Run(Put(*engine_, std::move(items)));
    EXPECT_EQ(results, std::vector<ErrorCode>(4, ErrorCode::OK));
    // ttl 0: {a, c} and {d}; 5 min: {b}.
    EXPECT_EQ(Files().size(), 3u);
}

TEST_F(BucketEngineTest, BucketsSplitByByteLimit) {
    bucket_max_bytes_ = 250;
    Reopen();
    const std::string v(100, 'v');
    // Two values fit under 250 bytes, the third opens the next bucket; a
    // value over the limit gets a bucket of its own.
    const std::string big(300, 'b');
    auto results = PutAll(
        {{"a", v}, {"b", v}, {"c", v}, {"d", v}, {"e", v}, {"big", big}});
    EXPECT_EQ(results, std::vector<ErrorCode>(6, ErrorCode::OK));
    EXPECT_EQ(Files().size(), 4u);  // {a, b}, {c, d}, {e}, {big}
    EXPECT_EQ(GetOne("big", 300), std::make_pair(ErrorCode::OK, big));
    EXPECT_EQ(engine_->GetBatchHint().preferred_bytes, 250u);
}

// The limits apply to buckets written from now on: those written under
// larger ones stay whole, and are read, recovered and evicted with the
// smaller ones (a host upgraded to halved limits).
TEST_F(BucketEngineTest, BucketsOfOtherLimitsLiveTogether) {
    NoticeLog log;
    listener_ = &log;
    capacity_ = 1000;
    const std::string v(100, 'v');
    // One bucket of 4 values under the old limit.
    Reopen(/*bucket_max_keys=*/4);
    ASSERT_EQ(PutAll({{"a", v}, {"b", v}, {"c", v}, {"d", v}}),
              std::vector<ErrorCode>(4, ErrorCode::OK));
    ASSERT_EQ(Files().size(), 1u);
    // Half the limit: the same put now makes two buckets, the old one
    // stays as it is.
    Reopen(/*bucket_max_keys=*/2);
    EXPECT_EQ(engine_->GetStats().object_count, 4u);
    ASSERT_EQ(PutAll({{"e", v}, {"f", v}, {"g", v}, {"h", v}}),
              std::vector<ErrorCode>(4, ErrorCode::OK));
    EXPECT_EQ(Files().size(), 3u);
    for (const char* key : {"a", "d", "e", "h"}) {
        EXPECT_EQ(GetOne(key, 100), std::make_pair(ErrorCode::OK, v)) << key;
    }
    // Used 800 of 1000. Two more buckets of 200 need 400: the oldest
    // bucket goes whole, all 4 of its values, and no smaller one.
    ASSERT_EQ(PutAll({{"i", v}, {"j", v}, {"k", v}, {"l", v}}),
              std::vector<ErrorCode>(4, ErrorCode::OK));
    auto evicted = log.keys();
    std::sort(evicted.begin(), evicted.end());
    EXPECT_EQ(evicted, (std::vector<std::string>{"a", "b", "c", "d"}));
    EXPECT_EQ(Files().size(), 4u);
    EXPECT_EQ(engine_->GetStats().used_bytes, 800u);
    // The next one to go is a small one, and one is enough: 2 values.
    ASSERT_EQ(PutAll({{"m", v}, {"n", v}, {"o", v}, {"p", v}}),
              std::vector<ErrorCode>(4, ErrorCode::OK));
    evicted = log.keys();
    std::sort(evicted.begin(), evicted.end());
    EXPECT_EQ(evicted,
              (std::vector<std::string>{"a", "b", "c", "d", "e", "f"}));
    EXPECT_EQ(engine_->GetStats().used_bytes, 1000u);
    EXPECT_EQ(GetOne("g", 100).first, ErrorCode::OK);
    EXPECT_EQ(GetOne("p", 100).first, ErrorCode::OK);
}

// Eviction starts above the high watermark and goes down to the low one.
TEST_F(BucketEngineTest, WatermarkEvictionGoesDownToTheLowOne) {
    NoticeLog log;
    listener_ = &log;
    capacity_ = 1000;
    high_watermark_ = 0.9;
    low_watermark_ = 0.75;
    Reopen(/*bucket_max_keys=*/1);
    const std::string v(100, 'v');
    for (int i = 0; i < 9; ++i) {
        ASSERT_EQ(PutAll({{"k" + std::to_string(i), v}})[0], ErrorCode::OK);
    }
    // 900 of 1000 is not above 0.9.
    EXPECT_TRUE(log.keys().empty());
    ASSERT_EQ(PutAll({{"k9", v}})[0], ErrorCode::OK);
    // 1000 is: down to at most 750, three buckets of 100.
    ASSERT_TRUE(WaitFor([&] { return engine_->GetStats().used_bytes <= 750; }));
    EXPECT_EQ(engine_->GetStats().used_bytes, 700u);
    EXPECT_EQ(log.keys(), (std::vector<std::string>{"k0", "k1", "k2"}));
    // A low watermark next to the high one takes one bucket at a time.
    low_watermark_ = 0.9;
    Reopen(/*bucket_max_keys=*/1);
    ASSERT_EQ(PutAll({{"n0", v}})[0], ErrorCode::OK);
    ASSERT_EQ(PutAll({{"n1", v}})[0], ErrorCode::OK);
    EXPECT_EQ(engine_->GetStats().used_bytes, 900u);
    ASSERT_EQ(PutAll({{"n2", v}})[0], ErrorCode::OK);
    ASSERT_TRUE(WaitFor([&] { return engine_->GetStats().used_bytes <= 900; }));
    EXPECT_EQ(engine_->GetStats().used_bytes, 900u);
    EXPECT_EQ(log.keys(), (std::vector<std::string>{"k0", "k1", "k2", "k3"}));
}

TEST_F(BucketEngineTest, RecoversValuesMetaAndProtection) {
    const std::string x(100, 'x'), y(200, 'y'), z(10, 'z');
    ASSERT_EQ(PutAll({{"x", x}}, kTtlAuto, "mx")[0], ErrorCode::OK);
    ASSERT_EQ(PutAll({{"y", y}}, 5min, "my")[0], ErrorCode::OK);
    ASSERT_EQ(PutAll({{"z", z}}, kTtlForever, "mz")[0], ErrorCode::OK);
    const auto written_at = now_;
    Reopen();
    auto by_key = ScanByKey();
    ASSERT_EQ(by_key.size(), 3u);
    EXPECT_EQ(by_key["x"].meta, "mx");
    EXPECT_EQ(by_key["y"].ttl, Ttl(5min));
    EXPECT_EQ(by_key["y"].protected_until, written_at + 5min);
    EXPECT_EQ(by_key["z"].ttl, kTtlForever);
    EXPECT_EQ(GetOne("y", 200).second, y);
    EXPECT_EQ(engine_->GetStats().forever_bytes, 10u);
    EXPECT_EQ(engine_->GetStats().used_bytes, 310u);
    // New buckets get ids after the recovered ones.
    ASSERT_EQ(PutAll({{"w", x}})[0], ErrorCode::OK);
    EXPECT_EQ(Files().back(), fmt::FileName(4));
}

TEST_F(BucketEngineTest, NewerBucketWinsOnRecovery) {
    const std::string v1(100, '1'), v2(100, '2'), other(100, 'o');
    // "other" keeps the first bucket alive after "k" is rewritten.
    ASSERT_EQ(PutAll({{"k", v1}, {"other", other}})[1], ErrorCode::OK);
    ASSERT_EQ(PutAll({{"k", v2}})[0], ErrorCode::OK);
    EXPECT_EQ(Files().size(), 2u);
    Reopen();
    EXPECT_EQ(GetOne("k", 100).second, v2);
    EXPECT_EQ(GetOne("other", 100).first, ErrorCode::OK);
    EXPECT_EQ(engine_->GetStats().used_bytes, 200u);
}

TEST_F(BucketEngineTest, EmptiedBucketFileIsRemoved) {
    const std::string v(100, 'v');
    ASSERT_EQ(PutAll({{"a", v}, {"b", v}})[0], ErrorCode::OK);
    ASSERT_EQ(Files().size(), 1u);
    Run(Delete(*engine_, {"a"}));
    EXPECT_EQ(Files().size(), 1u);
    Run(Delete(*engine_, {"b"}));
    // The unlink runs through the ring; let it finish.
    EXPECT_TRUE(WaitFor([&] { return Files().empty(); }));
    EXPECT_EQ(engine_->GetStats().disk_bytes, 0u);
}

TEST_F(BucketEngineTest, TornBucketIsDroppedOnOpen) {
    const std::string v(100, 'v');
    ASSERT_EQ(PutAll({{"good", v}})[0], ErrorCode::OK);
    engine_->Close();
    // A bucket whose write was cut short: right name, no valid trailer.
    const std::string torn = dir_ + "/" + fmt::FileName(7);
    {
        std::vector<char> junk(3 * fmt::kBlock, 'j');
        const int fd = ::open(torn.c_str(), O_CREAT | O_WRONLY, 0644);
        ASSERT_GE(fd, 0);
        ASSERT_EQ(::write(fd, junk.data(), junk.size()),
                  static_cast<ssize_t>(junk.size()));
        ::close(fd);
    }
    Reopen();
    EXPECT_FALSE(std::filesystem::exists(torn));
    EXPECT_EQ(ScanByKey().size(), 1u);
    EXPECT_EQ(GetOne("good", 100).second, v);
}

TEST_F(BucketEngineTest, OpenFailsWithoutDeletingWhenFilesCannotBeOpened) {
    // Out of file descriptors at Open is not a damaged bucket: Open fails,
    // and the files stay for the next Open.
    const std::string a(100, 'a'), b(100, 'b'), c(100, 'c');
    ASSERT_EQ(PutAll({{"a", a}})[0], ErrorCode::OK);
    ASSERT_EQ(PutAll({{"b", b}})[0], ErrorCode::OK);
    ASSERT_EQ(PutAll({{"c", c}})[0], ErrorCode::OK);
    engine_->Close();
    ASSERT_EQ(Files().size(), 3u);
    rlimit old{};
    ASSERT_EQ(::getrlimit(RLIMIT_NOFILE, &old), 0);
    {
        auto engine = std::move(CreateLocalEngine("bucket").value());
        // Room for the two rings (the IO thread's and the reclaim
        // thread's) and nothing more: no bucket file opens.
        int probe = ::open("/dev/null", O_RDONLY);
        ASSERT_GE(probe, 0);
        ::close(probe);
        rlimit low = old;
        low.rlim_cur = static_cast<rlim_t>(probe + 2);
        ASSERT_EQ(::setrlimit(RLIMIT_NOFILE, &low), 0);
        Options options;
        options.path = dir_;
        options.capacity_bytes = 1 << 20;
        auto opened = engine->Open(options, nullptr);
        ASSERT_EQ(::setrlimit(RLIMIT_NOFILE, &old), 0);
        ASSERT_FALSE(opened.has_value());
        EXPECT_EQ(opened.error(), ErrorCode::FILE_OPEN_FAIL);
    }
    EXPECT_EQ(Files().size(), 3u);
    Reopen();
    EXPECT_EQ(GetOne("a", 100).second, a);
    EXPECT_EQ(GetOne("c", 100).second, c);
}

TEST_F(BucketEngineTest, WorksWithoutWorkerThreads) {
    // The workers' tasks then run on the IO thread (and at Open, on the
    // caller's).
    worker_threads_ = 0;
    verify_reads_ = true;
    Reopen(/*bucket_max_keys=*/2);
    std::vector<std::pair<std::string, std::string>> values;
    for (int i = 0; i < 5; ++i) {
        values.emplace_back("k" + std::to_string(i),
                            std::string(3000 + i, static_cast<char>('a' + i)));
    }
    for (auto r : PutAll(values)) ASSERT_EQ(r, ErrorCode::OK);
    Reopen(2);
    for (const auto& [key, value] : values) {
        EXPECT_EQ(GetOne(key, value.size()).second, value);
    }
    EXPECT_EQ(Files().size(), 3u);
}

TEST_F(BucketEngineTest, OpensManyBucketsInWindows) {
    // More buckets than one window of parallel meta reads at Open, with a
    // key written again in a later bucket: the later one wins.
    Reopen(/*bucket_max_keys=*/1);
    std::vector<std::pair<std::string, std::string>> values;
    for (int i = 0; i < 700; ++i) {
        values.emplace_back("k" + std::to_string(i), "v" + std::to_string(i));
    }
    values.emplace_back("k3", "later");
    for (auto r : PutAll(values)) ASSERT_EQ(r, ErrorCode::OK);
    Reopen(1);
    EXPECT_EQ(ScanByKey().size(), 700u);
    EXPECT_EQ(GetOne("k3", 5).second, "later");
    EXPECT_EQ(GetOne("k699", 4).second, "v699");
}

TEST_F(BucketEngineTest, KeepsAtMostMaxOpenFilesOpen) {
    // Least recently read files are closed, and opened again when read.
    max_open_files_ = 2;
    Reopen();
    std::vector<std::string> values;
    for (int i = 0; i < 6; ++i) {
        values.emplace_back(5000, static_cast<char>('a' + i));
        ASSERT_EQ(PutAll({{"k" + std::to_string(i), values[i]}})[0],
                  ErrorCode::OK);
        EXPECT_LE(engine_->GetStats().open_files, 2u);
    }
    EXPECT_EQ(engine_->GetStats().file_count, 6u);
    for (int round = 0; round < 2; ++round) {
        for (int i = 0; i < 6; ++i) {
            EXPECT_EQ(GetOne("k" + std::to_string(i), 5000).second, values[i]);
            EXPECT_LE(engine_->GetStats().open_files, 2u);
        }
    }
    // Many reads of closed files at once, several of the same file.
    std::vector<std::string> buffers(12, std::string(5000, '\0'));
    std::vector<GetItem> items;
    for (int i = 0; i < 12; ++i) {
        items.push_back(GetItem{.key = "k" + std::to_string(i % 6),
                                .dest = {buffers[i].data(), 5000}});
    }
    for (auto r : Run(Get(*engine_, std::move(items)))) {
        EXPECT_EQ(r, ErrorCode::OK);
    }
    for (int i = 0; i < 12; ++i) EXPECT_EQ(buffers[i], values[i % 6]);
    EXPECT_LE(engine_->GetStats().open_files, 2u);
    // Deleting a key whose file is closed removes the file.
    ASSERT_EQ(Run(Delete(*engine_, {"k0"})).at(0), ErrorCode::OK);
    EXPECT_TRUE(WaitFor([&] { return Files().size() == 5; }));
    // Open keeps only the newest files open.
    Reopen();
    EXPECT_EQ(engine_->GetStats().open_files, 2u);
    for (int i = 1; i < 6; ++i) {
        EXPECT_EQ(GetOne("k" + std::to_string(i), 5000).second, values[i]);
    }
}

TEST_F(BucketEngineTest, KeepsTheFileSystemFromFilling) {
    // A file system of fixed size that others may fill: free space is what
    // our files and theirs leave.
    constexpr uint64_t kFile = 3 * fmt::kBlock;
    uint64_t others = 0;
    const uint64_t fs_size =
        BucketLocalEngine::kMinFreeDiskBytes + 2 * kFile + 100;
    free_disk_bytes_ = [this, &others, fs_size]() -> std::optional<uint64_t> {
        uint64_t ours = 0;
        for (const auto& e : std::filesystem::directory_iterator(dir_)) {
            ours += std::filesystem::file_size(e.path());
        }
        const uint64_t used = ours + others;
        return used >= fs_size ? 0 : fs_size - used;
    };
    Reopen();
    const std::string a(100, 'a'), b(100, 'b'), c(100, 'c');
    ASSERT_EQ(PutAll({{"a", a}})[0], ErrorCode::OK);
    ASSERT_EQ(PutAll({{"b", b}})[0], ErrorCode::OK);
    // No room for a third file: the oldest goes.
    ASSERT_EQ(PutAll({{"c", c}})[0], ErrorCode::OK);
    EXPECT_EQ(GetOne("a", 100).first, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(GetOne("b", 100).second, b);
    EXPECT_EQ(GetOne("c", 100).second, c);
    EXPECT_EQ(Files().size(), 2u);
    EXPECT_GT(engine_->GetStats().free_disk_bytes, 0u);
    // Others fill it: evicting all our files would not make room, so the
    // put is refused and nothing is evicted.
    others = fs_size;
    EXPECT_EQ(PutAll({{"d", a}})[0], ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_EQ(GetOne("b", 100).second, b);
    others = 0;
    ASSERT_EQ(PutAll({{"e", a}})[0], ErrorCode::OK);
    EXPECT_EQ(GetOne("e", 100).second, a);
}

TEST_F(BucketEngineTest, CountsCopiesOfUnalignedMemory) {
    capacity_ = 8 << 20;
    Reopen();
    const uint64_t align = engine_->GetStats().zero_copy_alignment;
    ASSERT_GT(align, 0u);
    ASSERT_LE(align, fmt::kBlock);
    void* raw = nullptr;
    ASSERT_EQ(::posix_memalign(&raw, fmt::kBlock, 1 << 20), 0);
    std::unique_ptr<char, decltype(&std::free)> memory(static_cast<char*>(raw),
                                                       &std::free);
    char* base = memory.get();
    constexpr size_t kSize = 3 * 4096 + 100;
    for (size_t k = 0; k < 2 * kSize; ++k) base[k] = static_cast<char>(k * 13);
    auto put = [&](const std::string& key, char* src) {
        PutItem item{.key = key};
        item.value.push_back(Slice{src, kSize});
        std::vector<PutItem> items;
        items.push_back(std::move(item));
        return Run(Put(*engine_, std::move(items))).at(0);
    };
    ASSERT_EQ(put("aligned", base + align), ErrorCode::OK);
    EXPECT_EQ(engine_->GetStats().unaligned_write_bytes, 0u);
    ASSERT_EQ(put("odd", base + 1), ErrorCode::OK);
    EXPECT_EQ(engine_->GetStats().unaligned_write_bytes, kSize);
    char* dest = base + 512 * 1024;
    auto get = [&](const std::string& key, char* to) {
        auto results =
            Run(Get(*engine_, {{.key = key, .dest = Slice{to, kSize}}}));
        return results.at(0);
    };
    ASSERT_EQ(get("aligned", dest + align), ErrorCode::OK);
    EXPECT_EQ(std::string(dest + align, kSize),
              std::string(base + align, kSize));
    EXPECT_EQ(engine_->GetStats().unaligned_read_bytes, 0u);
    ASSERT_EQ(get("odd", dest + 1), ErrorCode::OK);
    EXPECT_EQ(std::string(dest + 1, kSize), std::string(base + 1, kSize));
    EXPECT_EQ(engine_->GetStats().unaligned_read_bytes, kSize);
}

TEST_F(BucketEngineTest, DamagedValueReadsAsMissing) {
    const std::string v(100, 'v'), good(100, 'g');
    ASSERT_EQ(PutAll({{"k", v}})[0], ErrorCode::OK);
    ASSERT_EQ(PutAll({{"good", good}})[0], ErrorCode::OK);
    engine_->Close();
    {
        const std::string path = dir_ + "/" + Files().at(0);
        const int fd = ::open(path.c_str(), O_WRONLY);
        ASSERT_GE(fd, 0);
        ASSERT_EQ(::pwrite(fd, "X", 1, 10), 1);
        ::close(fd);
    }
    verify_reads_ = true;
    Reopen();
    // The meta is intact, so the key is listed, but its value is not
    // handed out, and it is dropped once found bad.
    EXPECT_EQ(ScanByKey().size(), 2u);
    EXPECT_EQ(GetOne("k", 100).first, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(engine_->GetStats().corrupt_values, 1u);
    EXPECT_EQ(ScanByKey().size(), 1u);
    EXPECT_EQ(GetOne("good", 100).second, good);
}

TEST_F(BucketEngineTest, DamagedValueIsNotCheckedByDefault) {
    const std::string v(100, 'v');
    ASSERT_EQ(PutAll({{"k", v}})[0], ErrorCode::OK);
    engine_->Close();
    {
        const std::string path = dir_ + "/" + Files().at(0);
        const int fd = ::open(path.c_str(), O_WRONLY);
        ASSERT_GE(fd, 0);
        ASSERT_EQ(::pwrite(fd, "X", 1, 10), 1);
        ::close(fd);
    }
    Reopen();
    // Without verify_reads the value is read as stored.
    auto [result, value] = GetOne("k", 100);
    EXPECT_EQ(result, ErrorCode::OK);
    EXPECT_EQ(value[10], 'X');
}

TEST_F(BucketEngineTest, WritesFromAlignedMemoryInManyIovecs) {
    // 600 values of 1.5 blocks from block-aligned memory: each is written
    // from the caller's memory plus a staged last block, 1200 iovecs in all,
    // more than one writev takes.
    constexpr size_t kKeys = 600, kSize = 6144;
    capacity_ = 8 << 20;
    Reopen(/*bucket_max_keys=*/kKeys);
    void* raw = nullptr;
    ASSERT_EQ(::posix_memalign(&raw, fmt::kBlock, kKeys * 8192), 0);
    std::unique_ptr<char, decltype(&std::free)> memory(static_cast<char*>(raw),
                                                       &std::free);
    std::vector<PutItem> items;
    for (size_t i = 0; i < kKeys; ++i) {
        char* p = memory.get() + i * 8192;
        std::memset(p, static_cast<int>('a' + i % 26), kSize);
        p[kSize - 1] = static_cast<char>(i);
        PutItem item{.key = "k" + std::to_string(i)};
        item.value.push_back(Slice{p, kSize});
        items.push_back(std::move(item));
    }
    for (auto r : Run(Put(*engine_, std::move(items)))) {
        ASSERT_EQ(r, ErrorCode::OK);
    }
    ASSERT_EQ(Files().size(), 1u);
    verify_reads_ = true;
    Reopen(kKeys);
    for (size_t i : {size_t{0}, size_t{299}, kKeys - 1}) {
        auto [result, value] = GetOne("k" + std::to_string(i), kSize);
        ASSERT_EQ(result, ErrorCode::OK) << i;
        EXPECT_EQ(value, std::string(memory.get() + i * 8192, kSize)) << i;
    }
}

TEST_F(BucketEngineTest, ReadsAndWritesInFixedBuffers) {
    // Values read into registered memory: a value of whole blocks by
    // read_fixed, one smaller than a block through the registered block
    // pool, one ending in a partial block by one readv (no registered form).
    // One value lies outside it and one straddles its end, and take the
    // ordinary path.
    constexpr size_t kArena = 1 << 20;
    void* raw = nullptr;
    ASSERT_EQ(::posix_memalign(&raw, fmt::kBlock, 2 * kArena), 0);
    std::unique_ptr<char, decltype(&std::free)> memory(static_cast<char*>(raw),
                                                       &std::free);
    char* arena = memory.get();
    char* outside = arena + kArena;
    fixed_buffers_ = {Slice{arena, kArena}};
    capacity_ = 8 << 20;
    Reopen();
    struct Case {
        std::string key;
        char* src;
        size_t size;
    };
    const std::vector<Case> cases = {{"small", arena, 100},
                                     {"block", arena + 8192, 4096},
                                     {"odd", arena + 16384, 4096 * 3 + 7},
                                     {"outside", outside, 5000},
                                     {"straddle", arena + kArena - 4096, 8192}};
    std::vector<PutItem> items;
    for (size_t c = 0; c < cases.size(); ++c) {
        for (size_t k = 0; k < cases[c].size; ++k) {
            cases[c].src[k] = static_cast<char>(c * 31 + k * 7);
        }
        PutItem item{.key = cases[c].key};
        item.value.push_back(Slice{cases[c].src, cases[c].size});
        items.push_back(std::move(item));
    }
    for (auto r : Run(Put(*engine_, std::move(items)))) {
        ASSERT_EQ(r, ErrorCode::OK);
    }
    std::vector<std::string> expected;
    for (const auto& c : cases) expected.emplace_back(c.src, c.size);
    // Read back into the arena, after clearing it, and into plain memory.
    std::memset(arena, 0, kArena);
    char* dest = arena + 512 * 1024;
    for (size_t c = 0; c < cases.size(); ++c) {
        std::memset(dest, 0, 16384);
        auto results = Run(
            Get(*engine_,
                {{.key = cases[c].key, .dest = Slice{dest, cases[c].size}}}));
        ASSERT_EQ(results.at(0), ErrorCode::OK) << cases[c].key;
        EXPECT_EQ(std::string(dest, cases[c].size), expected[c])
            << cases[c].key;
        EXPECT_EQ(GetOne(cases[c].key, cases[c].size).second, expected[c]);
    }
    // And after a restart, from what is on disk.
    fixed_buffers_ = {Slice{arena, kArena}};
    Reopen();
    for (size_t c = 0; c < cases.size(); ++c) {
        EXPECT_EQ(GetOne(cases[c].key, cases[c].size).second, expected[c]);
    }
}

TEST_F(BucketEngineTest, BadFixedBufferFailsOpen) {
    engine_->Close();
    engine_ = std::move(CreateLocalEngine("bucket").value());
    Options options;
    options.path = dir_;
    options.capacity_bytes = 1 << 20;
    options.fixed_buffers = {Slice{nullptr, 4096}};
    EXPECT_EQ(engine_->Open(options, nullptr).error(),
              ErrorCode::INVALID_PARAMS);
}

TEST_F(BucketEngineTest, DiskLimitEvictsWholeBuckets) {
    // A 100-byte value makes a 3-block file: value, meta, trailer.
    constexpr uint64_t kFile = 3 * fmt::kBlock;
    Reopen(500, /*disk_bytes_limit=*/2 * kFile + 100);
    const std::string v(100, 'v');
    ASSERT_EQ(PutAll({{"a", v}})[0], ErrorCode::OK);
    ASSERT_EQ(PutAll({{"b", v}})[0], ErrorCode::OK);
    // Values use 300 of 1 MiB capacity, but a third file would pass the
    // disk limit: the oldest bucket goes.
    ASSERT_EQ(PutAll({{"c", v}})[0], ErrorCode::OK);
    EXPECT_EQ(GetOne("a", 100).first, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(GetOne("b", 100).first, ErrorCode::OK);
    EXPECT_EQ(GetOne("c", 100).first, ErrorCode::OK);
    EXPECT_LE(engine_->GetStats().disk_bytes, 2 * kFile + 100);
}

TEST_F(BucketEngineTest, LruOrdersRecoveredBucketsByWriteTime) {
    constexpr uint64_t kFile = 3 * fmt::kBlock;
    eviction_order_ = EvictionOrder::kLru;
    Reopen(500, /*disk_bytes_limit=*/2 * kFile + 100);
    const std::string v(100, 'v');
    // "a" gets the older bucket id but the later write time.
    now_ += 10s;
    ASSERT_EQ(PutAll({{"a", v}})[0], ErrorCode::OK);
    now_ -= 10s;
    ASSERT_EQ(PutAll({{"b", v}})[0], ErrorCode::OK);
    now_ += 20s;
    Reopen(500, 2 * kFile + 100);
    // Reads before the restart are not known: the earliest write goes.
    ASSERT_EQ(PutAll({{"c", v}})[0], ErrorCode::OK);
    now_ += 1s;
    EXPECT_EQ(GetOne("b", 100).first, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(GetOne("a", 100).first, ErrorCode::OK);
    // Read after "c" was written: "c" is now the least recently used.
    now_ += 1s;
    ASSERT_EQ(PutAll({{"d", v}})[0], ErrorCode::OK);
    EXPECT_EQ(GetOne("c", 100).first, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(GetOne("a", 100).first, ErrorCode::OK);
    EXPECT_EQ(GetOne("d", 100).first, ErrorCode::OK);
}

// A cross-tier read the local engine did not see moves a bucket to the minute it
// happened in, not to the newest: kLru then evicts the buckets read before
// that minute first.
TEST_F(BucketEngineTest, LruMovesABucketToTheMinuteOfAnAccessItDidNotSee) {
    constexpr uint64_t kFile = 3 * fmt::kBlock;
    NoticeLog log;
    listener_ = &log;
    eviction_order_ = EvictionOrder::kLru;
    Reopen(500, /*disk_bytes_limit=*/3 * kFile + 100);
    const std::string v(100, 'v');
    const auto start = now_;
    ASSERT_EQ(PutAll({{"a", v}})[0], ErrorCode::OK);
    now_ += 1min;
    ASSERT_EQ(PutAll({{"b", v}})[0], ErrorCode::OK);
    now_ += 1min;
    ASSERT_EQ(PutAll({{"c", v}})[0], ErrorCode::OK);
    now_ += 1min;
    // "a" read in the minute "b" was written: after "b", before "c".
    EXPECT_TRUE(RaiseAccess("a", start + 1min + 30s));
    // Not later than the minute it is ordered by, or no such key: nothing.
    EXPECT_FALSE(RaiseAccess("c", start + 2min + 59s));
    EXPECT_FALSE(RaiseAccess("a", start + 1min));
    EXPECT_FALSE(RaiseAccess("x", now_));
    ASSERT_EQ(PutAll({{"d", v}})[0], ErrorCode::OK);
    ASSERT_EQ(PutAll({{"e", v}})[0], ErrorCode::OK);
    ASSERT_EQ(PutAll({{"f", v}})[0], ErrorCode::OK);
    EXPECT_EQ(log.keys(), (std::vector<std::string>{"b", "a", "c"}));
}

TEST_F(BucketEngineTest, FifoIgnoresAccessesItDidNotSee) {
    constexpr uint64_t kFile = 3 * fmt::kBlock;
    NoticeLog log;
    listener_ = &log;
    Reopen(500, /*disk_bytes_limit=*/2 * kFile + 100);
    const std::string v(100, 'v');
    ASSERT_EQ(PutAll({{"a", v}})[0], ErrorCode::OK);
    now_ += 1min;
    ASSERT_EQ(PutAll({{"b", v}})[0], ErrorCode::OK);
    now_ += 1min;
    EXPECT_FALSE(RaiseAccess("a", now_));
    ASSERT_EQ(PutAll({{"c", v}})[0], ErrorCode::OK);
    EXPECT_EQ(log.keys(), std::vector<std::string>{"a"});
}

// kLru keeps the reads of a bucket across a restart through the access
// file, which Close writes: the bucket read last is not the first to go.
TEST_F(BucketEngineTest, LruKeepsReadsAcrossARestart) {
    constexpr uint64_t kFile = 3 * fmt::kBlock;
    NoticeLog log;
    listener_ = &log;
    eviction_order_ = EvictionOrder::kLru;
    Reopen(500, /*disk_bytes_limit=*/2 * kFile + 100);
    const std::string v(100, 'v');
    ASSERT_EQ(PutAll({{"a", v}})[0], ErrorCode::OK);
    now_ += 1min;
    ASSERT_EQ(PutAll({{"b", v}})[0], ErrorCode::OK);
    now_ += 1min;
    ASSERT_EQ(GetOne("a", 100).first, ErrorCode::OK);
    Reopen(500, 2 * kFile + 100);
    EXPECT_EQ(engine_->GetStats().access_file_recovered_buckets, 1u);
    now_ += 1min;
    ASSERT_EQ(PutAll({{"c", v}})[0], ErrorCode::OK);
    EXPECT_EQ(log.keys(), std::vector<std::string>{"b"});
    EXPECT_EQ(GetOne("a", 100).first, ErrorCode::OK);
}

// The newest access file damaged (a write cut short): the one before is
// used; both damaged, the write times, as without the file.
TEST_F(BucketEngineTest, ADamagedAccessFileFallsBackToTheOneBefore) {
    constexpr uint64_t kFile = 3 * fmt::kBlock;
    NoticeLog log;
    listener_ = &log;
    eviction_order_ = EvictionOrder::kLru;
    auto reopen = [&] { Reopen(500, 3 * kFile + 100); };
    reopen();
    const std::string v(100, 'v');
    ASSERT_EQ(PutAll({{"a", v}})[0], ErrorCode::OK);
    now_ += 1min;
    ASSERT_EQ(PutAll({{"b", v}})[0], ErrorCode::OK);
    now_ += 1min;
    ASSERT_EQ(PutAll({{"c", v}})[0], ErrorCode::OK);
    now_ += 1min;
    ASSERT_EQ(GetOne("a", 100).first, ErrorCode::OK);
    ASSERT_TRUE(WriteAccessFile());  // "a" read
    now_ += 1min;
    ASSERT_EQ(GetOne("b", 100).first, ErrorCode::OK);
    engine_->Close();  // "a" and "b" read
    auto newest = NewestAccessFile();
    ASSERT_TRUE(newest.has_value());
    EXPECT_EQ(engine_->GetStats().access_file_writes, 2u);
    DamageAccessFile(newest->seq);
    reopen();
    // Order: b (written 1 min in), c, a (read 3 min in).
    EXPECT_EQ(engine_->GetStats().access_file_recovered_buckets, 1u);
    now_ += 1min;
    ASSERT_EQ(PutAll({{"d", v}})[0], ErrorCode::OK);
    EXPECT_EQ(log.keys(), std::vector<std::string>{"b"});
    // Both damaged: by write time, "a" first.
    engine_->Close();
    newest = NewestAccessFile();
    ASSERT_TRUE(newest.has_value());
    DamageAccessFile(newest->seq);
    DamageAccessFile(newest->seq - 1);
    reopen();
    EXPECT_EQ(engine_->GetStats().access_file_recovered_buckets, 0u);
    ASSERT_EQ(PutAll({{"e", v}})[0], ErrorCode::OK);
    EXPECT_EQ(log.keys(), (std::vector<std::string>{"b", "a"}));
}

// One record per bucket that may be evicted, its latest access; an evicted
// bucket's record goes, and the one moved into its place still follows its
// own bucket.
TEST_F(BucketEngineTest, AccessFileHasEachLiveBucketsLatestAccess) {
    constexpr uint64_t kFile = 3 * fmt::kBlock;
    NoticeLog log;
    listener_ = &log;
    eviction_order_ = EvictionOrder::kLru;
    Reopen(500, /*disk_bytes_limit=*/2 * kFile + 100);
    const std::string v(100, 'v');
    ASSERT_EQ(PutAll({{"a", v}})[0], ErrorCode::OK);  // bucket 1
    now_ += 1min;
    ASSERT_EQ(PutAll({{"b", v}})[0], ErrorCode::OK);  // bucket 2
    now_ += 1min;
    ASSERT_EQ(PutAll({{"c", v}})[0], ErrorCode::OK);  // bucket 3, 1 goes
    ASSERT_EQ(log.keys(), std::vector<std::string>{"a"});
    now_ += 1min;
    ASSERT_EQ(GetOne("b", 100).first, ErrorCode::OK);
    const uint32_t read_s = access_file::ToSeconds(now_);
    ASSERT_TRUE(WriteAccessFile());
    auto newest = NewestAccessFile();
    ASSERT_TRUE(newest.has_value());
    std::map<uint64_t, uint32_t> by_id;
    for (const auto& r : newest->records) by_id[r.bucket_id] = r.access_s;
    EXPECT_EQ(by_id.size(), 2u);
    EXPECT_EQ(by_id.count(1), 0u);
    EXPECT_EQ(by_id.at(2), read_s);
    EXPECT_EQ(by_id.at(3), read_s - 60);
}

TEST_F(BucketEngineTest, FifoWritesNoAccessFile) {
    const std::string v(100, 'v');
    ASSERT_EQ(PutAll({{"a", v}})[0], ErrorCode::OK);
    ASSERT_EQ(GetOne("a", 100).first, ErrorCode::OK);
    EXPECT_FALSE(WriteAccessFile());
    Reopen();
    for (const auto& name : Files()) {
        EXPECT_EQ(name.rfind("access.", 0), std::string::npos) << name;
    }
}

// kLru by watermark notices in groups, a bucket each, and lets the listener
// keep a bucket accessed after the wave's boundary (here, each wave fits one
// notice: the next bucket to go): moved to that access, the eviction goes on
// behind it.
TEST_F(BucketEngineTest, LruLetsTheListenerKeepABucketAccessedAfterTheNextOne) {
    GroupLog log;
    log.hot["k1"] = std::chrono::minutes(2);
    listener_ = &log;
    eviction_order_ = EvictionOrder::kLru;
    capacity_ = 1000;
    high_watermark_ = 0.9;
    low_watermark_ = 0.75;
    Reopen(/*bucket_max_keys=*/1);
    EXPECT_EQ(engine_->GetStats().evict_front_age_s, -1);
    EXPECT_EQ(engine_->GetStats().evict_min_idle_s, -1);
    const std::string v(100, 'v');
    const auto start = now_;
    for (int i = 0; i < 9; ++i) {
        ASSERT_EQ(PutAll({{"k" + std::to_string(i), v}})[0], ErrorCode::OK);
        now_ += 1min;
    }
    now_ = start + 18min;
    ASSERT_EQ(PutAll({{"k9", v}})[0], ErrorCode::OK);
    ASSERT_TRUE(WaitFor([&] { return engine_->GetStats().used_bytes <= 750; }));
    // k0..k2 asked; the next is k3, written at +3 min: a bucket accessed
    // after +4 min may be kept, 14 min ago. k1 is (2 min ago), and k3
    // goes instead.
    const auto calls = log.calls();
    ASSERT_EQ(calls.size(), 2u);
    EXPECT_TRUE(calls[0].groups);
    EXPECT_EQ(calls[0].sizes, (std::vector<uint32_t>{1, 1, 1}));
    EXPECT_EQ(calls[0].min_idle, std::chrono::minutes(14));
    EXPECT_EQ(calls[1].sizes, (std::vector<uint32_t>{1}));
    EXPECT_EQ(calls[1].min_idle, std::chrono::minutes(13));
    EXPECT_EQ(log.evicted(), (std::vector<std::string>{"k0", "k2", "k3"}));
    EXPECT_EQ(engine_->GetStats().used_bytes, 700u);
    EXPECT_EQ(engine_->GetStats().evict_kept_buckets, 1u);
    EXPECT_EQ(engine_->GetStats().evict_kept_bytes, 100u);
    // The front is k4 now, written in the minute from +4 min: its end was
    // 13 min ago.
    EXPECT_EQ(engine_->GetStats().evict_front_age_s, 13 * 60);
    EXPECT_EQ(engine_->GetStats().evict_min_idle_s, 13 * 60);
    // Still there (a scan: a read would move it to now).
    EXPECT_EQ(ScanByKey().count("k1"), 1u);
    // k1 now goes after k4..k8 (written by +8 min), before k9.
    log.hot.clear();
    for (int i = 10; i < 16; ++i) {
        ASSERT_EQ(PutAll({{"k" + std::to_string(i), v}})[0], ErrorCode::OK);
        ASSERT_TRUE(
            WaitFor([&] { return engine_->GetStats().used_bytes <= 900; }));
    }
    auto evicted = log.evicted();
    ASSERT_GE(evicted.size(), 9u);
    EXPECT_EQ(
        std::vector<std::string>(evicted.begin() + 3, evicted.begin() + 9),
        (std::vector<std::string>{"k4", "k5", "k6", "k7", "k8", "k1"}));
}

// Reads of a bucket the listener kept count from the keep on, and apart
// the first read of each value after each keep; reads of other buckets,
// misses, and a reopened engine's do not.
TEST_F(BucketEngineTest, ReadsOfAKeptBucketCountFromTheKeep) {
    GroupLog log;
    log.hot["k1"] = std::chrono::milliseconds(0);  // kept whenever asked
    listener_ = &log;
    eviction_order_ = EvictionOrder::kLru;
    capacity_ = 1000;
    high_watermark_ = 0.9;
    low_watermark_ = 0.75;
    Reopen(/*bucket_max_keys=*/1);
    const std::string v(100, 'v');
    int next = 0;
    // A bucket a minute until the listener kept k1 `times` times.
    auto put_until_kept = [&](uint64_t times) {
        for (int i = 0; i < 40; ++i) {
            if (engine_->GetStats().evict_kept_buckets >= times) break;
            ASSERT_EQ(PutAll({{"k" + std::to_string(next++), v}})[0],
                      ErrorCode::OK);
            ASSERT_TRUE(
                WaitFor([&] { return engine_->GetStats().used_bytes <= 900; }));
            now_ += 1min;
        }
        ASSERT_EQ(engine_->GetStats().evict_kept_buckets, times);
    };
    ASSERT_NO_FATAL_FAILURE(put_until_kept(1));
    // The first wave (k9 in): k0 and k2 asked with k1, and evicted.
    EXPECT_EQ(engine_->GetStats().evict_kept_reads, 0u);
    EXPECT_EQ(engine_->GetStats().evict_kept_first_reads, 0u);
    EXPECT_EQ(GetOne("k1", 100).first, ErrorCode::OK);
    EXPECT_EQ(GetOne("k1", 100).first, ErrorCode::OK);
    EXPECT_EQ(GetOne("k9", 100).first, ErrorCode::OK);  // never kept
    EXPECT_EQ(GetOne("k0", 100).first, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(engine_->GetStats().evict_kept_reads, 2u);
    EXPECT_EQ(engine_->GetStats().evict_kept_first_reads, 1u);

    // Kept again once the others in front of it went: its next read is
    // the first since then.
    ASSERT_NO_FATAL_FAILURE(put_until_kept(2));
    EXPECT_EQ(engine_->GetStats().evict_kept_reads, 2u);
    EXPECT_EQ(GetOne("k1", 100).first, ErrorCode::OK);
    EXPECT_EQ(engine_->GetStats().evict_kept_reads, 3u);
    EXPECT_EQ(engine_->GetStats().evict_kept_first_reads, 2u);

    // Not persisted: reopened, k1 counts only once kept again.
    Reopen(/*bucket_max_keys=*/1);
    EXPECT_EQ(GetOne("k1", 100).first, ErrorCode::OK);
    EXPECT_EQ(engine_->GetStats().evict_kept_reads, 0u);
    EXPECT_EQ(engine_->GetStats().evict_kept_first_reads, 0u);
}

// A put waiting for room asks to keep nothing; kFifo notices without
// groups.
TEST_F(BucketEngineTest, PutsWaitingAndFifoLetTheListenerKeepNothing) {
    constexpr uint64_t kFile = 3 * fmt::kBlock;
    GroupLog log;
    log.keep_all = true;
    listener_ = &log;
    eviction_order_ = EvictionOrder::kLru;
    Reopen(500, /*disk_bytes_limit=*/2 * kFile + 100);
    const std::string v(100, 'v');
    ASSERT_EQ(PutAll({{"a", v}})[0], ErrorCode::OK);
    ASSERT_EQ(PutAll({{"b", v}})[0], ErrorCode::OK);
    ASSERT_EQ(PutAll({{"c", v}})[0], ErrorCode::OK);
    auto calls = log.calls();
    ASSERT_EQ(calls.size(), 1u);
    EXPECT_TRUE(calls[0].groups);
    EXPECT_EQ(calls[0].min_idle, std::chrono::milliseconds(0));
    EXPECT_EQ(log.evicted(), std::vector<std::string>{"a"});
    EXPECT_EQ(engine_->GetStats().evict_min_idle_s, 0);

    GroupLog fifo;
    fifo.keep_all = true;
    listener_ = &fifo;
    eviction_order_ = EvictionOrder::kFifo;
    Reopen(500, 2 * kFile + 100);
    ASSERT_EQ(PutAll({{"d", v}})[0], ErrorCode::OK);
    calls = fifo.calls();
    ASSERT_EQ(calls.size(), 1u);
    EXPECT_FALSE(calls[0].groups);
    EXPECT_EQ(engine_->GetStats().evict_min_idle_s, -1);
}

// A listener that keeps everything: once a wave kept kKeptPerWave times
// what it set out to evict, the rest of it asks to keep nothing.
TEST_F(BucketEngineTest, AWaveStopsLettingTheListenerKeepOnceItKeptTooMuch) {
    static_assert(BucketLocalEngine::kKeptPerWave == 2.0);
    GroupLog log;
    log.keep_all = true;
    listener_ = &log;
    eviction_order_ = EvictionOrder::kLru;
    capacity_ = 1000;
    high_watermark_ = 0.9;
    low_watermark_ = 0.75;
    Reopen(/*bucket_max_keys=*/1);
    const std::string v(100, 'v');
    for (int i = 0; i < 10; ++i) {
        ASSERT_EQ(PutAll({{"k" + std::to_string(i), v}})[0], ErrorCode::OK);
        now_ += 1min;
    }
    ASSERT_TRUE(WaitFor([&] { return engine_->GetStats().used_bytes <= 750; }));
    // The wave set out to evict 250 bytes: it may keep 500. k0..k2 kept
    // (300), then k3..k5 (600), and k6..k8 go.
    const auto calls = log.calls();
    ASSERT_EQ(calls.size(), 3u);
    EXPECT_GT(calls[0].min_idle, std::chrono::milliseconds(0));
    EXPECT_GT(calls[1].min_idle, std::chrono::milliseconds(0));
    EXPECT_EQ(calls[2].min_idle, std::chrono::milliseconds(0));
    EXPECT_EQ(log.evicted(), (std::vector<std::string>{"k6", "k7", "k8"}));
    const auto stats = engine_->GetStats();
    EXPECT_EQ(stats.evict_kept_buckets, 6u);
    EXPECT_EQ(stats.evict_unconditional_waves, 1u);
    EXPECT_EQ(stats.evict_min_idle_s, 0);
    for (const char* key : {"k0", "k1", "k2", "k3", "k4", "k5"}) {
        EXPECT_EQ(GetOne(key, 100).first, ErrorCode::OK) << key;
    }
}

// A wave longer than a notice (a bucket of kEvictChunkKeys keys each): the
// listener may keep only a bucket accessed after the wave's boundary, the
// first bucket the whole wave would not take, not after the next one to go.
// One accessed in between goes at once: kept, it would only be asked again
// later in the wave.
TEST_F(BucketEngineTest, ABucketIsKeptOnlyIfAccessedAfterTheWavesBoundary) {
    constexpr size_t kKeys = BucketLocalEngine::kEvictChunkKeys;
    GroupLog log;
    log.hot["b0_0"] = 3min;   // after the boundary: kept
    log.hot["b1_0"] = 16min;  // after the next bucket, before the boundary
    listener_ = &log;
    eviction_order_ = EvictionOrder::kLru;
    capacity_ = 10 * kKeys;  // ten buckets of kKeys 1-byte values
    high_watermark_ = 0.9;
    low_watermark_ = 0.6;
    Reopen(/*bucket_max_keys=*/kKeys);
    const std::string v = "v";
    auto bucket = [&](int b) {
        std::vector<std::pair<std::string, std::string>> values;
        for (size_t i = 0; i < kKeys; ++i) {
            values.emplace_back(
                "b" + std::to_string(b) + "_" + std::to_string(i), v);
        }
        for (auto r : PutAll(values)) ASSERT_EQ(r, ErrorCode::OK);
    };
    const auto start = now_;
    for (int b = 0; b < 9; ++b) {
        bucket(b);
        now_ += 1min;
    }
    now_ = start + 20min;
    bucket(9);  // over the high watermark: 4 buckets to go
    ASSERT_TRUE(WaitFor([&] {
        return engine_->GetStats().used_bytes <= 6 * kKeys &&
               log.calls().size() == 5;
    }));
    // A bucket a notice. The first: b0, with b1..b3 still to go after it,
    // so the boundary is b4 (written at +4 min): kept if accessed after +5
    // min, 15 min ago. b0 (3 min ago) is. Then b1..b4 go, b5 being the
    // boundary (one more to go for b0 kept): 14 min. b1, 16 min ago, goes
    // when first asked (the next bucket would have let it stay: 17 min).
    const auto calls = log.calls();
    ASSERT_EQ(calls.size(), 5u);
    const std::vector<std::chrono::milliseconds> min_idle = {
        15min, 14min, 14min, 14min, 14min};
    for (size_t i = 0; i < calls.size(); ++i) {
        EXPECT_EQ(calls[i].sizes, std::vector<uint32_t>{kKeys}) << i;
        EXPECT_EQ(calls[i].min_idle, min_idle[i]) << i;
    }
    const auto evicted = log.evicted();
    ASSERT_EQ(evicted.size(), 4 * kKeys);
    for (int b = 1; b <= 4; ++b) {
        EXPECT_EQ(evicted[(b - 1) * kKeys], "b" + std::to_string(b) + "_0");
    }
    const auto stats = engine_->GetStats();
    EXPECT_EQ(stats.evict_kept_buckets, 1u);
    EXPECT_EQ(stats.evict_unconditional_waves, 0u);
    EXPECT_EQ(stats.evict_min_idle_s, 14 * 60);
    EXPECT_EQ(stats.evict_front_age_s, 14 * 60);
    EXPECT_EQ(stats.evict_boundary_short, 0u);
    EXPECT_EQ(ScanByKey().count("b0_0"), 1u);
}

// The boundary is looked for at most kBoundaryLookahead buckets past a
// notice's: further, the furthest one seen bounds what may be kept.
TEST_F(BucketEngineTest, TheBoundaryIsLookedForSoFarOnly) {
    constexpr size_t kKeys = BucketLocalEngine::kEvictChunkKeys;
    static_assert(BucketLocalEngine::kBoundaryLookahead == 1024);
    GroupLog log;
    listener_ = &log;
    eviction_order_ = EvictionOrder::kLru;
    capacity_ = 2200;
    high_watermark_ = 0.98;  // 2156
    low_watermark_ = 0.05;   // 110
    Reopen(/*bucket_max_keys=*/kKeys);
    const std::string v = "v";
    // b0: one bucket of kKeys values; then buckets of one value each (a ttl
    // apiece: a bucket each), 10 at +1 min, 1020 at +2, 100 at +3.
    std::vector<std::pair<std::string, std::string>> b0;
    for (size_t i = 0; i < kKeys; ++i)
        b0.emplace_back("b0_" + std::to_string(i), v);
    for (auto r : PutAll(b0)) ASSERT_EQ(r, ErrorCode::OK);
    const auto start = now_;
    int next = 0;
    auto singles = [&](int n) {
        std::vector<PutItem> items;
        for (int i = 0; i < n; ++i, ++next) {
            PutItem item{.key = "s" + std::to_string(next),
                         .ttl = std::chrono::milliseconds(next + 1)};
            item.value.push_back(Slice{const_cast<char*>(v.data()), 1});
            items.push_back(std::move(item));
        }
        for (auto r : Run(Put(*engine_, std::move(items)))) {
            ASSERT_EQ(r, ErrorCode::OK);
        }
    };
    now_ = start + 1min;
    singles(10);
    now_ = start + 2min;
    singles(1020);
    now_ = start + 3min;
    singles(100);
    ASSERT_TRUE(WaitFor(
        [&] { return engine_->GetStats().used_bytes == kKeys + 1130; }));
    ASSERT_EQ(log.calls().size(), 0u);
    now_ = start + 10min;
    ASSERT_EQ(PutAll({{"t", std::string(10, 't')}})[0], ErrorCode::OK);
    // The whole wave (the listener is this test's): three notices.
    ASSERT_TRUE(WaitFor([&] {
        return engine_->GetStats().used_bytes <= 110 && log.calls().size() == 3;
    }));
    // 2164 - 110 to go: b0 and 1030 singles, so the boundary is the first of
    // those at +3 min. The first notice (b0) looks 1024 past it, to the
    // 1014th of +2 min: kept if accessed after +3 min, 7 min ago (the
    // boundary would say 6, the next bucket 8). The second (1024 singles)
    // and the third (the 6 left) find the boundary: 6 min.
    const auto calls = log.calls();
    ASSERT_EQ(calls.size(), 3u);
    EXPECT_EQ(calls[0].sizes, std::vector<uint32_t>{kKeys});
    EXPECT_EQ(calls[0].min_idle, 7min);
    EXPECT_EQ(calls[1].sizes.size(), kKeys);
    EXPECT_EQ(calls[1].min_idle, 6min);
    EXPECT_EQ(calls[2].sizes.size(), 6u);
    EXPECT_EQ(calls[2].min_idle, 6min);
    EXPECT_EQ(engine_->GetStats().evict_boundary_short, 1u);
}

TEST_F(BucketEngineTest, NoticeHasOnlyTheBucketsLiveKeys) {
    // Two buckets of 4 blocks each; a third passes the limit.
    NoticeLog log;
    listener_ = &log;
    Reopen(500, /*disk_bytes_limit=*/8 * fmt::kBlock + 100);
    const std::string v(100, 'v');
    ASSERT_EQ(PutAll({{"a", v}, {"b", v}})[0], ErrorCode::OK);
    ASSERT_EQ(PutAll({{"a", v}, {"c", v}})[0], ErrorCode::OK);
    ASSERT_EQ(PutAll({{"d", v}, {"e", v}})[0], ErrorCode::OK);
    // The first bucket went. Its meta lists "a" and "b", but "a" was
    // written again: only "b" is noticed, and "a" still reads.
    EXPECT_EQ(log.keys(), std::vector<std::string>{"b"});
    EXPECT_EQ(GetOne("b", 100).first, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(GetOne("a", 100).first, ErrorCode::OK);
    EXPECT_EQ(engine_->GetStats().object_count, 4u);
}

TEST_F(BucketEngineTest, EvictedEntriesArePurged) {
    constexpr int kKeys = 300;
    Reopen(/*bucket_max_keys=*/kKeys);
    const std::string v(1000, 'v');
    // 300 KB each in 1 MiB: the fourth bucket evicts the first.
    for (const char* prefix : {"a", "b", "c", "d"}) {
        std::vector<std::pair<std::string, std::string>> values;
        for (int i = 0; i < kKeys; ++i) {
            values.emplace_back(prefix + std::to_string(i), v);
        }
        ASSERT_EQ(PutAll(values)[0], ErrorCode::OK);
    }
    // More than one round's worth of stale entries, all gone once idle.
    ASSERT_TRUE(WaitFor(
        [&] { return engine_->GetStats().unpurged_evicted_keys == 0; }));
    const Stats stats = engine_->GetStats();
    EXPECT_EQ(stats.object_count, 3u * kKeys);
    EXPECT_EQ(stats.evicted_values, 1u * kKeys);
    EXPECT_EQ(ScanByKey().size(), 3u * kKeys);
    EXPECT_EQ(GetOne("a0", 1000).first, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(GetOne("b0", 1000).first, ErrorCode::OK);
}

TEST_F(BucketEngineTest, BucketWithUnreadableMetaIsEvictedUnnoticed) {
    NoticeLog log;
    listener_ = &log;
    Reopen(500, /*disk_bytes_limit=*/8 * fmt::kBlock + 100);
    // A block each, whatever the unit.
    const std::string v(fmt::kBlock, 'v');
    ASSERT_EQ(PutAll({{"a", v}, {"b", v}})[0], ErrorCode::OK);
    {
        // Damages the first bucket's meta region (block 2), after Open.
        const std::string path = dir_ + "/" + Files().at(0);
        const int fd = ::open(path.c_str(), O_WRONLY);
        ASSERT_GE(fd, 0);
        ASSERT_EQ(::pwrite(fd, "X", 1, 2 * fmt::kBlock + 10), 1);
        ::close(fd);
    }
    ASSERT_EQ(PutAll({{"c", v}, {"d", v}})[0], ErrorCode::OK);
    ASSERT_EQ(PutAll({{"e", v}, {"f", v}})[0], ErrorCode::OK);
    // Its keys could not be read, so none were noticed; they are gone all
    // the same, and their entries go when met.
    EXPECT_TRUE(log.keys().empty());
    EXPECT_EQ(engine_->GetStats().read_errors, 1u);
    EXPECT_EQ(engine_->GetStats().unpurged_evicted_keys, 2u);
    EXPECT_EQ(engine_->GetStats().object_count, 4u);
    EXPECT_EQ(GetOne("a", v.size()).first, ErrorCode::OBJECT_NOT_FOUND);
    // Stats are published at the end of the IO thread's round, after the
    // callback of the get.
    EXPECT_TRUE(WaitFor(
        [&] { return engine_->GetStats().unpurged_evicted_keys == 1; }));
    EXPECT_EQ(ScanByKey().size(), 4u);
}

TEST_F(BucketEngineTest, ScanNeverReportsAValueAfterItsNotice) {
    // Scan batches and eviction notices both come off the reclaim thread,
    // in one order: a value is not handed to a scan after its notice, and
    // a scan waiting for next() holds no eviction back.
    struct Log : EvictionListener {
        std::mutex mutex;
        uint64_t seq = 0;
        std::map<std::string, uint64_t> scanned, noticed;
        void OnEvicting(std::vector<ObjectInfo> items,
                        EvictDone done) override {
            {
                std::lock_guard lock(mutex);
                for (auto& item : items) noticed[item.key] = ++seq;
            }
            done(ErrorCode::OK);
        }
    } log;
    listener_ = &log;
    Reopen(/*bucket_max_keys=*/200);
    const std::string v(100, 'v');
    auto put = [&](const std::string& prefix, int buckets) {
        for (int b = 0; b < buckets; ++b) {
            std::vector<std::pair<std::string, std::string>> values;
            for (int i = 0; i < 200; ++i) {
                values.emplace_back(prefix + std::to_string(b * 200 + i), v);
            }
            for (auto r : PutAll(values)) ASSERT_EQ(r, ErrorCode::OK);
        }
    };
    put("a", 15);  // 300 KB of 1 MiB
    ScanNext next;
    std::optional<ErrorCode> result;
    size_t batches = 0;
    auto finished = [&] {
        std::lock_guard lock(log.mutex);
        return result.has_value();
    };
    engine_->SubmitScan(
        [&](std::vector<ObjectInfo> batch, ScanNext n) {
            std::lock_guard lock(log.mutex);
            for (auto& info : batch) log.scanned[info.key] = ++log.seq;
            ++batches;
            next = std::move(n);
        },
        [&](ErrorCode code) {
            std::lock_guard lock(log.mutex);
            result = code;
        });
    auto take_next = [&] {
        std::lock_guard lock(log.mutex);
        return std::exchange(next, nullptr);
    };
    ASSERT_TRUE(WaitFor([&] {
        std::lock_guard lock(log.mutex);
        return batches == 1;
    }));
    // 1 MiB more while the scan waits: every "a" bucket is evicted.
    put("b", 52);
    for (size_t n = 1; !finished(); ++n) {
        if (auto next_batch = take_next()) next_batch(true);
        ASSERT_TRUE(WaitFor([&] {
            std::lock_guard lock(log.mutex);
            return batches > n || result.has_value();
        }));
    }
    std::lock_guard lock(log.mutex);
    EXPECT_EQ(result, ErrorCode::OK);
    size_t both = 0;
    for (int i = 0; i < 15 * 200; ++i) {
        const std::string key = "a" + std::to_string(i);
        auto scanned = log.scanned.find(key);
        auto noticed = log.noticed.find(key);
        ASSERT_TRUE(noticed != log.noticed.end()) << key;
        if (scanned != log.scanned.end()) {
            EXPECT_LT(scanned->second, noticed->second) << key;
            ++both;
        }
    }
    // The first batch went out before the evictions; the rest of "a" was
    // dropped from the scan once noticed. "b" came after the scan started.
    EXPECT_GE(both, 1024u);
    EXPECT_LT(both, 15u * 200);
    for (const auto& [key, seq] : log.scanned) EXPECT_EQ(key[0], 'a');
}

TEST_F(BucketEngineTest, ReportsIoThreadRoundsAndGetQueueWait) {
    const std::string v(100, 'v');
    ASSERT_EQ(PutAll({{"a", v}})[0], ErrorCode::OK);
    for (int i = 0; i < 5; ++i) {
        ASSERT_EQ(GetOne("a", 100).first, ErrorCode::OK);
    }
    ASSERT_EQ(GetOne("absent", 100).first, ErrorCode::OBJECT_NOT_FOUND);
    // Rounds are published as they end, after the callbacks they run.
    ASSERT_TRUE(WaitFor(
        [&] { return engine_->GetStats().get_queue_wait.count() == 6; }));
    const Stats stats = engine_->GetStats();
    const auto& rounds = stats.io_rounds;
    // At least: the put, its write's ops, and each get and its read.
    EXPECT_GE(rounds.count(), 12u);
    EXPECT_GT(rounds.sum_ns, 0u);
    EXPECT_LE(rounds.max_ns, rounds.sum_ns);
    EXPECT_EQ(stats.io_completions_ns + stats.io_requests_ns +
                  stats.io_install_ns + stats.io_purge_ns + stats.io_submit_ns,
              rounds.sum_ns);
    EXPECT_GT(stats.get_queue_wait.sum_ns, 0u);
}

TEST_F(BucketEngineTest, BigBucketGoesIntoTheIndexOverRounds) {
    // More keys than one round puts in the index: the put reports OK once
    // all are in, and reads in between see either nothing or the value.
    constexpr int kKeys = 1000;
    Reopen(/*bucket_max_keys=*/kKeys);
    std::vector<std::pair<std::string, std::string>> values;
    for (int i = 0; i < kKeys; ++i) {
        values.emplace_back("k" + std::to_string(i), std::string(64, 'v'));
    }
    for (auto r : PutAll(values)) ASSERT_EQ(r, ErrorCode::OK);
    const Stats stats = engine_->GetStats();
    EXPECT_EQ(stats.object_count, static_cast<uint64_t>(kKeys));
    EXPECT_EQ(stats.used_bytes, kKeys * 64u);
    EXPECT_GT(stats.io_install_ns, 0u);
    EXPECT_EQ(GetOne("k999", 64).first, ErrorCode::OK);
    // A rewrite of all of them: the old bucket empties while the new one
    // goes in, and is removed once it has.
    for (auto r : PutAll(values)) ASSERT_EQ(r, ErrorCode::OK);
    EXPECT_EQ(engine_->GetStats().used_bytes, kKeys * 64u);
    EXPECT_EQ(engine_->GetStats().file_count, 1u);
}

TEST_F(BucketEngineTest, DeleteDuringInstallWins) {
    constexpr int kKeys = 2000;
    Reopen(/*bucket_max_keys=*/kKeys);
    std::vector<PutItem> items;
    std::vector<std::string> keep;
    const std::string v(64, 'v');
    for (int i = 0; i < kKeys; ++i) {
        PutItem item{
            .key = "k" + std::to_string(i), .meta = "", .ttl = kTtlAuto};
        item.value.push_back(Slice{const_cast<char*>(v.data()), v.size()});
        items.push_back(std::move(item));
    }
    // Submitted right after the put, the delete of its last key comes
    // before that key goes in, or after: either way it is gone at the end.
    std::mutex mutex;
    std::condition_variable cv;
    int done = 0;
    engine_->SubmitPut(std::move(items), Priority::kP1,
                       [&](std::vector<ErrorCode> results) {
                           for (auto r : results) EXPECT_EQ(r, ErrorCode::OK);
                           std::lock_guard lock(mutex);
                           ++done;
                           cv.notify_all();
                       });
    engine_->SubmitDelete({"k1999"}, [&](std::vector<ErrorCode>) {
        std::lock_guard lock(mutex);
        ++done;
        cv.notify_all();
    });
    std::unique_lock lock(mutex);
    ASSERT_TRUE(cv.wait_for(lock, 10s, [&] { return done == 2; }));
    lock.unlock();
    EXPECT_EQ(GetOne("k1999", 64).first, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(GetOne("k1998", 64).first, ErrorCode::OK);
    EXPECT_EQ(engine_->GetStats().object_count, kKeys - 1u);
}

TEST_F(BucketEngineTest, WorksWithAKernelThreadSubmitting) {
    sq_poll_idle_ms_ = 10;
    constexpr uint64_t kFile = 3 * fmt::kBlock;
    Reopen(500, /*disk_bytes_limit=*/2 * kFile + 100);
    const std::string v(100, 'v');
    ASSERT_EQ(PutAll({{"a", v}})[0], ErrorCode::OK);
    ASSERT_EQ(PutAll({{"b", v}})[0], ErrorCode::OK);
    ASSERT_EQ(PutAll({{"c", v}})[0], ErrorCode::OK);  // evicts "a"
    EXPECT_EQ(GetOne("a", 100).first, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(GetOne("b", 100).second, v);
    // Past the idle time the kernel thread sleeps; submitting wakes it.
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(GetOne("c", 100).second, v);
    Reopen(500, 2 * kFile + 100);
    EXPECT_EQ(GetOne("b", 100).second, v);
    EXPECT_EQ(ScanByKey().size(), 2u);
}

TEST_F(BucketEngineTest, IndexIsSizedForExpectedKeysAndKeepsItsSize) {
    expected_keys_ = 10'000;
    Reopen(/*bucket_max_keys=*/100);
    const uint64_t buckets = engine_->GetStats().index_buckets;
    EXPECT_GE(buckets, 10'000u);
    // Filling to the expected count does not rehash it, nor does emptying
    // it and filling it again.
    const std::string v(16, 'v');
    for (int round = 0; round < 2; ++round) {
        std::vector<std::string> keys;
        for (int b = 0; b < 100; ++b) {
            std::vector<std::pair<std::string, std::string>> values;
            for (int i = 0; i < 100; ++i) {
                keys.push_back("k" + std::to_string(b * 100 + i));
                values.emplace_back(keys.back(), v);
            }
            for (auto r : PutAll(values)) ASSERT_EQ(r, ErrorCode::OK);
        }
        EXPECT_EQ(engine_->GetStats().object_count, 10'000u);
        EXPECT_EQ(engine_->GetStats().index_buckets, buckets);
        for (size_t i = 0; i < keys.size(); i += 1000) {
            std::vector<std::string> some(keys.begin() + i,
                                          keys.begin() + i + 1000);
            Run(Delete(*engine_, std::move(some)));
        }
        EXPECT_EQ(engine_->GetStats().object_count, 0u);
        EXPECT_EQ(engine_->GetStats().index_buckets, buckets);
    }
}

TEST_F(BucketEngineTest, RefusedNoticesBackOff) {
    // A listener that refuses at once, as one does while the master is
    // unreachable, is not called in a loop: the engine waits 100, 200,
    // 400 ms... between notices. Puts that need room fail meanwhile.
    struct Refuser : EvictionListener {
        std::atomic<int> calls{0};
        std::atomic<bool> accept{false};
        void OnEvicting(std::vector<ObjectInfo>, EvictDone done) override {
            ++calls;
            done(accept ? ErrorCode::OK : ErrorCode::RPC_FAIL);
        }
    } listener;
    listener_ = &listener;
    capacity_ = 300 * 1024;
    Reopen();
    const std::string v(100 * 1024, 'v');
    for (const char* key : {"a", "b", "c"}) {
        ASSERT_EQ(PutAll({{key, v}})[0], ErrorCode::OK);
    }
    EXPECT_EQ(PutAll({{"d", v}})[0], ErrorCode::NO_AVAILABLE_HANDLE);
    const auto start = std::chrono::steady_clock::now();
    while (std::chrono::steady_clock::now() - start < 650ms) {
        EXPECT_EQ(PutAll({{"d", v}})[0], ErrorCode::NO_AVAILABLE_HANDLE);
        std::this_thread::sleep_for(5ms);
    }
    // At 0, 100, 300 and 700 ms at most; without the backoff, one per put.
    EXPECT_LE(listener.calls.load(), 4);
    EXPECT_GE(listener.calls.load(), 2);
    EXPECT_EQ(GetOne("a", v.size()).first, ErrorCode::OK);
    // The master is back: the next try after the backoff goes through.
    listener.accept = true;
    EXPECT_TRUE(
        WaitFor([&] { return PutAll({{"d", v}})[0] == ErrorCode::OK; }));
    EXPECT_EQ(GetOne("a", v.size()).first, ErrorCode::OBJECT_NOT_FOUND);
}

TEST_F(BucketEngineTest, DiskLimitCountsReplacedValues) {
    constexpr uint64_t kFile = 3 * fmt::kBlock;
    Reopen(500, /*disk_bytes_limit=*/2 * kFile);
    const std::string v(fmt::kBlock, 'v');  // a block each, whatever the unit
    // One bucket with "a" and "b" (4 blocks), then "a" rewritten (3 blocks):
    // the first file still holds "b", so both files stay.
    ASSERT_EQ(PutAll({{"a", v}, {"b", v}})[0], ErrorCode::OK);
    EXPECT_EQ(engine_->GetStats().disk_bytes, 4 * fmt::kBlock);
    EXPECT_EQ(PutAll({{"a", v}})[0], ErrorCode::OK);
    // 7 blocks would pass the 6-block limit, so the first bucket went,
    // taking "b" with it.
    EXPECT_EQ(GetOne("b", v.size()).first, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(GetOne("a", v.size()).first, ErrorCode::OK);
    EXPECT_EQ(engine_->GetStats().disk_bytes, kFile);
}

TEST_F(BucketEngineTest, BucketLargerThanDiskLimitIsRejected) {
    Reopen(500, /*disk_bytes_limit=*/2 * fmt::kBlock);
    const std::string v(100, 'v');
    EXPECT_EQ(PutAll({{"a", v}})[0], ErrorCode::NO_AVAILABLE_HANDLE);
}

TEST_F(BucketEngineTest, RecoveredValuesAreIdleFromTheirWrite) {
    const std::string v(100, 'v');
    ASSERT_EQ(PutAll({{"a", v}, {"b", v}})[0], ErrorCode::OK);
    Reopen();
    auto by_key = ScanByKey();
    EXPECT_EQ(by_key["a"].last_access,
              std::chrono::system_clock::time_point::min());
    now_ += 5s;
    ASSERT_EQ(GetOne("a", 100).first, ErrorCode::OK);
    by_key = ScanByKey();
    EXPECT_EQ(by_key["a"].last_access, now_);
    EXPECT_TRUE(by_key["a"].read_since_write);
    // "b" not read since: its idle seconds from its write, 5 s before.
    EXPECT_EQ(by_key["b"].written, now_ - 5s);
    EvictionIdleSummary summary;
    summary.Add(by_key["a"], now_ + 7s);
    summary.Add(by_key["b"], now_ + 7s);
    EXPECT_EQ(summary.known_keys, 2u);
    EXPECT_EQ(summary.idle_sum_s, 7 + 12);
    EXPECT_EQ(summary.idle_max_s, 12);
    EXPECT_EQ(summary.no_access_record_keys, 0u);
    EXPECT_EQ(summary.never_read_keys, 0u);  // not known for "b"
    // Neither known (an engine without write times): left out.
    ObjectInfo unknown{.key = "c"};
    summary.Add(unknown, now_);
    EXPECT_EQ(summary.known_keys, 2u);
    EXPECT_EQ(summary.no_access_record_keys, 1u);
}

// Values start at multiples of the medium's direct I/O alignment, packed:
// a size that is a multiple of it leaves no gap.
TEST_F(BucketEngineTest, ValuesArePackedAtTheDirectIoAlignment) {
    const uint64_t unit = engine_->GetStats().zero_copy_alignment;
    ASSERT_GT(unit, 0u);
    const std::string a(3 * unit, 'a'), b(unit + 100, 'b'), c(2 * unit, 'c');
    ASSERT_EQ(PutAll({{"a", a}, {"b", b}, {"c", c}}),
              (std::vector<ErrorCode>(3, ErrorCode::OK)));
    engine_->Close();
    std::map<std::string, uint64_t> offset;
    for (const auto& record : FileRecords(Files().at(0))) {
        offset[record.key] = record.offset;
    }
    EXPECT_EQ(offset["a"], 0u);
    EXPECT_EQ(offset["b"], 3 * unit);
    EXPECT_EQ(offset["c"], 3 * unit + 2 * unit);  // b padded to the unit
    Reopen();
    EXPECT_EQ(GetOne("b", b.size()).second, b);
}

// An aligned value is written straight, its last partial block too: what
// follows it in memory pads it on disk and is never read back.
TEST_F(BucketEngineTest, AlignedValueIsWrittenStraightTailIncluded) {
    const uint64_t unit = engine_->GetStats().zero_copy_alignment;
    void* raw = nullptr;
    ASSERT_EQ(::posix_memalign(&raw, fmt::kBlock, 4 * fmt::kBlock), 0);
    std::unique_ptr<char, decltype(&std::free)> memory(static_cast<char*>(raw),
                                                       &std::free);
    char* base = memory.get();
    std::memset(base, 'x', 4 * fmt::kBlock);  // what follows the value
    const size_t size = unit + 7;
    std::memset(base, 'v', size);
    PutItem item{.key = "k"};
    item.value.push_back(Slice{base, size});
    std::vector<PutItem> items;
    items.push_back(std::move(item));
    ASSERT_EQ(Run(Put(*engine_, std::move(items))).at(0), ErrorCode::OK);
    EXPECT_EQ(engine_->GetStats().unaligned_write_bytes, 0u);
    EXPECT_EQ(GetOne("k", size).second, std::string(size, 'v'));
    EXPECT_EQ(GetOne("k", 2 * size).second, std::string(size, 'v'));
}

// A destination aligned and at least ReadCapacity long gets the blocks
// around the value, the value at an offset; one just as long as the value
// gets it at its start.
TEST_F(BucketEngineTest, LongAlignedDestGetsTheValueInPlace) {
    const uint64_t unit = engine_->GetStats().zero_copy_alignment;
    std::string value(3 * unit + 123, '\0');
    for (size_t k = 0; k < value.size(); ++k) value[k] = char(k * 7);
    ASSERT_EQ(PutAll({{"pad", std::string(100, 'p')}, {"k", value}}),
              (std::vector<ErrorCode>(2, ErrorCode::OK)));
    const uint64_t capacity = engine_->ReadCapacity(value.size());
    EXPECT_GE(capacity, fmt::AlignUp(value.size(), unit));
    void* raw = nullptr;
    ASSERT_EQ(::posix_memalign(&raw, fmt::kBlock, capacity), 0);
    std::unique_ptr<char, decltype(&std::free)> dest(static_cast<char*>(raw),
                                                     &std::free);
    for (uint64_t length : {capacity, uint64_t{value.size()}}) {
        auto got =
            Run(GetItems(*engine_,
                         {{.key = "k", .dest = Slice{dest.get(), length}}}))
                .at(0);
        ASSERT_EQ(got.result, ErrorCode::OK);
        ASSERT_EQ(got.value.size, value.size());
        char* at = static_cast<char*>(got.value.ptr);
        EXPECT_GE(at, dest.get());
        EXPECT_LE(at + value.size(), dest.get() + length);
        EXPECT_EQ(std::string(at, value.size()), value);
        if (length == value.size()) EXPECT_EQ(at, dest.get());
    }
    EXPECT_EQ(engine_->GetStats().unaligned_read_bytes, 0u);
}

// A destination aligned and just as long as a value that ends in a partial
// block: one disk read, the whole blocks into it and the last one into a
// staging block (readv), and nothing written past the value.
TEST_F(BucketEngineTest, AValueEndingInAPartialBlockIsOneRead) {
    const uint64_t unit = engine_->GetStats().zero_copy_alignment;
    ASSERT_GT(unit, 0u);
    std::string value(3 * unit + 123, '\0');
    for (size_t k = 0; k < value.size(); ++k) value[k] = char(k * 5 + 1);
    const std::string small(100, 's');
    ASSERT_EQ(PutAll({{"k", value}, {"small", small}}),
              (std::vector<ErrorCode>(2, ErrorCode::OK)));
    void* raw = nullptr;
    ASSERT_EQ(::posix_memalign(&raw, fmt::kBlock, value.size() + fmt::kBlock),
              0);
    std::unique_ptr<char, decltype(&std::free)> memory(static_cast<char*>(raw),
                                                       &std::free);
    for (const auto& [key, expected] :
         {std::pair{"k", value}, std::pair{"small", small}}) {
        std::memset(memory.get(), 'g', value.size() + fmt::kBlock);
        const auto before = engine_->GetStats();
        auto got =
            Run(GetItems(*engine_,
                         {{.key = key,
                           .dest = Slice{memory.get(), expected.size()}}}))
                .at(0);
        ASSERT_EQ(got.result, ErrorCode::OK) << key;
        EXPECT_EQ(got.value.ptr, memory.get()) << key;
        EXPECT_EQ(std::string(memory.get(), expected.size()), expected) << key;
        EXPECT_EQ(std::string(memory.get() + expected.size(), fmt::kBlock),
                  std::string(fmt::kBlock, 'g'))
            << key;
        const auto after = engine_->GetStats();
        EXPECT_EQ(
            after.disk_read_service.count() - before.disk_read_service.count(),
            1u)
            << key;
        EXPECT_EQ(
            after.priorities[0].started_ops - before.priorities[0].started_ops,
            1u)
            << key;
        EXPECT_EQ(after.unaligned_read_bytes, before.unaligned_read_bytes)
            << key;
    }
}

TEST_F(BucketEngineTest, ZeroCopyAlignmentIsTheStatsOne) {
    EXPECT_GT(engine_->ZeroCopyAlignment(), 0u);
    EXPECT_EQ(engine_->ZeroCopyAlignment(),
              engine_->GetStats().zero_copy_alignment);
    EXPECT_EQ(engine_->ReadCapacity(1), 2 * engine_->ZeroCopyAlignment());
}

// Where statx does not tell the direct I/O alignment (before Linux 6.1: prod's
// 5.15), it is found by reading: the smallest a read takes, here what statx
// says where it does, and a read at it works.
TEST_F(BucketEngineTest, TheDirectReadAlignmentIsFoundByReading) {
    const size_t a = detail::ProbeDirectReadAlignment(dir_);
    if (a == 0) GTEST_SKIP() << dir_ << " takes no direct read";
    EXPECT_TRUE(a == 512 || a == 1024 || a == 2048 || a == fmt::kBlock) << a;
    EXPECT_FALSE(std::filesystem::exists(dir_ + "/.dio_read_probe"));
    // The engine's alignment, from statx or else the same probe.
    EXPECT_EQ(a, engine_->ZeroCopyAlignment());
    // A read of `a` bytes at offset `a`, into memory aligned to `a` only.
    const std::string path = dir_ + "/probe_check";
    {
        std::ofstream out(path, std::ios::binary);
        out << std::string(2 * fmt::kBlock, 'x');
    }
    {
        const int fd = ::open(path.c_str(), O_RDWR);
        ASSERT_GE(fd, 0);
        ASSERT_EQ(::fdatasync(fd), 0);
        ::close(fd);
    }
    const int fd = ::open(path.c_str(), O_RDONLY | O_DIRECT);
    ASSERT_GE(fd, 0);
    void* raw = nullptr;
    ASSERT_EQ(::posix_memalign(&raw, fmt::kBlock, 2 * fmt::kBlock), 0);
    std::unique_ptr<char, decltype(&std::free)> memory(static_cast<char*>(raw),
                                                       &std::free);
    char* at = memory.get() + a % fmt::kBlock;
    EXPECT_EQ(::pread(fd, at, a, a), static_cast<ssize_t>(a));
    EXPECT_EQ(std::string(at, a), std::string(a, 'x'));
    if (a > 512) {
        // Half of it does not do.
        EXPECT_LT(::pread(fd, memory.get() + a / 2, a / 2, a / 2), 0);
    }
    ::close(fd);
}

// A value off any block boundary (a file from another layout) reads right
// into every kind of destination.
TEST_F(BucketEngineTest, ValueAtAnyOffsetReads) {
    engine_->Close();
    std::string value(5000, '\0');
    for (size_t k = 0; k < value.size(); ++k) value[k] = char(k * 11 + 3);
    WriteBucketFile(7, {{"k", value, 100}, {"j", "jj", 6000}});
    Reopen();
    EXPECT_EQ(GetOne("j", 2).second, "jj");
    void* raw = nullptr;
    const uint64_t capacity = engine_->ReadCapacity(value.size());
    ASSERT_EQ(::posix_memalign(&raw, fmt::kBlock, capacity + fmt::kBlock), 0);
    std::unique_ptr<char, decltype(&std::free)> memory(static_cast<char*>(raw),
                                                       &std::free);
    for (auto [to, length] :
         {std::pair{memory.get(), capacity},        // window
          std::pair{memory.get(), uint64_t{5000}},  // staged: off a block
          std::pair{memory.get() + 1, uint64_t{5000}}}) {  // not aligned
        auto got =
            Run(GetItems(*engine_, {{.key = "k", .dest = Slice{to, length}}}))
                .at(0);
        ASSERT_EQ(got.result, ErrorCode::OK);
        EXPECT_EQ(
            std::string(static_cast<char*>(got.value.ptr), got.value.size),
            value);
    }
}

// ---------------------------------------------------------------- buckets
// What erasure coding across hosts sees of the buckets (erasure-coding.md
// 15.1): where each value went, the buckets' events and listings, and reads
// of their files.

// A bucket is told once its trailer is written, before its put reports, as
// its file says: body_len and meta_len where the trailer puts the meta
// region, the trailer's crc, and the write time of its values.
TEST_F(BucketEngineTest, ABucketIsSealedOnceWrittenBeforeItsPutReports) {
    observe_ = true;
    Reopen(/*bucket_max_keys=*/2);
    const std::string v(5000, 'v');
    std::vector<PutItem> items;
    for (int i = 0; i < 5; ++i) {
        PutItem item{.key = "k" + std::to_string(i)};
        item.value.push_back(Slice{const_cast<char*>(v.data()), v.size()});
        items.push_back(std::move(item));
    }
    // Five values, two a bucket: three buckets.
    std::promise<PutOutcome> put;
    std::vector<uint64_t> sealed_by_then;
    engine_->SubmitPut(
        std::move(items), Priority::kP1,
        PutDoneWithLocation([&](std::vector<ErrorCode> results,
                                std::vector<Location> locations) {
            sealed_by_then = bucket_log_.Ids(BucketLog::Kind::kSealed);
            put.set_value({std::move(results), std::move(locations)});
        }));
    auto future = put.get_future();
    ASSERT_EQ(future.wait_for(10s), std::future_status::ready);
    const PutOutcome outcome = future.get();
    ASSERT_EQ(outcome.results, std::vector<ErrorCode>(5, ErrorCode::OK));
    std::set<uint64_t> ids;
    for (const auto& location : outcome.locations) {
        EXPECT_NE(location.bucket_id, 0u);
        ids.insert(location.bucket_id);
    }
    EXPECT_EQ(ids.size(), 3u);
    EXPECT_EQ(std::set<uint64_t>(sealed_by_then.begin(), sealed_by_then.end()),
              ids);
    EXPECT_EQ(sealed_by_then.size(), 3u);
    for (const auto& entry : bucket_log_.entries()) {
        ASSERT_EQ(entry.kind, BucketLog::Kind::kSealed);
        EXPECT_NE(entry.thread, std::this_thread::get_id());
        ASSERT_TRUE(entry.file_there) << entry.bucket_id;
        ASSERT_TRUE(entry.trailer.has_value()) << entry.bucket_id;
        const BucketInfo& info = entry.buckets.at(0);
        EXPECT_EQ(info.body_len, entry.trailer->meta_offset);
        EXPECT_EQ(info.meta_len, entry.trailer->meta_len);
        EXPECT_EQ(info.seal_tag, entry.stored_crc);
        EXPECT_EQ(info.seal_time, now_);
        EXPECT_EQ(entry.file_size,
                  info.body_len + fmt::AlignUp(info.meta_len) + fmt::kBlock);
    }
    // Each value in the body of its bucket, as the meta region records it.
    for (size_t i = 0; i < outcome.locations.size(); ++i) {
        const Location& location = outcome.locations[i];
        bool found = false;
        for (const auto& record :
             FileRecords(fmt::FileName(location.bucket_id))) {
            if (record.key == "k" + std::to_string(i)) {
                EXPECT_EQ(record.offset, location.offset);
                found = true;
            }
        }
        EXPECT_TRUE(found) << i;
    }
    // The listing is what was told.
    EXPECT_EQ(ListAll(), bucket_log_.Sealed());
}

// A bucket is told gone before its file goes, whatever removes it: deletes,
// writes again, eviction, Clear. Reads of it fail from then on.
TEST_F(BucketEngineTest, ABucketIsGoneBeforeItsFileWhateverRemovesIt) {
    NoticeLog notices;
    listener_ = &notices;
    observe_ = true;
    capacity_ = 1000;
    Reopen(/*bucket_max_keys=*/2);
    const std::string v(100, 'v');
    auto put = [&](const std::string& a, const std::string& b) {
        auto outcome = PutWithLocs({{a, v}, {b, v}});
        EXPECT_EQ(outcome.results, std::vector<ErrorCode>(2, ErrorCode::OK));
        return outcome.locations.at(0).bucket_id;
    };
    auto expect_gone = [&](const std::set<uint64_t>& ids) {
        std::set<uint64_t> gone;
        for (const auto& entry : bucket_log_.entries()) {
            if (entry.kind != BucketLog::Kind::kGone) continue;
            EXPECT_TRUE(entry.file_there) << entry.bucket_id;
            EXPECT_NE(entry.thread, std::this_thread::get_id());
            EXPECT_TRUE(gone.insert(entry.bucket_id).second) << "twice";
        }
        EXPECT_EQ(gone, ids);
        // Their files go after.
        for (uint64_t id : ids) {
            const std::string path = dir_ + "/" + fmt::FileName(id);
            EXPECT_TRUE(WaitFor([&] { return !std::filesystem::exists(path); }))
                << id;
        }
    };
    const auto sealed = [&] { return bucket_log_.Sealed(); };
    const uint64_t deleted = put("a", "b");
    const uint64_t rewritten = put("c", "d");
    const BucketInfo deleted_info = sealed().at(deleted);
    ASSERT_EQ(Run(Delete(*engine_, {"a", "b"})),
              std::vector<ErrorCode>(2, ErrorCode::OK));
    expect_gone({deleted});
    std::string out(100, '\0');
    EXPECT_EQ(ReadRange(deleted_info, {{0, {out.data(), out.size()}}}),
              ErrorCode::OBJECT_NOT_FOUND);
    const uint64_t evicted = put("c", "d");
    expect_gone({deleted, rewritten});
    // 200 used and four more buckets: full. The next one evicts the oldest.
    std::vector<uint64_t> rest;
    for (char c = 'e'; c < 'm'; c += 2) {
        rest.push_back(put(std::string(1, c), std::string(1, c + 1)));
    }
    EXPECT_TRUE(notices.keys().empty());
    rest.push_back(put("m", "n"));
    EXPECT_EQ(notices.keys(), (std::vector<std::string>{"c", "d"}));
    expect_gone({deleted, rewritten, evicted});
    ASSERT_EQ(Run(Clear(*engine_)), ErrorCode::OK);
    std::set<uint64_t> all(rest.begin(), rest.end());
    all.insert({deleted, rewritten, evicted});
    expect_gone(all);
    // Every one was sealed first.
    for (uint64_t id : all) EXPECT_EQ(sealed().count(id), 1u) << id;
}

// A listing paced by the test, logged with the bucket events.
class PacedListing {
   public:
    PacedListing(LocalEngine& engine, BucketLog& log) {
        engine.SubmitListBuckets(
            [this, &log](std::vector<BucketInfo> page, ScanNext next) {
                log.Page(std::move(page));
                std::lock_guard lock(mutex_);
                ++pages_;
                next_ = std::move(next);
            },
            [this](ErrorCode result) {
                std::lock_guard lock(mutex_);
                result_ = result;
            });
    }
    size_t pages() const {
        std::lock_guard lock(mutex_);
        return pages_;
    }
    std::optional<ErrorCode> result() const {
        std::lock_guard lock(mutex_);
        return result_;
    }
    void Next(bool more) {
        ScanNext next;
        {
            std::lock_guard lock(mutex_);
            next = std::exchange(next_, nullptr);
        }
        ASSERT_TRUE(next);
        next(more);
    }

   private:
    mutable std::mutex mutex_;
    size_t pages_ = 0;
    ScanNext next_;
    std::optional<ErrorCode> result_;
};

// A listing is of the buckets there are at its first page, less those
// removed before their page; to an observer, the buckets sealed and removed
// after the first page come as events. Together, without a gap: the full
// and incremental reports of erasure coding (erasure-coding.md 3.1.2).
TEST_F(BucketEngineTest, AListingAndTheEventsAfterItGiveEveryBucket) {
    constexpr size_t kPage = BucketLocalEngine::kListBucketsPage;
    observe_ = true;
    Reopen(/*bucket_max_keys=*/1);
    // More than a page of buckets, a value each.
    std::vector<std::pair<std::string, std::string>> values;
    for (size_t i = 0; i < kPage + 6; ++i) {
        values.emplace_back("k" + std::to_string(i), "v");
    }
    const PutOutcome first = PutWithLocs(values);
    std::map<uint64_t, std::string> key_of;
    for (size_t i = 0; i < values.size(); ++i) {
        ASSERT_EQ(first.results[i], ErrorCode::OK);
        key_of[first.locations[i].bucket_id] = values[i].first;
    }
    ASSERT_EQ(key_of.size(), kPage + 6);
    bucket_log_.Clear();
    PacedListing listing(*engine_, bucket_log_);
    // Closed before the listing goes, whatever fails.
    struct CloseFirst {
        LocalEngine* engine;
        ~CloseFirst() { engine->Close(); }
    } close_first{engine_.get()};
    ASSERT_TRUE(WaitFor([&] { return listing.pages() == 1; }));
    std::set<uint64_t> listed;
    const auto first_page = bucket_log_.entries().at(0);
    ASSERT_EQ(first_page.kind, BucketLog::Kind::kPage);
    for (const auto& bucket : first_page.buckets) {
        listed.insert(bucket.bucket_id);
    }
    ASSERT_EQ(listed.size(), kPage);
    std::vector<uint64_t> unlisted;
    for (const auto& [id, key] : key_of) {
        if (listed.count(id) == 0) unlisted.push_back(id);
    }
    ASSERT_EQ(unlisted.size(), 6u);
    // Between the pages: one not listed yet is removed, and one listed;
    // two are written.
    ASSERT_EQ(Run(Delete(*engine_, {key_of[unlisted[0]]})).at(0),
              ErrorCode::OK);
    ASSERT_EQ(Run(Delete(*engine_, {key_of[*listed.begin()]})).at(0),
              ErrorCode::OK);
    const PutOutcome later = PutWithLocs({{"new1", "v"}, {"new2", "v"}});
    while (!listing.result()) {
        const size_t pages = listing.pages();
        listing.Next(true);
        ASSERT_TRUE(WaitFor(
            [&] { return listing.pages() > pages || listing.result(); }));
    }
    EXPECT_EQ(listing.result(), ErrorCode::OK);
    EXPECT_EQ(listing.pages(), 2u);
    // In order: the listing, and the events after its first page, give the
    // buckets there are; none is listed after it is gone.
    std::set<uint64_t> state, gone;
    for (const auto& entry : bucket_log_.entries()) {
        switch (entry.kind) {
            case BucketLog::Kind::kPage:
                for (const auto& bucket : entry.buckets) {
                    EXPECT_EQ(gone.count(bucket.bucket_id), 0u)
                        << bucket.bucket_id << " listed once gone";
                    EXPECT_TRUE(state.insert(bucket.bucket_id).second);
                }
                break;
            case BucketLog::Kind::kSealed:
                EXPECT_TRUE(state.insert(entry.bucket_id).second);
                break;
            case BucketLog::Kind::kGone:
                gone.insert(entry.bucket_id);
                state.erase(entry.bucket_id);
                break;
        }
    }
    std::set<uint64_t> there;
    for (const auto& [id, bucket] : ListAll()) there.insert(id);
    EXPECT_EQ(state, there);
    EXPECT_EQ(there.size(), kPage + 6 - 2 + 2);
    EXPECT_EQ(there.count(unlisted[0]), 0u);
    EXPECT_EQ(there.count(later.locations[0].bucket_id), 1u);
    EXPECT_EQ(gone, (std::set<uint64_t>{unlisted[0], *listed.begin()}));
    // The second page: the five not removed, not those written later.
    const auto entries = bucket_log_.entries();
    std::set<uint64_t> second;
    for (size_t i = 1; i < entries.size(); ++i) {
        if (entries[i].kind != BucketLog::Kind::kPage) continue;
        for (const auto& bucket : entries[i].buckets) {
            second.insert(bucket.bucket_id);
        }
    }
    EXPECT_EQ(second, std::set<uint64_t>(unlisted.begin() + 1, unlisted.end()));
}

// Close ends a listing waiting for next(), and removes no bucket: the files
// stay for the next Open, told of by nothing.
TEST_F(BucketEngineTest, CloseEndsAListingAndRemovesNoBucket) {
    observe_ = true;
    Reopen(/*bucket_max_keys=*/1);
    ASSERT_EQ(PutAll({{"a", "1"}, {"b", "2"}, {"c", "3"}}),
              std::vector<ErrorCode>(3, ErrorCode::OK));
    const auto sealed = bucket_log_.Sealed();
    ASSERT_EQ(sealed.size(), 3u);
    bucket_log_.Clear();
    PacedListing listing(*engine_, bucket_log_);
    ASSERT_TRUE(WaitFor([&] { return listing.pages() == 1; }));
    engine_->Close();
    EXPECT_EQ(listing.result(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(bucket_log_.Ids(BucketLog::Kind::kGone).size(), 0u);
    EXPECT_EQ(Files().size(), 3u);
    listing.Next(true);  // too late: ignored
    Reopen(1);
    EXPECT_EQ(ListAll(), sealed);
    EXPECT_TRUE(bucket_log_.Ids(BucketLog::Kind::kSealed).empty());
}

// Ranges of every shape, in the body and the meta region, read what the
// file holds there, and nothing outside them is written; ranges out of the
// bucket, another bucket's seal tag and unknown buckets are refused.
TEST_F(BucketEngineTest, ReadsAnyRangeOfABucketsBodyAndMeta) {
    capacity_ = 64 << 20;
    Reopen();
    const uint64_t unit = engine_->ZeroCopyAlignment();
    ASSERT_GT(unit, 0u);
    constexpr uint64_t kChunk = BucketLocalEngine::kRangeChunkBytes;
    const std::vector<std::pair<std::string, std::string>> values = {
        {"small", Pattern(100, 1)},
        {"big", Pattern(2 * kChunk + kChunk / 2 + 123, 2)},
        {"odd", Pattern(3 * unit + 77, 3)}};
    const PutOutcome put = PutWithLocs(values);
    ASSERT_EQ(put.results, std::vector<ErrorCode>(3, ErrorCode::OK));
    const auto buckets = ListAll();
    ASSERT_EQ(buckets.size(), 1u);
    const BucketInfo bucket = buckets.begin()->second;
    const std::string file = FileBytes(bucket.bucket_id);
    const uint64_t end = bucket.body_len + bucket.meta_len;
    ASSERT_GT(file.size(), end);
    // Each value where its put said.
    for (size_t i = 0; i < values.size(); ++i) {
        std::string out(values[i].second.size(), '\0');
        ASSERT_EQ(ReadRange(bucket, {{put.locations[i].offset,
                                      {out.data(), out.size()}}}),
                  ErrorCode::OK);
        EXPECT_EQ(out, values[i].second) << values[i].first;
    }
    struct Shape {
        uint64_t offset = 0;
        uint64_t size = 0;
        size_t dest_offset = 0;  // from block-aligned memory
    };
    const std::vector<Shape> shapes = {
        {0, 4 * unit, 0},                       // whole blocks
        {unit, 2 * unit + 5, 0},                // and a partial one
        {unit, 7, 0},                           // under a block
        {unit + 1, 3 * unit, 0},                // offset not aligned
        {unit, 3 * unit, 1},                    // dest not aligned
        {0, 2 * kChunk + 3 * unit + 1, 0},      // chunks and a tail
        {kChunk, kChunk, 0},                    // exactly a chunk
        {3, 2 * kChunk + 11, 1},                // chunks, copied
        {bucket.body_len, bucket.meta_len, 0},  // the meta region
        {end - 1000, 1000, 0},                  // to its end
        {end - 1, 1, 1},                        // its last byte
        {unit, 0, 0},                           // nothing
    };
    constexpr size_t kGuard = 64;
    auto memory = AlignedMemory(3 * kChunk + 2 * fmt::kBlock);
    ASSERT_TRUE(memory);
    for (const Shape& shape : shapes) {
        char* dest = memory.get() + shape.dest_offset;
        std::memset(dest, 'g', shape.size + kGuard);
        ASSERT_EQ(ReadRange(bucket, {{shape.offset, {dest, shape.size}}}),
                  ErrorCode::OK)
            << shape.offset << " " << shape.size;
        EXPECT_TRUE(std::string(dest, shape.size) ==
                    file.substr(shape.offset, shape.size))
            << shape.offset << " " << shape.size << " " << shape.dest_offset;
        EXPECT_EQ(std::string(dest + shape.size, kGuard),
                  std::string(kGuard, 'g'))
            << shape.offset << " " << shape.size;
    }
    // Several in one request.
    std::string a(1000, '\0'), b(bucket.meta_len, '\0');
    ASSERT_EQ(ReadRange(bucket, {{10, {a.data(), a.size()}},
                                 {bucket.body_len, {b.data(), b.size()}}}),
              ErrorCode::OK);
    EXPECT_EQ(a, file.substr(10, a.size()));
    EXPECT_EQ(b, file.substr(bucket.body_len, b.size()));
    // At its priority, in chunks; no read of a value, nor a copy counted.
    const Stats before = engine_->GetStats();
    const Location big = put.locations[1];
    ASSERT_EQ(big.offset % unit, 0u);
    ASSERT_EQ(ReadRange(bucket,
                        {{big.offset, {memory.get(), values[1].second.size()}}},
                        Priority::kP2),
              ErrorCode::OK);
    EXPECT_EQ(std::string(memory.get(), values[1].second.size()),
              values[1].second);
    const Stats after = engine_->GetStats();
    EXPECT_EQ(
        after.priorities[2].started_ops - before.priorities[2].started_ops,
        3u);  // 1 MiB, 1 MiB, and the rest with the partial block
    EXPECT_EQ(after.priorities[0].started_ops,
              before.priorities[0].started_ops);
    EXPECT_EQ(
        after.disk_read_service.count() - before.disk_read_service.count(), 3u);
    EXPECT_EQ(after.unaligned_read_bytes, before.unaligned_read_bytes);
    EXPECT_EQ(after.read_errors, 0u);
    EXPECT_EQ(after.disk_reads_in_flight, 0u);
    // Refused.
    std::string two(2, '\0');
    EXPECT_EQ(ReadRange(bucket, {{end - 1, {two.data(), 2}}}),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(ReadRange(bucket, {{end + 1, {two.data(), 0}}}),
              ErrorCode::INVALID_PARAMS);
    BucketInfo other = bucket;
    other.seal_tag ^= 1;
    EXPECT_EQ(ReadRange(other, {{0, {two.data(), 2}}}),
              ErrorCode::OBJECT_NOT_FOUND);
    other = bucket;
    other.bucket_id += 100;
    EXPECT_EQ(ReadRange(other, {{0, {two.data(), 2}}}),
              ErrorCode::OBJECT_NOT_FOUND);
    // Nothing to read is OK.
    EXPECT_EQ(ReadRange(bucket, {}), ErrorCode::OK);
}

// Into memory registered with the ring (as the real client's staging), the
// whole blocks are read with read_fixed.
TEST_F(BucketEngineTest, RangesAreReadIntoFixedBuffers) {
    constexpr size_t kBytes = 2 << 20;
    auto staging = AlignedMemory(kBytes);
    ASSERT_TRUE(staging);
    fixed_buffers_ = {Slice{staging.get(), kBytes}};
    capacity_ = 8 << 20;
    Reopen();
    const std::string value = Pattern((1 << 20) + 1000, 4);
    const PutOutcome put = PutWithLocs({{"k", value}});
    ASSERT_EQ(put.results.at(0), ErrorCode::OK);
    const BucketInfo bucket = ListAll().at(put.locations[0].bucket_id);
    ASSERT_EQ(ReadRange(bucket, {{put.locations[0].offset,
                                  {staging.get(), value.size()}}}),
              ErrorCode::OK);
    EXPECT_TRUE(std::string(staging.get(), value.size()) == value);
}

// Reading a bucket's ranges is no access to its values: it keeps its place
// in the eviction order (kLru), its values look unread, and reads of a kept
// bucket do not count.
TEST_F(BucketEngineTest, ReadingABucketsRangesIsNoAccessToIt) {
    GroupLog log;
    log.hot["k1"] = std::chrono::minutes(2);
    listener_ = &log;
    eviction_order_ = EvictionOrder::kLru;
    capacity_ = 1000;
    high_watermark_ = 0.9;
    low_watermark_ = 0.75;
    Reopen(/*bucket_max_keys=*/1);
    const std::string v(100, 'v');
    const auto start = now_;
    std::map<std::string, uint64_t> bucket_of;
    for (int i = 0; i < 9; ++i) {
        const std::string key = "k" + std::to_string(i);
        const PutOutcome put = PutWithLocs({{key, v}});
        ASSERT_EQ(put.results.at(0), ErrorCode::OK);
        bucket_of[key] = put.locations[0].bucket_id;
        now_ += 1min;
    }
    const auto buckets = ListAll();
    now_ = start + 18min;
    // The two oldest but k1 read whole, the way encoding reads them.
    for (const char* key : {"k0", "k2"}) {
        const BucketInfo& bucket = buckets.at(bucket_of[key]);
        std::string out(bucket.body_len + bucket.meta_len, '\0');
        ASSERT_EQ(ReadRange(bucket, {{0, {out.data(), out.size()}}}),
                  ErrorCode::OK);
    }
    auto by_key = ScanByKey();
    EXPECT_EQ(by_key["k0"].last_access, start);
    EXPECT_FALSE(by_key["k0"].read_since_write);
    EXPECT_EQ(by_key["k0"].bucket_id, bucket_of["k0"]);
    // As without the reads (LruLetsTheListenerKeepABucketAccessedAfterThe
    // NextOne): k0..k2 asked, k1 kept, k3 goes in its place.
    ASSERT_EQ(PutAll({{"k9", v}})[0], ErrorCode::OK);
    ASSERT_TRUE(WaitFor([&] { return engine_->GetStats().used_bytes <= 750; }));
    EXPECT_EQ(log.evicted(), (std::vector<std::string>{"k0", "k2", "k3"}));
    ASSERT_EQ(engine_->GetStats().evict_kept_buckets, 1u);
    const BucketInfo& kept = buckets.at(bucket_of["k1"]);
    std::string out(kept.body_len, '\0');
    ASSERT_EQ(ReadRange(kept, {{0, {out.data(), out.size()}}}), ErrorCode::OK);
    EXPECT_EQ(engine_->GetStats().evict_kept_reads, 0u);
    EXPECT_EQ(engine_->GetStats().evict_kept_first_reads, 0u);
    // A get is a read.
    ASSERT_EQ(GetOne("k1", 100).first, ErrorCode::OK);
    EXPECT_EQ(engine_->GetStats().evict_kept_reads, 1u);
}

// A read under way when its bucket is removed reads it whole: by delete
// while its file is being opened (closed by max_open_files), and by an
// eviction answered while it reads. Reads that start later find nothing.
// Eviction notices say where the values were.
TEST_F(BucketEngineTest, ARangeReadUnderWayOutlivesItsBucket) {
    HeldNotices notices;
    listener_ = &notices;
    observe_ = true;
    capacity_ = 8 << 20;
    max_open_files_ = 1;
    Reopen();
    const std::string big = Pattern(3 << 20, 5);
    auto memory = AlignedMemory(big.size());
    ASSERT_TRUE(memory);
    // Submits a read of `bucket`'s body; its result once done.
    auto read = [&](const BucketInfo& bucket,
                    std::shared_ptr<std::promise<ErrorCode>> result) {
        std::memset(memory.get(), 0, big.size());
        engine_->SubmitReadBucketRange(
            bucket.bucket_id, bucket.seal_tag,
            {{0, {memory.get(), big.size()}}}, Priority::kP2,
            [result](ErrorCode code) { result->set_value(code); });
    };
    for (const char* how : {"delete", "evict"}) {
        SCOPED_TRACE(how);
        const PutOutcome a = PutWithLocs({{"a", big}});
        ASSERT_EQ(a.results.at(0), ErrorCode::OK);
        // Another file open: a's is closed.
        ASSERT_EQ(PutAll({{std::string("other_") + how, "o"}})[0],
                  ErrorCode::OK);
        const BucketInfo bucket = ListAll().at(a.locations[0].bucket_id);
        auto result = std::make_shared<std::promise<ErrorCode>>();
        if (std::string(how) == "delete") {
            read(bucket, result);
            engine_->SubmitDelete({"a"}, [](std::vector<ErrorCode>) {});
        } else {
            // 6 MiB more needs a's room: the notice waits for the answer,
            // the read starts meanwhile, and the answer evicts it.
            std::vector<PutItem> items(1);
            const std::string c(6 << 20, 'c');
            items[0].key = "c";
            items[0].value.push_back(
                Slice{const_cast<char*>(c.data()), c.size()});
            auto put = std::make_shared<std::promise<ErrorCode>>();
            engine_->SubmitPut(std::move(items), Priority::kP1,
                               [put](std::vector<ErrorCode> results) {
                                   put->set_value(results.at(0));
                               });
            ASSERT_TRUE(WaitFor([&] { return notices.held() == 1; }));
            read(bucket, result);
            notices.AnswerAll(ErrorCode::OK);
            auto put_done = put->get_future();
            ASSERT_EQ(put_done.wait_for(10s), std::future_status::ready);
            EXPECT_EQ(put_done.get(), ErrorCode::OK);
            // The notice said where "a" was.
            bool noticed = false;
            for (const auto& item : notices.items()) {
                if (item.key != "a") continue;
                noticed = true;
                EXPECT_EQ(item.bucket_id, a.locations[0].bucket_id);
                EXPECT_EQ(item.offset, a.locations[0].offset);
            }
            EXPECT_TRUE(noticed);
        }
        auto future = result->get_future();
        ASSERT_EQ(future.wait_for(10s), std::future_status::ready);
        EXPECT_EQ(future.get(), ErrorCode::OK);
        EXPECT_TRUE(std::string(memory.get(), big.size()) == big);
        ASSERT_TRUE(WaitFor([&] {
            const auto gone = bucket_log_.Ids(BucketLog::Kind::kGone);
            return std::find(gone.begin(), gone.end(), bucket.bucket_id) !=
                   gone.end();
        }));
        EXPECT_EQ(ReadRange(bucket, {{0, {memory.get(), fmt::kBlock}}}),
                  ErrorCode::OBJECT_NOT_FOUND);
        const std::string path = dir_ + "/" + fmt::FileName(bucket.bucket_id);
        EXPECT_TRUE(WaitFor([&] { return !std::filesystem::exists(path); }));
    }
    EXPECT_EQ(engine_->GetStats().read_errors, 0u);
}

// Where values are and the buckets they are in, as before a restart: Open
// finds both again (and tells of neither).
TEST_F(BucketEngineTest, LocationsAndBucketsSurviveARestart) {
    observe_ = true;
    Reopen(/*bucket_max_keys=*/2);
    const std::vector<std::pair<std::string, std::string>> values = {
        {"a", Pattern(100, 1)},
        {"b", Pattern(5000, 2)},
        {"c", Pattern(4096, 3)},
        {"d", Pattern(1, 4)},
        {"e", Pattern(70000, 5)}};
    const PutOutcome put = PutWithLocs(values);
    ASSERT_EQ(put.results, std::vector<ErrorCode>(5, ErrorCode::OK));
    now_ += 1h;  // later than any write: seal times are the writes'
    const auto sealed = bucket_log_.Sealed();
    ASSERT_EQ(sealed.size(), 3u);
    bucket_log_.Clear();
    Reopen(2);
    EXPECT_EQ(ListAll(), sealed);
    const auto by_key = ScanByKey();
    for (size_t i = 0; i < values.size(); ++i) {
        const auto& [key, value] = values[i];
        const ObjectInfo& info = by_key.at(key);
        EXPECT_EQ((Location{info.bucket_id, info.offset}), put.locations[i])
            << key;
        std::string out(value.size(), '\0');
        ASSERT_EQ(ReadRange(sealed.at(info.bucket_id),
                            {{info.offset, {out.data(), out.size()}}}),
                  ErrorCode::OK);
        EXPECT_EQ(out, value) << key;
    }
    EXPECT_TRUE(bucket_log_.entries().empty());
}

// Ids come again after a restart once their buckets are gone; the seal tag
// tells the new bucket from the old.
TEST_F(BucketEngineTest, TheSealTagTellsABucketFromAnotherOfItsId) {
    observe_ = true;
    Reopen();
    const PutOutcome first = PutWithLocs({{"a", "first"}});
    ASSERT_EQ(first.results.at(0), ErrorCode::OK);
    const BucketInfo old_bucket = ListAll().at(first.locations[0].bucket_id);
    ASSERT_EQ(Run(Delete(*engine_, {"a"})).at(0), ErrorCode::OK);
    ASSERT_TRUE(WaitFor([&] { return Files().empty(); }));
    Reopen();
    const PutOutcome second = PutWithLocs({{"b", "second"}});
    ASSERT_EQ(second.results.at(0), ErrorCode::OK);
    ASSERT_EQ(second.locations[0].bucket_id, old_bucket.bucket_id);
    const BucketInfo new_bucket = ListAll().at(old_bucket.bucket_id);
    EXPECT_NE(new_bucket.seal_tag, old_bucket.seal_tag);
    std::string out(6, '\0');
    EXPECT_EQ(ReadRange(old_bucket, {{0, {out.data(), out.size()}}}),
              ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(ReadRange(new_bucket, {{0, {out.data(), out.size()}}}),
              ErrorCode::OK);
    EXPECT_EQ(out, "second");
}

// A parity value (erasure-coding.md 15.1 L9): a header, copies of meta
// regions, and the XOR body from 4 KiB on, in one item of three slices,
// over bucket_max_bytes. It gets a bucket of its own, at offset 0, and its
// XOR body reads where it is in the file; so does such an item among
// others in a put.
TEST_F(BucketEngineTest, AnItemOverTheBucketLimitIsWrittenAlone) {
    bucket_max_bytes_ = 64 << 10;
    capacity_ = 8 << 20;
    observe_ = true;
    Reopen();
    const std::string header(100, 'h'), metas(8192 - 100, 'm');
    const std::string body = Pattern(300 << 10, 6);
    std::vector<PutItem> items(1);
    items[0].key = std::string("\0\0mooncake_v2/ec/stripe", 23);
    for (const std::string* part : {&header, &metas, &body}) {
        items[0].value.push_back(
            Slice{const_cast<char*>(part->data()), part->size()});
    }
    const PutOutcome parity = Run(PutWithLocations(*engine_, std::move(items)));
    ASSERT_EQ(parity.results.at(0), ErrorCode::OK);
    const Location location = parity.locations.at(0);
    EXPECT_EQ(location.offset, 0u);
    ASSERT_EQ(Files().size(), 1u);
    const BucketInfo bucket = ListAll().at(location.bucket_id);
    EXPECT_GE(bucket.body_len, 8192 + body.size());
    auto out = AlignedMemory(body.size());
    ASSERT_EQ(
        ReadRange(bucket, {{location.offset + 8192, {out.get(), body.size()}}}),
        ErrorCode::OK);
    EXPECT_TRUE(std::string(out.get(), body.size()) == body);
    EXPECT_EQ(
        GetOne(std::string("\0\0mooncake_v2/ec/stripe", 23), 8192 + body.size())
            .second,
        header + metas + body);
    // Among others: alone all the same, the others around it in buckets of
    // their own.
    const std::string small(100, 's'), large = Pattern(200 << 10, 7);
    const PutOutcome mixed =
        PutWithLocs({{"x", small}, {"large", large}, {"y", small}});
    ASSERT_EQ(mixed.results, std::vector<ErrorCode>(3, ErrorCode::OK));
    EXPECT_EQ(mixed.locations[1].offset, 0u);
    EXPECT_NE(mixed.locations[1].bucket_id, mixed.locations[0].bucket_id);
    EXPECT_NE(mixed.locations[1].bucket_id, mixed.locations[2].bucket_id);
    EXPECT_EQ(GetOne("large", large.size()).second, large);
}

}  // namespace
}  // namespace mooncake::v2::local_engine
