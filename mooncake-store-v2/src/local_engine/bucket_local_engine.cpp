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

#include "local_engine/bucket_local_engine.h"

#include <fcntl.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <unistd.h>

#include <algorithm>
#include <cassert>
#include <condition_variable>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <future>
#include <mutex>
#include <unordered_set>

#include "mooncake_v2/common/crc32c.h"

namespace mooncake::v2::local_engine {

namespace fmt = bucket_format;

namespace {

int64_t ToMs(std::chrono::system_clock::time_point t) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               t.time_since_epoch())
        .count();
}

std::chrono::system_clock::time_point FromMs(int64_t ms) {
    return std::chrono::system_clock::time_point{
        std::chrono::duration_cast<std::chrono::system_clock::duration>(
            std::chrono::milliseconds(ms))};
}

int64_t TtlToMs(Ttl ttl) {
    return ttl == kTtlForever ? fmt::kForeverTtlMs : ttl.count();
}

Ttl TtlFromMs(int64_t ms) {
    return ms == fmt::kForeverTtlMs ? kTtlForever : Ttl(ms);
}

std::chrono::system_clock::time_point ProtectedUntil(
    std::chrono::system_clock::time_point write_time, Ttl ttl) {
    if (ttl == kTtlForever) {
        return std::chrono::system_clock::time_point::max();
    }
    return write_time +
           std::chrono::duration_cast<std::chrono::system_clock::duration>(ttl);
}

}  // namespace

BucketLocalEngine::AlignedBuffer BucketLocalEngine::AllocateAligned(
    size_t size) {
    void* p = nullptr;
    if (posix_memalign(&p, fmt::kBlock, std::max<size_t>(size, fmt::kBlock)) !=
        0) {
        return nullptr;
    }
    return AlignedBuffer(static_cast<char*>(p));
}

BucketLocalEngine::BucketLocalEngine()
    : inbox_(std::make_shared<detail::Inbox>()) {}

BucketLocalEngine::~BucketLocalEngine() { Close(); }

int BucketLocalEngine::OpenFlags() const {
    return O_RDWR | O_CLOEXEC | (options_.direct_io ? O_DIRECT : 0);
}

std::string BucketLocalEngine::PathOf(uint64_t bucket_id) const {
    return options_.path + "/" + fmt::FileName(bucket_id);
}

BucketLocalEngine::TimePoint BucketLocalEngine::Now() const {
    return options_.clock ? options_.clock() : std::chrono::system_clock::now();
}

// ---------------------------------------------------------------- open/close

tl::expected<void, ErrorCode> BucketLocalEngine::Open(
    const Options& options, EvictionListener* listener) {
    if (inbox_->fd() < 0) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (options.path.empty() || options.capacity_bytes == 0 ||
        options.low_watermark <= 0 ||
        options.low_watermark > options.high_watermark ||
        options.high_watermark > 1 || options.bucket_max_bytes == 0 ||
        options.bucket_max_keys == 0 || options.disk_inflight_cost == 0 ||
        std::ranges::any_of(options.priority_weights,
                            [](uint32_t w) { return w == 0; })) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (open_) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    options_ = options;
    std::error_code error;
    std::filesystem::create_directories(options_.path, error);
    if (error) {
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }
    max_open_files_ = options_.max_open_files;
    if (max_open_files_ == 0) {
        rlimit limit{};
        max_open_files_ = 512;
        if (::getrlimit(RLIMIT_NOFILE, &limit) == 0) {
            max_open_files_ = limit.rlim_cur == RLIM_INFINITY
                                  ? size_t{1} << 20
                                  : std::max<size_t>(limit.rlim_cur / 2, 16);
        }
    }
    counters_ = Stats{};
    scheduler_.emplace(
        options_.priority_weights,
        detail::IoScheduler::Budget{.cost = options_.disk_inflight_cost,
                                    .io_cost = kIoCost});
    ProbeDirectIoAlignment();
    value_unit_.store(ValueUnit(), std::memory_order_relaxed);
    if (ring_.Init(kRingEntries, inbox_->fd(), kMaxIoWorkers,
                   options_.sq_poll_idle_ms) < 0) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (auto registered = RegisterFixedBuffers(); !registered) {
        ring_.Exit();
        fixed_ranges_.clear();
        free_blocks_.clear();
        block_pool_.reset();
        return registered;
    }
    workers_.Start(options_.worker_threads);
    reclaim_open_flags_ =
        O_RDONLY | O_CLOEXEC | (options_.direct_io ? O_DIRECT : 0);
    reclaim_stopping_ = false;
    evict_backoff_ = std::chrono::milliseconds{0};
    evict_retry_ = false;
    evict_used_to_low_ = evict_disk_to_low_ = false;
    wave_target_bytes_ = wave_kept_bytes_ = 0;
    wave_unconditional_ = false;
    access_.clear();
    access_seq_ = 0;
    access_dirty_ = access_writing_ = false;
    next_access_file_ = std::chrono::steady_clock::now() + kAccessFileInterval;
    if (reclaim_.Start(kReclaimRingEntries, kReclaimIoWorkers) < 0) {
        workers_.Stop();
        ring_.Exit();
        fixed_ranges_.clear();
        free_blocks_.clear();
        block_pool_.reset();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    listener_ = listener;
    // Recovery runs on the IO thread, so that the index is allocated where
    // it is later changed (see IoThread). Open waits for it.
    std::promise<tl::expected<void, ErrorCode>> promise;
    auto future = promise.get_future();
    io_thread_.Start(
        inbox_->fd(), [this] { return PollOnce(256); },
        [this, &promise] {
            recovering_ = true;
            auto result = Recover();
            recovering_ = false;
            if (result) {
                open_ = true;
                closing_ = false;
                PublishStats();
                inbox_->Open();
            }
            const bool ok = result.has_value();
            promise.set_value(std::move(result));
            return ok;
        });
    auto recovered = future.get();
    if (!recovered) {
        io_thread_.Stop();
        StopReclaim();
        listener_ = nullptr;
        workers_.Stop();
        for (auto& [id, bucket] : buckets_) {
            if (bucket.fd >= 0) ::close(bucket.fd);
        }
        buckets_.clear();
        order_.Reset(0);
        access_.clear();
        lru_.clear();
        open_files_ = 0;
        objects_.Clear();
        used_bytes_ = forever_bytes_ = disk_bytes_ = 0;
        ring_.Exit();
        fixed_ranges_.clear();
        free_blocks_.clear();
        block_pool_.reset();
        return recovered;
    }
    return {};
}

tl::expected<void, ErrorCode> BucketLocalEngine::Recover() {
    std::vector<std::pair<uint64_t, std::string>> files;
    std::error_code error;
    for (const auto& dirent :
         std::filesystem::directory_iterator(options_.path, error)) {
        if (auto id = fmt::ParseFileName(dirent.path().filename().string())) {
            files.emplace_back(*id, dirent.path().string());
        }
    }
    if (error) {
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }
    // Ascending ids, so that a key in a newer bucket replaces the older one.
    std::sort(files.begin(), files.end());
    // Trailers first: they give the number of keys, to size the index once
    // rather than rehash it as it grows. Files are closed in between, so
    // that Open needs no more fds than max_open_files_.
    std::vector<Probe> probes;
    probes.reserve(files.size());
    uint64_t keys = 0;
    for (const auto& [id, path] : files) {
        ErrorCode error = ErrorCode::OK;
        Probe probe;
        switch (ProbeBucket(id, path, &probe, &error)) {
            case Recovered::kOk:
                keys += probe.trailer.entry_count;
                probes.push_back(std::move(probe));
                break;
            case Recovered::kBad:
                ::unlink(path.c_str());
                break;
            case Recovered::kError:
                return tl::make_unexpected(error);
        }
        next_bucket_id_ = std::max(next_bucket_id_, id + 1);
    }
    // Room for the most it will hold, plus the evicted keys not yet purged.
    // It never shrinks below this while open: erasing keys keeps the
    // buckets, and nothing rehashes it smaller, so a container that empties
    // and fills again does not rehash each time.
    objects_.Reserve(std::max<uint64_t>(keys, options_.expected_keys) * 5 / 4);
    // The newest buckets stay open.
    const size_t keep_from =
        probes.size() > max_open_files_ ? probes.size() - max_open_files_ : 0;
    // Meta regions are read and decoded on the workers, a window at a time;
    // keys are indexed here, in bucket id order, so that newer ones win.
    constexpr size_t kWindow = 512;
    const int flags = OpenFlags();
    for (size_t base = 0; base < probes.size(); base += kWindow) {
        const size_t n = std::min(kWindow, probes.size() - base);
        std::vector<Loaded> loaded(n);
        std::mutex mutex;
        std::condition_variable cv;
        size_t left = n;
        for (size_t k = 0; k < n; ++k) {
            workers_.Post([&, k] {
                const size_t index = base + k;
                Loaded one = ReadMeta(probes[index], index >= keep_from, flags);
                std::lock_guard lock(mutex);
                loaded[k] = std::move(one);
                if (--left == 0) cv.notify_all();
            });
        }
        {
            std::unique_lock lock(mutex);
            cv.wait(lock, [&] { return left == 0; });
        }
        for (size_t k = 0; k < n; ++k) {
            switch (loaded[k].result) {
                case Recovered::kOk:
                    if (!IndexBucket(probes[base + k], loaded[k])) {
                        if (loaded[k].fd >= 0) ::close(loaded[k].fd);
                        ::unlink(probes[base + k].path.c_str());
                    }
                    break;
                case Recovered::kBad:
                    ::unlink(probes[base + k].path.c_str());
                    break;
                case Recovered::kError:
                    for (size_t rest = k + 1; rest < n; ++rest) {
                        if (loaded[rest].fd >= 0) ::close(loaded[rest].fd);
                    }
                    return tl::make_unexpected(loaded[k].error);
            }
        }
    }
    OrderRecovered();
    return {};
}

void BucketLocalEngine::ProbeDirectIoAlignment() {
    dio_mem_align_ = dio_len_align_ = fmt::kBlock;
    if (!options_.direct_io) {
        return;
    }
#ifdef STATX_DIOALIGN
    {
        // Reported for regular files only: a probe file, not a bucket's
        // name.
        const std::string path = options_.path + "/.dio_align_probe";
        const int fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
        if (fd >= 0) {
            struct statx stx{};
            const bool ok =
                ::statx(fd, "", AT_EMPTY_PATH, STATX_DIOALIGN, &stx) == 0 &&
                (stx.stx_mask & STATX_DIOALIGN) != 0;
            ::close(fd);
            ::unlink(path.c_str());
            auto usable = [](uint32_t a) {
                return a > 0 && (a & (a - 1)) == 0 && a <= fmt::kBlock;
            };
            if (ok && usable(stx.stx_dio_mem_align) &&
                usable(stx.stx_dio_offset_align)) {
                dio_mem_align_ = stx.stx_dio_mem_align;
                dio_len_align_ = stx.stx_dio_offset_align;
                return;
            }
        }
    }
#endif
    // No answer from statx (before Linux 6.1, or its headers): the file
    // system asked by reading. 5.15 on md takes 512, where kBlock would
    // make most values of a size not a multiple of 4 KiB copied.
    if (const size_t a = detail::ProbeDirectReadAlignment(options_.path);
        a > 0) {
        dio_mem_align_ = dio_len_align_ = a;
    }
}

namespace detail {

size_t ProbeDirectReadAlignment(const std::string& dir) {
    constexpr size_t kBlock = fmt::kBlock;
    const std::string path = dir + "/.dio_read_probe";
    // Data on the medium: a direct read of a hole or of unwritten extents
    // returns zeros without the checks a read of the medium makes.
    {
        const int fd = ::open(path.c_str(),
                              O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
        if (fd < 0) return 0;
        std::vector<char> data(2 * kBlock, 'p');
        const bool written = ::pwrite(fd, data.data(), data.size(), 0) ==
                                 static_cast<ssize_t>(data.size()) &&
                             ::fdatasync(fd) == 0;
        ::close(fd);
        if (!written) {
            ::unlink(path.c_str());
            return 0;
        }
    }
    size_t found = 0;
    const int fd = ::open(path.c_str(), O_RDONLY | O_DIRECT | O_CLOEXEC);
    void* buffer = nullptr;
    if (fd >= 0 && ::posix_memalign(&buffer, kBlock, 2 * kBlock) == 0) {
        // `a` bytes at offset `a` into memory at `a`: aligned to `a` and
        // not to 2a, in address, offset and length alike.
        char* base = static_cast<char*>(buffer);
        for (size_t a = 512; a <= kBlock && found == 0; a *= 2) {
            if (::pread(fd, base + a % kBlock, a, a) ==
                static_cast<ssize_t>(a)) {
                found = a;
            }
        }
    }
    std::free(buffer);
    if (fd >= 0) ::close(fd);
    ::unlink(path.c_str());
    return found;
}

}  // namespace detail

size_t BucketLocalEngine::ValueUnit() const {
    return std::max(dio_mem_align_, dio_len_align_);
}

namespace {

// Reads exactly `length` bytes at `offset`: kOk, kBad when the file ends
// first, kError on an I/O error.
template <typename Result>
Result ReadAt(int fd, char* buffer, size_t length, uint64_t offset) {
    size_t done = 0;
    while (done < length) {
        const ssize_t n = ::pread(fd, buffer + done, length - done,
                                  static_cast<off_t>(offset + done));
        if (n < 0) {
            if (errno == EINTR) continue;
            return Result::kError;
        }
        if (n == 0) {
            return Result::kBad;
        }
        done += static_cast<size_t>(n);
    }
    return Result::kOk;
}

}  // namespace

BucketLocalEngine::Recovered BucketLocalEngine::ProbeBucket(
    uint64_t id, const std::string& path, Probe* probe, ErrorCode* error) {
    const int fd = ::open(path.c_str(), OpenFlags());
    if (fd < 0) {
        *error = ErrorCode::FILE_OPEN_FAIL;
        return Recovered::kError;
    }
    auto bad = [fd] {
        ::close(fd);
        return Recovered::kBad;
    };
    auto fail = [fd, error](ErrorCode code) {
        ::close(fd);
        *error = code;
        return Recovered::kError;
    };
    struct stat st{};
    if (::fstat(fd, &st) != 0) {
        return fail(ErrorCode::FILE_READ_FAIL);
    }
    if (st.st_size < static_cast<off_t>(fmt::kBlock) ||
        st.st_size % fmt::kBlock != 0) {
        return bad();
    }
    const uint64_t file_size = st.st_size;
    auto block = AllocateAligned(fmt::kBlock);
    if (!block) {
        return fail(ErrorCode::INTERNAL_ERROR);
    }
    switch (ReadAt<Recovered>(fd, block.get(), fmt::kBlock,
                              file_size - fmt::kBlock)) {
        case Recovered::kOk:
            break;
        case Recovered::kBad:
            return bad();
        case Recovered::kError:
            return fail(ErrorCode::FILE_READ_FAIL);
    }
    auto trailer = fmt::DecodeTrailer(block.get());
    if (!trailer || trailer->bucket_id != id || trailer->entry_count == 0 ||
        trailer->meta_offset % fmt::kBlock != 0 ||
        trailer->meta_offset + fmt::AlignUp(trailer->meta_len) + fmt::kBlock !=
            file_size) {
        return bad();
    }
    ::close(fd);
    *probe = Probe{
        .id = id, .path = path, .file_size = file_size, .trailer = *trailer};
    return Recovered::kOk;
}

BucketLocalEngine::Loaded BucketLocalEngine::ReadMeta(const Probe& probe,
                                                      bool keep_open,
                                                      int flags) {
    Loaded loaded;
    const int fd = ::open(probe.path.c_str(), flags);
    if (fd < 0) {
        loaded.result = Recovered::kError;
        loaded.error = ErrorCode::FILE_OPEN_FAIL;
        return loaded;
    }
    auto done = [&](Recovered result, ErrorCode error = ErrorCode::OK) {
        ::close(fd);
        loaded.result = result;
        loaded.error = error;
        return std::move(loaded);
    };
    const auto& trailer = probe.trailer;
    const uint64_t meta_read = fmt::AlignUp(trailer.meta_len);
    auto meta = AllocateAligned(meta_read);
    if (!meta) {
        return done(Recovered::kError, ErrorCode::INTERNAL_ERROR);
    }
    switch (ReadAt<Recovered>(fd, meta.get(), meta_read, trailer.meta_offset)) {
        case Recovered::kOk:
            break;
        case Recovered::kBad:
            return done(Recovered::kBad);
        case Recovered::kError:
            return done(Recovered::kError, ErrorCode::FILE_READ_FAIL);
    }
    if (Crc32c(meta.get(), trailer.meta_len) != trailer.meta_crc) {
        return done(Recovered::kBad);
    }
    loaded.meta = std::move(meta);
    if (keep_open) {
        loaded.fd = fd;
    } else {
        ::close(fd);
    }
    return loaded;
}

bool BucketLocalEngine::IndexBucket(const Probe& probe, Loaded& loaded) {
    // Decoded here rather than on a worker: the keys go into the index, and
    // are best allocated by the thread that frees them (see IoThread).
    const auto& trailer = probe.trailer;
    auto decoded =
        fmt::DecodeMeta(std::string_view(loaded.meta.get(), trailer.meta_len),
                        trailer.entry_count);
    loaded.meta.reset();
    if (!decoded) {
        return false;
    }
    for (const auto& record : *decoded) {
        // Any offset: reads take the aligned blocks around a value.
        if (record.offset > trailer.meta_offset ||
            record.size > trailer.meta_offset - record.offset) {
            return false;
        }
    }
    auto* records = &*decoded;
    const uint64_t id = probe.id;
    Bucket bucket;
    bucket.id = id;
    bucket.fd = loaded.fd;
    bucket.file_size = probe.file_size;
    bucket.forever = records->front().ttl_ms == fmt::kForeverTtlMs;
    bucket.protected_until = TimePoint::min();
    bucket.last_access = TimePoint::min();
    bucket.trailer = trailer;
    bucket.slots.resize(records->size());
    for (const auto& record : *records) {
        bucket.protected_until = std::max(
            bucket.protected_until, ProtectedUntil(FromMs(record.write_time_ms),
                                                   TtlFromMs(record.ttl_ms)));
        // Reads before the restart are not known; the write time orders it.
        bucket.last_access =
            std::max(bucket.last_access, FromMs(record.write_time_ms));
    }
    bucket.written = bucket.last_access;
    auto& b = buckets_.emplace(id, std::move(bucket)).first->second;
    if (b.fd >= 0) {
        AddOpenFile(b);
    }
    disk_bytes_ += probe.file_size;
    for (size_t i = 0; i < records->size(); ++i) {
        auto& record = (*records)[i];
        Entry entry;
        entry.bucket_id = id;
        entry.slot = static_cast<uint32_t>(i);
        entry.offset = record.offset;
        entry.size = record.size;
        entry.value_crc = record.value_crc;
        entry.ttl = TtlFromMs(record.ttl_ms);
        entry.protected_until =
            ProtectedUntil(FromMs(record.write_time_ms), entry.ttl);
        ++b.live_keys;
        b.live_bytes += record.size;
        used_bytes_ += record.size;
        if (entry.ttl == kTtlForever) {
            forever_bytes_ += record.size;
        }
        const size_t hash = HashKey(record.key);
        auto [it, inserted] = objects_.TryEmplace(
            objects_.Shard(hash), HashedKey{std::move(record.key), hash});
        if (!inserted) {
            ReleaseEntry(it->second);  // an older bucket's value of the key
        }
        it->second = std::move(entry);
        b.slots[i].live = true;
    }
    if (b.live_keys == 0) {
        RemoveBucket(id);
    }
    return true;
}

void BucketLocalEngine::StopReclaim() {
    std::deque<std::function<void()>> left = reclaim_.Stop();
    // From here on its state is ours. What it had queued runs here, and
    // nothing starts more I/O: the ops in flight finish, and so do the
    // notices and scans they were for.
    reclaim_stopping_ = true;
    for (auto& task : left) task();
    reclaim_.Drain();
    for (auto& [scan, job] : scan_jobs_) {
        if (!job.stopped) job.done(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    scan_jobs_.clear();
    notice_jobs_.clear();
    reclaim_.Exit();
}

void BucketLocalEngine::Close() {
    io_thread_.Stop([this] { inbox_->Signal(); });
    // Answers to notices from now on, like the workers' results, wait in
    // the inbox and are ignored.
    StopReclaim();
    workers_.Stop();
    std::deque<Event> pending = inbox_->Close();
    if (!open_) {
        return;
    }
    closing_ = true;
    // What the workers finished resumes first: it may start I/O. Work
    // handed to workers from now on runs on this thread, and so do its
    // results, the inbox being closed.
    std::deque<Event> requests;
    for (auto& event : pending) {
        if (auto* task = std::get_if<detail::TaskDone>(&event)) {
            task->run();
        } else {
            requests.push_back(std::move(event));
        }
    }
    // Let the bucket writes and the reads in flight finish, the queued ones
    // too; their callbacks run here. Written buckets go into the index
    // whole.
    scheduler_->Unlimit();
    scheduler_->Dispatch();
    ring_.Drain();
    Install(SIZE_MAX);
    if (eviction_) {
        FinishEviction(/*commit=*/false, nullptr);
    }
    scan_cursors_.clear();
    std::unordered_map<uint64_t, Listing> listings;
    listings.swap(listings_);
    for (auto& [id, listing] : listings) {
        listing.done(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    purge_.clear();
    stale_entries_ = 0;
    std::map<uint64_t, PendingPut> puts;
    puts.swap(puts_);
    for (auto& [id, put] : puts) {
        for (size_t p = put.next_plan; p < put.plans.size(); ++p) {
            for (size_t index : put.plans[p].items) {
                put.results[index] = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
            }
        }
        put.request.done(std::move(put.results), std::move(put.locations));
    }
    free_buffers_.clear();
    installs_.clear();
    deleted_before_.clear();
    deletes_.clear();
    for (auto& event : requests) {
        detail::Fail(event, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    // kLru: the latest accesses, for the next Open. A write in flight was
    // finished by StopReclaim, into the other file; whether it worked is
    // not known here, so this one is written too.
    if (options_.eviction_order == EvictionOrder::kLru &&
        (access_dirty_ || access_writing_)) {
        const uint64_t seq = ++access_seq_;
        if (access_file::WriteNow(options_.path, seq,
                                  access_file::Encode(seq, access_))) {
            ++counters_.access_file_writes;
        } else {
            ++counters_.access_file_write_errors;
        }
    }
    for (auto& [id, bucket] : buckets_) {
        if (bucket.fd >= 0) {
            ::close(bucket.fd);
        }
    }
    buckets_.clear();
    order_.Reset(0);
    access_.clear();
    lru_.clear();
    open_files_ = 0;
    unallocated_bytes_ = releasing_bytes_ = 0;
    objects_.Clear();
    used_bytes_ = forever_bytes_ = disk_bytes_ = 0;
    ring_.Exit();
    fixed_ranges_.clear();
    free_blocks_.clear();
    block_pool_.reset();
    open_ = false;
    listener_ = nullptr;
    observer_.store(nullptr, std::memory_order_release);
    PublishStats();
}

// ---------------------------------------------------------------- submit/poll

void BucketLocalEngine::SubmitPut(std::vector<PutItem> items, Priority priority,
                                  PutDoneWithLocation done) {
    // Planned here, on the caller's thread: bucket ids are given out on the
    // IO thread, in arrival order.
    auto plan = std::make_shared<const PutPlan>(
        PlanPut(items, options_, value_unit_.load(std::memory_order_relaxed)));
    inbox_->Submit(detail::PutRequest{.items = std::move(items),
                                      .done = std::move(done),
                                      .priority = priority,
                                      .prepared = std::move(plan)});
}

void BucketLocalEngine::SubmitGet(std::vector<GetItem> items, Priority priority,
                                  GetItemDone item_done, GetDone done) {
    std::vector<size_t> hashes;
    hashes.reserve(items.size());
    for (const auto& item : items) hashes.push_back(HashKey(item.key));
    inbox_->Submit(
        detail::GetRequest{.items = std::move(items),
                           .item_done = std::move(item_done),
                           .done = std::move(done),
                           .priority = priority,
                           .submitted = std::chrono::steady_clock::now(),
                           .hashes = std::move(hashes)});
}

void BucketLocalEngine::SubmitDelete(std::vector<std::string> keys,
                                     DeleteDone done) {
    std::vector<size_t> hashes;
    hashes.reserve(keys.size());
    for (const auto& key : keys) hashes.push_back(HashKey(key));
    inbox_->Submit(detail::DeleteRequest{.keys = std::move(keys),
                                         .done = std::move(done),
                                         .hashes = std::move(hashes)});
}

void BucketLocalEngine::SubmitScan(ScanSink sink, ScanDone done) {
    inbox_->Submit(
        detail::ScanRequest{.sink = std::move(sink), .done = std::move(done)});
}

void BucketLocalEngine::SubmitClear(ClearDone done) {
    inbox_->Submit(detail::ClearRequest{.done = std::move(done)});
}

void BucketLocalEngine::SubmitListBuckets(BucketSink sink,
                                          ListBucketsDone done) {
    inbox_->Submit(detail::ListBucketsRequest{.sink = std::move(sink),
                                              .done = std::move(done)});
}

void BucketLocalEngine::SubmitReadBucketRange(uint64_t bucket_id,
                                              uint32_t seal_tag,
                                              std::vector<BucketRange> ranges,
                                              Priority priority,
                                              ReadBucketRangeDone done) {
    inbox_->Submit(detail::ReadBucketRangeRequest{.bucket_id = bucket_id,
                                                  .seal_tag = seal_tag,
                                                  .ranges = std::move(ranges),
                                                  .priority = priority,
                                                  .done = std::move(done)});
}

size_t BucketLocalEngine::PollOnce(size_t max_events) {
    inbox_->ClearSignal();
    if (!ring_.initialized()) {
        return 0;
    }
    using Clock = std::chrono::steady_clock;
    auto ns = [](Clock::duration d) {
        return static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(d).count());
    };
    const auto start = Clock::now();
    const size_t completions = ring_.Reap(max_events);
    const auto reaped = Clock::now();
    bool more = false;
    std::vector<Event> batch = inbox_->Take(max_events, &more);
    for (auto& event : batch) {
        Handle(event);
    }
    const auto requests = Clock::now();
    // Written keys into the index, and evicted keys out, a few at a time
    // between the requests; more each round while there is nothing else to
    // do.
    const size_t installed = Install(kInstallKeysPerRound);
    const auto install_end = Clock::now();
    // Keys leave the index as fast as they come in: evictions remove about
    // as many as installs add, so each installed key allows two removals.
    // A backlog would grow the index past its buckets and rehash it, a
    // long round.
    const size_t purged = Purge(kPurgeKeysPerRound + 2 * installed);
    const auto purge_end = Clock::now();
    // The disk queue's turn: what finished this round made room.
    scheduler_->Dispatch();
    ring_.Submit();
    // Eviction resumes when a backoff ends, whatever else comes in: the IO
    // thread wakes at least every 100 ms.
    if (evict_retry_ && !eviction_ && !EvictionBackingOff()) {
        evict_retry_ = false;
        RunPuts();
    }
    // kLru: the access file, every kAccessFileInterval while accesses
    // change. Here only a copy of access_ is made (16 B a bucket); the
    // reclaim thread writes it.
    if (options_.eviction_order == EvictionOrder::kLru && access_dirty_ &&
        !access_writing_ && start >= next_access_file_) {
        next_access_file_ = start + kAccessFileInterval;
        StartAccessFile(nullptr);
    }
    const size_t handled = completions + batch.size() + installed + purged;
    if (handled > 0) {
        const auto end = Clock::now();
        counters_.io_completions_ns += ns(reaped - start);
        counters_.io_requests_ns += ns(requests - reaped);
        counters_.io_install_ns += ns(install_end - requests);
        counters_.io_purge_ns += ns(purge_end - install_end);
        counters_.io_submit_ns += ns(end - purge_end);
        counters_.io_rounds.Add(ns(end - start));
        PublishStats();
    }
    // Keep the fd readable while work is left: events not taken, or
    // completions posted before the signal was cleared and not reaped.
    if (more || !inbox_->Empty() || ring_.Ready()) {
        inbox_->Signal();
    }
    return handled;
}

void BucketLocalEngine::Handle(Event& event) {
    std::visit(
        [this](auto& request) {
            using T = std::decay_t<decltype(request)>;
            if constexpr (std::is_same_v<T, detail::PutRequest>) {
                auto plan =
                    std::static_pointer_cast<const PutPlan>(request.prepared);
                PendingPut put{
                    .request = std::move(request),
                    .results = plan->results,
                    .locations = std::vector<Location>(plan->results.size()),
                    .plans = plan->plans};
                // Given out in arrival order, so that for a key the later
                // put has the larger id.
                for (auto& bucket : put.plans) {
                    bucket.bucket_id = next_bucket_id_++;
                }
                puts_.emplace(next_put_id_++, std::move(put));
                RunPuts();
            } else if constexpr (std::is_same_v<T, detail::GetRequest>) {
                HandleGet(request);
            } else if constexpr (std::is_same_v<T, detail::DeleteRequest>) {
                HandleDelete(request);
            } else if constexpr (std::is_same_v<T, detail::ScanRequest>) {
                HandleScan(request);
            } else if constexpr (std::is_same_v<T, detail::ClearRequest>) {
                HandleClear(request);
            } else if constexpr (std::is_same_v<T,
                                                detail::ListBucketsRequest>) {
                HandleListBuckets(request);
            } else if constexpr (std::is_same_v<
                                     T, detail::ReadBucketRangeRequest>) {
                HandleReadBucketRange(request);
            } else if constexpr (std::is_same_v<T, detail::TaskDone>) {
                request.run();
            } else {
                HandleEvictAnswer(request);
            }
        },
        event);
    PublishStats();
}

// ---------------------------------------------------------------- put

namespace {

// A value in one slice whose address is a multiple of `unit` is written
// straight from it, its last partial block included (see Assemble).
bool WrittenStraight(const PutItem& item, size_t unit) {
    return item.value.size() == 1 &&
           reinterpret_cast<uintptr_t>(item.value[0].ptr) % unit == 0;
}

}  // namespace

BucketLocalEngine::PutPlan BucketLocalEngine::PlanPut(
    const std::vector<PutItem>& items, const Options& options, size_t unit) {
    PutPlan out;
    out.results.assign(items.size(), ErrorCode::INTERNAL_ERROR);
    // A key given twice in one put: the last one is written.
    std::unordered_map<std::string_view, size_t> last;
    for (size_t i = 0; i < items.size(); ++i) {
        last[items[i].key] = i;
    }
    std::vector<std::pair<Ttl, std::vector<size_t>>> groups;
    for (size_t i = 0; i < items.size(); ++i) {
        const auto& item = items[i];
        if (item.key.empty() || item.meta.size() > kMaxMetaBytes) {
            out.results[i] = ErrorCode::INVALID_PARAMS;
            continue;
        }
        uint64_t size = 0;
        bool bad = false;
        for (const auto& slice : item.value) {
            bad |= slice.size > 0 && slice.ptr == nullptr;
            size += slice.size;
        }
        if (bad) {
            out.results[i] = ErrorCode::INVALID_PARAMS;
            continue;
        }
        if (size > options.capacity_bytes) {
            out.results[i] = ErrorCode::NO_AVAILABLE_HANDLE;
            continue;
        }
        if (last[item.key] != i) {
            out.results[i] = ErrorCode::OK;  // replaced by a later item
            continue;
        }
        auto group = std::find_if(groups.begin(), groups.end(),
                                  [&](auto& g) { return g.first == item.ttl; });
        if (group == groups.end()) {
            groups.emplace_back(item.ttl, std::vector<size_t>{});
            group = std::prev(groups.end());
        }
        group->second.push_back(i);
    }
    for (auto& [ttl, indices] : groups) {
        BucketPlan plan;
        plan.ttl = ttl;
        uint64_t aligned_values = 0;
        auto close_plan = [&] {
            // As fmt::PlanLayout lays it out.
            plan.file_bytes = fmt::AlignUp(aligned_values) +
                              fmt::AlignUp(plan.meta_len) + fmt::kBlock;
            plan.staged_bytes += fmt::AlignUp(aligned_values) - aligned_values;
            out.plans.push_back(std::move(plan));
            plan = BucketPlan{};
            plan.ttl = ttl;
            aligned_values = 0;
        };
        for (size_t index : indices) {
            const auto& item = items[index];
            uint64_t size = 0;
            for (const auto& slice : item.value) size += slice.size;
            if (!plan.items.empty() &&
                (plan.items.size() >= options.bucket_max_keys ||
                 plan.value_bytes + size > options.bucket_max_bytes)) {
                close_plan();
            }
            plan.items.push_back(index);
            plan.value_bytes += size;
            aligned_values += fmt::AlignUp(size, unit);
            plan.meta_len += fmt::RecordSize(item.key.size(), item.meta.size());
            // A value in one aligned slice is written whole from the
            // caller's memory (see Assemble); anything else is copied.
            if (!WrittenStraight(item, unit)) {
                plan.staged_bytes += fmt::AlignUp(size, unit);
            }
        }
        if (!plan.items.empty()) {
            close_plan();
        }
    }
    return out;
}

void BucketLocalEngine::RunPuts() {
    if (closing_) {
        return;
    }
    for (auto it = puts_.begin(); it != puts_.end();) {
        PendingPut& put = it->second;
        while (put.next_plan < put.plans.size() &&
               RoomToWrite(put.plans[put.next_plan].file_bytes)) {
            const PlanStart start = TryStartPlan(it->first, put);
            if (start == PlanStart::kWait) {
                break;
            }
        }
        if (put.next_plan == put.plans.size() && put.writes_in_flight == 0) {
            PendingPut finished = std::move(put);
            it = puts_.erase(it);
            PruneDeletes();
            PublishStats();
            finished.request.done(std::move(finished.results),
                                  std::move(finished.locations));
            continue;
        }
        ++it;
    }
    MaybeEvictByWatermark();
}

BucketLocalEngine::PlanStart BucketLocalEngine::TryStartPlan(uint64_t put_id,
                                                             PendingPut& put) {
    const BucketPlan& plan = put.plans[put.next_plan];
    auto fail_plan = [&](ErrorCode result) {
        for (size_t index : plan.items) put.results[index] = result;
        ++put.next_plan;
        return PlanStart::kFailed;
    };
    // The bucket's whole value bytes are reserved, those of the values it
    // replaces included: they are given back as it goes into the index.
    // Rewrites are rare; looking each key up here would cost the IO thread
    // more than the room they hold for a while. Forever values are the
    // exception: their limit is hard, they are few (forever_bytes_limit),
    // and rewriting one must fit in it.
    const bool forever = plan.ttl == kTtlForever;
    uint64_t old_bytes = 0, old_forever = 0;
    if (forever) {
        for (size_t index : plan.items) {
            const auto& key = put.request.items[index].key;
            const KeyRef ref{key, HashKey(key)};
            auto& shard = objects_.Shard(ref.hash);
            if (auto it = shard.find(ref); it != shard.end() &&
                                           !Stale(it->second) &&
                                           it->second.ttl == kTtlForever) {
                old_bytes += it->second.size;
                old_forever += it->second.size;
            }
        }
    }
    if (forever &&
        forever_bytes_ + reserved_forever_ - old_forever + plan.value_bytes >
            options_.forever_bytes_limit) {
        return fail_plan(ErrorCode::NO_AVAILABLE_HANDLE);
    }
    const uint64_t capacity = options_.capacity_bytes;
    const uint64_t disk_limit = options_.disk_bytes_limit;
    if (plan.value_bytes > capacity ||
        (disk_limit > 0 && plan.file_bytes > disk_limit)) {
        return fail_plan(ErrorCode::NO_AVAILABLE_HANDLE);
    }
    // What used and disk bytes must drop to for this bucket to fit next to
    // the writes in flight. `unreachable`: not even by evicting everything,
    // until writes in flight finish.
    EvictTarget target;
    bool unreachable = false;
    const uint64_t need_used = reserved_used_ + plan.value_bytes;
    if (used_bytes_ + need_used > capacity + old_bytes) {
        if (need_used > capacity + old_bytes) {
            unreachable = true;
        } else {
            target.used = capacity + old_bytes - need_used;
        }
    }
    // The values this bucket replaces keep their old bucket files until
    // those empty, so they free no disk bytes here.
    const uint64_t need_disk = reserved_disk_ + plan.file_bytes;
    if (disk_limit > 0 && disk_bytes_ + need_disk > disk_limit) {
        if (need_disk > disk_limit) {
            unreachable = true;
        } else {
            target.disk = disk_limit - need_disk;
        }
    }
    // Room on the file system, whatever disk_bytes_limit says: others may
    // share it. Files being written are not all allocated yet, and removed
    // ones not all freed.
    if (auto free = FreeDiskBytes()) {
        const uint64_t have = *free + releasing_bytes_;
        const uint64_t need =
            unallocated_bytes_ + plan.file_bytes + kMinFreeDiskBytes;
        if (have < need) {
            const uint64_t deficit = need - have;
            if (deficit > disk_bytes_) {
                unreachable = true;  // evicting all our files would not do
            } else {
                target.disk = std::min(target.disk, disk_bytes_ - deficit);
            }
        }
    }
    if (unreachable || Over(target)) {
        if (eviction_) {
            return PlanStart::kWait;  // retried when it is answered
        }
        if (!unreachable && !EvictionBackingOff()) {
            const auto start =
                StartEviction(target, /*allow_protected=*/true, put_id);
            if (start == EvictionStart::kPending) {
                return PlanStart::kWait;
            }
            if (start == EvictionStart::kDone) {
                return PlanStart::kRetry;
            }
        }
        if (!writes_.empty()) {
            // Their buckets become evictable, or free what they reserved,
            // when they finish; retried then.
            return PlanStart::kWait;
        }
        return fail_plan(ErrorCode::NO_AVAILABLE_HANDLE);
    }

    Write write;
    write.bucket_id = plan.bucket_id;
    write.put_id = put_id;
    write.plan = put.next_plan;
    write.reserved_used =
        plan.value_bytes - std::min(plan.value_bytes, old_bytes);
    write.reserved_disk = plan.file_bytes;
    write.reserved_forever =
        forever ? plan.value_bytes - std::min(plan.value_bytes, old_forever)
                : 0;
    ++put.next_plan;
    StartWrite(put_id, put, std::move(write));
    return PlanStart::kStarted;
}

void BucketLocalEngine::StartWrite(uint64_t put_id, PendingPut& put,
                                   Write write) {
    // Per bucket here; per key on a worker.
    const BucketPlan& plan = put.plans[write.plan];
    write.path = PathOf(write.bucket_id);
    write.file_size = plan.file_bytes;
    write.write_time_ms = ToMs(Now());
    write.buffer = AcquireBuffer(plan.staged_bytes +
                                 fmt::AlignUp(plan.meta_len) + fmt::kBlock);
    if (!write.buffer.data) {
        for (size_t index : plan.items) {
            put.results[index] = ErrorCode::INTERNAL_ERROR;
        }
        return;
    }
    auto job = std::make_shared<Assembly>(
        Assembly{.items = &put.request.items,
                 .indices = plan.items,
                 .ttl_ms = TtlToMs(plan.ttl),
                 .write_time_ms = write.write_time_ms,
                 .file_size = write.file_size,
                 .bucket_id = write.bucket_id,
                 .unit = value_unit_.load(std::memory_order_relaxed),
                 .buffer = write.buffer.data.get()});

    reserved_used_ += write.reserved_used;
    reserved_disk_ += write.reserved_disk;
    reserved_forever_ += write.reserved_forever;
    unallocated_bytes_ += write.file_size;
    write_bytes_in_flight_ += write.file_size;
    ++put.writes_in_flight;
    const uint64_t id = write.bucket_id;
    writes_.emplace(id, std::move(write));

    // Copying, checksumming, encoding and hashing the keys touch every
    // byte and every key: a worker does them, and the write resumes here.
    workers_.Post([this, id, job] {
        Assemble(*job);
        inbox_->Submit(detail::TaskDone{
            .run = [this, id, job] { Assembled(id, std::move(*job)); }});
    });
}

void BucketLocalEngine::Assemble(Assembly& a) {
    a.sizes.reserve(a.indices.size());
    a.records.reserve(a.indices.size());
    a.hashes.reserve(a.indices.size());
    for (size_t index : a.indices) {
        const auto& item = (*a.items)[index];
        uint64_t size = 0;
        for (const auto& slice : item.value) size += slice.size;
        a.sizes.push_back(size);
        a.records.push_back(fmt::Record{.key = item.key,
                                        .meta = item.meta,
                                        .size = size,
                                        .ttl_ms = a.ttl_ms,
                                        .write_time_ms = a.write_time_ms});
        a.hashes.push_back(HashKey(item.key));
    }
    a.meta_len = fmt::EncodedMetaSize(a.records);
    a.layout = fmt::PlanLayout(a.sizes, a.meta_len, a.unit);
    char* next = a.buffer;
    auto add_iov = [&](char* base, size_t length) {
        if (length == 0) return;
        if (!a.iovs.empty()) {
            iovec& last = a.iovs.back();
            if (static_cast<char*>(last.iov_base) + last.iov_len == base) {
                last.iov_len += length;
                return;
            }
        }
        a.iovs.push_back(iovec{base, length});
    };
    for (size_t i = 0; i < a.indices.size(); ++i) {
        const auto& item = (*a.items)[a.indices[i]];
        const uint64_t size = a.sizes[i];
        const uint64_t padded = fmt::AlignUp(size, a.unit);
        uint32_t crc = 0;
        if (WrittenStraight(item, a.unit)) {
            // Its last partial block too, with the bytes after it: the
            // value starts at a multiple of `unit`, which divides the page
            // size, so they lie in the page of its last byte and can be
            // read. They pad the value on disk and are never read back.
            const auto* src = static_cast<const char*>(item.value[0].ptr);
            crc = Crc32c(src, size);
            add_iov(const_cast<char*>(src), padded);
        } else {
            a.unaligned_bytes += size;
            char* p = next;
            for (const auto& slice : item.value) {
                const auto* src = static_cast<const char*>(slice.ptr);
                for (size_t done = 0; done < slice.size; done += kCopyChunk) {
                    const size_t n = std::min(kCopyChunk, slice.size - done);
                    std::memcpy(p, src + done, n);
                    crc = Crc32cExtend(crc, p, n);
                    p += n;
                }
            }
            std::memset(p, 0, padded - size);
            add_iov(next, padded);
            next += padded;
        }
        a.records[i].offset = a.layout.offsets[i];
        a.records[i].value_crc = crc;
    }
    // Zeros up to the meta region, which starts on a kBlock boundary.
    const uint64_t values_end =
        a.layout.offsets.empty()
            ? 0
            : a.layout.offsets.back() + fmt::AlignUp(a.sizes.back(), a.unit);
    const uint64_t gap = a.layout.meta_offset - values_end;
    std::memset(next, 0, gap);
    add_iov(next, gap);
    next += gap;
    char* meta = next;
    const uint64_t meta_bytes = fmt::AlignUp(a.meta_len);
    fmt::EncodeMeta(a.records, meta);
    std::memset(meta + a.meta_len, 0, meta_bytes - a.meta_len);
    add_iov(meta, meta_bytes);
    a.trailer = meta + meta_bytes;
    fmt::EncodeTrailer(
        fmt::Trailer{.entry_count = static_cast<uint32_t>(a.indices.size()),
                     .bucket_id = a.bucket_id,
                     .meta_offset = a.layout.meta_offset,
                     .meta_len = a.meta_len,
                     .meta_crc = Crc32c(meta, a.meta_len)},
        a.trailer);
    // The body in chunks of at most kWriteChunkBytes and kMaxIovs iovecs,
    // each a writev and one I/O of the disk queue: a whole bucket in one
    // would be over the queue's budget and have the disk to itself while it
    // is written, every read waiting (local-engine.md 3.4). An iovec is
    // split where a chunk ends: chunk ends are multiples of the unit, and so
    // are the iovecs' starts and lengths. Not write_fixed: it takes one
    // buffer, so a bucket would be hundreds of writes.
    std::vector<iovec> split;
    split.reserve(a.iovs.size() + a.iovs.size() / 8 + 1);
    WriteOp op{};
    uint64_t offset = 0;
    for (const iovec& v : a.iovs) {
        char* p = static_cast<char*>(v.iov_base);
        size_t left = v.iov_len;
        while (left > 0) {
            if (op.count == kMaxIovs || op.length == kWriteChunkBytes) {
                a.ops.push_back(op);
                op = WriteOp{.first = split.size(), .offset = offset};
            }
            const size_t n =
                std::min<size_t>(left, kWriteChunkBytes - op.length);
            split.push_back(iovec{p, n});
            ++op.count;
            op.length += n;
            offset += n;
            p += n;
            left -= n;
        }
    }
    if (op.count > 0) a.ops.push_back(op);
    a.iovs = std::move(split);
}

void BucketLocalEngine::Assembled(uint64_t id, Assembly assembly) {
    auto& w = writes_.at(id);
    w.records = std::move(assembly.records);
    w.hashes = std::move(assembly.hashes);
    w.iovs = std::move(assembly.iovs);
    w.ops = std::move(assembly.ops);
    w.trailer = assembly.trailer;
    counters_.unaligned_write_bytes += assembly.unaligned_bytes;

    const int flags = OpenFlags() | O_CREAT | O_EXCL;
    ring_.Queue(
        [path = w.path.c_str(), flags](io_uring_sqe* sqe) {
            io_uring_prep_openat(sqe, AT_FDCWD, path, flags, 0644);
        },
        [this, id](int fd) {
            if (fd < 0) {
                FinishWrite(id, ErrorCode::FILE_OPEN_FAIL);
                return;
            }
            auto& w = writes_.at(id);
            w.fd = fd;
            // Allocate first: a direct write past the end of the file has to
            // allocate extents under the inode lock and cannot run without
            // waiting.
            ring_.Queue(
                [fd, size = w.file_size](io_uring_sqe* sqe) {
                    io_uring_prep_fallocate(sqe, fd, 0, 0, size);
                },
                [this, id](int result) {
                    auto& w = writes_.at(id);
                    w.allocated = true;
                    unallocated_bytes_ -= w.file_size;
                    if (result == -ENOSPC || result == -EDQUOT) {
                        // The file system filled under us, by others or
                        // past disk_bytes_limit: the free space check
                        // evicts for the next bucket.
                        FinishWrite(id, ErrorCode::NO_AVAILABLE_HANDLE);
                    } else if (result < 0) {
                        FinishWrite(id, ErrorCode::FILE_WRITE_FAIL);
                    } else {
                        WriteBody(id);
                    }
                });
        });
}

void BucketLocalEngine::WriteBody(uint64_t bucket_id) {
    auto& w = writes_.at(bucket_id);
    // Each chunk an I/O of the disk queue, at the put's priority, queued in
    // order: they start in order. The trailer follows once all are written.
    w.ops_left = w.ops.size();
    const Priority priority = puts_.at(w.put_id).request.priority;
    for (size_t i = 0; i < w.ops.size(); ++i) {
        scheduler_->Queue(priority, detail::IoKind::kWrite, w.ops[i].length,
                          [this, bucket_id, i] { StartChunk(bucket_id, i); });
    }
}

void BucketLocalEngine::StartChunk(uint64_t bucket_id, size_t index) {
    auto& w = writes_.at(bucket_id);
    {
        const WriteOp& op = w.ops[index];
        ring_.Queue(
            [fd = w.fd, iovs = w.iovs.data() + op.first, count = op.count,
             offset = op.offset](io_uring_sqe* sqe) {
                io_uring_prep_writev(sqe, fd, iovs, count, offset);
                // On an io-wq thread, never inline: a direct write into
                // fallocated (unwritten) extents may wait for the journal or
                // for free device tags, and the IO thread must not.
                sqe->flags |= IOSQE_ASYNC;
            },
            [this, bucket_id, length = op.length](int result) {
                scheduler_->Finish(detail::IoKind::kWrite, length);
                auto& w = writes_.at(bucket_id);
                // Direct writes to an allocated range do not come back short
                // but on an error; a short one fails the bucket.
                if (result < 0 || static_cast<uint64_t>(result) != length) {
                    w.failed = true;
                }
                if (--w.ops_left > 0) {
                    return;
                }
                if (w.failed) {
                    FinishWrite(bucket_id, ErrorCode::FILE_WRITE_FAIL);
                } else {
                    SyncAndWriteTrailer(bucket_id);
                }
            });
    }
}

void BucketLocalEngine::SyncAndWriteTrailer(uint64_t bucket_id) {
    auto& w = writes_.at(bucket_id);
    ring_.Queue(
        [fd = w.fd](io_uring_sqe* sqe) {
            io_uring_prep_fsync(sqe, fd, IORING_FSYNC_DATASYNC);
        },
        [this, bucket_id](int result) {
            if (result < 0) {
                FinishWrite(bucket_id, ErrorCode::FILE_WRITE_FAIL);
                return;
            }
            auto& w = writes_.at(bucket_id);
            ring_.Queue(
                [fd = w.fd, trailer = w.trailer,
                 offset = w.file_size - fmt::kBlock](io_uring_sqe* sqe) {
                    io_uring_prep_write(sqe, fd, trailer, fmt::kBlock, offset);
                    sqe->flags |= IOSQE_ASYNC;  // as the body
                },
                [this, bucket_id](int result) {
                    FinishWrite(bucket_id,
                                result == static_cast<int>(fmt::kBlock)
                                    ? ErrorCode::OK
                                    : ErrorCode::FILE_WRITE_FAIL);
                });
        });
}

void BucketLocalEngine::FinishWrite(uint64_t bucket_id, ErrorCode result) {
    auto node = writes_.extract(bucket_id);
    Write& write = node.mapped();
    write_bytes_in_flight_ -= write.file_size;
    if (!write.allocated) {
        unallocated_bytes_ -= write.file_size;
    }
    ReleaseBuffer(std::move(write.buffer));
    PendingPut& put = puts_.at(write.put_id);
    const BucketPlan& plan = put.plans[write.plan];
    if (result == ErrorCode::OK) {
        StartInstall(write, put, plan);  // its reservation goes along
        return;
    }
    reserved_used_ -= write.reserved_used;
    reserved_disk_ -= write.reserved_disk;
    reserved_forever_ -= write.reserved_forever;
    for (size_t index : plan.items) put.results[index] = result;
    counters_.write_errors += plan.items.size();
    if (write.fd >= 0) {
        QueueClose(write.fd, nullptr);
    }
    ring_.Queue(
        [path = std::move(write.path)](io_uring_sqe* sqe) {
            io_uring_prep_unlinkat(sqe, AT_FDCWD, path.c_str(), 0);
        },
        [](int) {});
    --put.writes_in_flight;
    RunPuts();
}

void BucketLocalEngine::StartInstall(Write& write, PendingPut& put,
                                     const BucketPlan& plan) {
    const TimePoint written = FromMs(write.write_time_ms);
    Bucket bucket;
    bucket.id = write.bucket_id;
    bucket.fd = write.fd;
    bucket.file_size = write.file_size;
    bucket.forever = plan.ttl == kTtlForever;
    bucket.protected_until = ProtectedUntil(written, plan.ttl);
    bucket.last_access = written;
    bucket.written = written;
    bucket.trailer = *fmt::DecodeTrailer(write.trailer);
    bucket.slots.resize(write.records.size());
    bucket.installing = true;
    auto& b = buckets_.emplace(bucket.id, std::move(bucket)).first->second;
    AddOpenFile(b);
    disk_bytes_ += write.file_size;
    reserved_disk_ -= write.reserved_disk;
    // Its trailer is written: it reads whole, and is found at Open.
    NotifySealed(b);
    installs_.push_back(Installing{.bucket_id = write.bucket_id,
                                   .put_id = write.put_id,
                                   .plan = write.plan,
                                   .ttl = plan.ttl,
                                   .records = std::move(write.records),
                                   .hashes = std::move(write.hashes),
                                   .reserved_used = write.reserved_used,
                                   .reserved_forever = write.reserved_forever});
    (void)put;
    TrimOpenFiles();
}

size_t BucketLocalEngine::Install(size_t max) {
    size_t n = 0;
    while (n < max && !installs_.empty()) {
        Installing& job = installs_.front();
        PendingPut& put = puts_.at(job.put_id);
        const BucketPlan& plan = put.plans[job.plan];
        const uint64_t id = job.bucket_id;
        auto found = buckets_.find(id);
        // Gone only when a Clear came meanwhile: its keys stay out.
        Bucket* b = found != buckets_.end() && !found->second.dead
                        ? &found->second
                        : nullptr;
        const bool forever = job.ttl == kTtlForever;
        for (; job.next < job.records.size() && n < max; ++job.next, ++n) {
            const size_t i = job.next;
            auto& record = job.records[i];
            put.results[plan.items[i]] = ErrorCode::OK;
            // Its reservation becomes used bytes, or goes.
            const uint64_t used = std::min(record.size, job.reserved_used);
            const uint64_t kept = std::min(record.size, job.reserved_forever);
            job.reserved_used -= used;
            job.reserved_forever -= kept;
            reserved_used_ -= used;
            reserved_forever_ -= kept;
            if (b == nullptr || job.put_id < cleared_before_) {
                continue;  // cleared after this put was submitted
            }
            if (!deleted_before_.empty()) {
                if (auto deleted = deleted_before_.find(record.key);
                    deleted != deleted_before_.end() &&
                    job.put_id < deleted->second) {
                    continue;  // deleted after this put was submitted
                }
            }
            const KeyRef ref{record.key, job.hashes[i]};
            auto& shard = objects_.Shard(ref.hash);
            auto it = shard.find(ref);
            if (it != shard.end()) {
                if (it->second.bucket_id > id) {
                    // A later put of the key finished first; it stays.
                    continue;
                }
                ReleaseEntry(it->second);
            } else {
                // The key is copied here: index memory is allocated on the
                // IO thread only (see IoThread).
                it = objects_
                         .TryEmplace(shard, HashedKey{std::string(record.key),
                                                      ref.hash})
                         .first;
            }
            Entry& entry = it->second;
            entry.bucket_id = id;
            entry.offset = record.offset;
            entry.size = record.size;
            entry.value_crc = record.value_crc;
            entry.slot = static_cast<uint32_t>(i);
            entry.ttl = job.ttl;
            entry.protected_until = b->protected_until;
            put.locations[plan.items[i]] =
                Location{.bucket_id = id, .offset = record.offset};
            b->slots[i] = Slot{.last_access = b->last_access, .live = true};
            ++b->live_keys;
            b->live_bytes += record.size;
            used_bytes_ += record.size;
            if (forever) {
                forever_bytes_ += record.size;
            }
        }
        if (job.next < job.records.size()) {
            break;  // the rest next round
        }
        reserved_used_ -= job.reserved_used;
        reserved_forever_ -= job.reserved_forever;
        if (b != nullptr) {
            b->installing = false;
            if (b->live_keys == 0) {
                RemoveBucket(id);  // every key in it was written again
            } else {
                AddToOrder(*b);
            }
        }
        installs_.pop_front();
        --put.writes_in_flight;
        RunPuts();
    }
    return n;
}

void BucketLocalEngine::PruneDeletes() {
    const uint64_t oldest = puts_.empty() ? next_put_id_ : puts_.begin()->first;
    while (!deletes_.empty() && deletes_.front().first <= oldest) {
        auto& [before, key] = deletes_.front();
        if (auto it = deleted_before_.find(key);
            it != deleted_before_.end() && it->second == before) {
            deleted_before_.erase(it);
        }
        deletes_.pop_front();
    }
}

BucketLocalEngine::Buffer BucketLocalEngine::AcquireBuffer(size_t size) {
    // The smallest free buffer that is large enough.
    auto best = free_buffers_.end();
    for (auto it = free_buffers_.begin(); it != free_buffers_.end(); ++it) {
        if (it->size >= size &&
            (best == free_buffers_.end() || it->size < best->size)) {
            best = it;
        }
    }
    if (best != free_buffers_.end()) {
        Buffer buffer = std::move(*best);
        free_buffers_.erase(best);
        return buffer;
    }
    // Rounded up, so that buffers of buckets of slightly different sizes
    // can be reused for each other.
    const size_t rounded = (size + (1 << 20) - 1) & ~size_t{(1 << 20) - 1};
    return Buffer{.data = AllocateAligned(rounded), .size = rounded};
}

void BucketLocalEngine::ReleaseBuffer(Buffer buffer) {
    if (!buffer.data) {
        return;
    }
    free_buffers_.push_back(std::move(buffer));
    if (free_buffers_.size() > kKeptWriteBuffers) {
        auto smallest = std::min_element(
            free_buffers_.begin(), free_buffers_.end(),
            [](const Buffer& a, const Buffer& b) { return a.size < b.size; });
        free_buffers_.erase(smallest);
    }
}

BucketLocalEngine::Block BucketLocalEngine::AcquireBlock() {
    if (free_blocks_.empty()) {
        Block block;
        block.owned = AllocateAligned(fmt::kBlock);
        block.data = block.owned.get();
        return block;
    }
    Block block{.data = free_blocks_.back()};
    free_blocks_.pop_back();
    return block;
}

void BucketLocalEngine::ReleaseBlock(Block block) {
    if (block && !block.owned) {
        free_blocks_.push_back(block.data);
    }
}

tl::expected<void, ErrorCode> BucketLocalEngine::RegisterFixedBuffers() {
    // Index 0 is the block pool; the caller's ranges follow, cut to the
    // kernel's limit on one buffer.
    block_pool_ = AllocateAligned(kBlockPoolBlocks * fmt::kBlock);
    if (!block_pool_) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    std::vector<iovec> buffers{
        iovec{block_pool_.get(), kBlockPoolBlocks * fmt::kBlock}};
    for (size_t k = 0; k < kBlockPoolBlocks; ++k) {
        free_blocks_.push_back(block_pool_.get() + k * fmt::kBlock);
    }
    for (const Slice& slice : options_.fixed_buffers) {
        if (slice.ptr == nullptr || slice.size == 0) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        auto* p = static_cast<char*>(slice.ptr);
        for (size_t done = 0; done < slice.size; done += kMaxFixedBytes) {
            const size_t n = std::min(kMaxFixedBytes, slice.size - done);
            fixed_ranges_.push_back(
                FixedRange{.begin = reinterpret_cast<uintptr_t>(p + done),
                           .end = reinterpret_cast<uintptr_t>(p + done + n),
                           .index = static_cast<int>(buffers.size())});
            buffers.push_back(iovec{p + done, n});
        }
    }
    std::sort(fixed_ranges_.begin(), fixed_ranges_.end(),
              [](const FixedRange& a, const FixedRange& b) {
                  return a.begin < b.begin;
              });
    if (ring_.RegisterBuffers(buffers) < 0) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return {};
}

int BucketLocalEngine::FixedIndex(const void* p, size_t length) const {
    const auto begin = reinterpret_cast<uintptr_t>(p);
    auto it = std::upper_bound(
        fixed_ranges_.begin(), fixed_ranges_.end(), begin,
        [](uintptr_t v, const FixedRange& range) { return v < range.begin; });
    if (it == fixed_ranges_.begin()) {
        return -1;
    }
    --it;
    return begin + length <= it->end ? it->index : -1;
}

// ---------------------------------------------------------------- eviction

void BucketLocalEngine::MaybeEvictByWatermark() {
    // Watermark eviction keeps protected buckets: they only go when a write
    // has no other room. It starts above the high watermark and goes on
    // down to the low one: an eviction takes at most kEvictChunkKeys keys,
    // and the next one, started when its answer comes, still aims at low
    // although usage is under high by then.
    const uint64_t disk_limit = options_.disk_bytes_limit;
    const auto used_low =
        static_cast<uint64_t>(options_.low_watermark * options_.capacity_bytes);
    const auto disk_low =
        static_cast<uint64_t>(options_.low_watermark * disk_limit);
    while (!eviction_ && !EvictionBackingOff()) {
        const bool in_wave = evict_used_to_low_ || evict_disk_to_low_;
        if (used_bytes_ > options_.high_watermark * options_.capacity_bytes) {
            evict_used_to_low_ = true;
        } else if (used_bytes_ <= used_low) {
            evict_used_to_low_ = false;
        }
        if (disk_limit > 0 &&
            disk_bytes_ > options_.high_watermark * disk_limit) {
            evict_disk_to_low_ = true;
        } else if (disk_limit == 0 || disk_bytes_ <= disk_low) {
            evict_disk_to_low_ = false;
        }
        if (!in_wave && (evict_used_to_low_ || evict_disk_to_low_)) {
            wave_kept_bytes_ = 0;
            wave_unconditional_ = false;
            wave_target_bytes_ =
                std::max(evict_used_to_low_ && used_bytes_ > used_low
                             ? used_bytes_ - used_low
                             : 0,
                         evict_disk_to_low_ && disk_bytes_ > disk_low
                             ? disk_bytes_ - disk_low
                             : 0);
        }
        EvictTarget target;
        if (evict_used_to_low_) target.used = used_low;
        if (evict_disk_to_low_) target.disk = disk_low;
        if (!Over(target)) {
            return;
        }
        const EvictionStart start =
            StartEviction(target, /*allow_protected=*/false, /*for_put=*/0);
        if (start == EvictionStart::kNothingToEvict) {
            // Only protected buckets left: wait for the next time usage
            // goes above high rather than look again after every put.
            evict_used_to_low_ = evict_disk_to_low_ = false;
        }
        if (start != EvictionStart::kDone) {
            return;
        }
    }
}

bool BucketLocalEngine::Over(const EvictTarget& target) const {
    return used_bytes_ > target.used || disk_bytes_ > target.disk;
}

void BucketLocalEngine::Touch(Bucket& bucket, TimePoint when) {
    bucket.last_access = std::max(bucket.last_access, when);
    if (options_.eviction_order == EvictionOrder::kLru &&
        bucket.order.linked()) {
        order_.Touch(bucket, detail::MinuteOf(when));
        RecordAccess(bucket);
    }
}

void BucketLocalEngine::TrackAccess(Bucket& bucket) {
    assert(bucket.access_slot == kNoAccessSlot);
    bucket.access_slot = static_cast<uint32_t>(access_.size());
    access_.push_back({.bucket_id = bucket.id,
                       .access_s = access_file::ToSeconds(bucket.last_access)});
    access_dirty_ = true;
}

void BucketLocalEngine::UntrackAccess(Bucket& bucket) {
    const uint32_t slot = bucket.access_slot;
    assert(slot < access_.size());
    bucket.access_slot = kNoAccessSlot;
    if (slot + 1 != access_.size()) {
        access_[slot] = access_.back();
        auto moved = buckets_.find(access_[slot].bucket_id);
        assert(moved != buckets_.end());
        moved->second.access_slot = slot;
    }
    access_.pop_back();
    access_dirty_ = true;
}

void BucketLocalEngine::RecordAccess(Bucket& bucket) {
    if (bucket.access_slot == kNoAccessSlot) {
        return;
    }
    const uint32_t s = access_file::ToSeconds(bucket.last_access);
    auto& record = access_[bucket.access_slot];
    if (record.access_s != s) {
        record.access_s = s;
        access_dirty_ = true;
    }
}

void BucketLocalEngine::StartAccessFile(std::function<void(bool)> done) {
    access_writing_ = true;
    access_dirty_ = false;
    const uint64_t seq = ++access_seq_;
    auto records =
        std::make_shared<const std::vector<access_file::Record>>(access_);
    // The reclaim thread runs while the IO thread does (Close stops this
    // one first).
    reclaim_.Post([this, seq, records,
                   path = options_.path + "/" + access_file::FileName(seq),
                   done = std::move(done)] {
        WriteAccessFile(seq, *records, path, done);
    });
}

void BucketLocalEngine::WriteAccessFile(
    uint64_t seq, const std::vector<access_file::Record>& records,
    const std::string& path, std::function<void(bool)> done) {
    // Back on the IO thread (or in Close, which runs what is left). `tried`:
    // false when the engine closed before the write began; Close writes
    // the file itself then, and it is no error.
    auto finish = [this, done = std::move(done)](bool ok, bool tried = true) {
        PostIo([this, ok, tried, done] {
            access_writing_ = false;
            if (ok) {
                ++counters_.access_file_writes;
            } else {
                if (tried) ++counters_.access_file_write_errors;
                access_dirty_ = true;  // tried again next time
            }
            if (done) done(ok);
        });
    };
    if (reclaim_stopping_) {
        finish(false, /*tried=*/false);
        return;
    }
    auto data =
        std::make_shared<const std::string>(access_file::Encode(seq, records));
    Ring& ring = reclaim_.ring();
    // Truncated first: a write cut short leaves it failing its crc, and the
    // other file is used.
    ring.Queue(
        [path](io_uring_sqe* sqe) {
            // `path` lives in the op until it completes.
            io_uring_prep_openat(sqe, AT_FDCWD, path.c_str(),
                                 O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC,
                                 0644);
        },
        [this, data, finish](int fd) {
            if (fd < 0) {
                finish(false);
                return;
            }
            auto close_then = [this, fd, finish](bool ok) {
                reclaim_.ring().Queue(
                    [fd](io_uring_sqe* sqe) { io_uring_prep_close(sqe, fd); },
                    [finish, ok](int result) { finish(ok && result == 0); });
            };
            reclaim_.ring().Queue(
                [fd, data](io_uring_sqe* sqe) {
                    io_uring_prep_write(sqe, fd, data->data(),
                                        static_cast<unsigned>(data->size()), 0);
                },
                [this, fd, data, close_then](int written) {
                    if (written < 0 ||
                        static_cast<size_t>(written) != data->size()) {
                        close_then(false);
                        return;
                    }
                    reclaim_.ring().Queue(
                        [fd](io_uring_sqe* sqe) {
                            io_uring_prep_fsync(sqe, fd, IORING_FSYNC_DATASYNC);
                        },
                        [close_then](int result) { close_then(result == 0); });
                });
        });
}

void BucketLocalEngine::WriteAccessFileForTest(std::function<void(bool)> done) {
    PostIo([this, done = std::move(done)]() mutable {
        if (options_.eviction_order != EvictionOrder::kLru || access_writing_) {
            done(false);
            return;
        }
        StartAccessFile(std::move(done));
    });
}

void BucketLocalEngine::RaiseAccessForTest(std::string key, TimePoint when,
                                           std::function<void(bool)> done) {
    PostIo([this, key = std::move(key), when, done = std::move(done)] {
        bool moved = false;
        const KeyRef ref{key, HashKey(key)};
        auto& shard = objects_.Shard(ref.hash);
        if (auto it = shard.find(ref);
            it != shard.end() && !Stale(it->second)) {
            Bucket& bucket = buckets_.at(it->second.bucket_id);
            if (options_.eviction_order == EvictionOrder::kLru &&
                bucket.order.linked()) {
                moved = order_.MoveTo(bucket, detail::MinuteOf(when),
                                      detail::MinuteOf(Now())) ==
                        decltype(order_)::Move::kMoved;
                if (moved) {
                    bucket.last_access = std::max(bucket.last_access, when);
                    RecordAccess(bucket);
                }
            }
        }
        done(moved);
    });
}

BucketLocalEngine::TimePoint BucketLocalEngine::OrderTime(
    const Bucket& bucket) const {
    return options_.eviction_order == EvictionOrder::kLru ? bucket.last_access
                                                          : bucket.written;
}

void BucketLocalEngine::AddToOrder(Bucket& bucket) {
    if (bucket.forever) {
        return;  // never evicted
    }
    // At the end of the minute of its write (kLru: or of a read while its
    // keys went in), a moment ago.
    const int64_t minute = detail::MinuteOf(OrderTime(bucket));
    const int64_t now = detail::MinuteOf(Now());
    if (options_.eviction_order == EvictionOrder::kFifo) {
        // In write order: ahead of the few buckets of that minute written
        // later that finished first (by id, given out in write order).
        order_.Insert(bucket, minute, now, [&](const Bucket& other) {
            return other.id > bucket.id;
        });
    } else {
        order_.Insert(bucket, minute, now);
        TrackAccess(bucket);
    }
}

void BucketLocalEngine::OrderRecovered() {
    std::vector<Bucket*> live;
    live.reserve(buckets_.size());
    for (auto& [id, bucket] : buckets_) {
        if (!bucket.dead && !bucket.forever) live.push_back(&bucket);
    }
    // kLru: reads before the restart from the access file, up to
    // kAccessFileInterval old; a bucket it does not have (written since, or
    // the file damaged or absent) keeps the latest write of its values.
    const bool lru = options_.eviction_order == EvictionOrder::kLru;
    access_.clear();
    if (lru) {
        if (auto snapshot = access_file::Load(options_.path)) {
            access_seq_ = snapshot->seq;
            auto& records = snapshot->records;
            std::sort(records.begin(), records.end(),
                      [](const auto& a, const auto& b) {
                          return a.bucket_id < b.bucket_id;
                      });
            for (Bucket* bucket : live) {
                auto it =
                    std::lower_bound(records.begin(), records.end(), bucket->id,
                                     [](const auto& r, uint64_t id) {
                                         return r.bucket_id < id;
                                     });
                if (it == records.end() || it->bucket_id != bucket->id) {
                    continue;
                }
                const TimePoint at = access_file::FromSeconds(it->access_s);
                if (at > bucket->last_access) {
                    bucket->last_access = at;
                    ++counters_.access_file_recovered_buckets;
                }
            }
        }
    }
    // Sorted, so that each minute's buckets go in their order (and those
    // before the window into its before_, in order).
    std::sort(live.begin(), live.end(),
              [this](const Bucket* a, const Bucket* b) {
                  const TimePoint ta = OrderTime(*a), tb = OrderTime(*b);
                  return ta != tb ? ta < tb : a->id < b->id;
              });
    const int64_t now = detail::MinuteOf(Now());
    order_.Reset(now);
    for (Bucket* bucket : live) {
        order_.Insert(*bucket, detail::MinuteOf(OrderTime(*bucket)), now);
        if (lru) TrackAccess(*bucket);
    }
}

BucketLocalEngine::EvictionStart BucketLocalEngine::StartEviction(
    const EvictTarget& target, bool allow_protected, uint64_t for_put) {
    if (!Over(target)) {
        return EvictionStart::kDone;
    }
    uint64_t freed_used = 0, freed_disk = 0, keys = 0;
    Eviction eviction{.id = next_eviction_id_++, .for_put = for_put};
    std::vector<BucketRef> notice;
    // A bucket goes whole: all its live values, and its file's disk bytes.
    // What the IO thread hands over is per bucket, not per key: the reclaim
    // thread reads the keys from the meta region.
    auto take = [&](Bucket& bucket) {
        bucket.evicting = true;
        eviction.buckets.push_back(bucket.id);
        notice.push_back(RefOf(bucket));
        freed_used += bucket.live_bytes;
        freed_disk += bucket.file_size;
        keys += bucket.live_keys;
    };
    auto full = [&] {
        return (used_bytes_ - freed_used <= target.used &&
                disk_bytes_ - freed_disk <= target.disk) ||
               keys >= kEvictChunkKeys;
    };
    auto candidate = [](const Bucket& bucket) {
        return !bucket.dead && !bucket.evicting && !bucket.forever &&
               bucket.live_keys > 0;
    };
    const TimePoint now = Now();
    const int64_t now_minute = detail::MinuteOf(now);
    // kLru, by watermark: the listener may keep a bucket (OnEvictingGroups).
    // Not for a put waiting for room, nor once the wave kept too much
    // (wave_kept_bytes_).
    const bool lru = options_.eviction_order == EvictionOrder::kLru;
    const bool may_keep = lru && for_put == 0 && !wave_unconditional_;
    // Unprotected buckets in eviction order, from the front until enough is
    // taken; then on past them as if the whole wave went in this one: the
    // first bucket it could take is the front of the next one, and the first
    // it would not take is the wave's boundary. A bucket the listener keeps
    // must have been accessed after the boundary's minute: moved there, it
    // is past all this wave evicts, and not asked again in it. One that was
    // not would be evicted later in the wave whatever its access.
    std::optional<int64_t> next_minute, boundary_minute, last_minute;
    uint64_t past_used = 0, past_disk = 0;  // of the buckets walked past
    size_t looked_past = 0;
    auto wave_reached = [&] {
        const uint64_t used = freed_used + past_used;
        const uint64_t disk = freed_disk + past_disk;
        return (used_bytes_ <= target.used ||
                used_bytes_ - target.used <= used) &&
               (disk_bytes_ <= target.disk ||
                disk_bytes_ - target.disk <= disk);
    };
    order_.ForEach(now_minute, [&](Bucket& bucket) {
        const bool takeable =
            candidate(bucket) && bucket.protected_until <= now;
        if (!full()) {
            if (takeable) take(bucket);
            return true;
        }
        if (takeable) {
            if (!next_minute) {
                next_minute = bucket.order.minute;
                if (!may_keep) return false;
            }
            if (wave_reached()) {
                boundary_minute = bucket.order.minute;
                return false;
            }
            last_minute = bucket.order.minute;
            past_used += bucket.live_bytes;
            past_disk += bucket.file_size;
        }
        return ++looked_past < kBoundaryLookahead;
    });
    // Short of it (the lookahead or the order ran out): the furthest bucket
    // seen bounds what is kept, less tightly.
    if (may_keep && !boundary_minute && last_minute) {
        boundary_minute = last_minute;
        ++counters_.evict_boundary_short;
    }
    if (!full() && allow_protected) {
        // Out of unprotected ones, when a write has no other room: protected
        // ones too, in the same order. Protection holds as long as eviction
        // keeps up, which it does when capacity fits the load.
        order_.ForEach(now_minute, [&](Bucket& bucket) {
            if (full()) return false;
            if (candidate(bucket)) take(bucket);
            return true;
        });
    }
    if (eviction.buckets.empty()) {
        return EvictionStart::kNothingToEvict;
    }
    if (next_minute) {
        counters_.evict_front_age_s = std::max<int64_t>(
            0, std::chrono::duration_cast<std::chrono::seconds>(
                   now - TimePoint(std::chrono::minutes(*next_minute + 1)))
                   .count());
    }
    if (lru) {
        eviction.groups = true;
        if (may_keep && boundary_minute) {
            const TimePoint after =
                TimePoint(std::chrono::minutes(*boundary_minute + 1));
            if (now > after) {
                eviction.min_idle =
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        now - after);
            }
        }
        counters_.evict_min_idle_s =
            std::chrono::duration_cast<std::chrono::seconds>(eviction.min_idle)
                .count();
    }
    const uint64_t id = eviction.id;
    const bool groups = eviction.groups;
    const auto min_idle = eviction.min_idle;
    eviction_ = std::move(eviction);
    // Even without a listener: the answer brings the keys to purge.
    reclaim_.Post([this, listener = listener_, id, notice = std::move(notice),
                   groups, min_idle]() mutable {
        NoticeStart(id, listener, std::move(notice), groups, min_idle);
    });
    return EvictionStart::kPending;
}

BucketLocalEngine::BucketRef BucketLocalEngine::RefOf(
    const Bucket& bucket) const {
    return BucketRef{.id = bucket.id,
                     .path = PathOf(bucket.id),
                     .trailer = bucket.trailer,
                     .slots = bucket.slots};
}

void BucketLocalEngine::PostIo(std::function<void()> run) {
    Event event = detail::TaskDone{.run = std::move(run)};
    inbox_->Push(event);
}

void BucketLocalEngine::FinishEviction(bool commit,
                                       detail::EvictAnswer* answer) {
    // Few: an eviction is a handful of buckets.
    auto kept_idle =
        [&](uint64_t id) -> std::optional<std::chrono::milliseconds> {
        if (!commit || answer == nullptr) return std::nullopt;
        for (const auto& [kept, idle] : answer->kept) {
            if (kept == id) return idle;
        }
        return std::nullopt;
    };
    for (uint64_t id : eviction_->buckets) {
        auto it = buckets_.find(id);
        if (it == buckets_.end() || it->second.dead) {
            continue;
        }
        Bucket& bucket = it->second;
        bucket.evicting = false;
        if (const auto idle = kept_idle(id); idle && bucket.live_keys > 0) {
            KeepBucket(bucket, *idle);
            continue;
        }
        if (commit) {
            // Its entries go stale at once, without touching them: what is
            // left of them is erased by the purge, or when met.
            counters_.evicted_values += bucket.live_keys;
            stale_entries_ += bucket.live_keys;
            used_bytes_ -= bucket.live_bytes;
            bucket.live_keys = 0;
            bucket.live_bytes = 0;
        }
        // Emptied while the notice was out, by deletes or rewrites, or now.
        if (bucket.live_keys == 0) {
            RemoveBucket(id);
        }
    }
    if (commit) {
        ++counters_.evictions;
        if (answer != nullptr) {
            counters_.read_errors += answer->unread.size();
            for (auto& key : answer->keys) {
                purge_.push_back(std::move(key));
            }
        }
        if (!wave_unconditional_ && wave_kept_bytes_ > 0 &&
            wave_kept_bytes_ >=
                std::max(kKeptPerWave * static_cast<double>(wave_target_bytes_),
                         kUnconditionalFloor *
                             static_cast<double>(options_.capacity_bytes))) {
            wave_unconditional_ = true;
            ++counters_.evict_unconditional_waves;
        }
    }
    eviction_.reset();
}

void BucketLocalEngine::KeepBucket(Bucket& bucket,
                                   std::chrono::milliseconds idle) {
    bucket.kept = true;
    // Its values' next reads are the first since this keep: at most
    // bucket_max_keys flags, on the IO thread.
    for (Slot& slot : bucket.slots) slot.read_since_kept = false;
    ++counters_.evict_kept_buckets;
    counters_.evict_kept_bytes += bucket.live_bytes;
    wave_kept_bytes_ += bucket.live_bytes;
    const TimePoint now = Now();
    const TimePoint at =
        now - std::chrono::duration_cast<TimePoint::duration>(idle);
    if (at > bucket.last_access) bucket.last_access = at;
    if (options_.eviction_order == EvictionOrder::kLru &&
        bucket.order.linked()) {
        order_.MoveTo(bucket, detail::MinuteOf(at), detail::MinuteOf(now));
        RecordAccess(bucket);
    }
}

void BucketLocalEngine::HandleEvictAnswer(detail::EvictAnswer& answer) {
    if (!eviction_ || eviction_->id != answer.eviction_id) {
        return;
    }
    const uint64_t for_put = eviction_->for_put;
    const bool commit = answer.result == ErrorCode::OK;
    if (commit) {
        evict_backoff_ = std::chrono::milliseconds{0};
    } else {
        ++counters_.refused_evictions;
        evict_backoff_ = evict_backoff_.count() == 0
                             ? kEvictBackoffFirst
                             : std::min(2 * evict_backoff_, kEvictBackoffLast);
        evict_after_ = std::chrono::steady_clock::now() + evict_backoff_;
        evict_retry_ = true;
    }
    FinishEviction(commit, &answer);
    if (!commit && for_put != 0) {
        // The room this bucket waited for will not come now.
        if (auto it = puts_.find(for_put);
            it != puts_.end() &&
            it->second.next_plan < it->second.plans.size()) {
            auto& put = it->second;
            for (size_t index : put.plans[put.next_plan].items) {
                put.results[index] = ErrorCode::NO_AVAILABLE_HANDLE;
            }
            ++put.next_plan;
        }
    }
    PublishStats();
    RunPuts();
}

size_t BucketLocalEngine::Purge(size_t max) {
    size_t n = 0;
    for (; n < max && !purge_.empty(); ++n) {
        auto& [key, bucket_id] = purge_.front();
        const KeyRef ref{key, HashKey(key)};
        auto& shard = objects_.Shard(ref.hash);
        if (auto it = shard.find(ref);
            it != shard.end() && it->second.bucket_id == bucket_id) {
            EraseEntry(shard, it);  // stale: only the entry goes
        }
        purge_.pop_front();
    }
    return n;
}

// ---------------------------------------------------------------- bookkeeping

void BucketLocalEngine::EraseEntry(Index::Map& shard, Index::Map::iterator it) {
    const Entry entry = std::move(it->second);
    objects_.Erase(shard, it);
    ReleaseEntry(entry);
}

bool BucketLocalEngine::Stale(const Entry& entry) const {
    auto it = buckets_.find(entry.bucket_id);
    return it == buckets_.end() || it->second.dead;
}

void BucketLocalEngine::ReleaseEntry(const Entry& entry) {
    if (Stale(entry)) {
        --stale_entries_;  // counted when its bucket was evicted
        return;
    }
    used_bytes_ -= entry.size;
    if (entry.ttl == kTtlForever) {
        forever_bytes_ -= entry.size;
    }
    const uint64_t bucket_id = entry.bucket_id;
    const uint64_t size = entry.size;
    auto bucket = buckets_.find(bucket_id);
    if (bucket == buckets_.end()) {
        return;
    }
    --bucket->second.live_keys;
    bucket->second.live_bytes -= size;
    bucket->second.slots[entry.slot].live = false;
    if (bucket->second.live_keys == 0 && !bucket->second.evicting &&
        !bucket->second.installing) {
        RemoveBucket(bucket_id);
    }
}

void BucketLocalEngine::RemoveBucket(uint64_t id) {
    auto it = buckets_.find(id);
    if (it == buckets_.end() || it->second.dead) {
        return;
    }
    Bucket& bucket = it->second;
    bucket.dead = true;
    // Before its file goes; reads from now on find it dead.
    NotifyGone(id);
    disk_bytes_ -= bucket.file_size;
    if (bucket.order.linked()) {
        order_.Remove(bucket);
    }
    if (bucket.access_slot != kNoAccessSlot) {
        UntrackAccess(bucket);
    }
    std::string path = PathOf(id);
    if (recovering_ || closing_) {
        ::unlink(path.c_str());
    } else {
        // Its blocks are freed once it is unlinked and its fd, if any, is
        // closed; until then they count as releasing.
        bucket.release = std::make_shared<Release>(
            Release{.bytes = bucket.file_size,
                    .ops = 1 + (bucket.fd >= 0 || bucket.opening ? 1 : 0)});
        releasing_bytes_ += bucket.file_size;
        if (bucket.opening) {
            bucket.unlink_pending = true;  // unlinked once the open is done
        } else {
            ring_.Queue(
                [path = std::move(path)](io_uring_sqe* sqe) {
                    io_uring_prep_unlinkat(sqe, AT_FDCWD, path.c_str(), 0);
                },
                [this, release = bucket.release](int) { Released(release); });
        }
    }
    MaybeCloseBucket(bucket);
}

void BucketLocalEngine::MaybeCloseBucket(Bucket& bucket) {
    if (!bucket.dead || bucket.reads_in_flight > 0 || bucket.opening) {
        return;
    }
    if (bucket.fd >= 0) {
        lru_.erase(bucket.lru);
        --open_files_;
        if (recovering_ || closing_) {
            ::close(bucket.fd);
        } else {
            QueueClose(bucket.fd, bucket.release);
        }
    }
    assert(!bucket.order.linked());
    buckets_.erase(bucket.id);
}

void BucketLocalEngine::QueueClose(int fd, std::shared_ptr<Release> release) {
    ring_.Queue([fd](io_uring_sqe* sqe) { io_uring_prep_close(sqe, fd); },
                [this, release = std::move(release)](int) {
                    if (release) Released(release);
                });
}

void BucketLocalEngine::Released(const std::shared_ptr<Release>& release) {
    if (--release->ops == 0) {
        releasing_bytes_ -= release->bytes;
    }
}

void BucketLocalEngine::AddOpenFile(Bucket& bucket) {
    lru_.push_front(&bucket);
    bucket.lru = lru_.begin();
    ++open_files_;
}

void BucketLocalEngine::TrimOpenFiles() {
    // The least recently used first; a file being read stays open.
    for (auto it = lru_.end();
         open_files_ > max_open_files_ && it != lru_.begin();) {
        --it;
        Bucket& bucket = **it;
        if (bucket.reads_in_flight > 0 || bucket.dead) {
            continue;
        }
        const int fd = bucket.fd;
        bucket.fd = -1;
        it = lru_.erase(it);
        --open_files_;
        if (recovering_ || closing_) {
            ::close(fd);
        } else {
            QueueClose(fd, nullptr);
        }
    }
}

void BucketLocalEngine::WithFd(Bucket& bucket, std::function<void(int)> use) {
    if (bucket.fd >= 0) {
        lru_.splice(lru_.begin(), lru_, bucket.lru);
        use(bucket.fd);
        return;
    }
    bucket.fd_waiters.push_back(std::move(use));
    if (bucket.opening) {
        return;
    }
    bucket.opening = true;
    const uint64_t id = bucket.id;
    ring_.Queue(
        [path = PathOf(id), flags = OpenFlags()](io_uring_sqe* sqe) {
            // `path` lives in the op until it completes.
            io_uring_prep_openat(sqe, AT_FDCWD, path.c_str(), flags, 0);
        },
        [this, id](int result) {
            auto it = buckets_.find(id);
            Bucket& bucket = it->second;
            bucket.opening = false;
            if (result >= 0) {
                bucket.fd = result;
                AddOpenFile(bucket);
            } else if (bucket.release) {
                Released(bucket.release);  // no fd to close
            }
            if (bucket.unlink_pending) {
                bucket.unlink_pending = false;
                ring_.Queue(
                    [path = PathOf(id)](io_uring_sqe* sqe) {
                        io_uring_prep_unlinkat(sqe, AT_FDCWD, path.c_str(), 0);
                    },
                    [this, release = bucket.release](int) {
                        Released(release);
                    });
            }
            auto waiters = std::move(bucket.fd_waiters);
            bucket.fd_waiters.clear();
            // The waiters queue their reads and keep reads_in_flight up, so
            // the bucket stays until those finish.
            for (auto& use : waiters) {
                use(result);
            }
            if (auto again = buckets_.find(id); again != buckets_.end()) {
                MaybeCloseBucket(again->second);
            }
            TrimOpenFiles();
        });
}

std::optional<uint64_t> BucketLocalEngine::FreeDiskBytes() {
    std::optional<uint64_t> free;
    if (options_.free_disk_bytes) {
        free = options_.free_disk_bytes();
    } else {
        struct statvfs st{};
        if (::statvfs(options_.path.c_str(), &st) == 0) {
            free = static_cast<uint64_t>(st.f_bavail) * st.f_frsize;
        }
    }
    counters_.free_disk_bytes = free.value_or(0);
    return free;
}

void BucketLocalEngine::PublishStats() {
    Stats stats = counters_;
    stats.capacity_bytes = options_.capacity_bytes;
    stats.used_bytes = used_bytes_;
    stats.object_count = objects_.size() - stale_entries_;
    stats.unpurged_evicted_keys = stale_entries_;
    stats.index_buckets = objects_.buckets();
    stats.forever_bytes = forever_bytes_;
    stats.disk_bytes = disk_bytes_;
    stats.pending_puts = puts_.size();
    stats.file_count = buckets_.size();
    stats.open_files = open_files_;
    stats.zero_copy_alignment = value_unit_.load(std::memory_order_relaxed);
    if (scheduler_) scheduler_->Fill(stats);
    std::lock_guard lock(stats_mutex_);
    published_ = stats;
}

Stats BucketLocalEngine::GetStats() const {
    std::lock_guard lock(stats_mutex_);
    return published_;
}

BatchHint BucketLocalEngine::GetBatchHint() const {
    return BatchHint{.preferred_keys = options_.bucket_max_keys,
                     .preferred_bytes = options_.bucket_max_bytes};
}

uint64_t BucketLocalEngine::ReadCapacity(uint64_t value_size) const {
    // The blocks around the value. Values this engine writes start on a
    // block boundary; one more block covers any other start.
    const uint64_t unit = value_unit_.load(std::memory_order_relaxed);
    return fmt::AlignUp(value_size, unit) + unit;
}

// ---------------------------------------------------------------- get etc.

void BucketLocalEngine::HandleGet(detail::GetRequest& request) {
    if (request.submitted != std::chrono::steady_clock::time_point{}) {
        counters_.get_queue_wait.Add(static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - request.submitted)
                .count()));
    }
    // One value being read: one read, the whole blocks straight into the
    // destination and the last partial block through a staging block.
    static constexpr size_t kPieces = 2;
    struct ItemRead {
        // Kept until the read finishes: reads_in_flight holds it.
        Bucket* bucket = nullptr;
        uint64_t bucket_id = 0;
        uint32_t slot = 0;
        uint64_t size = 0;
        uint32_t crc = 0;
        uint32_t reads = 0;
        bool failed = false;
        // Where the value ends up in the destination.
        char* value = nullptr;
        // Bytes read straight to the start of the destination; the rest
        // comes from `tail`. Unused when the blocks around the value are
        // read into it whole.
        uint64_t whole = 0;
        // The destination is not aligned for direct I/O (or the value not
        // on a block boundary, and the destination too short for the
        // blocks around it): they are read into `staging`, the value at
        // `head` in it, and copied.
        AlignedBuffer staging;
        uint64_t head = 0;
        Block tail;
        // The whole blocks and `tail`, read in one readv: kept until the
        // read is done (the kernel takes them when it starts the read).
        std::array<iovec, kPieces> pieces{};
    };
    struct State {
        detail::GetRequest request;
        std::vector<ItemRead> reads;
        size_t remaining = 0;
        bool submitting = true;
    };
    auto state = std::make_shared<State>(State{.request = std::move(request)});
    auto& items = state->request.items;
    state->reads.resize(items.size());
    auto finish_item = [state](size_t index, ErrorCode result, Slice value) {
        if (state->request.item_done) {
            state->request.item_done(index, result, value);
        }
    };
    // Back on the IO thread once the value is in place (or the read
    // failed): updates the index and reports the item. `damaged`: the crc
    // did not match.
    auto finish = [this, state](size_t i, bool damaged) {
        ItemRead& read = state->reads[i];
        auto& item = state->request.items[i];
        ErrorCode code = ErrorCode::OK;
        if (read.failed) {
            code = ErrorCode::FILE_READ_FAIL;
            ++counters_.read_errors;
        } else if (damaged) {
            // Torn or damaged on disk: never hand it out, and stop indexing
            // it. The destination holds garbage now.
            code = ErrorCode::OBJECT_NOT_FOUND;
            ++counters_.corrupt_values;
            const KeyRef ref{item.key, HashKey(item.key)};
            auto& shard = objects_.Shard(ref.hash);
            if (auto it = shard.find(ref);
                it != shard.end() && it->second.bucket_id == read.bucket_id) {
                EraseEntry(shard, it);
            }
        } else {
            // A live slot is still the key's value: rewrites and deletes
            // clear it.
            Bucket& bucket = *read.bucket;
            if (!bucket.dead) {
                const TimePoint now = Now();
                Touch(bucket, now);
                if (Slot& slot = bucket.slots[read.slot]; slot.live) {
                    slot.last_access = now;
                    slot.read_since_write = true;
                    if (bucket.kept) {
                        ++counters_.evict_kept_reads;
                        if (!slot.read_since_kept) {
                            slot.read_since_kept = true;
                            ++counters_.evict_kept_first_reads;
                        }
                    }
                }
            }
        }
        ReleaseBlock(std::move(read.tail));
        read.staging.reset();
        --read.bucket->reads_in_flight;
        MaybeCloseBucket(*read.bucket);
        // Files kept open past the limit because they were being read.
        if (open_files_ > max_open_files_) {
            TrimOpenFiles();
        }
        PublishStats();
        if (state->request.item_done) {
            state->request.item_done(
                i, code,
                code == ErrorCode::OK ? Slice{read.value, read.size} : Slice{});
        }
        if (--state->remaining == 0 && !state->submitting) {
            state->request.done();
        }
    };
    // Runs when the last read of item `i` completes. A whole-value copy (the
    // destination was not aligned) and the crc check touch every byte: a
    // worker does them. The last partial block is small and copied here.
    auto complete = [this, state, finish](size_t i) {
        ItemRead& read = state->reads[i];
        char* dest = read.value;
        const bool verify = options_.verify_reads;
        if (read.failed) {
            finish(i, false);
            return;
        }
        if (!read.staging && !verify) {
            if (read.tail) {
                std::memcpy(dest + read.whole, read.tail.data,
                            read.size - read.whole);
            }
            finish(i, false);
            return;
        }
        // The worker reads only the buffers and the destination; `state`
        // stays alive through `finish`.
        workers_.Post([this, state, finish, i, dest, verify] {
            ItemRead& read = state->reads[i];
            if (read.staging) {
                std::memcpy(dest, read.staging.get() + read.head, read.size);
            } else if (read.tail) {
                std::memcpy(dest + read.whole, read.tail.data,
                            read.size - read.whole);
            }
            const bool damaged = verify && Crc32c(dest, read.size) != read.crc;
            inbox_->Submit(detail::TaskDone{
                .run = [finish, i, damaged] { finish(i, damaged); }});
        });
    };
    // Queues a read of `length` bytes at `offset` into `buffer`, or into
    // `pieces` (its iovecs, `length` in all) when not null; at least `need`
    // bytes must come back.
    // `fixed`: the registered buffer `buffer` lies in, or -1.
    // Through the disk queue, at the request's priority.
    auto queue_read = [this, state, complete](size_t i, int fd, char* buffer,
                                              uint64_t length, uint64_t offset,
                                              uint64_t need, int fixed,
                                              const iovec* pieces) {
        ++state->reads[i].reads;
        scheduler_->Queue(
            state->request.priority, detail::IoKind::kRead, length,
            [this, state, complete, i, fd, buffer, length, offset, need, fixed,
             pieces] {
                const auto started = std::chrono::steady_clock::now();
                ring_.Queue(
                    [fd, buffer, length, offset, fixed,
                     pieces](io_uring_sqe* sqe) {
                        if (pieces != nullptr) {
                            io_uring_prep_readv(sqe, fd, pieces, kPieces,
                                                offset);
                        } else if (fixed >= 0) {
                            io_uring_prep_read_fixed(sqe, fd, buffer, length,
                                                     offset, fixed);
                        } else {
                            io_uring_prep_read(sqe, fd, buffer, length, offset);
                        }
                    },
                    [this, state, complete, i, need, length,
                     started](int result) {
                        scheduler_->Finish(detail::IoKind::kRead, length);
                        counters_.disk_read_service.Add(static_cast<uint64_t>(
                            std::chrono::duration_cast<
                                std::chrono::nanoseconds>(
                                std::chrono::steady_clock::now() - started)
                                .count()));
                        ItemRead& read = state->reads[i];
                        if (result < 0 ||
                            static_cast<uint64_t>(result) < need) {
                            read.failed = true;
                        }
                        if (--read.reads == 0) {
                            complete(i);
                        }
                    });
            });
    };
    for (size_t i = 0; i < items.size(); ++i) {
        const auto& item = items[i];
        const size_t hash = i < state->request.hashes.size()
                                ? state->request.hashes[i]
                                : HashKey(item.key);
        auto& shard = objects_.Shard(hash);
        auto it = shard.find(KeyRef{item.key, hash});
        Bucket* bucket = nullptr;
        if (it != shard.end()) {
            auto b = buckets_.find(it->second.bucket_id);
            if (b == buckets_.end() || b->second.dead) {
                EraseEntry(shard, it);  // its bucket was evicted
                it = shard.end();
            } else {
                bucket = &b->second;
            }
        }
        if (it == shard.end()) {
            finish_item(i, ErrorCode::OBJECT_NOT_FOUND, Slice{});
            continue;
        }
        const Entry& entry = it->second;
        if (entry.size > item.dest.size ||
            (item.dest.size > 0 && item.dest.ptr == nullptr)) {
            finish_item(i, ErrorCode::INVALID_PARAMS, Slice{});
            continue;
        }
        char* dest = static_cast<char*>(item.dest.ptr);
        if (entry.size == 0) {
            finish_item(i, ErrorCode::OK, Slice{dest, 0});
            continue;
        }
        ItemRead& read = state->reads[i];
        read.bucket = bucket;
        read.bucket_id = entry.bucket_id;
        read.slot = entry.slot;
        read.size = entry.size;
        read.crc = entry.value_crc;
        // The blocks around the value, in the file.
        const uint64_t unit = dio_len_align_;
        const uint64_t start = fmt::AlignDown(entry.offset, unit);
        const uint64_t window =
            fmt::AlignUp(entry.offset + entry.size, unit) - start;
        const uint64_t head = entry.offset - start;
        const bool aligned =
            reinterpret_cast<uintptr_t>(dest) % dio_mem_align_ == 0;
        enum class Mode { kWindow, kTail, kStaged };
        const Mode mode = aligned && item.dest.size >= window ? Mode::kWindow
                          : aligned && head == 0              ? Mode::kTail
                                                              : Mode::kStaged;
        read.value = mode == Mode::kWindow ? dest + head : dest;
        const uint64_t whole = entry.size & ~(unit - 1);
        const uint64_t part = entry.size - whole;
        read.whole = whole;
        read.head = head;
        if (mode == Mode::kTail && part > 0) {
            read.tail = AcquireBlock();
            if (!read.tail) {
                finish_item(i, ErrorCode::INTERNAL_ERROR, Slice{});
                continue;
            }
        } else if (mode == Mode::kStaged) {
            read.staging = AllocateAligned(window);
            if (!read.staging) {
                finish_item(i, ErrorCode::INTERNAL_ERROR, Slice{});
                continue;
            }
            counters_.unaligned_read_bytes += entry.size;
        }
        ++bucket->reads_in_flight;
        ++state->remaining;
        WithFd(*bucket, [state, queue_read, complete, i, dest, mode, whole,
                         part, start, window, head, offset = entry.offset,
                         size = entry.size, unit, this](int fd) {
            ItemRead& read = state->reads[i];
            if (fd < 0) {
                read.failed = true;
                complete(i);
                return;
            }
            switch (mode) {
                case Mode::kWindow:
                    queue_read(i, fd, dest, window, start, head + size,
                               FixedIndex(dest, window), nullptr);
                    return;
                case Mode::kStaged:
                    queue_read(i, fd, read.staging.get(), window, start,
                               head + size, -1, nullptr);
                    return;
                case Mode::kTail:
                    if (whole > 0 && part > 0) {
                        // The blocks are one run on disk: one read, not
                        // two, which would take two places in the disk
                        // queue and wait for the later of the two. readv
                        // has no registered form before Linux 6.15
                        // (IORING_OP_READV_FIXED): the destination is
                        // pinned for it even when registered. The real
                        // client's such destinations (sglang's buffers)
                        // are not; its staging is read whole (kWindow).
                        read.pieces = {
                            iovec{dest, whole},
                            iovec{read.tail.data, fmt::AlignUp(part, unit)}};
                        queue_read(i, fd, nullptr,
                                   whole + read.pieces[1].iov_len, offset, size,
                                   -1, read.pieces.data());
                    } else if (whole > 0) {
                        queue_read(i, fd, dest, whole, offset, whole,
                                   FixedIndex(dest, whole), nullptr);
                    } else {
                        queue_read(i, fd, read.tail.data,
                                   fmt::AlignUp(part, unit), offset, part,
                                   read.tail.owned ? -1 : 0, nullptr);
                    }
                    return;
            }
        });
    }
    state->submitting = false;
    if (state->remaining == 0) {
        state->request.done();
    }
}

void BucketLocalEngine::HandleDelete(detail::DeleteRequest& request) {
    for (size_t i = 0; i < request.keys.size(); ++i) {
        const auto& key = request.keys[i];
        if (!puts_.empty()) {
            // A pending put of the key must not bring it back.
            deleted_before_[key] = next_put_id_;
            deletes_.emplace_back(next_put_id_, key);
        }
        const size_t hash =
            i < request.hashes.size() ? request.hashes[i] : HashKey(key);
        auto& shard = objects_.Shard(hash);
        if (auto it = shard.find(KeyRef{key, hash}); it != shard.end()) {
            EraseEntry(shard, it);
        }
    }
    PublishStats();
    request.done(std::vector<ErrorCode>(request.keys.size(), ErrorCode::OK));
}

void BucketLocalEngine::HandleScan(detail::ScanRequest& request) {
    // The buckets there are now, oldest first; their values are read from
    // the meta regions on the reclaim thread, a few buckets at a time. Ones
    // written later are not scanned: their puts report them.
    const uint64_t scan = next_scan_id_++;
    ScanCursor cursor;
    cursor.ids.reserve(buckets_.size());
    for (const auto& [id, bucket] : buckets_) {
        if (!bucket.dead) cursor.ids.push_back(id);
    }
    std::sort(cursor.ids.begin(), cursor.ids.end());
    scan_cursors_.emplace(scan, std::move(cursor));
    if (!reclaim_.Post([this, scan, sink = std::move(request.sink),
                        done = request.done]() mutable {
            ScanStart(scan, std::move(sink), std::move(done));
        })) {
        scan_cursors_.erase(scan);
        request.done(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
}

void BucketLocalEngine::ScanFetch(uint64_t scan) {
    auto it = scan_cursors_.find(scan);
    std::vector<BucketRef> refs;
    bool all = true;
    if (it != scan_cursors_.end()) {
        ScanCursor& cursor = it->second;
        // Buckets being evicted are left out: their notice reports them.
        while (cursor.next < cursor.ids.size() &&
               refs.size() < kScanFetchBuckets) {
            auto bucket = buckets_.find(cursor.ids[cursor.next++]);
            if (bucket != buckets_.end() && !bucket->second.dead &&
                !bucket->second.evicting && bucket->second.live_keys > 0) {
                refs.push_back(RefOf(bucket->second));
            }
        }
        all = cursor.next == cursor.ids.size();
        if (all) scan_cursors_.erase(it);
    }
    reclaim_.Post([this, scan, refs = std::move(refs), all]() mutable {
        ScanFetched(scan, std::move(refs), all);
    });
}

void BucketLocalEngine::HandleClear(detail::ClearRequest& request) {
    cleared_before_ = next_put_id_;
    deleted_before_.clear();
    deletes_.clear();
    objects_.Clear();
    purge_.clear();
    stale_entries_ = 0;
    used_bytes_ = 0;
    forever_bytes_ = 0;
    std::vector<uint64_t> ids;
    for (auto& [id, bucket] : buckets_) {
        bucket.live_keys = 0;
        bucket.live_bytes = 0;
        ids.push_back(id);
    }
    for (uint64_t id : ids) {
        RemoveBucket(id);
    }
    PublishStats();
    request.done(ErrorCode::OK);
}

// ---------------------------------------------------------------- buckets
// What a caller that keeps buckets whole elsewhere (erasure coding across
// hosts) sees of them: the events, listings and reads of local_engine.h's
// BucketObserver, SubmitListBuckets and SubmitReadBucketRange. On the IO
// thread; none of it is an access to the values.

BucketInfo BucketLocalEngine::InfoOf(const Bucket& bucket) const {
    return BucketInfo{.bucket_id = bucket.id,
                      .body_len = bucket.trailer.meta_offset,
                      .meta_len = bucket.trailer.meta_len,
                      .seal_tag = fmt::TrailerCrc(bucket.trailer),
                      .seal_time = bucket.written};
}

void BucketLocalEngine::NotifySealed(const Bucket& bucket) {
    if (BucketObserver* observer = observer_.load(std::memory_order_acquire)) {
        observer->OnSealed(InfoOf(bucket));
    }
}

void BucketLocalEngine::NotifyGone(uint64_t bucket_id) {
    // Open tells nothing of the buckets it finds, nor of those it drops: a
    // listing tells what it kept.
    if (recovering_) {
        return;
    }
    if (BucketObserver* observer = observer_.load(std::memory_order_acquire)) {
        observer->OnGone(bucket_id);
    }
}

void BucketLocalEngine::HandleListBuckets(detail::ListBucketsRequest& request) {
    // The ids of the buckets there are now, in no order (a sort would double
    // the IO thread's time here); a page is made of those still there when
    // it is asked for. The first is made now, so that the events from here
    // on are what the listing does not tell.
    const uint64_t id = next_listing_id_++;
    Listing listing;
    listing.sink = std::move(request.sink);
    listing.done = std::move(request.done);
    listing.ids.reserve(buckets_.size());
    for (const auto& [bucket_id, bucket] : buckets_) {
        if (!bucket.dead) listing.ids.push_back(bucket_id);
    }
    listings_.emplace(id, std::move(listing));
    ListPage(id);
}

void BucketLocalEngine::ListPage(uint64_t id) {
    auto it = listings_.find(id);
    if (it == listings_.end()) {
        return;
    }
    Listing& listing = it->second;
    std::vector<BucketInfo> page;
    page.reserve(std::min(kListBucketsPage, listing.ids.size() - listing.next));
    while (listing.next < listing.ids.size() &&
           page.size() < kListBucketsPage) {
        // One gone meanwhile had its OnGone, and is not listed after it.
        auto bucket = buckets_.find(listing.ids[listing.next++]);
        if (bucket != buckets_.end() && !bucket->second.dead) {
            page.push_back(InfoOf(bucket->second));
        }
    }
    if (page.empty()) {
        ListBucketsDone done = std::move(listing.done);
        listings_.erase(it);
        done(ErrorCode::OK);
        return;
    }
    listing.waiting = true;
    listing.sink(std::move(page),
                 [inbox = std::weak_ptr(inbox_), this, id](bool more) {
                     if (auto box = inbox.lock()) {
                         Event event = detail::TaskDone{
                             .run = [this, id, more] { ListNext(id, more); }};
                         box->Push(event);
                     }
                 });
}

void BucketLocalEngine::ListNext(uint64_t id, bool more) {
    auto it = listings_.find(id);
    if (it == listings_.end() || !it->second.waiting || closing_) {
        return;  // a late or second next(), or Close ends it
    }
    it->second.waiting = false;
    if (!more) {
        ListBucketsDone done = std::move(it->second.done);
        listings_.erase(it);
        done(ErrorCode::OK);
        return;
    }
    ListPage(id);
}

// A SubmitReadBucketRange whose bucket is there, one Part per range. A range
// whose dest and offset are aligned is read straight into its dest, but for
// a last partial block, read into `tail` along with the last chunk (one
// readv, as for a get) and copied; any other is read with the blocks around
// it into `staging`, and copied from there on a worker.
struct BucketLocalEngine::RangeRead {
    struct Part {
        uint64_t offset = 0;
        char* dest = nullptr;
        uint64_t size = 0;
        // Straight: the whole blocks, the rest from `tail`.
        uint64_t whole = 0;
        Block tail;
        std::array<iovec, 2> pieces{};
        // Staged: the range is `head` bytes into it.
        AlignedBuffer staging;
        uint64_t head = 0;
    };
    detail::ReadBucketRangeRequest request;
    // Kept until the reads finish: reads_in_flight holds it.
    Bucket* bucket = nullptr;
    std::vector<Part> parts;
    // Queued and not finished.
    size_t reads = 0;
    bool failed = false;
};

void BucketLocalEngine::HandleReadBucketRange(
    detail::ReadBucketRangeRequest& request) {
    auto found = buckets_.find(request.bucket_id);
    if (found == buckets_.end() || found->second.dead ||
        fmt::TrailerCrc(found->second.trailer) != request.seal_tag) {
        request.done(ErrorCode::OBJECT_NOT_FOUND);
        return;
    }
    Bucket& bucket = found->second;
    // The body and the meta region: not the meta region's padding, nor the
    // trailer.
    const uint64_t end = bucket.trailer.meta_offset + bucket.trailer.meta_len;
    uint64_t bytes = 0;
    for (const BucketRange& range : request.ranges) {
        if (range.offset > end || range.dest.size > end - range.offset ||
            (range.dest.size > 0 && range.dest.ptr == nullptr)) {
            request.done(ErrorCode::INVALID_PARAMS);
            return;
        }
        bytes += range.dest.size;
    }
    if (bytes == 0) {
        request.done(ErrorCode::OK);
        return;
    }
    auto read = std::make_shared<RangeRead>();
    read->bucket = &bucket;
    read->parts.resize(request.ranges.size());
    const uint64_t unit = dio_len_align_;
    for (size_t i = 0; i < request.ranges.size(); ++i) {
        const BucketRange& range = request.ranges[i];
        RangeRead::Part& part = read->parts[i];
        part.offset = range.offset;
        part.dest = static_cast<char*>(range.dest.ptr);
        part.size = range.dest.size;
        if (part.size == 0) {
            continue;
        }
        bool ok = true;
        if (reinterpret_cast<uintptr_t>(part.dest) % dio_mem_align_ == 0 &&
            part.offset % unit == 0) {
            part.whole = fmt::AlignDown(part.size, unit);
            if (part.whole < part.size) {
                part.tail = AcquireBlock();
                ok = static_cast<bool>(part.tail);
            }
        } else {
            const uint64_t start = fmt::AlignDown(part.offset, unit);
            part.head = part.offset - start;
            part.staging = AllocateAligned(
                fmt::AlignUp(part.offset + part.size, unit) - start);
            ok = static_cast<bool>(part.staging);
        }
        if (!ok) {
            for (auto& acquired : read->parts) {
                ReleaseBlock(std::move(acquired.tail));
            }
            request.done(ErrorCode::INTERNAL_ERROR);
            return;
        }
    }
    read->request = std::move(request);
    ++bucket.reads_in_flight;
    WithFd(bucket, [this, read](int fd) {
        if (fd < 0) {
            read->failed = true;
            RangeReadsDone(read);
            return;
        }
        StartRangeReads(read, fd);
    });
}

void BucketLocalEngine::StartRangeReads(const std::shared_ptr<RangeRead>& read,
                                        int fd) {
    const uint64_t unit = dio_len_align_;
    // Queues a read of `length` bytes at `offset` into `buffer`, or into
    // `pieces` (two iovecs, `length` in all) when not null; `fixed`: the
    // registered buffer `buffer` lies in, or -1. Through the disk queue, at
    // the request's priority; all of it must come back, the file being
    // longer than its meta region.
    auto queue = [this, &read, fd](char* buffer, uint64_t length,
                                   uint64_t offset, int fixed,
                                   const iovec* pieces) {
        ++read->reads;
        scheduler_->Queue(
            read->request.priority, detail::IoKind::kRead, length,
            [this, read, fd, buffer, length, offset, fixed, pieces] {
                const auto started = std::chrono::steady_clock::now();
                ring_.Queue(
                    [fd, buffer, length, offset, fixed,
                     pieces](io_uring_sqe* sqe) {
                        if (pieces != nullptr) {
                            io_uring_prep_readv(sqe, fd, pieces, 2, offset);
                        } else if (fixed >= 0) {
                            io_uring_prep_read_fixed(sqe, fd, buffer, length,
                                                     offset, fixed);
                        } else {
                            io_uring_prep_read(sqe, fd, buffer, length, offset);
                        }
                    },
                    [this, read, length, started](int result) {
                        scheduler_->Finish(detail::IoKind::kRead, length);
                        counters_.disk_read_service.Add(static_cast<uint64_t>(
                            std::chrono::duration_cast<
                                std::chrono::nanoseconds>(
                                std::chrono::steady_clock::now() - started)
                                .count()));
                        if (result < 0 ||
                            static_cast<uint64_t>(result) != length) {
                            read->failed = true;
                        }
                        if (--read->reads == 0) {
                            RangeReadsDone(read);
                        }
                    });
            });
    };
    for (RangeRead::Part& part : read->parts) {
        if (part.size == 0) {
            continue;
        }
        if (part.staging) {
            const uint64_t start = part.offset - part.head;
            const uint64_t window = fmt::AlignUp(part.head + part.size, unit);
            for (uint64_t k = 0; k < window; k += kRangeChunkBytes) {
                queue(part.staging.get() + k,
                      std::min<uint64_t>(kRangeChunkBytes, window - k),
                      start + k, -1, nullptr);
            }
            continue;
        }
        for (uint64_t k = 0; k < part.whole; k += kRangeChunkBytes) {
            const uint64_t n =
                std::min<uint64_t>(kRangeChunkBytes, part.whole - k);
            if (part.tail && k + n == part.whole) {
                // The last chunk and the partial block after it are one run
                // on disk: one read.
                part.pieces = {iovec{part.dest + k, n},
                               iovec{part.tail.data, unit}};
                queue(nullptr, n + unit, part.offset + k, -1,
                      part.pieces.data());
            } else {
                queue(part.dest + k, n, part.offset + k,
                      FixedIndex(part.dest + k, n), nullptr);
            }
        }
        if (part.tail && part.whole == 0) {
            queue(part.tail.data, unit, part.offset, part.tail.owned ? -1 : 0,
                  nullptr);
        }
    }
}

void BucketLocalEngine::RangeReadsDone(const std::shared_ptr<RangeRead>& read) {
    if (read->failed) {
        FinishRangeRead(read, ErrorCode::FILE_READ_FAIL);
        return;
    }
    const bool staged =
        std::ranges::any_of(read->parts, [](const RangeRead::Part& part) {
            return static_cast<bool>(part.staging);
        });
    if (!staged) {
        // At most a partial block a range, here.
        for (RangeRead::Part& part : read->parts) {
            if (part.tail) {
                std::memcpy(part.dest + part.whole, part.tail.data,
                            part.size - part.whole);
            }
        }
        FinishRangeRead(read, ErrorCode::OK);
        return;
    }
    // The worker reads only the buffers and the dests, which `read` keeps.
    workers_.Post([this, read] {
        for (RangeRead::Part& part : read->parts) {
            if (part.staging) {
                std::memcpy(part.dest, part.staging.get() + part.head,
                            part.size);
            } else if (part.tail) {
                std::memcpy(part.dest + part.whole, part.tail.data,
                            part.size - part.whole);
            }
        }
        inbox_->Submit(detail::TaskDone{
            .run = [this, read] { FinishRangeRead(read, ErrorCode::OK); }});
    });
}

void BucketLocalEngine::FinishRangeRead(const std::shared_ptr<RangeRead>& read,
                                        ErrorCode result) {
    for (RangeRead::Part& part : read->parts) {
        ReleaseBlock(std::move(part.tail));
        part.staging.reset();
    }
    Bucket& bucket = *read->bucket;
    --bucket.reads_in_flight;
    MaybeCloseBucket(bucket);
    // Files kept open past the limit because they were being read.
    if (open_files_ > max_open_files_) {
        TrimOpenFiles();
    }
    PublishStats();
    read->request.done(result);
}

// ---------------------------------------------------------------- reclaim
// Everything below runs on the reclaim thread (or on Close once it is
// stopped), and touches only its own state: what the IO thread hands it,
// and the files.

void BucketLocalEngine::ReadMetaAsync(const BucketRef& bucket,
                                      std::function<void(Records)> done) {
    if (reclaim_stopping_) {
        done(std::nullopt);
        return;
    }
    Ring& ring = reclaim_.ring();
    const fmt::Trailer trailer = bucket.trailer;
    ring.Queue(
        [path = bucket.path, flags = reclaim_open_flags_](io_uring_sqe* sqe) {
            // `path` lives in the op until it completes.
            io_uring_prep_openat(sqe, AT_FDCWD, path.c_str(), flags, 0);
        },
        [this, trailer, done = std::move(done)](int fd) mutable {
            if (fd < 0) {
                done(std::nullopt);  // removed meanwhile, or out of fds
                return;
            }
            auto close_fd = [this, fd] {
                reclaim_.ring().Queue(
                    [fd](io_uring_sqe* sqe) { io_uring_prep_close(sqe, fd); },
                    [](int) {});
            };
            const uint64_t length = fmt::AlignUp(trailer.meta_len);
            std::shared_ptr<char> buffer(AllocateAligned(length).release(),
                                         AlignedFree{});
            if (reclaim_stopping_ || !buffer) {
                close_fd();
                done(std::nullopt);
                return;
            }
            reclaim_.ring().Queue(
                [fd, p = buffer.get(), length,
                 offset = trailer.meta_offset](io_uring_sqe* sqe) {
                    io_uring_prep_read(sqe, fd, p, length, offset);
                },
                [trailer, buffer, close_fd,
                 done = std::move(done)](int result) mutable {
                    close_fd();
                    if (result < 0 ||
                        static_cast<uint64_t>(result) < trailer.meta_len ||
                        Crc32c(buffer.get(), trailer.meta_len) !=
                            trailer.meta_crc) {
                        done(std::nullopt);
                        return;
                    }
                    done(fmt::DecodeMeta(
                        std::string_view(buffer.get(), trailer.meta_len),
                        trailer.entry_count));
                });
        });
}

void BucketLocalEngine::LiveValues(BucketRef& bucket, Records& records,
                                   const std::function<void(ObjectInfo)>& add) {
    // The meta region lists every value written into the bucket; those
    // written again or deleted since are not live.
    for (size_t i = 0; i < records->size(); ++i) {
        const Slot& slot = bucket.slots[i];
        if (!slot.live) continue;
        auto& record = (*records)[i];
        const Ttl ttl = TtlFromMs(record.ttl_ms);
        add(ObjectInfo{.key = std::move(record.key),
                       .meta = std::move(record.meta),
                       .size = record.size,
                       .ttl = ttl,
                       .protected_until =
                           ProtectedUntil(FromMs(record.write_time_ms), ttl),
                       .last_access = slot.last_access,
                       .written = FromMs(record.write_time_ms),
                       .read_since_write = slot.read_since_write,
                       .bucket_id = bucket.id,
                       .offset = record.offset});
    }
}

void BucketLocalEngine::NoticeStart(uint64_t eviction,
                                    EvictionListener* listener,
                                    std::vector<BucketRef> buckets, bool groups,
                                    std::chrono::milliseconds min_idle) {
    NoticeJob& job = notice_jobs_[eviction];
    job.listener = listener;
    job.groups = groups;
    job.min_idle = min_idle;
    job.buckets = std::move(buckets);
    job.records.resize(job.buckets.size());
    job.left = job.buckets.size();
    // All its meta regions are read at once.
    for (size_t i = 0; i < job.buckets.size(); ++i) {
        ReadMetaAsync(job.buckets[i], [this, eviction, i](Records records) {
            auto it = notice_jobs_.find(eviction);
            if (it == notice_jobs_.end()) return;
            it->second.records[i] = std::move(records);
            if (--it->second.left == 0) NoticeSend(eviction);
        });
    }
}

void BucketLocalEngine::NoticeSend(uint64_t eviction) {
    auto node = notice_jobs_.extract(eviction);
    if (node.empty() || reclaim_stopping_) {
        return;
    }
    NoticeJob& job = node.mapped();
    // Scans running must not report these values after the notice: what
    // they have of these buckets and not yet handed over is dropped. What
    // they handed over already went out before it.
    std::unordered_set<uint64_t> ids;
    for (const auto& bucket : job.buckets) ids.insert(bucket.id);
    for (auto& [scan, scan_job] : scan_jobs_) {
        std::erase_if(scan_job.queued, [&](const BucketRef& bucket) {
            return ids.count(bucket.id) > 0;
        });
        for (auto& [id, dropped] : scan_job.reading) {
            if (ids.count(id) > 0) dropped = true;
        }
        std::erase_if(scan_job.ready, [&](const auto& value) {
            return ids.count(value.first) > 0;
        });
    }
    std::vector<ObjectInfo> offered;
    auto answer = std::make_shared<detail::EvictAnswer>(
        detail::EvictAnswer{.eviction_id = eviction});
    // A group per bucket with live values, and its bucket.
    std::vector<uint32_t> group_sizes;
    std::vector<uint64_t> group_buckets;
    for (size_t i = 0; i < job.buckets.size(); ++i) {
        BucketRef& bucket = job.buckets[i];
        Records& records = job.records[i];
        if (!records || records->size() != bucket.slots.size()) {
            // Evicted all the same, its keys not noticed: they go when met.
            answer->unread.push_back(bucket.id);
            continue;
        }
        const size_t before = offered.size();
        LiveValues(bucket, records, [&](ObjectInfo info) {
            answer->keys.emplace_back(info.key, bucket.id);
            offered.push_back(std::move(info));
        });
        if (offered.size() > before) {
            group_sizes.push_back(
                static_cast<uint32_t>(offered.size() - before));
            group_buckets.push_back(bucket.id);
        }
    }
    auto done = [inbox = std::weak_ptr(inbox_), answer](ErrorCode result) {
        if (auto box = inbox.lock()) {
            Event event = std::move(*answer);
            std::get<detail::EvictAnswer>(event).result = result;
            box->Push(event);
        }
    };
    if (job.listener == nullptr || offered.empty()) {
        done(ErrorCode::OK);
        return;
    }
    if (!job.groups) {
        job.listener->OnEvicting(std::move(offered), std::move(done));
        return;
    }
    job.listener->OnEvictingGroups(
        std::move(offered), std::move(group_sizes), job.min_idle,
        [answer, done = std::move(done),
         group_buckets = std::move(group_buckets)](
            ErrorCode result, std::vector<KeptGroup> kept) {
            if (result == ErrorCode::OK && !kept.empty()) {
                for (const KeptGroup& g : kept) {
                    if (g.group < group_buckets.size()) {
                        answer->kept.emplace_back(group_buckets[g.group],
                                                  g.idle);
                    }
                }
                // Their keys stay indexed.
                std::erase_if(answer->keys, [&](const auto& key) {
                    for (const auto& [id, idle] : answer->kept) {
                        if (id == key.second) return true;
                    }
                    return false;
                });
            }
            done(result);
        });
}

void BucketLocalEngine::ScanStart(uint64_t scan, ScanSink sink, ScanDone done) {
    scan_jobs_.emplace(
        scan, ScanJob{.sink = std::move(sink), .done = std::move(done)});
    ScanPump(scan);
}

void BucketLocalEngine::ScanPump(uint64_t scan) {
    auto it = scan_jobs_.find(scan);
    if (it == scan_jobs_.end()) {
        return;
    }
    ScanJob& job = it->second;
    if (job.stopped) {
        // Ended by next(false); kept until its reads are back.
        if (job.reading.empty()) scan_jobs_.erase(it);
        return;
    }
    if (reclaim_stopping_) {
        return;  // Close ends it
    }
    // Ask for more buckets before running out, so that reads keep going.
    if (!job.fetching && !job.fetched_all &&
        job.queued.size() < kScanFetchBuckets) {
        job.fetching = true;
        PostIo([this, scan] { ScanFetch(scan); });
    }
    // Read ahead while what waits for the sink is not too much.
    while (job.reading.size() < kScanReadsInFlight && !job.queued.empty() &&
           job.ready.size() < kScanReadAheadKeys) {
        auto bucket =
            std::make_shared<BucketRef>(std::move(job.queued.front()));
        job.queued.pop_front();
        job.reading.emplace(bucket->id, false);
        ReadMetaAsync(*bucket, [this, scan, bucket](Records records) {
            ScanRead(scan, bucket, std::move(records));
        });
        // ReadMetaAsync may have finished it already, Close stopping it.
        it = scan_jobs_.find(scan);
        if (it == scan_jobs_.end()) return;
    }
    const bool end =
        job.fetched_all && job.queued.empty() && job.reading.empty();
    if (!job.waiting &&
        (job.ready.size() >= kScanChunkKeys || (end && !job.ready.empty()))) {
        std::vector<ObjectInfo> batch;
        const size_t n = std::min(kScanChunkKeys, job.ready.size());
        batch.reserve(n);
        for (size_t i = 0; i < n; ++i) {
            batch.push_back(std::move(job.ready.front().second));
            job.ready.pop_front();
        }
        job.waiting = true;
        auto post = reclaim_.WeakPoster();
        job.sink(std::move(batch), [this, post, scan](bool more) {
            post([this, scan, more] { ScanNext(scan, more); });
        });
        return;
    }
    if (end && job.ready.empty() && !job.waiting) {
        ScanDone done = std::move(job.done);
        scan_jobs_.erase(it);
        done(ErrorCode::OK);
    }
}

void BucketLocalEngine::ScanFetched(uint64_t scan,
                                    std::vector<BucketRef> buckets, bool all) {
    auto it = scan_jobs_.find(scan);
    if (it == scan_jobs_.end()) {
        return;
    }
    ScanJob& job = it->second;
    job.fetching = false;
    job.fetched_all = all;
    for (auto& bucket : buckets) job.queued.push_back(std::move(bucket));
    ScanPump(scan);
}

void BucketLocalEngine::ScanRead(uint64_t scan,
                                 const std::shared_ptr<BucketRef>& bucket,
                                 Records records) {
    auto it = scan_jobs_.find(scan);
    if (it == scan_jobs_.end()) {
        return;
    }
    ScanJob& job = it->second;
    auto reading = job.reading.find(bucket->id);
    const bool dropped = reading->second;
    job.reading.erase(reading);
    if (!records || records->size() != bucket->slots.size()) {
        // Removed since it was handed over (evicted, or emptied), or
        // damaged: nothing to report either way. Only damage is an error.
        if (records || !reclaim_stopping_) {
            PostIo([this, id = bucket->id] {
                if (auto it = buckets_.find(id);
                    it != buckets_.end() && !it->second.dead) {
                    ++counters_.read_errors;
                }
            });
        }
    } else if (!dropped && !job.stopped) {
        LiveValues(*bucket, records, [&](ObjectInfo info) {
            job.ready.emplace_back(bucket->id, std::move(info));
        });
    }
    ScanPump(scan);
}

void BucketLocalEngine::ScanNext(uint64_t scan, bool more) {
    auto it = scan_jobs_.find(scan);
    if (it == scan_jobs_.end() || !it->second.waiting) {
        return;
    }
    ScanJob& job = it->second;
    job.waiting = false;
    if (!more) {
        job.stopped = true;
        job.queued.clear();
        job.ready.clear();
        PostIo([this, scan] { scan_cursors_.erase(scan); });
        ScanDone done = std::move(job.done);
        done(ErrorCode::OK);
    }
    ScanPump(scan);
}

}  // namespace mooncake::v2::local_engine
