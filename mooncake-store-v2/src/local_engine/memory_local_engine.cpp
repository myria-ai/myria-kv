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

#include "local_engine/memory_local_engine.h"

#include <algorithm>
#include <cstring>

namespace mooncake::v2::local_engine {

MemoryLocalEngine::MemoryLocalEngine() : inbox_(std::make_shared<Inbox>()) {}

MemoryLocalEngine::~MemoryLocalEngine() { Close(); }

tl::expected<void, ErrorCode> MemoryLocalEngine::Open(
    const Options& options, EvictionListener* listener) {
    if (inbox_->fd() < 0) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (options.capacity_bytes == 0 || options.low_watermark <= 0 ||
        options.low_watermark > options.high_watermark ||
        options.high_watermark > 1) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (open_) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    options_ = options;
    listener_ = listener;
    counters_ = Stats{};
    evict_to_low_ = false;
    open_ = true;
    PublishStats();
    inbox_->Open();
    io_thread_.Start(inbox_->fd(), [this] { return PollOnce(256); });
    return {};
}

void MemoryLocalEngine::Close() {
    io_thread_.Stop([this] { inbox_->Signal(); });
    std::deque<Event> pending = inbox_->Close();
    if (!open_) {
        return;
    }
    open_ = false;
    listener_ = nullptr;
    if (eviction_) {
        FinishEviction(/*commit=*/false);
    }
    // Keys whose put finished stay; the rest of each put fails.
    std::map<uint64_t, PendingPut> puts;
    puts.swap(puts_);
    for (auto& [id, put] : puts) {
        for (size_t i = put.next; i < put.results.size(); ++i) {
            put.results[i] = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }
        const size_t count = put.results.size();
        put.request.done(std::move(put.results), std::vector<Location>(count));
    }
    for (auto& event : pending) {
        if (std::holds_alternative<detail::TaskDone>(event)) continue;
        detail::Fail(event, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::unordered_map<uint64_t, Scan> scans;
    scans.swap(scans_);
    for (auto& [id, scan] : scans) {
        scan.done(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
}

// No disk: the priority does not matter.
void MemoryLocalEngine::SubmitPut(std::vector<PutItem> items, Priority,
                                  PutDoneWithLocation done) {
    inbox_->Submit(
        detail::PutRequest{.items = std::move(items), .done = std::move(done)});
}

void MemoryLocalEngine::SubmitGet(std::vector<GetItem> items, Priority,
                                  GetItemDone item_done, GetDone done) {
    inbox_->Submit(GetRequest{.items = std::move(items),
                              .item_done = std::move(item_done),
                              .done = std::move(done)});
}

void MemoryLocalEngine::SubmitDelete(std::vector<std::string> keys,
                                     DeleteDone done) {
    inbox_->Submit(
        DeleteRequest{.keys = std::move(keys), .done = std::move(done)});
}

void MemoryLocalEngine::SubmitScan(ScanSink sink, ScanDone done) {
    inbox_->Submit(
        ScanRequest{.sink = std::move(sink), .done = std::move(done)});
}

void MemoryLocalEngine::SubmitClear(ClearDone done) {
    inbox_->Submit(ClearRequest{.done = std::move(done)});
}

void MemoryLocalEngine::SubmitListBuckets(BucketSink sink,
                                          ListBucketsDone done) {
    inbox_->Submit(detail::ListBucketsRequest{.sink = std::move(sink),
                                              .done = std::move(done)});
}

void MemoryLocalEngine::SubmitReadBucketRange(uint64_t bucket_id,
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

size_t MemoryLocalEngine::PollOnce(size_t max_events) {
    inbox_->ClearSignal();
    bool more = false;
    std::vector<Event> batch = inbox_->Take(max_events, &more);
    for (auto& event : batch) {
        Handle(event);
    }
    // Callbacks may have queued more; keep the fd readable while any wait.
    if (more || !inbox_->Empty()) {
        inbox_->Signal();
    }
    return batch.size();
}

void MemoryLocalEngine::Handle(Event& event) {
    std::visit(
        [this](auto& request) {
            using T = std::decay_t<decltype(request)>;
            if constexpr (std::is_same_v<T, detail::PutRequest>) {
                const size_t count = request.items.size();
                puts_.emplace(
                    next_put_id_++,
                    PendingPut{.request = std::move(request),
                               .results = std::vector<ErrorCode>(
                                   count, ErrorCode::INTERNAL_ERROR)});
                RunPuts();
            } else if constexpr (std::is_same_v<T, GetRequest>) {
                HandleGet(request);
            } else if constexpr (std::is_same_v<T, DeleteRequest>) {
                HandleDelete(request);
            } else if constexpr (std::is_same_v<T, ScanRequest>) {
                HandleScan(request);
            } else if constexpr (std::is_same_v<T, ClearRequest>) {
                HandleClear(request);
            } else if constexpr (std::is_same_v<T,
                                                detail::ListBucketsRequest>) {
                request.done(ErrorCode::OK);  // no buckets
            } else if constexpr (std::is_same_v<
                                     T, detail::ReadBucketRangeRequest>) {
                request.done(ErrorCode::NOT_SUPPORTED);
            } else if constexpr (std::is_same_v<T, detail::TaskDone>) {
                request.run();
            } else {
                HandleEvictAnswer(request);
            }
        },
        event);
    PublishStats();
}

MemoryLocalEngine::TimePoint MemoryLocalEngine::Now() const {
    return options_.clock ? options_.clock() : std::chrono::system_clock::now();
}

ObjectInfo MemoryLocalEngine::Info(const std::string& key,
                                   const Entry& entry) const {
    return ObjectInfo{.key = key,
                      .meta = entry.meta,
                      .size = entry.value->size(),
                      .ttl = entry.ttl,
                      .protected_until = entry.protected_until,
                      .last_access = entry.last_access,
                      .read_since_write = entry.read_since_write};
}

void MemoryLocalEngine::Erase(
    std::unordered_map<std::string, Entry>::iterator it) {
    const uint64_t size = it->second.value->size();
    used_bytes_ -= size;
    if (it->second.ttl == kTtlForever) {
        forever_bytes_ -= size;
    } else {
        write_order_.erase(it->second.seq);
    }
    objects_.erase(it);
}

void MemoryLocalEngine::PublishStats() {
    Stats stats = counters_;
    stats.capacity_bytes = options_.capacity_bytes;
    stats.used_bytes = used_bytes_;
    stats.object_count = objects_.size();
    stats.forever_bytes = forever_bytes_;
    stats.pending_puts = puts_.size();
    std::lock_guard lock(stats_mutex_);
    published_ = stats;
}

Stats MemoryLocalEngine::GetStats() const {
    std::lock_guard lock(stats_mutex_);
    return published_;
}

BatchHint MemoryLocalEngine::GetBatchHint() const {
    return BatchHint{.preferred_keys = 500, .preferred_bytes = 256 << 20};
}

uint64_t MemoryLocalEngine::ReadCapacity(uint64_t value_size) const {
    return value_size;  // always copied to the start of the destination
}

std::optional<ErrorCode> MemoryLocalEngine::TryPut(const PutItem& item,
                                                   uint64_t put_id,
                                                   uint64_t* target) {
    if (item.key.empty() || item.meta.size() > kMaxMetaBytes) {
        return ErrorCode::INVALID_PARAMS;
    }
    uint64_t size = 0;
    for (const auto& slice : item.value) {
        if (slice.size > 0 && slice.ptr == nullptr) {
            return ErrorCode::INVALID_PARAMS;
        }
        size += slice.size;
    }
    if (size > options_.capacity_bytes) {
        return ErrorCode::NO_AVAILABLE_HANDLE;
    }
    const bool forever = item.ttl == kTtlForever;
    auto it = objects_.find(item.key);
    if (it != objects_.end() && it->second.put_id > put_id) {
        return ErrorCode::OK;  // a later put of the key finished first
    }
    if (put_id < cleared_before_) {
        return ErrorCode::OK;  // cleared after this put was submitted
    }
    if (auto deleted = deleted_before_.find(item.key);
        deleted != deleted_before_.end() && put_id < deleted->second) {
        return ErrorCode::OK;  // deleted after this put was submitted
    }
    const uint64_t old_size =
        it == objects_.end() ? 0 : it->second.value->size();
    const uint64_t old_forever =
        it != objects_.end() && it->second.ttl == kTtlForever ? old_size : 0;
    if (forever &&
        forever_bytes_ - old_forever + size > options_.forever_bytes_limit) {
        return ErrorCode::NO_AVAILABLE_HANDLE;
    }
    if (used_bytes_ - old_size + size > options_.capacity_bytes) {
        *target = options_.capacity_bytes - size + old_size;
        return std::nullopt;
    }
    auto value = std::make_shared<std::string>();
    value->reserve(size);
    for (const auto& slice : item.value) {
        value->append(static_cast<const char*>(slice.ptr), slice.size);
    }
    if (it != objects_.end()) {
        Erase(it);
    }
    const TimePoint now = Now();
    Entry entry;
    entry.value = std::move(value);
    entry.meta = item.meta;
    entry.ttl = item.ttl;
    entry.protected_until =
        forever ? TimePoint::max()
        : item.ttl.count() > 0
            ? now + std::chrono::duration_cast<TimePoint::duration>(item.ttl)
            : now;
    entry.seq = next_seq_++;
    entry.put_id = put_id;
    entry.last_access = now;
    used_bytes_ += size;
    if (forever) {
        forever_bytes_ += size;
    } else {
        write_order_.emplace(entry.seq, item.key);
    }
    objects_.insert_or_assign(item.key, std::move(entry));
    return ErrorCode::OK;
}

void MemoryLocalEngine::RunPuts() {
    for (auto it = puts_.begin(); it != puts_.end();) {
        auto& put = it->second;
        while (put.next < put.results.size()) {
            uint64_t target = 0;
            auto result =
                TryPut(put.request.items[put.next], it->first, &target);
            if (result) {
                put.results[put.next++] = *result;
                continue;
            }
            if (eviction_) {
                break;  // retried when the notice is answered
            }
            const auto start =
                StartEviction(target, /*allow_protected=*/true, it->first);
            if (start == EvictionStart::kPending) {
                break;
            }
            if (start == EvictionStart::kNothingToEvict) {
                put.results[put.next++] = ErrorCode::NO_AVAILABLE_HANDLE;
            }
            // kDone: try the same item again.
        }
        if (put.next < put.results.size()) {
            ++it;
            continue;
        }
        PendingPut finished = std::move(put);
        it = puts_.erase(it);
        if (puts_.empty()) {
            deleted_before_.clear();
        }
        PublishStats();
        const size_t count = finished.results.size();
        finished.request.done(std::move(finished.results),
                              std::vector<Location>(count));
    }
    MaybeEvictByWatermark();
}

void MemoryLocalEngine::MaybeEvictByWatermark() {
    // Watermark eviction keeps protected values: they only go when a write
    // has no other room. It starts above the high watermark and goes on
    // down to the low one: an eviction takes at most kEvictChunkKeys keys,
    // and the next one, started when its answer comes, still aims at low
    // although usage is under high by then.
    const auto target =
        static_cast<uint64_t>(options_.low_watermark * options_.capacity_bytes);
    while (!eviction_) {
        if (used_bytes_ > options_.high_watermark * options_.capacity_bytes) {
            evict_to_low_ = true;
        } else if (used_bytes_ <= target) {
            evict_to_low_ = false;
        }
        if (!evict_to_low_) {
            return;
        }
        const EvictionStart start =
            StartEviction(target, /*allow_protected=*/false, 0);
        if (start == EvictionStart::kNothingToEvict) {
            // Only protected values left: wait for the next time usage goes
            // above high rather than look again after every put.
            evict_to_low_ = false;
        }
        if (start != EvictionStart::kDone) {
            return;
        }
    }
}

MemoryLocalEngine::EvictionStart MemoryLocalEngine::StartEviction(
    uint64_t target, bool allow_protected, uint64_t for_put) {
    if (used_bytes_ <= target) {
        return EvictionStart::kDone;
    }
    const uint64_t to_free = used_bytes_ - target;
    uint64_t freed = 0;
    Eviction eviction{.id = next_eviction_id_++, .for_put = for_put};
    std::vector<ObjectInfo> offered;
    auto take = [&](const std::string& key, Entry& entry) {
        entry.evicting = true;
        freed += entry.value->size();
        eviction.keys.emplace_back(key, entry.seq);
        offered.push_back(Info(key, entry));
    };
    auto full = [&] {
        return freed >= to_free || offered.size() >= kEvictChunkKeys;
    };
    const TimePoint now = Now();
    // Unprotected values in eviction order: write order, or last access.
    std::vector<std::pair<TimePoint, const std::string*>> order;
    for (const auto& [seq, key] : write_order_) {
        const auto& entry = objects_.at(key);
        if (!entry.evicting && entry.protected_until <= now) {
            order.emplace_back(entry.last_access, &key);
        }
    }
    if (options_.eviction_order == EvictionOrder::kLru) {
        std::stable_sort(
            order.begin(), order.end(),
            [](const auto& a, const auto& b) { return a.first < b.first; });
    }
    for (const auto& [access, key] : order) {
        if (full()) break;
        take(*key, objects_.at(*key));
    }
    if (!full() && allow_protected) {
        // Out of unprotected values: the ones whose protection ends first.
        std::vector<std::pair<TimePoint, const std::string*>> candidates;
        for (const auto& [seq, key] : write_order_) {
            const auto& entry = objects_.at(key);
            if (!entry.evicting) {
                candidates.emplace_back(entry.protected_until, &key);
            }
        }
        std::sort(candidates.begin(), candidates.end());
        for (const auto& [until, key] : candidates) {
            if (full()) break;
            take(*key, objects_.at(*key));
        }
    }
    if (offered.empty()) {
        return EvictionStart::kNothingToEvict;
    }
    const uint64_t id = eviction.id;
    eviction_ = std::move(eviction);
    if (listener_ == nullptr) {
        FinishEviction(/*commit=*/true);
        return EvictionStart::kDone;
    }
    listener_->OnEvicting(std::move(offered),
                          detail::MakeEvictDone(inbox_, id));
    return EvictionStart::kPending;
}

void MemoryLocalEngine::FinishEviction(bool commit) {
    if (commit) {
        ++counters_.evictions;
    }
    for (const auto& [key, seq] : eviction_->keys) {
        auto it = objects_.find(key);
        // Written again or deleted while the notice was out: leave it.
        if (it == objects_.end() || it->second.seq != seq) {
            continue;
        }
        if (commit) {
            Erase(it);
            ++counters_.evicted_values;
        } else {
            it->second.evicting = false;
        }
    }
    eviction_.reset();
}

void MemoryLocalEngine::HandleEvictAnswer(const EvictAnswer& answer) {
    if (!eviction_ || eviction_->id != answer.eviction_id) {
        return;
    }
    const uint64_t for_put = eviction_->for_put;
    const bool commit = answer.result == ErrorCode::OK;
    if (!commit) {
        ++counters_.refused_evictions;
        // No backoff here: going on to low would notice again at once.
        // Wait for the next time usage goes above high.
        evict_to_low_ = false;
    }
    FinishEviction(commit);
    if (!commit && for_put != 0) {
        // The space this value waited for will not come now.
        if (auto it = puts_.find(for_put); it != puts_.end()) {
            auto& put = it->second;
            put.results[put.next++] = ErrorCode::NO_AVAILABLE_HANDLE;
        }
    }
    RunPuts();
}

void MemoryLocalEngine::HandleGet(GetRequest& request) {
    for (size_t i = 0; i < request.items.size(); ++i) {
        const auto& item = request.items[i];
        ErrorCode result = ErrorCode::OK;
        auto it = objects_.find(item.key);
        if (it == objects_.end()) {
            result = ErrorCode::OBJECT_NOT_FOUND;
        } else if (it->second.value->size() > item.dest.size ||
                   (item.dest.size > 0 && item.dest.ptr == nullptr)) {
            result = ErrorCode::INVALID_PARAMS;
        } else {
            if (!it->second.value->empty()) {
                std::memcpy(item.dest.ptr, it->second.value->data(),
                            it->second.value->size());
            }
            it->second.last_access = Now();
            it->second.read_since_write = true;
        }
        if (request.item_done) {
            request.item_done(
                i, result,
                result == ErrorCode::OK
                    ? Slice{item.dest.ptr, it->second.value->size()}
                    : Slice{});
        }
    }
    request.done();
}

void MemoryLocalEngine::HandleDelete(DeleteRequest& request) {
    for (const auto& key : request.keys) {
        if (!puts_.empty()) {
            deleted_before_[key] = next_put_id_;
        }
        if (auto it = objects_.find(key); it != objects_.end()) {
            Erase(it);
        }
    }
    PublishStats();
    request.done(std::vector<ErrorCode>(request.keys.size(), ErrorCode::OK));
}

void MemoryLocalEngine::HandleScan(ScanRequest& request) {
    Scan scan{.sink = std::move(request.sink), .done = std::move(request.done)};
    scan.values.reserve(objects_.size());
    for (const auto& [key, entry] : objects_) {
        scan.values.push_back(Info(key, entry));
    }
    const uint64_t id = next_scan_id_++;
    scans_.emplace(id, std::move(scan));
    ScanNext(id, /*more=*/true);
}

void MemoryLocalEngine::ScanNext(uint64_t id, bool more) {
    auto it = scans_.find(id);
    if (it == scans_.end()) {
        return;
    }
    Scan& scan = it->second;
    if (!more || scan.next == scan.values.size()) {
        ScanDone done = std::move(scan.done);
        scans_.erase(it);
        done(ErrorCode::OK);
        return;
    }
    const size_t n = std::min(kScanChunkKeys, scan.values.size() - scan.next);
    std::vector<ObjectInfo> batch(
        std::make_move_iterator(scan.values.begin() + scan.next),
        std::make_move_iterator(scan.values.begin() + scan.next + n));
    scan.next += n;
    scan.sink(std::move(batch),
              [inbox = std::weak_ptr(inbox_), this, id](bool more) {
                  if (auto box = inbox.lock()) {
                      Event event = detail::TaskDone{
                          .run = [this, id, more] { ScanNext(id, more); }};
                      box->Push(event);
                  }
              });
}

void MemoryLocalEngine::HandleClear(ClearRequest& request) {
    cleared_before_ = next_put_id_;
    deleted_before_.clear();
    objects_.clear();
    write_order_.clear();
    used_bytes_ = 0;
    forever_bytes_ = 0;
    PublishStats();
    request.done(ErrorCode::OK);
}

}  // namespace mooncake::v2::local_engine
