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

// In-memory local engine: holds values in process memory and loses them on
// restart. For tests, and for checking that the LocalEngine interface does
// not lean on any one implementation. Not for production.
//
// All engine state is touched only on the engine's IO thread (or by Open and
// Close, when it is not running), so it
// takes no lock. Submit* only appends to the inbox.
#pragma once

#include <mutex>
#include <deque>
#include <map>
#include <optional>
#include <unordered_map>

#include "local_engine/engine_inbox.h"
#include "mooncake_v2/local_engine/local_engine.h"

namespace mooncake::v2::local_engine {

class MemoryLocalEngine final : public LocalEngine {
   public:
    MemoryLocalEngine();
    ~MemoryLocalEngine() override;

    tl::expected<void, ErrorCode> Open(const Options& options,
                                       EvictionListener* listener) override;
    void Close() override;

    using LocalEngine::SubmitPut;
    // Places no value: every location is none.
    void SubmitPut(std::vector<PutItem> items, Priority priority,
                   PutDoneWithLocation done) override;
    void SubmitGet(std::vector<GetItem> items, Priority priority,
                   GetItemDone item_done, GetDone done) override;
    void SubmitDelete(std::vector<std::string> keys, DeleteDone done) override;
    void SubmitScan(ScanSink sink, ScanDone done) override;
    void SubmitClear(ClearDone done) override;
    // No buckets: no event, an empty listing, reads NOT_SUPPORTED.
    void SetBucketObserver(BucketObserver*) override {}
    void SubmitListBuckets(BucketSink sink, ListBucketsDone done) override;
    void SubmitReadBucketRange(uint64_t bucket_id, uint32_t seal_tag,
                               std::vector<BucketRange> ranges,
                               Priority priority,
                               ReadBucketRangeDone done) override;

    Stats GetStats() const override;
    BatchHint GetBatchHint() const override;
    uint64_t ReadCapacity(uint64_t value_size) const override;
    uint64_t ZeroCopyAlignment() const override { return 0; }  // always copied

    // Most keys offered to the listener at once.
    static constexpr size_t kEvictChunkKeys = 1024;
    // Most keys passed to the scan sink at once.
    static constexpr size_t kScanChunkKeys = 1024;

   private:
    using TimePoint = std::chrono::system_clock::time_point;

    using Event = detail::Event;
    using Inbox = detail::Inbox;
    using GetRequest = detail::GetRequest;
    using DeleteRequest = detail::DeleteRequest;
    using ScanRequest = detail::ScanRequest;
    using ClearRequest = detail::ClearRequest;
    using EvictAnswer = detail::EvictAnswer;

    // A put being run: the request and how far it got.
    struct PendingPut {
        detail::PutRequest request;
        std::vector<ErrorCode> results;
        size_t next = 0;
    };

    struct Entry {
        std::shared_ptr<const std::string> value;
        std::string meta;
        Ttl ttl = kTtlAuto;
        TimePoint protected_until;
        // Write order; also tells a finished eviction whether the key was
        // written again while the notice was out.
        uint64_t seq = 0;
        // The put that wrote it; a put of the key submitted earlier and
        // finishing later does not replace it.
        uint64_t put_id = 0;
        bool evicting = false;
        TimePoint last_access;
        bool read_since_write = false;
    };

    struct Eviction {
        uint64_t id = 0;
        std::vector<std::pair<std::string, uint64_t>> keys;  // key, seq
        // The put waiting for it; 0 for eviction by watermark.
        uint64_t for_put = 0;
    };

    enum class EvictionStart { kNothingToEvict, kPending, kDone };

    // One round of the IO thread: handles at most `max_events` events and
    // returns how many.
    size_t PollOnce(size_t max_events);

    void Handle(Event& event);
    void HandleGet(GetRequest& request);
    void HandleDelete(DeleteRequest& request);
    void HandleScan(ScanRequest& request);
    void HandleClear(ClearRequest& request);
    void HandleEvictAnswer(const EvictAnswer& answer);
    // Hands the next batch of a scan to its sink, or finishes it.
    void ScanNext(uint64_t scan, bool more);

    // Runs every queued put as far as it has room, finishes the ones that
    // are done, then evicts by watermark if needed.
    void RunPuts();
    // OK, an error, or nullopt with `*target` set when the value needs
    // used bytes to drop to `*target` first.
    std::optional<ErrorCode> TryPut(const PutItem& item, uint64_t put_id,
                                    uint64_t* target);
    void MaybeEvictByWatermark();
    EvictionStart StartEviction(uint64_t target, bool allow_protected,
                                uint64_t for_put);
    void FinishEviction(bool commit);
    void Erase(std::unordered_map<std::string, Entry>::iterator it);
    ObjectInfo Info(const std::string& key, const Entry& entry) const;
    TimePoint Now() const;
    void PublishStats();

    std::shared_ptr<Inbox> inbox_;
    detail::IoThread io_thread_;

    // IO-thread state.
    Options options_;
    EvictionListener* listener_ = nullptr;
    bool open_ = false;
    std::unordered_map<std::string, Entry> objects_;
    // seq -> key of every value that is not kTtlForever, in write order.
    std::map<uint64_t, std::string> write_order_;
    uint64_t next_seq_ = 1;
    uint64_t used_bytes_ = 0;
    uint64_t forever_bytes_ = 0;
    // By id, in arrival order.
    std::map<uint64_t, PendingPut> puts_;
    uint64_t next_put_id_ = 1;
    // A delete that came while puts were pending: the next put id then.
    // Puts submitted before it do not bring the key back. Dropped once no
    // put is pending.
    std::unordered_map<std::string, uint64_t> deleted_before_;
    // Likewise for Clear, for every key.
    uint64_t cleared_before_ = 0;
    std::optional<Eviction> eviction_;
    uint64_t next_eviction_id_ = 1;
    // Watermark eviction under way: set above the high watermark, cleared
    // at the low one.
    bool evict_to_low_ = false;
    // Scans being handed out: what they took when they started.
    struct Scan {
        ScanSink sink;
        ScanDone done;
        std::vector<ObjectInfo> values;
        size_t next = 0;
    };
    std::unordered_map<uint64_t, Scan> scans_;
    uint64_t next_scan_id_ = 1;

    // Counters; the rest of Stats is filled in by PublishStats.
    Stats counters_;
    // Snapshot for GetStats.
    mutable std::mutex stats_mutex_;
    Stats published_;
};

}  // namespace mooncake::v2::local_engine
