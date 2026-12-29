#pragma once

#include "client_service.h"
#include "client_buffer.h"
#include "storage_backend.h"
#include "pinned_buffer_pool.h"
#include "rpc_types.h"
#include "thread_pool.h"

namespace mooncake {

struct SsdMetric;
namespace testing {
class RealClientTest;
}

class FileStorage {
   public:
    FileStorage(const FileStorageConfig& config, std::shared_ptr<Client> client,
                const std::string& local_rpc_addr,
                SsdMetric* ssd_metric = nullptr);
    ~FileStorage();

    tl::expected<void, ErrorCode> Init();

    /**
     * @brief The client reuses the client_id of the previous process on this
     * SSD directory (see client_identity.h). When ReportSsdCapacity confirms
     * the master still holds the LOCAL_DISK registration, Init does not
     * mount. It skips the startup rescan too when `registration_complete`:
     * the previous process recorded that its rescan had registered the whole
     * disk. Otherwise (a rescan cut short, a registration the master lost)
     * Init rescans as usual, under the same id. Bucket backend only; call
     * before Init.
     */
    void SetReusedClientId(bool reused, bool registration_complete) {
        reused_client_id_ = reused;
        previous_registration_complete_ = registration_complete;
    }

    /**
     * @brief Init found the registration of a reused client_id and skipped
     * the startup rescan.
     */
    [[nodiscard]] bool KeptRegistrationAtStartup() const {
        return kept_registration_at_startup_;
    }

    /**
     * @brief Reports whether the master's LOCAL_DISK registration of this
     * client is known to cover the whole disk: a rescan registered every
     * object and no mount has replaced the registration since. Later changes
     * reach the master one by one (offload, eviction), so it stays true until
     * the next mount. A successor process reuses the client_id without a
     * rescan only after true.
     *
     * Called with false before a LOCAL_DISK mount (which may create an empty
     * registration) and before a rescan, with true once a rescan has
     * registered the whole disk and none is pending. Calls are serialized
     * and in order, and the false comes before the mount or rescan it
     * precedes. Set before Init; set an empty one before the listener's
     * owner goes (the heartbeat thread runs until this object is destroyed).
     */
    void SetRegistrationStateListener(
        std::function<void(bool complete)> listener);

    void RemoveAll();

    /**
     * @brief Deregisters this store's disk tier from the master, then waits out
     * a grace period so offload reads already in flight can finish.
     *
     * Meant for a shutdown hook that runs before the process is signalled. Once
     * this returns, the master no longer names this store as the owner of any
     * offloaded key, so a reader gets a clean miss instead of a peer that is
     * about to disappear. Unlike a memory replica, which the NIC serves without
     * the process, a disk replica is read and pushed by this process -- hence
     * the grace period rather than an immediate exit.
     *
     * Latches offloading off first: the heartbeat re-mounts the segment
     * whenever the master answers SEGMENT_NOT_FOUND, which would otherwise
     * undo this within one heartbeat interval. The latch and the
     * deregistration happen under offloading_mutex_, the lock the heartbeat
     * holds across its master RPCs, so a tick that read the latch before it
     * was set cannot resume after the deregistration and re-mount: it either
     * finished before the drain latched, or it re-checks the latch when it
     * acquires the lock. The latch is not reversible on success; the process
     * is expected to exit.
     */
    tl::expected<void, ErrorCode> DrainLocalDiskSegment(
        uint64_t grace_period_ms);

    /**
     * @brief Result of BatchGet operation containing batch_id and buffer
     * pointers.
     */
    struct BatchGetResult {
        uint64_t batch_id;
        std::vector<uint64_t> pointers;
    };

    struct LocalBatchResult {
        std::vector<uint64_t> pointers;

       private:
        friend class FileStorage;
        std::shared_ptr<void> owner;
    };

    /**
     * @brief Reads multiple key-value (KV) entries from local storage and
     * forwards them to a remote node.
     * @param keys                 List of keys to read from the local KV store
     * @param sizes                Expected size in bytes for each value
     * @return tl::expected<BatchGetResult, ErrorCode> containing batch_id and
     * buffer pointers.
     */
    tl::expected<BatchGetResult, ErrorCode> BatchGet(
        const std::vector<std::string>& keys,
        const std::vector<int64_t>& sizes);

    tl::expected<LocalBatchResult, ErrorCode> BatchGetLocal(
        const std::vector<std::string>& keys,
        const std::vector<int64_t>& sizes);

    tl::expected<void, ErrorCode> BatchGetInto(
        const std::vector<std::string>& keys, const std::vector<int64_t>& sizes,
        const std::vector<std::vector<Slice>>& destinations);

    tl::expected<void, ErrorCode> BatchGetIntoRemote(
        const std::vector<std::string>& keys, const std::vector<int64_t>& sizes,
        const std::string& destination_endpoint,
        const std::vector<std::vector<OffloadDestinationSlice>>& destinations);

    [[nodiscard]] bool HasPinnedRestoreArena() const {
        return pinned_restore_arena_allocator_ != nullptr;
    }

    FileStorageConfig config_;

    /**
     * @brief Releases buffer associated with a specific batch_id.
     * Called by remote client after transfer completion.
     * @param batch_id The unique identifier of the batch to release
     * @return true if batch was found and released, false otherwise
     */
    bool ReleaseBuffer(uint64_t batch_id);

   private:
    friend class FileStorageTest;
    friend class FileStoragePromotionTest;
    friend class testing::RealClientTest;
    struct AllocatedBatch {
        uint64_t batch_id;
        std::vector<BufferHandle> handles;
        std::unordered_map<std::string, Slice> slices;
        std::chrono::steady_clock::time_point lease_timeout;
        std::vector<uint64_t> pointers;
        uint64_t total_size;

        AllocatedBatch() : batch_id(0), total_size(0) {}
        AllocatedBatch(AllocatedBatch&&) = default;
        AllocatedBatch& operator=(AllocatedBatch&&) = default;

        AllocatedBatch(const AllocatedBatch&) = delete;
        AllocatedBatch& operator=(const AllocatedBatch&) = delete;

        ~AllocatedBatch() = default;
    };

    /**
     * @brief Offload object data and metadata.
     * @return tl::expected<void, ErrorCode> indicating operation status.
     */
    tl::expected<void, ErrorCode> OffloadObjects(
        const std::vector<OffloadTaskItem>& offloading_objects,
        bool flush_deferred = false);

    /**
     * @brief Classifies a BatchOffload error as affecting only the current
     * bucket rather than the whole offload cycle.
     *
     * Such an error means the bucket's keys simply cannot be persisted this
     * round; OffloadObjects reports them back to the master as failed (so their
     * offloading tasks and source-replica refcounts are released) and continues
     * with the remaining buckets, instead of aborting the entire cycle.
     *
     *   - INVALID_READ: source data for these keys could not be read/staged.
     *   - OBJECT_ALREADY_EXISTS: the key(s) were already offloaded, or are
     *     being offloaded concurrently. The bucket backend rejects the whole
     *     bucket atomically by design (see BucketStorageBackend::BatchOffload
     *     and its ReserveWrite duplicate guard). Treating this as fatal
     *     aborted the cycle, leaked offloading tasks, and left master/SSD
     *     metadata inconsistent, which surfaced as spurious INVALID_KEY on the
     *     read path (issue #2827).
     */
    static bool IsPerBucketSoftOffloadError(ErrorCode error);

    /**
     * @brief Performs a heartbeat operation for the FileStorage component.
     * 1. Sends object status (e.g., access frequency, size) to the master via
     * client.
     * 2. Receives feedback on which objects should be offloaded.
     * 3. Triggers asynchronous offloading of pending objects.
     * 4. If offload work was returned, pulls and processes any pending L2->L1
     *    promotion tasks queued by the master (mirror of step 1+2 in the
     *    reverse direction).
     * 5. Runs proactive local-disk watermark eviction.
     * @return tl::expected<void, ErrorCode> indicating operation status.
     */
    tl::expected<void, ErrorCode> Heartbeat();

    /**
     * @brief Drives the L2->L1 promotion pipeline for one heartbeat tick.
     * Pulls promotion work from the master, stages a MEMORY replica for each
     * key, copies the bytes from local SSD into that replica, and notifies the
     * master on success. A failure on any single key is logged and skipped;
     * the master-side reaper decrements the source replica's refcnt and
     * erases the task entry on TTL expiry, and any orphaned PROCESSING
     * MEMORY replica is reaped via the standard discarded-replicas path.
     * @return tl::expected<void, ErrorCode> indicating operation status.
     */
    tl::expected<void, ErrorCode> ProcessPromotionTasks();

    tl::expected<bool, ErrorCode> IsEnableOffloading();

    tl::expected<void, ErrorCode> RunDiskWatermarkEviction();

    tl::expected<void, ErrorCode> NotifyEvictedDiskReplicas(
        const std::vector<std::string>& evicted_keys);

    tl::expected<void, ErrorCode> BatchLoad(
        std::unordered_map<std::string, Slice>& batch_object);

    tl::expected<void, ErrorCode> BatchLoadWithCallback(
        std::unordered_map<std::string, Slice>& batch_object,
        const StorageBackendInterface::LoadCompletionHandler&
            completion_handler);

    tl::expected<void, ErrorCode> BatchQuerySegmentSlices(
        const std::vector<std::string>& keys, const std::string& tenant_id,
        std::unordered_map<std::string, std::vector<Slice>>& batched_slices);

    tl::expected<void, ErrorCode> RegisterLocalMemory();

    tl::expected<std::shared_ptr<AllocatedBatch>, ErrorCode> AllocateBatch(
        const std::vector<std::string>& keys, const std::vector<int64_t>& sizes,
        ClientBufferAllocator& allocator);

    tl::expected<std::shared_ptr<AllocatedBatch>, ErrorCode> LoadBatch(
        const std::vector<std::string>& keys, const std::vector<int64_t>& sizes,
        bool prefer_pinned);

    void ClientBufferGCThreadFunc();

    /**
     * @brief Re-registers all offloaded objects with the master.
     * Run in the background after Init() and after the master loses the
     * LOCAL_DISK segment. On the bucket backend each batch is retried on
     * transient master errors and batches are paced by
     * MOONCAKE_OFFLOAD_RESCAN_BATCH_INTERVAL_MS.
     */
    tl::expected<void, ErrorCode> ReRegisterOffloadedObjects();

    // Records a new metadata resync request (see resync_requested_gen_).
    void RequestMetadataResync();
    bool MetadataResyncPending() const;

    /**
     * @brief Runs ReRegisterOffloadedObjects() on rescan_future_ for the
     * resync generation requested so far. The caller makes sure no rescan is
     * in flight. A rescan that fails on a transient error leaves the request
     * pending; the heartbeat retries it with an increasing backoff.
     */
    void StartMetadataRescan(const char* reason);

    // RemoveAll() body; the caller holds disk_mutation_mutex_.
    void RemoveAllLocked();

    // Sleeps for `duration`, waking early once stopping_ is set. Returns
    // false if it woke because FileStorage is stopping.
    bool SleepUnlessStopping(std::chrono::milliseconds duration);

    std::shared_ptr<Client> client_;
    SsdMetric* ssd_metric_{nullptr};
    std::string local_rpc_addr_;
    // Pinned memory for GPU staging and SSD-to-GPU restores.
    std::unique_ptr<PinnedBufferPool> pinned_buffer_pool_;
    PinnedBufferPool::Buffer pinned_restore_arena_;
    std::shared_ptr<ClientBufferAllocator> pinned_restore_arena_allocator_;
    std::shared_ptr<StorageBackendInterface> storage_backend_;
    std::shared_ptr<ClientBufferAllocator> client_buffer_allocator_;
    std::unique_ptr<ThreadPool> batch_get_copy_pool_;
    mutable Mutex client_buffer_mutex_;
    std::unordered_map<uint64_t, std::shared_ptr<AllocatedBatch>> GUARDED_BY(
        client_buffer_mutex_) client_buffer_allocated_batches_;
    std::atomic<uint64_t> next_batch_id_{1};

    mutable Mutex offloading_mutex_;
    bool GUARDED_BY(offloading_mutex_) enable_offloading_;
    std::atomic<bool> heartbeat_running_;
    bool reused_client_id_{false};
    bool previous_registration_complete_{false};
    bool kept_registration_at_startup_{false};
    // What the registration state listener was last told. A rescan of
    // generation >= registration_needs_gen_ has to succeed, with none
    // pending, before the registration covers the disk; a mount raises it
    // past every generation requested so far.
    mutable Mutex registration_state_mutex_;
    bool registration_complete_ GUARDED_BY(registration_state_mutex_){false};
    uint64_t registration_needs_gen_ GUARDED_BY(registration_state_mutex_){1};
    // Called under registration_state_mutex_: once a new listener is set
    // (or none), the previous one is not running and is not called again.
    std::function<void(bool complete)> registration_state_listener_
        GUARDED_BY(registration_state_mutex_);
    // Before a mount or a rescan: the registration no longer covers the disk.
    void MarkRegistrationIncomplete();
    // After a rescan succeeds: complete when no rescan is still needed.
    void MaybeMarkRegistrationComplete();
    void SetRegistrationCompleteLocked(bool complete)
        REQUIRES(registration_state_mutex_);
    std::thread heartbeat_thread_;
    std::atomic<bool> client_buffer_gc_running_;
    std::thread client_buffer_gc_thread_;
    std::future<void> rescan_future_;
    // A metadata resync is pending while requested > completed. Every
    // request (startup, LOCAL_DISK re-mount after a master restart) bumps
    // resync_requested_gen_; a rescan records the generation it started at
    // and, once it succeeds, advances resync_completed_gen_ to that value
    // only. A request that arrives while a rescan is already past part of
    // the disk therefore stays pending and runs a fresh full rescan.
    std::atomic<uint64_t> resync_requested_gen_{0};
    std::atomic<uint64_t> resync_completed_gen_{0};
    // Earliest steady_clock time (ms since its epoch) the heartbeat may retry
    // a failed rescan, and the backoff applied after the next failure.
    std::atomic<int64_t> rescan_retry_not_before_ms_{0};
    std::atomic<int64_t> rescan_retry_backoff_ms_{0};
    // Serializes "check an object is still on disk, then register it with the
    // master" in a rescan batch against everything that deletes objects from
    // disk and withdraws their master replicas (offload-time eviction,
    // watermark eviction, RemoveAll). Without it a rescan could re-register an
    // object the heartbeat had just evicted, leaving the master a replica that
    // points at a deleted bucket. Lock order: the bucket backend's scan cursor
    // (iterator_mutex_) -> this -> backend data locks.
    mutable Mutex disk_mutation_mutex_;
    // Set first thing in the destructor so a background metadata rescan stops
    // at its next batch instead of re-registering the rest of the disk.
    std::atomic<bool> stopping_{false};
    // BucketStorageBackend keeps an undersized tail bucket across heartbeat
    // cycles. Keep the corresponding master tasks here as well so the next
    // cycle can query their source replicas and acknowledge them correctly.
    std::unordered_map<std::string, OffloadTaskItem> deferred_offloading_tasks_;
    std::optional<std::chrono::steady_clock::time_point>
        deferred_offloading_since_;
    // Set by DrainLocalDiskSegment under offloading_mutex_. Stops the
    // heartbeat -- which would otherwise re-mount the segment the drain just
    // deregistered -- and aborts an in-flight metadata rescan. Checked at
    // Heartbeat entry (fast path, also guards the rescan-retry block) and
    // again under offloading_mutex_ before the heartbeat RPC, because a tick
    // parked on that lock passed the entry check before the drain latched.
    std::atomic<bool> draining_{false};
};

}  // namespace mooncake
