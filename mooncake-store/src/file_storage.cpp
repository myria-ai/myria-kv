#include "file_storage.h"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <future>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

#include "aligned_client_buffer.h"
#include "environ.h"
#include "offload_profile.h"
#include "storage_backend.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "client_metric.h"
#include "utils.h"
#include "device/accelerator_registry.h"
#ifdef USE_URING
#include "file_interface.h"
#endif

namespace mooncake {

namespace {

constexpr int64_t kDefaultBatchGetCopyThreads = 1;
constexpr int64_t kMaxBatchGetCopyThreads = 64;
constexpr int64_t kDefaultBatchGetCopyObjectsPerTask = 16;
constexpr int64_t kMaxBatchGetCopyObjectsPerTask = 1024;
constexpr int64_t kDefaultRemoteTransferBytesPerTask = 4 * 1024 * 1024;
constexpr int64_t kMinRemoteTransferBytesPerTask = 64 * 1024;
constexpr int64_t kMaxRemoteTransferBytesPerTask = 1024 * 1024 * 1024;
constexpr int64_t kDefaultRemoteTransferObjectsPerTask = 64;
constexpr int64_t kMaxRemoteTransferObjectsPerTask = 4096;

// Retries for master RPCs on the disk-tier registration path. A master that
// is sweeping stale handles after a client expiry, or handling many restarted
// clients at once, answers late; giving up on the first timeout used to fail
// FileStorage::Init and take the whole client process down with it.
constexpr int kMountLocalDiskSegmentAttempts = 6;
constexpr int kRescanBatchAttempts = 5;
constexpr std::chrono::milliseconds kMasterRetryInitialBackoff{1000};
constexpr std::chrono::milliseconds kMasterRetryMaxBackoff{16000};

// Pause between two NotifyOffloadSuccess batches of a metadata rescan, so a
// restarted client re-registering tens of millions of keys leaves the master
// room for everyone else's RPCs.
constexpr int64_t kDefaultRescanBatchIntervalMs = 10;
constexpr int64_t kMaxRescanBatchIntervalMs = 10000;

// Backoff between whole-disk rescan retries after a rescan fails.
constexpr int64_t kRescanRetryInitialBackoffMs = 10'000;
constexpr int64_t kRescanRetryMaxBackoffMs = 300'000;

int64_t SteadyNowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

bool IsTransientMasterError(ErrorCode err) {
    return err == ErrorCode::RPC_TIMEOUT || err == ErrorCode::RPC_FAIL ||
           err == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS ||
           // OpLog writer back-pressure: the pending-entry window is full.
           err == ErrorCode::TASK_PENDING_LIMIT_EXCEEDED;
}

// Registration errors that are about the batch's own objects and fail the
// same way on every retry. A rescan skips such a batch instead of restarting
// the whole disk over it; any other error stops the rescan, which is retried
// with backoff.
bool IsPermanentRegistrationError(ErrorCode err) {
    return err == ErrorCode::TENANT_NOT_REGISTERED ||
           err == ErrorCode::INVALID_PARAMS || err == ErrorCode::INVALID_KEY;
}

std::chrono::milliseconds NextMasterRetryBackoff(
    std::chrono::milliseconds backoff) {
    return std::min(backoff * 2, kMasterRetryMaxBackoff);
}

std::chrono::milliseconds GetRescanBatchInterval() {
    const int64_t requested =
        Environ::GetInt64("MOONCAKE_OFFLOAD_RESCAN_BATCH_INTERVAL_MS",
                          kDefaultRescanBatchIntervalMs);
    if (requested < 0 || requested > kMaxRescanBatchIntervalMs) {
        LOG(WARNING) << "Invalid MOONCAKE_OFFLOAD_RESCAN_BATCH_INTERVAL_MS="
                     << requested << "; using default "
                     << kDefaultRescanBatchIntervalMs;
        return std::chrono::milliseconds(kDefaultRescanBatchIntervalMs);
    }
    return std::chrono::milliseconds(requested);
}

size_t GetBatchGetCopyThreadCount() {
    const int64_t requested = Environ::GetInt64("MOONCAKE_OFFLOAD_COPY_THREADS",
                                                kDefaultBatchGetCopyThreads);
    if (requested < 1 || requested > kMaxBatchGetCopyThreads) {
        LOG(WARNING) << "Invalid MOONCAKE_OFFLOAD_COPY_THREADS=" << requested
                     << "; using default " << kDefaultBatchGetCopyThreads;
        return static_cast<size_t>(kDefaultBatchGetCopyThreads);
    }
    return static_cast<size_t>(requested);
}

size_t GetBatchGetCopyObjectsPerTask() {
    const int64_t requested =
        Environ::GetInt64("MOONCAKE_OFFLOAD_COPY_OBJECTS_PER_TASK",
                          kDefaultBatchGetCopyObjectsPerTask);
    if (requested < 1 || requested > kMaxBatchGetCopyObjectsPerTask) {
        LOG(WARNING) << "Invalid MOONCAKE_OFFLOAD_COPY_OBJECTS_PER_TASK="
                     << requested << "; using default "
                     << kDefaultBatchGetCopyObjectsPerTask;
        return static_cast<size_t>(kDefaultBatchGetCopyObjectsPerTask);
    }
    return static_cast<size_t>(requested);
}

size_t GetRemoteTransferBytesPerTask() {
    const int64_t requested =
        Environ::GetInt64("MOONCAKE_OFFLOAD_REMOTE_TRANSFER_BYTES_PER_TASK",
                          kDefaultRemoteTransferBytesPerTask);
    if (requested < kMinRemoteTransferBytesPerTask ||
        requested > kMaxRemoteTransferBytesPerTask) {
        LOG(WARNING)
            << "Invalid MOONCAKE_OFFLOAD_REMOTE_TRANSFER_BYTES_PER_TASK="
            << requested << "; using default "
            << kDefaultRemoteTransferBytesPerTask;
        return static_cast<size_t>(kDefaultRemoteTransferBytesPerTask);
    }
    return static_cast<size_t>(requested);
}

size_t GetRemoteTransferObjectsPerTask() {
    const int64_t requested =
        Environ::GetInt64("MOONCAKE_OFFLOAD_REMOTE_TRANSFER_OBJECTS_PER_TASK",
                          kDefaultRemoteTransferObjectsPerTask);
    if (requested < 1 || requested > kMaxRemoteTransferObjectsPerTask) {
        LOG(WARNING)
            << "Invalid MOONCAKE_OFFLOAD_REMOTE_TRANSFER_OBJECTS_PER_TASK="
            << requested << "; using default "
            << kDefaultRemoteTransferObjectsPerTask;
        return static_cast<size_t>(kDefaultRemoteTransferObjectsPerTask);
    }
    return static_cast<size_t>(requested);
}

struct BatchGetObjectCopy {
    Slice source;
    const std::vector<Slice>* destinations;
};

struct BatchGetCopyResult {
    size_t bytes{0};
    int64_t queue_us{0};
    int64_t copy_us{0};
};

std::vector<OffloadTaskItem> BuildOffloadTasksFromStorageKeys(
    const std::vector<std::string>& storage_keys,
    const std::vector<StorageObjectMetadata>& metadatas) {
    std::vector<OffloadTaskItem> tasks;
    tasks.reserve(storage_keys.size());
    for (size_t i = 0; i < storage_keys.size(); ++i) {
        auto [tenant_id, key] = TenantId::ParseScopedKey(storage_keys[i]);
        const int64_t size =
            i < metadatas.size() ? metadatas[i].data_size : int64_t{0};
        tasks.push_back(OffloadTaskItem{.tenant_id = tenant_id.value(),
                                        .key = std::move(key),
                                        .size = size});
    }
    return tasks;
}

}  // namespace

FileStorage::FileStorage(const FileStorageConfig& config,
                         std::shared_ptr<Client> client,
                         const std::string& local_rpc_addr,
                         SsdMetric* ssd_metric)
    : config_(config),
      client_(client),
      ssd_metric_(ssd_metric),
      local_rpc_addr_(local_rpc_addr),
      pinned_buffer_pool_(std::make_unique<PinnedBufferPool>()),
      client_buffer_allocator_(AlignedClientBufferAllocator::create(
          config.local_buffer_size, client ? client->GetProtocol() : "")),
      batch_get_copy_pool_(
          std::make_unique<ThreadPool>(GetBatchGetCopyThreadCount())) {
    if (config_.storage_backend_type == StorageBackendType::kDistributed) {
        config_.enable_dfs = true;
    }
    if (!config.Validate()) {
        throw std::invalid_argument("Invalid FileStorage configuration");
    }

    if (config.pinned_restore_arena_size > 0) {
        if (config.use_uring) {
            LOG(WARNING) << "Pinned SSD restore is disabled with io_uring";
        } else if (!client ||
                   !client->CanUseLocalMemcpy(client->GetSegmentEndpoint())) {
            LOG(WARNING)
                << "Pinned SSD restore is disabled: local memcpy unavailable";
        } else {
            auto buffer = PinnedBufferPool::AllocatePinned(
                static_cast<size_t>(config.pinned_restore_arena_size));
            if (buffer.pinned_host.addr) {
                pinned_restore_arena_ = std::move(buffer);
                pinned_restore_arena_allocator_ = ClientBufferAllocator::create(
                    pinned_restore_arena_.data, pinned_restore_arena_.capacity,
                    client->GetProtocol());
                LOG(INFO) << "Initialized pinned SSD restore arena, size="
                          << pinned_restore_arena_.capacity;
            } else {
                LOG(WARNING) << "Failed to allocate pinned SSD restore arena";
            }
        }
    }

    auto create_storage_backend_result = CreateStorageBackend(config_);
    if (!create_storage_backend_result) {
        LOG(ERROR) << "Failed to create storage backend";
        throw std::runtime_error("Failed to create storage backend");
    }

    storage_backend_ = create_storage_backend_result.value();
    if (auto bucket_backend =
            std::dynamic_pointer_cast<BucketStorageBackend>(storage_backend_)) {
        bucket_backend->SetSsdMetric(ssd_metric_);
    }
    if (auto distributed_backend =
            std::dynamic_pointer_cast<DistributedStorageBackend>(
                storage_backend_)) {
        if (client_) {
            client_->SetDfsStorageBackend(distributed_backend);
        }
    }

    // Register the client buffer with the process-wide io_uring fixed-buffer
    // mechanism. This must happen before any I/O threads start so that they
    // can lazily pick up the registration on their first I/O call.
#ifdef USE_URING
    if (config.use_uring) {
        auto aligned_allocator =
            std::static_pointer_cast<AlignedClientBufferAllocator>(
                client_buffer_allocator_);
        if (aligned_allocator) {
            void* base_ptr = aligned_allocator->get_base_pointer();
            size_t size = aligned_allocator->get_total_size();
            if (UringFile::register_global_buffer(base_ptr, size)) {
                LOG(INFO) << "Successfully registered buffer with UringFile: "
                          << "base=" << base_ptr << ", size=" << size;
            } else {
                LOG(WARNING) << "Failed to register buffer with UringFile";
            }
        }
    }
#endif
}

FileStorage::~FileStorage() {
    LOG(INFO) << "Shutdown FileStorage...";
    // Lets a background metadata rescan stop at its next batch.
    stopping_.store(true);
    heartbeat_running_ = false;
    if (heartbeat_thread_.joinable()) {
        heartbeat_thread_.join();
    }
    client_buffer_gc_running_ = false;
    if (client_buffer_gc_thread_.joinable()) {
        client_buffer_gc_thread_.join();
    }
    // The heartbeat thread, the only other starter of rescans, is gone. Wait
    // here rather than in rescan_future_'s own destructor: members declared
    // after it (the resync counters, stopping_, draining_) are destroyed
    // before it, and the rescan reads them until it returns.
    if (rescan_future_.valid()) {
        rescan_future_.wait();
    }
}

tl::expected<void, ErrorCode> FileStorage::Init() {
    auto register_memory_result = RegisterLocalMemory();
    if (!register_memory_result) {
        LOG(ERROR) << "Failed to register local memory: "
                   << register_memory_result.error();
        return register_memory_result;
    }
    auto init_storage_backend_result = storage_backend_->Init();
    if (!init_storage_backend_result) {
        LOG(ERROR) << "Failed to init storage backend: "
                   << init_storage_backend_result.error();
        return init_storage_backend_result;
    }
    if (config_.enable_dfs) {
        client_buffer_gc_running_.store(true);
        client_buffer_gc_thread_ =
            std::thread(&FileStorage::ClientBufferGCThreadFunc, this);
        return {};
    }
    auto enable_offloading_result = IsEnableOffloading();
    if (enable_offloading_result.has_value()) {
        LOG(INFO) << "IsEnableOffloading result: "
                  << (enable_offloading_result.value() ? "true" : "false");
    } else {
        LOG(INFO) << "IsEnableOffloading result: error: "
                  << enable_offloading_result.error();
    }
    if (!enable_offloading_result) {
        LOG(ERROR) << "Failed to get enable persist result, error : "
                   << enable_offloading_result.error();
        return tl::make_unexpected(enable_offloading_result.error());
    }
    // A client that reuses the previous process's client_id finds its
    // LOCAL_DISK registration, and every object on disk, already on the
    // master. ReportSsdCapacity confirms that without creating anything:
    // MountLocalDiskSegment would silently create a registration the master
    // has dropped since the startup check, and with the rescan skipped the
    // disk's objects would stay unregistered. When it is gone the client
    // mounts and rescans, as a new id does; when it goes later, the heartbeat
    // gets SEGMENT_NOT_FOUND and does the same.
    bool registration_kept = false;
    if (reused_client_id_ &&
        config_.storage_backend_type == StorageBackendType::kBucket &&
        config_.total_size_limit > 0) {
        auto probe = client_->ReportSsdCapacity(config_.total_size_limit);
        auto backoff = kMasterRetryInitialBackoff;
        for (int attempt = 1;
             !probe && attempt < kMountLocalDiskSegmentAttempts &&
             IsTransientMasterError(probe.error());
             ++attempt) {
            std::this_thread::sleep_for(backoff);
            backoff = NextMasterRetryBackoff(backoff);
            probe = client_->ReportSsdCapacity(config_.total_size_limit);
        }
        if (probe) {
            registration_kept = true;
        } else {
            LOG(WARNING) << "LOCAL_DISK registration of the reused client_id "
                            "not confirmed ("
                         << probe.error()
                         << "); mounting and rescanning the disk";
        }
    }
    // The previous process recorded whether its rescan had registered the
    // whole disk (the identity file). A kept registration with a rescan cut
    // short, by a crash or a restart, still misses objects: rescan, under
    // the same id.
    const bool skip_rescan =
        registration_kept && previous_registration_complete_;
    kept_registration_at_startup_ = skip_rescan;
    if (registration_kept) {
        if (skip_rescan) {
            LOG(INFO) << "The master still holds the LOCAL_DISK registration "
                         "of the reused client_id; skipping the mount and "
                         "the startup rescan";
        } else {
            LOG(INFO) << "The master still holds the LOCAL_DISK registration "
                         "of the reused client_id, but the previous process "
                         "had not finished registering the disk; rescanning "
                         "it";
        }
    }
    if (skip_rescan) {
        MutexLocker lock(&registration_state_mutex_);
        registration_needs_gen_ = 0;
        SetRegistrationCompleteLocked(true);
    } else {
        // Recorded before the mount creates a registration that does not
        // cover the disk yet, and before the rescan.
        MarkRegistrationIncomplete();
    }

    {
        MutexLocker locker(&offloading_mutex_);
        enable_offloading_ = enable_offloading_result.value();
        if (!registration_kept) {
            auto mount_file_storage_result =
                client_->MountLocalDiskSegment(enable_offloading_);
            auto backoff = kMasterRetryInitialBackoff;
            for (int attempt = 1;
                 !mount_file_storage_result &&
                 attempt < kMountLocalDiskSegmentAttempts &&
                 IsTransientMasterError(mount_file_storage_result.error());
                 ++attempt) {
                LOG(WARNING) << "Failed to mount file storage (attempt "
                             << attempt << "/" << kMountLocalDiskSegmentAttempts
                             << "): " << mount_file_storage_result.error()
                             << "; retrying in " << backoff.count() << "ms";
                std::this_thread::sleep_for(backoff);
                backoff = NextMasterRetryBackoff(backoff);
                mount_file_storage_result =
                    client_->MountLocalDiskSegment(enable_offloading_);
            }
            if (!mount_file_storage_result) {
                LOG(ERROR) << "Failed to mount file storage: "
                           << mount_file_storage_result.error();
                return mount_file_storage_result;
            }
        }
    }
    // Report configured SSD capacity to Master so it can populate
    // file_total_capacity_ (the denominator in "SSD Storage: X / Y").
    // Called once at init; old Masters that lack this RPC will log an error
    // but FileStorage continues normally. A kept registration was reported
    // by the probe above.
    if (config_.total_size_limit > 0 && !registration_kept) {
        auto cap_result = client_->ReportSsdCapacity(config_.total_size_limit);
        if (!cap_result) {
            LOG(WARNING) << "ReportSsdCapacity failed (old Master?): "
                         << cap_result.error();
        }
    }

    if (skip_rescan) {
        heartbeat_running_.store(true);
    } else {
        // Objects already on disk are re-registered with the master. On the
        // bucket backend this runs in the background, the same way the
        // heartbeat does after the master loses the LOCAL_DISK segment: done
        // inline, a full disk meant tens of millions of keys sent before
        // Init returned, with any single timed-out batch failing Init and
        // exiting the client. Until the rescan finishes, objects not yet
        // re-registered read as misses; the heartbeat retries a failed
        // rescan. Other backends call the scan handler with their data locks
        // held, which rules out the eviction serialization a background
        // rescan needs, so they keep the inline scan.
        RequestMetadataResync();
        if (config_.storage_backend_type == StorageBackendType::kBucket) {
            heartbeat_running_.store(true);
            StartMetadataRescan("startup");
        } else {
            const uint64_t generation = resync_requested_gen_.load();
            auto rescan_result = ReRegisterOffloadedObjects();
            if (!rescan_result) {
                LOG(ERROR) << "Failed to scan meta and send to master: "
                           << rescan_result.error();
                return rescan_result;
            }
            resync_completed_gen_.store(generation);
            MaybeMarkRegistrationComplete();
            heartbeat_running_.store(true);
        }
    }
    heartbeat_thread_ = std::thread([this]() {
        LOG(INFO) << "Starting periodic task with interval: "
                  << config_.heartbeat_interval_seconds
                  << "s, running is: " << heartbeat_running_.load();
        while (heartbeat_running_.load()) {
            Heartbeat();
            std::this_thread::sleep_for(
                std::chrono::seconds(config_.heartbeat_interval_seconds));
        }
    });
    client_buffer_gc_running_.store(true);
    client_buffer_gc_thread_ =
        std::thread(&FileStorage::ClientBufferGCThreadFunc, this);
    return {};
}

tl::expected<std::shared_ptr<FileStorage::AllocatedBatch>, ErrorCode>
FileStorage::LoadBatch(const std::vector<std::string>& keys,
                       const std::vector<int64_t>& sizes, bool prefer_pinned) {
    const bool use_pinned = prefer_pinned && pinned_restore_arena_allocator_;
    auto& allocator = use_pinned ? *pinned_restore_arena_allocator_
                                 : *client_buffer_allocator_;
    auto allocate_res = AllocateBatch(keys, sizes, allocator);
    if (!allocate_res && use_pinned &&
        allocate_res.error() == ErrorCode::BUFFER_OVERFLOW) {
        VLOG(1) << "Pinned SSD restore arena exhausted; using default arena";
        allocate_res = AllocateBatch(keys, sizes, *client_buffer_allocator_);
    }
    if (!allocate_res) {
        LOG(ERROR) << "Failed to allocate batch objects";
        return tl::make_unexpected(allocate_res.error());
    }
    auto allocated_batch = std::move(allocate_res.value());
    auto result = BatchLoad(allocated_batch->slices);
    if (!result) {
        LOG(ERROR) << "Batch load object failed,err_code = " << result.error();
        return tl::make_unexpected(result.error());
    }

    // After BatchLoad, slice.ptr may have been adjusted by offset_in_buffer
    // (for O_DIRECT aligned reads). Update pointers to reflect actual data
    // positions.
    for (size_t i = 0; i < keys.size(); ++i) {
        auto it = allocated_batch->slices.find(keys[i]);
        if (it != allocated_batch->slices.end()) {
            allocated_batch->pointers[i] =
                reinterpret_cast<uintptr_t>(it->second.ptr);
        }
    }

    return allocated_batch;
}

tl::expected<FileStorage::BatchGetResult, ErrorCode> FileStorage::BatchGet(
    const std::vector<std::string>& keys, const std::vector<int64_t>& sizes) {
    auto start_time = std::chrono::steady_clock::now();
    auto load_result = LoadBatch(keys, sizes, false);
    if (!load_result) return tl::make_unexpected(load_result.error());

    auto allocated_batch = std::move(load_result.value());
    uint64_t batch_id = allocated_batch->batch_id;
    BatchGetResult batch_result{batch_id, allocated_batch->pointers};

    MutexLocker locker(&client_buffer_mutex_);
    client_buffer_allocated_batches_.emplace(batch_id,
                                             std::move(allocated_batch));
    auto end_time = std::chrono::steady_clock::now();
    auto elapsed_time = std::chrono::duration_cast<std::chrono::microseconds>(
                            end_time - start_time)
                            .count();
    VLOG(1) << "Time taken for FileStorage::BatchGet: " << elapsed_time
            << "us, key size: " << keys.size() << ", batch_id: " << batch_id;
    return batch_result;
}

tl::expected<FileStorage::LocalBatchResult, ErrorCode>
FileStorage::BatchGetLocal(const std::vector<std::string>& keys,
                           const std::vector<int64_t>& sizes) {
    auto load_result = LoadBatch(keys, sizes, true);
    if (!load_result) return tl::make_unexpected(load_result.error());

    auto batch = std::move(load_result.value());
    LocalBatchResult result;
    result.pointers = std::move(batch->pointers);
    result.owner = std::move(batch);
    return result;
}

tl::expected<void, ErrorCode> FileStorage::BatchGetInto(
    const std::vector<std::string>& keys, const std::vector<int64_t>& sizes,
    const std::vector<std::vector<Slice>>& destinations) {
    if (keys.size() != sizes.size() || keys.size() != destinations.size()) {
        LOG(ERROR) << "Mismatched BatchGetInto argument counts: keys="
                   << keys.size() << ", sizes=" << sizes.size()
                   << ", destinations=" << destinations.size();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::unordered_map<std::string, const std::vector<Slice>*>
        destinations_by_key;
    destinations_by_key.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        if (sizes[i] < 0) {
            LOG(ERROR) << "Invalid BatchGetInto size for key " << keys[i]
                       << ": " << sizes[i];
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }

        size_t capacity = 0;
        for (const auto& destination : destinations[i]) {
            if (destination.size > 0 && destination.ptr == nullptr) {
                LOG(ERROR) << "Null BatchGetInto destination for key "
                           << keys[i];
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            if (destination.size >
                std::numeric_limits<size_t>::max() - capacity) {
                LOG(ERROR) << "BatchGetInto destination size overflow for key "
                           << keys[i];
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            capacity += destination.size;
        }
        if (capacity < static_cast<size_t>(sizes[i])) {
            LOG(ERROR) << "BatchGetInto destination too small for key "
                       << keys[i] << ": required=" << sizes[i]
                       << ", capacity=" << capacity;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (!destinations_by_key.emplace(keys[i], &destinations[i]).second) {
            LOG(ERROR) << "Duplicate BatchGetInto key: " << keys[i];
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }

    const auto start_time = std::chrono::steady_clock::now();
    auto allocate_res = AllocateBatch(keys, sizes, *client_buffer_allocator_);
    if (!allocate_res) {
        LOG(ERROR) << "Failed to allocate BatchGetInto staging buffers";
        return tl::make_unexpected(allocate_res.error());
    }
    auto allocated_batch = std::move(allocate_res.value());
    const auto allocate_end_time = std::chrono::steady_clock::now();

    const size_t copy_objects_per_task = GetBatchGetCopyObjectsPerTask();
    std::vector<std::future<BatchGetCopyResult>> copy_futures;
    copy_futures.reserve((keys.size() + copy_objects_per_task - 1) /
                         copy_objects_per_task);
    std::vector<BatchGetObjectCopy> pending_copy_objects;
    pending_copy_objects.reserve(copy_objects_per_task);

    auto submit_pending_copy = [this, &copy_futures, &pending_copy_objects,
                                copy_objects_per_task]() {
        if (pending_copy_objects.empty()) return;

        std::vector<BatchGetObjectCopy> copy_objects;
        copy_objects.swap(pending_copy_objects);
        pending_copy_objects.reserve(copy_objects_per_task);
        const auto enqueue_time = std::chrono::steady_clock::now();
        auto copy_task = std::make_shared<
            std::packaged_task<BatchGetCopyResult()>>(
            [copy_objects = std::move(copy_objects), enqueue_time]() {
                const auto copy_start_time = std::chrono::steady_clock::now();
                size_t task_copied = 0;
                for (const auto& object : copy_objects) {
                    const auto* source_ptr =
                        static_cast<const char*>(object.source.ptr);
                    size_t object_copied = 0;
                    for (const auto& destination : *object.destinations) {
                        if (object_copied == object.source.size) break;
                        const size_t copy_size =
                            std::min(destination.size,
                                     object.source.size - object_copied);
                        if (copy_size > 0) {
                            std::memcpy(destination.ptr,
                                        source_ptr + object_copied, copy_size);
                            object_copied += copy_size;
                        }
                    }
                    if (object_copied != object.source.size) {
                        throw std::runtime_error(
                            "BatchGetInto copy did not cover the whole "
                            "object");
                    }
                    task_copied += object_copied;
                }

                const auto copy_end_time = std::chrono::steady_clock::now();
                return BatchGetCopyResult{
                    .bytes = task_copied,
                    .queue_us =
                        std::chrono::duration_cast<std::chrono::microseconds>(
                            copy_start_time - enqueue_time)
                            .count(),
                    .copy_us =
                        std::chrono::duration_cast<std::chrono::microseconds>(
                            copy_end_time - copy_start_time)
                            .count()};
            });
        copy_futures.emplace_back(copy_task->get_future());
        batch_get_copy_pool_->enqueue(
            [copy_task = std::move(copy_task)]() { (*copy_task)(); });
    };

    auto result = BatchLoadWithCallback(
        allocated_batch->slices,
        [&destinations_by_key, &pending_copy_objects, copy_objects_per_task,
         &submit_pending_copy](const std::string& key, const Slice& source) {
            auto destination_it = destinations_by_key.find(key);
            if (destination_it == destinations_by_key.end()) {
                throw std::runtime_error(
                    "BatchGetInto completion has no destination");
            }
            pending_copy_objects.push_back(
                BatchGetObjectCopy{source, destination_it->second});
            if (pending_copy_objects.size() >= copy_objects_per_task) {
                submit_pending_copy();
            }
        });

    bool copy_submission_failed = false;
    try {
        submit_pending_copy();
    } catch (const std::exception& error) {
        LOG(ERROR) << "BatchGetInto failed to submit trailing copy task: "
                   << error.what();
        copy_submission_failed = true;
    } catch (...) {
        LOG(ERROR) << "BatchGetInto failed to submit trailing copy task with "
                      "unknown exception";
        copy_submission_failed = true;
    }
    const auto load_end_time = std::chrono::steady_clock::now();

    size_t copied_bytes = 0;
    int64_t copy_queue_us = 0;
    int64_t copy_queue_max_us = 0;
    int64_t copy_us = 0;
    int64_t copy_max_us = 0;
    bool copy_failed = false;
    for (auto& copy_future : copy_futures) {
        try {
            auto copy_result = copy_future.get();
            copied_bytes += copy_result.bytes;
            copy_queue_us += copy_result.queue_us;
            copy_queue_max_us =
                std::max(copy_queue_max_us, copy_result.queue_us);
            copy_us += copy_result.copy_us;
            copy_max_us = std::max(copy_max_us, copy_result.copy_us);
        } catch (const std::exception& error) {
            LOG(ERROR) << "BatchGetInto async copy failed: " << error.what();
            copy_failed = true;
        } catch (...) {
            LOG(ERROR) << "BatchGetInto async copy failed with unknown "
                          "exception";
            copy_failed = true;
        }
    }
    const auto copy_end_time = std::chrono::steady_clock::now();

    if (!result) return result;
    if (copy_submission_failed || copy_failed) {
        return tl::make_unexpected(ErrorCode::TRANSFER_FAIL);
    }
    if (copied_bytes != allocated_batch->total_size) {
        LOG(ERROR) << "BatchGetInto copied byte count mismatch: expected="
                   << allocated_batch->total_size
                   << ", copied=" << copied_bytes;
        return tl::make_unexpected(ErrorCode::TRANSFER_FAIL);
    }

    static const bool profile_timing =
        Environ::GetBool("MOONCAKE_OFFLOAD_PROFILE_TIMING", false);
    if (profile_timing) {
        const auto elapsed_us = [](const auto& begin, const auto& end) {
            return std::chrono::duration_cast<std::chrono::microseconds>(end -
                                                                         begin)
                .count();
        };
        static auto* profile =
            new OffloadProfileSite("FileStorage::BatchGetInto");
        const auto total_us = elapsed_us(start_time, copy_end_time);
        profile->Record(
            {{"keys", keys.size()},
             {"bytes", allocated_batch->total_size},
             {"copy_jobs", copy_futures.size()},
             {"copy_objects_per_task", copy_objects_per_task},
             {"allocate_us", elapsed_us(start_time, allocate_end_time)},
             {"load_us", elapsed_us(allocate_end_time, load_end_time)},
             {"post_io_copy_wait_us", elapsed_us(load_end_time, copy_end_time)},
             {"copy_queue_us", copy_queue_us},
             {"copy_queue_max_us", copy_queue_max_us},
             {"copy_us", copy_us},
             {"copy_max_us", copy_max_us},
             {"total_us", total_us}},
            total_us);
    }
    return {};
}

tl::expected<void, ErrorCode> FileStorage::BatchGetIntoRemote(
    const std::vector<std::string>& keys, const std::vector<int64_t>& sizes,
    const std::string& destination_endpoint,
    const std::vector<std::vector<OffloadDestinationSlice>>& destinations) {
    if (!client_ || destination_endpoint.empty() ||
        keys.size() != sizes.size() || keys.size() != destinations.size()) {
        LOG(ERROR) << "Invalid remote BatchGetInto arguments: keys="
                   << keys.size() << ", sizes=" << sizes.size()
                   << ", destinations=" << destinations.size()
                   << ", endpoint=" << destination_endpoint;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::unordered_map<std::string, const std::vector<OffloadDestinationSlice>*>
        destinations_by_key;
    destinations_by_key.reserve(keys.size());
    size_t destination_slice_count = 0;
    for (size_t i = 0; i < keys.size(); ++i) {
        if (sizes[i] < 0) {
            LOG(ERROR) << "Negative remote restore size for key " << keys[i];
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        uint64_t destination_size = 0;
        for (const auto& destination : destinations[i]) {
            if ((destination.size != 0 && destination.pointer == 0) ||
                destination.size >
                    std::numeric_limits<uint64_t>::max() - destination_size) {
                LOG(ERROR) << "Invalid remote restore destination for key "
                           << keys[i];
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            destination_size += destination.size;
        }
        if (destination_size != static_cast<uint64_t>(sizes[i])) {
            LOG(ERROR) << "Remote restore destination size mismatch for key "
                       << keys[i] << ": expected=" << sizes[i]
                       << ", got=" << destination_size;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (!destinations_by_key.emplace(keys[i], &destinations[i]).second) {
            LOG(ERROR) << "Duplicate remote restore key: " << keys[i];
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (destinations[i].size() >
            std::numeric_limits<size_t>::max() - destination_slice_count) {
            LOG(ERROR) << "Remote restore destination count overflow";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        destination_slice_count += destinations[i].size();
    }

    const auto start_time = std::chrono::steady_clock::now();
    auto allocate_result =
        AllocateBatch(keys, sizes, *client_buffer_allocator_);
    if (!allocate_result) {
        LOG(ERROR) << "Failed to allocate remote restore staging buffers";
        return tl::make_unexpected(allocate_result.error());
    }
    auto allocated_batch = std::move(allocate_result.value());
    const auto allocate_end_time = std::chrono::steady_clock::now();

    const size_t transfer_bytes_per_task = GetRemoteTransferBytesPerTask();
    const size_t transfer_objects_per_task = GetRemoteTransferObjectsPerTask();
    std::vector<OffloadWriteOperation> pending_operations;
    pending_operations.reserve(destination_slice_count);
    std::vector<TransferFuture> transfer_futures;
    // A transfer is submitted only after a complete object callback, so this
    // is a strict upper bound and prevents allocation after submission.
    transfer_futures.reserve(keys.size());
    size_t pending_bytes = 0;
    size_t pending_objects = 0;
    uint64_t submitted_bytes = 0;
    bool submission_failed = false;

    auto submit_pending = [&]() {
        if (pending_operations.empty()) return;
        if (submission_failed) {
            pending_operations.clear();
            pending_bytes = 0;
            pending_objects = 0;
            return;
        }

        auto future = client_->SubmitOffloadWrites(destination_endpoint,
                                                   pending_operations);
        if (!future) {
            LOG(ERROR) << "Failed to submit pipelined remote restore transfer";
            submission_failed = true;
        } else {
            submitted_bytes += pending_bytes;
            transfer_futures.emplace_back(std::move(*future));
        }
        pending_operations.clear();
        pending_bytes = 0;
        pending_objects = 0;
    };

    ErrorCode load_error = ErrorCode::OK;
    try {
        auto load_result = BatchLoadWithCallback(
            allocated_batch->slices,
            [&](const std::string& key, const Slice& source) {
                if (submission_failed) return;
                auto destination_it = destinations_by_key.find(key);
                if (destination_it == destinations_by_key.end()) {
                    LOG(ERROR)
                        << "Missing pipelined destination for key " << key;
                    submission_failed = true;
                    return;
                }

                size_t source_offset = 0;
                for (const auto& destination : *destination_it->second) {
                    if (destination.size == 0) continue;
                    if (destination.size > source.size - source_offset) {
                        LOG(ERROR)
                            << "Pipelined destination exceeds source for key "
                            << key;
                        submission_failed = true;
                        return;
                    }
                    pending_operations.push_back(OffloadWriteOperation{
                        .source = Slice{static_cast<char*>(source.ptr) +
                                            source_offset,
                                        static_cast<size_t>(destination.size)},
                        .destination = destination.pointer,
                    });
                    source_offset += static_cast<size_t>(destination.size);
                }
                if (source_offset != source.size) {
                    LOG(ERROR)
                        << "Pipelined source was not fully mapped for key "
                        << key;
                    submission_failed = true;
                    return;
                }
                pending_bytes += source.size;
                ++pending_objects;
                if (pending_bytes >= transfer_bytes_per_task ||
                    pending_objects >= transfer_objects_per_task) {
                    submit_pending();
                }
            });
        if (!load_result) {
            load_error = load_result.error();
            pending_operations.clear();
        } else {
            submit_pending();
        }
    } catch (const std::exception& error) {
        LOG(ERROR) << "Pipelined remote restore worker failed: "
                   << error.what();
        load_error = ErrorCode::TRANSFER_FAIL;
        submission_failed = true;
        pending_operations.clear();
    } catch (...) {
        LOG(ERROR) << "Pipelined remote restore worker failed";
        load_error = ErrorCode::TRANSFER_FAIL;
        submission_failed = true;
        pending_operations.clear();
    }
    const auto load_end_time = std::chrono::steady_clock::now();

    ErrorCode transfer_error = ErrorCode::OK;
    for (auto& future : transfer_futures) {
        try {
            // The normal future wait has a timeout. A timeout is not proof that
            // the Transfer Engine stopped using this operation's staging
            // buffer, so remote pushes must wait for true terminal state.
            const auto result = future.waitForQuiescence();
            if (result != ErrorCode::OK && transfer_error == ErrorCode::OK) {
                transfer_error = result;
            }
        } catch (const std::exception& error) {
            LOG(ERROR) << "Pipelined remote restore transfer wait failed: "
                       << error.what();
            transfer_error = ErrorCode::TRANSFER_FAIL;
        } catch (...) {
            LOG(ERROR) << "Pipelined remote restore transfer wait failed";
            transfer_error = ErrorCode::TRANSFER_FAIL;
        }
    }
    const auto transfer_end_time = std::chrono::steady_clock::now();

    // allocated_batch owns all staging buffers until every submitted transfer
    // is complete. It can be released immediately after this function returns.
    if (load_error != ErrorCode::OK) {
        return tl::make_unexpected(load_error);
    }
    if (submission_failed || transfer_error != ErrorCode::OK ||
        submitted_bytes != allocated_batch->total_size) {
        LOG(ERROR) << "Pipelined remote restore failed: submission_failed="
                   << submission_failed << ", transfer_error=" << transfer_error
                   << ", submitted_bytes=" << submitted_bytes
                   << ", expected_bytes=" << allocated_batch->total_size;
        return tl::make_unexpected(transfer_error == ErrorCode::OK
                                       ? ErrorCode::TRANSFER_FAIL
                                       : transfer_error);
    }

    static const bool profile_timing =
        Environ::GetBool("MOONCAKE_OFFLOAD_PROFILE_TIMING", false);
    if (profile_timing) {
        const auto elapsed_us = [](const auto& begin, const auto& end) {
            return std::chrono::duration_cast<std::chrono::microseconds>(end -
                                                                         begin)
                .count();
        };
        static auto* profile =
            new OffloadProfileSite("FileStorage::BatchGetIntoRemote");
        const auto total_us = elapsed_us(start_time, transfer_end_time);
        profile->Record(
            {{"keys", keys.size()},
             {"bytes", allocated_batch->total_size},
             {"transfers", transfer_futures.size()},
             {"allocate_us", elapsed_us(start_time, allocate_end_time)},
             {"load_and_submit_us",
              elapsed_us(allocate_end_time, load_end_time)},
             {"transfer_tail_us", elapsed_us(load_end_time, transfer_end_time)},
             {"total_us", total_us}},
            total_us);
    }
    return {};
}

bool FileStorage::IsPerBucketSoftOffloadError(ErrorCode error) {
    return error == ErrorCode::INVALID_READ ||
           error == ErrorCode::OBJECT_ALREADY_EXISTS;
}

tl::expected<void, ErrorCode> FileStorage::OffloadObjects(
    const std::vector<OffloadTaskItem>& offloading_objects,
    bool flush_deferred) {
    if (offloading_objects.empty() &&
        (!flush_deferred || deferred_offloading_tasks_.empty())) {
        return {};
    }
    std::unordered_map<std::string, int64_t> storage_object_sizes;
    std::unordered_map<std::string, OffloadTaskItem> task_by_storage_key =
        deferred_offloading_tasks_;
    task_by_storage_key.reserve(task_by_storage_key.size() +
                                offloading_objects.size());
    for (const auto& task : offloading_objects) {
        const auto storage_key =
            TenantId(task.tenant_id).MakeScopedKey(task.key);
        task_by_storage_key.insert_or_assign(storage_key, task);
    }
    storage_object_sizes.reserve(task_by_storage_key.size());
    for (const auto& [storage_key, task] : task_by_storage_key) {
        storage_object_sizes.emplace(storage_key, task.size);
    }

    std::vector<std::vector<std::string>> buckets_keys;
    std::unordered_set<std::string> deferred_storage_keys;
    if (auto bucket_backend =
            std::dynamic_pointer_cast<BucketStorageBackend>(storage_backend_)) {
        auto allocate_res = bucket_backend->AllocateOffloadingBuckets(
            storage_object_sizes, buckets_keys, flush_deferred);
        if (!allocate_res) {
            LOG(ERROR) << "AllocateOffloadingBuckets failed with error: "
                       << allocate_res.error();
            return allocate_res;
        }
        deferred_storage_keys = bucket_backend->UngroupedOffloadingObjectKeys();
        std::unordered_map<std::string, OffloadTaskItem> next_deferred_tasks;
        next_deferred_tasks.reserve(deferred_storage_keys.size());
        for (const auto& storage_key : deferred_storage_keys) {
            auto task_it = task_by_storage_key.find(storage_key);
            if (task_it == task_by_storage_key.end()) {
                LOG(ERROR) << "Missing offload task for deferred storage key: "
                           << storage_key;
                continue;
            }
            next_deferred_tasks.emplace(storage_key, task_it->second);
        }
        deferred_offloading_tasks_ = std::move(next_deferred_tasks);
        if (deferred_offloading_tasks_.empty()) {
            deferred_offloading_since_.reset();
        } else if (!deferred_offloading_since_) {
            deferred_offloading_since_ = std::chrono::steady_clock::now();
        }
    } else {
        deferred_offloading_tasks_.clear();
        deferred_offloading_since_.reset();
        std::vector<std::string> keys;
        keys.reserve(storage_object_sizes.size());
        for (const auto& it : storage_object_sizes) {
            keys.emplace_back(it.first);
        }
        buckets_keys.emplace_back(std::move(keys));
    }

    auto complete_handler =
        [this, &task_by_storage_key](
            const std::vector<std::string>& keys,
            std::vector<StorageObjectMetadata>& metadatas) -> ErrorCode {
        VLOG(1) << "Success to store objects, keys count: " << keys.size();
        for (auto& metadata : metadatas) {
            metadata.transport_endpoint = local_rpc_addr_;
        }
        std::vector<OffloadTaskItem> tasks;
        tasks.reserve(keys.size());
        for (const auto& key : keys) {
            auto it = task_by_storage_key.find(key);
            if (it == task_by_storage_key.end()) {
                LOG(ERROR) << "Offload task not found for storage key";
                return ErrorCode::INVALID_KEY;
            }
            tasks.push_back(it->second);
        }
        auto result = client_->NotifyOffloadSuccess(tasks, metadatas);
        if (!result) {
            LOG(ERROR) << "[OFFLOAD] NotifyOffloadSuccess failed with error: "
                       << result.error() << " keys count: " << keys.size();
            return result.error();
        }
        return ErrorCode::OK;
    };

    // Collect keys drained from master queue but not actually offloaded.
    // Report them back with data_size=-1 sentinel so the master can clean up
    // orphaned offloading_tasks and release source replica refcounts.
    std::vector<OffloadTaskItem> failed_tasks;
    std::unordered_set<std::string> all_bucket_keys;
    // Set when a whole-cycle error aborts the bucket loop early. We still fall
    // through to the NACK flush below before returning it, so no drained key is
    // left waiting on the TTL reaper.
    std::optional<ErrorCode> abort_error;

    for (const auto& keys : buckets_keys) {
        for (const auto& k : keys) all_bucket_keys.insert(k);
        std::unordered_map<std::string, std::vector<Slice>> batch_object;
        std::unordered_map<std::string, std::vector<std::string>>
            storage_keys_by_tenant;
        for (const auto& storage_key : keys) {
            const auto it = task_by_storage_key.find(storage_key);
            if (it != task_by_storage_key.end()) {
                storage_keys_by_tenant[it->second.tenant_id].push_back(
                    storage_key);
            }
        }
        for (const auto& [tenant_id, storage_keys] : storage_keys_by_tenant) {
            std::vector<std::string> user_keys;
            user_keys.reserve(storage_keys.size());
            for (const auto& storage_key : storage_keys) {
                user_keys.push_back(task_by_storage_key.at(storage_key).key);
            }
            std::unordered_map<std::string, std::vector<Slice>>
                user_batch_object;
            [[maybe_unused]] auto query_result = BatchQuerySegmentSlices(
                user_keys, tenant_id, user_batch_object);
            // BatchQuerySegmentSlices is now best-effort: it always returns
            // OK. Keys present in user_batch_object go to batch_object; the
            // rest are reported as failed.
            for (const auto& storage_key : storage_keys) {
                const auto& task = task_by_storage_key.at(storage_key);
                auto it = user_batch_object.find(task.key);
                if (it != user_batch_object.end()) {
                    batch_object.emplace(storage_key, std::move(it->second));
                } else {
                    failed_tasks.push_back(task);
                }
            }
        }
        if (batch_object.empty()) {
            continue;
        }

        // D2H staging: replace device slices with host memory slices
        // so that storage_backend (ConcatSlicesToString / BuildBucket /
        // WriteBucket) always receives host pointers.
        std::unordered_map<std::string, std::vector<Slice>> host_batch_object;
        std::vector<PinnedBufferPool::Buffer> staging_bufs;
        auto runtime_accelerator =
            device::GetAcceleratorRegistry().RuntimeAccelerators();

        for (auto& [obj_key, slices] : batch_object) {
            std::vector<Slice> host_slices;
            bool obj_success = true;
            for (const auto& slice : slices) {
                device::PointerInfo info{};
                auto* device =
                    runtime_accelerator.FindDeviceForPointer(slice.ptr, &info);
                if (device) {
                    device->SetContext(info.device_id);
                    auto buf = pinned_buffer_pool_->Acquire(slice.size);
                    if (!device->Copy(buf.data, slice.ptr, slice.size,
                                      device::CopyDirection::kDeviceToHost)) {
                        LOG(ERROR) << "D2H staging failed for key: " << obj_key;
                        pinned_buffer_pool_->Release(std::move(buf));
                        obj_success = false;
                        failed_tasks.push_back(task_by_storage_key.at(obj_key));
                        break;
                    }
                    host_slices.emplace_back(Slice{buf.data, slice.size});
                    staging_bufs.push_back(std::move(buf));
                } else {
                    host_slices.push_back(slice);
                }
            }
            if (obj_success) {
                host_batch_object[obj_key] = std::move(host_slices);
            }
        }

        // If every object in this bucket failed D2H staging, host_batch_object
        // is empty (those keys are already in failed_tasks). Skip BatchOffload,
        // which rejects an empty map as INVALID_KEY and would otherwise trip
        // the whole-cycle abort below for a bucket that has nothing left to
        // persist. staging_bufs can still be non-empty here (an object whose
        // first slices copied fine but a later one failed), so hand those
        // buffers back before continuing: the release loop after BatchOffload
        // is unreachable on this path.
        if (host_batch_object.empty()) {
            for (auto& buf : staging_bufs) {
                pinned_buffer_pool_->Release(std::move(buf));
            }
            continue;
        }

        auto offload_start = std::chrono::steady_clock::now();
        auto bucket_complete_handler =
            [this, offload_start, complete_handler](
                const std::vector<std::string>& keys,
                std::vector<StorageObjectMetadata>& metadatas) -> ErrorCode {
            auto res = complete_handler(keys, metadatas);
            if (res == ErrorCode::OK && ssd_metric_) {
                auto elapsed_us =
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        std::chrono::steady_clock::now() - offload_start)
                        .count();
                int64_t total_bytes = 0;
                for (const auto& metadata : metadatas) {
                    total_bytes += metadata.data_size;
                }
                ssd_metric_->ssd_write_ops.inc(keys.size());
                ssd_metric_->ssd_write_bytes.inc(total_bytes);
                ssd_metric_->ssd_write_latency_us.observe(elapsed_us);
                ssd_metric_->ssd_write_latency_summary.observe(elapsed_us);
                ssd_metric_->ssd_total_ops.inc(keys.size());
                ssd_metric_->ssd_total_bytes.inc(total_bytes);
                ssd_metric_->ssd_total_latency_us.observe(elapsed_us);
                ssd_metric_->ssd_total_latency_summary.observe(elapsed_us);
            }
            return res;
        };
        auto offload_res = storage_backend_->BatchOffload(
            host_batch_object, bucket_complete_handler,
            [this](const std::vector<std::string>& evicted_keys) {
                return NotifyEvictedDiskReplicas(evicted_keys);
            });

        // Release staging buffers back to pool.
        for (auto& buf : staging_bufs) {
            pinned_buffer_pool_->Release(std::move(buf));
        }
        if (!offload_res) {
            LOG(ERROR) << "Failed to store objects with error: "
                       << offload_res.error();
            // This bucket did not persist, so report its keys back to the
            // master as failed regardless of whether we continue or abort.
            // Doing it here (rather than only on the soft path) keeps their
            // offloading tasks and source-replica refcounts from leaking until
            // the put_start_release_timeout_sec_ TTL reaper fires.
            for (const auto& [key, _] : host_batch_object) {
                failed_tasks.push_back(task_by_storage_key.at(key));
            }
            if (offload_res.error() == ErrorCode::KEYS_ULTRA_LIMIT) {
                // Disk is over the key-count limit: stop offloading entirely.
                MutexLocker locker(&offloading_mutex_);
                enable_offloading_ = false;
            }
            if (!IsPerBucketSoftOffloadError(offload_res.error())) {
                // Whole-cycle error (KEYS_ULTRA_LIMIT or any hard failure):
                // stop processing further buckets, but fall through to the NACK
                // flush below so every drained key is released. Unvisited
                // buckets are not yet in all_bucket_keys, so the sweep NACKs
                // them too; this bucket's keys were just pushed above.
                abort_error = offload_res.error();
                break;
            }
            // Soft per-bucket error: keep processing the remaining buckets.
        }
    }

    // Keys rejected by GroupOffloadingKeysByBucket don't appear in any bucket,
    // so they never reach BatchOffload or complete_handler. An undersized tail
    // is deliberately deferred and must remain in flight at the master.
    for (const auto& [storage_key, task] : task_by_storage_key) {
        if (all_bucket_keys.find(storage_key) == all_bucket_keys.end() &&
            deferred_storage_keys.find(storage_key) ==
                deferred_storage_keys.end()) {
            failed_tasks.push_back(task);
        }
    }

    if (!failed_tasks.empty()) {
        std::vector<StorageObjectMetadata> failed_metadatas;
        failed_metadatas.reserve(failed_tasks.size());
        for (size_t i = 0; i < failed_tasks.size(); ++i) {
            failed_metadatas.push_back(StorageObjectMetadata{-1, 0, 0, -1, ""});
        }
        auto result =
            client_->NotifyOffloadSuccess(failed_tasks, failed_metadatas);
        if (!result) {
            LOG(WARNING) << "[OFFLOAD] NotifyOffloadSuccess for failed tasks "
                            "returned error: "
                         << result.error() << " count: " << failed_tasks.size();
        }
    }

    if (abort_error) {
        return tl::make_unexpected(*abort_error);
    }
    return {};
}

tl::expected<void, ErrorCode> FileStorage::NotifyEvictedDiskReplicas(
    const std::vector<std::string>& evicted_keys) {
    if (evicted_keys.empty()) return {};

    std::optional<ErrorCode> first_error;
    std::unordered_map<TenantId, std::vector<std::string>, TenantIdHash>
        keys_by_tenant;
    for (const auto& storage_key : evicted_keys) {
        auto [tenant_id, key] = TenantId::ParseScopedKey(storage_key);
        keys_by_tenant[tenant_id].push_back(key);
    }

    for (const auto& [tenant_id, keys] : keys_by_tenant) {
        auto results = client_->BatchEvictDiskReplica(keys, tenant_id.value(),
                                                      ReplicaType::LOCAL_DISK);
        if (results.size() != keys.size()) {
            LOG(ERROR) << "BatchEvictDiskReplica returned " << results.size()
                       << " result(s) for " << keys.size()
                       << " key(s), tenant_id=" << tenant_id;
            if (!first_error.has_value()) {
                first_error = ErrorCode::INTERNAL_ERROR;
            }
            continue;
        }

        // One line per request, not per key (up to about 500 K).
        size_t failures = 0;
        std::optional<size_t> first_failure;
        for (size_t i = 0; i < results.size(); ++i) {
            if (!results[i]) {
                if (results[i].error() == ErrorCode::OBJECT_NOT_FOUND) {
                    VLOG(1)
                        << "Master no longer tracks evicted local disk key: "
                        << keys[i] << ", tenant_id=" << tenant_id;
                    continue;
                }
                ++failures;
                if (!first_failure.has_value()) {
                    first_failure = i;
                }
            }
        }
        if (first_failure.has_value()) {
            if (!first_error.has_value()) {
                first_error = results[*first_failure].error();
            }
            LOG(WARNING) << "Failed to notify master about " << failures
                         << " of " << keys.size()
                         << " evicted local disk key(s), tenant_id="
                         << tenant_id << ", first: " << keys[*first_failure]
                         << ", error: " << results[*first_failure].error();
        }
    }
    if (first_error.has_value()) {
        return tl::make_unexpected(first_error.value());
    }
    return {};
}

tl::expected<void, ErrorCode> FileStorage::RunDiskWatermarkEviction() {
    if (!config_.enable_disk_watermark_eviction) {
        return {};
    }

    auto eviction_result = storage_backend_->EvictAboveDiskWatermark(
        config_.disk_eviction_high_watermark_ratio,
        config_.disk_eviction_low_watermark_ratio,
        [this](const std::vector<std::string>& evicted_keys) {
            return NotifyEvictedDiskReplicas(evicted_keys);
        });
    if (!eviction_result) {
        return tl::make_unexpected(eviction_result.error());
    }
    if (!eviction_result.value().empty()) {
        LOG(INFO) << "Disk watermark eviction removed "
                  << eviction_result.value().size() << " LOCAL_DISK key(s)";
    }
    return {};
}

tl::expected<bool, ErrorCode> FileStorage::IsEnableOffloading() {
    auto is_enable_offloading_result = storage_backend_->IsEnableOffloading();
    if (!is_enable_offloading_result) {
        LOG(ERROR) << "Failed to get enabling offload: "
                   << is_enable_offloading_result.error();
        return tl::make_unexpected(is_enable_offloading_result.error());
    }

    auto enable_offloading = is_enable_offloading_result.value();

    return enable_offloading;
}

tl::expected<void, ErrorCode> FileStorage::Heartbeat() {
    if (client_ == nullptr) {
        LOG(ERROR) << "client is nullptr";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    // A drain deregistered the disk tier on purpose. Skipping the whole tick
    // matters for the SEGMENT_NOT_FOUND branch below, which would re-mount the
    // segment and re-register every object; there is also no point taking new
    // offload work for a store that is leaving. The client TTL is renewed by
    // Ping on the storage heartbeat thread, not here, so the client stays
    // alive for its memory segments.
    if (draining_.load()) {
        return {};
    }

    // Join previous rescan if completed
    if (rescan_future_.valid() && rescan_future_.wait_for(std::chrono::seconds(
                                      0)) == std::future_status::ready) {
        rescan_future_ = std::future<void>();
    }

    // Run a resync still pending: one whose rescan failed, or one requested
    // while an earlier rescan was in flight. Failed rescans back off.
    if (MetadataResyncPending() && !rescan_future_.valid() &&
        SteadyNowMs() >= rescan_retry_not_before_ms_.load()) {
        StartMetadataRescan("pending resync");
    }

    std::vector<OffloadTaskItem>
        offloading_objects;  // Objects selected for offloading

    // === STEP 1: Send heartbeat and get offloading decisions ===
    {
        MutexLocker locker(&offloading_mutex_);
        // Re-checked under the lock: the entry check above is only a fast
        // path. A drain (which latches and deregisters under this same
        // mutex) may have completed while this tick was parked on it; going
        // on would hit SEGMENT_NOT_FOUND below and re-mount the segment the
        // drain just deregistered.
        if (draining_.load()) {
            return {};
        }
        auto fetch_offload_tasks = [&]() -> tl::expected<void, ErrorCode> {
            return client_->OffloadObjectHeartbeat(enable_offloading_,
                                                   offloading_objects);
        };
        auto heartbeat_result = fetch_offload_tasks();
        if (!heartbeat_result) {
            ErrorCode err = heartbeat_result.error();
            if (err == ErrorCode::SEGMENT_NOT_FOUND) {
                // Master lost our LOCAL_DISK segment (likely restarted).
                // Re-register the segment, retry the heartbeat, and
                // trigger async ScanMeta to re-register object metadata.
                LOG(WARNING) << "OffloadObjectHeartbeat returned "
                             << "SEGMENT_NOT_FOUND, attempting to "
                             << "re-register local disk segment and "
                             << "re-register object metadata";
                // Recorded before the mount: the registration it creates is
                // empty until the rescan below has run.
                MarkRegistrationIncomplete();
                auto remount_result =
                    client_->MountLocalDiskSegment(enable_offloading_);
                if (remount_result) {
                    // The master that lost the segment lost the object
                    // metadata with it. Record the resync right away, before
                    // anything below can return early, so it is not lost
                    // even if a rescan is already in flight.
                    RequestMetadataResync();
                    // Report configured SSD capacity so the Master can
                    // restore file_total_capacity_ (the denominator in
                    // "SSD Storage: X / Y").  This was lost on restart;
                    // re-reporting it here avoids the 0 B display.
                    if (config_.total_size_limit > 0) {
                        auto cap_result = client_->ReportSsdCapacity(
                            config_.total_size_limit);
                        if (!cap_result) {
                            LOG(WARNING)
                                << "ReportSsdCapacity failed during "
                                << "heartbeat recovery: " << cap_result.error();
                        }
                    }
                    heartbeat_result = fetch_offload_tasks();
                    if (!heartbeat_result) {
                        LOG(ERROR) << "Heartbeat failed after re-registration: "
                                   << heartbeat_result.error();
                        return heartbeat_result;
                    }
                    // Start the rescan now if none is running; one in
                    // flight leaves the new request pending, and the next
                    // heartbeat runs it after that rescan ends.
                    if (!rescan_future_.valid()) {
                        StartMetadataRescan(
                            "LOCAL_DISK segment re-registration");
                    }
                } else {
                    LOG(ERROR) << "Failed to re-register local disk segment: "
                               << remount_result.error();
                    return tl::make_unexpected(remount_result.error());
                }
            } else {
                LOG(ERROR) << "Failed to send heartbeat with error: " << err;
                return heartbeat_result;
            }
        }
    }

    {
        // RemoveAll and offload-time eviction delete objects from disk and
        // withdraw their master replicas; see disk_mutation_mutex_.
        MutexLocker disk_locker(&disk_mutation_mutex_);

        // === STEP 2: Poll whether master requested a full SSD clear ===
        auto remove_all_result = client_->PollRemoveAll();
        if (remove_all_result && remove_all_result.value()) {
            RemoveAllLocked();
        }

        // === STEP 3: Persist offloaded objects (trigger actual data
        // migration) ===
        bool flush_deferred = false;
        if (offloading_objects.empty() && deferred_offloading_since_) {
            flush_deferred = std::chrono::steady_clock::now() -
                                 *deferred_offloading_since_ >=
                             std::chrono::seconds(
                                 config_.heartbeat_interval_seconds);
        }
        if (!offloading_objects.empty() || flush_deferred) {
            auto offload_result =
                OffloadObjects(offloading_objects, flush_deferred);
            if (!offload_result) {
                LOG(ERROR) << "Failed to persist objects with error: "
                           << offload_result.error();
                return offload_result;
            }
        }
    }

    VLOG(1) << "Completed heartbeat with offloaded objects count: "
            << offloading_objects.size();

    // Drive any pending L2->L1 promotion work for this client. Failures
    // inside ProcessPromotionTasks are logged per-key and do not propagate;
    // promotion is best-effort and must never break offload.
    (void)ProcessPromotionTasks();

    // Proactive disk watermarks keep LOCAL_DISK usage below the configured
    // low watermark even when no new write arrives to trigger reactive
    // eviction.
    tl::expected<void, ErrorCode> disk_eviction_result;
    {
        MutexLocker disk_locker(&disk_mutation_mutex_);
        disk_eviction_result = RunDiskWatermarkEviction();
    }
    if (!disk_eviction_result) {
        LOG(WARNING) << "Disk watermark eviction failed: "
                     << disk_eviction_result.error();
    }
    return {};
}

void FileStorage::RemoveAll() {
    MutexLocker disk_locker(&disk_mutation_mutex_);
    RemoveAllLocked();
}

void FileStorage::RemoveAllLocked() {
    // TODO(tenant-isolation): This performs a tenant-UNAWARE global wipe of the
    // storage directory. Storage backends store physical files without a
    // tenant dimension, so a tenant-scoped master RemoveAll("tenant_A") that
    // signals this client will also delete tenant_B's SSD files here, while
    // master still holds valid metadata for tenant_B (subsequent reads get
    // OBJECT_NOT_FOUND on this node). Safe for the global RemoveAll(force) and
    // for single-tenant / shared-nothing deployments. Proper per-tenant
    // physical isolation needs backend-level tenant-scoped layout (follow-up).
    if (storage_backend_) {
        storage_backend_->RemoveAll();
        if (auto bucket_backend =
                std::dynamic_pointer_cast<BucketStorageBackend>(
                    storage_backend_)) {
            bucket_backend->ClearUngroupedOffloadingObjects();
        }
    }
    deferred_offloading_tasks_.clear();
    deferred_offloading_since_.reset();
    LOG(INFO) << "FileStorage::RemoveAll: cleared storage backend";
}

tl::expected<void, ErrorCode> FileStorage::DrainLocalDiskSegment(
    uint64_t grace_period_ms) {
    if (client_ == nullptr) {
        LOG(ERROR) << "client is nullptr";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Latch and deregister under offloading_mutex_, the lock Heartbeat holds
    // across its master RPCs and the SEGMENT_NOT_FOUND re-mount. The latch
    // alone is not enough: a heartbeat that read draining_ == false before
    // this store() and was then scheduled out would, on resume, see
    // SEGMENT_NOT_FOUND from the deregistration below and re-mount the
    // segment. Under the mutex, such a tick is either still parked on the
    // lock (it re-checks draining_ once it gets it and skips) or it already
    // finished its RPCs before we latched (anything it mounted or registered
    // is deregistered again right here, and the master refuses registrations
    // that arrive after this call returns -- see
    // MasterService::NotifyOffloadSuccess).
    {
        MutexLocker locker(&offloading_mutex_);
        draining_.store(true);

        auto result = client_->UnmountLocalDiskSegment();
        if (!result) {
            LOG(ERROR) << "action=drain_local_disk_segment, error="
                       << result.error();
            draining_.store(false);
            return result;
        }
    }

    LOG(INFO) << "action=drain_local_disk_segment, grace_period_ms="
              << grace_period_ms;
    if (grace_period_ms > 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(grace_period_ms));
    }
    return {};
}

tl::expected<void, ErrorCode> FileStorage::ProcessPromotionTasks() {
    if (client_ == nullptr) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::vector<PromotionTaskItem> promotion_objects;
    auto heartbeat_result =
        client_->PromotionObjectHeartbeat(promotion_objects);
    if (!heartbeat_result) {
        // SEGMENT_NOT_FOUND happens between MountLocalDiskSegment and the
        // first heartbeat tick if the master forgets us (e.g. across a master
        // restart): benign no-op until next ReMount.
        if (heartbeat_result.error() == ErrorCode::SEGMENT_NOT_FOUND) {
            return {};
        }
        LOG(WARNING) << "PromotionObjectHeartbeat failed: "
                     << heartbeat_result.error();
        return tl::make_unexpected(heartbeat_result.error());
    }
    if (promotion_objects.empty()) {
        return {};
    }

    VLOG(1) << "ProcessPromotionTasks pulled " << promotion_objects.size()
            << " promotion candidate(s) from master";

    // No segment preference from the client: let master pick from any
    // DRAM segment.
    const std::vector<std::string> preferred_segments;

    // The master caps per-heartbeat work via PromotionObjectHeartbeat,
    // returning at most one task per call so the heartbeat thread stays
    // within the client-liveness window even for large objects. Leftover
    // work stays queued in the master's promotion_objects map and is
    // returned on subsequent heartbeats; we process whatever we received
    // here without a second client-side cap.
    for (const auto& task : promotion_objects) {
        const auto& key = task.key;
        const auto& tenant_id = task.tenant_id;
        const int64_t size = task.size;
        const auto storage_key = TenantId(tenant_id).MakeScopedKey(key);
        if (size <= 0) {
            LOG(WARNING) << "Skipping promotion for key=" << key
                         << " with non-positive size=" << size;
            continue;
        }

        auto alloc_result = client_->PromotionAllocStart(
            key, tenant_id, static_cast<uint64_t>(size), preferred_segments);
        if (!alloc_result) {
            // AllocStart failed (typically NO_AVAILABLE_HANDLE under
            // DRAM pressure). No staged buffer to release, but the
            // task entry already claimed a promotion_in_flight_ slot
            // at admission. Notify the master to release it
            // immediately; otherwise the slot stays pinned for the
            // reaper TTL (~10 min default), turning transient DRAM
            // pressure into a sustained outage of promotion_queue_limit_.
            // Notify is idempotent and handles alloc_id == 0 correctly.
            VLOG(1) << "PromotionAllocStart failed for key=" << key
                    << ", error=" << alloc_result.error()
                    << " (likely no free DRAM); releasing master slot";
            auto release = client_->NotifyPromotionFailure(key, tenant_id);
            if (!release) {
                VLOG(1) << "Promotion: NotifyPromotionFailure failed for key="
                        << key << ", error=" << release.error()
                        << "; master reaper will reclaim on TTL expiry";
            }
            continue;
        }

        // Every failure path past this point has a master-side staged
        // PROCESSING MEMORY buffer and an incremented in-flight slot.
        // Eagerly notify the master on failure so the buffer is
        // reclaimed and the slot is freed; otherwise transient SSD
        // throttling or RDMA flakes saturate promotion_queue_limit_
        // for the full reaper TTL. NotifyPromotionFailure is
        // idempotent and best-effort — the reaper is the long-stop.
        auto release_master_state = [this, &key, &tenant_id]() {
            auto release = client_->NotifyPromotionFailure(key, tenant_id);
            if (!release) {
                VLOG(1) << "Promotion: NotifyPromotionFailure failed for key="
                        << key << ", error=" << release.error()
                        << "; master reaper will reclaim on TTL expiry";
            }
        };

        // (a) Allocate an O_DIRECT-aligned staging buffer and read the bytes
        // from the local SSD backend into it. AllocateBatch returns a
        // shared_ptr<AllocatedBatch> whose BufferHandles RAII-release the
        // staging space when the local goes out of scope.
        std::vector<std::string> single_key{storage_key};
        std::vector<int64_t> single_size{size};
        auto allocate_res =
            AllocateBatch(single_key, single_size, *client_buffer_allocator_);
        if (!allocate_res) {
            LOG(WARNING) << "Promotion: AllocateBatch failed for key=" << key
                         << ", error=" << allocate_res.error();
            release_master_state();
            continue;
        }
        auto staging = allocate_res.value();
        auto load_res = BatchLoad(staging->slices);
        if (!load_res) {
            LOG(WARNING) << "Promotion: BatchLoad failed for key=" << key
                         << ", error=" << load_res.error();
            release_master_state();
            continue;
        }

        // (b) TE-write from the staging slice into the freshly-allocated
        // MEMORY replica. Slice ptr may have been bumped by O_DIRECT offset
        // correction in BatchLoad, so re-read it from the slice map.
        auto slice_it = staging->slices.find(storage_key);
        if (slice_it == staging->slices.end()) {
            LOG(WARNING) << "Promotion: staging slice missing for key=" << key;
            release_master_state();
            continue;
        }
        std::vector<Slice> tx_slices{slice_it->second};
        ErrorCode write_err = client_->PromotionWrite(
            alloc_result.value().memory_descriptor, tx_slices);
        if (write_err != ErrorCode::OK) {
            LOG(WARNING) << "Promotion: TransferWrite failed for key=" << key
                         << ", error=" << write_err;
            release_master_state();
            continue;
        }

        // (c) Commit. Master flips the PROCESSING replica to COMPLETE and it
        // becomes visible to readers.
        auto notify_res = client_->NotifyPromotionSuccess(key, tenant_id);
        if (!notify_res) {
            // The write landed but the commit failed. We can't retry the
            // commit (the success path is one-shot via alloc_id), and we
            // don't know whether the failure was transient or structural.
            // Release the master-side state so the slot is reusable; the
            // bytes we wrote become stranded under a soon-to-be-erased
            // PROCESSING replica, which is harmless.
            LOG(WARNING) << "Promotion: NotifyPromotionSuccess failed for key="
                         << key << ", error=" << notify_res.error();
            release_master_state();
            continue;
        }

        VLOG(1) << "Promotion completed for key=" << key << ", size=" << size;
    }

    return {};
}

tl::expected<void, ErrorCode> FileStorage::BatchLoad(
    std::unordered_map<std::string, Slice>& batch_object) {
    return BatchLoadWithCallback(batch_object, nullptr);
}

tl::expected<void, ErrorCode> FileStorage::BatchLoadWithCallback(
    std::unordered_map<std::string, Slice>& batch_object,
    const StorageBackendInterface::LoadCompletionHandler& completion_handler) {
    auto start_time = std::chrono::steady_clock::now();
    auto result = storage_backend_->BatchLoadWithCallback(batch_object,
                                                          completion_handler);
    auto end_time = std::chrono::steady_clock::now();
    auto elapsed_time = std::chrono::duration_cast<std::chrono::microseconds>(
                            end_time - start_time)
                            .count();
    VLOG(1) << "Time taken for BatchStore: " << elapsed_time
            << "us,with keys count: " << batch_object.size();
    if (!result) {
        LOG(ERROR) << "Batch load object failed,err_code = " << result.error();
    } else if (ssd_metric_) {
        int64_t total_bytes = 0;
        for (const auto& [key, slice] : batch_object) {
            total_bytes += slice.size;
        }
        ssd_metric_->ssd_read_ops.inc(batch_object.size());
        ssd_metric_->ssd_read_bytes.inc(total_bytes);
        ssd_metric_->ssd_read_latency_us.observe(elapsed_time);
        ssd_metric_->ssd_read_latency_summary.observe(elapsed_time);
        ssd_metric_->ssd_total_ops.inc(batch_object.size());
        ssd_metric_->ssd_total_bytes.inc(total_bytes);
        ssd_metric_->ssd_total_latency_us.observe(elapsed_time);
        ssd_metric_->ssd_total_latency_summary.observe(elapsed_time);
    }
    return result;
}

tl::expected<void, ErrorCode> FileStorage::BatchQuerySegmentSlices(
    const std::vector<std::string>& keys, const std::string& tenant_id,
    std::unordered_map<std::string, std::vector<Slice>>& batched_slices) {
    auto batched_query_results = client_->BatchQuery(keys, tenant_id);
    if (batched_query_results.empty()) {
        return {};
    }
    for (size_t i = 0; i < batched_query_results.size(); ++i) {
        if (batched_query_results[i]) {
            for (const auto& descriptor :
                 batched_query_results[i].value().replicas) {
                if (client_->IsReplicaOnLocalMemory(descriptor)) {
                    const auto& memory_descriptor =
                        descriptor.get_memory_descriptor();
                    std::vector<Slice> slices;
                    void* slice_ptr = reinterpret_cast<void*>(
                        memory_descriptor.buffer_descriptor.buffer_address_);
                    slices.emplace_back(Slice{
                        slice_ptr, memory_descriptor.buffer_descriptor.size_});
                    batched_slices.insert({keys[i], std::move(slices)});
                    break;
                }
            }
        }
    }
    return {};
}

tl::expected<void, ErrorCode> FileStorage::RegisterLocalMemory() {
    // The buffer pool backs SSD-offload read results that are fetched by
    // remote peers via RDMA READ.  It must therefore be registered with
    // remote_accessible=true so its BufferDesc publishes an rkey; otherwise
    // every remote read of an offloaded object fails with "No rkey for MR
    // access" (the pool is only reachable through the address-range lookup,
    // and with remote_accessible=false the rkey array is left empty).
    auto error_code = client_->RegisterLocalMemory(
        client_buffer_allocator_->getBase(), config_.local_buffer_size,
        kWildcardLocation, true, true);
    if (!error_code) {
        LOG(ERROR) << "Failed to register local memory: " << error_code.error();
        return error_code;
    }
    return {};
}

tl::expected<std::shared_ptr<FileStorage::AllocatedBatch>, ErrorCode>
FileStorage::AllocateBatch(const std::vector<std::string>& keys,
                           const std::vector<int64_t>& sizes,
                           ClientBufferAllocator& allocator) {
    if (keys.size() != sizes.size()) {
        LOG(ERROR) << "Mismatched keys and sizes count: keys=" << keys.size()
                   << ", sizes=" << sizes.size();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto result = std::make_shared<AllocatedBatch>();
    result->batch_id = next_batch_id_.fetch_add(1, std::memory_order_relaxed);
    std::chrono::steady_clock::time_point now =
        std::chrono::steady_clock::now();
    auto lease_timeout =
        now + std::chrono::milliseconds(config_.client_buffer_gc_ttl_ms);
    static constexpr size_t kDirectIOAlignment = 4096;

    u_int64_t total_size = 0;
    bool gc_triggered = false;
    for (size_t i = 0; i < keys.size(); ++i) {
        if (sizes[i] < 0 || sizes[i] > config_.local_buffer_size) {
            LOG(ERROR) << "Invalid size for key " << keys[i] << ": " << sizes[i]
                       << " (limit: " << config_.local_buffer_size << ")";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }

        size_t data_size = static_cast<size_t>(sizes[i]);
        size_t alloc_size = std::max<size_t>(data_size, 1);
        if (config_.use_uring) {
            // O_DIRECT reads need room to align the pointer and to round an
            // unaligned file range out to full pages.
            alloc_size = align_up(data_size, kDirectIOAlignment) +
                         2 * kDirectIOAlignment;
        }

        auto alloc_result = allocator.allocate(alloc_size);
        if (!alloc_result && !gc_triggered &&
            &allocator == client_buffer_allocator_.get()) {
            gc_triggered = true;
            {
                MutexLocker locker(&client_buffer_mutex_);
                auto gc_now = std::chrono::steady_clock::now();
                for (auto it = client_buffer_allocated_batches_.begin();
                     it != client_buffer_allocated_batches_.end();) {
                    if (gc_now >= it->second->lease_timeout) {
                        it = client_buffer_allocated_batches_.erase(it);
                    } else {
                        ++it;
                    }
                }
            }
            alloc_result = allocator.allocate(alloc_size);
        }
        if (!alloc_result) {
            return tl::make_unexpected(ErrorCode::BUFFER_OVERFLOW);
        }

        void* data_ptr = alloc_result->ptr();
        if (config_.use_uring) {
            data_ptr =
                reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(data_ptr) +
                                         kDirectIOAlignment - 1) &
                                        ~(kDirectIOAlignment - 1));
        }

        total_size += data_size;
        result->slices.emplace(keys[i], Slice{data_ptr, data_size});
        // pointers will be adjusted after BatchLoad (offset_in_buffer
        // correction)
        result->pointers.emplace_back(reinterpret_cast<uintptr_t>(data_ptr));
        result->handles.emplace_back(std::move(alloc_result.value()));
        result->lease_timeout = lease_timeout;
    }
    result->total_size = total_size;
    return result;
}

void FileStorage::ClientBufferGCThreadFunc() {
    LOG(INFO) << "action=client_buffer_gc_thread_started";
    while (client_buffer_gc_running_) {
        {
            MutexLocker locker(&client_buffer_mutex_);
            if (!client_buffer_allocated_batches_.empty()) {
                auto now = std::chrono::steady_clock::now();
                for (auto it = client_buffer_allocated_batches_.begin();
                     it != client_buffer_allocated_batches_.end();) {
                    if (now >= it->second->lease_timeout) {
                        VLOG(1) << "GC releasing batch_id: " << it->first
                                << " (lease expired)";
                        it = client_buffer_allocated_batches_.erase(it);
                    } else {
                        ++it;
                    }
                }
            }
        }
        std::this_thread::sleep_for(
            std::chrono::seconds(config_.client_buffer_gc_interval_seconds));
    }
    LOG(INFO) << "action=client_buffer_gc_thread_stopped";
}

bool FileStorage::ReleaseBuffer(uint64_t batch_id) {
    MutexLocker locker(&client_buffer_mutex_);
    auto it = client_buffer_allocated_batches_.find(batch_id);
    if (it != client_buffer_allocated_batches_.end()) {
        VLOG(1) << "Releasing buffer for batch_id: " << batch_id
                << " (transfer completed)";
        client_buffer_allocated_batches_.erase(it);
        return true;
    }
    VLOG(1) << "batch_id " << batch_id
            << " not found (may have been GC'd already)";
    return false;
}

tl::expected<void, ErrorCode> FileStorage::ReRegisterOffloadedObjects() {
    LOG(INFO) << "ReRegisterOffloadedObjects: starting ScanMeta to re-register "
              << "offloaded objects with master";
    int total_keys = 0;
    int total_batches = 0;
    int total_failures = 0;
    // Reset the scan iterator so ScanMeta starts from the beginning.
    // BucketStorageBackend uses cursor-based iteration (next_bucket_);
    // after Init() completes the cursor is 0 and HasNext() returns false,
    // which would make ScanMeta skip all buckets.
    storage_backend_->ResetScanIterator();
    // The bucket backend calls the handler holding only its scan cursor
    // (iterator_mutex_), so the handler may take disk_mutation_mutex_, retry
    // and pause. Other backends call it with their data locks held: taking
    // disk_mutation_mutex_ there would invert the eviction lock order, and
    // retrying or pausing would stall writers, so they keep a single attempt
    // with no pause and no serialization against eviction.
    const bool bucket_backend =
        config_.storage_backend_type == StorageBackendType::kBucket;
    const auto batch_interval = bucket_backend ? GetRescanBatchInterval()
                                               : std::chrono::milliseconds(0);
    const int batch_attempts = bucket_backend ? kRescanBatchAttempts : 1;
    LOG(INFO) << "ReRegisterOffloadedObjects: about to call "
                 "storage_backend_->ScanMeta(), batch_interval_ms="
              << batch_interval.count()
              << ", batch_attempts=" << batch_attempts;

    // One registration attempt for a scanned batch. On the bucket backend
    // the objects are re-checked against the disk under disk_mutation_mutex_
    // and registered before the lock is released, so an object the heartbeat
    // evicts is either evicted after its registration (and its replica
    // withdrawn) or skipped here.
    const auto bucket_backend_ptr =
        bucket_backend
            ? std::dynamic_pointer_cast<BucketStorageBackend>(storage_backend_)
            : nullptr;
    if (bucket_backend && bucket_backend_ptr == nullptr) {
        LOG(ERROR) << "ReRegisterOffloadedObjects: bucket backend type "
                   << "configured but backend is not a BucketStorageBackend";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    auto register_batch = [this, bucket_backend, &bucket_backend_ptr](
                              const std::vector<std::string>& keys,
                              const std::vector<StorageObjectMetadata>&
                                  metadatas) -> tl::expected<void, ErrorCode> {
        if (!bucket_backend) {
            auto tasks = BuildOffloadTasksFromStorageKeys(keys, metadatas);
            return client_->NotifyOffloadSuccess(tasks, metadatas);
        }
        MutexLocker disk_locker(&disk_mutation_mutex_);
        // Everything that adds or removes on-disk objects runs under
        // disk_mutation_mutex_, so what is read here stays current until the
        // registration below returns. The scanned metadata is only a
        // snapshot: the key may since have been evicted, or evicted and
        // written again into another bucket with another size, so register
        // what the backend holds now.
        std::vector<std::string> present_keys;
        present_keys.reserve(keys.size());
        for (const auto& key : keys) {
            auto exists = storage_backend_->IsExist(key);
            if (exists && exists.value()) {
                present_keys.push_back(key);
            }
        }
        if (present_keys.empty()) {
            return {};
        }
        std::unordered_map<std::string, StorageObjectMetadata> current;
        auto query = bucket_backend_ptr->BatchQuery(present_keys, current);
        if (!query) {
            return tl::make_unexpected(query.error());
        }
        std::vector<StorageObjectMetadata> present_metadatas;
        present_metadatas.reserve(present_keys.size());
        for (const auto& key : present_keys) {
            StorageObjectMetadata metadata = current.at(key);
            metadata.transport_endpoint = local_rpc_addr_;
            present_metadatas.push_back(std::move(metadata));
        }
        auto tasks =
            BuildOffloadTasksFromStorageKeys(present_keys, present_metadatas);
        return client_->NotifyOffloadSuccess(tasks, present_metadatas);
    };

    auto scan_meta_result = storage_backend_->ScanMeta(
        [this, &total_keys, &total_batches, &total_failures, &register_batch,
         bucket_backend, batch_interval,
         batch_attempts](const std::vector<std::string>& keys,
                         std::vector<StorageObjectMetadata>& metadatas) {
            // A rescan can be mid-flight when a drain deregisters the
            // disk tier; every batch it would register from here on
            // re-advertises the departing store. The master refuses such
            // registrations anyway (the segment entry is gone), so this
            // stops the scan on the first batch instead of on a refused
            // RPC.
            if (draining_.load()) {
                LOG(INFO) << "ReRegisterOffloadedObjects: aborting scan, "
                          << "the disk tier is draining";
                return ErrorCode::SEGMENT_NOT_FOUND;
            }
            // FileStorage is shutting down; the rest of the scan is moot.
            if (stopping_.load()) {
                LOG(INFO) << "ReRegisterOffloadedObjects: aborting scan, "
                          << "file storage is stopping";
                return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
            }
            total_batches++;
            total_keys += keys.size();
            for (auto& metadata : metadatas) {
                metadata.transport_endpoint = local_rpc_addr_;
            }
            auto add_object_result = register_batch(keys, metadatas);
            auto backoff = kMasterRetryInitialBackoff;
            for (int attempt = 1;
                 !add_object_result && attempt < batch_attempts &&
                 IsTransientMasterError(add_object_result.error());
                 ++attempt) {
                LOG(WARNING)
                    << "ReRegisterOffloadedObjects: NotifyOffloadSuccess "
                    << "failed for batch " << total_batches << " (attempt "
                    << attempt << "/" << batch_attempts
                    << "): " << add_object_result.error() << "; retrying in "
                    << backoff.count() << "ms";
                if (!SleepUnlessStopping(backoff)) {
                    return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
                }
                backoff = NextMasterRetryBackoff(backoff);
                add_object_result = register_batch(keys, metadatas);
            }
            if (!add_object_result) {
                const ErrorCode err = add_object_result.error();
                total_failures++;
                LOG(ERROR) << "ReRegisterOffloadedObjects: NotifyOffloadSuccess "
                           << "failed for batch " << total_batches << " with "
                           << keys.size() << " keys, error: " << err;
                // On the bucket backend a batch the master rejects for its
                // own objects is skipped rather than restarting the whole
                // disk over a batch that fails the same way every time.
                // Anything else stops the scan: an unreachable master or a
                // lost LOCAL_DISK segment gets the rescan retried. Other
                // backends scan inline in Init and keep failing it.
                if (!bucket_backend || !IsPermanentRegistrationError(err)) {
                    return err;
                }
                LOG(ERROR) << "ReRegisterOffloadedObjects: skipping batch "
                           << total_batches << "; its objects stay "
                           << "unregistered with the master";
            }
            VLOG(1) << "ReRegisterOffloadedObjects: batch " << total_batches
                    << " with " << keys.size() << " keys done";
            if (total_batches % 100 == 0) {
                LOG(INFO) << "ReRegisterOffloadedObjects: progress, batches="
                          << total_batches << " keys=" << total_keys
                          << " failed_batches=" << total_failures;
            }
            if (batch_interval.count() > 0 &&
                !SleepUnlessStopping(batch_interval)) {
                return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
            }
            return ErrorCode::OK;
        });

    LOG(INFO) << "ReRegisterOffloadedObjects: ScanMeta returned. success="
              << scan_meta_result.has_value();
    if (!scan_meta_result) {
        if (config_.enable_dfs &&
            scan_meta_result.error() == ErrorCode::NOT_SUPPORTED) {
            LOG(INFO) << "ReRegisterOffloadedObjects: Currently, DFS ScanMeta "
                         "is not supported; skip";
            return {};
        }
        LOG(ERROR) << "ReRegisterOffloadedObjects: ScanMeta failed: "
                   << scan_meta_result.error();
        return scan_meta_result;
    }
    LOG(INFO) << "ReRegisterOffloadedObjects: completed. "
              << "total_keys=" << total_keys
              << " total_batches=" << total_batches
              << " total_failures=" << total_failures;
    return {};
}

void FileStorage::RequestMetadataResync() {
    resync_requested_gen_.fetch_add(1);
}

void FileStorage::SetRegistrationStateListener(
    std::function<void(bool complete)> listener) {
    MutexLocker lock(&registration_state_mutex_);
    registration_state_listener_ = std::move(listener);
}

void FileStorage::MarkRegistrationIncomplete() {
    MutexLocker lock(&registration_state_mutex_);
    // The mount or rescan that follows is requested after this: only a
    // rescan of a later generation registers the disk again.
    registration_needs_gen_ = resync_requested_gen_.load() + 1;
    // Reported even when already false: the listener may still hold the
    // state of a previous process.
    SetRegistrationCompleteLocked(false);
}

void FileStorage::MaybeMarkRegistrationComplete() {
    MutexLocker lock(&registration_state_mutex_);
    if (registration_complete_ || MetadataResyncPending() ||
        resync_completed_gen_.load() < registration_needs_gen_) {
        return;
    }
    SetRegistrationCompleteLocked(true);
}

void FileStorage::SetRegistrationCompleteLocked(bool complete) {
    if (complete != registration_complete_) {
        LOG(INFO) << "LOCAL_DISK registration on the master "
                  << (complete ? "covers the whole disk"
                               : "may not cover the whole disk until a "
                                 "rescan finishes");
    }
    registration_complete_ = complete;
    if (registration_state_listener_) {
        registration_state_listener_(complete);
    }
}

bool FileStorage::MetadataResyncPending() const {
    return resync_requested_gen_.load() > resync_completed_gen_.load();
}

void FileStorage::StartMetadataRescan(const char* reason) {
    const uint64_t generation = resync_requested_gen_.load();
    LOG(INFO) << "Starting background metadata rescan, reason=" << reason
              << ", resync_generation=" << generation;
    rescan_future_ = std::async(std::launch::async, [this, reason,
                                                     generation]() {
        auto result = ReRegisterOffloadedObjects();
        // A backend that cannot scan will not learn to on a retry.
        if (!result && result.error() == ErrorCode::NOT_SUPPORTED) {
            LOG(ERROR) << "Background metadata rescan (" << reason
                       << ") is not supported by the storage backend; "
                       << "objects already on disk stay unregistered";
        }
        if (result || result.error() == ErrorCode::NOT_SUPPORTED) {
            // Only the requests seen when this rescan started are served;
            // later ones keep the resync pending.
            uint64_t completed = resync_completed_gen_.load();
            while (completed < generation &&
                   !resync_completed_gen_.compare_exchange_weak(completed,
                                                                generation)) {
            }
            MaybeMarkRegistrationComplete();
            rescan_retry_backoff_ms_.store(0);
            rescan_retry_not_before_ms_.store(0);
            return;
        }
        // Each retry rescans the disk from the start, so back off instead of
        // hammering a master that keeps failing.
        const int64_t backoff_ms = std::clamp<int64_t>(
            rescan_retry_backoff_ms_.load() * 2, kRescanRetryInitialBackoffMs,
            kRescanRetryMaxBackoffMs);
        rescan_retry_backoff_ms_.store(backoff_ms);
        rescan_retry_not_before_ms_.store(SteadyNowMs() + backoff_ms);
        LOG(ERROR) << "Background metadata rescan (" << reason
                   << ") failed: " << result.error()
                   << "; the heartbeat retries it in " << backoff_ms << "ms";
    });
}

bool FileStorage::SleepUnlessStopping(std::chrono::milliseconds duration) {
    constexpr std::chrono::milliseconds kSlice{100};
    const auto deadline = std::chrono::steady_clock::now() + duration;
    while (!stopping_.load()) {
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) {
            return true;
        }
        std::this_thread::sleep_for(
            std::min<std::chrono::steady_clock::duration>(kSlice,
                                                          deadline - now));
    }
    return false;
}

}  // namespace mooncake
