#include <unistd.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <numa.h>
#include <numaif.h>
#include <pthread.h>
#include <signal.h>
#include <thread>
#include <stop_token>

#include <dlfcn.h>  // for dlsym (Python detection)
#include <cstdlib>  // for atexit
#include <algorithm>
#include <functional>
#include <limits>
#include <optional>
#include <vector>

#include "real_client.h"
#include "segment_health.h"
#include "registered_pinned_memory.h"
#include "client_buffer.h"
#include "replica_selection.h"
#include "common.h"
#include "config.h"
#include "store_rpc_client_io_context.h"
#include "bool_parser.h"
#include "environ.h"
#include <filesystem>

#include "integer_parser.h"
#include "mutex.h"
#include "types.h"
#include "utils.h"
#include "rpc_types.h"
#include "file_storage.h"
#include "offload_profile.h"
#include "offload_rpc_server.h"
#include "master_client.h"
#include "device/accelerator_registry.h"
#include "default_config.h"
#include "uds_transport.h"
#include "device/cuda_ipc_buffer.h"
#include "shm_helper.h"
#include "memory_location.h"
#ifdef USE_NOF
#include "spdk/spdk_wrapper.h"
#endif
#ifdef USE_ASCEND_DIRECT
#include "acl/acl_rt.h"
#include "transport/ascend_transport/ascend_direct_transport/context_manager.h"
#endif
#ifdef USE_CUDA
#include <cuda_runtime.h>
#endif
#ifdef USE_INTRA_NVLINK
#include "gpu_vendor/intra_nvlink.h"
#endif
#if defined(USE_ASCEND_DIRECT) || defined(USE_UBSHMEM)
#include "ascend_allocator.h"
#endif

DEFINE_bool(enable_http_server, false,
            "Enable embedded HTTP server for health check and metrics.");
DEFINE_int32(http_port, 9300,
             "Port for client HTTP server "
             "(only effective when --enable_http_server=true).");

namespace mooncake {
namespace {
constexpr std::chrono::seconds kIpcRequestRecvTimeout{5};

class OffloadBlockIoContextPool : public coro_io::io_context_pool {
   public:
    using coro_io::io_context_pool::io_context_pool;
};

unsigned GetBlockIoWorkerThreads() {
    static const auto worker_threads = [] {
        constexpr int64_t kMaxBlockIoThreads = 4096;
        const auto hardware_threads =
            std::max(1u, std::thread::hardware_concurrency());
        const int64_t configured_threads =
            Environ::GetInt64("MOONCAKE_BLOCK_IO_THREADS", hardware_threads);
        const bool valid =
            configured_threads >= 1 && configured_threads <= kMaxBlockIoThreads;
        const auto selected_threads =
            valid ? static_cast<unsigned>(configured_threads)
                  : hardware_threads;
        if (!valid) {
            LOG(WARNING) << "Invalid MOONCAKE_BLOCK_IO_THREADS="
                         << configured_threads << "; using "
                         << selected_threads;
        }
        LOG(INFO) << "Mooncake blocking I/O worker threads="
                  << selected_threads;
        return selected_threads;
    }();
    return worker_threads;
}

coro_io::ExecutorWrapper<> *GetBlockIoExecutor() {
    return coro_io::get_global_block_executor(GetBlockIoWorkerThreads());
}

unsigned GetOffloadIoWorkerThreads() {
    static const auto worker_threads = [] {
        constexpr int64_t kMaxBlockIoThreads = 4096;
        const auto default_threads = GetBlockIoWorkerThreads();
        const int64_t configured_threads =
            Environ::GetInt64("MOONCAKE_OFFLOAD_IO_THREADS", default_threads);
        const bool valid =
            configured_threads >= 1 && configured_threads <= kMaxBlockIoThreads;
        const auto selected_threads =
            valid ? static_cast<unsigned>(configured_threads) : default_threads;
        if (!valid) {
            LOG(WARNING) << "Invalid MOONCAKE_OFFLOAD_IO_THREADS="
                         << configured_threads << "; using "
                         << selected_threads;
        }
        LOG(INFO) << "Mooncake offload I/O worker threads=" << selected_threads;
        return selected_threads;
    }();
    return worker_threads;
}

coro_io::ExecutorWrapper<> *GetOffloadIoExecutor() {
    return coro_io::get_global_block_executor<OffloadBlockIoContextPool>(
        GetOffloadIoWorkerThreads());
}

bool IsPipelinedRemoteReadEnabled() {
    return Environ::GetBool("MOONCAKE_OFFLOAD_PIPELINED_REMOTE_READ", false);
}

size_t DivideRoundUp(size_t value, size_t divisor) {
    return value / divisor + (value % divisor != 0);
}

size_t GetNextSegmentSize(size_t remaining,
                          const std::optional<size_t> &split_limit,
                          size_t alignment) {
    if (!split_limit.has_value()) return remaining;
    const size_t aligned_limit = (*split_limit / alignment) * alignment;
    if (aligned_limit == 0) return 0;
    const size_t segment_count = DivideRoundUp(remaining, aligned_limit);
    const size_t balanced_size = DivideRoundUp(remaining, segment_count);
    return std::min(remaining,
                    DivideRoundUp(balanced_size, alignment) * alignment);
}

bool IsHostStoreSegmentProtocol(const std::string &protocol) {
    return protocol.empty() || protocol == "tcp" || protocol == "rdma" ||
           protocol == "efa" || protocol == "cxi" || protocol == "rpc_only";
}

#ifdef USE_ASCEND_DIRECT
// Split standalone store capacity across NPUs: cap each mount at total/n.
size_t AgentModeStoreChunkCap(size_t total_size) {
    const uint32_t n = ContextManager::getInstance().getDeviceCount();
    if (n <= 1 || total_size == 0) {
        return 0;
    }
    return total_size / n;
}

bool RestoreAgentModeDeviceZero() {
    if (!ContextManager::getInstance().setCurrentContext(0)) {
        LOG(ERROR) << "Failed to restore current context for device 0";
        return false;
    }
    return true;
}
#endif

std::shared_ptr<RegisteredPinnedRegion> TryPinStoreSegment(
    void *ptr, size_t size, const std::string &protocol,
    const char *segment_owner) {
    if (!IsHostStoreSegmentProtocol(protocol)) return nullptr;
    return RegisteredPinnedMemoryManager::instance().try_pin(
        ptr, size,
        std::string("Store segment ") + segment_owner +
            " protocol=" + protocol);
}

bool ReleasePinnedRegionForFree(
    std::shared_ptr<RegisteredPinnedRegion> &pinned_region,
    const char *segment_owner) {
    if (!pinned_region) return true;
    const bool safe_to_free = pinned_region->release();
    pinned_region.reset();
    if (!safe_to_free) {
        LOG(ERROR) << "Leaking " << segment_owner
                   << " backing memory because cudaHostUnregister failed";
    }
    return safe_to_free;
}

bool ReleasePinnedRegionsForFree(
    std::vector<std::shared_ptr<RegisteredPinnedRegion>> &pinned_regions,
    const char *segment_owner) {
    bool safe_to_free = true;
    for (auto &pinned_region : pinned_regions) {
        safe_to_free &=
            ReleasePinnedRegionForFree(pinned_region, segment_owner);
    }
    pinned_regions.clear();
    return safe_to_free;
}

template <typename T>
std::vector<int> ToPyResults(
    const std::vector<tl::expected<T, ErrorCode>> &results) {
    std::vector<int> converted;
    converted.reserve(results.size());
    for (const auto &result : results) converted.push_back(to_py_ret(result));
    return converted;
}

tl::expected<std::vector<std::vector<Slice>>, ErrorCode>
BuildNestedSlicesFromBuffers(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes) {
    if (keys.size() != all_buffers.size() ||
        all_buffers.size() != all_sizes.size()) {
        LOG(ERROR) << "Mismatched sizes for keys, buffers, and sizes";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::vector<std::vector<Slice>> batched_slices(keys.size());
    for (size_t i = 0; i < all_buffers.size(); ++i) {
        const auto &buffers = all_buffers[i];
        const auto &sizes = all_sizes[i];
        if (buffers.size() != sizes.size()) {
            LOG(ERROR) << "Mismatched buffers and sizes of key:" << keys[i];
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        batched_slices[i].reserve(buffers.size());
        for (size_t j = 0; j < buffers.size(); ++j) {
            batched_slices[i].emplace_back(Slice{buffers[j], sizes[j]});
        }
    }
    return batched_slices;
}

tl::expected<std::vector<Slice>, ErrorCode> StageWriteSlices(
    const std::shared_ptr<ClientBufferAllocator> &allocator,
    const std::vector<Slice> &slices,
    std::vector<BufferHandle> &staging_handles) {
    if (!allocator) {
        LOG(ERROR) << "Client buffer allocator is not provided";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    size_t total_size = 0;
    for (const auto &slice : slices) {
        if (slice.size > std::numeric_limits<size_t>::max() - total_size) {
            return tl::unexpected(ErrorCode::BUFFER_OVERFLOW);
        }
        total_size += slice.size;
    }
    auto allocation = allocator->allocate(total_size);
    if (!allocation) {
        return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }

    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();
    char *destination = static_cast<char *>(allocation->ptr());
    std::vector<Slice> staged_slices;
    staged_slices.reserve(slices.size());
    size_t offset = 0;
    for (const auto &slice : slices) {
        if (!runtime_accelerator.CopyToHost(destination + offset, slice.ptr,
                                            slice.size)) {
            LOG(ERROR) << "Failed to stage non-local write buffer";
            return tl::unexpected(ErrorCode::TRANSFER_FAIL);
        }
        staged_slices.emplace_back(destination + offset, slice.size);
        offset += slice.size;
    }
    staging_handles.emplace_back(std::move(*allocation));
    return staged_slices;
}

using BatchWriteMethod = std::vector<tl::expected<void, ErrorCode>> (Client::*)(
    const std::vector<ObjectKey> &, std::vector<std::vector<Slice>> &,
    const ReplicateConfig &, const Client::WriteBufferStager &);

std::vector<tl::expected<void, ErrorCode>> BatchWriteFromMultiBuffers(
    const std::shared_ptr<Client> &client, const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    const ReplicateConfig &config,
    const std::shared_ptr<ClientBufferAllocator> &allocator,
    bool stage_nonlocal, BatchWriteMethod write) {
    if (!client) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    auto batched_slices =
        BuildNestedSlicesFromBuffers(keys, all_buffers, all_sizes);
    if (!batched_slices) {
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(batched_slices.error()));
    }

    std::vector<BufferHandle> staging_handles;
    staging_handles.reserve(stage_nonlocal ? keys.size() : 0);
    Client::WriteBufferStager stager;
    if (stage_nonlocal) {
        stager = [&](const std::vector<Slice> &slices) {
            return StageWriteSlices(allocator, slices, staging_handles);
        };
    }
    return ((*client).*write)(keys, batched_slices.value(), config, stager);
}

#ifdef USE_ASCEND_DIRECT
bool checkAcl(aclError result, const char *message) {
    if (result != ACL_ERROR_NONE) {
        const char *errMsg = aclGetRecentErrMsg();
        LOG(ERROR) << message << " (Error code: " << result << " - " << errMsg
                   << ")";
        return false;
    }
    return true;
}

tl::expected<void, ErrorCode> set_context_if_needed(const std::string &protocol,
                                                    int32_t physical_device_id,
                                                    const char *action) {
    if (protocol != "ascend" || !globalConfig().ascend_agent_mode) {
        return {};
    }
    if (physical_device_id == kInvalidPhysicalDeviceId) {
        LOG(ERROR) << "Missing physical device id for " << action;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!ContextManager::getInstance().setCurrentContextByPhysicalId(
            physical_device_id)) {
        LOG(ERROR) << "Failed to set current context for physical device "
                   << physical_device_id << " during " << action;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return {};
}
#endif

size_t sum_value_sizes(const std::vector<std::span<const char>> &values) {
    size_t total = 0;
    for (const auto &value : values) {
        total += value.size_bytes();
    }
    return total;
}

size_t sum_sizes(const std::vector<size_t> &sizes) {
    size_t total = 0;
    for (size_t size : sizes) {
        total += size;
    }
    return total;
}

size_t sum_successful_sizes(const std::vector<int> &results,
                            const std::vector<size_t> &sizes) {
    size_t total = 0;
    for (size_t i = 0; i < results.size() && i < sizes.size(); ++i) {
        if (results[i] == 0) {
            total += sizes[i];
        }
    }
    return total;
}

size_t sum_successful_nested_sizes(
    const std::vector<int> &results,
    const std::vector<std::vector<size_t>> &nested_sizes) {
    size_t total = 0;
    for (size_t i = 0; i < results.size() && i < nested_sizes.size(); ++i) {
        if (results[i] == 0) {
            total += sum_sizes(nested_sizes[i]);
        }
    }
    return total;
}

size_t sum_positive_results(const std::vector<int64_t> &results) {
    size_t total = 0;
    for (int64_t result : results) {
        if (result > 0) {
            total += static_cast<size_t>(result);
        }
    }
    return total;
}

size_t sum_positive_results(const std::vector<int> &results) {
    size_t total = 0;
    for (int result : results) {
        if (result > 0) {
            total += static_cast<size_t>(result);
        }
    }
    return total;
}

size_t sum_positive_ranges(
    const std::vector<std::vector<std::vector<int64_t>>> &results) {
    size_t total = 0;
    for (const auto &key_rows : results) {
        for (const auto &row : key_rows) {
            total += sum_positive_results(row);
        }
    }
    return total;
}

size_t sum_buffer_handle_sizes(
    const std::vector<std::shared_ptr<BufferHandle>> &buffers) {
    size_t total = 0;
    for (const auto &buffer : buffers) {
        if (buffer != nullptr) {
            total += buffer->size();
        }
    }
    return total;
}

ErrorCode scatter_transfer_error(const Status &status) {
    return status.IsInvalidArgument() ? ErrorCode::INVALID_PARAMS
                                      : ErrorCode::TRANSFER_FAIL;
}

// Scatter host (CPU) memory to a destination that may be GPU or host.
// Returns tl::expected<void, ErrorCode> for use in functions returning
// tl::expected<int64_t, ErrorCode>.
inline tl::expected<void, ErrorCode> scatter_host_to_maybe_device(
    void *dst, const void *src, size_t size, const std::string &context) {
    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();
    if (!runtime_accelerator.CopyFromHost(dst, src, size)) {
        LOG(ERROR) << "H2D copy failed: " << context;
        return tl::unexpected(ErrorCode::TRANSFER_FAIL);
    }
    return {};
}

// Gather memory that may be GPU or host into a host destination.
inline tl::expected<void, ErrorCode> gather_maybe_device_to_host(
    void *dst, const void *src, size_t size, const std::string &context) {
    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();
    if (!runtime_accelerator.CopyToHost(dst, src, size)) {
        LOG(ERROR) << "D2H copy failed: " << context;
        return tl::unexpected(ErrorCode::TRANSFER_FAIL);
    }
    return {};
}

// SelectBestReplica and the replica-scoring helpers live in
// replica_selection.h (included above) so they can be unit-tested directly.
using mooncake::SelectBestReplica;

// Build a QueryResult containing only the chosen replica so that
// Client::Get / Client::BatchGet (which internally call
// FindFirstCompleteReplica) cannot pick a different replica type.
inline QueryResult FilterQueryResult(const QueryResult &qr,
                                     const Replica::Descriptor &replica,
                                     bool include_object_checksum = true) {
    std::vector<ReplicaHeartbeat> heartbeats;
    for (size_t i = 0; i < qr.replicas.size(); ++i) {
        if (qr.replicas[i].id == replica.id) {
            if (!qr.replica_heartbeats.empty()) {
                heartbeats.push_back(qr.HeartbeatOf(i));
            }
            break;
        }
    }
    return QueryResult(
        {replica}, qr.lease_timeout,
        include_object_checksum ? qr.object_checksum : std::nullopt,
        std::move(heartbeats));
}

// Shared object-byte range overflow check (same semantics as
// execute_ranged_read / session ranged get-put).
inline bool is_object_range_overflow(size_t offset, size_t size, size_t limit) {
    return size > limit || offset > limit - size;
}

// The replicas of `qr` best left alone while another will do
// (SelectAvoiding): their owner's memory segment is found unreachable
// (SegmentHealth), or the master has lost the owner's heartbeat.
inline ReplicaAvoid AvoidUnreachableOwners(const QueryResult &qr) {
    return [&qr, health = SegmentHealth()](size_t i) {
        if (qr.HeartbeatOf(i).heartbeat_lost_ms > 0) return true;
        const auto &r = qr.replicas[i];
        if (r.is_memory_replica()) {
            return health->IsDown(r.get_memory_descriptor()
                                      .buffer_descriptor.transport_endpoint_);
        }
        if (r.is_nof_replica()) {
            return health->IsDown(
                r.get_nof_descriptor().buffer_descriptor.transport_endpoint_);
        }
        return false;
    };
}

// The replica of `qr` to read: SelectBestReplica's, passing over replicas
// whose owner is found unreachable while another will do.
inline const Replica::Descriptor *SelectReplicaForRead(
    Client &client, const QueryResult &qr,
    const std::unordered_set<std::string> &local_endpoints) {
    bool reselected = false;
    const auto *replica = SelectAvoiding(
        qr.replicas, local_endpoints, AvoidUnreachableOwners(qr), &reselected);
    if (reselected) {
        if (auto *metric = client.GetFailoverMetricPtr()) {
            metric->replica_breaker_reselected.inc();
        }
    }
    return replica;
}

// The local MEMORY replica, else the first remote one whose owner `avoid`
// does not name, else the first remote one.
inline const Replica::Descriptor *SelectCompleteMemoryReplica(
    const std::vector<Replica::Descriptor> &replicas,
    const std::unordered_set<std::string> &local_endpoints,
    const ReplicaAvoid &avoid = nullptr) {
    const Replica::Descriptor *first_memory = nullptr;
    const Replica::Descriptor *first_usable = nullptr;
    for (size_t i = 0; i < replicas.size(); ++i) {
        const auto &r = replicas[i];
        if (r.status != ReplicaStatus::COMPLETE || !r.is_memory_replica()) {
            continue;
        }
        if (local_endpoints.count(r.get_memory_descriptor()
                                      .buffer_descriptor.transport_endpoint_)) {
            return &r;
        }
        if (!first_memory) {
            first_memory = &r;
        }
        if (!first_usable && !(avoid && avoid(i))) {
            first_usable = &r;
        }
    }
    return first_usable ? first_usable : first_memory;
}

inline bool HasMemoryReplica(const std::vector<Replica::Descriptor> &replicas) {
    for (const auto &r : replicas) {
        if (r.is_memory_replica()) {
            return true;
        }
    }
    return false;
}

// Whether the global segment of this protocol is ordinary host memory that
// allocate_buffer_numa_segments() can provide. Device and fabric protocols
// bring their own allocators.
bool SegmentUsesHostMemory(const std::string &protocol) {
#ifdef USE_VRAM_SEGMENT
    (void)protocol;
    return false;
#else
    return protocol != "ascend" && protocol != "ubshmem" &&
           protocol != "sunrise_link" && protocol != "ub" && protocol != "cxl";
#endif
}

// Returns the NUMA nodes to split the global segment across, or an empty
// vector for no binding, from --memory_numa_nodes or
// MC_STORE_MEMORY_NUMA_NODES (see MemoryNumaPolicy). A value that names an
// unusable node fails setup rather than silently falling back to first-touch
// placement.
tl::expected<std::vector<int>, ErrorCode> ResolveSegmentNumaNodes(
    const std::string &protocol,
    const std::function<std::vector<int>()> &nic_numa_nodes) {
    const MemoryNumaSetting setting = GetMemoryNumaSetting();
    const std::string described = setting.Describe();
    std::string error;
    auto policy = ParseMemoryNumaPolicy(setting.value, &error);
    if (!policy.has_value()) {
        LOG(ERROR) << "Invalid " << described << ": " << error;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    using Mode = MemoryNumaPolicy::Mode;
    if (policy->mode == Mode::kNone) {
        LOG(INFO) << described << ": global segment is not bound to NUMA nodes";
        return std::vector<int>{};
    }
    if (policy->mode == Mode::kAuto) {
        // The behavior before this setting existed, unchanged: RDMA spreads
        // across the NUMA nodes that have a NIC, for full NIC utilization;
        // other protocols keep the process policy (first touch by default).
        if (protocol != "rdma") return std::vector<int>{};
        std::vector<int> nodes = nic_numa_nodes();
        if (nodes.size() <= 1) return std::vector<int>{};
        LOG(INFO) << "NUMA-segmented mode: NIC NUMA nodes=["
                  << JoinNumaNodes(nodes) << "]";
        return nodes;
    }

    if (!SegmentUsesHostMemory(protocol)) {
        LOG(WARNING) << described << " ignored for the global segment: "
                     << "protocol " << protocol
                     << " does not use host memory for it";
        return std::vector<int>{};
    }
    auto nodes = ResolveMemoryNumaNodes(*policy, described);
    if (!nodes.has_value()) {
        if (setting.IsDefault()) {
            LOG(WARNING) << described << ": " << nodes.error()
                         << "; the global segment is not bound to NUMA nodes";
            return std::vector<int>{};
        }
        LOG(ERROR) << described << ": " << nodes.error();
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    LOG(INFO) << "NUMA-segmented mode: " << described << ", nodes=["
              << JoinNumaNodes(*nodes) << "]";
    if (!ProcessMemoryNumaPolicyApplied()) {
        // Embedded in another process (for example SGLang), whose memory
        // policy is not ours to change.
        LOG(INFO) << described
                  << ": only the global segment is spread; the rest of this "
                     "process's memory keeps its inherited policy";
    }
    return std::move(*nodes);
}

}  // namespace

PyClient::~PyClient() {}

bool RealClient::map_dummy_range_in_shm(const MappedShm &shm,
                                        uint64_t dummy_addr, size_t offset,
                                        size_t size, void *&out_real) const {
    if (dummy_addr < shm.dummy_base_addr) {
        return false;
    }
    const uint64_t base_offset = dummy_addr - shm.dummy_base_addr;
    if (base_offset > shm.shm_size || offset > shm.shm_size - base_offset) {
        return false;
    }
    const size_t write_offset = static_cast<size_t>(base_offset) + offset;
    if (write_offset < base_offset || write_offset > shm.shm_size ||
        size > shm.shm_size - write_offset) {
        return false;
    }
    out_real = reinterpret_cast<void *>(dummy_addr + shm.shm_addr_offset +
                                        static_cast<uint64_t>(offset));
    return true;
}

bool RealClient::map_dummy_buffer_to_real(const ShmContext &shm_ctx,
                                          uint64_t dummy_addr, size_t buf_size,
                                          const MappedShm *&last_hit_shm,
                                          void *&out_real,
                                          size_t *out_capacity) const {
    if (last_hit_shm && map_dummy_range_in_shm(*last_hit_shm, dummy_addr, 0,
                                               buf_size, out_real)) {
        if (out_capacity) {
            *out_capacity = last_hit_shm->shm_size -
                            (dummy_addr - last_hit_shm->dummy_base_addr);
        }
        return true;
    }
    for (const auto &shm : shm_ctx.mapped_shms) {
        if (map_dummy_range_in_shm(shm, dummy_addr, 0, buf_size, out_real)) {
            last_hit_shm = &shm;
            if (out_capacity) {
                *out_capacity =
                    shm.shm_size - (dummy_addr - shm.dummy_base_addr);
            }
            return true;
        }
    }
    return false;
}

bool RealClient::map_dummy_buffer_range_to_real(const ShmContext &shm_ctx,
                                                uint64_t dummy_addr,
                                                size_t dst_offset, size_t size,
                                                void *&out_real) const {
    for (const auto &shm : shm_ctx.mapped_shms) {
        if (map_dummy_range_in_shm(shm, dummy_addr, dst_offset, size,
                                   out_real)) {
            return true;
        }
    }
    return false;
}

tl::expected<std::vector<void *>, ErrorCode>
RealClient::map_dummy_addrs_to_real_ptrs(
    const ShmContext &context, const std::vector<uint64_t> &dummy_addrs,
    const std::vector<size_t> &sizes, const UUID &client_id,
    std::vector<size_t> *capacities) const {
    if (dummy_addrs.size() != sizes.size()) {
        LOG(ERROR) << "Mismatched dummy_addrs and sizes, client_id="
                   << client_id;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::vector<void *> buffers;
    buffers.reserve(dummy_addrs.size());
    if (capacities) {
        capacities->clear();
        capacities->reserve(dummy_addrs.size());
    }
    const MappedShm *last_hit_shm = nullptr;
    for (size_t i = 0; i < dummy_addrs.size(); ++i) {
        void *real_ptr = nullptr;
        size_t capacity = 0;
        if (!map_dummy_buffer_to_real(context, dummy_addrs[i], sizes[i],
                                      last_hit_shm, real_ptr,
                                      capacities ? &capacity : nullptr)) {
            LOG(ERROR) << "Dummy buffer at " << dummy_addrs[i] << " (size "
                       << sizes[i]
                       << ") not found in any mapped shared memory, client_id="
                       << client_id;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        buffers.push_back(real_ptr);
        if (capacities) capacities->push_back(capacity);
    }
    return buffers;
}

tl::expected<std::vector<std::vector<void *>>, ErrorCode>
RealClient::map_dummy_nested_addrs_to_real_ptrs(
    const ShmContext &context,
    const std::vector<std::vector<uint64_t>> &dummy_all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    const std::vector<std::string> &keys, const UUID &client_id,
    bool *all_buffers_are_host) const {
    if (keys.size() != dummy_all_buffers.size() ||
        keys.size() != all_sizes.size()) {
        LOG(ERROR) << "Mismatched sizes for keys, dummy buffers, and sizes";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::vector<std::vector<void *>> real_all_buffers;
    real_all_buffers.reserve(keys.size());
    if (all_buffers_are_host) {
        *all_buffers_are_host = true;
    }
    const MappedShm *last_hit_shm = nullptr;
    for (size_t ki = 0; ki < keys.size(); ++ki) {
        const auto &row_addrs = dummy_all_buffers[ki];
        const auto &row_sizes = all_sizes[ki];
        if (row_addrs.size() != row_sizes.size()) {
            LOG(ERROR) << "Mismatched buffers and sizes for key: " << keys[ki];
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        std::vector<void *> row_real;
        row_real.reserve(row_addrs.size());
        for (size_t j = 0; j < row_addrs.size(); ++j) {
            void *real_ptr = nullptr;
            if (!map_dummy_buffer_to_real(context, row_addrs[j], row_sizes[j],
                                          last_hit_shm, real_ptr)) {
                LOG(ERROR)
                    << "Dummy buffer at " << row_addrs[j]
                    << " not found in any mapped shared memory for client "
                    << client_id;
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
            }
            if (all_buffers_are_host && last_hit_shm &&
                last_hit_shm->is_ascend) {
                *all_buffers_are_host = false;
            }
            row_real.push_back(real_ptr);
        }
        real_all_buffers.push_back(std::move(row_real));
    }
    return real_all_buffers;
}

// ResourceTracker implementation using singleton pattern
// Use a deliberately leaked heap object to avoid static destruction
// order issues with atexit/signal handlers during process teardown.
ResourceTracker &ResourceTracker::getInstance() {
    static ResourceTracker *instance = new ResourceTracker();
    return *instance;
}

ResourceTracker::ResourceTracker() {
    // In embedded environments (e.g. Python), the host runtime owns signal
    // handling.  Blocking SIGINT with pthread_sigmask (done inside
    // startSignalThread) would prevent Python from raising KeyboardInterrupt,
    // causing the process to hang on Ctrl-C.  Detect Python at runtime via
    // dlsym so we don't need to include <Python.h> or change any public API.
    if (!dlsym(RTLD_DEFAULT, "Py_IsInitialized")) {
        // Standalone C/C++ process – install our own signal handling.
        startSignalThread();
    }

    // Register exit handler as a backstop (works in both standalone and
    // embedded modes).
    std::atexit(exitHandler);
}

ResourceTracker::~ResourceTracker() {
    // Cleanup is handled by exitHandler
}

void ResourceTracker::registerInstance(
    const std::shared_ptr<PyClient> &instance) {
    MutexLocker locker(&mutex_);
    instances_.push_back(instance);
}

void ResourceTracker::cleanupAllResources() {
    // Ensure this runs only once
    bool expected = false;
    if (!cleaned_.compare_exchange_strong(expected, true,
                                          std::memory_order_acq_rel)) {
        return;
    }

    MutexLocker locker(&mutex_);

    for (auto &wp : instances_) {
        if (auto sp = wp.lock()) {
            LOG(INFO) << "Cleaning up DistributedObjectStore instance";
            sp->tearDownAll();
        }
    }
}

void ResourceTracker::signalHandler(int signal) {
    // Legacy path (kept for compatibility if handlers are ever installed).
    // Prefer dedicated signal thread; avoid doing heavy work here.
    getInstance().cleanupAllResources();
    struct sigaction sa;
    sa.sa_handler = SIG_DFL;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    sigaction(signal, &sa, nullptr);
    raise(signal);
}

void ResourceTracker::exitHandler() { getInstance().cleanupAllResources(); }

void ResourceTracker::startSignalThread() {
    std::call_once(signal_once_, [this]() {
        // Wait signal thread start
        std::promise<void> ready;
        auto ready_future = ready.get_future();

        // Block signals in this thread; new threads inherit this mask
        sigset_t set;
        sigemptyset(&set);
        sigaddset(&set, SIGINT);
        sigaddset(&set, SIGTERM);
        sigaddset(&set, SIGHUP);
        sigaddset(&set, SIGUSR1);  // used to interrupt sigwait on stop
        pthread_sigmask(SIG_BLOCK, &set, nullptr);

        signal_thread_ = std::jthread([set, ready = std::move(ready)](
                                          const std::stop_token &st) mutable {
            // Register a stop callback to interrupt sigwait via SIGUSR1
            pthread_t self = pthread_self();
            std::stop_callback cb(st,
                                  [self]() { pthread_kill(self, SIGUSR1); });
            ready.set_value();
            for (;;) {
                int sig = 0;
                int rc = sigwait(&set, &sig);
                if (rc != 0) {
                    LOG(ERROR) << "sigwait failed: " << strerror(rc);
                    continue;
                }

                if (sig == SIGUSR1) {
                    if (st.stop_requested()) {
                        break;  // graceful stop
                    }
                    continue;  // spurious
                }

                // Perform cleanup in normal thread context
                LOG(INFO) << "Received signal " << sig
                          << ", cleaning up resources";
                ResourceTracker::getInstance().cleanupAllResources();

                // Restore default action and re-raise to terminate normally
                struct sigaction sa;
                sa.sa_handler = SIG_DFL;
                sigemptyset(&sa.sa_mask);
                sa.sa_flags = 0;
                sigaction(sig, &sa, nullptr);

                // Unblock the signal before raising it so it can be
                // delivered immediately
                sigset_t unblock_set;
                sigemptyset(&unblock_set);
                sigaddset(&unblock_set, sig);
                int ret = pthread_sigmask(SIG_UNBLOCK, &unblock_set, nullptr);
                if (ret != 0) {
                    LOG(ERROR) << "Failed to unblock signal " << sig
                               << " before raising: " << strerror(ret);
                    _exit(EXIT_FAILURE);
                }
                raise(sig);

                break;  // Should not reach due to process termination
            }
        });
        ready_future.wait();  // Ensure thread is ready
    });
}

RealClient::RealClient() {
    // Initialize logging severity (leave as before)
    mooncake::init_ylt_log_level();
    const char *hp = std::getenv("MC_STORE_USE_HUGEPAGE");
    use_hugepage_ = (hp != nullptr);
}

RealClient::~RealClient() {
    if (offload_rpc_server_) {
        offload_rpc_server_->stop();
        offload_rpc_server_.reset();
    }
    // Ensure resources are cleaned even if not explicitly closed
    stop_http_server();
    tearDownAll_internal();
}

std::shared_ptr<RealClient> RealClient::create() {
    auto sp = std::shared_ptr<RealClient>(new RealClient());
    ResourceTracker::getInstance().registerInstance(sp);
    return sp;
}

tl::expected<void, ErrorCode> RealClient::setup_ascend_internal(
    size_t local_buffer_size) {
#ifdef USE_ASCEND_DIRECT
    // Initialize ContextManager for dummy-real mode
    if (!ContextManager::getInstance().initialize()) {
        LOG(ERROR) << "Failed to initialize ContextManager";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    LOG(INFO) << "ContextManager initialized with "
              << ContextManager::getInstance().getDeviceCount() << " device(s)";
#endif
    return {};
}

namespace {

// The master half of the client_id reuse, through a MasterClient that
// carries the previous process's id.
class MasterClientIdReuseOps : public ClientIdReuseMasterOps {
   public:
    explicit MasterClientIdReuseOps(MasterClient &master) : master_(master) {}
    tl::expected<void, ErrorCode> ProbeLocalDisk(
        const UUID &client_id, int64_t capacity_bytes) override {
        return master_.ReportSsdCapacity(client_id, capacity_bytes);
    }
    tl::expected<void, ErrorCode> UnmountSegment(
        const UUID & /*client_id: the MasterClient's*/,
        const UUID &segment_id) override {
        return master_.UnmountSegment(segment_id);
    }

   private:
    MasterClient &master_;
};

ClientIdReuseDecision ReuseClientIdWithMaster(
    const ClientIdentity &identity, const std::string &master_server_addr,
    const std::string &tenant_id, int64_t ssd_capacity_bytes) {
    ClientIdReuseDecision decision;
    decision.result = ClientIdReuseResult::kMasterUnavailable;
    auto address = Client::ResolveMasterAddress(master_server_addr);
    if (!address) {
        return decision;
    }
    MasterClient master(identity.client_id, nullptr, tenant_id);
    const ErrorCode connected = master.Connect(*address);
    if (connected != ErrorCode::OK) {
        LOG(WARNING) << "client_identity: cannot connect to master " << *address
                     << ": " << toString(connected);
        return decision;
    }
    MasterClientIdReuseOps ops(master);
    return ReuseClientIdOnMaster(identity, ssd_capacity_bytes, ops);
}

}  // namespace

void RealClient::RefreshSsdDirectoryIdentity() {
    std::lock_guard<std::mutex> lock(ssd_identity_mutex_);
    if (!ssd_directory_lock_ || ssd_identity_dir_.empty() || !client_ ||
        !offload_rpc_server_ ||
        !ssd_identity_writable_.load(std::memory_order_acquire)) {
        return;
    }
    ClientIdentity identity;
    identity.source = ClientIdentitySource::kClient;
    identity.client_id = client_->getClientId();
    identity.host = getHostNameWithoutPort(local_hostname);
    identity.offload_port = static_cast<uint16_t>(offload_rpc_port_);
    identity.te_endpoint = client_->GetSegmentEndpoint();
    for (const auto &[id, name] : client_->GetMountedSegmentIdsAndNames()) {
        identity.memory_segments.push_back({id, name});
    }
    identity.retired_segments = ssd_identity_retired_segments_;
    identity.resync_complete =
        ssd_registration_complete_.load(std::memory_order_acquire);
    identity.written_at_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count();
    auto written = WriteClientIdentity(ssd_identity_dir_, identity);
    if (!written) {
        // The next process falls back to a new client_id and a full
        // re-report of the disk.
        LOG(WARNING) << "client_identity: cannot write the identity file in "
                     << ssd_identity_dir_;
    }
}

tl::expected<void, ErrorCode> RealClient::setup_internal(
    const std::string &local_hostname, const std::string &metadata_server,
    size_t global_segment_size, size_t local_buffer_size,
    const std::string &protocol, const std::string &rdma_devices,
    const std::string &master_server_addr,
    const std::shared_ptr<TransferEngine> &transfer_engine,
    const std::string &ipc_socket_path, int local_rpc_port,
    bool enable_ssd_offload, bool start_offload_rpc_server,
    const std::string &ssd_offload_path, const std::string &tenant_id,
    bool enable_client_http_server, int client_http_port,
    int offload_rpc_port) {
    this->protocol = protocol;
    this->ipc_socket_path_ = ipc_socket_path;
    const bool should_use_hugepage =
        use_hugepage_ && this->protocol != "ubshmem";
#ifdef USE_ASCEND_DIRECT
    if (protocol == "ascend" && globalConfig().ascend_agent_mode) {
        auto ascend_setup = setup_ascend_internal(local_buffer_size);
        if (!ascend_setup) return ascend_setup;
        if (!ContextManager::getInstance().setCurrentContext(0)) {
            LOG(ERROR) << "Failed to set current context for device " << 0;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }
#endif

#ifdef USE_NOF
    if (!SpdkWrapper::GetInstance().InitializeEnv()) {
        LOG(ERROR) << "spdk env init fail";
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
#endif

    std::optional<std::string> device_name =
        ((rdma_devices.empty() || rdma_devices == "auto-discovery")
             ? std::nullopt
             : std::make_optional(rdma_devices));

    // Validate required parameters
    if (local_hostname.empty()) {
        LOG(ERROR) << "local_hostname is empty";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (offload_rpc_port < 0 || offload_rpc_port > 65535) {
        LOG(ERROR) << "Invalid offload_rpc_port: " << offload_rpc_port;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    // SSD directory identity (client_identity.h). The offload RPC server
    // starts here, before the client: on the bucket backend it first tries
    // the port the previous process on this directory used, so the
    // LOCAL_DISK replicas that process registered stay valid and its
    // client_id can be reused, skipping the full re-report of the disk. Its
    // handlers answer UNAVAILABLE until file_storage_ is ready.
    std::optional<FileStorageConfig> file_storage_config;
    if (enable_ssd_offload) {
        file_storage_config = FileStorageConfig::FromEnvironment();
        if (!ssd_offload_path.empty()) {
            file_storage_config->storage_filepath = ssd_offload_path;
        }
    }
    offload_service_ready_.store(false, std::memory_order_release);
    ssd_identity_writable_.store(false, std::memory_order_release);
    ssd_registration_complete_.store(false, std::memory_order_release);
    ssd_directory_lock_.reset();
    ssd_identity_dir_.clear();
    ssd_identity_retired_segments_.clear();
    client_id_reuse_result_ = ClientIdReuseResult::kNotApplicable;
    std::optional<ClientIdentity> previous_identity;
    if (enable_ssd_offload && start_offload_rpc_server &&
        file_storage_config->storage_backend_type ==
            StorageBackendType::kBucket &&
        protocol != "rpc_only") {
        const auto &dir = file_storage_config->storage_filepath;
        std::error_code ec;
        std::filesystem::create_directories(dir, ec);
        auto lock = ClientDirectoryLock::Acquire(dir);
        if (!lock) {
            LOG(ERROR) << "client_identity: cannot lock the SSD directory "
                       << dir
                       << "; another process may be using it. The "
                          "client_id is not reused and the identity file is "
                          "left alone";
            client_id_reuse_result_ = ClientIdReuseResult::kDirectoryLocked;
        } else {
            ssd_directory_lock_.emplace(std::move(*lock));
            ssd_identity_dir_ = dir;
            auto identity = ReadClientIdentity(dir);
            if (!identity) {
                client_id_reuse_result_ =
                    ClientIdReuseResult::kIdentityUnreadable;
            } else if (!identity->has_value()) {
                client_id_reuse_result_ = ClientIdReuseResult::kNoIdentityFile;
            } else {
                previous_identity = std::move(**identity);
            }
        }
    }
    bool offload_port_fell_back = false;
    if (enable_ssd_offload && start_offload_rpc_server) {
        // RPC server for offload operations (batch_get / release_buffer).
        // Its address is stored in every LOCAL_DISK replica this client
        // registers, so keeping the port keeps those replicas valid across a
        // restart. Port 0 lets the OS pick one.
        std::vector<uint16_t> candidates;
        if (previous_identity) {
            candidates.push_back(previous_identity->offload_port);
        }
        if (offload_rpc_port > 0 &&
            (candidates.empty() || candidates.front() != offload_rpc_port)) {
            candidates.push_back(static_cast<uint16_t>(offload_rpc_port));
        }
        candidates.push_back(0);
        auto bound = StartOffloadRpcServer(
            candidates, [this](coro_rpc::coro_rpc_server &server) {
                server.register_handler<&RealClient::batch_get_offload_object>(
                    this);
                server.register_handler<
                    &RealClient::batch_get_into_offload_object>(this);
                server.register_handler<
                    &RealClient::batch_get_into_offload_object_v2>(this);
                server.register_handler<&RealClient::get_offload_capabilities>(
                    this);
                server.register_handler<&RealClient::fence_remote_restore>(
                    this);
                server.register_handler<&RealClient::release_offload_buffer>(
                    this);
            });
        if (!bound) {
            LOG(ERROR) << "Failed to start offload RPC server";
            return tl::unexpected(bound.error());
        }
        if (bound->candidate_index > 0) {
            offload_port_fell_back = true;
            LOG(ERROR) << "Offload RPC server cannot use port "
                       << candidates.front() << "; using port " << bound->port;
        }
        offload_rpc_server_ = std::move(bound->server);
        offload_rpc_port_ = bound->port;
        LOG(INFO) << "Offload RPC server started on port " << offload_rpc_port_;
    }

    // Reuse the previous process's client_id when the master still holds
    // its LOCAL_DISK registration. Its memory segments are unmounted first:
    // under a live id the master would keep allocating new writes on memory
    // that is gone. The ports it used for the transfer engine and the store
    // client are held while this client starts, so the new ones differ and
    // none of the old segments' replicas can be taken for local memory.
    std::optional<UUID> reused_client_id;
    bool previous_registration_complete = false;
    std::optional<PortReservation> previous_ports;
    if (previous_identity) {
        ClientIdReuseLocalFacts facts;
        facts.host = getHostNameWithoutPort(local_hostname);
        if (offload_rpc_server_) {
            facts.bound_offload_port = static_cast<uint16_t>(offload_rpc_port_);
        }
        if (metadata_server != P2PHANDSHAKE &&
            hasExplicitPort(local_hostname)) {
            facts.fixed_te_endpoint = local_hostname;
        }
        facts.ssd_capacity_bytes = file_storage_config->total_size_limit;
        client_id_reuse_result_ =
            CheckClientIdReusable(*previous_identity, facts);
        if (client_id_reuse_result_ == ClientIdReuseResult::kReused) {
            auto decision = ReuseClientIdWithMaster(
                *previous_identity, master_server_addr, tenant_id,
                file_storage_config->total_size_limit);
            client_id_reuse_result_ = decision.result;
            if (decision.result == ClientIdReuseResult::kReused) {
                reused_client_id = decision.client_id;
                previous_registration_complete =
                    previous_identity->resync_complete;
                ssd_identity_retired_segments_ =
                    std::move(decision.retired_segments);
                previous_ports.emplace(PortsToAvoid(*previous_identity));
            }
        }
    }
    LOG(INFO) << "client_identity: result="
              << ClientIdReuseResultName(client_id_reuse_result_)
              << (reused_client_id
                      ? ", client_id=" + UuidToString(*reused_client_id)
                      : std::string());

    // Check if hostname already contains a port
    const std::string &hostname = local_hostname;
    bool user_specified_port = hasExplicitPort(hostname);

    if (user_specified_port) {
        // User specified port, no retry needed
        this->local_hostname = local_hostname;
        this->local_rpc_addr = buildHostNameWithPort(
            getHostNameWithoutPort(hostname), local_rpc_port);
        auto client_opt = mooncake::Client::Create(
            this->local_hostname, metadata_server, protocol, device_name,
            master_server_addr, transfer_engine, {{"client_mode", "real"}},
            tenant_id, reused_client_id);
        if (!client_opt) {
            LOG(ERROR) << "Failed to create client";
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        client_ = *client_opt;
    } else {
        // Auto port binding with retry on metadata registration failure
        const int kMaxRetries =
            Environ::GetInt("MC_STORE_CLIENT_SETUP_RETRIES", 20);
        const int rawMinPort =
            Environ::GetInt("MC_STORE_CLIENT_MIN_PORT", 12300);
        const int rawMaxPort =
            Environ::GetInt("MC_STORE_CLIENT_MAX_PORT", 14300);
        constexpr int kDefaultMinPort = 12300;
        constexpr int kDefaultMaxPort = 14300;
        auto [minPort, maxPort] = ValidatePortRange(
            rawMinPort, rawMaxPort, kDefaultMinPort, kDefaultMaxPort);
        bool success = false;

        for (int retry = 0; retry < kMaxRetries; ++retry) {
            // Create port binder to hold a port
            port_binder_ = std::make_unique<AutoPortBinder>(minPort, maxPort);
            int port = port_binder_->getPort();
            if (port < 0) {
                LOG(WARNING) << "Failed to bind available port, retry "
                             << (retry + 1) << "/" << kMaxRetries;
                port_binder_.reset();
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
                continue;
            }

            this->local_hostname = buildHostNameWithPort(hostname, port);
            this->local_rpc_addr =
                buildHostNameWithPort(hostname, local_rpc_port);
            auto client_opt = mooncake::Client::Create(
                this->local_hostname, metadata_server, protocol, device_name,
                master_server_addr, transfer_engine, {{"client_mode", "real"}},
                tenant_id, reused_client_id);
            if (client_opt) {
                client_ = *client_opt;
                success = true;
                LOG(INFO) << "Successfully created client on port " << port
                          << " after " << (retry + 1) << " attempt(s)";
                break;
            }

            // Failed to create client (possibly due to metadata registration
            // conflict), release port and retry with a different port
            LOG(WARNING) << "Failed to create client on port " << port
                         << ", retry " << (retry + 1) << "/" << kMaxRetries;
            port_binder_.reset();
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }

        if (!success) {
            LOG(ERROR) << "Failed to create client after " << kMaxRetries
                       << " retries";
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }

    previous_ports.reset();
    if (reused_client_id) {
        // Before any segment is mounted, which starts the master heartbeat.
        client_->SetRetiredMemorySegments(ssd_identity_retired_segments_);
    }
    if (reused_client_id &&
        client_->GetSegmentEndpoint() == previous_identity->te_endpoint) {
        // The held ports make this all but impossible. With the same
        // endpoint, a write to one of the previous process's segments still
        // in flight could land in this process's memory. Failing setup is
        // safe: the identity file is unchanged, so the next start reuses the
        // id again, with another port.
        LOG(ERROR) << "client_identity: the transfer endpoint "
                   << previous_identity->te_endpoint
                   << " did not change across the restart; failing setup";
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (reused_client_id) {
        // The master's registration is the previous process's: as complete
        // as it recorded. FileStorage reports any change from here on.
        ssd_registration_complete_.store(previous_registration_complete,
                                         std::memory_order_release);
        ssd_identity_writable_.store(true, std::memory_order_release);
    }
    if (auto *ssd_metric = client_->GetSsdMetricPtr()) {
        ssd_metric->client_id_reused.update(reused_client_id ? 1 : 0);
        if (offload_port_fell_back) {
            ssd_metric->offload_rpc_port_fallbacks.inc();
        }
    }

    // Local_buffer_size is allowed to be 0, but we only register memory when
    // local_buffer_size > 0. Invoke ibv_reg_mr() with size=0 is UB, and may
    // fail in some rdma implementations.
    // Dummy Client can create shm and share it with Real Client, so Real Client
    // can create client buffer allocator on the shared memory later.
    bool use_spdk_dma_for_client_buffer = false;
#ifdef USE_NOF
    use_spdk_dma_for_client_buffer = true;
#endif
    client_buffer_allocator_ = ClientBufferAllocator::create(
        local_buffer_size, this->protocol, should_use_hugepage,
        use_spdk_dma_for_client_buffer);
    if (local_buffer_size > 0 && protocol != "cxl") {
        LOG(INFO) << "Registering local memory: " << local_buffer_size
                  << " bytes";
        auto result = client_->RegisterLocalMemory(
            client_buffer_allocator_->getBase(), local_buffer_size,
            kWildcardLocation, IsPipelinedRemoteReadEnabled(), true);
        if (!result.has_value()) {
            LOG(ERROR) << "Failed to register local memory: "
                       << toString(result.error());
            return tl::unexpected(result.error());
        }
        {
            std::unique_lock<std::shared_mutex> lock(registered_buffer_mutex_);
            local_buffer_region_ = WritableBufferRegion{
                .base = client_buffer_allocator_->getBase(),
                .size = local_buffer_size,
                .offset = 0,
            };
        }
    } else {
        LOG(INFO) << "Local buffer size is 0, skip registering local memory";
    }

    // If global_segment_size is 0, skip mount segment. Transports with a
    // registration limit split it into balanced chunks; other transports use
    // one segment.
    if (protocol == "cxl") {
        size_t cxl_dev_size = 0;
        const char *env = std::getenv("MC_CXL_DEV_SIZE");
        if (env) {
            cxl_dev_size =
                TryParseInteger<size_t>(env, {.trim_ascii_whitespace = true,
                                              .allow_leading_plus = true})
                    .value_or(0);
        } else {
            LOG(FATAL) << "MC_CXL_DEV_SIZE not set";
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }

        void *ptr = client_->GetBaseAddr();
        LOG(INFO) << "Mounting CXL segment: " << cxl_dev_size << " bytes, "
                  << ptr;
        auto mount_result = client_->MountSegment(ptr, cxl_dev_size, protocol);
        if (!mount_result.has_value()) {
            LOG(ERROR) << "Failed to mount segment: "
                       << toString(mount_result.error());
            return tl::unexpected(mount_result.error());
        }

    } else {
        uint64_t total_glbseg_size = global_segment_size;  // For logging
        uint64_t current_glbseg_size = 0;                  // For logging

        auto split_limit = GetTransportRegistrationLimit(protocol);
        const size_t alignment = facebook::cachelib::Slab::kSize;
#ifdef USE_ASCEND_DIRECT
        if (protocol == "ascend" && globalConfig().ascend_agent_mode) {
            const size_t cap = AgentModeStoreChunkCap(global_segment_size);
            if (cap > 0) {
                if (!split_limit.has_value() || cap < *split_limit) {
                    split_limit = cap;
                }
                LOG(INFO) << "Agent-mode store chunk cap: " << cap
                          << " bytes across "
                          << ContextManager::getInstance().getDeviceCount()
                          << " device(s)";
            }
        }
#endif

        // Choose the NUMA nodes the global segment is split across (empty =
        // no binding). See --memory_numa_nodes.
        auto seg_numa_nodes_result = ResolveSegmentNumaNodes(
            protocol, [this] { return client_->GetNicNumaNodes(); });
        if (!seg_numa_nodes_result.has_value()) {
            return tl::unexpected(seg_numa_nodes_result.error());
        }
        std::vector<int> seg_numa_nodes =
            std::move(seg_numa_nodes_result.value());
        // From the default, a segment that cannot be split (mbind denied, a
        // node's HugeTLB pool short) is allocated unbound instead.
        const bool seg_numa_from_default = GetMemoryNumaSetting().IsDefault();

        const bool parallel_hugetlb_population =
            protocol == "rdma" && should_use_hugepage;

        while (global_segment_size > 0) {
            size_t segment_size =
                GetNextSegmentSize(global_segment_size, split_limit, alignment);
            if (segment_size == 0) {
                LOG(ERROR) << "Registration limit is smaller than segment "
                              "alignment";
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
            }
            global_segment_size -= segment_size;

            size_t mapped_size = segment_size;
            void *ptr = nullptr;
            std::string seg_location = kWildcardLocation;

            if (!seg_numa_nodes.empty()) {
                // NUMA-segmented allocation: contiguous VMA, per-region binding
                size_t page_sz = should_use_hugepage
                                     ? get_hugepage_size_from_env()
                                     : static_cast<size_t>(getpagesize());
                mapped_size =
                    align_up(segment_size, page_sz * seg_numa_nodes.size());
                ptr = allocate_buffer_numa_segments(mapped_size, seg_numa_nodes,
                                                    page_sz);
                if (!ptr && seg_numa_from_default) {
                    LOG(WARNING) << "Could not split the global segment across "
                                    "NUMA nodes ["
                                 << JoinNumaNodes(seg_numa_nodes)
                                 << "] (memory_numa_nodes default); "
                                    "allocating it unbound";
                    seg_numa_nodes.clear();
                    mapped_size = segment_size;
                } else if (protocol == "rdma") {
                    // Only the RDMA transport understands the per-region
                    // "segments:" location (it picks a NIC near each region).
                    seg_location =
                        buildSegmentsLocation(page_sz, seg_numa_nodes);
                }
            }
            if (ptr) {
                // Allocated above.
            } else if (!seg_numa_nodes.empty()) {
                // Split explicitly and failed: reported below.
            } else if (should_use_hugepage) {
                mapped_size =
                    align_up(segment_size, get_hugepage_size_from_env());
                ptr = allocate_buffer_mmap_memory(mapped_size,
                                                  get_hugepage_size_from_env(),
                                                  parallel_hugetlb_population);
#if defined(USE_ASCEND_DIRECT) || defined(USE_UBSHMEM)
            } else if ((protocol == "ascend" || protocol == "ubshmem") &&
                       globalConfig().ascend_use_fabric_mem) {
                size_t actual_size = 0;
                ptr = ascend_allocate_memory_best_effort(
                    segment_size, this->protocol, &actual_size);
                if (ptr) {
                    mapped_size = actual_size;
                }
#endif
            } else {
                ptr = allocate_buffer_allocator_memory(segment_size,
                                                       this->protocol);
            }

            if (!ptr) {
                LOG(ERROR) << "Failed to allocate segment memory";
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
            }
            const size_t mount_size =
                split_limit.has_value() ? segment_size : mapped_size;
            current_glbseg_size += mount_size;
            LOG(INFO) << "Mounting segment: " << mount_size << " bytes, "
                      << current_glbseg_size << " of " << total_glbseg_size;

            if (this->protocol == "ascend" || this->protocol == "ubshmem") {
                ascend_segment_ptrs_.emplace_back(
                    ptr, AscendSegmentDeleter{this->protocol});
            } else if (this->protocol == "sunrise_link") {
#if defined(USE_SUNRISE)
                sunrise_segment_ptrs_.emplace_back(ptr,
                                                   SunriseSegmentDeleter{});
#else
                LOG(ERROR)
                    << "sunrise_link protocol requires USE_SUNRISE build";
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
#endif
            } else if (this->protocol == "ub") {
                ub_segment_ptrs_.emplace_back(ptr,
                                              UbSegmentDeleter{mapped_size});
            } else if (!seg_numa_nodes.empty() || should_use_hugepage) {
                // NUMA-segmented or hugepage: track as mmap allocation for
                // munmap cleanup
                hugepage_segment_ptrs_.emplace_back(
                    ptr, HugepageSegmentDeleter{mapped_size});
            } else {
#ifdef USE_VRAM_SEGMENT
                vram_segment_ptrs_.emplace_back(ptr);
#else
                segment_ptrs_.emplace_back(ptr);
#endif
            }

            // Populate HugeTLB pages in parallel immediately before transfer-
            // engine registration. NUMA mappings use node-local workers for
            // each mbind region; direct mappings use the generic worker pool.
            // A NUMA HugeTLB mapping is always populated here, whatever the
            // protocol. mmap() reserves hugepages globally, not per node, so
            // if a node's pool runs short despite the allocator's check (it
            // races with other users of the pool), the SIGBUS happens now at
            // startup rather than on a first touch while serving.
            if (!seg_numa_nodes.empty() && should_use_hugepage) {
                populate_hugetlb_numa_mapping(ptr, mapped_size, seg_numa_nodes);
            } else if (parallel_hugetlb_population &&
                       !is_mmap_arena_allocation(ptr)) {
                populate_hugetlb_mapping(ptr, mapped_size);
            }

            auto pinned_region =
                TryPinStoreSegment(ptr, mapped_size, this->protocol, "setup");
            auto mount_result =
                client_->MountSegment(ptr, mount_size, protocol, seg_location);
            if (!mount_result.has_value()) {
                if (!ReleasePinnedRegionForFree(pinned_region,
                                                "Store setup segment")) {
                    setup_segment_memory_must_leak_ = true;
                }
                LOG(ERROR) << "Failed to mount segment: "
                           << toString(mount_result.error());
                return tl::unexpected(mount_result.error());
            }
            if (pinned_region) {
                setup_segment_pinned_regions_.push_back(
                    std::move(pinned_region));
            }
            // Recorded before anything else can fail: under a reused id, a
            // segment the file does not list would stay mounted, under an id
            // the next process keeps alive.
            RefreshSsdDirectoryIdentity();
        }
        if (total_glbseg_size == 0) {
            LOG(INFO) << "Global segment size is 0, skip mounting segment";
        }
        if (fail_setup_after_memory_mount_for_testing_) {
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
#ifdef USE_ASCEND_DIRECT
        if (protocol == "ascend" && globalConfig().ascend_agent_mode &&
            !RestoreAgentModeDeviceZero()) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
#endif
    }

    // Start IPC server to accept FD from dummy clients
    if (!ipc_socket_path_.empty()) {
        if (start_ipc_server() != 0) {
            LOG(ERROR) << "Failed to start IPC server at " << ipc_socket_path_;
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
        LOG(INFO) << "Starting IPC server at " << ipc_socket_path_;
    }
    if (offload_rpc_server_) {
        // Build local_rpc_addr from hostname + the offload port
        this->local_rpc_addr = buildHostNameWithPort(
            getHostNameWithoutPort(this->local_hostname), offload_rpc_port_);
    }
    if (enable_ssd_offload) {
        file_storage_ = std::make_shared<FileStorage>(
            *file_storage_config, client_, this->local_rpc_addr,
            client_->GetSsdMetricPtr());
        file_storage_->SetReusedClientId(reused_client_id.has_value(),
                                         previous_registration_complete);
        // Recorded in the identity file before each LOCAL_DISK mount and
        // rescan, and once a rescan has registered the whole disk: a
        // successor skips its rescan only after a finished one.
        file_storage_->SetRegistrationStateListener([this](bool complete) {
            ssd_registration_complete_.store(complete,
                                             std::memory_order_release);
            ssd_identity_writable_.store(true, std::memory_order_release);
            RefreshSsdDirectoryIdentity();
        });
        auto init_result = file_storage_->Init();
        if (!init_result) {
            LOG(ERROR) << "file storage init failed with error: "
                       << init_result.error();
            return init_result;
        }
        offload_service_ready_.store(true, std::memory_order_release);
        RefreshSsdDirectoryIdentity();
    }
    client_requester_ = std::make_shared<ClientRequester>();
    const bool should_start_http_server =
        enable_client_http_server || FLAGS_enable_http_server;
    const int selected_http_port =
        enable_client_http_server ? client_http_port : FLAGS_http_port;
    if (should_start_http_server) {
        if (selected_http_port <= 0 || selected_http_port > 65535) {
            LOG(ERROR) << "Invalid client HTTP server port: "
                       << selected_http_port;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (start_http_server(selected_http_port) != 0) {
            LOG(WARNING) << "Failed to start client HTTP server on port "
                         << selected_http_port
                         << "; continuing without HTTP endpoints";
        }
    }

    return {};
}

int RealClient::setup_real(
    const std::string &local_hostname, const std::string &metadata_server,
    size_t global_segment_size, size_t local_buffer_size,
    const std::string &protocol, const std::string &rdma_devices,
    const std::string &master_server_addr,
    const std::shared_ptr<TransferEngine> &transfer_engine,
    const std::string &ipc_socket_path, bool enable_ssd_offload,
    const std::string &ssd_offload_path, const std::string &tenant_id,
    bool enable_client_http_server, int client_http_port) {
    return to_py_ret(setup_internal(
        local_hostname, metadata_server, global_segment_size, local_buffer_size,
        protocol, rdma_devices, master_server_addr, transfer_engine,
        ipc_socket_path, 50052, enable_ssd_offload, true, ssd_offload_path,
        tenant_id, enable_client_http_server, client_http_port));
}

namespace {
// Helper to get value from config dict with default
inline std::string get_config(const ConfigDict &config, const std::string &key,
                              const std::string &default_value = "") {
    auto it = config.find(key);
    return (it != config.end()) ? it->second : default_value;
}

inline std::optional<size_t> get_config_size(const ConfigDict &config,
                                             const std::string &key,
                                             size_t default_value) {
    auto it = config.find(key);
    if (it == config.end()) {
        return default_value;
    }

    auto parsed_size_opt = try_string_to_byte_size(it->second);
    if (!parsed_size_opt.has_value()) {
        LOG(ERROR) << "Invalid size value for config key '" << key
                   << "': " << it->second;
        return std::nullopt;
    }
    return static_cast<size_t>(parsed_size_opt.value());
}

inline bool get_config_bool(const ConfigDict &config, const std::string &key,
                            bool default_value) {
    auto it = config.find(key);
    if (it == config.end()) {
        return default_value;
    }

    const auto parsed = TryParseBool(it->second);
    if (parsed.has_value()) {
        return *parsed;
    }

    LOG(WARNING) << "Invalid boolean value for config key '" << key
                 << "': " << it->second << ", using default: " << default_value;
    return default_value;
}

inline std::optional<int> get_config_int(const ConfigDict &config,
                                         const std::string &key,
                                         int default_value) {
    auto it = config.find(key);
    if (it == config.end()) {
        return default_value;
    }

    const auto parsed_value =
        TryParseInteger<int>(it->second, {.trim_ascii_whitespace = true});
    if (!parsed_value.has_value()) {
        LOG(ERROR) << "Invalid integer value for config key '" << key
                   << "': " << it->second;
        return std::nullopt;
    }
    return *parsed_value;
}
}  // namespace

tl::expected<void, ErrorCode> RealClient::setup_internal(
    const ConfigDict &config) {
    // Extract required parameters (no defaults)
    std::string local_hostname = get_config(config, CONFIG_KEY_LOCAL_HOSTNAME);
    std::string metadata_server =
        get_config(config, CONFIG_KEY_METADATA_SERVER);

    // Validate required parameters
    if (local_hostname.empty()) {
        LOG(ERROR) << "Missing required config: " << CONFIG_KEY_LOCAL_HOSTNAME;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (metadata_server.empty()) {
        LOG(ERROR) << "Missing required config: " << CONFIG_KEY_METADATA_SERVER;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Extract optional parameters with defaults
    auto global_segment_size_opt = get_config_size(
        config, CONFIG_KEY_GLOBAL_SEGMENT_SIZE, DEFAULT_GLOBAL_SEGMENT_SIZE);
    if (!global_segment_size_opt.has_value()) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto local_buffer_size_opt = get_config_size(
        config, CONFIG_KEY_LOCAL_BUFFER_SIZE, DEFAULT_LOCAL_BUFFER_SIZE);
    if (!local_buffer_size_opt.has_value()) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    size_t global_segment_size = global_segment_size_opt.value();
    size_t local_buffer_size = local_buffer_size_opt.value();
    std::string protocol =
        get_config(config, CONFIG_KEY_PROTOCOL, DEFAULT_PROTOCOL);
    std::string rdma_devices = get_config(config, CONFIG_KEY_RDMA_DEVICES);
    std::string master_server_addr = get_config(
        config, CONFIG_KEY_MASTER_SERVER_ADDR, DEFAULT_MASTER_SERVER_ADDR);
    std::string ipc_socket_path =
        get_config(config, CONFIG_KEY_IPC_SOCKET_PATH);

    // A size of 0 keeps the pure client/server setup semantics.
    // global_segment_size is a total capacity; protocols with a registration
    // limit split it into mountable chunks below.
    auto validate_min_size = [](const char *key, size_t value) {
        if (value != 0 && value < MIN_SEGMENT_SIZE) {
            LOG(ERROR) << "Invalid " << key << ": " << value
                       << ", must be 0 or at least " << MIN_SEGMENT_SIZE;
            return false;
        }
        return true;
    };
    auto validate_single_segment_size = [](const char *key, size_t value) {
        if ((value != 0 && value < MIN_SEGMENT_SIZE) ||
            value > MAX_SEGMENT_SIZE) {
            LOG(ERROR) << "Invalid " << key << ": " << value
                       << ", must be 0 or between " << MIN_SEGMENT_SIZE
                       << " and " << MAX_SEGMENT_SIZE;
            return false;
        }
        return true;
    };
    if (!validate_min_size(CONFIG_KEY_GLOBAL_SEGMENT_SIZE,
                           global_segment_size) ||
        !validate_single_segment_size(CONFIG_KEY_LOCAL_BUFFER_SIZE,
                                      local_buffer_size)) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::string ssd_offload_path = get_config(config, "ssd_offload_path");
    std::string tenant_id = get_config(config, CONFIG_KEY_TENANT_ID, "default");
    bool enable_ssd_offload =
        get_config_bool(config, "enable_ssd_offload", false);
    bool enable_client_http_server =
        get_config_bool(config, CONFIG_KEY_ENABLE_CLIENT_HTTP_SERVER, false);
    auto client_http_port_opt = get_config_int(
        config, CONFIG_KEY_CLIENT_HTTP_PORT, DEFAULT_CLIENT_HTTP_PORT);
    if (!client_http_port_opt.has_value()) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    int client_http_port = client_http_port_opt.value();
    auto offload_rpc_port_opt =
        get_config_int(config, CONFIG_KEY_OFFLOAD_RPC_PORT, 0);
    if (!offload_rpc_port_opt.has_value()) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    return setup_internal(local_hostname, metadata_server, global_segment_size,
                          local_buffer_size, protocol, rdma_devices,
                          master_server_addr, nullptr, ipc_socket_path, 50052,
                          enable_ssd_offload, true, ssd_offload_path, tenant_id,
                          enable_client_http_server, client_http_port,
                          offload_rpc_port_opt.value());
}

tl::expected<void, ErrorCode> RealClient::initAll_internal(
    const std::string &protocol_, const std::string &device_name,
    size_t mount_segment_size) {
    if (client_) {
        LOG(ERROR) << "Client is already initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    uint64_t buffer_allocator_size = 1024 * 1024 * 1024;
    return setup_internal("localhost:12345", "127.0.0.1:2379",
                          mount_segment_size, buffer_allocator_size, protocol_,
                          device_name);
}

int RealClient::initAll(const std::string &protocol_,
                        const std::string &device_name,
                        size_t mount_segment_size) {
    return to_py_ret(
        initAll_internal(protocol_, device_name, mount_segment_size));
}

tl::expected<void, ErrorCode> RealClient::tearDownAll_internal() {
    // Ensure cleanup executes once across destructor/close/signal paths
    bool expected = false;
    if (!closed_.compare_exchange_strong(expected, true,
                                         std::memory_order_acq_rel)) {
        return {};
    }

    stop_ipc_server();
    stop_dummy_client_monitor();
    stop_http_server();

    if (!client_) {
        // Not initialized or already cleaned; treat as success for idempotence
        return {};
    }
    if (client_buffer_allocator_ && client_buffer_allocator_->size() > 0 &&
        protocol != "cxl") {
        auto unregister_result = client_->unregisterLocalMemory(
            client_buffer_allocator_->getBase(), true);
        if (!unregister_result) {
            LOG(WARNING)
                << "Failed to unregister client local buffer on tear down: "
                << toString(unregister_result.error());
        }
        std::unique_lock<std::shared_mutex> lock(registered_buffer_mutex_);
        local_buffer_region_.reset();
    }

    // Reset all resources. The identity file stops being rewritten first,
    // under its mutex, so a rewrite in progress finishes before client_ goes
    // and none starts after. FileStorage outlives this object (a member of
    // the base), so its heartbeat stops calling back into it first.
    offload_service_ready_.store(false, std::memory_order_release);
    ssd_identity_writable_.store(false, std::memory_order_release);
    if (file_storage_) {
        file_storage_->SetRegistrationStateListener(nullptr);
    }
    {
        std::lock_guard<std::mutex> identity_lock(ssd_identity_mutex_);
        ssd_directory_lock_.reset();
    }
    client_.reset();
    ReleaseAllMountedSegmentRecords();
    ReleaseAllAllocatedSegmentRecords();
    client_buffer_allocator_.reset();
    port_binder_.reset();
    const bool setup_segments_safe_to_free = ReleasePinnedRegionsForFree(
        setup_segment_pinned_regions_, "Store setup segment");
    if (!setup_segments_safe_to_free || setup_segment_memory_must_leak_) {
        for (auto &ptr : hugepage_segment_ptrs_) ptr.release();
        for (auto &ptr : segment_ptrs_) ptr.release();
        setup_segment_memory_must_leak_ = false;
    }
    hugepage_segment_ptrs_.clear();
    segment_ptrs_.clear();
    ub_segment_ptrs_.clear();
#ifdef USE_VRAM_SEGMENT
    vram_segment_ptrs_.clear();
#endif
#if defined(USE_SUNRISE)
    sunrise_segment_ptrs_.clear();
#endif
    local_hostname = "";
    device_name = "";
    protocol = "";
    std::unique_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto shm_it = shm_contexts_.begin();
    while (shm_it != shm_contexts_.end()) {
        auto &context = shm_it->second;
        context.client_buffer_allocator.reset();

        // Iterate over all mapped_shms to unmap them
        for (auto &seg : context.mapped_shms) {
            if (seg.shm_buffer == nullptr) {
                continue;
            }
            if (seg.is_ascend) {
                teardown_ascend_shm_buffer(seg);
            } else if (munmap(seg.shm_buffer, seg.shm_size) != 0) {
                LOG(ERROR) << "Failed to unmap shm: " << seg.shm_name
                           << ", error: " << strerror(errno);
            }
            seg.shm_buffer = nullptr;
        }
        context.mapped_shms.clear();

        shm_it = shm_contexts_.erase(shm_it);
    }
    return {};
}

int RealClient::tearDownAll() { return to_py_ret(tearDownAll_internal()); }

int RealClient::mountSegment(const std::string &path, size_t offset,
                             size_t size, const std::string &protocol,
                             const std::string &location,
                             std::vector<std::string> &out_segment_ids) {
    if (!client_) {
        LOG(ERROR) << "Client not initialized";
        return -1;
    }

    size_t page_size = sysconf(_SC_PAGESIZE);

    int fd = open(path.c_str(), O_RDWR);
    if (fd < 0) {
        LOG(ERROR) << "open failed for " << path << ": " << strerror(errno);
        return -1;
    }

    struct stat st;
    if (fstat(fd, &st) != 0) {
        LOG(ERROR) << "fstat failed for " << path << ": " << strerror(errno);
        close(fd);
        return -1;
    }

    if (offset > (size_t)st.st_size || size > (size_t)st.st_size - offset) {
        LOG(ERROR) << "requested range [offset=" << offset << ", size=" << size
                   << "] exceeds file size " << st.st_size;
        close(fd);
        return -1;
    }

    if (offset % page_size != 0) {
        LOG(ERROR) << "offset " << offset
                   << " is not page-aligned (page_size=" << page_size << ")";
        close(fd);
        return -1;
    }

    const auto split_limit = GetTransportRegistrationLimit(protocol);
    size_t remaining = size;
    size_t current_offset = offset;
    std::vector<std::string> mounted_ids;
    std::vector<MountedSegmentRecord> mounted_records;

    while (remaining > 0) {
        size_t chunk_size =
            GetNextSegmentSize(remaining, split_limit, page_size);
        if (chunk_size == 0) break;

        void *ptr = mmap(nullptr, chunk_size, PROT_READ | PROT_WRITE,
                         MAP_SHARED, fd, current_offset);
        if (ptr == MAP_FAILED) {
            LOG(ERROR) << "mmap failed for " << path << ": " << strerror(errno);
            break;
        }

        auto result =
            client_->MountSegmentAndGetId(ptr, chunk_size, protocol, location);
        if (!result.has_value()) {
            LOG(ERROR) << "MountSegmentAndGetId failed";
            munmap(ptr, chunk_size);
            break;
        }

        std::string segment_id = UuidToString(result.value());
        mounted_ids.push_back(segment_id);
        mounted_records.push_back({ptr, chunk_size, path});

        remaining -= chunk_size;
        current_offset += chunk_size;
    }

    close(fd);

    // If not all chunks were mounted, roll back successfully mounted ones
    if (remaining > 0) {
        for (size_t i = 0; i < mounted_ids.size(); ++i) {
            UUID id;
            if (StringToUuid(mounted_ids[i], id)) {
                client_->UnmountSegmentById(id);
            }
            if (mounted_records[i].mmap_base) {
                munmap(mounted_records[i].mmap_base, mounted_records[i].size);
            }
        }
        out_segment_ids.clear();
        return -1;
    }

    {
        std::lock_guard<std::mutex> lock(mounted_segment_records_mutex_);
        for (size_t i = 0; i < mounted_ids.size(); ++i) {
            mounted_segment_records_[mounted_ids[i]] = mounted_records[i];
        }
    }
    out_segment_ids = std::move(mounted_ids);
    RefreshSsdDirectoryIdentity();
    return 0;
}

void RealClient::ReleaseMountedSegmentRecord(const std::string &segment_id) {
    MountedSegmentRecord record;
    bool found = false;
    {
        std::lock_guard<std::mutex> lock(mounted_segment_records_mutex_);
        auto it = mounted_segment_records_.find(segment_id);
        if (it != mounted_segment_records_.end()) {
            record = it->second;
            mounted_segment_records_.erase(it);
            found = true;
        }
    }
    if (found && record.mmap_base) {
        munmap(record.mmap_base, record.size);
    }
}

void RealClient::ReleaseAllMountedSegmentRecords() {
    std::vector<MountedSegmentRecord> records;
    {
        std::lock_guard<std::mutex> lock(mounted_segment_records_mutex_);
        records.reserve(mounted_segment_records_.size());
        for (auto &entry : mounted_segment_records_) {
            records.push_back(entry.second);
        }
        mounted_segment_records_.clear();
    }
    for (auto &record : records) {
        if (record.mmap_base) {
            munmap(record.mmap_base, record.size);
        }
    }
}

void RealClient::FreeAllocatedStoreSegment(AllocatedSegmentRecord &record) {
    if (record.base && ReleasePinnedRegionForFree(record.pinned_region,
                                                  "allocated Store segment")) {
        free_memory(record.protocol, record.base);
    }
}

void RealClient::ReleaseAllocatedSegmentRecord(const std::string &segment_id) {
    AllocatedSegmentRecord record;
    bool found = false;
    {
        std::lock_guard<std::mutex> lock(allocated_segment_records_mutex_);
        auto it = allocated_segment_records_.find(segment_id);
        if (it != allocated_segment_records_.end()) {
            record = it->second;
            allocated_segment_records_.erase(it);
            found = true;
        }
    }
    if (found && record.base) {
        FreeAllocatedStoreSegment(record);
    }
}

void RealClient::ReleaseAllAllocatedSegmentRecords() {
    std::unordered_map<std::string, AllocatedSegmentRecord> records;
    {
        std::lock_guard<std::mutex> lock(allocated_segment_records_mutex_);
        records.swap(allocated_segment_records_);
    }
    for (auto &entry : records) {
        FreeAllocatedStoreSegment(entry.second);
    }
}

int RealClient::unmountSegment(const std::vector<std::string> &segment_ids,
                               uint64_t grace_period_seconds) {
    if (!client_) {
        LOG(ERROR) << "Client not initialized";
        return -1;
    }

    uint64_t grace_period_ms = grace_period_seconds * 1000;
    int first_error = 0;
    struct SegmentToUnmount {
        std::string segment_id;
        UUID id;
    };
    std::vector<SegmentToUnmount> to_unmount;
    std::vector<std::pair<std::string, MountedSegmentRecord>> to_cleanup;
    {
        std::lock_guard<std::mutex> lock(mounted_segment_records_mutex_);
        for (const auto &segment_id : segment_ids) {
            UUID id;
            if (!StringToUuid(segment_id, id)) {
                LOG(ERROR) << "Invalid segment_id: " << segment_id;
                if (first_error == 0) first_error = -1;
                continue;
            }

            auto it = mounted_segment_records_.find(segment_id);
            if (it == mounted_segment_records_.end()) {
                LOG(ERROR) << "segment_id not found in mounted records: "
                           << segment_id;
                if (first_error == 0) first_error = -1;
                continue;
            }

            to_unmount.push_back({segment_id, id});
        }
    }

    for (auto &entry : to_unmount) {
        std::function<void(const UUID &)> cleanup_callback;
        if (grace_period_ms != 0) {
            cleanup_callback = [this](const UUID &cleanup_id) {
                ReleaseMountedSegmentRecord(UuidToString(cleanup_id));
            };
        }
        auto result = client_->UnmountSegmentById(entry.id, grace_period_ms,
                                                  std::move(cleanup_callback));
        if (!result.has_value()) {
            LOG(ERROR) << "UnmountSegmentById failed for " << entry.segment_id;
            if (first_error == 0) {
                first_error = static_cast<int>(result.error());
            }
            continue;  // Don't release local resources on failure
        }

        // For immediate unmount, clean up local mmap/fd right away.
        // For graceful unmount, local mmap/fd is kept until the segment
        // is actually removed or the client destructor runs.
        if (grace_period_ms == 0) {
            std::lock_guard<std::mutex> lock(mounted_segment_records_mutex_);
            auto it = mounted_segment_records_.find(entry.segment_id);
            if (it != mounted_segment_records_.end()) {
                to_cleanup.emplace_back(entry.segment_id, it->second);
                mounted_segment_records_.erase(it);
            }
        }
    }

    for (auto &p : to_cleanup) {
        if (p.second.mmap_base) {
            munmap(p.second.mmap_base, p.second.size);
        }
    }

    RefreshSsdDirectoryIdentity();
    return first_error;
}

int RealClient::allocateAndMountSegment(
    size_t size, const std::string &protocol, const std::string &location,
    std::vector<std::string> &out_segment_ids, size_t *out_allocated_size) {
    if (!client_) {
        LOG(ERROR) << "Client not initialized";
        return -1;
    }

    if (size == 0) {
        LOG(ERROR) << "size is 0";
        return -1;
    }

    const size_t slab_size = facebook::cachelib::Slab::kSize;
    // Check overflow before aligning up to slab_size
    if (size > std::numeric_limits<size_t>::max() - (slab_size - 1)) {
        LOG(ERROR) << "size " << size
                   << " overflows when aligning to slab_size";
        return -1;
    }
    // Round up total size to slab_size multiple
    size_t aligned_total_size =
        ((size + slab_size - 1) / slab_size) * slab_size;
    const auto split_limit = GetTransportRegistrationLimit(protocol);
    size_t remaining = aligned_total_size;
    std::vector<std::string> mounted_ids;
    std::vector<AllocatedSegmentRecord> allocated_records;

    while (remaining > 0) {
        size_t chunk_size =
            GetNextSegmentSize(remaining, split_limit, slab_size);
        if (chunk_size == 0) break;

        void *ptr = allocate_buffer_allocator_memory(chunk_size, protocol);
        if (!ptr) {
            LOG(ERROR) << "allocate_buffer_allocator_memory failed for size "
                       << chunk_size;
            break;
        }

        auto pinned_region =
            TryPinStoreSegment(ptr, chunk_size, protocol, "allocated");
        auto result =
            client_->MountSegmentAndGetId(ptr, chunk_size, protocol, location);
        if (!result.has_value()) {
            LOG(ERROR) << "MountSegmentAndGetId failed";
            if (ReleasePinnedRegionForFree(pinned_region,
                                           "allocated Store segment")) {
                free_memory(protocol, ptr);
            }
            break;
        }

        std::string segment_id = UuidToString(result.value());
        mounted_ids.push_back(segment_id);
        allocated_records.push_back(
            {ptr, chunk_size, protocol, std::move(pinned_region)});

        remaining -= chunk_size;
    }

    if (remaining > 0) {
        for (size_t i = 0; i < mounted_ids.size(); ++i) {
            UUID id;
            if (StringToUuid(mounted_ids[i], id)) {
                client_->UnmountSegmentById(id);
            }
            if (allocated_records[i].base) {
                FreeAllocatedStoreSegment(allocated_records[i]);
            }
        }
        out_segment_ids.clear();
        return -1;
    }

    {
        std::lock_guard<std::mutex> lock(allocated_segment_records_mutex_);
        for (size_t i = 0; i < mounted_ids.size(); ++i) {
            allocated_segment_records_[mounted_ids[i]] = allocated_records[i];
        }
    }
    if (out_allocated_size) {
        *out_allocated_size = aligned_total_size;
    }
    out_segment_ids = std::move(mounted_ids);
    RefreshSsdDirectoryIdentity();
    return 0;
}

int RealClient::unmountAndFreeSegment(
    const std::vector<std::string> &segment_ids,
    uint64_t grace_period_seconds) {
    if (!client_) {
        LOG(ERROR) << "Client not initialized";
        return -1;
    }

    uint64_t grace_period_ms = grace_period_seconds * 1000;
    int first_error = 0;
    struct SegmentToUnmount {
        std::string segment_id;
        UUID id;
    };
    std::vector<SegmentToUnmount> to_unmount;
    std::vector<std::pair<std::string, AllocatedSegmentRecord>> to_cleanup;
    {
        std::lock_guard<std::mutex> lock(allocated_segment_records_mutex_);
        for (const auto &segment_id : segment_ids) {
            UUID id;
            if (!StringToUuid(segment_id, id)) {
                LOG(ERROR) << "Invalid segment_id: " << segment_id;
                if (first_error == 0) first_error = -1;
                continue;
            }

            auto it = allocated_segment_records_.find(segment_id);
            if (it == allocated_segment_records_.end()) {
                LOG(ERROR) << "segment_id not found in allocated records: "
                           << segment_id;
                if (first_error == 0) first_error = -1;
                continue;
            }

            to_unmount.push_back({segment_id, id});
        }
    }

    for (auto &entry : to_unmount) {
        std::function<void(const UUID &)> cleanup_callback;
        if (grace_period_ms != 0) {
            cleanup_callback = [this](const UUID &cleanup_id) {
                ReleaseAllocatedSegmentRecord(UuidToString(cleanup_id));
            };
        }
        auto result = client_->UnmountSegmentById(entry.id, grace_period_ms,
                                                  std::move(cleanup_callback));
        if (!result.has_value()) {
            LOG(ERROR) << "UnmountSegmentById failed for " << entry.segment_id;
            if (first_error == 0) {
                first_error = static_cast<int>(result.error());
            }
            continue;  // Don't release local resources on failure
        }

        if (grace_period_ms == 0) {
            std::lock_guard<std::mutex> lock(allocated_segment_records_mutex_);
            auto it = allocated_segment_records_.find(entry.segment_id);
            if (it != allocated_segment_records_.end()) {
                to_cleanup.emplace_back(entry.segment_id, it->second);
                allocated_segment_records_.erase(it);
            }
        }
    }

    for (auto &p : to_cleanup) {
        FreeAllocatedStoreSegment(p.second);
    }

    RefreshSsdDirectoryIdentity();
    return first_error;
}

int RealClient::drainLocalDiskSegment(uint64_t grace_period_seconds) {
    if (!client_) {
        LOG(ERROR) << "Client not initialized";
        return -1;
    }
    if (!file_storage_) {
        LOG(WARNING) << "action=drain_local_disk_segment, "
                        "warn=ssd_offload_not_enabled";
        return 0;
    }
    auto result =
        file_storage_->DrainLocalDiskSegment(grace_period_seconds * 1000);
    return result ? 0 : -1;
}

int RealClient::health_check() {
    if (closed_.load()) return HC_NOT_INITIALIZED;
    if (!client_) return HC_NOT_INITIALIZED;
    if (!client_->is_ping_healthy()) return HC_MASTER_UNREACHABLE;
    return HC_HEALTHY;
}

int RealClient::start_http_server(int port) {
    using namespace coro_http;

    if (http_server_) {
        LOG(WARNING) << "Client HTTP server is already running";
        return 0;
    }

    http_server_ = std::make_unique<coro_http_server>(/*thread_num=*/1, port);

    http_server_->set_http_handler<GET>(
        "/health", [this](coro_http_request &req, coro_http_response &resp) {
            int code = health_check();
            std::string status_str;
            switch (code) {
                case HC_HEALTHY:
                    status_str = "healthy";
                    break;
                case HC_NOT_INITIALIZED:
                    status_str = "not_initialized";
                    break;
                case HC_MASTER_UNREACHABLE:
                    status_str = "master_unreachable";
                    break;
                default:
                    status_str = "unknown";
                    break;
            }
            std::string body = "{\"status\":\"" + status_str +
                               "\",\"code\":" + std::to_string(code) + "}";
            resp.add_header("Content-Type", "application/json");
            auto http_status = (code == HC_HEALTHY)
                                   ? status_type::ok
                                   : status_type::service_unavailable;
            resp.set_status_and_content(http_status, std::move(body));
        });

    http_server_->set_http_handler<GET>(
        "/metrics", [this](coro_http_request &req, coro_http_response &resp) {
            if (!client_) {
                resp.set_status_and_content(status_type::service_unavailable,
                                            "client not initialized");
                return;
            }
            auto result = client_->SerializeMetrics();
            if (!result) {
                resp.set_status_and_content(status_type::service_unavailable,
                                            "metrics not available");
                return;
            }
            resp.add_header("Content-Type", "text/plain; version=0.0.4");
            resp.set_status_and_content(status_type::ok, std::move(*result));
        });

    http_server_->set_http_handler<GET>(
        "/metrics/summary",
        [this](coro_http_request &req, coro_http_response &resp) {
            if (!client_) {
                resp.set_status_and_content(status_type::service_unavailable,
                                            "client not initialized");
                return;
            }
            auto result = client_->GetSummaryMetrics();
            if (!result) {
                resp.set_status_and_content(status_type::service_unavailable,
                                            "metrics not available");
                return;
            }
            resp.add_header("Content-Type", "text/plain");
            resp.set_status_and_content(status_type::ok, std::move(*result));
        });

    auto ec = http_server_->async_start();
    if (ec.hasResult()) {
        LOG(WARNING) << "Failed to start HTTP server on port " << port;
        http_server_.reset();
        return -1;
    }
    LOG(INFO) << "Client HTTP server started on port " << port;
    return 0;
}

void RealClient::stop_http_server() {
    if (http_server_) {
        http_server_->stop();
        http_server_.reset();
        LOG(INFO) << "Client HTTP server stopped";
    }
}

tl::expected<void, ErrorCode> RealClient::put_internal(
    const std::string &key, std::span<const char> value,
    const ReplicateConfig &config,
    const std::shared_ptr<ClientBufferAllocator> &client_buffer_allocator) {
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_buffer_allocator) {
        LOG(ERROR) << "Client buffer allocator is not provided";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto alloc_result = client_buffer_allocator->allocate(value.size_bytes());
    if (!alloc_result) {
        LOG(ERROR) << "Failed to allocate buffer for put operation, key: "
                   << key << ", value size: " << value.size();
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &buffer_handle = *alloc_result;
    auto scatter_result = gather_maybe_device_to_host(
        buffer_handle.ptr(), value.data(), value.size_bytes(), "put:" + key);
    if (!scatter_result) {
        return tl::unexpected(scatter_result.error());
    }

    std::vector<Slice> slices = split_into_slices(buffer_handle);

    auto put_result = client_->Put(key, slices, config);
    if (!put_result) {
        return tl::unexpected(put_result.error());
    }

    return {};
}

tl::expected<void, ErrorCode> RealClient::put_dummy_helper(
    const std::string &key, std::span<const char> value,
    const ReplicateConfig &config, const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &context = it->second;

    return put_internal(key, value, config, context.client_buffer_allocator);
}

int RealClient::put(const std::string &key, std::span<const char> value,
                    const ReplicateConfig &config) {
    auto result = execute_timed_operation<tl::expected<void, ErrorCode>>(
        [&]() {
            return put_internal(key, value, config, client_buffer_allocator_);
        },
        [](const auto &ret) { return ret.has_value(); },
        [&](uint64_t latency_us, const auto &) {
            client_->ObserveTransferOperation(TransferOperationKind::kWrite,
                                              "put", value.size_bytes(),
                                              latency_us);
        });
    return to_py_ret(result);
}

tl::expected<void, ErrorCode> RealClient::put_batch_internal(
    const std::vector<std::string> &keys,
    const std::vector<std::span<const char>> &values,
    const ReplicateConfig &config,
    const std::shared_ptr<ClientBufferAllocator> &client_buffer_allocator) {
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (keys.size() != values.size()) {
        LOG(ERROR) << "Key and value size mismatch";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_buffer_allocator) {
        LOG(ERROR) << "Client buffer allocator is not provided";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::vector<BufferHandle> buffer_handles;
    std::unordered_map<std::string, std::vector<Slice>> batched_slices;
    batched_slices.reserve(keys.size());

    for (size_t i = 0; i < keys.size(); ++i) {
        auto &key = keys[i];
        auto &value = values[i];
        auto alloc_result =
            client_buffer_allocator->allocate(value.size_bytes());
        if (!alloc_result) {
            LOG(ERROR)
                << "Failed to allocate buffer for put_batch operation, key: "
                << key << ", value size: " << value.size();
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        auto &buffer_handle = *alloc_result;
        auto scatter_result =
            gather_maybe_device_to_host(buffer_handle.ptr(), value.data(),
                                        value.size_bytes(), "put_batch:" + key);
        if (!scatter_result) {
            return tl::unexpected(scatter_result.error());
        }
        auto slices = split_into_slices(buffer_handle);
        buffer_handles.emplace_back(std::move(*alloc_result));
        batched_slices.emplace(key, std::move(slices));
    }

    // Convert unordered_map to vector format expected by BatchPut
    std::vector<std::vector<mooncake::Slice>> ordered_batched_slices;
    ordered_batched_slices.reserve(keys.size());
    for (const auto &key : keys) {
        auto it = batched_slices.find(key);
        if (it != batched_slices.end()) {
            ordered_batched_slices.emplace_back(it->second);
        } else {
            LOG(ERROR) << "Missing slices for key: " << key;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
    }

    auto results = client_->BatchPut(keys, ordered_batched_slices, config);

    // Check if any operations failed
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i]) {
            return tl::unexpected(results[i].error());
        }
    }
    return {};
}

tl::expected<void, ErrorCode> RealClient::put_batch_dummy_helper(
    const std::vector<std::string> &keys,
    const std::vector<std::span<const char>> &values,
    const ReplicateConfig &config, const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &context = it->second;

    return put_batch_internal(keys, values, config,
                              context.client_buffer_allocator);
}

int RealClient::put_batch(const std::vector<std::string> &keys,
                          const std::vector<std::span<const char>> &values,
                          const ReplicateConfig &config) {
    auto result = execute_timed_operation<tl::expected<void, ErrorCode>>(
        [&]() {
            return put_batch_internal(keys, values, config,
                                      client_buffer_allocator_);
        },
        [](const auto &ret) { return ret.has_value(); },
        [&](uint64_t latency_us, const auto &) {
            client_->ObserveTransferOperation(
                TransferOperationKind::kWrite, "put_batch",
                sum_value_sizes(values), latency_us);
        });
    return to_py_ret(result);
}

tl::expected<void, ErrorCode> RealClient::put_parts_internal(
    const std::string &key, const std::vector<std::span<const char>> &values,
    const ReplicateConfig &config,
    const std::shared_ptr<ClientBufferAllocator> &client_buffer_allocator) {
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_buffer_allocator) {
        LOG(ERROR) << "Client buffer allocator is not provided";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Calculate total size needed
    size_t total_size = 0;
    for (const auto &value : values) {
        total_size += value.size_bytes();
    }

    if (total_size == 0) {
        LOG(WARNING) << "Attempting to put empty data for key: " << key;
        return {};
    }

    // Allocate buffer using the new allocator
    auto alloc_result = client_buffer_allocator->allocate(total_size);
    if (!alloc_result) {
        LOG(ERROR) << "Failed to allocate buffer for put_parts operation, key: "
                   << key << ", total size: " << total_size;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto &buffer_handle = *alloc_result;

    // Copy all parts into the contiguous buffer
    size_t offset = 0;
    for (const auto &value : values) {
        auto scatter_result = gather_maybe_device_to_host(
            static_cast<char *>(buffer_handle.ptr()) + offset, value.data(),
            value.size_bytes(), "put_multi_value");
        if (!scatter_result) {
            return tl::unexpected(scatter_result.error());
        }
        offset += value.size_bytes();
    }

    // Split into slices
    std::vector<Slice> slices = split_into_slices(buffer_handle);

    // Perform the put operation - buffer_handle will be automatically released
    auto put_result = client_->Put(key, slices, config);
    if (!put_result) {
        LOG(ERROR) << "Put operation failed with error: "
                   << toString(put_result.error());
        return tl::unexpected(put_result.error());
    }

    return {};
}

tl::expected<void, ErrorCode> RealClient::put_parts_dummy_helper(
    const std::string &key, std::vector<std::span<const char>> values,
    const ReplicateConfig &config, const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &context = it->second;

    return put_parts_internal(key, values, config,
                              context.client_buffer_allocator);
}

int RealClient::put_parts(const std::string &key,
                          std::vector<std::span<const char>> values,
                          const ReplicateConfig &config) {
    auto result = execute_timed_operation<tl::expected<void, ErrorCode>>(
        [&]() {
            return put_parts_internal(key, values, config,
                                      client_buffer_allocator_);
        },
        [](const auto &ret) { return ret.has_value(); },
        [&](uint64_t latency_us, const auto &) {
            client_->ObserveTransferOperation(
                TransferOperationKind::kWrite, "put_parts",
                sum_value_sizes(values), latency_us);
        });
    return to_py_ret(result);
}

tl::expected<void, ErrorCode> RealClient::remove_internal(
    const std::string &key, bool force) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto remove_result = client_->Remove(key, force);
    if (!remove_result) {
        return tl::unexpected(remove_result.error());
    }
    return {};
}

int RealClient::remove(const std::string &key, bool force) {
    return to_py_ret(remove_internal(key, force));
}

tl::expected<long, ErrorCode> RealClient::removeByRegex_internal(
    const std::string &str, bool force) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return client_->RemoveByRegex(str, force);
}

long RealClient::removeByRegex(const std::string &str, bool force) {
    return to_py_ret(removeByRegex_internal(str, force));
}

tl::expected<int64_t, ErrorCode> RealClient::removeAll_internal(bool force) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return client_->RemoveAll(force);
}

long RealClient::removeAll(bool force) {
    return to_py_ret(removeAll_internal(force));
}

std::vector<tl::expected<void, ErrorCode>> RealClient::batchRemove_internal(
    const std::vector<std::string> &keys, bool force) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    return client_->BatchRemove(keys, force);
}

std::vector<int> RealClient::batchRemove(const std::vector<std::string> &keys,
                                         bool force) {
    auto results = batchRemove_internal(keys, force);
    std::vector<int> ret;
    ret.reserve(results.size());

    for (const auto &item : results) {
        if (item.has_value()) {
            ret.push_back(0);
        } else {
            ret.push_back(toInt(item.error()));
        }
    }
    return ret;
}

tl::expected<bool, ErrorCode> RealClient::isExist_internal(
    const std::string &key) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return client_->IsExist(key);
}

int RealClient::isExist(const std::string &key) {
    auto result = isExist_internal(key);

    if (result.has_value()) {
        return *result ? 1 : 0;  // 1 if exists, 0 if not
    } else {
        return toInt(result.error());
    }
}

std::vector<int> RealClient::batchIsExist(
    const std::vector<std::string> &keys) {
    auto internal_results = batchIsExist_internal(keys);
    std::vector<int> results;
    results.reserve(internal_results.size());

    for (const auto &result : internal_results) {
        if (result.has_value()) {
            results.push_back(result.value() ? 1 : 0);  // 1 if exists, 0 if not
        } else {
            results.push_back(toInt(result.error()));
        }
    }

    return results;
}

tl::expected<int64_t, ErrorCode> RealClient::getSize_internal(
    const std::string &key) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto query_result = client_->Query(key);

    if (!query_result) {
        return tl::unexpected(query_result.error());
    }

    const std::vector<Replica::Descriptor> &replica_list =
        query_result.value().replicas;

    // Calculate total size from all replicas' handles
    int64_t total_size = 0;
    if (!replica_list.empty()) {
        auto &replica = replica_list[0];
        total_size = calculate_total_size(replica);
    } else {
        LOG(ERROR) << "Internal error: replica_list is empty";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);  // Internal error
    }

    return total_size;
}

int64_t RealClient::getSize(const std::string &key) {
    return to_py_ret(getSize_internal(key));
}

tl::expected<void, ErrorCode> RealClient::map_shm_internal(
    int fd, uint64_t dummy_base_addr, size_t shm_size, bool is_local_buffer,
    const UUID &client_id) {
    return map_shm_internal_with_device(fd, dummy_base_addr, shm_size,
                                        is_local_buffer,
                                        kInvalidPhysicalDeviceId, client_id);
}

tl::expected<void, ErrorCode> RealClient::map_shm_internal_with_device(
    int fd, uint64_t dummy_base_addr, size_t shm_size, bool is_local_buffer,
    int32_t physical_device_id, const UUID &client_id) {
    std::stringstream addr_stream;
    addr_stream << "0x" << std::hex << dummy_base_addr;

    std::string shm_name =
        std::string(MOONCAKE_SHM_NAME) + "_" + std::to_string(client_id.first) +
        "_" + std::to_string(client_id.second) + "_" + addr_stream.str();
    // Registering a host pool (~100 GB) with the RDMA NIC pins every page and
    // takes tens of seconds. It must not run under dummy_client_mutex_: ping()
    // and every other dummy-facing RPC take that mutex, so holding it here
    // stalled the dummies' heartbeats past their RPC timeout and live TTL; the
    // monitor then unmapped them and the L3 cache stayed unusable
    // (shm_not_mapped). Only the shm_contexts_ lookup/insert is locked.
    if (has_mapped_shm(client_id, static_cast<uintptr_t>(dummy_base_addr))) {
        LOG(INFO) << "Segment already mapped: " << shm_name;
        if (fd >= 0) close(fd);
        note_ipc_activity();
        return {};
    }

    // Queued and in-flight registrations hold off the dummy monitor (see
    // dummy_expiry_blocked); otherwise an unmap racing the publish below could
    // drop the new segment or leave it attached to a discarded context.
    RegistrationInFlight in_flight(this);

    if (fd < 0) {
        LOG(ERROR) << "Invalid file descriptor: " << fd;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

#ifdef USE_ASCEND_DIRECT
    auto context_result = set_context_if_needed(protocol, physical_device_id,
                                                "POSIX shm registration");
    if (!context_result) {
        close(fd);
        return context_result;
    }
#endif

    // Map shared memory from FD
    void *shm_buffer =
        mmap(nullptr, shm_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (shm_buffer == MAP_FAILED) {
        LOG(ERROR) << "Failed to map shared memory from fd: " << fd
                   << ", name: " << shm_name << ", error: " << strerror(errno);
        close(fd);
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    close(fd);  // Close FD after mapping

    MappedShm shm{};
    shm.shm_name = shm_name;
    shm.shm_buffer = shm_buffer;
    shm.shm_size = shm_size;
    shm.dummy_base_addr = static_cast<uintptr_t>(dummy_base_addr);
    shm.shm_addr_offset = reinterpret_cast<uintptr_t>(shm_buffer) -
                          reinterpret_cast<uintptr_t>(dummy_base_addr);
    shm.is_ascend =
        false;  // memfd/POSIX path; teardown differs from Ascend VMM/IPC
    shm.device_id = physical_device_id;

    if (shm_size > 0) {
        auto result = client_->RegisterLocalMemory(
            shm.shm_buffer, shm_size, kWildcardLocation,
            IsPipelinedRemoteReadEnabled(), true);
        if (!result.has_value()) {
            LOG(ERROR) << "Failed to register memory";
            munmap(shm_buffer, shm_size);
            return tl::unexpected(result.error());
        }
    }

    // Undo a registration that could not be published (lost a race or
    // conflicts with an existing local buffer). Runs without the mutex.
    auto release_unpublished = [&]() {
        if (shm_size > 0) {
            client_->unregisterLocalMemory(shm_buffer, true);
        }
        munmap(shm_buffer, shm_size);
    };

    {
        std::unique_lock<std::shared_mutex> lock(dummy_client_mutex_);
        auto &context = shm_contexts_[client_id];
        for (const auto &mapped : context.mapped_shms) {
            if (mapped.dummy_base_addr == shm.dummy_base_addr) {
                lock.unlock();
                LOG(INFO) << "Segment mapped concurrently, dropping duplicate: "
                          << shm_name;
                release_unpublished();
                return {};
            }
        }
        if (is_local_buffer) {
            if (context.client_buffer_allocator) {
                lock.unlock();
                LOG(ERROR) << "A local buffer is already mapped for this "
                              "client shared memory.";
                release_unpublished();
                return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
            }
            context.client_buffer_allocator = ClientBufferAllocator::create(
                shm_buffer, shm_size, this->protocol);
        }
        context.mapped_shms.push_back(std::move(shm));
    }

    LOG(INFO) << "Mapped new shared memory: " << shm_name
              << ", size: " << shm_size;
    return {};
}

bool RealClient::has_mapped_shm(const UUID &client_id,
                                uintptr_t dummy_base_addr) const {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) return false;
    for (const auto &shm : it->second.mapped_shms) {
        if (shm.dummy_base_addr == dummy_base_addr) return true;
    }
    return false;
}

RealClient::RegistrationInFlight::RegistrationInFlight(RealClient *owner)
    : owner_(owner) {
    std::lock_guard<std::mutex> lock(owner_->dummy_activity_mutex_);
    ++owner_->registrations_in_flight_;
    owner_->last_ipc_activity_ = std::chrono::steady_clock::now();
}

RealClient::RegistrationInFlight::~RegistrationInFlight() {
    std::lock_guard<std::mutex> lock(owner_->dummy_activity_mutex_);
    --owner_->registrations_in_flight_;
    owner_->last_ipc_activity_ = std::chrono::steady_clock::now();
}

void RealClient::note_ipc_activity() {
    std::lock_guard<std::mutex> lock(dummy_activity_mutex_);
    last_ipc_activity_ = std::chrono::steady_clock::now();
}

void RealClient::note_dummy_ping(const UUID &client_id) {
    std::lock_guard<std::mutex> lock(dummy_activity_mutex_);
    last_dummy_ping_[client_id] = std::chrono::steady_clock::now();
}

bool RealClient::dummy_expiry_blocked(const UUID &client_id) const {
    // Registrations are served one at a time on the IPC thread and a large
    // host pool takes tens of seconds, so a live dummy that is re-registering
    // (and therefore not pinging) can wait in the IPC queue well past its TTL.
    // Queued requests are invisible here, so no dummy is expired while any
    // registration is in flight or within one TTL of the last IPC activity.
    const auto now = std::chrono::steady_clock::now();
    const auto ttl = std::chrono::seconds(dummy_client_live_ttl_sec_);
    std::lock_guard<std::mutex> lock(dummy_activity_mutex_);
    if (registrations_in_flight_ > 0) return true;
    if (now - last_ipc_activity_ < ttl) return true;
    auto it = last_dummy_ping_.find(client_id);
    return it != last_dummy_ping_.end() && now - it->second < ttl;
}

bool RealClient::expire_dummy_client(const UUID &client_id) {
    ShmContext context;
    {
        std::unique_lock<std::shared_mutex> lock(dummy_client_mutex_);
        // Re-check under the lock that publishes segments: a registration or
        // ping that started after the monitor picked this client cancels it.
        if (dummy_expiry_blocked(client_id)) return false;
        {
            std::lock_guard<std::mutex> activity(dummy_activity_mutex_);
            last_dummy_ping_.erase(client_id);
        }
        auto it = shm_contexts_.find(client_id);
        if (it == shm_contexts_.end()) {
            LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
            return true;
        }
        context = std::move(it->second);
        shm_contexts_.erase(it);
    }
    release_shm_context(context);
    return true;
}

bool RealClient::release_shm_context(ShmContext &context) {
    // Runs without dummy_client_mutex_: unpinning a ~100 GB region is as slow
    // as registering it.
    context.client_buffer_allocator.reset();
    bool unregister_failed = false;
    for (auto &shm : context.mapped_shms) {
        if (shm.shm_buffer) {
            auto rc = client_->unregisterLocalMemory(shm.shm_buffer, true);
            if (!rc) {
                LOG(ERROR) << "Failed to unregister memory: " << shm.shm_name;
                unregister_failed = true;
            }
            munmap(shm.shm_buffer, shm.shm_size);
            shm.shm_buffer = nullptr;
        }
    }
    context.mapped_shms.clear();
    return !unregister_failed;
}

tl::expected<void, ErrorCode> RealClient::unmap_shm_internal(
    const UUID &client_id) {
    ShmContext context;
    {
        std::unique_lock<std::shared_mutex> lock(dummy_client_mutex_);
        auto it = shm_contexts_.find(client_id);
        if (it == shm_contexts_.end()) {
            LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        context = std::move(it->second);
        shm_contexts_.erase(it);
    }
    if (!release_shm_context(context)) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return {};
}

tl::expected<void, ErrorCode> RealClient::ascend_shm_internal(
    uint64_t dummy_base_addr, size_t vmm_size, bool is_local_buffer,
    const std::string &shareable_handle_bytes, int32_t device_id,
    const UUID &client_id) {
#ifdef USE_ASCEND_DIRECT
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (shareable_handle_bytes.size() != sizeof(aclrtMemFabricHandle)) {
        LOG(ERROR) << "Invalid fabric handle bytes size: "
                   << shareable_handle_bytes.size();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::unique_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto &context = shm_contexts_[client_id];
    for (const auto &region : context.mapped_shms) {
        if (region.dummy_base_addr == static_cast<uintptr_t>(dummy_base_addr)) {
            LOG(INFO) << "VMM region already mapped for dummy address";
            return {};
        }
    }

    if (!ContextManager::getInstance().setCurrentContextByPhysicalId(
            device_id)) {
        LOG(ERROR) << "Failed to set current context for physical device "
                   << device_id;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    aclrtMemFabricHandle export_handle = {};
    memcpy(&export_handle, shareable_handle_bytes.data(),
           sizeof(export_handle));
    aclrtDrvMemHandle imported_handle = nullptr;
    if (!checkAcl(aclrtMemImportFromShareableHandleV2(
                      &export_handle, ACL_MEM_SHARE_HANDLE_TYPE_FABRIC,
                      ACL_RT_VMM_EXPORT_FLAG_DEFAULT, &imported_handle),
                  "Failed to import shareable handle")) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    void *mapped_va = nullptr;
    if (!checkAcl(aclrtReserveMemAddress(&mapped_va, vmm_size, 0, nullptr, 1),
                  "Failed to reserve VMM address")) {
        (void)aclrtFreePhysical(imported_handle);
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (!checkAcl(aclrtMapMem(mapped_va, vmm_size, 0, imported_handle, 0),
                  "Failed to map imported VMM handle")) {
        (void)aclrtReleaseMemAddress(mapped_va);
        (void)aclrtFreePhysical(imported_handle);
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    MappedShm region;
    region.shm_name = "vmm_" + std::to_string(client_id.first) + "_" +
                      std::to_string(client_id.second);
    region.shm_buffer = mapped_va;
    region.shm_size = vmm_size;
    region.dummy_base_addr = static_cast<uintptr_t>(dummy_base_addr);
    region.shm_addr_offset = reinterpret_cast<uintptr_t>(mapped_va) -
                             reinterpret_cast<uintptr_t>(dummy_base_addr);
    region.is_ascend = true;
    region.is_ipc = false;
    region.vmm_handle = reinterpret_cast<uint64_t>(imported_handle);
    region.device_id = device_id;

    if (is_local_buffer) {
        if (context.client_buffer_allocator) {
            (void)aclrtUnmapMem(mapped_va);
            (void)aclrtReleaseMemAddress(mapped_va);
            (void)aclrtFreePhysical(imported_handle);
            return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
        }
        context.client_buffer_allocator =
            ClientBufferAllocator::create(mapped_va, vmm_size, this->protocol);
    }
    context.mapped_shms.push_back(std::move(region));
#endif
    return {};
}

tl::expected<void, ErrorCode> RealClient::ascend_ipc_shm_internal(
    uint64_t dummy_base_addr, size_t mem_size, bool is_local_buffer,
    const std::string &ipc_key_bytes, int32_t device_id,
    const UUID &client_id) {
#ifdef USE_ASCEND_DIRECT
    constexpr size_t kIPCKeyLen = 65;
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (ipc_key_bytes.size() != kIPCKeyLen) {
        LOG(ERROR) << "Invalid IPC key size: " << ipc_key_bytes.size();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::unique_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto &context = shm_contexts_[client_id];
    for (const auto &region : context.mapped_shms) {
        if (region.dummy_base_addr == static_cast<uintptr_t>(dummy_base_addr)) {
            LOG(INFO) << "IPC region already mapped for dummy address";
            return {};
        }
    }

    if (!ContextManager::getInstance().setCurrentContextByPhysicalId(
            device_id)) {
        LOG(ERROR) << "Failed to set current context for physical device "
                   << device_id;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    void *mapped_va = nullptr;
    auto ret =
        aclrtIpcMemImportByKey(&mapped_va, ipc_key_bytes.data(),
                               ACL_RT_IPC_MEM_IMPORT_FLAG_ENABLE_PEER_ACCESS);
    if (ret != ACL_ERROR_NONE) {
        LOG(ERROR) << "aclrtIpcMemImportByKey failed, ret=" << ret
                   << ", errmsg: " << aclGetRecentErrMsg();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (!globalConfig().ascend_use_fabric_mem) {
        auto result = client_->RegisterLocalMemory(mapped_va, mem_size, "npu",
                                                   false, true);
        if (!result.has_value()) {
            LOG(ERROR) << "Failed to register memory";
            (void)aclrtIpcMemClose(ipc_key_bytes.data());
            return tl::unexpected(result.error());
        }
        LOG(INFO) << "RegisterLocalMemory for ipc shm, va:" << mapped_va;
    }

    MappedShm region;
    region.shm_name = "ipc_" + std::to_string(client_id.first) + "_" +
                      std::to_string(client_id.second);
    region.shm_buffer = mapped_va;
    region.shm_size = mem_size;
    region.dummy_base_addr = static_cast<uintptr_t>(dummy_base_addr);
    region.shm_addr_offset = reinterpret_cast<uintptr_t>(mapped_va) -
                             static_cast<uintptr_t>(dummy_base_addr);
    region.is_ascend = true;
    region.is_ipc = true;
    region.ipc_key_data = ipc_key_bytes;
    region.device_id = device_id;

    if (is_local_buffer) {
        if (context.client_buffer_allocator) {
            (void)aclrtIpcMemClose(ipc_key_bytes.data());
            return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
        }
        context.client_buffer_allocator =
            ClientBufferAllocator::create(mapped_va, mem_size, this->protocol);
    }

    context.mapped_shms.push_back(std::move(region));
    LOG(INFO) << "IPC memory mapped: dummy_addr=0x" << std::hex
              << dummy_base_addr << ", real_addr=" << mapped_va << std::dec
              << ", size=" << mem_size << ", device_id=" << device_id;
#endif
    return {};
}

void RealClient::teardown_ascend_shm_buffer(MappedShm &shm) {
#ifdef USE_ASCEND_DIRECT
    (void)ContextManager::getInstance().setCurrentContextByPhysicalId(
        shm.device_id);
    if (shm.shm_size > 0 && client_) {
        auto res = client_->unregisterLocalMemory(shm.shm_buffer, true);
        if (!res) {
            LOG(WARNING)
                << "Failed to unregister local memory for shared memory: "
                << shm.shm_name << ", error: " << toString(res.error());
        }
    }
    if (shm.is_ipc) {
        if (!shm.ipc_key_data.empty()) {
            (void)aclrtIpcMemClose(shm.ipc_key_data.data());
        }
        LOG(INFO) << "Free ipc mem suc.";
        shm.ipc_key_data.clear();
    } else {
        aclrtUnmapMem(shm.shm_buffer);
        aclrtReleaseMemAddress(shm.shm_buffer);
        if (shm.vmm_handle != 0) {
            aclrtFreePhysical(
                reinterpret_cast<aclrtDrvMemHandle>(shm.vmm_handle));
        }
        shm.vmm_handle = 0;
        LOG(INFO) << "Free vmm mem suc.";
    }
#endif
}

tl::expected<void, ErrorCode> RealClient::ascend_unmap_shm_internal(
    const UUID &client_id) {
    LOG(INFO) << "[ascend_unmap_shm] client_id=" << client_id
              << ", action=unmapping";
    std::unique_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        LOG(ERROR) << "[ascend_unmap_shm] client_id=" << client_id
                   << ", error=shm_not_mapped";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto &context = it->second;
    context.client_buffer_allocator.reset();

    // Move regions out before cleanup so failure paths cannot erase the map
    // entry while iterating (undefined behavior) or double-erase at the end.
    std::vector<MappedShm> shms = std::move(context.mapped_shms);
    context.mapped_shms.clear();

    for (auto &shm : shms) {
        if (!shm.shm_buffer) {
            continue;
        }
        if (shm.is_ascend) {
            teardown_ascend_shm_buffer(shm);
        } else {
#ifdef USE_ASCEND_DIRECT
            auto context_result = set_context_if_needed(protocol, shm.device_id,
                                                        "POSIX shm cleanup");
            if (!context_result) {
                LOG(WARNING) << "Skip unregisterLocalMemory for POSIX shm: "
                             << shm.shm_name
                             << ", error: " << toString(context_result.error());
            } else
#endif
                // Host POSIX shm mapped via map_shm_internal (memfd); not
                // Ascend VMM/IPC.
                if (shm.shm_size > 0 && client_) {
                    auto res =
                        client_->unregisterLocalMemory(shm.shm_buffer, true);
                    if (!res) {
                        LOG(WARNING) << "Failed to unregister local memory for "
                                        "POSIX shm: "
                                     << shm.shm_name
                                     << ", error: " << toString(res.error());
                    }
                }
            if (munmap(shm.shm_buffer, shm.shm_size) != 0) {
                LOG(ERROR) << "Failed to munmap POSIX shared memory: "
                           << shm.shm_name << ", error: " << strerror(errno);
            } else {
                LOG(INFO) << "Unmapped POSIX shared memory: " << shm.shm_name
                          << ", size: " << shm.shm_size;
            }
        }
    }
    shm_contexts_.erase(it);
    return {};
}

tl::expected<bool, ErrorCode> RealClient::is_shm_mapped_internal(
    uint64_t dummy_base_addr, const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto context_it = shm_contexts_.find(client_id);
    if (context_it == shm_contexts_.end()) {
        return false;
    }

    const auto target_addr = static_cast<uintptr_t>(dummy_base_addr);
    const auto &mapped_shms = context_it->second.mapped_shms;
    return std::any_of(mapped_shms.begin(), mapped_shms.end(),
                       [target_addr](const MappedShm &shm) {
                           return shm.dummy_base_addr == target_addr;
                       });
}

tl::expected<void, ErrorCode> RealClient::unregister_shm_buffer_internal(
    uint64_t dummy_base_addr, const UUID &client_id) {
    std::unique_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &context = it->second;

    // Find the shm corresponding to this dummy address
    auto shm_it = context.mapped_shms.end();
    for (auto sit = context.mapped_shms.begin();
         sit != context.mapped_shms.end(); ++sit) {
        if (dummy_base_addr == sit->dummy_base_addr) {
            shm_it = sit;
            break;
        }
    }

    if (shm_it == context.mapped_shms.end()) {
        std::stringstream addr_stream;
        addr_stream << "0x" << std::hex << dummy_base_addr;
        LOG(ERROR) << "Share memory not found for dummy address: "
                   << addr_stream.str() << " (client_id: " << client_id << ")";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Unmap and clean up the shm
    if (shm_it->shm_buffer) {
        if (shm_it->is_ascend) {
            teardown_ascend_shm_buffer(*shm_it);
        } else {
#ifdef USE_ASCEND_DIRECT
            auto context_result = set_context_if_needed(
                protocol, shm_it->device_id, "POSIX shm unregister");
            if (!context_result) {
                return context_result;
            }
#endif
            auto rc = client_->unregisterLocalMemory(shm_it->shm_buffer, true);
            if (!rc) {
                LOG(ERROR) << "Failed to unregister memory: "
                           << shm_it->shm_name;
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            if (munmap(shm_it->shm_buffer, shm_it->shm_size) != 0) {
                LOG(ERROR) << "Failed to munmap shared memory: "
                           << shm_it->shm_name
                           << ", error: " << strerror(errno);
            } else {
                LOG(INFO) << "Unmapped and cleaned up shared memory: "
                          << shm_it->shm_name << ", size: " << shm_it->shm_size;
            }
        }
    }

    // Remove shm from list
    context.mapped_shms.erase(shm_it);

    return {};
}

// Implementation of get_buffer_internal method
std::shared_ptr<BufferHandle> RealClient::get_buffer_internal(
    const std::string &key,
    const std::shared_ptr<ClientBufferAllocator> &client_buffer_allocator) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return nullptr;
    }
    if (!client_buffer_allocator) {
        LOG(ERROR) << "Client buffer allocator is not provided";
        return nullptr;
    }

    // Query the object info
    auto query_result = client_->Query(key);
    if (!query_result) {
        if (query_result.error() == ErrorCode::OBJECT_NOT_FOUND ||
            query_result.error() == ErrorCode::REPLICA_IS_NOT_READY) {
            return nullptr;
        }
        LOG(ERROR) << "Query failed for key: " << key
                   << " with error: " << toString(query_result.error());
        return nullptr;
    }

    const std::vector<Replica::Descriptor> &replica_list =
        query_result.value().replicas;
    if (replica_list.empty()) {
        LOG(ERROR) << "Empty replica list for key: " << key;
        return nullptr;
    }

    // Select best replica: prefer local MEMORY, any MEMORY, local NOF, any NOF,
    // LOCAL_DISK, DFS, then DISK.
    // LOCAL_DISK data is on a remote node's SSD — must use offload RPC.
    // MEMORY / DISK / DFS are handled via client_->Get below.
    auto local_endpoints = client_->GetLocalEndpoints();
    const auto *best_replica =
        SelectReplicaForRead(*client_, query_result.value(), local_endpoints);
    if (!best_replica) {
        LOG(ERROR) << "No usable replica for key: " << key;
        return nullptr;
    }

    const auto &replica = *best_replica;
    uint64_t total_length = calculate_total_size(replica);

    if (total_length == 0) {
        return nullptr;
    }

    // Allocate buffer
    auto alloc_result = client_buffer_allocator->allocate(total_length);
    if (!alloc_result) {
        LOG(ERROR) << "Failed to allocate buffer for get_buffer, key: " << key;
        return nullptr;
    }

    auto buffer_handle =
        std::make_shared<BufferHandle>(std::move(*alloc_result));

    if (best_replica->is_local_disk_replica()) {
        // LOCAL_DISK: data is on remote node's SSD. Use offload RPC.
        const auto &endpoint =
            best_replica->get_local_disk_descriptor().transport_endpoint;
        std::unordered_map<std::string, std::vector<Slice>> objects;
        objects.emplace(
            key, std::vector<Slice>{{buffer_handle->ptr(), total_length}});
        auto read_result =
            batch_get_into_offload_object_internal(endpoint, objects);
        if (!read_result) {
            LOG(ERROR) << "SSD read failed for key '" << key
                       << "': " << toString(read_result.error());
            return nullptr;
        }
        auto checksum_result =
            client_->VerifyObjectChecksum(key, objects.at(key), total_length,
                                          query_result.value().object_checksum);
        if (!checksum_result) {
            LOG(ERROR) << "SSD checksum verification failed for key '" << key
                       << "': " << toString(checksum_result.error());
            return nullptr;
        }
        return buffer_handle;
    }

    // MEMORY / DISK / DFS: use client_->Get. FilterQueryResult ensures
    // Client::Get internal FindFirstCompleteReplica can only see
    // the replica we selected, preventing accidental LOCAL_DISK picks.
    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();
    if ((replica.is_disk_replica() || replica.is_dfs_replica()) &&
        runtime_accelerator.FindDeviceForPointer(buffer_handle->ptr())) {
        LOG(WARNING) << (replica.is_dfs_replica() ? "DFS" : "DISK")
                     << " replica for key '" << key
                     << "' received a device pointer from the allocator; "
                     << "file I/O cannot write to GPU memory — read will fail. "
                     << "Ensure client_buffer_allocator_ returns host memory.";
    }

    std::vector<Slice> slices;
    allocateSlices(slices, replica, buffer_handle->ptr());
    auto filtered_qr = FilterQueryResult(query_result.value(), replica);
    auto get_result = client_->Get(key, filtered_qr, slices);
    if (!get_result) {
        LOG(ERROR) << "Get failed for key: " << key
                   << " with error: " << toString(get_result.error());
        return nullptr;
    }

    return buffer_handle;
}

// Implementation of get_buffer method
std::shared_ptr<BufferHandle> RealClient::get_buffer(const std::string &key) {
    return execute_timed_operation<std::shared_ptr<BufferHandle>>(
        [&]() { return get_buffer_internal(key, client_buffer_allocator_); },
        [](const auto &buffer) { return buffer != nullptr; },
        [&](uint64_t latency_us, const auto &buffer) {
            client_->ObserveTransferOperation(TransferOperationKind::kRead,
                                              "get_buffer", buffer->size(),
                                              latency_us);
        });
}

tl::expected<std::tuple<uint64_t, size_t>, ErrorCode>
RealClient::acquire_hot_cache(const std::string &key) {
    if (!client_ || !client_->IsHotCacheEnabled()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto hot_cache = client_->GetHotCache();
    HotMemBlock *blk = hot_cache->GetHotKey(key);
    if (!blk) {
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    size_t offset = hot_cache->GetBlockOffset(blk->addr);
    if (offset == SIZE_MAX) {
        hot_cache->ReleaseHotKey(key);
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    return std::make_tuple(static_cast<uint64_t>(offset), blk->size);
}

tl::expected<void, ErrorCode> RealClient::release_hot_cache(
    const std::string &key) {
    if (!client_ || !client_->IsHotCacheEnabled()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    client_->GetHotCache()->ReleaseHotKey(key);
    return {};
}

tl::expected<std::tuple<uint64_t, size_t>, ErrorCode>
RealClient::acquire_buffer_dummy(const std::string &key,
                                 const UUID &client_id) {
    std::unique_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &context = it->second;

    auto buffer_handle =
        get_buffer_internal(key, context.client_buffer_allocator);
    if (!buffer_handle) {
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    uint64_t real_addr = reinterpret_cast<uint64_t>(buffer_handle->ptr());
    size_t buf_size = buffer_handle->size();

    for (const auto &shm : context.mapped_shms) {
        uint64_t shm_start = reinterpret_cast<uint64_t>(shm.shm_buffer);
        uint64_t shm_end = shm_start + shm.shm_size;
        if (real_addr >= shm_start && real_addr < shm_end) {
            uint64_t dummy_addr = real_addr - shm.shm_addr_offset;
            context.active_handles[dummy_addr] = std::move(buffer_handle);
            return std::make_tuple(dummy_addr, buf_size);
        }
    }

    return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
}

tl::expected<void, ErrorCode> RealClient::release_buffer_dummy(
    uint64_t dummy_addr, const UUID &client_id) {
    std::unique_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    it->second.active_handles.erase(dummy_addr);
    return {};
}

tl::expected<std::tuple<uint64_t, size_t>, ErrorCode>
RealClient::allocate_buffer_dummy(size_t size, const UUID &client_id) {
    std::unique_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto &context = it->second;
    if (!context.client_buffer_allocator) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto alloc_result = context.client_buffer_allocator->allocate(size);
    if (!alloc_result) {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }

    auto handle = std::make_shared<BufferHandle>(std::move(*alloc_result));
    const uint64_t real_addr = reinterpret_cast<uint64_t>(handle->ptr());
    const size_t allocated_size = handle->size();
    for (const auto &shm : context.mapped_shms) {
        const uint64_t shm_start = reinterpret_cast<uint64_t>(shm.shm_buffer);
        const uint64_t shm_end = shm_start + shm.shm_size;
        if (real_addr >= shm_start && allocated_size <= shm_end - real_addr) {
            const uint64_t dummy_addr = real_addr - shm.shm_addr_offset;
            context.active_handles[dummy_addr] = std::move(handle);
            return std::make_tuple(dummy_addr, allocated_size);
        }
    }

    return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
}

std::vector<tl::expected<std::tuple<uint64_t, size_t>, ErrorCode>>
RealClient::batch_acquire_hot_cache(const std::vector<std::string> &keys) {
    std::vector<tl::expected<std::tuple<uint64_t, size_t>, ErrorCode>> results;
    results.reserve(keys.size());

    if (!client_ || !client_->IsHotCacheEnabled()) {
        for (size_t i = 0; i < keys.size(); ++i) {
            results.push_back(tl::make_unexpected(ErrorCode::INVALID_PARAMS));
        }
        return results;
    }

    auto hot_cache = client_->GetHotCache();
    for (const auto &key : keys) {
        HotMemBlock *blk = hot_cache->GetHotKey(key);
        if (!blk) {
            results.push_back(tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
            continue;
        }
        size_t offset = hot_cache->GetBlockOffset(blk->addr);
        if (offset == SIZE_MAX) {
            hot_cache->ReleaseHotKey(key);
            results.push_back(tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
            continue;
        }
        results.push_back(
            std::make_tuple(static_cast<uint64_t>(offset), blk->size));
    }
    return results;
}

tl::expected<void, ErrorCode> RealClient::batch_release_hot_cache(
    const std::vector<std::string> &keys) {
    if (!client_ || !client_->IsHotCacheEnabled()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto hot_cache = client_->GetHotCache();
    for (const auto &key : keys) {
        hot_cache->ReleaseHotKey(key);
    }
    return {};
}

std::vector<tl::expected<std::tuple<uint64_t, size_t>, ErrorCode>>
RealClient::batch_acquire_buffer_dummy(const std::vector<std::string> &keys,
                                       const UUID &client_id) {
    std::vector<tl::expected<std::tuple<uint64_t, size_t>, ErrorCode>> results(
        keys.size(), tl::make_unexpected(ErrorCode::INTERNAL_ERROR));

    std::unique_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto ctx_it = shm_contexts_.find(client_id);
    if (ctx_it == shm_contexts_.end()) {
        for (auto &r : results)
            r = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        return results;
    }

    // Use batch_get_buffer_internal with dummy's allocator
    lock.unlock();
    auto handles =
        batch_get_buffer_internal(keys, ctx_it->second.client_buffer_allocator);
    lock.lock();

    // Re-validate context after re-lock
    ctx_it = shm_contexts_.find(client_id);
    if (ctx_it == shm_contexts_.end()) {
        for (auto &r : results)
            r = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        return results;
    }
    auto &ctx = ctx_it->second;

    for (size_t i = 0; i < keys.size(); ++i) {
        if (!handles[i]) {
            results[i] = tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
            continue;
        }
        uint64_t real_addr = reinterpret_cast<uint64_t>(handles[i]->ptr());
        size_t buf_size = handles[i]->size();

        bool found = false;
        for (const auto &shm : ctx.mapped_shms) {
            uint64_t start = reinterpret_cast<uint64_t>(shm.shm_buffer);
            if (real_addr >= start && real_addr < start + shm.shm_size) {
                uint64_t dummy_addr = real_addr - shm.shm_addr_offset;
                ctx.active_handles[dummy_addr] = std::move(handles[i]);
                results[i] = std::make_tuple(dummy_addr, buf_size);
                found = true;
                break;
            }
        }
        if (!found) {
            results[i] = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }
    return results;
}

// Implementation of batch_get_buffer_internal method
std::vector<std::shared_ptr<BufferHandle>>
RealClient::batch_get_buffer_internal(
    const std::vector<std::string> &keys,
    const std::shared_ptr<ClientBufferAllocator> &client_buffer_allocator) {
    std::vector<std::shared_ptr<BufferHandle>> final_results(keys.size(),
                                                             nullptr);

    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return final_results;
    }

    if (keys.empty()) {
        return final_results;
    }

    // 1. Query metadata for all keys
    auto query_results = client_->BatchQuery(keys);

    // 2. Prepare for batch get: filter valid keys and prepare buffers
    struct KeyOp {
        size_t original_index;
        std::string key;
        QueryResult query_result;
        std::unique_ptr<BufferHandle> buffer_handle;
        std::vector<Slice> slices;
    };
    struct DiskKeyOp {
        size_t original_index;
        std::string key;
        QueryResult query_result;
        std::unique_ptr<BufferHandle> buffer_handle;
        uint64_t total_size;
    };
    std::vector<KeyOp> valid_ops;
    std::vector<DiskKeyOp> disk_ops;
    valid_ops.reserve(keys.size());

    auto local_endpoints = client_->GetLocalEndpoints();
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto &key = keys[i];

        if (!query_results[i]) {
            if (query_results[i].error() != ErrorCode::OBJECT_NOT_FOUND &&
                query_results[i].error() != ErrorCode::REPLICA_IS_NOT_READY) {
                LOG(ERROR) << "Query failed for key '" << key
                           << "': " << toString(query_results[i].error());
            }
            continue;
        }

        auto query_result_values = query_results[i].value();
        if (query_result_values.replicas.empty()) {
            LOG(ERROR) << "Empty replica list for key: " << key;
            continue;
        }

        // Select best replica: prefer local MEMORY, any MEMORY, local NOF,
        // any NOF, LOCAL_DISK, DFS, then DISK.
        const auto *best_replica = SelectReplicaForRead(
            *client_, query_result_values, local_endpoints);
        if (!best_replica) {
            LOG(ERROR) << "No usable replica for key: " << key;
            continue;
        }
        const auto replica = *best_replica;
        uint64_t total_size = calculate_total_size(replica);
        if (total_size == 0) {
            continue;
        }

        auto &allocator = client_buffer_allocator ? client_buffer_allocator
                                                  : client_buffer_allocator_;
        auto alloc_result = allocator->allocate(total_size);
        if (!alloc_result) {
            LOG(ERROR) << "Failed to allocate buffer for key: " << key;
            continue;
        }

        auto buffer_handle =
            std::make_unique<BufferHandle>(std::move(*alloc_result));
        std::vector<Slice> slices;
        allocateSlices(slices, replica, buffer_handle->ptr());

        if (replica.is_local_disk_replica()) {
            // LOCAL_DISK: buffer is allocated and registered via
            // client_buffer_allocator_, route to SSD RPC path below.
            disk_ops.emplace_back(DiskKeyOp{
                .original_index = i,
                .key = key,
                .query_result = FilterQueryResult(query_result_values, replica),
                .buffer_handle = std::move(buffer_handle),
                .total_size = total_size});
            continue;
        }

        // File-backed replicas use file I/O which can only write to
        // CPU-addressable memory. If the allocator ever returns device memory,
        // the read will fail.
        auto runtime_accelerator =
            device::GetAcceleratorRegistry().RuntimeAccelerators();
        if ((replica.is_disk_replica() || replica.is_dfs_replica()) &&
            runtime_accelerator.FindDeviceForPointer(buffer_handle->ptr())) {
            LOG(WARNING)
                << (replica.is_dfs_replica() ? "DFS" : "DISK")
                << " replica for key '" << key
                << "' received a device pointer from the allocator; "
                << "file I/O cannot write to GPU memory — read will fail. "
                << "Ensure client_buffer_allocator_ returns host memory.";
        }
        valid_ops.emplace_back(KeyOp{
            .original_index = i,
            .key = key,
            .query_result = FilterQueryResult(query_result_values, replica),
            .buffer_handle = std::move(buffer_handle),
            .slices = std::move(slices)});
    }

    if (valid_ops.empty() && disk_ops.empty()) {
        return final_results;
    }

    // 3. Execute batch get for memory/disk replicas
    if (!valid_ops.empty()) {
        std::vector<std::string> batch_keys;
        std::vector<QueryResult> batch_query_results;
        std::unordered_map<std::string, std::vector<Slice>> batch_slices;
        batch_keys.reserve(valid_ops.size());
        batch_query_results.reserve(valid_ops.size());

        for (auto &op : valid_ops) {
            batch_keys.push_back(op.key);
            batch_query_results.push_back(op.query_result);
            batch_slices[op.key] = op.slices;
        }

        auto batch_get_results =
            client_->BatchGet(batch_keys, batch_query_results, batch_slices);

        // 4. Process results and create BufferHandles
        for (size_t i = 0; i < valid_ops.size(); ++i) {
            if (batch_get_results[i]) {
                auto &op = valid_ops[i];
                final_results[op.original_index] =
                    std::make_shared<BufferHandle>(
                        std::move(*op.buffer_handle));
            } else {
                LOG(ERROR) << "BatchGet failed for key '" << valid_ops[i].key
                           << "': " << toString(batch_get_results[i].error());
            }
        }
    }

    // 5. Execute batch get for LOCAL_DISK replicas via SSD RPC
    if (!disk_ops.empty()) {
        // Group by transport endpoint
        std::unordered_map<std::string,
                           std::unordered_map<std::string, std::vector<Slice>>>
            offload_objects;
        // Build key -> disk_ops index for result lookup
        std::unordered_map<std::string, size_t> disk_key_to_idx;

        for (size_t idx = 0; idx < disk_ops.size(); ++idx) {
            auto &op = disk_ops[idx];
            // Find the LOCAL_DISK replica — replicas may be in any order.
            const Replica::Descriptor *replica_ptr = nullptr;
            for (const auto &r : op.query_result.replicas) {
                if (r.is_local_disk_replica()) {
                    replica_ptr = &r;
                    break;
                }
            }
            if (!replica_ptr) {
                LOG(ERROR) << "No LOCAL_DISK replica found for key: " << op.key;
                continue;
            }
            const auto &replica = *replica_ptr;
            offload_objects[replica.get_local_disk_descriptor()
                                .transport_endpoint]
                .emplace(op.key, std::vector<Slice>{
                                     {op.buffer_handle->ptr(), op.total_size}});
            disk_key_to_idx[op.key] = idx;
        }

        for (auto &[endpoint, objects] : offload_objects) {
            if (objects.empty()) continue;
            auto read_result =
                batch_get_into_offload_object_internal(endpoint, objects);
            for (auto &[key, slices] : objects) {
                auto idx_it = disk_key_to_idx.find(key);
                if (idx_it == disk_key_to_idx.end()) continue;
                auto &op = disk_ops[idx_it->second];
                if (read_result) {
                    auto checksum_result = client_->VerifyObjectChecksum(
                        key, slices, op.total_size,
                        op.query_result.object_checksum);
                    if (!checksum_result) {
                        LOG(ERROR)
                            << "SSD checksum verification failed for key '"
                            << key
                            << "': " << toString(checksum_result.error());
                        continue;
                    }
                    final_results[op.original_index] =
                        std::make_shared<BufferHandle>(
                            std::move(*op.buffer_handle));
                } else {
                    LOG(ERROR) << "SSD read failed for key '" << key
                               << "': " << toString(read_result.error());
                }
            }
        }
    }

    return final_results;
}

// Implementation of batch_get_buffer method
std::vector<std::shared_ptr<BufferHandle>> RealClient::batch_get_buffer(
    const std::vector<std::string> &keys) {
    return execute_timed_operation<std::vector<std::shared_ptr<BufferHandle>>>(
        [&]() { return batch_get_buffer_internal(keys); },
        [](const auto &) { return true; },
        [&](uint64_t latency_us, const auto &buffers) {
            client_->ObserveTransferOperation(
                TransferOperationKind::kRead, "batch_get_buffer",
                sum_buffer_handle_sizes(buffers), latency_us);
        });
}

tl::expected<void, ErrorCode> RealClient::register_buffer_internal(
    void *buffer, size_t size) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto result = client_->RegisterLocalMemory(
        buffer, size, kWildcardLocation, IsPipelinedRemoteReadEnabled(), true);
    if (!result) {
        return result;
    }
    {
        std::unique_lock<std::shared_mutex> lock(registered_buffer_mutex_);
        registered_buffer_sizes_[buffer] = size;
    }
    return result;
}

int RealClient::register_buffer(void *buffer, size_t size) {
    return to_py_ret(register_buffer_internal(buffer, size));
}

tl::expected<void, ErrorCode> RealClient::unregister_buffer_internal(
    void *buffer) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto unregister_result = client_->unregisterLocalMemory(buffer, true);
    if (!unregister_result) {
        LOG(ERROR) << "Unregister buffer failed with error: "
                   << toString(unregister_result.error());
        return tl::unexpected(unregister_result.error());
    }
    {
        std::unique_lock<std::shared_mutex> lock(registered_buffer_mutex_);
        registered_buffer_sizes_.erase(buffer);
    }
    return {};
}

int RealClient::unregister_buffer(void *buffer) {
    return to_py_ret(unregister_buffer_internal(buffer));
}

std::optional<RealClient::WritableBufferRegion>
RealClient::resolve_writable_buffer_region(void *buffer) const {
    std::shared_lock<std::shared_mutex> lock(registered_buffer_mutex_);
    const auto target = reinterpret_cast<uintptr_t>(buffer);
    for (const auto &[registered_buffer, registered_size] :
         registered_buffer_sizes_) {
        const auto base = reinterpret_cast<uintptr_t>(registered_buffer);
        if (target < base) {
            continue;
        }
        const auto offset = target - base;
        if (offset < registered_size) {
            return WritableBufferRegion{
                .base = registered_buffer,
                .size = registered_size,
                .offset = static_cast<size_t>(offset),
            };
        }
    }
    if (local_buffer_region_.has_value()) {
        const auto base =
            reinterpret_cast<uintptr_t>(local_buffer_region_->base);
        if (target >= base) {
            const auto offset = target - base;
            if (offset < local_buffer_region_->size) {
                WritableBufferRegion region = *local_buffer_region_;
                region.offset = static_cast<size_t>(offset);
                return region;
            }
        }
    }
    return std::nullopt;
}

tl::expected<RealClient::RangedReadMetadata, ErrorCode>
RealClient::resolve_ranged_read_metadata(
    const std::string &key, const QueryResultCache *query_result_cache) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    if (query_result_cache) {
        auto cached = query_result_cache->find(key);
        if (cached != query_result_cache->end() &&
            (!cached->second || !cached->second->IsLeaseExpired())) {
            return build_ranged_read_metadata_from_query_result(key,
                                                                cached->second);
        }
    }
    return build_ranged_read_metadata_from_query_result(key,
                                                        client_->Query(key));
}

tl::expected<int64_t, ErrorCode> RealClient::execute_ranged_read(
    const std::string &key, void *buffer, size_t dst_offset, size_t src_offset,
    size_t size, const RangedReadMetadata &metadata,
    bool size_is_buffer_capacity, bool verify_checksum) {
    const auto &query_result = metadata.query_result;
    const auto &replica = metadata.replica;
    const uint64_t total_size = metadata.total_size;

    if (size_is_buffer_capacity) {
        if (size < total_size) {
            LOG(ERROR) << "User buffer too small. Required: " << total_size
                       << ", provided: " << size;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        size = total_size;
    } else if (is_object_range_overflow(src_offset, size,
                                        static_cast<size_t>(total_size))) {
        LOG(ERROR) << "Range overflow: src_offset=" << src_offset
                   << " + size=" << size << " > total=" << total_size;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    if (src_offset == 0 && size == total_size) {
        // LOCAL_DISK full-object read: destination buffer is passed
        // directly to SSD RPC (same pattern as single-buffer batch_get_into;
        // GPU buffers are pre-registered by vLLM via register_buffer).
        if (replica.is_local_disk_replica()) {
            const auto &endpoint =
                replica.get_local_disk_descriptor().transport_endpoint;
            std::unordered_map<std::string, std::vector<Slice>> objects;
            objects.emplace(
                key, std::vector<Slice>{
                         {static_cast<char *>(buffer) + dst_offset, size}});
            auto result =
                batch_get_into_offload_object_internal(endpoint, objects);
            if (!result) return tl::unexpected(result.error());
            if (verify_checksum) {
                auto checksum_result = client_->VerifyObjectChecksum(
                    key, objects.at(key), total_size,
                    query_result.object_checksum);
                if (!checksum_result) {
                    return tl::unexpected(checksum_result.error());
                }
            }
            return static_cast<int64_t>(total_size);
        }

        if (replica.is_disk_replica() || replica.is_dfs_replica()) {
            // File-backed full read: use a contiguous temp buffer, then
            // scatter to the requested destination.
            const char *replica_type =
                replica.is_dfs_replica() ? "DFS" : "DISK";
            auto alloc_result = client_buffer_allocator_->allocate(total_size);
            if (!alloc_result) {
                LOG(ERROR) << "Failed to allocate temp buffer for "
                           << replica_type << " full read, key: " << key
                           << ", size: " << total_size;
                return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
            }
            BufferHandle tmp_handle(std::move(*alloc_result));
            std::vector<mooncake::Slice> tmp_slices;
            allocateSlices(tmp_slices, replica, tmp_handle.ptr());
            auto filtered_qr =
                FilterQueryResult(query_result, replica, verify_checksum);
            auto get_result = client_->Get(key, filtered_qr, tmp_slices);
            if (!get_result) {
                LOG(ERROR) << replica_type << " Get failed for key: " << key
                           << " with error: " << toString(get_result.error());
                return tl::unexpected(get_result.error());
            }
            void *dst = static_cast<char *>(buffer) + dst_offset;
            const void *src = tmp_handle.ptr();
            if (auto r = scatter_host_to_maybe_device(
                    dst, src, total_size,
                    std::string(replica_type) + " full read, key: " + key);
                !r) {
                return tl::unexpected(r.error());
            }
            return static_cast<int64_t>(total_size);
        }

        auto runtime_accelerator =
            device::GetAcceleratorRegistry().RuntimeAccelerators();
        void *dst = static_cast<char *>(buffer) + dst_offset;
        if (runtime_accelerator.FindDeviceForPointer(dst) &&
            (!client_->CanUseLocalMemcpy(replica) ||
             client_->IsHotCacheEnabled())) {
            if (!client_buffer_allocator_) {
                LOG(ERROR) << "Client buffer allocator is not provided";
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
            }
            auto alloc_result = client_buffer_allocator_->allocate(total_size);
            if (!alloc_result) {
                LOG(ERROR) << "Failed to allocate temp buffer for GPU memory "
                           << "read, key: " << key << ", size: " << total_size;
                return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
            }
            BufferHandle tmp_handle(std::move(*alloc_result));
            std::vector<mooncake::Slice> tmp_slices;
            allocateSlices(tmp_slices, replica, tmp_handle.ptr());

            auto filtered_qr =
                FilterQueryResult(query_result, replica, verify_checksum);
            auto get_result = client_->Get(key, filtered_qr, tmp_slices);
            if (!get_result) {
                LOG(ERROR) << "Get failed for key: " << key
                           << " with error: " << toString(get_result.error());
                return tl::unexpected(get_result.error());
            }
            if (auto r = scatter_host_to_maybe_device(
                    dst, tmp_handle.ptr(), total_size,
                    "MEMORY full read, key: " + key);
                !r) {
                return tl::unexpected(r.error());
            }
            return static_cast<int64_t>(total_size);
        }

        std::vector<mooncake::Slice> slices;
        allocateSlices(slices, replica, dst);

        auto filtered_qr =
            FilterQueryResult(query_result, replica, verify_checksum);
        auto get_result = client_->Get(key, filtered_qr, slices);
        if (!get_result) {
            LOG(ERROR) << "Get failed for key: " << key
                       << " with error: " << toString(get_result.error());
            return tl::unexpected(get_result.error());
        }
        return static_cast<int64_t>(total_size);
    }

    // Partial file-backed read: allocate temp buffer, invoke read_op to
    // fill it, then scatter [src_offset, src_offset+size) to dst.
    //
    // buf_size controls how much to allocate / read. DISK/DFS must use
    // total_size (allocateSlices requires full-object slices).
    // LOCAL_DISK can use src_offset + size (offload RPC transfers
    // sequentially from remote offset 0).
    auto partial_disk_read =
        [&](auto &&read_op,
            size_t buf_size) -> tl::expected<int64_t, ErrorCode> {
        auto alloc_result = client_buffer_allocator_->allocate(buf_size);
        if (!alloc_result) {
            LOG(ERROR) << "Failed to allocate temp buffer for ranged "
                       << "file-backed "
                       << "read, key: " << key << ", size: " << buf_size;
            return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
        BufferHandle tmp_handle(std::move(*alloc_result));
        auto read_result = read_op(tmp_handle.ptr());
        if (!read_result) return tl::unexpected(read_result.error());
        void *dst = static_cast<char *>(buffer) + dst_offset;
        const void *src =
            static_cast<const char *>(tmp_handle.ptr()) + src_offset;
        if (auto r = scatter_host_to_maybe_device(
                dst, src, size, "ranged file-backed read, key: " + key);
            !r) {
            return tl::unexpected(r.error());
        }
        return static_cast<int64_t>(size);
    };

    if (replica.is_local_disk_replica()) {
        const auto &endpoint =
            replica.get_local_disk_descriptor().transport_endpoint;
        void *dst = static_cast<char *>(buffer) + dst_offset;
        std::unordered_map<std::string, std::vector<Slice>> objects{
            {key, {{dst, size}}}};
        if (can_use_pinned_restore_arena(endpoint, objects)) {
            if (total_size > uint64_t(std::numeric_limits<int64_t>::max())) {
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
            }
            const OffloadReadRange read_range{src_offset,
                                              static_cast<int64_t>(total_size)};
            auto result = batch_get_into_offload_object_internal(
                endpoint, objects, &read_range);
            if (!result) return tl::unexpected(result.error());
            return static_cast<int64_t>(size);
        }

        // LOCAL_DISK: offload RPC transfers sequentially from remote offset
        // 0, so we only need src_offset + size bytes (not total_size).
        return partial_disk_read(
            [&](void *tmp_buf) -> tl::expected<void, ErrorCode> {
                std::unordered_map<std::string, std::vector<Slice>> objects;
                objects.emplace(
                    key, std::vector<Slice>{{static_cast<char *>(tmp_buf),
                                             src_offset + size}});
                return batch_get_into_offload_object_internal(endpoint,
                                                              objects);
            },
            src_offset + size);
    }

    if (replica.is_disk_replica() || replica.is_dfs_replica()) {
        // DISK/DFS: client_->Get + allocateSlices requires full-object slices,
        // so we must allocate total_size.
        const char *replica_type = replica.is_dfs_replica() ? "DFS" : "DISK";
        return partial_disk_read(
            [&](void *tmp_buf) -> tl::expected<void, ErrorCode> {
                std::vector<mooncake::Slice> tmp_slices;
                allocateSlices(tmp_slices, replica, tmp_buf);
                auto filtered_qr =
                    FilterQueryResult(query_result, replica, false);
                auto get_result = client_->Get(key, filtered_qr, tmp_slices);
                if (!get_result) {
                    LOG(ERROR)
                        << replica_type << " Get failed for key: " << key
                        << " with error: " << toString(get_result.error());
                    return tl::unexpected(get_result.error());
                }
                return {};
            },
            total_size);
    }

    if (!replica.is_memory_replica()) {
        LOG(ERROR) << "ranged reads only support memory/file-backed replicas";
        return tl::unexpected(ErrorCode::INVALID_REPLICA);
    }

    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();
    void *dst = static_cast<char *>(buffer) + dst_offset;
    auto filtered_qr = FilterQueryResult(query_result, replica, false);
    if (runtime_accelerator.FindDeviceForPointer(dst) &&
        !client_->CanUseLocalMemcpy(replica)) {
        if (!client_buffer_allocator_) {
            LOG(ERROR) << "Client buffer allocator is not provided";
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        auto alloc_result = client_buffer_allocator_->allocate(size);
        if (!alloc_result) {
            LOG(ERROR) << "Failed to allocate temp buffer for GPU ranged "
                       << "read, key: " << key << ", size: " << size;
            return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
        BufferHandle tmp_handle(std::move(*alloc_result));
        std::vector<Slice> tmp_slices;
        tmp_slices.emplace_back(Slice{tmp_handle.ptr(), size});

        auto get_result =
            client_->Get(key, filtered_qr, tmp_slices, src_offset);
        if (!get_result) {
            return tl::unexpected(get_result.error());
        }
        if (auto r = scatter_host_to_maybe_device(
                dst, tmp_handle.ptr(), size, "MEMORY ranged read, key: " + key);
            !r) {
            return tl::unexpected(r.error());
        }
        return static_cast<int64_t>(size);
    }

    std::vector<Slice> slices;
    slices.emplace_back(Slice{dst, size});

    auto get_result = client_->Get(key, filtered_qr, slices, src_offset);
    if (!get_result) {
        return tl::unexpected(get_result.error());
    }
    return static_cast<int64_t>(size);
}

tl::expected<int64_t, ErrorCode> RealClient::get_into_range_internal(
    const std::string &key, void *buffer, size_t dst_offset, size_t src_offset,
    size_t size, bool size_is_buffer_capacity, bool verify_checksum) {
    auto metadata_result = resolve_ranged_read_metadata(key);
    if (!metadata_result) {
        if ((metadata_result.error() == ErrorCode::OBJECT_NOT_FOUND ||
             metadata_result.error() == ErrorCode::REPLICA_IS_NOT_READY) &&
            src_offset == 0) {
            VLOG(1) << "Object not found for key: " << key;
        }
        return tl::unexpected(metadata_result.error());
    }

    return execute_ranged_read(key, buffer, dst_offset, src_offset, size,
                               metadata_result.value(), size_is_buffer_capacity,
                               verify_checksum);
}

int64_t RealClient::get_into(const std::string &key, void *buffer,
                             size_t size) {
    auto result = execute_timed_operation<tl::expected<int64_t, ErrorCode>>(
        [&]() {
            return get_into_range_internal(key, buffer, 0, 0, size, true, true);
        },
        [](const auto &ret) { return ret.has_value(); },
        [&](uint64_t latency_us, const auto &ret) {
            client_->ObserveTransferOperation(
                TransferOperationKind::kRead, "get_into",
                static_cast<uint64_t>(ret.value()), latency_us);
        });
    return to_py_ret(result);
}

std::vector<std::vector<std::vector<tl::expected<int64_t, ErrorCode>>>>
RealClient::get_into_ranges_internal(
    const std::vector<void *> &buffers,
    const std::vector<std::vector<std::string>> &all_keys,
    const std::vector<std::vector<std::vector<size_t>>> &all_dst_offsets,
    const std::vector<std::vector<std::vector<size_t>>> &all_src_offsets,
    const std::vector<std::vector<std::vector<size_t>>> &all_sizes,
    const std::vector<size_t> *buffer_capacities,
    const QueryResultCache *query_result_cache) {
    auto results = build_ranged_read_internal_error_results(
        buffers.size(), all_keys, all_dst_offsets, ErrorCode::INVALID_PARAMS);
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return results;
    }

    const size_t buffer_count = buffers.size();
    if (buffer_count != all_keys.size() ||
        buffer_count != all_dst_offsets.size() ||
        buffer_count != all_src_offsets.size() ||
        buffer_count != all_sizes.size() ||
        (buffer_capacities && buffer_capacities->size() != buffer_count)) {
        LOG(ERROR) << "get_into_ranges: top-level size mismatch";
        return results;
    }

    std::vector<size_t> capacities = buffer_capacities
                                         ? *buffer_capacities
                                         : std::vector<size_t>(buffer_count);
    if (!buffer_capacities) {
        for (size_t i = 0; i < buffer_count; ++i) {
            auto region = resolve_writable_buffer_region(buffers[i]);
            if (region) capacities[i] = region->size - region->offset;
        }
    }

    std::unordered_map<std::string, tl::expected<RangedReadMetadata, ErrorCode>>
        metadata_cache;
    auto metadata_for = [&](const std::string &key) -> auto & {
        auto found = metadata_cache.find(key);
        if (found != metadata_cache.end()) return found->second;
        return metadata_cache
            .emplace(key, resolve_ranged_read_metadata(key, query_result_cache))
            .first->second;
    };

    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();
    struct ScatterLease {
        std::chrono::steady_clock::time_point expires_at;
        std::optional<ErrorCode> error;
    };
    std::unordered_map<std::string, ScatterLease> scatter_leases;
    std::vector<TransferEngine::ScatterTransferRange> memory_transfers;
    for (size_t i = 0; i < buffer_count; ++i) {
        if (!buffers[i] || (!buffer_capacities && capacities[i] == 0)) {
            continue;
        }
        const auto &keys = all_keys[i];
        const auto &dst_groups = all_dst_offsets[i];
        const auto &src_groups = all_src_offsets[i];
        const auto &size_groups = all_sizes[i];
        if (keys.size() != dst_groups.size() ||
            keys.size() != src_groups.size() ||
            keys.size() != size_groups.size()) {
            continue;
        }

        for (size_t j = 0; j < keys.size(); ++j) {
            const auto &dst_offsets = dst_groups[j];
            const auto &src_offsets = src_groups[j];
            const auto &sizes = size_groups[j];
            auto &range_results = results[i][j];
            if (dst_offsets.size() != src_offsets.size() ||
                dst_offsets.size() != sizes.size()) {
                continue;
            }
            auto &metadata_result = metadata_for(keys[j]);
            if (!metadata_result) {
                std::fill(range_results.begin(), range_results.end(),
                          tl::unexpected(metadata_result.error()));
                continue;
            }

            const auto &metadata = metadata_result.value();
            if (metadata.replica.is_memory_replica()) {
                if (client_->CanUseLocalMemcpy(metadata.replica) &&
                    runtime_accelerator.FindDeviceForPointer(buffers[i])) {
                    // Planning cache entries may be close to expiry. Renew and
                    // reselect the replica before copying into device memory.
                    auto refresh_result = resolve_ranged_read_metadata(keys[j]);
                    if (!refresh_result) {
                        std::fill(range_results.begin(), range_results.end(),
                                  tl::unexpected(refresh_result.error()));
                        continue;
                    }
                    std::optional<RangedReadMetadata> refreshed_metadata;
                    refreshed_metadata.emplace(std::move(*refresh_result));
                    auto lease_refresh_at =
                        [](const RangedReadMetadata &value) {
                            const auto now = std::chrono::steady_clock::now();
                            return now +
                                   (value.query_result.lease_timeout - now) / 2;
                        };
                    auto refresh_at = lease_refresh_at(*refreshed_metadata);
                    for (size_t k = 0; k < range_results.size(); ++k) {
                        // Renew halfway through the remaining lease in long
                        // batches.
                        const size_t dst_offset = dst_offsets[k];
                        if (dst_offset > capacities[i] ||
                            sizes[k] > capacities[i] - dst_offset) {
                            continue;
                        }
                        if (std::chrono::steady_clock::now() >= refresh_at) {
                            auto next_refresh_result =
                                resolve_ranged_read_metadata(keys[j]);
                            if (!next_refresh_result) {
                                std::fill(range_results.begin() + k,
                                          range_results.end(),
                                          tl::unexpected(
                                              next_refresh_result.error()));
                                break;
                            }
                            refreshed_metadata.emplace(
                                std::move(*next_refresh_result));
                            refresh_at = lease_refresh_at(*refreshed_metadata);
                        }
                        range_results[k] = execute_ranged_read(
                            keys[j], buffers[i], dst_offset, src_offsets[k],
                            sizes[k], *refreshed_metadata, false, false);
                    }
                    continue;
                }
                const auto &handle =
                    metadata.replica.get_memory_descriptor().buffer_descriptor;
                auto [lease_it, inserted] = scatter_leases.try_emplace(keys[j]);
                if (inserted)
                    lease_it->second.expires_at =
                        metadata.query_result.lease_timeout;
                memory_transfers.push_back(TransferEngine::ScatterTransferRange{
                    .opcode = TransferRequest::READ,
                    .remote_segment = handle.transport_endpoint_,
                    .remote_base_offset = handle.buffer_address_,
                    .remote_size = handle.size_,
                    .local_buffer = buffers[i],
                    .local_capacity = capacities[i],
                    .local_offsets = dst_offsets,
                    .remote_offsets = src_offsets,
                    .lengths = sizes,
                    .on_fragment_complete =
                        [results = &range_results, sizes = &sizes,
                         lease = &lease_it->second](size_t k,
                                                    const Status &status) {
                            if (status.ok() && !lease->error.has_value() &&
                                std::chrono::steady_clock::now() <
                                    lease->expires_at) {
                                (*results)[k] =
                                    static_cast<int64_t>((*sizes)[k]);
                                return;
                            }
                            const auto error = lease->error.value_or(
                                status.ok() ? ErrorCode::LEASE_EXPIRED
                                            : scatter_transfer_error(status));
                            (*results)[k] = tl::unexpected(error);
                        },
                });
                continue;
            }

            for (size_t k = 0; k < range_results.size(); ++k) {
                const size_t dst_offset = dst_offsets[k];
                if (dst_offset > capacities[i] ||
                    sizes[k] > capacities[i] - dst_offset) {
                    continue;
                }

                range_results[k] = execute_ranged_read(
                    keys[j], buffers[i], dst_offset, src_offsets[k], sizes[k],
                    metadata, false, false);
            }
        }
    }

    auto next_refresh_delay = [&]() {
        const auto now = std::chrono::steady_clock::now();
        auto delay = std::chrono::nanoseconds::max();
        for (const auto &[key, lease] : scatter_leases) {
            (void)key;
            if (lease.error.has_value()) continue;
            const auto remaining =
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    lease.expires_at - now);
            delay = std::min(delay, std::max(remaining / 2,
                                             std::chrono::nanoseconds::zero()));
        }
        return delay;
    };
    auto refresh_leases = [&]() {
        std::vector<std::string> keys;
        keys.reserve(scatter_leases.size());
        for (const auto &[key, lease] : scatter_leases)
            if (!lease.error.has_value()) keys.push_back(key);
        auto refreshed = client_->BatchQuery(keys);
        for (size_t i = 0; i < refreshed.size(); ++i) {
            auto &lease = scatter_leases.at(keys[i]);
            if (!refreshed[i]) {
                lease.error = refreshed[i].error();
                continue;
            }
            lease.expires_at = refreshed[i]->lease_timeout;
        }
    };

    // Planning may consume most of a short lease; renew before submission.
    if (!scatter_leases.empty()) refresh_leases();
    auto operation = client_->SubmitScatter(memory_transfers);
    if (!operation.has_value()) {
        const auto failure =
            Status::InvalidArgument("TransferSubmitter not initialized");
        for (const auto &transfer : memory_transfers) {
            for (size_t i = 0; i < transfer.lengths.size(); ++i)
                transfer.on_fragment_complete(i, failure);
        }
        return results;
    }

    while (true) {
        const auto delay = next_refresh_delay();
        const auto status = delay == std::chrono::nanoseconds::max()
                                ? operation->wait()
                                : operation->waitFor(delay);
        if (!status.IsClock()) break;
        refresh_leases();
    }
    return results;
}

std::vector<std::vector<std::vector<int64_t>>> RealClient::get_into_ranges(
    const std::vector<void *> &buffers,
    const std::vector<std::vector<std::string>> &all_keys,
    const std::vector<std::vector<std::vector<size_t>>> &all_dst_offsets,
    const std::vector<std::vector<std::vector<size_t>>> &all_src_offsets,
    const std::vector<std::vector<std::vector<size_t>>> &all_sizes,
    const QueryResultCache *query_result_cache) {
    auto results =
        execute_timed_operation<std::vector<std::vector<std::vector<int64_t>>>>(
            [&]() {
                return convert_ranged_read_results(get_into_ranges_internal(
                    buffers, all_keys, all_dst_offsets, all_src_offsets,
                    all_sizes, nullptr, query_result_cache));
            },
            [](const auto &) { return true; },
            [&](uint64_t latency_us, const auto &ret) {
                client_->ObserveTransferOperation(
                    TransferOperationKind::kRead, "get_into_ranges",
                    sum_positive_ranges(ret), latency_us);
            });
    return results;
}

std::vector<tl::expected<QueryResult, ErrorCode>> RealClient::batch_query(
    const std::vector<std::string> &keys) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<tl::expected<QueryResult, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    return client_->BatchQuery(keys);
}

tl::expected<RealClient::RangedReadMetadata, ErrorCode>
RealClient::build_ranged_read_metadata_from_query_result(
    const std::string &key, tl::expected<QueryResult, ErrorCode> query_result) {
    if (!query_result) {
        if (query_result.error() == ErrorCode::OBJECT_NOT_FOUND ||
            query_result.error() == ErrorCode::REPLICA_IS_NOT_READY) {
            return tl::unexpected(query_result.error());
        }
        LOG(ERROR) << "Query failed for key: " << key
                   << " with error: " << toString(query_result.error());
        return tl::unexpected(query_result.error());
    }

    const auto &replica_list = query_result->replicas;
    if (replica_list.empty()) {
        LOG(ERROR) << "Internal error: replica_list is empty";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto local_endpoints = client_->GetLocalEndpoints();
    const auto *best_replica =
        SelectReplicaForRead(*client_, *query_result, local_endpoints);
    if (!best_replica) {
        LOG(ERROR) << "No usable replica for key: " << key;
        return tl::unexpected(ErrorCode::INVALID_REPLICA);
    }

    auto query_value = std::move(query_result.value());
    auto replica = *best_replica;
    return RangedReadMetadata{.query_result = std::move(query_value),
                              .replica = std::move(replica),
                              .total_size = calculate_total_size(replica)};
}

std::string RealClient::get_hostname() const { return local_hostname; }

std::vector<int> RealClient::batch_put_from(
    const std::vector<std::string> &keys, const std::vector<void *> &buffers,
    const std::vector<size_t> &sizes, const ReplicateConfig &config) {
    auto internal_results =
        execute_timed_operation<std::vector<tl::expected<void, ErrorCode>>>(
            [&]() {
                return batch_put_from_internal(keys, buffers, sizes, config);
            },
            [](const auto &) { return true; },
            [&](uint64_t latency_us, const auto &ret) {
                std::vector<int> py_results;
                py_results.reserve(ret.size());
                for (const auto &item : ret) {
                    py_results.push_back(to_py_ret(item));
                }
                client_->ObserveTransferOperation(
                    TransferOperationKind::kWrite, "batch_put_from",
                    sum_successful_sizes(py_results, sizes), latency_us);
            });
    std::vector<int> results;
    results.reserve(internal_results.size());

    for (const auto &result : internal_results) {
        results.push_back(to_py_ret(result));
    }

    return results;
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_put_from_dummy_helper(
    const std::vector<std::string> &keys,
    const std::vector<uint64_t> &dummy_buffers,
    const std::vector<size_t> &sizes, const ReplicateConfig &config,
    int32_t device_id, const UUID &client_id) {
    // Set the device context for the current thread
#ifdef USE_ASCEND_DIRECT
    if (!ContextManager::getInstance().setCurrentContextByPhysicalId(
            device_id)) {
        LOG(ERROR) << "Failed to set context for physical device " << device_id;
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
#endif

    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    auto &context = it->second;

    auto buffers_result =
        map_dummy_addrs_to_real_ptrs(context, dummy_buffers, sizes, client_id);
    if (!buffers_result) {
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(buffers_result.error()));
    }
    return batch_put_from_internal(keys, buffers_result.value(), sizes, config);
}

std::vector<tl::expected<void, ErrorCode>> RealClient::batch_put_from_internal(
    const std::vector<std::string> &keys, const std::vector<void *> &buffers,
    const std::vector<size_t> &sizes, const ReplicateConfig &config) {
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    if (keys.size() != buffers.size() || keys.size() != sizes.size()) {
        LOG(ERROR) << "Mismatched sizes for keys, buffers, and sizes";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    std::unordered_map<std::string, std::vector<mooncake::Slice>> all_slices;

    // Create slices from user buffers
    for (size_t i = 0; i < keys.size(); ++i) {
        const std::string &key = keys[i];
        void *buffer = buffers[i];
        size_t size = sizes[i];

        all_slices[key] = split_into_slices(buffer, size);
    }

    std::vector<std::vector<mooncake::Slice>> ordered_batched_slices;
    ordered_batched_slices.reserve(keys.size());
    for (const auto &key : keys) {
        auto it = all_slices.find(key);
        if (it != all_slices.end()) {
            ordered_batched_slices.emplace_back(it->second);
        } else {
            LOG(ERROR) << "Missing slices for key: " << key;
            return std::vector<tl::expected<void, ErrorCode>>(
                keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
        }
    }

    // Call client BatchPut and return the vector<expected> directly
    return client_->BatchPut(keys, ordered_batched_slices, config);
}

tl::expected<void, ErrorCode> RealClient::put_from_internal(
    const std::string &key, void *buffer, size_t size,
    const ReplicateConfig &config) {
    // NOTE: The buffer address must resolve to Store-managed registered
    // memory for zero-copy RDMA operations to work correctly
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    if (size == 0) {
        LOG(WARNING) << "Attempting to put empty data for key: " << key;
        return {};
    }

    // Create slices directly from the user buffer
    std::vector<mooncake::Slice> slices = split_into_slices(buffer, size);

    auto put_result = client_->Put(key, slices, config);
    if (!put_result) {
        return tl::unexpected(put_result.error());
    }

    return {};
}

int RealClient::put_from(const std::string &key, void *buffer, size_t size,
                         const ReplicateConfig &config) {
    auto result = execute_timed_operation<tl::expected<void, ErrorCode>>(
        [&]() { return put_from_internal(key, buffer, size, config); },
        [](const auto &ret) { return ret.has_value(); },
        [&](uint64_t latency_us, const auto &) {
            client_->ObserveTransferOperation(TransferOperationKind::kWrite,
                                              "put_from", size, latency_us);
        });
    return to_py_ret(result);
}

// --- Upsert implementations ---

tl::expected<void, ErrorCode> RealClient::upsert_internal(
    const std::string &key, std::span<const char> value,
    const ReplicateConfig &config,
    std::shared_ptr<ClientBufferAllocator> client_buffer_allocator) {
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_buffer_allocator) {
        LOG(ERROR) << "Client buffer allocator is not provided";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto alloc_result = client_buffer_allocator->allocate(value.size_bytes());
    if (!alloc_result) {
        LOG(ERROR) << "Failed to allocate buffer for upsert operation, key: "
                   << key << ", value size: " << value.size();
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &buffer_handle = *alloc_result;
    auto scatter_result = gather_maybe_device_to_host(
        buffer_handle.ptr(), value.data(), value.size_bytes(), "upsert:" + key);
    if (!scatter_result) {
        return tl::unexpected(scatter_result.error());
    }

    std::vector<Slice> slices = split_into_slices(buffer_handle);

    auto result = client_->Upsert(key, slices, config);
    if (!result) {
        return tl::unexpected(result.error());
    }
    return {};
}

int RealClient::upsert(const std::string &key, std::span<const char> value,
                       const ReplicateConfig &config) {
    auto result = execute_timed_operation<tl::expected<void, ErrorCode>>(
        [&]() {
            return upsert_internal(key, value, config,
                                   client_buffer_allocator_);
        },
        [](const auto &ret) { return ret.has_value(); },
        [&](uint64_t latency_us, const auto &) {
            client_->ObserveTransferOperation(TransferOperationKind::kWrite,
                                              "upsert", value.size_bytes(),
                                              latency_us);
        });
    return to_py_ret(result);
}

tl::expected<void, ErrorCode> RealClient::upsert_dummy_helper(
    const std::string &key, std::span<const char> value,
    const ReplicateConfig &config, const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &context = it->second;
    return upsert_internal(key, value, config, context.client_buffer_allocator);
}

tl::expected<void, ErrorCode> RealClient::upsert_from_internal(
    const std::string &key, void *buffer, size_t size,
    const ReplicateConfig &config) {
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (size == 0) {
        LOG(WARNING) << "Attempting to upsert empty data for key: " << key;
        return {};
    }

    std::vector<mooncake::Slice> slices = split_into_slices(buffer, size);

    auto result = client_->Upsert(key, slices, config);
    if (!result) {
        return tl::unexpected(result.error());
    }
    return {};
}

int RealClient::upsert_from(const std::string &key, void *buffer, size_t size,
                            const ReplicateConfig &config) {
    auto result = execute_timed_operation<tl::expected<void, ErrorCode>>(
        [&]() { return upsert_from_internal(key, buffer, size, config); },
        [](const auto &ret) { return ret.has_value(); },
        [&](uint64_t latency_us, const auto &) {
            client_->ObserveTransferOperation(TransferOperationKind::kWrite,
                                              "upsert_from", size, latency_us);
        });
    return to_py_ret(result);
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_upsert_from_internal(const std::vector<std::string> &keys,
                                       const std::vector<void *> &buffers,
                                       const std::vector<size_t> &sizes,
                                       const ReplicateConfig &config) {
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    if (keys.size() != buffers.size() || keys.size() != sizes.size()) {
        LOG(ERROR) << "Mismatched sizes for keys, buffers, and sizes";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    std::vector<std::vector<mooncake::Slice>> ordered_batched_slices;
    ordered_batched_slices.reserve(keys.size());

    for (size_t i = 0; i < keys.size(); ++i) {
        ordered_batched_slices.emplace_back(
            split_into_slices(buffers[i], sizes[i]));
    }

    return client_->BatchUpsert(keys, ordered_batched_slices, config);
}

std::vector<int> RealClient::batch_upsert_from(
    const std::vector<std::string> &keys, const std::vector<void *> &buffers,
    const std::vector<size_t> &sizes, const ReplicateConfig &config) {
    auto internal_results =
        execute_timed_operation<std::vector<tl::expected<void, ErrorCode>>>(
            [&]() {
                return batch_upsert_from_internal(keys, buffers, sizes, config);
            },
            [](const auto &) { return true; },
            [&](uint64_t latency_us, const auto &ret) {
                std::vector<int> py_results;
                py_results.reserve(ret.size());
                for (const auto &item : ret) {
                    py_results.push_back(to_py_ret(item));
                }
                client_->ObserveTransferOperation(
                    TransferOperationKind::kWrite, "batch_upsert_from",
                    sum_successful_sizes(py_results, sizes), latency_us);
            });
    std::vector<int> results;
    results.reserve(internal_results.size());
    for (const auto &result : internal_results) {
        results.push_back(to_py_ret(result));
    }
    return results;
}

tl::expected<void, ErrorCode> RealClient::upsert_from_dummy_helper(
    const std::string &key, uint64_t dummy_buffer, size_t size,
    const ReplicateConfig &config, const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &context = it->second;

    void *real_buffer = nullptr;
    const MappedShm *last_hit_shm = nullptr;
    if (!map_dummy_buffer_to_real(context, dummy_buffer, size, last_hit_shm,
                                  real_buffer)) {
        LOG(ERROR) << "Dummy buffer at " << dummy_buffer << " (size " << size
                   << ") not found in any mapped shared memory for client "
                   << client_id;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    return upsert_from_internal(key, real_buffer, size, config);
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_upsert_from_dummy_helper(
    const std::vector<std::string> &keys,
    const std::vector<uint64_t> &dummy_buffers,
    const std::vector<size_t> &sizes, const ReplicateConfig &config,
    const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    auto &context = it->second;

    std::vector<void *> buffers;
    buffers.reserve(dummy_buffers.size());
    const MappedShm *last_hit_shm = nullptr;

    for (size_t i = 0; i < dummy_buffers.size(); ++i) {
        void *real_ptr = nullptr;
        if (!map_dummy_buffer_to_real(context, dummy_buffers[i], sizes[i],
                                      last_hit_shm, real_ptr)) {
            LOG(ERROR) << "Dummy buffer at " << dummy_buffers[i] << " (size "
                       << sizes[i]
                       << ") not found in any mapped shared memory for client "
                       << client_id;
            return std::vector<tl::expected<void, ErrorCode>>(
                keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
        }
        buffers.push_back(real_ptr);
    }
    return batch_upsert_from_internal(keys, buffers, sizes, config);
}

tl::expected<void, ErrorCode> RealClient::upsert_parts_internal(
    const std::string &key, std::vector<std::span<const char>> values,
    const ReplicateConfig &config,
    std::shared_ptr<ClientBufferAllocator> client_buffer_allocator) {
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_buffer_allocator) {
        LOG(ERROR) << "Client buffer allocator is not provided";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    size_t total_size = 0;
    for (const auto &value : values) {
        total_size += value.size_bytes();
    }
    if (total_size == 0) {
        LOG(WARNING) << "Attempting to upsert empty data for key: " << key;
        return {};
    }

    auto alloc_result = client_buffer_allocator->allocate(total_size);
    if (!alloc_result) {
        LOG(ERROR)
            << "Failed to allocate buffer for upsert_parts operation, key: "
            << key << ", total size: " << total_size;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto &buffer_handle = *alloc_result;
    size_t offset = 0;
    for (const auto &value : values) {
        auto scatter_result = gather_maybe_device_to_host(
            static_cast<char *>(buffer_handle.ptr()) + offset, value.data(),
            value.size_bytes(), "upsert_parts:" + key);
        if (!scatter_result) {
            return tl::unexpected(scatter_result.error());
        }
        offset += value.size_bytes();
    }

    std::vector<Slice> slices = split_into_slices(buffer_handle);

    auto result = client_->Upsert(key, slices, config);
    if (!result) {
        LOG(ERROR) << "Upsert operation failed with error: "
                   << toString(result.error());
        return tl::unexpected(result.error());
    }
    return {};
}

int RealClient::upsert_parts(const std::string &key,
                             std::vector<std::span<const char>> values,
                             const ReplicateConfig &config) {
    auto result = execute_timed_operation<tl::expected<void, ErrorCode>>(
        [&]() {
            return upsert_parts_internal(key, values, config,
                                         client_buffer_allocator_);
        },
        [](const auto &ret) { return ret.has_value(); },
        [&](uint64_t latency_us, const auto &) {
            client_->ObserveTransferOperation(
                TransferOperationKind::kWrite, "upsert_parts",
                sum_value_sizes(values), latency_us);
        });
    return to_py_ret(result);
}

tl::expected<void, ErrorCode> RealClient::upsert_parts_dummy_helper(
    const std::string &key, std::vector<std::span<const char>> values,
    const ReplicateConfig &config, const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &context = it->second;
    return upsert_parts_internal(key, values, config,
                                 context.client_buffer_allocator);
}

tl::expected<void, ErrorCode> RealClient::upsert_batch_internal(
    const std::vector<std::string> &keys,
    const std::vector<std::span<const char>> &values,
    const ReplicateConfig &config,
    std::shared_ptr<ClientBufferAllocator> client_buffer_allocator) {
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (keys.size() != values.size()) {
        LOG(ERROR) << "Key and value size mismatch";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_buffer_allocator) {
        LOG(ERROR) << "Client buffer allocator is not provided";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::vector<BufferHandle> buffer_handles;
    std::unordered_map<std::string, std::vector<Slice>> batched_slices;
    batched_slices.reserve(keys.size());

    for (size_t i = 0; i < keys.size(); ++i) {
        auto &key = keys[i];
        auto &value = values[i];
        auto alloc_result =
            client_buffer_allocator->allocate(value.size_bytes());
        if (!alloc_result) {
            LOG(ERROR)
                << "Failed to allocate buffer for upsert_batch operation, key: "
                << key << ", value size: " << value.size();
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        auto &buffer_handle = *alloc_result;
        auto scatter_result = gather_maybe_device_to_host(
            buffer_handle.ptr(), value.data(), value.size_bytes(),
            "upsert_batch:" + key);
        if (!scatter_result) {
            return tl::unexpected(scatter_result.error());
        }
        auto slices = split_into_slices(buffer_handle);
        buffer_handles.emplace_back(std::move(*alloc_result));
        batched_slices.emplace(key, std::move(slices));
    }

    // Convert unordered_map to vector format expected by BatchUpsert
    std::vector<std::vector<mooncake::Slice>> ordered_batched_slices;
    ordered_batched_slices.reserve(keys.size());
    for (const auto &key : keys) {
        auto it = batched_slices.find(key);
        if (it != batched_slices.end()) {
            ordered_batched_slices.emplace_back(it->second);
        } else {
            LOG(ERROR) << "Missing slices for key: " << key;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
    }

    auto results = client_->BatchUpsert(keys, ordered_batched_slices, config);

    // Check if any operations failed
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i]) {
            return tl::unexpected(results[i].error());
        }
    }
    return {};
}

tl::expected<void, ErrorCode> RealClient::upsert_batch_dummy_helper(
    const std::vector<std::string> &keys,
    const std::vector<std::span<const char>> &values,
    const ReplicateConfig &config, const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &context = it->second;

    return upsert_batch_internal(keys, values, config,
                                 context.client_buffer_allocator);
}

int RealClient::upsert_batch(const std::vector<std::string> &keys,
                             const std::vector<std::span<const char>> &values,
                             const ReplicateConfig &config) {
    auto result = execute_timed_operation<tl::expected<void, ErrorCode>>(
        [&]() {
            return upsert_batch_internal(keys, values, config,
                                         client_buffer_allocator_);
        },
        [](const auto &ret) { return ret.has_value(); },
        [&](uint64_t latency_us, const auto &) {
            client_->ObserveTransferOperation(
                TransferOperationKind::kWrite, "upsert_batch",
                sum_value_sizes(values), latency_us);
        });
    return to_py_ret(result);
}

// --- End Upsert implementations ---

std::vector<int64_t> RealClient::batch_get_into(
    const std::vector<std::string> &keys, const std::vector<void *> &buffers,
    const std::vector<size_t> &sizes) {
    auto internal_results =
        execute_timed_operation<std::vector<tl::expected<int64_t, ErrorCode>>>(
            [&]() { return batch_get_into_internal(keys, buffers, sizes); },
            [](const auto &) { return true; },
            [&](uint64_t latency_us, const auto &ret) {
                std::vector<int64_t> py_results;
                py_results.reserve(ret.size());
                for (const auto &item : ret) {
                    py_results.push_back(to_py_ret(item));
                }
                client_->ObserveTransferOperation(
                    TransferOperationKind::kRead, "batch_get_into",
                    sum_positive_results(py_results), latency_us);
            });
    std::vector<int64_t> results;
    results.reserve(internal_results.size());

    for (const auto &result : internal_results) {
        results.push_back(to_py_ret(result));
    }

    return results;
}

async_simple::coro::Lazy<std::vector<tl::expected<int64_t, ErrorCode>>>
RealClient::batch_get_into_dummy_helper(
    const std::vector<std::string> &keys,
    const std::vector<uint64_t> &dummy_buffers,
    const std::vector<size_t> &sizes, int32_t device_id,
    const UUID &client_id) {
    // Hold shared_lock for the entire operation to prevent SHM from being
    // unmapped while batch_get_into_internal is using the translated buffers.
    auto lock = std::make_shared<std::shared_lock<std::shared_mutex>>(
        dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        co_return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    auto &context = it->second;

    auto buffers_result =
        map_dummy_addrs_to_real_ptrs(context, dummy_buffers, sizes, client_id);
    if (!buffers_result) {
        co_return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(buffers_result.error()));
    }

    // Run batch_get_into_internal (which may block on offload RPC + SSD I/O)
    // on a dedicated thread pool so the coro_rpc IO thread stays free for ping.
    //
    // Pack everything the worker-thread call needs into a single heap-owned
    // state object so the lambda captures only a raw pointer (trivially
    // copyable, trivially destructible). Avoids GCC 11 coroutine + coro_io
    // double-destruction interactions when non-trivial captures end up in
    // both the OUTER coroutine frame and the post_helper chain.
    struct CallState {
        std::vector<std::string> keys;
        std::vector<size_t> sizes;
        std::vector<void *> buffers;
        std::shared_ptr<std::shared_lock<std::shared_mutex>> lock;
        int32_t device_id;
    };
    auto state = std::make_unique<CallState>();
    state->keys = keys;
    state->sizes = sizes;
    state->buffers = std::move(buffers_result.value());
    state->lock = std::move(lock);
    state->device_id = device_id;

    auto *s = state.get();
    auto try_result = co_await coro_io::post(
        [this, s]() {
#ifdef USE_ASCEND_DIRECT
            auto context_result = set_context_if_needed(protocol, s->device_id,
                                                        "batch_get worker");
            if (!context_result) {
                return std::vector<tl::expected<int64_t, ErrorCode>>(
                    s->keys.size(), tl::unexpected(context_result.error()));
            }
#endif
            return batch_get_into_internal(s->keys, s->buffers, s->sizes);
        },
        GetBlockIoExecutor()->get_asio_executor());
    co_return try_result.value();
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_put_from_multi_buffers_dummy_helper(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<uint64_t>> &dummy_all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    const ReplicateConfig &config, int32_t device_id, const UUID &client_id) {
#ifdef USE_ASCEND_DIRECT
    if (!ContextManager::getInstance().setCurrentContextByPhysicalId(
            device_id)) {
        LOG(ERROR) << "Failed to set context for physical device " << device_id;
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
#endif

    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    auto &context = it->second;

    auto real_buffers_result = map_dummy_nested_addrs_to_real_ptrs(
        context, dummy_all_buffers, all_sizes, keys, client_id);
    if (!real_buffers_result) {
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(real_buffers_result.error()));
    }

    return batch_put_from_multi_buffers_internal(
        keys, real_buffers_result.value(), all_sizes, config);
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_put_from_cuda_ipc_dummy_helper(
    const std::vector<CudaIpcWriteRequest> &requests,
    const ReplicateConfig &config, const UUID &client_id) {
    return batch_write_from_cuda_ipc_dummy_helper(requests, config, client_id,
                                                  false);
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_upsert_from_cuda_ipc_dummy_helper(
    const std::vector<CudaIpcWriteRequest> &requests,
    const ReplicateConfig &config, const UUID &client_id) {
    return batch_write_from_cuda_ipc_dummy_helper(requests, config, client_id,
                                                  true);
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_write_from_cuda_ipc_dummy_helper(
    const std::vector<CudaIpcWriteRequest> &requests,
    const ReplicateConfig &config, const UUID &client_id, bool is_upsert) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return std::vector<tl::expected<void, ErrorCode>>(
            requests.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    const ShmContext &context = it->second;
    const bool has_metadata =
        !requests.empty() && requests[0].metadata.size != 0;
    for (const auto &request : requests) {
        if ((request.metadata.size != 0) != has_metadata) {
            LOG(ERROR) << "Mixed cuda ipc metadata batches are not supported";
            return std::vector<tl::expected<void, ErrorCode>>(
                requests.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
        }
    }

    std::vector<device::CudaIpcBufferMapping> payload_mappings;
    std::vector<std::string> keys;
    std::vector<std::vector<void *>> all_buffers;
    std::vector<std::vector<size_t>> all_sizes;
    payload_mappings.reserve(requests.size());
    keys.reserve(requests.size());
    all_buffers.reserve(requests.size());
    all_sizes.reserve(requests.size());

    const MappedShm *last_hit_shm = nullptr;
    for (const auto &request : requests) {
        auto mapping = device::CudaIpcBufferMapping::Open(request.payload);
        if (!mapping) {
            return std::vector<tl::expected<void, ErrorCode>>(
                requests.size(), tl::unexpected(mapping.error()));
        }
        payload_mappings.push_back(std::move(*mapping));
        void *payload_ptr = payload_mappings.back().ptr();
        keys.push_back(request.key);
        if (has_metadata) {
            void *metadata_ptr = nullptr;
            if (!map_dummy_buffer_to_real(
                    context, request.metadata.ptr,
                    static_cast<size_t>(request.metadata.size), last_hit_shm,
                    metadata_ptr)) {
                LOG(ERROR) << "Dummy metadata buffer at "
                           << request.metadata.ptr << " (size "
                           << request.metadata.size
                           << ") not found in any mapped shared memory, "
                           << "client_id=" << client_id;
                return std::vector<tl::expected<void, ErrorCode>>(
                    requests.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
            }
            all_buffers.push_back({metadata_ptr, payload_ptr});
            all_sizes.push_back({static_cast<size_t>(request.metadata.size),
                                 static_cast<size_t>(request.payload.size)});
        } else {
            all_buffers.push_back({payload_ptr});
            all_sizes.push_back({static_cast<size_t>(request.payload.size)});
        }
    }

    if (is_upsert) {
        return batch_upsert_from_multi_buffers_internal(
            keys, all_buffers, all_sizes, config, true);
    }
    return batch_put_from_multi_buffers_internal(keys, all_buffers, all_sizes,
                                                 config, true);
}

std::vector<tl::expected<int64_t, ErrorCode>>
RealClient::batch_get_into_cuda_ipc_dummy_helper(
    const std::vector<CudaIpcReadRequest> &requests, const UUID &client_id) {
    {
        std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
        if (shm_contexts_.find(client_id) == shm_contexts_.end()) {
            LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
            return std::vector<tl::expected<int64_t, ErrorCode>>(
                requests.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
        }
    }

    std::vector<tl::expected<int64_t, ErrorCode>> results(
        requests.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));

    for (size_t i = 0; i < requests.size(); ++i) {
        const auto &request = requests[i];
        if (request.size == 0) {
            results[i] = 0;
            continue;
        }
        auto mapping = device::CudaIpcBufferMapping::Open(request.destination);
        if (!mapping) {
            results[i] = tl::unexpected(mapping.error());
            continue;
        }
        results[i] = get_into_range_internal(
            request.key, mapping->ptr(), 0,
            static_cast<size_t>(request.source_offset),
            static_cast<size_t>(request.size), false, false);
    }
    return results;
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_upsert_from_multi_buffers_dummy_helper(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<uint64_t>> &dummy_all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    const ReplicateConfig &config, int32_t device_id, const UUID &client_id) {
#ifdef USE_ASCEND_DIRECT
    if (!ContextManager::getInstance().setCurrentContextByPhysicalId(
            device_id)) {
        LOG(ERROR) << "Failed to set context for physical device " << device_id;
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
#endif

    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    auto &context = it->second;

    auto real_buffers_result = map_dummy_nested_addrs_to_real_ptrs(
        context, dummy_all_buffers, all_sizes, keys, client_id);
    if (!real_buffers_result) {
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(real_buffers_result.error()));
    }

    return batch_upsert_from_multi_buffers_internal(
        keys, real_buffers_result.value(), all_sizes, config);
}

std::vector<tl::expected<int64_t, ErrorCode>>
RealClient::batch_get_into_multi_buffers_dummy_helper(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<uint64_t>> &dummy_all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    bool prefer_alloc_in_same_node, int32_t device_id, const UUID &client_id) {
#ifdef USE_ASCEND_DIRECT
    if (!ContextManager::getInstance().setCurrentContextByPhysicalId(
            device_id)) {
        LOG(ERROR) << "Failed to set context for physical device " << device_id;
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
#endif

    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    auto &context = it->second;

    bool all_buffers_are_host = false;
    auto real_buffers_result = map_dummy_nested_addrs_to_real_ptrs(
        context, dummy_all_buffers, all_sizes, keys, client_id,
        &all_buffers_are_host);
    if (!real_buffers_result) {
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(real_buffers_result.error()));
    }

    return batch_get_into_multi_buffers_internal(
        keys, real_buffers_result.value(), all_sizes, prefer_alloc_in_same_node,
        all_buffers_are_host);
}

tl::expected<int64_t, ErrorCode> RealClient::get_into_range_shm_helper(
    const std::string &key, uint64_t dummy_buffer, size_t dst_offset,
    size_t src_offset, size_t size, bool size_is_buffer_capacity,
    bool verify_checksum, const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &context = it->second;

    void *real_buffer = nullptr;
    if (!map_dummy_buffer_range_to_real(context, dummy_buffer, dst_offset, size,
                                        real_buffer)) {
        LOG(ERROR) << "Dummy buffer at " << dummy_buffer
                   << " (dst_offset=" << dst_offset << ", size=" << size
                   << ") not found in any mapped shared memory for client "
                   << client_id;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    return get_into_range_internal(key, real_buffer, 0, src_offset, size,
                                   size_is_buffer_capacity, verify_checksum);
}

std::vector<std::vector<std::vector<tl::expected<int64_t, ErrorCode>>>>
RealClient::get_into_ranges_shm_helper(
    const std::vector<uint64_t> &dummy_buffers,
    const std::vector<std::vector<std::string>> &all_keys,
    const std::vector<std::vector<std::vector<size_t>>> &all_dst_offsets,
    const std::vector<std::vector<std::vector<size_t>>> &all_src_offsets,
    const std::vector<std::vector<std::vector<size_t>>> &all_sizes,
    const std::map<std::string, CachedQueryResultResponse>
        &cached_query_results,
    int32_t device_id, const UUID &client_id) {
#ifdef USE_ASCEND_DIRECT
    if (!ContextManager::getInstance().setCurrentContextByPhysicalId(
            device_id)) {
        LOG(ERROR) << "Failed to set context for physical device " << device_id;
        return std::vector<
            std::vector<std::vector<tl::expected<int64_t, ErrorCode>>>>(
            dummy_buffers.size(),
            std::vector<std::vector<tl::expected<int64_t, ErrorCode>>>(
                1, std::vector<tl::expected<int64_t, ErrorCode>>(
                       1, tl::unexpected(ErrorCode::INVALID_PARAMS))));
    }
#endif

    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return build_ranged_read_internal_error_results(
            dummy_buffers.size(), all_keys, all_dst_offsets,
            ErrorCode::INVALID_PARAMS);
    }

    std::vector<size_t> capacities;
    auto real_buffers_result = map_dummy_addrs_to_real_ptrs(
        it->second, dummy_buffers, std::vector<size_t>(dummy_buffers.size()),
        client_id, &capacities);
    if (!real_buffers_result) {
        return build_ranged_read_internal_error_results(
            dummy_buffers.size(), all_keys, all_dst_offsets,
            real_buffers_result.error());
    }

    auto query_result_cache =
        build_query_result_cache_from_cached_results(cached_query_results);
    return get_into_ranges_internal(
        real_buffers_result.value(), all_keys, all_dst_offsets, all_src_offsets,
        all_sizes, &capacities,
        query_result_cache.empty() ? nullptr : &query_result_cache);
}

std::vector<tl::expected<int64_t, ErrorCode>>
RealClient::batch_get_into_internal(const std::vector<std::string> &keys,
                                    const std::vector<void *> &buffers,
                                    const std::vector<size_t> &sizes) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    if (keys.size() != buffers.size() || keys.size() != sizes.size() ||
        keys.empty()) {
        return batch_get_into_attempt(keys, buffers, sizes, {});
    }
    const auto query_results = client_->BatchQuery(keys);
    return batch_get_into_attempt(keys, buffers, sizes, query_results,
                                  /*backup_read=*/true);
}

std::vector<tl::expected<int64_t, ErrorCode>>
RealClient::batch_get_into_attempt(
    const std::vector<std::string> &keys, const std::vector<void *> &buffers,
    const std::vector<size_t> &sizes,
    const std::vector<tl::expected<QueryResult, ErrorCode>> &query_results,
    bool backup_read) {
    [[maybe_unused]] auto start_time = std::chrono::steady_clock::now();
    // Validate preconditions
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    if (keys.size() != buffers.size() || keys.size() != sizes.size()) {
        LOG(ERROR) << "Input vector sizes mismatch: keys=" << keys.size()
                   << ", buffers=" << buffers.size()
                   << ", sizes=" << sizes.size();
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    const size_t num_keys = keys.size();
    std::vector<tl::expected<int64_t, ErrorCode>> results(num_keys);

    if (num_keys == 0) {
        return results;
    }

    // Process each key individually and prepare for batch transfer
    struct ValidKeyInfo {
        std::string key;
        size_t original_index;
        QueryResult query_result;
        std::vector<Slice> slices;
        uint64_t total_size;
        // LOCAL_DISK reads: the endpoint of the replica chosen above, and of
        // its Backup Read replica (empty: none).
        std::string disk_endpoint;
        std::string backup_endpoint;
    };
    struct DiskKeyInfo {
        std::string key;
        size_t original_index;
        QueryResult query_result;
        Replica::Descriptor replica;
        void *dst_buffer;
        uint64_t total_size;
    };

    std::vector<ValidKeyInfo> valid_operations;
    std::unordered_map<std::string, ValidKeyInfo> valid_local_disk_operations;
    std::vector<DiskKeyInfo> disk_operations;
    valid_operations.reserve(num_keys);

    auto local_endpoints = client_->GetLocalEndpoints();
    for (size_t i = 0; i < num_keys; ++i) {
        const auto &key = keys[i];

        // Handle query failures
        if (!query_results[i]) {
            const auto error = query_results[i].error();
            results[i] = tl::unexpected(error);
            if (error != ErrorCode::OBJECT_NOT_FOUND &&
                error != ErrorCode::REPLICA_IS_NOT_READY) {
                LOG(ERROR) << "Query failed for key '" << key
                           << "': " << toString(error);
            }
            continue;
        }

        // Validate replica list
        auto query_result_values = query_results[i].value();
        if (query_result_values.replicas.empty()) {
            LOG(ERROR) << "Empty replica list for key: " << key;
            results[i] = tl::unexpected(ErrorCode::INVALID_REPLICA);
            continue;
        }

        // Select best replica: prefer local MEMORY, any MEMORY, local NOF,
        // any NOF, LOCAL_DISK, DFS, then DISK.
        const auto *best_replica = SelectReplicaForRead(
            *client_, query_result_values, local_endpoints);
        if (!best_replica) {
            LOG(ERROR) << "No usable replica for key: " << key;
            results[i] = tl::unexpected(ErrorCode::INVALID_REPLICA);
            continue;
        }

        // Calculate required buffer size
        const auto replica = *best_replica;
        uint64_t total_size = calculate_total_size(replica);

        // Validate buffer capacity
        if (sizes[i] < total_size) {
            LOG(ERROR) << "Buffer too small for key '" << key
                       << "': required=" << total_size
                       << ", available=" << sizes[i];
            results[i] = tl::unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }

        if (replica.is_local_disk_replica()) {
            std::vector<Slice> key_slices;
            allocateSlices(key_slices, replica, buffers[i]);
            std::string backup_endpoint;
            if (backup_read) {
                if (const auto *backup = SelectBackupLocalDiskReplica(
                        query_result_values.replicas,
                        query_result_values.replica_heartbeats, replica)) {
                    backup_endpoint =
                        backup->get_local_disk_descriptor().transport_endpoint;
                }
            }
            valid_local_disk_operations.emplace(
                key,
                ValidKeyInfo{
                    .key = key,
                    .original_index = i,
                    .query_result = std::move(query_result_values),
                    .slices = std::move(key_slices),
                    .total_size = total_size,
                    .disk_endpoint =
                        replica.get_local_disk_descriptor().transport_endpoint,
                    .backup_endpoint = std::move(backup_endpoint)});
            results[i] = static_cast<int64_t>(total_size);
            continue;
        }
        if (replica.is_disk_replica() || replica.is_dfs_replica()) {
            // File-backed replicas cannot safely read directly into arbitrary
            // user buffers. Use a contiguous temp buffer, then scatter.
            disk_operations.emplace_back(
                DiskKeyInfo{.key = key,
                            .original_index = i,
                            .query_result = std::move(query_result_values),
                            .replica = replica,
                            .dst_buffer = buffers[i],
                            .total_size = total_size});
            results[i] = static_cast<int64_t>(total_size);
            continue;
        }
        // MEMORY / NOF: RDMA directly to user buffer.
        std::vector<Slice> key_slices;
        allocateSlices(key_slices, replica, buffers[i]);
        valid_operations.push_back(
            {.key = key,
             .original_index = i,
             .query_result = FilterQueryResult(query_result_values, replica),
             .slices = std::move(key_slices),
             .total_size = total_size});

        // Set success result (actual bytes transferred)
        results[i] = static_cast<int64_t>(total_size);
    }

    // Early return if no valid operations
    if (valid_operations.empty() && valid_local_disk_operations.empty() &&
        disk_operations.empty()) {
        return results;
    }

    // Prepare batch transfer data structures
    std::vector<std::string> batch_keys;
    std::vector<QueryResult> batch_query_results;
    std::unordered_map<std::string, std::vector<Slice>> batch_slices;

    batch_keys.reserve(valid_operations.size());
    batch_query_results.reserve(valid_operations.size());

    for (const auto &op : valid_operations) {
        batch_keys.push_back(op.key);
        batch_query_results.push_back(op.query_result);
        batch_slices[op.key] = op.slices;
    }
    if (!valid_operations.empty()) {
        // Execute batch transfer
        const auto batch_get_results =
            client_->BatchGet(batch_keys, batch_query_results, batch_slices);

        // Process transfer results
        for (size_t j = 0; j < batch_get_results.size(); ++j) {
            const auto &op = valid_operations[j];

            if (!batch_get_results[j]) {
                const auto error = batch_get_results[j].error();
                LOG(ERROR) << "BatchGet failed for key '" << op.key
                           << "': " << toString(error);
                results[op.original_index] = tl::unexpected(error);
            }
        }
    }

    // ---- File-backed replicas: BatchGet into temp buffers, then scatter ----
    if (!disk_operations.empty()) {
        std::vector<std::string> disk_batch_keys;
        std::vector<QueryResult> disk_batch_qrs;
        std::unordered_map<std::string, std::vector<Slice>> disk_batch_slices;
        std::vector<size_t> disk_batch_indices;
        std::unordered_map<std::string, std::unique_ptr<BufferHandle>>
            disk_temp_handles;

        for (size_t di = 0; di < disk_operations.size(); ++di) {
            auto &op = disk_operations[di];
            const auto &replica = op.replica;
            const char *replica_type =
                replica.is_dfs_replica() ? "DFS" : "DISK";
            auto alloc_result =
                client_buffer_allocator_->allocate(op.total_size);
            if (!alloc_result) {
                LOG(ERROR) << "Failed to allocate temp buffer for "
                           << replica_type << " read, key: " << op.key
                           << ", size: " << op.total_size;
                results[op.original_index] =
                    tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
                continue;
            }
            auto handle =
                std::make_unique<BufferHandle>(std::move(*alloc_result));
            std::vector<Slice> disk_slices;
            allocateSlices(disk_slices, replica, handle->ptr());
            disk_batch_keys.push_back(op.key);
            disk_batch_qrs.push_back(
                FilterQueryResult(op.query_result, replica));
            disk_batch_slices[op.key] = std::move(disk_slices);
            disk_batch_indices.push_back(di);
            disk_temp_handles.emplace(op.key, std::move(handle));
        }

        if (!disk_batch_keys.empty()) {
            auto disk_results = client_->BatchGet(
                disk_batch_keys, disk_batch_qrs, disk_batch_slices);

            for (size_t di = 0; di < disk_batch_indices.size(); ++di) {
                const auto &key = disk_batch_keys[di];
                auto &op = disk_operations[disk_batch_indices[di]];
                auto handle_it = disk_temp_handles.find(key);
                const char *replica_type =
                    op.replica.is_dfs_replica() ? "DFS" : "DISK";
                if (!disk_results[di]) {
                    LOG(ERROR)
                        << replica_type << " BatchGet failed for key '" << key
                        << "': " << toString(disk_results[di].error());
                    results[op.original_index] =
                        tl::unexpected(disk_results[di].error());
                    continue;
                }
                if (auto r = scatter_host_to_maybe_device(
                        op.dst_buffer,
                        static_cast<char *>(handle_it->second->ptr()),
                        op.total_size,
                        std::string(replica_type) + " read, key: " + key);
                    !r) {
                    results[op.original_index] = tl::make_unexpected(r.error());
                }
            }
        }
    }

    // Prepare batch transfer data structures
    std::unordered_map<std::string,
                       std::unordered_map<std::string, std::vector<Slice>>>
        offload_objects;

    for (const auto &op_it : valid_local_disk_operations) {
        // Group by the endpoint of the replica SelectBestReplica chose: with
        // two LOCAL_DISK replicas the first one in the list is not it.
        auto [store_segment_it, _] =
            offload_objects.try_emplace(op_it.second.disk_endpoint);
        store_segment_it->second.emplace(op_it.first, op_it.second.slices);
    }

    [[maybe_unused]] size_t offload_object_count = 0;
    [[maybe_unused]] auto start_read_store_time =
        std::chrono::steady_clock::now();
    for (auto &offload_objects_it : offload_objects) {
        offload_object_count += offload_objects_it.second.size();
        // Backup Read endpoints of this group's keys.
        std::unordered_map<std::string, std::string> backup_addrs;
        for (const auto &[key, _] : offload_objects_it.second) {
            const auto &op = valid_local_disk_operations.at(key);
            if (!op.backup_endpoint.empty()) {
                backup_addrs.emplace(key, op.backup_endpoint);
            }
        }
        // A key read from either side is checked there, so that bad data
        // from one replica leaves the key to the other.
        const auto &group_objects = offload_objects_it.second;
        const auto verify = [&](const std::string &key) -> ErrorCode {
            const auto &op = valid_local_disk_operations.at(key);
            auto checked = client_->VerifyObjectChecksum(
                key, group_objects.at(key), op.total_size,
                op.query_result.object_checksum);
            return checked ? ErrorCode::OK : checked.error();
        };
        const auto key_outcomes = batch_get_into_offload_object_with_backup(
            offload_objects_it.first, offload_objects_it.second, backup_addrs,
            verify);
        for (const auto &offload_object_it : offload_objects_it.second) {
            const auto &op =
                valid_local_disk_operations.at(offload_object_it.first);
            const auto outcome_it = key_outcomes.find(offload_object_it.first);
            const OffloadReadOutcome outcome = outcome_it != key_outcomes.end()
                                                   ? outcome_it->second
                                                   : OffloadReadOutcome{};
            if (outcome.error != ErrorCode::OK) {
                LOG(ERROR) << "Batch get store object failed for key '"
                           << offload_object_it.first
                           << "' with error: " << outcome.error;
                results[op.original_index] = tl::make_unexpected(outcome.error);
                continue;
            }
            if (outcome.verified) {
                continue;
            }
            auto checksum_result = client_->VerifyObjectChecksum(
                offload_object_it.first, offload_object_it.second,
                op.total_size, op.query_result.object_checksum);
            if (!checksum_result) {
                results[op.original_index] =
                    tl::make_unexpected(checksum_result.error());
            }
        }
    }

    auto end_time = std::chrono::steady_clock::now();
    [[maybe_unused]] auto elapsed_time =
        std::chrono::duration_cast<std::chrono::microseconds>(end_time -
                                                              start_time)
            .count();
    [[maybe_unused]] auto read_store_time =
        std::chrono::duration_cast<std::chrono::microseconds>(
            end_time - start_read_store_time)
            .count();
    // LOG(INFO) << "Time taken for batch_get_into: " << elapsed_time
    //           << "us, read store: " << read_store_time
    //           << "us, with memory key count: " << valid_operations.size()
    //           << ", offload key count: " << offload_object_count;

    return results;
}

std::vector<tl::expected<bool, ErrorCode>> RealClient::batchIsExist_internal(
    const std::vector<std::string> &keys) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<tl::expected<bool, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    if (keys.empty()) {
        LOG(WARNING) << "Empty keys vector provided to batchIsExist_internal";
        return std::vector<tl::expected<bool, ErrorCode>>();
    }

    // Call client BatchIsExist and return the vector<expected> directly
    return client_->BatchIsExist(keys);
}

int RealClient::put_from_with_metadata(const std::string &key, void *buffer,
                                       void *metadata_buffer, size_t size,
                                       size_t metadata_size,
                                       const ReplicateConfig &config) {
    const auto start_time = std::chrono::steady_clock::now();
    // NOTE: The buffer address must resolve to Store-managed registered
    // memory for zero-copy RDMA operations to work correctly
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return -1;
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return -1;
    }

    if (size == 0) {
        LOG(WARNING) << "Attempting to put empty data for key: " << key;
        return 0;
    }

    // Create slices directly from the user buffer
    std::vector<mooncake::Slice> slices =
        split_into_slices(metadata_buffer, metadata_size);
    auto data_slices = split_into_slices(buffer, size);
    slices.insert(slices.end(), data_slices.begin(), data_slices.end());
    auto put_result = client_->Put(key, slices, config);
    if (!put_result) {
        LOG(ERROR) << "Put operation failed with error: "
                   << toString(put_result.error());
        return -toInt(put_result.error());
    }

    client_->ObserveTransferOperation(
        TransferOperationKind::kWrite, "put_from_with_metadata",
        size + metadata_size, elapsed_us_since(start_time));
    return 0;
}

std::vector<int> RealClient::batch_put_from_multi_buffers(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &sizes,
    const ReplicateConfig &config) {
    return batch_put_from_multi_buffers(keys, all_buffers, sizes, config,
                                        false);
}

std::vector<int> RealClient::batch_put_from_multi_buffers(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &sizes,
    const ReplicateConfig &config, bool stage_nonlocal) {
    auto internal_results =
        execute_timed_operation<std::vector<tl::expected<void, ErrorCode>>>(
            [&]() {
                return batch_put_from_multi_buffers_internal(
                    keys, all_buffers, sizes, config, stage_nonlocal);
            },
            [](const auto &) { return true; },
            [&](uint64_t latency_us, const auto &ret) {
                std::vector<int> py_results;
                py_results.reserve(ret.size());
                for (const auto &item : ret) {
                    py_results.push_back(to_py_ret(item));
                }
                client_->ObserveTransferOperation(
                    TransferOperationKind::kWrite,
                    "batch_put_from_multi_buffers",
                    sum_successful_nested_sizes(py_results, sizes), latency_us);
            });
    return ToPyResults(internal_results);
}

std::vector<int> RealClient::batch_get_session_start(
    const std::vector<std::string> &keys) {
    std::vector<int> results(
        keys.size(), static_cast<int>(toInt(ErrorCode::INVALID_PARAMS)));
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return results;
    }
    if (keys.empty()) {
        return {};
    }

    // Master interaction only here: query replicas + lease.
    const auto query_results = client_->BatchQuery(keys);
    auto local_endpoints = client_->GetLocalEndpoints();

    std::lock_guard<std::mutex> lock(session_mutex_);
    for (size_t i = 0; i < keys.size(); ++i) {
        if (!query_results[i]) {
            results[i] = static_cast<int>(toInt(query_results[i].error()));
            get_sessions_.erase(keys[i]);
            continue;
        }

        auto query_result = query_results[i].value();
        if (query_result.IsLeaseExpired()) {
            results[i] = static_cast<int>(toInt(ErrorCode::LEASE_EXPIRED));
            get_sessions_.erase(keys[i]);
            continue;
        }

        const auto *replica =
            SelectCompleteMemoryReplica(query_result.replicas, local_endpoints,
                                        AvoidUnreachableOwners(query_result));
        if (!replica) {
            LOG(ERROR) << "No complete memory replica for key: " << keys[i];
            results[i] = static_cast<int>(toInt(ErrorCode::INVALID_REPLICA));
            get_sessions_.erase(keys[i]);
            continue;
        }

        // QueryResult members are const: erase + emplace (no operator=).
        get_sessions_.erase(keys[i]);
        get_sessions_.emplace(keys[i],
                              FilterQueryResult(query_result, *replica));
        results[i] = 0;
    }
    return results;
}

std::vector<int> RealClient::batch_get_into_multi_buffer_ranges(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    const std::vector<std::vector<size_t>> &all_src_offsets) {
    std::vector<int> results(
        keys.size(), static_cast<int>(toInt(ErrorCode::INVALID_PARAMS)));
    if (!client_ || keys.size() != all_buffers.size() ||
        keys.size() != all_sizes.size() ||
        keys.size() != all_src_offsets.size()) {
        LOG(ERROR) << "Invalid get ranges args";
        return results;
    }

    // No Master RPC here: use cached QueryResult from session start.
    // RealClient owns session state (lease/overflow checks, replica lookup);
    // the actual parallel transfer is delegated to Client.
    std::vector<Replica::Descriptor> replicas;
    std::vector<std::vector<Slice>> slices;
    std::vector<std::vector<uint64_t>> src_offsets;
    std::vector<size_t> idx_map;  // batch entry -> original key index
    std::vector<std::chrono::steady_clock::time_point> lease_deadlines;

    {
        std::lock_guard<std::mutex> lock(session_mutex_);
        auto now = std::chrono::steady_clock::now();
        for (size_t i = 0; i < keys.size(); ++i) {
            const auto &buffers = all_buffers[i];
            const auto &sizes = all_sizes[i];
            const auto &offsets = all_src_offsets[i];
            if (buffers.size() != sizes.size() ||
                buffers.size() != offsets.size()) {
                continue;
            }
            auto it = get_sessions_.find(keys[i]);
            if (it == get_sessions_.end()) {
                continue;
            }
            if (it->second.IsLeaseExpired(now)) {
                get_sessions_.erase(it);
                results[i] = static_cast<int>(toInt(ErrorCode::LEASE_EXPIRED));
                continue;
            }
            // start cached a single complete memory replica via
            // FilterQueryResult.
            const auto &replica = it->second.replicas.front();
            const size_t replica_limit =
                replica.is_memory_replica()
                    ? replica.get_memory_descriptor().buffer_descriptor.size_
                    : 0;
            bool overflow = false;
            std::vector<Slice> entry_slices;
            std::vector<uint64_t> entry_offsets;
            entry_slices.reserve(buffers.size());
            entry_offsets.reserve(buffers.size());
            for (size_t j = 0; j < buffers.size(); ++j) {
                if (replica_limit == 0 ||
                    is_object_range_overflow(offsets[j], sizes[j],
                                             replica_limit)) {
                    overflow = true;
                    break;
                }
                entry_slices.emplace_back(Slice{buffers[j], sizes[j]});
                entry_offsets.push_back(static_cast<uint64_t>(offsets[j]));
            }
            if (overflow) {
                results[i] = static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));
                continue;
            }
            replicas.push_back(replica);
            slices.push_back(std::move(entry_slices));
            src_offsets.push_back(std::move(entry_offsets));
            idx_map.push_back(i);
            lease_deadlines.push_back(it->second.lease_timeout);
        }
    }

    if (replicas.empty()) {
        return results;
    }

    auto transfer =
        client_->BatchTransferReadRanges(replicas, slices, src_offsets);

    // Merge results; drop sessions whose lease expired during the wait.
    {
        std::lock_guard<std::mutex> lock(session_mutex_);
        const auto now = std::chrono::steady_clock::now();
        for (size_t k = 0; k < transfer.size(); ++k) {
            const size_t i = idx_map[k];
            if (transfer[k]) {
                if (now >= lease_deadlines[k]) {
                    results[i] =
                        static_cast<int>(toInt(ErrorCode::LEASE_EXPIRED));
                    get_sessions_.erase(keys[i]);
                } else {
                    results[i] = static_cast<int>(transfer[k].value());
                }
            } else {
                results[i] = static_cast<int>(toInt(transfer[k].error()));
            }
        }
    }
    return results;
}

int RealClient::batch_get_session_end(const std::vector<std::string> &keys) {
    std::lock_guard<std::mutex> lock(session_mutex_);
    for (const auto &key : keys) {
        get_sessions_.erase(key);
    }
    return 0;
}

std::vector<int> RealClient::batch_put_session_start(
    const std::vector<std::string> &keys, const std::vector<size_t> &sizes,
    const ReplicateConfig &config) {
    std::vector<int> results(keys.size(), 0);
    if (!client_ || keys.size() != sizes.size()) {
        LOG(ERROR) << "Invalid batch_put_session_start args";
        return std::vector<int>(
            keys.size(), static_cast<int>(toInt(ErrorCode::INVALID_PARAMS)));
    }
    if (config.group_ids.has_value() &&
        config.group_ids->size() != keys.size()) {
        LOG(ERROR) << "batch_put_session_start: group_ids.size()="
                   << config.group_ids->size()
                   << ", keys.size()=" << keys.size()
                   << ", error=invalid_group_ids";
        return std::vector<int>(
            keys.size(), static_cast<int>(toInt(ErrorCode::INVALID_PARAMS)));
    }

    // Session put only writes MEMORY replicas. Reliable configs that require
    // NoF completion cannot be finalized correctly on this path.
    const auto write_mode = DetermineReplicaWriteMode(config);
    if (config.nof_replica_num > 0 &&
        write_mode != ReplicaWriteMode::FLEXIBLE_DUAL_REPLICA) {
        LOG(ERROR) << "batch_put_session_start rejects reliable NoF configs: "
                   << "session path never writes NoF "
                   << "(nof_replica_num=" << config.nof_replica_num
                   << ", replica_num=" << config.replica_num << ")";
        return std::vector<int>(
            keys.size(), static_cast<int>(toInt(ErrorCode::INVALID_PARAMS)));
    }

    std::vector<std::string> start_keys;
    std::vector<uint64_t> start_sizes;
    std::vector<size_t> start_indices;
    {
        std::lock_guard<std::mutex> lock(session_mutex_);
        for (size_t i = 0; i < keys.size(); ++i) {
            if (put_sessions_.count(keys[i]) != 0) {
                LOG(ERROR) << "Put session already exists for key: " << keys[i];
                results[i] = static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));
                continue;
            }
            start_keys.push_back(keys[i]);
            start_sizes.push_back(static_cast<uint64_t>(sizes[i]));
            start_indices.push_back(i);
        }
    }
    if (start_keys.empty()) {
        return results;
    }

    // start_keys may be a subset when some keys already have sessions; keep
    // group_ids aligned with the filtered key list.
    ReplicateConfig start_config = config;
    if (start_config.group_ids.has_value()) {
        std::vector<std::string> filtered_group_ids;
        filtered_group_ids.reserve(start_indices.size());
        for (size_t idx : start_indices) {
            filtered_group_ids.push_back(start_config.group_ids->at(idx));
        }
        start_config.group_ids = std::move(filtered_group_ids);
    }

    // Same first half as Client::BatchPut (StartBatchPut → master
    // BatchPutStart).
    auto start_responses =
        client_->StartBatchPutForSizes(start_keys, start_sizes, start_config);
    std::vector<std::string> keys_to_revoke;
    std::vector<std::string> hot_keys_to_remove;
    {
        std::lock_guard<std::mutex> lock(session_mutex_);
        for (size_t j = 0; j < start_keys.size(); ++j) {
            const size_t i = start_indices[j];
            if (!start_responses[j]) {
                results[i] =
                    static_cast<int>(toInt(start_responses[j].error()));
                continue;
            }
            auto replicas = std::move(start_responses[j].value());
            if (!HasMemoryReplica(replicas)) {
                hot_keys_to_remove.push_back(keys[i]);
                keys_to_revoke.push_back(keys[i]);
                results[i] =
                    static_cast<int>(toInt(ErrorCode::INVALID_REPLICA));
                continue;
            }
            put_sessions_[keys[i]] = PutSessionEntry{
                .replicas = std::move(replicas),
                .object_size = static_cast<uint64_t>(sizes[i]),
                .write_mode = write_mode,
            };
        }
    }
    // Master RPCs and hot-cache updates run outside session_mutex_.
    if (client_->GetHotCache() && !hot_keys_to_remove.empty()) {
        client_->GetHotCache()->RemoveHotKeys(hot_keys_to_remove);
    }
    if (!keys_to_revoke.empty()) {
        (void)client_->BatchPutRevoke(keys_to_revoke);
    }
    return results;
}

std::vector<int> RealClient::batch_put_from_multi_buffer_ranges(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    const std::vector<std::vector<size_t>> &all_dst_offsets) {
    std::vector<int> results(
        keys.size(), static_cast<int>(toInt(ErrorCode::INVALID_PARAMS)));
    if (!client_ || keys.size() != all_buffers.size() ||
        keys.size() != all_sizes.size() ||
        keys.size() != all_dst_offsets.size()) {
        LOG(ERROR) << "Invalid put ranges args";
        return results;
    }

    // RealClient owns session state (overflow check vs object_size, replica
    // lookup); the parallel replicated transfer is delegated to Client.
    std::vector<std::vector<Replica::Descriptor>> replicas_per_entry;
    std::vector<std::vector<Slice>> slices;
    std::vector<std::vector<uint64_t>> dst_offsets;
    std::vector<size_t> idx_map;  // batch entry -> original key index
    std::vector<std::string> inflight_keys;

    {
        std::lock_guard<std::mutex> lock(session_mutex_);
        for (size_t i = 0; i < keys.size(); ++i) {
            const auto &buffers = all_buffers[i];
            const auto &sizes = all_sizes[i];
            const auto &offsets = all_dst_offsets[i];
            if (buffers.size() != sizes.size() ||
                buffers.size() != offsets.size()) {
                continue;
            }
            auto it = put_sessions_.find(keys[i]);
            if (it == put_sessions_.end() || !it->second.writable) {
                continue;
            }
            bool overflow = false;
            std::vector<Slice> entry_slices;
            std::vector<uint64_t> entry_offsets;
            entry_slices.reserve(buffers.size());
            entry_offsets.reserve(buffers.size());
            for (size_t j = 0; j < buffers.size(); ++j) {
                if (is_object_range_overflow(
                        offsets[j], sizes[j],
                        static_cast<size_t>(it->second.object_size))) {
                    overflow = true;
                    break;
                }
                entry_slices.emplace_back(Slice{buffers[j], sizes[j]});
                entry_offsets.push_back(static_cast<uint64_t>(offsets[j]));
            }
            if (overflow) {
                continue;  // results[i] stays INVALID_PARAMS
            }
            ++it->second.inflight_transfers;
            inflight_keys.push_back(keys[i]);
            replicas_per_entry.push_back(it->second.replicas);
            slices.push_back(std::move(entry_slices));
            dst_offsets.push_back(std::move(entry_offsets));
            idx_map.push_back(i);
        }
    }

    if (replicas_per_entry.empty()) {
        return results;
    }

    // Ensure end/revoke can make progress even if transfer throws.
    struct InflightGuard {
        RealClient *self;
        std::vector<std::string> keys;
        ~InflightGuard() {
            if (!self) {
                return;
            }
            std::lock_guard<std::mutex> lock(self->session_mutex_);
            for (const auto &key : keys) {
                auto it = self->put_sessions_.find(key);
                if (it == self->put_sessions_.end()) {
                    continue;
                }
                if (it->second.inflight_transfers > 0) {
                    --it->second.inflight_transfers;
                }
            }
            self->session_cv_.notify_all();
        }
    } inflight_guard{this, std::move(inflight_keys)};

    auto transfer = client_->BatchTransferWriteRanges(replicas_per_entry,
                                                      slices, dst_offsets);

    for (size_t k = 0; k < transfer.size(); ++k) {
        const size_t i = idx_map[k];
        if (transfer[k]) {
            results[i] = static_cast<int>(transfer[k].value());
        } else {
            results[i] = static_cast<int>(toInt(transfer[k].error()));
        }
    }
    return results;
}

std::vector<int> RealClient::batch_put_session_end(
    const std::vector<std::string> &keys) {
    std::vector<int> results(
        keys.size(), static_cast<int>(toInt(ErrorCode::INVALID_PARAMS)));
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return results;
    }

    // Session put only writes memory replicas (BatchTransferWriteRanges skips
    // NoF). For FLEXIBLE_DUAL_REPLICA, finalize MEMORY then revoke leftover NoF
    // — same split FinalizeBatchPut uses when only memory transfers succeed.
    // Reliable configs with NoF are rejected at session start.
    std::vector<std::string> end_keys;
    std::vector<size_t> end_indices;
    std::vector<char> has_nof;  // parallel to end_keys
    {
        std::unique_lock<std::mutex> lock(session_mutex_);
        for (size_t i = 0; i < keys.size(); ++i) {
            auto it = put_sessions_.find(keys[i]);
            if (it == put_sessions_.end()) {
                results[i] = static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));
                continue;
            }
            bool nof = false;
            for (const auto &replica : it->second.replicas) {
                if (replica.is_nof_replica()) {
                    nof = true;
                    break;
                }
            }
            // Seal first so concurrent range writes cannot start.
            it->second.writable = false;
            // MEMORY+NoF revoke fallback is only valid for flexible dual mode.
            if (nof && it->second.write_mode !=
                           ReplicaWriteMode::FLEXIBLE_DUAL_REPLICA) {
                LOG(ERROR)
                    << "batch_put_session_end: key=" << keys[i]
                    << " has NoF replicas under non-flexible write mode; "
                    << "use batch_put_session_revoke";
                results[i] = static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));
                continue;
            }
            end_keys.push_back(keys[i]);
            end_indices.push_back(i);
            has_nof.push_back(static_cast<char>(nof));
        }
        if (!end_keys.empty()) {
            session_cv_.wait(lock, [&] {
                for (const auto &key : end_keys) {
                    auto it = put_sessions_.find(key);
                    if (it != put_sessions_.end() &&
                        it->second.inflight_transfers > 0) {
                        return false;
                    }
                }
                return true;
            });
        }
    }
    if (end_keys.empty()) {
        return results;
    }

    // Session put path does not compute checksums; leave object_checksum unset.
    std::vector<ObjectMeta> end_metas;
    end_metas.reserve(end_keys.size());
    for (const auto &key : end_keys) {
        end_metas.emplace_back(ObjectMeta{key, std::nullopt});
    }
    auto end_responses = client_->BatchPutEnd(end_metas, ReplicaType::MEMORY);
    if (end_responses.size() != end_keys.size()) {
        // Ambiguous Master state: keep sessions so caller can retry end/revoke.
        for (size_t j = 0; j < end_keys.size(); ++j) {
            results[end_indices[j]] =
                static_cast<int>(toInt(ErrorCode::RPC_FAIL));
        }
        return results;
    }

    std::vector<std::string> nof_revoke_keys;
    std::vector<size_t> nof_revoke_end_indices;
    nof_revoke_keys.reserve(end_keys.size());
    nof_revoke_end_indices.reserve(end_keys.size());
    for (size_t j = 0; j < end_keys.size(); ++j) {
        const size_t i = end_indices[j];
        if (!end_responses[j]) {
            // Keep session for retry/revoke; do not erase on per-key failure.
            results[i] = static_cast<int>(toInt(end_responses[j].error()));
            continue;
        }
        if (has_nof[j]) {
            nof_revoke_keys.push_back(end_keys[j]);
            nof_revoke_end_indices.push_back(j);
            continue;
        }
        {
            std::lock_guard<std::mutex> lock(session_mutex_);
            put_sessions_.erase(end_keys[j]);
        }
        results[i] = 0;
    }

    if (nof_revoke_keys.empty()) {
        return results;
    }

    auto nof_revoke_responses =
        client_->BatchPutRevoke(nof_revoke_keys, ReplicaType::NOF_SSD);
    if (nof_revoke_responses.size() != nof_revoke_keys.size()) {
        for (size_t k = 0; k < nof_revoke_keys.size(); ++k) {
            const size_t j = nof_revoke_end_indices[k];
            results[end_indices[j]] =
                static_cast<int>(toInt(ErrorCode::RPC_FAIL));
            // Keep session: MEMORY end may have succeeded; retry can re-end
            // (idempotent) and re-revoke NoF.
        }
        return results;
    }
    for (size_t k = 0; k < nof_revoke_keys.size(); ++k) {
        const size_t j = nof_revoke_end_indices[k];
        const size_t i = end_indices[j];
        if (!nof_revoke_responses[k] &&
            nof_revoke_responses[k].error() != ErrorCode::OBJECT_NOT_FOUND) {
            results[i] =
                static_cast<int>(toInt(nof_revoke_responses[k].error()));
            continue;
        }
        {
            std::lock_guard<std::mutex> lock(session_mutex_);
            put_sessions_.erase(nof_revoke_keys[k]);
        }
        results[i] = 0;
    }
    return results;
}

std::vector<int> RealClient::batch_put_session_revoke(
    const std::vector<std::string> &keys) {
    std::vector<int> results(
        keys.size(), static_cast<int>(toInt(ErrorCode::INVALID_PARAMS)));
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return results;
    }

    std::vector<std::string> revoke_keys;
    std::vector<size_t> revoke_indices;
    {
        std::unique_lock<std::mutex> lock(session_mutex_);
        for (size_t i = 0; i < keys.size(); ++i) {
            auto it = put_sessions_.find(keys[i]);
            if (it == put_sessions_.end()) {
                results[i] = static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));
                continue;
            }
            // Seal session and wait for outstanding range writes before free.
            it->second.writable = false;
            revoke_keys.push_back(keys[i]);
            revoke_indices.push_back(i);
        }
        if (!revoke_keys.empty()) {
            session_cv_.wait(lock, [&] {
                for (const auto &key : revoke_keys) {
                    auto it = put_sessions_.find(key);
                    if (it != put_sessions_.end() &&
                        it->second.inflight_transfers > 0) {
                        return false;
                    }
                }
                return true;
            });
        }
    }
    if (revoke_keys.empty()) {
        return results;
    }

    // Same path FinalizeBatchPut uses on transfer failure.
    if (client_->GetHotCache() && !revoke_keys.empty()) {
        client_->GetHotCache()->RemoveHotKeys(revoke_keys);
    }
    auto revoke_responses =
        client_->BatchPutRevoke(revoke_keys, ReplicaType::ALL);
    std::lock_guard<std::mutex> lock(session_mutex_);
    if (revoke_responses.size() != revoke_keys.size()) {
        // Ambiguous Master state: keep sessions so caller can retry revoke.
        for (size_t j = 0; j < revoke_keys.size(); ++j) {
            results[revoke_indices[j]] =
                static_cast<int>(toInt(ErrorCode::RPC_FAIL));
        }
        return results;
    }
    for (size_t j = 0; j < revoke_keys.size(); ++j) {
        const size_t i = revoke_indices[j];
        if (!revoke_responses[j]) {
            if (revoke_responses[j].error() == ErrorCode::OBJECT_NOT_FOUND) {
                // Nothing left on Master; drop the local session.
                put_sessions_.erase(revoke_keys[j]);
                results[i] = 0;
            } else {
                // Keep session for retry.
                results[i] =
                    static_cast<int>(toInt(revoke_responses[j].error()));
            }
            continue;
        }
        put_sessions_.erase(revoke_keys[j]);
        results[i] = 0;
    }
    return results;
}

std::vector<int> RealClient::batch_upsert_from_multi_buffers(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &sizes,
    const ReplicateConfig &config) {
    return batch_upsert_from_multi_buffers(keys, all_buffers, sizes, config,
                                           false);
}

std::vector<int> RealClient::batch_upsert_from_multi_buffers(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &sizes,
    const ReplicateConfig &config, bool stage_nonlocal) {
    auto internal_results =
        execute_timed_operation<std::vector<tl::expected<void, ErrorCode>>>(
            [&]() {
                return batch_upsert_from_multi_buffers_internal(
                    keys, all_buffers, sizes, config, stage_nonlocal);
            },
            [](const auto &) { return true; },
            [&](uint64_t latency_us, const auto &ret) {
                auto py_results = ToPyResults(ret);
                client_->ObserveTransferOperation(
                    TransferOperationKind::kWrite,
                    "batch_upsert_from_multi_buffers",
                    sum_successful_nested_sizes(py_results, sizes), latency_us);
            });
    return ToPyResults(internal_results);
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_upsert_from_multi_buffers_internal(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    const ReplicateConfig &config, bool stage_nonlocal) {
    return BatchWriteFromMultiBuffers(client_, keys, all_buffers, all_sizes,
                                      config, client_buffer_allocator_,
                                      stage_nonlocal, &Client::BatchUpsert);
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_put_from_multi_buffers_internal(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    const ReplicateConfig &config, bool stage_nonlocal) {
    return BatchWriteFromMultiBuffers(client_, keys, all_buffers, all_sizes,
                                      config, client_buffer_allocator_,
                                      stage_nonlocal, &Client::BatchPut);
}

std::vector<int> RealClient::batch_get_into_multi_buffers(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    bool prefer_alloc_in_same_node) {
    auto internal_results =
        execute_timed_operation<std::vector<tl::expected<int64_t, ErrorCode>>>(
            [&]() {
                return batch_get_into_multi_buffers_internal(
                    keys, all_buffers, all_sizes, prefer_alloc_in_same_node);
            },
            [](const auto &) { return true; },
            [&](uint64_t latency_us, const auto &ret) {
                std::vector<int> py_results;
                py_results.reserve(ret.size());
                for (const auto &item : ret) {
                    py_results.push_back(to_py_ret(item));
                }
                client_->ObserveTransferOperation(
                    TransferOperationKind::kRead,
                    "batch_get_into_multi_buffers",
                    sum_positive_results(py_results), latency_us);
            });
    std::vector<int> results;
    results.reserve(internal_results.size());

    for (const auto &result : internal_results) {
        results.push_back(to_py_ret(result));
    }
    return results;
}

std::vector<tl::expected<int64_t, ErrorCode>>
RealClient::batch_get_into_multi_buffers_internal(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    bool prefer_alloc_in_same_node, bool all_buffers_are_host) {
    if (!client_ || keys.size() != all_buffers.size() ||
        keys.size() != all_sizes.size() || keys.empty()) {
        return batch_get_into_multi_buffers_attempt(
            keys, all_buffers, all_sizes, prefer_alloc_in_same_node,
            all_buffers_are_host, {});
    }
    const auto query_results = client_->BatchQuery(keys);
    return batch_get_into_multi_buffers_attempt(
        keys, all_buffers, all_sizes, prefer_alloc_in_same_node,
        all_buffers_are_host, query_results);
}

std::vector<tl::expected<int64_t, ErrorCode>>
RealClient::batch_get_into_multi_buffers_attempt(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    bool prefer_alloc_in_same_node, bool all_buffers_are_host,
    const std::vector<tl::expected<QueryResult, ErrorCode>> &query_results) {
    // Validate preconditions
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    if (keys.size() != all_buffers.size() || keys.size() != all_sizes.size()) {
        LOG(ERROR) << "Input vector sizes mismatch: keys=" << keys.size()
                   << ", buffers=" << all_buffers.size()
                   << ", sizes=" << all_sizes.size();
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    const size_t num_keys = keys.size();
    std::vector<tl::expected<int64_t, ErrorCode>> results;
    results.reserve(num_keys);
    if (num_keys == 0) {
        return results;
    }
    // Process each key individually and prepare for batch transfer
    struct ValidKeyInfo {
        std::string key;
        size_t original_index;
        QueryResult query_result;
        std::vector<Slice> slices;
        uint64_t total_size;
    };

    struct DiskKeyInfo {
        std::string key;
        size_t original_index;
        QueryResult query_result;
        std::vector<void *> buffers;
        std::vector<size_t> sizes;
        uint64_t total_size;
        Replica::Descriptor replica;
        bool is_local_disk;  // true=LOCAL_DISK (offload RPC), false=DISK/DFS
                             // (BatchGet)
    };

    std::vector<ValidKeyInfo> valid_operations;
    std::unordered_map<std::string, DiskKeyInfo> valid_local_disk_ops;
    valid_operations.reserve(num_keys);
    auto local_endpoints = client_->GetLocalEndpoints();
    for (size_t i = 0; i < num_keys; ++i) {
        const auto &key = keys[i];
        // Handle query failures
        if (!query_results[i]) {
            const auto error = query_results[i].error();
            results.emplace_back(tl::unexpected(error));
            if (error != ErrorCode::OBJECT_NOT_FOUND) {
                LOG(ERROR) << "Query failed for key '" << key
                           << "': " << toString(error);
            }
            continue;
        }
        // Validate replica list
        auto query_result_values = query_results[i].value();
        if (query_result_values.replicas.empty()) {
            LOG(ERROR) << "Empty replica list for key: " << key;
            results.emplace_back(tl::unexpected(ErrorCode::INVALID_REPLICA));
            continue;
        }
        // Select best replica: prefer local MEMORY, any MEMORY, local NOF,
        // any NOF, LOCAL_DISK, DFS, then DISK. Master may return multiple
        // replicas in any order, so always scan.
        const auto *best_replica = SelectReplicaForRead(
            *client_, query_result_values, local_endpoints);
        if (!best_replica) {
            LOG(ERROR) << "No usable replica for key: " << key;
            results.emplace_back(tl::unexpected(ErrorCode::INVALID_REPLICA));
            continue;
        }
        const auto replica = *best_replica;
        uint64_t total_size = calculate_total_size(replica);
        const auto &sizes = all_sizes[i];
        uint64_t dst_total_size = 0;
        for (auto &size : sizes) {
            dst_total_size += size;
        }
        if (dst_total_size < total_size) {
            LOG(ERROR) << "Buffer too small for key '" << key
                       << "': required=" << total_size
                       << ", available=" << dst_total_size;
            results.emplace_back(tl::unexpected(ErrorCode::INVALID_PARAMS));
            continue;
        }
        // Create slices for this key's buffer
        const auto &buffers = all_buffers[i];
        std::vector<Slice> key_slices;
        key_slices.reserve(buffers.size());
        if (replica.is_memory_replica() || replica.is_nof_replica()) {
            // MEMORY / NOF: RDMA directly to the user buffers.
            for (size_t j = 0; j < buffers.size(); ++j) {
                key_slices.emplace_back(Slice{buffers[j], sizes[j]});
            }
        } else if (replica.is_local_disk_replica() ||
                   replica.is_disk_replica() || replica.is_dfs_replica()) {
            // LOCAL_DISK: GPU buffers passed directly as scatter-gather slices
            // (zero-copy). DISK/DFS use a contiguous temp buffer at read time.
            valid_local_disk_ops.emplace(
                key,
                DiskKeyInfo{.key = key,
                            .original_index = i,
                            .query_result = std::move(query_result_values),
                            .buffers = all_buffers[i],
                            .sizes = all_sizes[i],
                            .total_size = total_size,
                            .replica = replica,
                            .is_local_disk = replica.is_local_disk_replica()});
            results.emplace_back(static_cast<int64_t>(total_size));
            continue;
        } else {
            LOG(ERROR) << "Unsupported replica type for key: " << key;
            results.emplace_back(tl::unexpected(ErrorCode::INVALID_PARAMS));
            continue;
        }

        valid_operations.push_back(
            {.key = key,
             .original_index = i,
             .query_result = FilterQueryResult(query_result_values, replica),
             .slices = std::move(key_slices),
             .total_size = total_size});
        // Set success result (actual bytes transferred)
        results.emplace_back(static_cast<int64_t>(total_size));
    }
    // Early return if no valid operations
    if (valid_operations.empty() && valid_local_disk_ops.empty()) {
        return results;
    }

    // ---- Memory/NOF replica: existing BatchGet path ----
    if (!valid_operations.empty()) {
        std::vector<std::string> batch_keys;
        std::vector<QueryResult> batch_query_results;
        std::unordered_map<std::string, std::vector<Slice>> batch_slices;
        batch_keys.reserve(valid_operations.size());
        batch_query_results.reserve(valid_operations.size());
        for (auto &op : valid_operations) {
            batch_keys.push_back(op.key);
            batch_query_results.push_back(op.query_result);
            batch_slices[op.key] = op.slices;
        }

        auto batch_get_results =
            client_->BatchGet(batch_keys, batch_query_results, batch_slices,
                              prefer_alloc_in_same_node);

        for (size_t j = 0; j < batch_get_results.size(); ++j) {
            const auto &op = valid_operations[j];
            if (!batch_get_results[j]) {
                const auto error = batch_get_results[j].error();
                LOG(ERROR) << "BatchGet failed for key '" << op.key
                           << "': " << toString(error);
                results[op.original_index] = tl::unexpected(error);
            }
        }
    }

    // ---- LOCAL_DISK / file-backed replica read paths ----
    if (!valid_local_disk_ops.empty()) {
        // LOCAL_DISK: pass user GPU buffers directly as scatter-gather slices.
        // vLLM pre-registers all GPU KV-cache memory with TransferEngine via
        // register_buffer(), so the offload RDMA can scatter the on-disk blob
        // into non-contiguous per-layer GPU destinations natively — no temp
        // CPU buffer or H2D copy needed.
        {
            std::unordered_map<
                std::string,
                std::unordered_map<std::string, std::vector<Slice>>>
                offload_objects;

            for (auto &[key, op] : valid_local_disk_ops) {
                if (!op.is_local_disk) continue;
                const auto &replica = op.replica;
                if (!replica.is_local_disk_replica()) {
                    LOG(ERROR)
                        << "No LOCAL_DISK replica found for key: " << key;
                    results[op.original_index] =
                        tl::make_unexpected(ErrorCode::INVALID_REPLICA);
                    continue;
                }
                std::vector<Slice> user_slices;
                user_slices.reserve(op.buffers.size());
                size_t slice_total = 0;
                for (size_t j = 0; j < op.buffers.size(); ++j) {
                    user_slices.push_back(Slice{op.buffers[j], op.sizes[j]});
                    slice_total += op.sizes[j];
                }
                if (slice_total < op.total_size) {
                    LOG(ERROR) << "Slice size too small for key " << key
                               << ": slices=" << slice_total
                               << ", total=" << op.total_size;
                    results[op.original_index] =
                        tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                    continue;
                }
                offload_objects[replica.get_local_disk_descriptor()
                                    .transport_endpoint]
                    .emplace(key, std::move(user_slices));
            }

            for (auto &[endpoint, objects] : offload_objects) {
                if (objects.empty()) continue;
                auto read_result = batch_get_into_offload_object_internal(
                    endpoint, objects, nullptr, all_buffers_are_host);
                // On success: results[original_index] was already pre-filled
                // with total_size when valid_local_disk_ops was built; nothing
                // to update. Only overwrite on failure.
                if (!read_result) {
                    for (auto &[key, slices] : objects) {
                        auto disk_it = valid_local_disk_ops.find(key);
                        if (disk_it == valid_local_disk_ops.end()) continue;
                        LOG(ERROR) << "SSD read failed for key '" << key
                                   << "': " << toString(read_result.error());
                        results[disk_it->second.original_index] =
                            tl::make_unexpected(read_result.error());
                    }
                    continue;
                }
                for (auto &[key, slices] : objects) {
                    auto disk_it = valid_local_disk_ops.find(key);
                    if (disk_it == valid_local_disk_ops.end()) continue;
                    auto &op = disk_it->second;
                    auto checksum_result = client_->VerifyObjectChecksum(
                        key, slices, op.total_size,
                        op.query_result.object_checksum);
                    if (!checksum_result) {
                        results[op.original_index] =
                            tl::make_unexpected(checksum_result.error());
                    }
                }
            }
        }

        // DISK/DFS: one batched BatchGet into temp buffers, then scatter.
        {
            // Scatter temp buffer -> user multi_buffers (GPU or host).
            // Returns false and sets results[original_index] on error.
            auto scatter_to_buffers = [&](const std::string &key, char *src,
                                          const DiskKeyInfo &op) -> bool {
                size_t offset = 0;
                for (size_t j = 0; j < op.buffers.size(); ++j) {
                    if (offset >= op.total_size) break;
                    size_t sz =
                        std::min(op.sizes[j],
                                 static_cast<size_t>(op.total_size - offset));
                    void *dst = op.buffers[j];
                    const char *replica_type =
                        op.replica.is_dfs_replica() ? "DFS" : "DISK";
                    if (auto r = scatter_host_to_maybe_device(
                            dst, src + offset, sz,
                            std::string(replica_type) +
                                " scatter, key: " + key);
                        !r) {
                        results[op.original_index] =
                            tl::make_unexpected(r.error());
                        return false;
                    }
                    offset += sz;
                }
                return true;
            };

            std::vector<std::string> disk_batch_keys;
            std::vector<QueryResult> disk_batch_qrs;
            std::unordered_map<std::string, std::vector<Slice>>
                disk_batch_slices;
            std::vector<std::string> disk_key_order;
            std::unordered_map<std::string, std::unique_ptr<BufferHandle>>
                temp_handles;

            for (auto &[key, op] : valid_local_disk_ops) {
                if (op.is_local_disk) continue;
                const auto &replica = op.replica;
                const char *replica_type =
                    replica.is_dfs_replica() ? "DFS" : "DISK";
                auto alloc_result =
                    client_buffer_allocator_->allocate(op.total_size);
                if (!alloc_result) {
                    LOG(ERROR)
                        << "Failed to allocate temp buffer for " << replica_type
                        << " read, key: " << key << ", size: " << op.total_size;
                    results[op.original_index] =
                        tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
                    continue;
                }
                auto handle =
                    std::make_unique<BufferHandle>(std::move(*alloc_result));
                std::vector<Slice> disk_slices;
                allocateSlices(disk_slices, replica, handle->ptr());
                disk_batch_keys.push_back(key);
                disk_batch_qrs.push_back(
                    FilterQueryResult(op.query_result, replica));
                disk_batch_slices[key] = std::move(disk_slices);
                disk_key_order.push_back(key);
                temp_handles.emplace(key, std::move(handle));
            }

            if (!disk_batch_keys.empty()) {
                auto disk_results = client_->BatchGet(
                    disk_batch_keys, disk_batch_qrs, disk_batch_slices,
                    prefer_alloc_in_same_node);

                for (size_t di = 0; di < disk_key_order.size(); ++di) {
                    const auto &key = disk_key_order[di];
                    auto &op = valid_local_disk_ops.at(key);
                    auto handle_it = temp_handles.find(key);
                    const char *replica_type =
                        op.replica.is_dfs_replica() ? "DFS" : "DISK";
                    if (!disk_results[di]) {
                        LOG(ERROR)
                            << replica_type << " BatchGet failed for key '"
                            << key
                            << "': " << toString(disk_results[di].error());
                        results[op.original_index] =
                            tl::make_unexpected(disk_results[di].error());
                        continue;
                    }
                    if (!scatter_to_buffers(
                            key, static_cast<char *>(handle_it->second->ptr()),
                            op))
                        continue;
                }
            }
            // temp_handles: BufferHandle RAII releases allocator memory
        }
    }

    return results;
}

tl::expected<PingResponse, ErrorCode> RealClient::ping(const UUID &client_id) {
    if (closed_.load()) {
        LOG(ERROR) << "client_id=" << client_id << ", error=client_closed";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    ClientStatus client_status = ClientStatus::OK;
    {
        // Never wait for dummy_client_mutex_ here: a heartbeat stuck behind a
        // writer is what made dummies time out and get expired. Writers hold
        // it only briefly now, and teardown is rejected via closed_ above, so
        // a contended lock reports OK.
        std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_,
                                                 std::try_to_lock);
        if (lock.owns_lock()) {
            if (!client_) {
                LOG(ERROR) << "client_id=" << client_id
                           << ", error=client_not_ready";
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            client_status = client_->is_ping_healthy()
                                ? ClientStatus::OK
                                : ClientStatus::UNDEFINED;
        }
    }

    note_dummy_ping(client_id);
    PodUUID pod_client_id = {client_id.first, client_id.second};
    if (!dummy_client_ping_queue_.push(pod_client_id)) {
        // Queue is full
        LOG(ERROR) << "client_id=" << client_id
                   << ", error=dummy_client_ping_queue_";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return PingResponse(view_version_, client_status);
}

void RealClient::dummy_client_monitor_func() {
    std::unordered_map<UUID, std::chrono::steady_clock::time_point,
                       boost::hash<UUID>>
        client_ttl;
    while (dummy_client_monitor_running_) {
        auto now = std::chrono::steady_clock::now();

        // Update the client ttl
        PodUUID pod_client_id;
        while (dummy_client_ping_queue_.pop(pod_client_id)) {
            UUID client_id = {pod_client_id.first, pod_client_id.second};
            client_ttl[client_id] =
                now + std::chrono::seconds(dummy_client_live_ttl_sec_);
        }

        // Find out expired clients
        std::vector<UUID> expired_clients;
        for (auto it = client_ttl.begin(); it != client_ttl.end();) {
            if (it->second < now) {
                if (dummy_expiry_blocked(it->first)) {
                    // Registrations are in flight or just finished, or the
                    // dummy pinged again; give it another TTL instead of
                    // tearing down segments that may still be (re)published.
                    it->second =
                        now + std::chrono::seconds(dummy_client_live_ttl_sec_);
                    ++it;
                    continue;
                }
                expired_clients.push_back(it->first);
                it = client_ttl.erase(it);
            } else {
                ++it;
            }
        }

        for (auto &client_id : expired_clients) {
            if (globalConfig().ascend_agent_mode) {
                LOG(INFO) << "client_id=" << client_id
                          << ", action=client_expired";
                ascend_unmap_shm_internal(client_id);
                continue;
            }
            if (expire_dummy_client(client_id)) {
                LOG(INFO) << "client_id=" << client_id
                          << ", action=client_expired";
            } else {
                // Cancelled under the lock by a racing registration or ping.
                client_ttl[client_id] =
                    std::chrono::steady_clock::now() +
                    std::chrono::seconds(dummy_client_live_ttl_sec_);
            }
        }

        std::this_thread::sleep_for(
            std::chrono::milliseconds(kDummyClientMonitorSleepMs));
    }
}

int RealClient::start_dummy_client_monitor() {
    // Start client monitor thread in all modes so TTL/heartbeat works
    dummy_client_monitor_running_ = true;
    dummy_client_monitor_thread_ =
        std::thread(&RealClient::dummy_client_monitor_func, this);
    if (!dummy_client_monitor_thread_.joinable()) {
        LOG(ERROR) << "Failed to start dummy_client_monitor_thread";
        return -1;
    }
    LOG(INFO) << "start dummy_client_monitor_thread, ttl_sec="
              << dummy_client_live_ttl_sec_;
    return 0;
}

void RealClient::stop_dummy_client_monitor() {
    dummy_client_monitor_running_ = false;
    if (dummy_client_monitor_thread_.joinable()) {
        dummy_client_monitor_thread_.join();
        LOG(INFO) << "dummy_client_monitor_thread stopped";
    }
}
int RealClient::start_ipc_server() {
    uds_acceptor_ = std::make_unique<UdsAcceptor>(ipc_socket_path_);
    uds_acceptor_->registerHandler([this](UdsConnection &connection) {
        auto timeout_result = connection.setRecvTimeout(kIpcRequestRecvTimeout);
        if (!timeout_result) {
            LOG(ERROR) << timeout_result.error();
            return;
        }

        IpcRequestType req_type;
        if (connection.recvRaw(&req_type, sizeof(req_type)) != 0) {
            LOG(ERROR) << "Failed to read IPC request type";
            return;
        }

        if (req_type == IPC_SHM_REGISTER) {
            handle_ipc_shm_register(connection);
        } else if (req_type == IPC_SHM_FD_REQUEST) {
            handle_ipc_shm_fd_request(connection);
        } else {
            LOG(ERROR) << "Unknown IPC request type: " << req_type;
        }
    });
    auto start_result = uds_acceptor_->start();
    if (!start_result) {
        LOG(ERROR) << start_result.error();
        uds_acceptor_.reset();
        return -1;
    }
    return 0;
}

int RealClient::stop_ipc_server() {
    if (uds_acceptor_) {
        uds_acceptor_->stop();
        uds_acceptor_.reset();
    }
    return 0;
}

void RealClient::handle_ipc_shm_register(UdsConnection &connection) {
    ShmRegisterRequest req;
    int fd = connection.recvFd(&req, sizeof(req));
    if (fd < 0) {
        LOG(ERROR) << "Failed to receive fd for SHM_REGISTER";
        return;
    }

    UUID client_id{req.client_id_first, req.client_id_second};
    note_ipc_activity();
    auto result = map_shm_internal_with_device(
        fd, req.dummy_base_addr, req.shm_size, req.is_local_buffer,
        req.device_id, client_id);

    int status = result.has_value() ? 0 : -1;
    connection.sendRaw(&status, sizeof(status));
}

void RealClient::handle_ipc_shm_fd_request(UdsConnection &connection) {
    ShmFdRequest req;
    if (connection.recvRaw(&req, sizeof(req)) != 0) {
        LOG(ERROR) << "Failed to read ShmFdRequest payload";
        return;
    }

    ShmFdResponse resp{};
    resp.status = -1;
    resp.shm_size = 0;

    // Validate client_id against registered dummy clients
    UUID client_id{req.client_id_first, req.client_id_second};
    {
        std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
        if (shm_contexts_.find(client_id) == shm_contexts_.end()) {
            LOG(ERROR) << "Unregistered client_id in fd request: "
                       << client_id.first << ":" << client_id.second;
            connection.sendRaw(&resp, sizeof(resp));
            return;
        }
    }

    // Currently only SHM_SEG_HOT_CACHE is supported
    if (req.segment_type != SHM_SEG_HOT_CACHE) {
        LOG(ERROR) << "Unknown segment_type: " << req.segment_type;
        connection.sendRaw(&resp, sizeof(resp));
        return;
    }

    if (!client_ || !client_->IsHotCacheEnabled()) {
        LOG(ERROR) << "Hot cache not available for fd request";
        connection.sendRaw(&resp, sizeof(resp));
        return;
    }

    auto hot_cache = client_->GetHotCache();
    auto seg = hot_cache->GetShmSegment();
    if (!seg || seg->fd < 0) {
        LOG(ERROR) << "Hot cache shm segment not available";
        connection.sendRaw(&resp, sizeof(resp));
        return;
    }

    resp.status = 0;
    resp.shm_size = seg->size;

    if (connection.sendFd(seg->fd, &resp, sizeof(resp)) < 0) {
        LOG(ERROR) << "Failed to send hot cache fd to dummy client";
    }
}

std::vector<Replica::Descriptor> RealClient::get_replica_desc(
    const std::string &key) {
    auto query_result = client_->Query(key);
    if (!query_result) {
        std::vector<Replica::Descriptor> replica_list = {};
        if (query_result.error() == ErrorCode::OBJECT_NOT_FOUND ||
            query_result.error() == ErrorCode::REPLICA_IS_NOT_READY) {
            LOG(ERROR) << "Object not found for key: " << key;
        } else {
            LOG(ERROR) << "Query failed for key: " << key
                       << " with error: " << toString(query_result.error());
        }
        return replica_list;
    }
    const std::vector<Replica::Descriptor> &replica_list =
        query_result.value().replicas;
    if (replica_list.empty()) {
        LOG(ERROR) << "Empty replica list for key: " << key;
    }
    return replica_list;
}

std::map<std::string, std::vector<Replica::Descriptor>>
RealClient::batch_get_replica_desc(const std::vector<std::string> &keys) {
    auto query_results = client_->BatchQuery(keys);
    std::map<std::string, std::vector<Replica::Descriptor>> replica_map;
    if (query_results.size() != keys.size()) {
        LOG(ERROR) << "Batch query response size mismatch in "
                      "batch_get_allocated_buffer_desc: expected "
                   << keys.size() << ", got " << query_results.size() << ".";
        return replica_map;
    }

    for (size_t i = 0; i < query_results.size(); ++i) {
        if (query_results[i]) {
            replica_map[keys[i]] = query_results[i].value().replicas;
        } else {
            LOG(ERROR) << "batch_get_replica failed for key: " << keys[i]
                       << " with error: " << toString(query_results[i].error());
        }
    }
    return replica_map;
}

std::vector<CachedQueryResultResponse> RealClient::batch_get_query_results(
    const std::vector<std::string> &keys) {
    if (!client_) {
        LOG(ERROR) << "batch_get_query_results: client not initialized";
        return std::vector<CachedQueryResultResponse>(
            keys.size(), CachedQueryResultResponse(ErrorCode::INVALID_PARAMS));
    }
    auto query_results = client_->BatchQuery(keys);
    std::vector<CachedQueryResultResponse> cached_results;
    cached_results.reserve(keys.size());
    if (query_results.size() != keys.size()) {
        LOG(ERROR) << "Batch query response size mismatch in "
                      "batch_get_query_results: expected "
                   << keys.size() << ", got " << query_results.size() << ".";
        return std::vector<CachedQueryResultResponse>(
            keys.size(), CachedQueryResultResponse(ErrorCode::RPC_FAIL));
    }

    const auto now = std::chrono::steady_clock::now();
    for (const auto &query_result : query_results) {
        cached_results.push_back(
            to_cached_query_result_response(query_result, now));
    }
    return cached_results;
}

std::vector<std::string> RealClient::batch_replica_clear(
    const std::vector<std::string> &keys, const std::string &segment_name) {
    if (!client_) {
        LOG(ERROR) << "batch_replica_clear: client not initialized";
        return {};
    }
    auto result =
        client_->BatchReplicaClear(keys, client_->getClientId(), segment_name);
    if (result) {
        return result.value();
    }
    LOG(ERROR) << "batch_replica_clear failed: " << toString(result.error());
    return {};
}

tl::expected<UUID, ErrorCode> RealClient::create_copy_task(
    const std::string &key, const std::vector<std::string> &targets) {
    return client_->CreateCopyTask(key, targets);
}

tl::expected<UUID, ErrorCode> RealClient::create_move_task(
    const std::string &key, const std::string &source,
    const std::string &target) {
    return client_->CreateMoveTask(key, source, target);
}

tl::expected<QueryTaskResponse, ErrorCode> RealClient::query_task(
    const UUID &task_id) {
    return client_->QueryTask(task_id);
}
async_simple::coro::Lazy<tl::expected<BatchGetOffloadObjectResponse, ErrorCode>>
RealClient::batch_get_offload_object(const std::vector<std::string> &keys,
                                     const std::vector<int64_t> &sizes) {
    // Run SSD I/O on a dedicated thread pool so the coro_rpc IO thread is
    // free to handle ping and other RPCs. Same heap-owned state pattern as
    // batch_get_into_dummy_helper: the lambda captures only a raw pointer.
    struct CallState {
        std::vector<std::string> keys;
        std::vector<int64_t> sizes;
        std::shared_ptr<FileStorage> file_storage;
    };
    if (!offload_service_ready_.load(std::memory_order_acquire)) {
        co_return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto state = std::make_unique<CallState>();
    state->keys = keys;
    state->sizes = sizes;
    state->file_storage = file_storage_;
    auto *s = state.get();
    auto try_result = co_await coro_io::post(
        [s]() { return s->file_storage->BatchGet(s->keys, s->sizes); },
        GetOffloadIoExecutor()->get_asio_executor());
    auto result = try_result.value();
    if (!result) {
        LOG(ERROR) << "Batch get offload object failed,err_code = "
                   << result.error();
        co_return tl::make_unexpected(result.error());
    }
    co_return BatchGetOffloadObjectResponse(
        result.value().batch_id, std::move(result.value().pointers),
        client_->GetSegmentEndpoint(),
        file_storage_->config_.client_buffer_gc_ttl_ms);
}

async_simple::coro::Lazy<BatchGetIntoOffloadObjectResponse>
RealClient::batch_get_into_offload_object(
    const std::vector<std::string> &keys, const std::vector<int64_t> &sizes,
    const std::string &destination_endpoint,
    const std::vector<std::vector<OffloadDestinationSlice>> &destinations) {
    const UUID operation_id = generate_uuid();
    auto response = co_await batch_get_into_offload_object_v2(
        keys, sizes, destination_endpoint, destinations, operation_id);
    co_return BatchGetIntoOffloadObjectResponse{response.error_code};
}

async_simple::coro::Lazy<BatchGetIntoOffloadObjectV2Response>
RealClient::batch_get_into_offload_object_v2(
    const std::vector<std::string> &keys, const std::vector<int64_t> &sizes,
    const std::string &destination_endpoint,
    const std::vector<std::vector<OffloadDestinationSlice>> &destinations,
    const UUID &operation_id) {
    {
        std::lock_guard<std::mutex> lock(remote_restore_mutex_);
        constexpr auto kRestoreRecordTtl = std::chrono::minutes(10);
        constexpr auto kRestoreCleanupInterval = std::chrono::minutes(1);
        const auto now = std::chrono::steady_clock::now();
        if (now - remote_restore_last_cleanup_ >= kRestoreCleanupInterval) {
            for (auto it = remote_restore_operations_.begin();
                 it != remote_restore_operations_.end();) {
                if (it->second.status != RemoteRestoreStatus::RUNNING &&
                    now - it->second.updated_at >= kRestoreRecordTtl) {
                    it = remote_restore_operations_.erase(it);
                } else {
                    ++it;
                }
            }
            remote_restore_last_cleanup_ = now;
        }
        const auto existing = remote_restore_operations_.find(operation_id);
        if (existing != remote_restore_operations_.end()) {
            co_return BatchGetIntoOffloadObjectV2Response{
                existing->second.error_code, operation_id,
                existing->second.status};
        }
        remote_restore_operations_.emplace(operation_id, RemoteRestoreRecord{});
    }

    auto finish_operation = [this, &operation_id](ErrorCode error) {
        const auto status = error == ErrorCode::OK
                                ? RemoteRestoreStatus::SUCCEEDED
                                : RemoteRestoreStatus::FAILED;
        std::lock_guard<std::mutex> lock(remote_restore_mutex_);
        auto &record = remote_restore_operations_[operation_id];
        record.status = status;
        record.error_code = toInt(error);
        record.updated_at = std::chrono::steady_clock::now();
        return BatchGetIntoOffloadObjectV2Response{toInt(error), operation_id,
                                                   status};
    };

    if (!file_storage_) {
        LOG(ERROR) << "Pipelined offload read requested without file storage";
        co_return finish_operation(ErrorCode::INVALID_PARAMS);
    }
    if (!offload_service_ready_.load(std::memory_order_acquire)) {
        // The offload RPC server starts before file storage is initialized.
        co_return finish_operation(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    struct CallState {
        std::vector<std::string> keys;
        std::vector<int64_t> sizes;
        std::string destination_endpoint;
        std::vector<std::vector<OffloadDestinationSlice>> destinations;
        std::shared_ptr<FileStorage> file_storage;
    };
    // The coroutine owns state across co_await. Keep the posted lambda capture
    // trivial to avoid GCC 11 coroutine double-destruction issues.
    auto state = std::make_unique<CallState>();
    state->keys = keys;
    state->sizes = sizes;
    state->destination_endpoint = destination_endpoint;
    state->destinations = destinations;
    state->file_storage = file_storage_;
    auto *s = state.get();
    auto try_result = co_await coro_io::post(
        [s]() {
            return s->file_storage->BatchGetIntoRemote(
                s->keys, s->sizes, s->destination_endpoint, s->destinations);
        },
        GetOffloadIoExecutor()->get_asio_executor());
    try {
        auto result = try_result.value();
        if (!result) {
            LOG(ERROR) << "Pipelined offload read failed, error="
                       << result.error();
            co_return finish_operation(result.error());
        }
    } catch (const std::exception &error) {
        LOG(ERROR) << "Pipelined offload read worker failed: " << error.what();
        co_return finish_operation(ErrorCode::TRANSFER_FAIL);
    } catch (...) {
        LOG(ERROR) << "Pipelined offload read worker failed";
        co_return finish_operation(ErrorCode::TRANSFER_FAIL);
    }
    co_return finish_operation(ErrorCode::OK);
}

OffloadCapabilitiesResponse RealClient::get_offload_capabilities() const {
    return OffloadCapabilitiesResponse{kOffloadCapabilityPipelinedRemoteRead};
}

QueryRemoteRestoreResponse RealClient::fence_remote_restore(
    const UUID &operation_id) {
    std::lock_guard<std::mutex> lock(remote_restore_mutex_);
    auto existing = remote_restore_operations_.find(operation_id);
    if (existing == remote_restore_operations_.end()) {
        // Install a terminal tombstone. If the original RPC arrives after this
        // fence, its handler observes FAILED and cannot start a late WRITE.
        auto [it, inserted] = remote_restore_operations_.emplace(
            operation_id,
            RemoteRestoreRecord{RemoteRestoreStatus::FAILED,
                                toInt(ErrorCode::RPC_FAIL),
                                std::chrono::steady_clock::now()});
        (void)inserted;
        existing = it;
    }
    return QueryRemoteRestoreResponse{existing->second.error_code,
                                      existing->second.status};
}

bool RealClient::release_offload_buffer(uint64_t batch_id) {
    if (!offload_service_ready_.load(std::memory_order_acquire) ||
        !file_storage_) {
        LOG(WARNING)
            << "release_offload_buffer called but file_storage_ is null";
        return false;
    }
    return file_storage_->ReleaseBuffer(batch_id);
}

bool RealClient::can_use_pinned_restore_arena(
    const std::string &target_rpc_service_addr,
    const std::unordered_map<std::string, std::vector<Slice>> &objects) const {
    if (!file_storage_ || target_rpc_service_addr != local_rpc_addr ||
        !file_storage_->HasPinnedRestoreArena()) {
        return false;
    }
    auto accelerators = device::GetAcceleratorRegistry().RuntimeAccelerators();
    bool has_data = false;
    for (const auto &object : objects) {
        for (const auto &slice : object.second) {
            if (slice.size && !accelerators.FindDeviceForPointer(slice.ptr)) {
                return false;
            }
            has_data |= slice.size != 0;
        }
    }
    return has_data;
}

tl::expected<void, ErrorCode>
RealClient::batch_get_into_offload_object_internal(
    const std::string &target_rpc_service_addr,
    std::unordered_map<std::string, std::vector<Slice>> &objects,
    const OffloadReadRange *read_range, bool destinations_are_host) {
    offload_rpc_read_count_.fetch_add(1, std::memory_order_relaxed);
    auto start_time = std::chrono::steady_clock::now();
    std::vector<std::string> keys;
    std::vector<std::string> storage_keys;
    std::vector<int64_t> sizes;
    uint64_t total_bytes = 0;
    if (read_range && objects.size() != 1) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const TenantId tenant_id(client_->tenant_id());
    for (const auto &object_it : objects) {
        keys.emplace_back(object_it.first);
        storage_keys.emplace_back(tenant_id.MakeScopedKey(object_it.first));
        uint64_t total = 0;
        for (const auto &slice : object_it.second) {
            if (slice.size > std::numeric_limits<uint64_t>::max() - total) {
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            total += slice.size;
        }
        if (total > uint64_t(std::numeric_limits<int64_t>::max())) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        int64_t storage_size = static_cast<int64_t>(total);
        if (read_range) {
            storage_size = read_range->restore_size;
            if (storage_size < 0 ||
                read_range->source_offset > uint64_t(storage_size) ||
                total > uint64_t(storage_size) - read_range->source_offset) {
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
        }
        sizes.emplace_back(storage_size);
        if (total > std::numeric_limits<uint64_t>::max() - total_bytes) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        total_bytes += total;
    }

    const bool local_memcpy_available =
        file_storage_ && target_rpc_service_addr == local_rpc_addr &&
        client_->CanUseLocalMemcpy(client_->GetSegmentEndpoint());
    static const bool enable_pipelined_local_read =
        Environ::GetBool("MOONCAKE_OFFLOAD_PIPELINED_LOCAL_READ", false);
    const bool enable_pipelined_remote_read = IsPipelinedRemoteReadEnabled();

    // DummyClient provides an exact host/device classification from its mapped
    // SHM regions. Direct clients do not, so inspect pointers against
    // registered accelerator runtimes before selecting the host-only memcpy
    // path.
    bool detected_host_destinations = false;
    bool host_detection_attempted = false;
    size_t accelerator_count = 0;
    size_t inspected_destination_slices = 0;
    if ((enable_pipelined_local_read || enable_pipelined_remote_read) &&
        !destinations_are_host) {
        auto runtime_accelerators =
            device::GetAcceleratorRegistry().RuntimeAccelerators();
        accelerator_count = runtime_accelerators.Devices().size();
        if (accelerator_count > 0) {
            host_detection_attempted = true;
            detected_host_destinations = true;
            for (const auto &[key, slices] : objects) {
                (void)key;
                for (const auto &slice : slices) {
                    ++inspected_destination_slices;
                    if (!slice.ptr ||
                        runtime_accelerators.FindDeviceForPointer(slice.ptr)) {
                        detected_host_destinations = false;
                        break;
                    }
                }
                if (!detected_host_destinations) break;
            }
        }
    }
    const bool effective_host_destinations =
        destinations_are_host || detected_host_destinations;
    const bool use_pipelined_local_read =
        read_range == nullptr && local_memcpy_available &&
        effective_host_destinations && enable_pipelined_local_read;
    const bool use_pipelined_remote_read =
        read_range == nullptr && client_requester_ &&
        target_rpc_service_addr != local_rpc_addr &&
        enable_pipelined_remote_read &&
        client_requester_->supports_pipelined_remote_read(
            target_rpc_service_addr);

    static const bool profile_timing =
        Environ::GetBool("MOONCAKE_OFFLOAD_PROFILE_TIMING", false);
    if (profile_timing &&
        (enable_pipelined_local_read || enable_pipelined_remote_read)) {
        static auto *profile = new OffloadProfileSite("pipelined_read_gate");
        profile->Record(
            {{"local_memcpy_available", local_memcpy_available},
             {"supplied_host_destinations", destinations_are_host},
             {"host_detection_attempted", host_detection_attempted},
             {"detected_host_destinations", detected_host_destinations},
             {"effective_host_destinations", effective_host_destinations},
             {"accelerator_count", accelerator_count},
             {"inspected_slices", inspected_destination_slices},
             {"local_selected", use_pipelined_local_read},
             {"remote_selected", use_pipelined_remote_read}});
    }

    if (use_pipelined_local_read) {
        std::vector<std::vector<Slice>> destinations;
        destinations.reserve(keys.size());
        for (const auto &key : keys) {
            auto object_it = objects.find(key);
            if (object_it == objects.end()) {
                LOG(ERROR) << "Missing pipelined local-read destination for "
                              "key: "
                           << key;
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            destinations.push_back(object_it->second);
        }

        auto result =
            file_storage_->BatchGetInto(storage_keys, sizes, destinations);
        const auto elapsed_us = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - start_time)
                .count());
        if (elapsed_us >= OffloadSlowLogThresholdUs()) {
            LOG(WARNING) << "Slow pipelined local SSD read: " << elapsed_us
                         << "us, key size: " << objects.size()
                         << ", bytes: " << total_bytes << ".";
        } else {
            VLOG(1) << "Time taken for pipelined local SSD read: " << elapsed_us
                    << "us, key size: " << objects.size()
                    << ", bytes: " << total_bytes << ".";
        }
        return result;
    }

    if (use_pipelined_remote_read) {
        std::vector<std::vector<OffloadDestinationSlice>> destinations;
        destinations.reserve(keys.size());
        for (const auto &key : keys) {
            auto object_it = objects.find(key);
            if (object_it == objects.end()) {
                LOG(ERROR) << "Missing pipelined remote-read destination for "
                              "key: "
                           << key;
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            std::vector<OffloadDestinationSlice> object_destinations;
            object_destinations.reserve(object_it->second.size());
            for (const auto &slice : object_it->second) {
                object_destinations.push_back(OffloadDestinationSlice{
                    .pointer = static_cast<uint64_t>(
                        reinterpret_cast<uintptr_t>(slice.ptr)),
                    .size = static_cast<uint64_t>(slice.size),
                });
            }
            destinations.push_back(std::move(object_destinations));
        }

        const UUID operation_id = generate_uuid();
        auto result = client_requester_->batch_get_into_offload_object_v2(
            target_rpc_service_addr, storage_keys, sizes,
            client_->GetSegmentEndpoint(), destinations, operation_id);
        ErrorCode remote_error = ErrorCode::RPC_FAIL;
        auto fence_operation = [&]()
            -> tl::expected<QueryRemoteRestoreResponse, ErrorCode> {
            size_t failed_queries = 0;
            while (true) {
                auto fenced = client_requester_->fence_remote_restore(
                    target_rpc_service_addr, operation_id);
                if (fenced &&
                    fenced->status != RemoteRestoreStatus::RUNNING) {
                    return fenced;
                }
                if (!fenced) {
                    ++failed_queries;
                    if (failed_queries == 1 || failed_queries % 10 == 0) {
                        LOG(WARNING)
                            << "Failed to fence remote SSD restore operation "
                            << operation_id << " at "
                            << target_rpc_service_addr
                            << ", error=" << fenced.error()
                            << ", attempts=" << failed_queries;
                    }
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
            }
        };
        if (!result) {
            LOG(ERROR) << "Pipelined remote SSD read RPC failed for "
                       << target_rpc_service_addr
                       << ", error=" << result.error()
                       << "; fencing operation " << operation_id;
            // A transport failure does not reveal whether the owner already
            // started writing. Querying also installs a tombstone when the
            // operation is unknown, which prevents a delayed RPC from starting
            // after we reuse the destination through the fallback path.
            auto fenced = fence_operation();
            if (fenced->status == RemoteRestoreStatus::SUCCEEDED) {
                return {};
            }
            remote_error = fromInt(fenced->error_code);
        } else if (result->status == RemoteRestoreStatus::RUNNING) {
            auto fenced = fence_operation();
            result = BatchGetIntoOffloadObjectV2Response{
                fenced->error_code, operation_id, fenced->status};
            remote_error = fromInt(fenced->error_code);
        } else {
            remote_error = fromInt(result->error_code);
        }
        if (remote_error == ErrorCode::OK) {
            const auto elapsed_us = static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - start_time)
                    .count());
            if (elapsed_us >= OffloadSlowLogThresholdUs()) {
                LOG(WARNING) << "Slow pipelined remote SSD read: " << elapsed_us
                             << "us, key size: " << objects.size()
                             << ", bytes: " << total_bytes << ".";
            } else {
                VLOG(1) << "Time taken for pipelined remote SSD read: "
                        << elapsed_us << "us, key size: " << objects.size()
                        << ", bytes: " << total_bytes << ".";
            }
            return {};
        }
        // An application response is sent only after the owner has waited for
        // every submitted WRITE, so re-reading through the old path is safe.
        LOG(WARNING) << "Pipelined remote SSD read failed cleanly for "
                     << target_rpc_service_addr
                     << "; falling back to staged pull, error=" << remote_error;
    }

    const bool local_batch =
        can_use_pinned_restore_arena(target_rpc_service_addr, objects);
    std::optional<FileStorage::LocalBatchResult> local_owner;
    auto response =
        [&]() -> tl::expected<BatchGetOffloadObjectResponse, ErrorCode> {
        if (!local_batch) {
            return client_requester_->batch_get_offload_object(
                target_rpc_service_addr, storage_keys, sizes);
        }
        auto result = file_storage_->BatchGetLocal(storage_keys, sizes);
        if (!result) return tl::make_unexpected(result.error());
        local_owner.emplace(std::move(result.value()));
        return BatchGetOffloadObjectResponse(0,
                                             std::move(local_owner->pointers),
                                             client_->GetSegmentEndpoint(), 0);
    }();
    if (!response) {
        LOG(ERROR) << "Batch get offload object failed with error: "
                   << response.error();
        return tl::make_unexpected(response.error());
    }

    const auto release_buffer = [&]() {
        if (!local_batch) {
            client_requester_->release_offload_buffer(target_rpc_service_addr,
                                                      response->batch_id);
        }
    };
    struct ReleaseGuard {
        const decltype(release_buffer) &release;
        ~ReleaseGuard() { release(); }
    } release_guard{release_buffer};
    if (response->pointers.size() != keys.size()) {
        LOG(ERROR) << "Pointer count mismatch from owner: expected="
                   << keys.size() << ", got=" << response->pointers.size();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (read_range) {
        if (response->pointers[0] >
            std::numeric_limits<uint64_t>::max() - read_range->source_offset) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        response->pointers[0] += read_range->source_offset;
    }
    auto result = client_->BatchGetOffloadObject(
        response->transfer_engine_addr, keys, response->pointers, objects,
        local_batch ? OffloadBufferAccess::kLocalAddress
                    : OffloadBufferAccess::kTransferEngine);
    auto end_time = std::chrono::steady_clock::now();
    auto elapsed_time = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(end_time -
                                                              start_time)
            .count());
    if (elapsed_time * 1000 >= OffloadSlowLogThresholdUs()) {
        LOG(WARNING) << "Slow batch_get_into_offload_object_internal: "
                     << elapsed_time << "ms, with target_rpc_service_addr: "
                     << target_rpc_service_addr
                     << ", key size: " << objects.size()
                     << ", batch_id: " << response->batch_id
                     << ", gc ttl: " << response->gc_ttl_ms << "ms.";
    } else {
        VLOG(1) << "Time taken for batch_get_into_offload_object_internal: "
                << elapsed_time << "ms, with target_rpc_service_addr: "
                << target_rpc_service_addr << ", key size: " << objects.size()
                << ", batch_id: " << response->batch_id
                << ", gc ttl: " << response->gc_ttl_ms << "ms.";
    }

    if (!result) {
        LOG(ERROR) << "Batch get into offload object failed with error: "
                   << result.error();
        return result;
    }
    if (!local_batch && elapsed_time >= response->gc_ttl_ms) {
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_LEASE);
    }
    return {};
}

std::unordered_map<std::string, RealClient::OffloadReadOutcome>
RealClient::batch_get_into_offload_object_with_backup(
    const std::string &primary_addr,
    std::unordered_map<std::string, std::vector<Slice>> &objects,
    const std::unordered_map<std::string, std::string> &backup_addrs,
    const std::function<ErrorCode(const std::string &)> &verify) {
    std::unordered_map<std::string, OffloadReadOutcome> outcomes;
    for (const auto &[key, _] : objects) {
        outcomes[key];
    }
    const auto whole = [&]() {
        auto result =
            batch_get_into_offload_object_internal(primary_addr, objects);
        if (!result) {
            for (auto &[_, outcome] : outcomes) {
                outcome.error = result.error();
            }
        }
        return outcomes;
    };
    // Only the staged remote read keeps the destination untouched until the
    // second phase; pipelined and local reads write it directly.
    if (backup_addrs.empty() || !backup_read_policy_->enabled() ||
        !client_requester_ || primary_addr == local_rpc_addr ||
        (IsPipelinedRemoteReadEnabled() &&
         client_requester_->supports_pipelined_remote_read(primary_addr))) {
        return whole();
    }

    const TenantId tenant_id(client_->tenant_id());
    std::vector<std::string> keys;
    std::vector<std::string> storage_keys;
    std::vector<int64_t> sizes;
    for (const auto &[key, slices] : objects) {
        uint64_t size = 0;
        for (const auto &slice : slices) size += slice.size;
        keys.push_back(key);
        storage_keys.push_back(tenant_id.MakeScopedKey(key));
        sizes.push_back(static_cast<int64_t>(size));
    }

    // A first-phase RPC in flight. It is a coroutine, not a thread, and may
    // outlive this read (an owner that stopped answering): its callback
    // holds the shared state, records the latency, gives back the in-flight
    // slot, and releases a buffer nobody needs any more.
    struct Batch {
        std::string addr;
        std::vector<size_t> keys;  // indices into `keys`
        // When the first phase was sent: the owner's GC TTL runs from then.
        std::chrono::steady_clock::time_point start;
        bool done{false};
        bool processed{false};
        bool abandoned{false};  // every key settled: release on arrival
        tl::expected<BatchGetOffloadObjectResponse, ErrorCode> response{
            tl::make_unexpected(ErrorCode::RPC_FAIL)};
    };
    struct Shared {
        std::mutex mutex;
        std::condition_variable cv;
        std::vector<std::shared_ptr<Batch>> batches;
    };
    auto shared = std::make_shared<Shared>();
    auto requester = client_requester_;
    // Sends the first phase of `indices` to `addr`.
    const auto launch = [&](const std::string &addr,
                            std::vector<size_t> indices) {
        auto batch = std::make_shared<Batch>();
        batch->addr = addr;
        batch->keys = std::move(indices);
        batch->start = std::chrono::steady_clock::now();
        std::vector<std::string> batch_keys;
        std::vector<int64_t> batch_sizes;
        for (const size_t i : batch->keys) {
            batch_keys.push_back(storage_keys[i]);
            batch_sizes.push_back(sizes[i]);
        }
        {
            std::lock_guard<std::mutex> lock(shared->mutex);
            shared->batches.push_back(batch);
        }
        // Runs on an RPC I/O thread (or inline, when the RPC fails at
        // once): no blocking, no synchronous RPC.
        requester->batch_get_offload_object_async(
            addr, std::move(batch_keys), std::move(batch_sizes),
            [shared, batch,
             requester](tl::expected<BatchGetOffloadObjectResponse, ErrorCode>
                            response) {
                bool release_now = false;
                uint64_t batch_id = 0;
                {
                    std::lock_guard<std::mutex> lock(shared->mutex);
                    batch->response = std::move(response);
                    batch->done = true;
                    release_now =
                        batch->abandoned && batch->response.has_value();
                    if (release_now) {
                        batch_id = batch->response->batch_id;
                    }
                }
                shared->cv.notify_all();
                if (release_now) {
                    requester->release_offload_buffer_async(batch->addr,
                                                            batch_id);
                }
            });
        offload_rpc_read_count_.fetch_add(1, std::memory_order_relaxed);
    };

    std::vector<size_t> all(keys.size());
    for (size_t i = 0; i < all.size(); ++i) all[i] = i;
    launch(primary_addr, all);
    OffloadReadRace race;
    race.AddBatch(all);

    // Wait for the primary until the threshold, or until it answers; then
    // send the backups if it is still running (a hedge) or answered with an
    // error (in its place, at once).
    {
        std::unique_lock<std::mutex> lock(shared->mutex);
        shared->cv.wait_for(lock, backup_read_policy_->threshold(),
                            [&] { return shared->batches[0]->done; });
    }
    BackupTrigger trigger = BackupTrigger::kNone;
    {
        std::unique_lock<std::mutex> lock(shared->mutex);
        const auto &primary = *shared->batches[0];
        trigger = BackupTriggerOf(primary.done, primary.response.has_value());
    }
    const bool backed_up = trigger != BackupTrigger::kNone;
    auto *metric = client_->GetFailoverMetricPtr();
    if (backed_up) {
        std::unordered_map<std::string, std::vector<size_t>> by_endpoint;
        for (size_t i = 0; i < keys.size(); ++i) {
            auto it = backup_addrs.find(keys[i]);
            if (it != backup_addrs.end() && it->second != primary_addr) {
                by_endpoint[it->second].push_back(i);
            }
        }
        for (auto &[addr, indices] : by_endpoint) {
            if (metric) {
                (trigger == BackupTrigger::kSlow
                     ? metric->backup_read_on_slow
                     : metric->backup_read_on_failure)
                    .inc();
            }
            race.AddBatch(indices);
            launch(addr, std::move(indices));
        }
    }

    // Releases go off the read path once a race is on.
    const auto release = [&](const std::string &addr, uint64_t batch_id) {
        if (!backed_up) {
            requester->release_offload_buffer(addr, batch_id);
            return;
        }
        requester->release_offload_buffer_async(addr, batch_id);
    };

    // Per key: the error of its last failed attempt.
    std::vector<ErrorCode> last_error(keys.size(), ErrorCode::OK);
    std::vector<bool> verified(keys.size(), false);
    const auto note_failure = [&](size_t i, ErrorCode error) {
        last_error[i] = error;
    };
    std::vector<size_t> failed;
    // Reads `take` from batch `b`, which answered: the second phase, then
    // the checksum. A key counts as read only when both succeed; one that
    // fails is left to another batch that can still answer it.
    const auto read_from = [&](size_t b, Batch &batch,
                               const std::vector<size_t> &take) {
        const auto &response = *batch.response;
        std::vector<ErrorCode> errors(take.size(), ErrorCode::OK);
        if (response.pointers.size() != batch.keys.size()) {
            std::fill(errors.begin(), errors.end(), ErrorCode::INVALID_PARAMS);
        } else {
            std::vector<std::string> take_keys;
            std::vector<uint64_t> take_pointers;
            std::unordered_map<std::string, std::vector<Slice>> take_objects;
            for (const size_t i : take) {
                const size_t position = static_cast<size_t>(
                    std::find(batch.keys.begin(), batch.keys.end(), i) -
                    batch.keys.begin());
                take_keys.push_back(keys[i]);
                take_pointers.push_back(response.pointers[position]);
                take_objects.emplace(keys[i], objects.at(keys[i]));
            }
            auto result = client_->BatchGetOffloadObject(
                response.transfer_engine_addr, take_keys, take_pointers,
                take_objects, OffloadBufferAccess::kTransferEngine);
            const auto elapsed_ms = static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::steady_clock::now() - batch.start)
                    .count());
            const ErrorCode error = !result ? result.error()
                                    : elapsed_ms >= response.gc_ttl_ms
                                        ? ErrorCode::OBJECT_HAS_LEASE
                                        : ErrorCode::OK;
            std::fill(errors.begin(), errors.end(), error);
            for (size_t k = 0; k < take.size(); ++k) {
                if (errors[k] == ErrorCode::OK && verify) {
                    errors[k] = verify(keys[take[k]]);
                    verified[take[k]] = true;
                }
            }
        }
        bool read_any = false;
        for (size_t k = 0; k < take.size(); ++k) {
            const size_t i = take[k];
            if (errors[k] == ErrorCode::OK) {
                last_error[i] = ErrorCode::OK;
                read_any = true;
            } else {
                note_failure(i, errors[k]);
            }
            race.Read(i, errors[k] == ErrorCode::OK, &failed);
        }
        if (b != 0 && read_any && metric) metric->backup_read_won.inc();
    };
    while (!race.AllSettled()) {
        std::shared_ptr<Batch> answered;
        size_t index = 0;
        {
            std::unique_lock<std::mutex> lock(shared->mutex);
            shared->cv.wait(lock, [&] {
                for (size_t b = 0; b < shared->batches.size(); ++b) {
                    if (shared->batches[b]->done &&
                        !shared->batches[b]->processed) {
                        return true;
                    }
                }
                return false;
            });
            for (size_t b = 0; b < shared->batches.size(); ++b) {
                if (shared->batches[b]->done &&
                    !shared->batches[b]->processed) {
                    answered = shared->batches[b];
                    answered->processed = true;
                    index = b;
                    break;
                }
            }
        }
        if (!answered->response.has_value()) {
            for (const size_t i : answered->keys) {
                if (!race.IsSettled(i)) {
                    note_failure(i, answered->response.error());
                }
            }
        }
        const auto take =
            race.Answer(index, answered->response.has_value(), &failed);
        if (!take.empty()) {
            read_from(index, *answered, take);
        }
        if (answered->response.has_value()) {
            release(answered->addr, answered->response->batch_id);
        }
        // Batches whose keys are all settled are not read from: one that
        // answered already is released now, one still in flight releases
        // its buffer when it answers (or the owner's GC TTL frees it).
        std::vector<std::shared_ptr<Batch>> to_release;
        {
            std::lock_guard<std::mutex> lock(shared->mutex);
            for (size_t b = 0; b < shared->batches.size(); ++b) {
                auto &batch = shared->batches[b];
                if (batch->processed || !race.Releasable(b)) {
                    continue;
                }
                batch->processed = true;
                if (!batch->done) {
                    batch->abandoned = true;
                } else if (batch->response.has_value()) {
                    to_release.push_back(batch);
                }
            }
        }
        for (const auto &batch : to_release) {
            release(batch->addr, batch->response->batch_id);
        }
    }
    for (size_t i = 0; i < keys.size(); ++i) {
        auto &outcome = outcomes[keys[i]];
        outcome.error = last_error[i];
        outcome.verified = verified[i];
    }
    return outcomes;
}

namespace {

constexpr std::chrono::milliseconds kPeerConnectTimeout{3000};
// A probe of a peer found unreachable: an empty call on a connection of its
// own, answered at once by a live peer.
constexpr std::chrono::milliseconds kPeerProbeTimeout{1000};

async_simple::coro::Lazy<bool> ProbePeer(
    std::string client_addr, coro_rpc::coro_rpc_client::config client_config) {
    client_config.connect_timeout_duration = kPeerProbeTimeout;
    client_config.request_timeout_duration = kPeerProbeTimeout;
    coro_rpc::coro_rpc_client client(
        GetStoreRpcClientIoContextPool().get_executor(),
        std::move(client_config));
    bool answered = false;
    if (!co_await client.connect(client_addr, kPeerProbeTimeout)) {
        auto result =
            co_await client.call<&RealClient::get_offload_capabilities>();
        answered = result.has_value();
    }
    client.close();
    co_return answered;
}

}  // namespace

ClientRequester::ClientRequester()
    : ClientRequester(PeerHealthTable::Options()) {}

ClientRequester::ClientRequester(PeerHealthTable::Options breaker) {
    coro_io::client_pool<coro_rpc::coro_rpc_client>::pool_config pool_conf{};
    const char *value = std::getenv("MC_RPC_PROTOCOL");
    if (value && std::string_view(value) == "rdma") {
        pool_conf.client_config.socket_config =
            coro_io::ib_socket_t::config_t{};
    }
    // Configure reasonable retry limits for SSD offload RPC connections.
    // - connect_retry_count: Connection retries after the first attempt
    //   (default: 3). A peer is found unreachable only once they are spent
    //   (below).
    // - reconnect_wait_time: How long after a failed attempt the next one
    //   starts (default: 1000ms), less the time the attempt took.
    // - host_alive_detect_duration: Duration for background alive detection.
    //   Set to 0 to disable infinite background reconnection attempts when
    //   a Store node goes down. This prevents continuous "Connection refused"
    //   logs. When Master cleans up stale local_disk replicas (via
    //   CleanupStaleHandles), new requests won't route to dead nodes anyway.
    pool_conf.connect_retry_count = 3;
    pool_conf.reconnect_wait_time = std::chrono::milliseconds{1000};
    pool_conf.host_alive_detect_duration = std::chrono::milliseconds{0};

    // A connection to another real client gets 3s unless
    // MC_RPC_CONNECT_TIMEOUT_MS says otherwise (coro_rpc's default is 30s:
    // a read that picks a peer which is gone blocked for one connect and
    // three retries of 30s each plus the waits between them, about 120s).
    // 3s rides out one lost SYN (retransmitted after 1s), so a live peer is
    // not taken for a gone one. With the three retries, a peer that does not
    // answer a connect is found unreachable after about 12s (four 3s
    // attempts), one that refuses it after about 4s (four waits of about 1s),
    // and is then not called for a while (PeerHealthTable). Request timeouts
    // keep coro_rpc's default unless MC_RPC_TIMEOUT_MS is set, as for the
    // master pool.
    pool_conf.client_config.connect_timeout_duration = kPeerConnectTimeout;
    detail::ApplyRpcTimeoutEnvOverrides(pool_conf.client_config);

    client_pools_ =
        std::make_shared<coro_io::client_pools<coro_rpc::coro_rpc_client>>(
            pool_conf, GetStoreRpcClientIoContextPool());

    // Peers found unreachable are probed in the background, on connections
    // of their own, never by a request.
    peer_health_ = std::make_shared<PeerHealthTable>(
        "Real client",
        [config = pool_conf.client_config](const std::string &client_addr) {
            return async_simple::coro::syncAwait(
                ProbePeer(client_addr, config));
        },
        breaker);
    peer_health_->Start();
}

tl::expected<BatchGetOffloadObjectResponse, ErrorCode>
ClientRequester::batch_get_offload_object(const std::string &client_addr,
                                          const std::vector<std::string> &keys,
                                          const std::vector<int64_t> &sizes) {
    auto result =
        invoke_rpc<&RealClient::batch_get_offload_object,
                   BatchGetOffloadObjectResponse>(client_addr, keys, sizes);
    if (!result) {
        LOG(ERROR)
            << "Failed to invoke batch_get_offload_object, client_addr = "
            << client_addr << ", error is: " << result.error();
    }
    return result;
}

tl::expected<BatchGetIntoOffloadObjectV2Response, ErrorCode>
ClientRequester::batch_get_into_offload_object_v2(
    const std::string &client_addr, const std::vector<std::string> &keys,
    const std::vector<int64_t> &sizes, const std::string &destination_endpoint,
    const std::vector<std::vector<OffloadDestinationSlice>> &destinations,
    const UUID &operation_id) {
    auto result = invoke_rpc<&RealClient::batch_get_into_offload_object_v2,
                             BatchGetIntoOffloadObjectV2Response>(
        client_addr, keys, sizes, destination_endpoint, destinations,
        operation_id);
    if (!result) {
        LOG(ERROR) << "Failed to invoke pipelined offload read, client_addr="
                   << client_addr << ", error=" << result.error();
    }
    return result;
}

bool ClientRequester::supports_pipelined_remote_read(
    const std::string &client_addr) {
    {
        std::shared_lock<std::shared_mutex> lock(offload_capabilities_mutex_);
        auto it = pipelined_remote_read_support_.find(client_addr);
        if (it != pipelined_remote_read_support_.end()) return it->second;
    }

    auto result = invoke_rpc<&RealClient::get_offload_capabilities,
                             OffloadCapabilitiesResponse>(client_addr);
    const bool supported =
        result &&
        (result->capabilities & kOffloadCapabilityPipelinedRemoteRead) != 0;
    {
        std::lock_guard<std::shared_mutex> lock(offload_capabilities_mutex_);
        pipelined_remote_read_support_[client_addr] = supported;
    }
    if (!supported) {
        LOG(INFO) << "Peer " << client_addr
                  << " does not advertise pipelined remote SSD reads; using "
                     "the staged pull path";
    }
    return supported;
}

tl::expected<QueryRemoteRestoreResponse, ErrorCode>
ClientRequester::fence_remote_restore(const std::string &client_addr,
                                      const UUID &operation_id) {
    return invoke_rpc<&RealClient::fence_remote_restore,
                      QueryRemoteRestoreResponse>(client_addr, operation_id);
}

void ClientRequester::release_offload_buffer(const std::string &client_addr,
                                             uint64_t batch_id) {
    // Fire-and-forget: attempt to release buffer, log errors but don't block
    auto result = invoke_rpc<&RealClient::release_offload_buffer, bool>(
        client_addr, batch_id);
    if (!result) {
        // This is expected in some cases (e.g., network issues, buffer already
        // GC'd) Log at INFO level since GC will eventually clean up anyway
        VLOG(1) << "Failed to release_offload_buffer for batch_id=" << batch_id
                << " at " << client_addr
                << " (will be GC'd): " << result.error();
    } else {
        VLOG(1) << "Successfully released buffer for batch_id=" << batch_id
                << " at " << client_addr;
    }
}

namespace {

// The body of ClientRequester::invoke_rpc as a coroutine of its own, its
// arguments taken by value so that they live in the coroutine frame: it can
// be started without anyone waiting for it.
template <auto ServiceMethod, typename ReturnType, typename Pool,
          typename... Args>
async_simple::coro::Lazy<tl::expected<ReturnType, ErrorCode>> InvokeOffloadRpc(
    std::shared_ptr<Pool> client_pool, std::shared_ptr<PeerHealthTable> health,
    std::string client_addr, Args... args) {
    if (!health->Admit(client_addr)) {
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    auto ret = co_await client_pool->send_request(
        [&](coro_io::client_reuse_hint, coro_rpc::coro_rpc_client &client) {
            return client.send_request<ServiceMethod>(args...);
        });
    if (!ret.has_value()) {
        LOG(ERROR) << "Dummy Client not available";
        health->PeerUnreachable(client_addr, "cannot connect");
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    auto result = co_await std::move(ret.value());
    if (!result) {
        if (result.error().code == coro_rpc::errc::timed_out) {
            LOG(ERROR) << "RPC call timed out: " << result.error().msg;
            health->PeerUnreachable(client_addr, "call timed out");
            co_return tl::make_unexpected(ErrorCode::RPC_TIMEOUT);
        }
        LOG(ERROR) << "RPC call failed: " << result.error().msg;
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    co_return result->result();
}

}  // namespace

template <auto ServiceMethod, typename ReturnType, typename... Args>
void ClientRequester::invoke_rpc_async(
    const std::string &client_addr,
    std::function<void(tl::expected<ReturnType, ErrorCode>)> done,
    Args... args) {
    auto client_pool = client_pools_->at(client_addr);
    InvokeOffloadRpc<ServiceMethod, ReturnType>(
        std::move(client_pool), peer_health_, client_addr, std::move(args)...)
        .start(
            [done = std::move(done)](
                async_simple::Try<tl::expected<ReturnType, ErrorCode>> result) {
                if (result.hasError()) {
                    done(tl::make_unexpected(ErrorCode::RPC_FAIL));
                    return;
                }
                done(std::move(result.value()));
            });
}

void ClientRequester::batch_get_offload_object_async(
    const std::string &client_addr, std::vector<std::string> keys,
    std::vector<int64_t> sizes, OffloadObjectCallback done) {
    try {
        invoke_rpc_async<&RealClient::batch_get_offload_object,
                         BatchGetOffloadObjectResponse>(
            client_addr,
            [client_addr, done = std::move(done)](
                tl::expected<BatchGetOffloadObjectResponse, ErrorCode> result) {
                if (!result) {
                    LOG(ERROR)
                        << "Failed to invoke batch_get_offload_object, "
                           "client_addr = "
                        << client_addr << ", error is: " << result.error();
                }
                done(std::move(result));
            },
            std::move(keys), std::move(sizes));
    } catch (const std::exception &e) {
        LOG(ERROR) << "batch_get_offload_object to " << client_addr
                   << " could not be started: " << e.what();
        done(tl::make_unexpected(ErrorCode::RPC_FAIL));
    }
}

void ClientRequester::release_offload_buffer_async(
    const std::string &client_addr, uint64_t batch_id) {
    try {
        invoke_rpc_async<&RealClient::release_offload_buffer, bool>(
            client_addr,
            [client_addr, batch_id](tl::expected<bool, ErrorCode> result) {
                if (!result) {
                    // As release_offload_buffer: the owner's GC frees it.
                    VLOG(1) << "Failed to release_offload_buffer for batch_id="
                            << batch_id << " at " << client_addr
                            << " (will be GC'd): " << result.error();
                }
            },
            batch_id);
    } catch (const std::exception &e) {
        VLOG(1) << "release_offload_buffer to " << client_addr
                << " could not be started (will be GC'd): " << e.what();
    }
}

template <auto ServiceMethod, typename ReturnType, typename... Args>
tl::expected<ReturnType, ErrorCode> ClientRequester::invoke_rpc(
    const std::string &client_addr, Args &&...args) {
    auto client_pool = client_pools_->at(client_addr);
    return async_simple::coro::syncAwait(
        [&]() -> async_simple::coro::Lazy<tl::expected<ReturnType, ErrorCode>> {
            if (!peer_health_->Admit(client_addr)) {
                co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
            }
            auto ret = co_await client_pool->send_request(
                [&](coro_io::client_reuse_hint,
                    coro_rpc::coro_rpc_client &client) {
                    return client.send_request<ServiceMethod>(
                        std::forward<Args>(args)...);
                });
            if (!ret.has_value()) {
                LOG(ERROR) << "Dummy Client not available";
                peer_health_->PeerUnreachable(client_addr, "cannot connect");
                co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
            }
            auto result = co_await std::move(ret.value());
            if (!result) {
                if (result.error().code == coro_rpc::errc::timed_out) {
                    LOG(ERROR) << "RPC call timed out: " << result.error().msg;
                    peer_health_->PeerUnreachable(client_addr,
                                                  "call timed out");
                    co_return tl::make_unexpected(ErrorCode::RPC_TIMEOUT);
                }
                LOG(ERROR) << "RPC call failed: " << result.error().msg;
                co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
            }
            co_return result->result();
        }());
}
}  // namespace mooncake
