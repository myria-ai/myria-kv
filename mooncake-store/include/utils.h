#pragma once

#include <algorithm>
#include <cctype>
#include <cstddef>
#include <cstdlib>
#include <optional>
#include <linux/memfd.h>
#include <linux/mman.h>
#include <string>
#include <string_view>
#include <vector>
#include <limits>
#include <type_traits>
#include <ylt/util/tl/expected.hpp>

#include "rpc_types.h"
#include "types.h"

namespace mooncake {

// Convert ErrorCode to integer for Python bindings
template <class T>
constexpr bool is_supported_return_type_v =
    std::is_void_v<T> || std::is_integral_v<T>;

template <class T>
    requires is_supported_return_type_v<T>
int64_t to_py_ret(const tl::expected<T, ErrorCode>& exp) noexcept {
    if (!exp) {
        return static_cast<int64_t>(toInt(exp.error()));
    }

    if constexpr (std::is_void_v<T>) {
        return 0;
    } else if constexpr (std::is_integral_v<T>) {
        return static_cast<int64_t>(exp.value());
    } else {
        static_assert(!sizeof(T), "Unsupported payload type in to_py_ret()");
    }
}

// Forward declarations
template <typename T>
void to_stream(std::ostream& os, const T& value);

template <typename T>
void to_stream(std::ostream& os, const std::vector<T>& vec);

template <typename T1, typename T2>
void to_stream(std::ostream& os, const std::pair<T1, T2>& p);

// Implementation of the base template
template <typename T>
void to_stream(std::ostream& os, const T& value) {
    if constexpr (std::is_same_v<T, bool>) {
        os << (value ? "true" : "false");
    } else if constexpr (std::is_arithmetic_v<T>) {
        os << value;
    } else if constexpr (std::is_convertible_v<T, std::string_view>) {
        os << "\"" << value << "\"";
    } else if constexpr (ylt::reflection::is_ylt_refl_v<T>) {
        std::string str;
        struct_json::to_json(value, str);
        os << str;
    } else {
        os << value;
    }
}

// Specialization for std::vector
template <typename T>
void to_stream(std::ostream& os, const std::vector<T>& vec) {
    os << "[";
    for (size_t i = 0; i < vec.size(); ++i) {
        to_stream(os, vec[i]);
        if (i < vec.size() - 1) {
            os << ",";
        }
    }
    os << "]";
}

template <typename K, typename V>
void to_stream(std::ostream& os, const std::unordered_map<K, V>& map) {
    to_stream<K, V, std::hash<K>>(os, map);
}

template <typename K, typename V, typename H>
void to_stream(std::ostream& os, const std::unordered_map<K, V, H>& map) {
    os << "{";
    auto it = map.begin();
    while (it != map.end()) {
        to_stream(os, it->first);
        os << ": ";
        to_stream(os, it->second);
        ++it;
        if (it != map.end()) {
            os << ", ";
        }
    }
    os << "}";
}

// Specialization for std::pair
template <typename T1, typename T2>
void to_stream(std::ostream& os, const std::pair<T1, T2>& p) {
    os << "{\"first\":";
    to_stream(os, p.first);
    os << ",\"second\":";
    to_stream(os, p.second);
    os << "}";
}

// Specialization for std::optional
template <typename T>
void to_stream(std::ostream& os, const std::optional<T>& opt) {
    if (opt.has_value()) {
        to_stream(os, opt.value());
    } else {
        os << "nullopt";
    }
}

template <typename T>
std::string expected_to_str(const tl::expected<T, ErrorCode>& expected) {
    std::ostringstream oss;
    if (expected.has_value()) {
        oss << "status=success, value=";
        if constexpr (std::is_same_v<T, void>) {
            oss << "void";
        } else {
            to_stream(oss, expected.value());
        }
    } else {
        oss << "status=failed, error=" << toString(expected.error());
    }
    return oss.str();
}

// String utility functions

/**
 * @brief Convert a byte size to a human-readable string
 * @param bytes Number of bytes
 * @return std::string Human-readable string representation of size
 */
[[nodiscard]] inline std::string byte_size_to_string(uint64_t bytes) {
    const double KB = 1024.0;
    const double MB = KB * 1024.0;
    const double GB = MB * 1024.0;
    const double TB = GB * 1024.0;

    std::ostringstream oss;
    oss << std::fixed << std::setprecision(2);
    if (static_cast<int64_t>(bytes) == std::numeric_limits<int64_t>::max()) {
        oss << "infinite";
    } else if (bytes >= static_cast<uint64_t>(TB)) {
        oss << bytes / TB << " TB";
    } else if (bytes >= static_cast<uint64_t>(GB)) {
        oss << bytes / GB << " GB";
    } else if (bytes >= static_cast<uint64_t>(MB)) {
        oss << bytes / MB << " MB";
    } else if (bytes >= static_cast<uint64_t>(KB)) {
        oss << bytes / KB << " KB";
    } else {
        // Less than 1 KB, don't use fixed point
        oss.unsetf(std::ios::fixed);
        oss << bytes << " B";
        return oss.str();
    }

    return oss.str();
}

/**
 * @brief Parse a string representation of size to bytes
 * @param str String representation of size (e.g., "1.5 GB", "1024 MB",
 * "1048576")
 * @return Parsed byte size, or std::nullopt if parsing fails
 */
[[nodiscard]] inline std::optional<uint64_t> try_string_to_byte_size(
    const std::string& str) {
    if (str.empty()) {
        return std::nullopt;
    }

    // Create a copy for manipulation
    std::string s = str;

    // Remove leading/trailing whitespace
    s.erase(0, s.find_first_not_of(" \t\r\n"));
    s.erase(s.find_last_not_of(" \t\r\n") + 1);

    if (s.empty()) {
        return std::nullopt;
    }

    // Handle special case for "infinite"
    if (s == "infinite") {
        return std::numeric_limits<uint64_t>::max();
    }

    // Parse the numeric part
    size_t pos = 0;
    double value = 0;

    try {
        value = std::stod(s, &pos);
    } catch (const std::exception&) {
        return std::nullopt;  // Failed to parse number
    }
    if (value < 0) {
        return std::nullopt;
    }

    if (pos >= s.length()) {
        // No unit specified, assume bytes
        return static_cast<uint64_t>(value);
    }

    // Extract unit (remaining part of the string)
    std::string unit = s.substr(pos);
    // Remove leading whitespace from unit
    unit.erase(0, unit.find_first_not_of(" \t\r\n"));

    // Convert to uppercase for comparison
    std::transform(unit.begin(), unit.end(), unit.begin(),
                   [](unsigned char c) -> char { return std::toupper(c); });

    // Apply unit multiplier
    const double KB = 1024.0;
    const double MB = KB * 1024.0;
    const double GB = MB * 1024.0;
    const double TB = GB * 1024.0;

    if (unit == "KB" || unit == "K") {
        return static_cast<uint64_t>(value * KB);
    } else if (unit == "MB" || unit == "M") {
        return static_cast<uint64_t>(value * MB);
    } else if (unit == "GB" || unit == "G") {
        return static_cast<uint64_t>(value * GB);
    } else if (unit == "TB" || unit == "T") {
        return static_cast<uint64_t>(value * TB);
    } else if (unit == "B" || unit.empty()) {
        return static_cast<uint64_t>(value);
    } else {
        // Unknown unit
        return std::nullopt;
    }
}

/**
 * @brief Convert a string representation of size to bytes
 * @param str String representation of size (e.g., "1.5 GB", "1024 MB",
 * "1048576")
 * @return uint64_t Number of bytes, or 0 if parsing fails
 */
[[nodiscard]] inline uint64_t string_to_byte_size(const std::string& str) {
    auto parsed = try_string_to_byte_size(str);
    return parsed.value_or(0);
}

// Buffer allocator functions

constexpr size_t SZ_2MB = 2 * 1024 * 1024;
constexpr size_t SZ_1GB = 1024 * 1024 * 1024;
constexpr double BYTES_PER_GIB = static_cast<double>(SZ_1GB);

/**
 * @brief Allocates memory for the `BufferAllocator` class.
 * @param total_size The total size of the memory to allocate.
 * @return A pointer to the allocated memory.
 */
void* allocate_buffer_allocator_memory(
    size_t total_size, const std::string& protocol = "",
    size_t alignment = facebook::cachelib::Slab::kSize,
    bool use_spdk_dma = false);

inline size_t align_up(size_t size, size_t alignment) {
    if (alignment == 0) {
        return size;
    }
    return ((size + alignment - 1) / alignment) * alignment;
}

/**
 * @brief Get hugepage size from env and optionally set the corresponding memfd
 * flags.
 * * @param out_flags Optional pointer to an int. If provided,
 * MAP_HUGETLB and MAP_HUGE_2MB/1GB will be OR-ed into it.
 * @return size_t Hugepage size in bytes, or 0 if disabled.
 */
[[nodiscard]] inline size_t get_hugepage_size_from_env(
    unsigned int* out_flags = nullptr, bool use_memfd = false) {
    const char* use_hp_env = std::getenv("MC_STORE_USE_HUGEPAGE");
    if (use_hp_env == nullptr) {
        return 0;
    }

    size_t size = SZ_2MB;  // Default to 2MB

    const char* size_env = std::getenv("MC_STORE_HUGEPAGE_SIZE");
    if (size_env != nullptr) {
        size_t parsed_size = string_to_byte_size(size_env);

        if (parsed_size == SZ_2MB || parsed_size == SZ_1GB) {
            size = parsed_size;
        } else {
            LOG(WARNING) << "Invalid MC_STORE_HUGEPAGE_SIZE='" << size_env
                         << "'. Supported: 2MB, 1GB. Fallback to 2MB.";
            size = SZ_2MB;
        }
    }

    if (out_flags != nullptr) {
        if (use_memfd) {
            *out_flags |= MFD_HUGETLB;
        } else {
            *out_flags |= MAP_HUGETLB;
        }

        // Add size specific flag
        if (size == SZ_2MB) {
            if (use_memfd) {
                *out_flags |= MFD_HUGE_2MB;
            } else {
                *out_flags |= MAP_HUGE_2MB;
            }
        } else if (size == SZ_1GB) {
            if (use_memfd) {
                *out_flags |= MFD_HUGE_1GB;
            } else {
                *out_flags |= MAP_HUGE_1GB;
            }
        }
        LOG(INFO) << "Using hugepage size: "
                  << (size == SZ_2MB ? "2MB" : "1GB");
    }

    return size;
}

/**
 * @brief Fault in a fresh HugeTLB mapping with parallel CPU writes.
 *
 * Touches one byte per configured hugepage. Call this only for a newly
 * allocated mapping whose contents may be zeroed.
 */
void populate_hugetlb_mapping(void* ptr, size_t total_size);

/**
 * @brief Fault in an mbind-partitioned HugeTLB mapping with NUMA-local workers.
 *
 * The mapping is divided into equal regions in the same order as numa_nodes.
 * Workers are scheduled on the corresponding node before touching that
 * region.
 */
void populate_hugetlb_numa_mapping(void* ptr, size_t total_size,
                                   const std::vector<int>& numa_nodes);

/**
 * Allocate mmap-backed buffer memory for host KV / transfer buffers.
 *
 * When the global mmap arena is enabled, this function serves allocations
 * from the arena and still honors the caller's requested alignment.
 * Arena-owned allocations remain owned by the arena until process shutdown.
 *
 * When the arena is disabled or unavailable, this falls back to a direct
 * mmap() allocation and returns a pointer aligned to at least the system page
 * size (or the configured hugepage size when available).
 *
 * @param total_size Total buffer size in bytes.
 * @param alignment Minimum alignment requested by the caller.
 * @return Pointer to the allocation, or nullptr on failure.
 */
void* allocate_buffer_mmap_memory(size_t total_size, size_t alignment);

/**
 * Allocate mmap-backed memory, optionally deferring direct HugeTLB population.
 *
 * When defer_hugetlb_population is true, a direct HugeTLB mmap omits
 * MAP_POPULATE so the caller can populate the mapping later. Arena allocations
 * retain their existing eager-population behavior.
 */
void* allocate_buffer_mmap_memory(size_t total_size, size_t alignment,
                                  bool defer_hugetlb_population);

/**
 * @brief Return whether ptr is backed by the global mmap arena.
 *
 * Intended for callers that need to distinguish an eagerly populated arena
 * allocation from a direct mmap fallback.
 */
[[nodiscard]] bool is_mmap_arena_allocation(const void* ptr);

/**
 * Release memory previously returned by allocate_buffer_mmap_memory().
 *
 * Direct-mmap allocations are unmapped immediately. Arena-owned pointers are
 * intentionally not unmapped individually; in that case this function is a
 * no-op and the arena releases the backing pool during process teardown.
 *
 * @param ptr Pointer previously returned by allocate_buffer_mmap_memory().
 * @param total_size Original allocation size in bytes.
 */
void free_buffer_mmap_memory(void* ptr, size_t total_size);

/**
 * @brief Allocate a contiguous buffer with per-NUMA-region binding.
 *
 * Reserves a single VMA via mmap, divides it into N equal regions,
 * binds each region to the corresponding NUMA node via mbind(MPOL_BIND).
 * The mapping remains lazy after allocation. The caller may populate it with
 * NUMA-local workers or let ibv_reg_mr() fault and pin pages while respecting
 * the mbind policy.
 *
 * @param total_size  Total buffer size in bytes
 * @param numa_nodes  NUMA node IDs to bind regions to (e.g., {1,3,5,7})
 * @param page_size   Page size for alignment (0 = auto-detect via
 * getpagesize())
 * @return Pointer to the allocated buffer, or nullptr on failure
 */
void* allocate_buffer_numa_segments(size_t total_size,
                                    const std::vector<int>& numa_nodes,
                                    size_t page_size = 0);

/**
 * @brief How a Mooncake process spreads its memory across NUMA nodes.
 *
 * Set with --memory_numa_nodes or MC_STORE_MEMORY_NUMA_NODES (see
 * GetMemoryNumaSetting):
 *   "" or "auto"  kAuto: keep the process memory policy. Under RDMA, the
 *                 client's global segment is still split across the NUMA
 *                 nodes of its NICs when there is more than one.
 *   "none"        kNone: keep the process memory policy; no segment binding.
 *   "all"         kAll (the default): every allowed node that has CPUs and
 *                 memory.
 *   "0,1,..."     kList: exactly these nodes.
 *
 * With kAll or kList, a standalone process (mooncake_master or
 * mooncake_client) interleaves all of its memory across the nodes (see
 * ApplyProcessMemoryNumaPolicy), and the client splits its global segment
 * evenly across them. A client embedded in another process only splits its
 * global segment and leaves that process's memory policy alone. A value set
 * explicitly that cannot be applied fails startup; the default then keeps the
 * inherited policy and an unbound segment, with a warning.
 */
struct MemoryNumaPolicy {
    enum class Mode { kAuto, kNone, kAll, kList };
    Mode mode = Mode::kAuto;
    // Sorted and unique. Set only for kList.
    std::vector<int> nodes;
};

/**
 * @brief The memory NUMA setting in effect and where it came from.
 */
struct MemoryNumaSetting {
    std::string value;
    // "--memory_numa_nodes", a config file path, "MC_STORE_MEMORY_NUMA_NODES",
    // or "default".
    std::string source;

    // Not set anywhere: a node or a memory policy call that cannot be used
    // keeps the inherited policy, with a warning, instead of failing.
    bool IsDefault() const { return source == "default"; }

    // The setting with its source, for log messages; for example
    // "--memory_numa_nodes=all" or "master.yaml: memory_numa_nodes=0,1".
    std::string Describe() const;
};

/**
 * @brief Pick the memory NUMA setting: an explicitly set --memory_numa_nodes
 * wins; otherwise the config file value if there is one; otherwise
 * MC_STORE_MEMORY_NUMA_NODES if it is set (even to an empty value);
 * otherwise the flag's default.
 *
 * @param flag_value     Current value of --memory_numa_nodes.
 * @param flag_explicit  Whether the flag was set explicitly (command line or
 *                       SetCommandLineOption), even to its default value.
 * @param file_value     memory_numa_nodes from a config file, if present.
 * @param file_source    Path of that config file, for messages.
 * @param env_value      MC_STORE_MEMORY_NUMA_NODES, or nullptr if unset.
 */
MemoryNumaSetting SelectMemoryNumaSetting(
    const std::string& flag_value, bool flag_explicit,
    const std::optional<std::string>& file_value,
    const std::string& file_source, const char* env_value);

/**
 * @brief SelectMemoryNumaSetting() applied to this process's
 * --memory_numa_nodes and MC_STORE_MEMORY_NUMA_NODES.
 */
MemoryNumaSetting GetMemoryNumaSetting(
    const std::optional<std::string>& file_value = std::nullopt,
    const std::string& file_source = "");

/**
 * @brief Parse a memory NUMA setting value.
 *
 * Keywords are case-insensitive; ASCII whitespace around the value and
 * around each list entry is ignored. Returns std::nullopt and sets *error
 * on a malformed value.
 */
std::optional<MemoryNumaPolicy> ParseMemoryNumaPolicy(std::string_view value,
                                                      std::string* error);

/**
 * @brief The nodes a kAll or kList policy selects, validated; an empty
 * vector for kAuto and kNone.
 *
 * kAll yields GetMemoryNumaCandidateNodes(). Each node of a kList must pass
 * IsNumaNodeAllowedForMemory(); a listed node outside the task memory policy
 * (for example outside numactl's node set) is allowed, with a warning that
 * names `described`. Returns an error message on failure.
 */
tl::expected<std::vector<int>, std::string> ResolveMemoryNumaNodes(
    const MemoryNumaPolicy& policy, const std::string& described);

/**
 * @brief For main() of a standalone process, before any thread starts: with
 * "all" or a node list, interleave the memory of this thread and of every
 * thread created after it across the selected nodes. "auto" and "none" keep
 * the inherited policy. Logs and returns false on an invalid setting.
 */
bool ApplyProcessMemoryNumaPolicy(const MemoryNumaSetting& setting);

/**
 * @brief Whether ApplyProcessMemoryNumaPolicy() set an interleave policy in
 * this process.
 */
bool ProcessMemoryNumaPolicyApplied();

/**
 * @brief Nodes the calling thread's memory policy restricts allocation to,
 * sorted, or std::nullopt if the policy does not restrict them.
 *
 * Set by numactl --membind / --interleave (or set_mempolicy) with a bind,
 * interleave, weighted-interleave or preferred-many policy. Default, local
 * and single-node preferred policies do not restrict.
 */
std::optional<std::vector<int>> GetTaskMemPolicyNodes();

/**
 * @brief NUMA nodes this process may allocate from that have both memory
 * and CPUs, sorted.
 *
 * Nodes outside the cpuset's mems_allowed are excluded, and so are nodes
 * outside the task memory policy (GetTaskMemPolicyNodes), so "all" stays
 * within what numactl was told. Nodes without CPUs (for example GPU or CXL
 * memory nodes) are excluded, so "all" never binds Store memory to device
 * memory. Returns an empty vector if libnuma is unavailable.
 */
std::vector<int> GetMemoryNumaCandidateNodes();

/**
 * @brief Set the calling thread's memory policy to interleave across
 * `nodes` (MPOL_INTERLEAVE), as numactl --interleave does.
 *
 * Threads created afterwards inherit the policy. Returns false and sets
 * *error on failure.
 */
bool SetTaskNumaInterleave(const std::vector<int>& nodes, std::string* error);

/**
 * @brief Whether this process may bind memory to `node`: the node exists,
 * has memory, and is in the cpuset's mems_allowed.
 */
bool IsNumaNodeAllowedForMemory(int node);

/**
 * @brief Format NUMA node IDs as "0,1,3".
 */
std::string JoinNumaNodes(const std::vector<int>& nodes);

void free_memory(const std::string& protocol, void* ptr,
                 bool use_spdk_dma = false);

// Network utility functions

/**
 * @brief Check if a TCP port is available for binding
 * @param port The port number to check
 * @return true if port is available, false otherwise
 */
bool isPortAvailable(int port);

// Simple RAII class for automatically binding to an available port
// The socket is bound during construction and released during destruction
class AutoPortBinder {
   public:
    // Constructs binder and attempts to bind to an available port in range
    // [min_port, max_port] After successful construction, the port is bound and
    // reserved until destruction
    AutoPortBinder(int min_port = 12300, int max_port = 14300);
    ~AutoPortBinder();

    // Non-copyable, non-movable
    AutoPortBinder(const AutoPortBinder&) = delete;
    AutoPortBinder& operator=(const AutoPortBinder&) = delete;
    AutoPortBinder(AutoPortBinder&&) = delete;
    AutoPortBinder& operator=(AutoPortBinder&&) = delete;

    int getPort() const { return port_; }

   private:
    int socket_fd_;
    int port_;
};

// HTTP utility: simple GET, returns body on 200, otherwise error code
tl::expected<std::string, int> httpGet(const std::string& url);

// Network utility: resolve an active interface name to its IPv4 address
tl::expected<std::string, std::string> GetInterfaceIPv4Address(
    const std::string& interface_name);

// Network utility: obtain an available TCP port on loopback by binding to 0
int getFreeTcpPort();

// Obtain multiple unique available TCP ports atomically.
// All ports are bound simultaneously before any are released, preventing
// duplicate port assignments that can occur with repeated getFreeTcpPort()
// calls.
std::vector<int> getFreeTcpPorts(int count);

int64_t time_gen();

std::string ResolveMooncakeHostId(const std::string& local_hostname);

std::string ResolvePathFromKey(const std::string& key,
                               const std::string& root_dir,
                               const std::string& fsdir);
}  // namespace mooncake
