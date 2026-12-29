#pragma once

#include <glog/logging.h>

#include <boost/functional/hash.hpp>

#include <atomic>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <unordered_set>
#include <variant>
#include <vector>
#include <unordered_map>
#include <optional>
#include <string_view>
#include <ostream>

#include "types.h"
#include "allocator.h"
#include "local_disk_owner_table.h"

namespace mooncake {

/**
 * @brief Globally unique replica identification.
 */
using ReplicaID = uint64_t;

/**
 * @brief Stream operator for ReplicaType
 */
inline std::ostream& operator<<(std::ostream& os,
                                const ReplicaType& replicaType) noexcept {
    static const std::unordered_map<ReplicaType, std::string_view>
        replica_type_strings{{ReplicaType::MEMORY, "MEMORY"},
                             {ReplicaType::DISK, "DISK"},
                             {ReplicaType::LOCAL_DISK, "LOCAL_DISK"},
                             {ReplicaType::NOF_SSD, "NOF_SSD"},
                             {ReplicaType::ALL, "ALL"},
                             {ReplicaType::DFS, "DFS"}};

    os << (replica_type_strings.count(replicaType)
               ? replica_type_strings.at(replicaType)
               : "UNKNOWN");
    return os;
}

/**
 * @brief Status of a replica in the system
 */
enum class ReplicaStatus {
    UNDEFINED = 0,  // Uninitialized
    INITIALIZED,    // Space allocated, waiting for write
    PROCESSING,     // Write in progress
    COMPLETE,       // Write complete, replica is available
    REMOVED,        // Replica has been removed
    FAILED,         // Failed state (can be used for reassignment)
};

/**
 * @brief Requested soft-pin transition for a Put or Upsert operation.
 */
enum class SoftPinAction : uint8_t {
    PRESERVE = 0,
    ENABLE = 1,
    DISABLE = 2,
};

inline std::ostream& operator<<(std::ostream& os,
                                const SoftPinAction& action) noexcept {
    switch (action) {
        case SoftPinAction::PRESERVE:
            return os << "PRESERVE";
        case SoftPinAction::ENABLE:
            return os << "ENABLE";
        case SoftPinAction::DISABLE:
            return os << "DISABLE";
    }
    return os << "UNKNOWN";
}

/**
 * @brief Stream operator for ReplicaStatus
 */
inline std::ostream& operator<<(std::ostream& os,
                                const ReplicaStatus& status) noexcept {
    static const std::unordered_map<ReplicaStatus, std::string_view>
        status_strings{{ReplicaStatus::UNDEFINED, "UNDEFINED"},
                       {ReplicaStatus::INITIALIZED, "INITIALIZED"},
                       {ReplicaStatus::PROCESSING, "PROCESSING"},
                       {ReplicaStatus::COMPLETE, "COMPLETE"},
                       {ReplicaStatus::REMOVED, "REMOVED"},
                       {ReplicaStatus::FAILED, "FAILED"}};

    os << (status_strings.count(status) ? status_strings.at(status)
                                        : "UNKNOWN");
    return os;
}

/**
 * @brief Configuration for replica management
 */
struct ReplicateConfig {
    size_t replica_num{1};
    size_t nof_replica_num{0};
    size_t dfs_replica_num{0};
    SoftPinAction soft_pin_action{SoftPinAction::PRESERVE};
    // Optional request-level override. When omitted, ENABLE uses the
    // master's default soft-pin TTL.
    std::optional<uint64_t> soft_pin_ttl_ms{};
    bool with_hard_pin{false};  // Hard pin: object cannot be evicted
    std::vector<std::string>
        preferred_segments{};         // Preferred segments for allocation
    std::string preferred_segment{};  // Deprecated: Single preferred segment
                                      // for backward compatibility
    std::vector<std::string>
        preferred_nof_segments{};  // Preferred NoF segments for allocation
    bool prefer_alloc_in_same_node{false};
    ObjectDataType data_type{ObjectDataType::UNKNOWN};
    std::string host_id{};
    // Optional per-key routing group IDs. Empty string keeps that key
    // ungrouped. Grouped keys share metadata routing, coalesced lease refresh,
    // and memory eviction behavior.
    std::optional<std::vector<std::string>> group_ids{};

    ReplicateConfig ForSingleKey(size_t key_index) const {
        ReplicateConfig key_config = *this;
        if (group_ids.has_value()) {
            key_config.group_ids =
                std::vector<std::string>{group_ids->at(key_index)};
        }
        return key_config;
    }

    friend std::ostream& operator<<(std::ostream& os,
                                    const ReplicateConfig& config) noexcept {
        os << "ReplicateConfig: { replica_num: " << config.replica_num
           << ", nof_replica_num: " << config.nof_replica_num
           << ", dfs_replica_num: " << config.dfs_replica_num
           << ", soft_pin_action: " << config.soft_pin_action
           << ", soft_pin_ttl_ms: ";
        if (config.soft_pin_ttl_ms.has_value()) {
            os << *config.soft_pin_ttl_ms;
        } else {
            os << "default";
        }
        os << ", with_hard_pin: " << config.with_hard_pin
           << ", preferred_segments: [";
        for (size_t i = 0; i < config.preferred_segments.size(); ++i) {
            os << config.preferred_segments[i];
            if (i < config.preferred_segments.size() - 1) os << ", ";
        }
        os << "]";
        if (!config.preferred_segment.empty()) {
            os << ", preferred_segment (deprecated): "
               << config.preferred_segment;
        }
        os << ", preferred_nof_segments: [";
        for (size_t i = 0; i < config.preferred_nof_segments.size(); ++i) {
            os << config.preferred_nof_segments[i];
            if (i < config.preferred_nof_segments.size() - 1) os << ", ";
        }
        os << "]";
        os << ", prefer_alloc_in_same_node: "
           << config.prefer_alloc_in_same_node
           << ", data_type: " << config.data_type;
        if (!config.host_id.empty()) {
            os << ", host_id: " << config.host_id;
        }
        if (config.group_ids.has_value()) {
            os << ", group_ids: [";
            for (size_t i = 0; i < config.group_ids->size(); ++i) {
                os << config.group_ids->at(i);
                if (i + 1 < config.group_ids->size()) os << ", ";
            }
            os << "]";
        }
        os << " }";
        return os;
    }
};

enum class ReplicaWriteMode {
    SINGLE_REPLICA,
    FLEXIBLE_DUAL_REPLICA,
    RELIABLE_MULTI_REPLICA,
};

inline ReplicaWriteMode DetermineReplicaWriteMode(
    const ReplicateConfig& config) {
    if (config.dfs_replica_num == 0 && config.replica_num == 1 &&
        config.nof_replica_num == 1) {
        return ReplicaWriteMode::FLEXIBLE_DUAL_REPLICA;
    }
    if (config.replica_num > 1 || config.nof_replica_num > 1 ||
        config.dfs_replica_num > 0) {
        return ReplicaWriteMode::RELIABLE_MULTI_REPLICA;
    }
    return ReplicaWriteMode::SINGLE_REPLICA;
}

struct DiskReplicaData {
    std::string file_path;
    uint64_t object_size = 0;
};

// The location of a LOCAL_DISK replica's value on its owner's disk
// (docs/source/design/store/mooncake-2.0/erasure-coding.md 4.2): the bucket
// in the high 32 bits, the byte offset of the value in the bucket in the low
// 32 bits. Bucket ids start at 1, so 0 is "no location". Taken only under
// mem1_ssd_ecN.
inline constexpr uint64_t kNoDiskLocation = 0;

// The packed location; kNoDiskLocation for bucket 0, and for a bucket or an
// offset beyond 32 bits (such a value is not protected).
inline constexpr uint64_t PackDiskLocation(uint64_t bucket_id,
                                           uint64_t offset) {
    constexpr uint64_t kMax32 = std::numeric_limits<uint32_t>::max();
    if (bucket_id == 0 || bucket_id > kMax32 || offset > kMax32) {
        return kNoDiskLocation;
    }
    return bucket_id << 32 | offset;
}

inline constexpr uint64_t DiskLocationBucketId(uint64_t disk_loc) {
    return disk_loc >> 32;
}

inline constexpr uint64_t DiskLocationOffset(uint64_t disk_loc) {
    return disk_loc & std::numeric_limits<uint32_t>::max();
}

struct LocalDiskReplicaData {
    UUID client_id;
    uint64_t object_size = 0;
    std::string transport_endpoint;
    // PackDiskLocation; kNoDiskLocation when not known.
    uint64_t disk_loc = kNoDiskLocation;
};

struct DistributedFSDescriptor {
    std::string file_path;
    uint64_t offset = 0;
    uint64_t object_size = 0;
    uint64_t aligned_size = 0;
    int shard_idx = 0;
    YLT_REFL(DistributedFSDescriptor, file_path, offset, object_size,
             aligned_size, shard_idx);
};

struct DfsReplicaData {
    DistributedFSDescriptor descriptor;
};

// Keep LocalDiskReplicaData compact (<= DfsReplicaData) for overflow fallback
// and legacy standalone constructor compatibility.
static_assert(sizeof(LocalDiskReplicaData) <= sizeof(DfsReplicaData) &&
                  alignof(LocalDiskReplicaData) <= alignof(DfsReplicaData),
              "LocalDiskReplicaData must stay <= DfsReplicaData");

struct MemoryDescriptor {
    AllocatedBuffer::Descriptor buffer_descriptor;
    YLT_REFL(MemoryDescriptor, buffer_descriptor);
};

struct NoFDescriptor {
    AllocatedBuffer::Descriptor buffer_descriptor;
    YLT_REFL(NoFDescriptor, buffer_descriptor);
};

struct DiskDescriptor {
    std::string file_path{};
    uint64_t object_size = 0;
    YLT_REFL(DiskDescriptor, file_path, object_size);
};

struct LocalDiskDescriptor {
    UUID client_id;
    uint64_t object_size = 0;
    std::string transport_endpoint;
    // The replica's disk_loc, for the master's own use (the Simple HA codec,
    // BatchGetReplicaListEc). Not in YLT_REFL: struct_pack writes and reads
    // the three members above only, so the client protocol and the oplog are
    // byte for byte as before, and a deserialized descriptor has none.
    uint64_t disk_loc = kNoDiskLocation;
    YLT_REFL(LocalDiskDescriptor, client_id, object_size, transport_endpoint);
};

class Replica {
   public:
    struct Descriptor;

    // Compact 1-byte internal discriminator (avoids std::variant's union of
    // 64-byte cold structs; ReplicaType itself stays int-sized for wire compat).
    enum class StorageKind : uint8_t {
        NONE = 0,
        MEMORY = 1,
        NOF_SSD = 2,
        DISK = 3,
        LOCAL_DISK = 4,
        DFS = 5,
    };

    // Zero-heap factory for LOCAL_DISK replicas owned by an ObjectMetadata
    // (which supplies object_size). Interns (client_id, transport_endpoint)
    // into LocalDiskOwnerTable::Global() and stores only a 16-bit owner index
    // plus the 8-byte packed disk_loc inline.
    static Replica MakeLocalDisk(const UUID& client_id,
                                 std::string_view transport_endpoint,
                                 ReplicaStatus status,
                                 uint64_t disk_loc = kNoDiskLocation) {
        Replica r;
        r.id_ = next_id_.fetch_add(1, std::memory_order_relaxed);
        r.type_ = StorageKind::LOCAL_DISK;
        r.status_ = static_cast<uint8_t>(status);
        const uint16_t idx = LocalDiskOwnerTable::Global().Intern(
            client_id, transport_endpoint);
        if (idx != LocalDiskOwnerTable::kOverflowIdx) {
            r.owner_idx_ = idx;
            r.storage_.disk_loc_ = disk_loc;
        } else {
            auto* overflow = new LocalDiskReplicaData{
                client_id, 0, std::string(transport_endpoint), disk_loc};
            r.storage_.local_disk_overflow_ = overflow;
            r.owner_idx_ = LocalDiskOwnerTable::kOverflowIdx;
        }
        return r;
    }

    // memory replica constructor
    Replica(std::unique_ptr<AllocatedBuffer> buffer, ReplicaStatus status)
        : id_(next_id_.fetch_add(1, std::memory_order_relaxed)),
          type_(StorageKind::MEMORY),
          status_(static_cast<uint8_t>(status)) {
        storage_.buffer_ = buffer.release();
    }

    // nof ssd replica constructor
    Replica(std::unique_ptr<AllocatedBuffer> buffer, ReplicaStatus status,
            ReplicaType replica_type)
        : id_(next_id_.fetch_add(1, std::memory_order_relaxed)),
          status_(static_cast<uint8_t>(status)) {
        if (replica_type == ReplicaType::MEMORY) {
            type_ = StorageKind::MEMORY;
            storage_.buffer_ = buffer.release();
        } else if (replica_type == ReplicaType::NOF_SSD) {
            type_ = StorageKind::NOF_SSD;
            storage_.buffer_ = buffer.release();
        } else {
            LOG(ERROR) << "Invalid buffered replica type: " << replica_type;
        }
    }

    // disk replica constructor
    Replica(std::string file_path, uint64_t object_size, ReplicaStatus status)
        : id_(next_id_.fetch_add(1, std::memory_order_relaxed)),
          type_(StorageKind::DISK),
          status_(static_cast<uint8_t>(status)) {
        storage_.disk_ = new DiskReplicaData{std::move(file_path), object_size};
    }

    // Legacy standalone local disk replica constructor; `disk_loc`:
    // PackDiskLocation. Preserves object_size until the replica is ingested
    // into an ObjectMetadata, at which point intern_local_disk() compresses it
    // to a 24-byte zero-heap interned entry.
    Replica(UUID client_id, uint64_t object_size,
            std::string transport_endpoint, ReplicaStatus status,
            uint64_t disk_loc = kNoDiskLocation)
        : id_(next_id_.fetch_add(1, std::memory_order_relaxed)),
          type_(StorageKind::LOCAL_DISK),
          status_(static_cast<uint8_t>(status)),
          owner_idx_(LocalDiskOwnerTable::kOverflowIdx) {
        storage_.local_disk_overflow_ = new LocalDiskReplicaData{
            client_id, object_size, std::move(transport_endpoint), disk_loc};
    }

    // dfs replica constructor
    Replica(DistributedFSDescriptor descriptor, ReplicaStatus status)
        : id_(next_id_.fetch_add(1, std::memory_order_relaxed)),
          type_(StorageKind::DFS),
          status_(static_cast<uint8_t>(status)) {
        storage_.dfs_ = new DfsReplicaData{std::move(descriptor)};
    }

    ~Replica() { DestroyStorage(); }

    // Copy-construction is not allowed.
    Replica(const Replica&) = delete;
    Replica& operator=(const Replica&) = delete;

    // Move-construction is allowed.
    Replica(Replica&& src) noexcept
        : id_(src.id_),
          storage_(src.storage_),
          type_(src.type_),
          status_(src.status_),
          owner_idx_(src.owner_idx_),
          refcnt_(src.refcnt_.exchange(0, std::memory_order_relaxed)) {
        src.type_ = StorageKind::NONE;
        src.status_ = static_cast<uint8_t>(ReplicaStatus::UNDEFINED);
        src.owner_idx_ = LocalDiskOwnerTable::kInvalidIdx;
        src.storage_.disk_loc_ = 0;
    }

    Replica& operator=(Replica&& src) noexcept {
        if (this == &src) {
            return *this;
        }
        DestroyStorage();
        id_ = src.id_;
        storage_ = src.storage_;
        type_ = src.type_;
        status_ = src.status_;
        owner_idx_ = src.owner_idx_;
        refcnt_.store(src.refcnt_.exchange(0, std::memory_order_relaxed),
                      std::memory_order_relaxed);
        src.type_ = StorageKind::NONE;
        src.status_ = static_cast<uint8_t>(ReplicaStatus::UNDEFINED);
        src.owner_idx_ = LocalDiskOwnerTable::kInvalidIdx;
        src.storage_.disk_loc_ = 0;
        return *this;
    }

    // Compresses a standalone/overflow LOCAL_DISK replica into an interned
    // zero-heap entry when it is stored inside an ObjectMetadata.
    void intern_local_disk() {
        if (type_ != StorageKind::LOCAL_DISK ||
            owner_idx_ != LocalDiskOwnerTable::kOverflowIdx) {
            return;
        }
        LocalDiskReplicaData* data = storage_.local_disk_overflow_;
        if (data == nullptr) {
            return;
        }
        const uint16_t idx = LocalDiskOwnerTable::Global().Intern(
            data->client_id, data->transport_endpoint);
        if (idx != LocalDiskOwnerTable::kOverflowIdx) {
            const uint64_t loc = data->disk_loc;
            delete data;
            owner_idx_ = idx;
            storage_.disk_loc_ = loc;
        }
    }

    [[nodiscard]] bool is_interned_local_disk() const noexcept {
        return type_ == StorageKind::LOCAL_DISK &&
               owner_idx_ != LocalDiskOwnerTable::kInvalidIdx &&
               owner_idx_ != LocalDiskOwnerTable::kOverflowIdx;
    }

    [[nodiscard]] Descriptor get_descriptor() const {
        DCHECK(!is_interned_local_disk())
            << "Use get_descriptor(object_size) or "
               "ObjectMetadata::GetReplicaDescriptor for interned LOCAL_DISK "
               "replicas";
        return get_descriptor(0);
    }

    // Builds the wire Descriptor, using `object_size` for interned LOCAL_DISK
    // replicas (whose size is stored once on ObjectMetadata).
    [[nodiscard]] Descriptor get_descriptor(uint64_t object_size) const;

    [[nodiscard]] ReplicaID id() const noexcept { return id_; }

    [[nodiscard]] ReplicaStatus status() const noexcept {
        return static_cast<ReplicaStatus>(status_);
    }

    [[nodiscard]] bool is_completed() const noexcept {
        return status() == ReplicaStatus::COMPLETE;
    }

    [[nodiscard]] static bool fn_is_completed(const Replica& replica) noexcept {
        return replica.is_completed();
    }

    [[nodiscard]] bool is_processing() const noexcept {
        return status() == ReplicaStatus::PROCESSING;
    }

    [[nodiscard]] static bool fn_is_processing(
        const Replica& replica) noexcept {
        return replica.is_processing();
    }

    [[nodiscard]] bool is_busy() const noexcept {
        return refcnt_.load(std::memory_order_acquire) > 0;
    }

    [[nodiscard]] static bool fn_is_busy(const Replica& replica) noexcept {
        return replica.is_busy();
    }

    [[nodiscard]] ReplicaType type() const noexcept {
        switch (type_) {
            case StorageKind::MEMORY:
                return ReplicaType::MEMORY;
            case StorageKind::NOF_SSD:
                return ReplicaType::NOF_SSD;
            case StorageKind::DISK:
                return ReplicaType::DISK;
            case StorageKind::LOCAL_DISK:
                return ReplicaType::LOCAL_DISK;
            case StorageKind::DFS:
                return ReplicaType::DFS;
            case StorageKind::NONE:
            default:
                return ReplicaType::MEMORY;
        }
    }

    [[nodiscard]] bool is_memory_replica() const noexcept {
        return type_ == StorageKind::MEMORY;
    }

    [[nodiscard]] static bool fn_is_memory_replica(
        const Replica& replica) noexcept {
        return replica.is_memory_replica();
    }

    [[nodiscard]] bool is_nof_replica() const noexcept {
        return type_ == StorageKind::NOF_SSD;
    }

    [[nodiscard]] static bool fn_is_nof_replica(
        const Replica& replica) noexcept {
        return replica.is_nof_replica();
    }

    [[nodiscard]] bool is_disk_replica() const noexcept {
        return type_ == StorageKind::DISK;
    }

    [[nodiscard]] static bool fn_is_disk_replica(
        const Replica& replica) noexcept {
        return replica.is_disk_replica();
    }

    [[nodiscard]] bool is_local_disk_replica() const noexcept {
        return type_ == StorageKind::LOCAL_DISK;
    }

    [[nodiscard]] static bool fn_is_local_disk_replica(
        const Replica& replica) noexcept {
        return replica.is_local_disk_replica();
    }

    [[nodiscard]] bool is_dfs_replica() const noexcept {
        return type_ == StorageKind::DFS;
    }

    [[nodiscard]] static bool fn_is_dfs_replica(
        const Replica& replica) noexcept {
        return replica.is_dfs_replica();
    }

    [[nodiscard]] const DistributedFSDescriptor& get_dfs_descriptor() const {
        CHECK(type_ == StorageKind::DFS && storage_.dfs_ != nullptr);
        return storage_.dfs_->descriptor;
    }

    [[nodiscard]] DistributedFSDescriptor& get_dfs_descriptor() {
        CHECK(type_ == StorageKind::DFS && storage_.dfs_ != nullptr);
        return storage_.dfs_->descriptor;
    }

    [[nodiscard]] bool has_invalid_mem_handle() const noexcept {
        if (type_ == StorageKind::MEMORY) {
            return storage_.buffer_ == nullptr ||
                   !storage_.buffer_->isAllocatorValid();
        }
        return false;
    }

    bool replace_memory_buffer(std::unique_ptr<AllocatedBuffer> buffer) {
        if (!buffer || type_ != StorageKind::MEMORY) {
            return false;
        }
        delete storage_.buffer_;
        storage_.buffer_ = buffer.release();
        return true;
    }

    // Internal accessors for SimpleHAHotStore buffer transfer/reuse.
    [[nodiscard]] AllocatedBuffer* memory_buffer() const noexcept {
        return type_ == StorageKind::MEMORY ? storage_.buffer_ : nullptr;
    }

    [[nodiscard]] std::unique_ptr<AllocatedBuffer>
    release_memory_buffer() noexcept {
        if (type_ != StorageKind::MEMORY) {
            return nullptr;
        }
        AllocatedBuffer* ptr = storage_.buffer_;
        storage_.buffer_ = nullptr;
        return std::unique_ptr<AllocatedBuffer>(ptr);
    }

    void set_memory_buffer(std::unique_ptr<AllocatedBuffer> buffer) noexcept {
        if (type_ != StorageKind::MEMORY) {
            return;
        }
        delete storage_.buffer_;
        storage_.buffer_ = buffer.release();
    }

    [[nodiscard]] bool has_invalid_nof_handle() const noexcept {
        if (type_ == StorageKind::NOF_SSD) {
            return storage_.buffer_ == nullptr ||
                   !storage_.buffer_->isAllocatorValid();
        }
        return false;
    }

    /**
     * @brief Check if a local_disk replica's owner client is still alive.
     * Used by CleanupStaleHandles to remove replicas belonging to expired
     * clients. For non-local_disk replicas, always returns false.
     * @param alive_clients Set of currently alive client IDs.
     * @return true if this is a local_disk replica whose client is not alive.
     */
    [[nodiscard]] bool has_stale_local_disk_client(
        const std::unordered_set<UUID, boost::hash<UUID>>& alive_clients)
        const {
        auto client_id = get_local_disk_client_id();
        if (client_id.has_value()) {
            return alive_clients.find(client_id.value()) == alive_clients.end();
        }
        return false;
    }

    /**
     * @brief Get the client_id for local_disk replicas.
     * @return The client_id if this is a local_disk replica, std::nullopt
     * otherwise.
     */
    [[nodiscard]] std::optional<UUID> get_local_disk_client_id()
        const noexcept {
        if (type_ != StorageKind::LOCAL_DISK) {
            return std::nullopt;
        }
        if (owner_idx_ == LocalDiskOwnerTable::kOverflowIdx) {
            return storage_.local_disk_overflow_->client_id;
        }
        return LocalDiskOwnerTable::Global().Get(owner_idx_).client_id;
    }

    [[nodiscard]] std::string_view get_local_disk_endpoint() const noexcept {
        if (type_ != StorageKind::LOCAL_DISK) {
            return {};
        }
        if (owner_idx_ == LocalDiskOwnerTable::kOverflowIdx) {
            return storage_.local_disk_overflow_->transport_endpoint;
        }
        return LocalDiskOwnerTable::Global().Get(owner_idx_).transport_endpoint;
    }

    [[nodiscard]] uint64_t get_disk_object_size() const noexcept {
        if (type_ == StorageKind::DISK && storage_.disk_ != nullptr) {
            return storage_.disk_->object_size;
        }
        return 0;
    }

    [[nodiscard]] uint64_t get_local_disk_object_size(
        uint64_t fallback_size = 0) const noexcept {
        if (type_ != StorageKind::LOCAL_DISK) {
            return 0;
        }
        if (owner_idx_ == LocalDiskOwnerTable::kOverflowIdx &&
            storage_.local_disk_overflow_->object_size != 0) {
            return storage_.local_disk_overflow_->object_size;
        }
        return fallback_size;
    }

    // The location of a LOCAL_DISK replica's value (PackDiskLocation);
    // kNoDiskLocation when not known or not a LOCAL_DISK replica.
    [[nodiscard]] uint64_t get_local_disk_location() const noexcept {
        if (type_ != StorageKind::LOCAL_DISK) {
            return kNoDiskLocation;
        }
        if (owner_idx_ == LocalDiskOwnerTable::kOverflowIdx) {
            return storage_.local_disk_overflow_->disk_loc;
        }
        return storage_.disk_loc_;
    }

    void set_local_disk_location(uint64_t disk_loc) noexcept {
        if (type_ != StorageKind::LOCAL_DISK) {
            return;
        }
        if (owner_idx_ == LocalDiskOwnerTable::kOverflowIdx) {
            storage_.local_disk_overflow_->disk_loc = disk_loc;
        } else {
            storage_.disk_loc_ = disk_loc;
        }
    }

    // A LOCAL_DISK replica's value now held by another client, where it
    // wrote it (an EC rebuild, erasure-coding.md 7.3): its owner, endpoint
    // and location. The id, size and status stay.
    void reassign_local_disk(const UUID& client_id, std::string_view endpoint,
                             uint64_t disk_loc) {
        if (type_ != StorageKind::LOCAL_DISK) {
            return;
        }
        const uint16_t idx =
            LocalDiskOwnerTable::Global().Intern(client_id, endpoint);
        if (owner_idx_ == LocalDiskOwnerTable::kOverflowIdx) {
            if (idx != LocalDiskOwnerTable::kOverflowIdx) {
                delete storage_.local_disk_overflow_;
                owner_idx_ = idx;
                storage_.disk_loc_ = disk_loc;
            } else {
                storage_.local_disk_overflow_->transport_endpoint.assign(
                    endpoint);
                storage_.local_disk_overflow_->client_id = client_id;
                storage_.local_disk_overflow_->disk_loc = disk_loc;
            }
        } else {
            if (idx != LocalDiskOwnerTable::kOverflowIdx) {
                owner_idx_ = idx;
                storage_.disk_loc_ = disk_loc;
            } else {
                auto* overflow = new LocalDiskReplicaData{
                    client_id, 0, std::string(endpoint), disk_loc};
                storage_.local_disk_overflow_ = overflow;
                owner_idx_ = LocalDiskOwnerTable::kOverflowIdx;
            }
        }
    }

    [[nodiscard]] size_t get_memory_buffer_size() const {
        if (type_ == StorageKind::MEMORY && storage_.buffer_ != nullptr) {
            return storage_.buffer_->size();
        } else {
            LOG(ERROR) << "Invalid replica type: " << type();
            return 0;
        }
    }

    [[nodiscard]] std::vector<std::optional<std::string>> get_segment_names()
        const;

    void mark_complete() {
        if (status() == ReplicaStatus::PROCESSING) {
            status_ = static_cast<uint8_t>(ReplicaStatus::COMPLETE);
        } else if (status() == ReplicaStatus::COMPLETE) {
            LOG(WARNING) << "Replica already marked as complete";
        } else {
            LOG(ERROR) << "Invalid replica status: " << status();
        }
    }

    void mark_processing() {
        if (status() == ReplicaStatus::COMPLETE) {
            status_ = static_cast<uint8_t>(ReplicaStatus::PROCESSING);
        } else {
            LOG(ERROR) << "Cannot mark_processing from status: " << status();
        }
    }

    void mark_removed() {
        if (status() == ReplicaStatus::COMPLETE ||
            status() == ReplicaStatus::PROCESSING) {
            status_ = static_cast<uint8_t>(ReplicaStatus::REMOVED);
        } else if (status() == ReplicaStatus::REMOVED) {
            LOG(WARNING) << "Replica already marked as removed";
        } else {
            LOG(ERROR) << "Cannot mark_removed from status: " << status();
        }
    }

    void cancel_remove() {
        if (status() == ReplicaStatus::REMOVED) {
            status_ = static_cast<uint8_t>(ReplicaStatus::COMPLETE);
        } else {
            LOG(ERROR) << "Cannot cancel_remove from status: " << status();
        }
    }

    void inc_refcnt() { refcnt_.fetch_add(1, std::memory_order_acq_rel); }

    void dec_refcnt() { refcnt_.fetch_sub(1, std::memory_order_acq_rel); }

    uint32_t get_refcnt() const {
        return refcnt_.load(std::memory_order_acquire);
    }

    friend std::ostream& operator<<(std::ostream& os, const Replica& replica);

    struct Descriptor {
        ReplicaID id;
        std::variant<MemoryDescriptor, NoFDescriptor, DiskDescriptor,
                     LocalDiskDescriptor, DistributedFSDescriptor>
            descriptor_variant;
        ReplicaStatus status;
        YLT_REFL(Descriptor, id, descriptor_variant, status);

        // Helper functions
        bool is_memory_replica() noexcept {
            return std::holds_alternative<MemoryDescriptor>(descriptor_variant);
        }

        bool is_memory_replica() const noexcept {
            return std::holds_alternative<MemoryDescriptor>(descriptor_variant);
        }

        bool is_nof_replica() noexcept {
            return std::holds_alternative<NoFDescriptor>(descriptor_variant);
        }

        bool is_nof_replica() const noexcept {
            return std::holds_alternative<NoFDescriptor>(descriptor_variant);
        }

        bool is_disk_replica() noexcept {
            return std::holds_alternative<DiskDescriptor>(descriptor_variant);
        }

        bool is_disk_replica() const noexcept {
            return std::holds_alternative<DiskDescriptor>(descriptor_variant);
        }

        bool is_local_disk_replica() noexcept {
            return std::holds_alternative<LocalDiskDescriptor>(
                descriptor_variant);
        }

        bool is_local_disk_replica() const noexcept {
            return std::holds_alternative<LocalDiskDescriptor>(
                descriptor_variant);
        }

        bool is_dfs_replica() noexcept {
            return std::holds_alternative<DistributedFSDescriptor>(
                descriptor_variant);
        }

        bool is_dfs_replica() const noexcept {
            return std::holds_alternative<DistributedFSDescriptor>(
                descriptor_variant);
        }

        MemoryDescriptor& get_memory_descriptor() {
            if (auto* desc =
                    std::get_if<MemoryDescriptor>(&descriptor_variant)) {
                return *desc;
            }
            throw std::runtime_error("Expected MemoryDescriptor");
        }

        NoFDescriptor& get_nof_descriptor() {
            if (auto* desc = std::get_if<NoFDescriptor>(&descriptor_variant)) {
                return *desc;
            }
            throw std::runtime_error("Expected NoFDescriptor");
        }

        DiskDescriptor& get_disk_descriptor() {
            if (auto* desc = std::get_if<DiskDescriptor>(&descriptor_variant)) {
                return *desc;
            }
            throw std::runtime_error("Expected DiskDescriptor");
        }

        LocalDiskDescriptor& get_local_disk_descriptor() {
            if (auto* desc =
                    std::get_if<LocalDiskDescriptor>(&descriptor_variant)) {
                return *desc;
            }
            throw std::runtime_error("Expected LocalDiskDescriptor");
        }

        DistributedFSDescriptor& get_dfs_descriptor() {
            if (auto* desc =
                    std::get_if<DistributedFSDescriptor>(&descriptor_variant)) {
                return *desc;
            }
            throw std::runtime_error("Expected DistributedFSDescriptor");
        }

        const MemoryDescriptor& get_memory_descriptor() const {
            if (auto* desc =
                    std::get_if<MemoryDescriptor>(&descriptor_variant)) {
                return *desc;
            }
            throw std::runtime_error("Expected MemoryDescriptor");
        }

        const NoFDescriptor& get_nof_descriptor() const {
            if (auto* desc = std::get_if<NoFDescriptor>(&descriptor_variant)) {
                return *desc;
            }
            throw std::runtime_error("Expected NoFDescriptor");
        }

        const DiskDescriptor& get_disk_descriptor() const {
            if (auto* desc = std::get_if<DiskDescriptor>(&descriptor_variant)) {
                return *desc;
            }
            throw std::runtime_error("Expected DiskDescriptor");
        }

        const LocalDiskDescriptor& get_local_disk_descriptor() const {
            if (auto* desc =
                    std::get_if<LocalDiskDescriptor>(&descriptor_variant)) {
                return *desc;
            }
            throw std::runtime_error("Expected LocalDiskDescriptor");
        }

        const DistributedFSDescriptor& get_dfs_descriptor() const {
            if (auto* desc =
                    std::get_if<DistributedFSDescriptor>(&descriptor_variant)) {
                return *desc;
            }
            throw std::runtime_error("Expected DistributedFSDescriptor");
        }
    };

   private:
    Replica() = default;

    void DestroyStorage() noexcept {
        switch (type_) {
            case StorageKind::MEMORY:
            case StorageKind::NOF_SSD:
                delete storage_.buffer_;
                storage_.buffer_ = nullptr;
                break;
            case StorageKind::DISK:
                delete storage_.disk_;
                storage_.disk_ = nullptr;
                break;
            case StorageKind::LOCAL_DISK:
                if (owner_idx_ == LocalDiskOwnerTable::kOverflowIdx) {
                    delete storage_.local_disk_overflow_;
                    storage_.local_disk_overflow_ = nullptr;
                }
                break;
            case StorageKind::DFS:
                delete storage_.dfs_;
                storage_.dfs_ = nullptr;
                break;
            case StorageKind::NONE:
                break;
        }
        type_ = StorageKind::NONE;
        status_ = static_cast<uint8_t>(ReplicaStatus::UNDEFINED);
        owner_idx_ = LocalDiskOwnerTable::kInvalidIdx;
    }

    union Storage {
        AllocatedBuffer* buffer_;
        uint64_t disk_loc_;
        LocalDiskReplicaData* local_disk_overflow_;
        DiskReplicaData* disk_;
        DfsReplicaData* dfs_;
    };

    inline static std::atomic<ReplicaID> next_id_{1};

    ReplicaID id_{0};
    Storage storage_{.disk_loc_ = 0};
    StorageKind type_{StorageKind::NONE};
    uint8_t status_{static_cast<uint8_t>(ReplicaStatus::UNDEFINED)};
    uint16_t owner_idx_{LocalDiskOwnerTable::kInvalidIdx};
    std::atomic<uint32_t> refcnt_{0};

    friend class Serializer<Replica>;
    friend class MasterService;  // For MetadataSerializer to access next_id_
};

static_assert(sizeof(Replica) == 24,
              "Replica must remain 24 bytes so ObjectMetadata can inline the "
              "first replica while staying <= 80 bytes");

inline Replica::Descriptor Replica::get_descriptor(
    uint64_t object_size) const {
    Replica::Descriptor desc;
    desc.id = id_;
    desc.status = status();

    switch (type_) {
        case StorageKind::MEMORY: {
            MemoryDescriptor mem_desc;
            if (storage_.buffer_ != nullptr) {
                mem_desc.buffer_descriptor = storage_.buffer_->get_descriptor();
            } else {
                mem_desc.buffer_descriptor.size_ = 0;
                mem_desc.buffer_descriptor.buffer_address_ = 0;
                mem_desc.buffer_descriptor.transport_endpoint_ = "";
                LOG(ERROR) << "Trying to get invalid memory replica descriptor";
            }
            desc.descriptor_variant = std::move(mem_desc);
            break;
        }
        case StorageKind::NOF_SSD: {
            NoFDescriptor nof_desc;
            if (storage_.buffer_ != nullptr) {
                nof_desc.buffer_descriptor = storage_.buffer_->get_descriptor();
            } else {
                nof_desc.buffer_descriptor.size_ = 0;
                nof_desc.buffer_descriptor.buffer_address_ = 0;
                nof_desc.buffer_descriptor.transport_endpoint_ = "";
                LOG(ERROR) << "Trying to get invalid nof replica descriptor";
            }
            desc.descriptor_variant = std::move(nof_desc);
            break;
        }
        case StorageKind::DISK: {
            DiskDescriptor disk_desc;
            disk_desc.file_path = storage_.disk_->file_path;
            disk_desc.object_size = storage_.disk_->object_size;
            desc.descriptor_variant = std::move(disk_desc);
            break;
        }
        case StorageKind::LOCAL_DISK: {
            LocalDiskDescriptor local_disk_desc;
            if (owner_idx_ == LocalDiskOwnerTable::kOverflowIdx) {
                const auto& disk_data = *storage_.local_disk_overflow_;
                local_disk_desc.client_id = disk_data.client_id;
                local_disk_desc.object_size =
                    disk_data.object_size != 0 ? disk_data.object_size
                                               : object_size;
                local_disk_desc.transport_endpoint =
                    disk_data.transport_endpoint;
                local_disk_desc.disk_loc = disk_data.disk_loc;
            } else {
                const auto& entry =
                    LocalDiskOwnerTable::Global().Get(owner_idx_);
                local_disk_desc.client_id = entry.client_id;
                local_disk_desc.object_size = object_size;
                local_disk_desc.transport_endpoint = entry.transport_endpoint;
                local_disk_desc.disk_loc = storage_.disk_loc_;
            }
            desc.descriptor_variant = std::move(local_disk_desc);
            break;
        }
        case StorageKind::DFS: {
            desc.descriptor_variant = storage_.dfs_->descriptor;
            break;
        }
        case StorageKind::NONE:
            break;
    }

    return desc;
}

inline std::vector<std::optional<std::string>> Replica::get_segment_names()
    const {
    if (type_ == StorageKind::MEMORY || type_ == StorageKind::NOF_SSD) {
        std::vector<std::optional<std::string>> segment_names;
        if (storage_.buffer_ != nullptr &&
            storage_.buffer_->isAllocatorValid()) {
            segment_names.push_back(storage_.buffer_->getSegmentName());
        } else {
            segment_names.push_back(std::nullopt);
        }
        return segment_names;
    }
    return {};
}

inline std::ostream& operator<<(std::ostream& os, const Replica& replica) {
    os << "Replica: { id: " << replica.id_ << ", status: " << replica.status()
       << ", ";

    switch (replica.type_) {
        case Replica::StorageKind::MEMORY:
            os << "type: MEMORY, buffers: [";
            if (replica.storage_.buffer_ != nullptr) {
                os << *replica.storage_.buffer_;
            }
            os << "]";
            break;
        case Replica::StorageKind::NOF_SSD:
            os << "type: NOF_SSD, buffers: [";
            if (replica.storage_.buffer_ != nullptr) {
                os << *replica.storage_.buffer_;
            }
            os << "]";
            break;
        case Replica::StorageKind::DISK:
            os << "type: DISK, file_path: " << replica.storage_.disk_->file_path
               << ", object_size: " << replica.storage_.disk_->object_size;
            break;
        case Replica::StorageKind::LOCAL_DISK: {
            const auto cid = replica.get_local_disk_client_id();
            os << "type: LOCAL_DISK, client_id: "
               << (cid ? *cid : UUID{0, 0}) << ", object_size: ";
            if (replica.is_interned_local_disk()) {
                os << "<interned>";
            } else {
                os << replica.get_local_disk_object_size();
            }
            os << ", transport_endpoint: " << replica.get_local_disk_endpoint();
            break;
        }
        case Replica::StorageKind::DFS:
            os << "type: DFS, file_path: "
               << replica.storage_.dfs_->descriptor.file_path
               << ", offset: " << replica.storage_.dfs_->descriptor.offset
               << ", object_size: "
               << replica.storage_.dfs_->descriptor.object_size
               << ", aligned_size: "
               << replica.storage_.dfs_->descriptor.aligned_size
               << ", shard_idx: "
               << replica.storage_.dfs_->descriptor.shard_idx;
            break;
        case Replica::StorageKind::NONE:
            os << "type: NONE";
            break;
    }

    os << ", refcnt: " << replica.refcnt_.load(std::memory_order_acquire)
       << " }";
    return os;
}

}  // namespace mooncake
