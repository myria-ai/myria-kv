#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

#include "exportable_histogram.h"
#include "ylt/metric/counter.hpp"
#include "ylt/metric/gauge.hpp"
#include "ylt/metric/histogram.hpp"

namespace mooncake {

struct TieredStorageUsageSnapshot;

// The smallest and the largest value recorded over the last kWindow, exported
// as two gauges. A value stays exported for kWindow to kWindow + kSlot, so a
// scrape sees every value as long as scrapes come less than kWindow apart (e.g.
// 30 s in production): min_over_time() and max_over_time() over a range
// give the extremes of the values recorded in it, and up to a window before
// it. Neither gauge is exported while nothing was recorded in the window.
class RecentMinMaxGauges {
   public:
    using Clock = std::chrono::steady_clock;
    static constexpr std::chrono::seconds kWindow{60};
    static constexpr std::chrono::seconds kSlot{5};

    struct MinMax {
        int64_t min;
        int64_t max;
    };

    RecentMinMaxGauges(std::string min_name, std::string min_help,
                       std::string max_name, std::string max_help);

    void Record(MinMax values, Clock::time_point now);
    // The extremes over the window that ends at `now`.
    std::optional<MinMax> Get(Clock::time_point now) const;
    void Serialize(std::string& str, Clock::time_point now);

   private:
    // The window is the slot `now` falls in and the kSlots before it.
    static constexpr int64_t kSlots = kWindow / kSlot;
    struct Slot {
        int64_t index{-1};
        MinMax values{};
    };
    static int64_t SlotIndex(Clock::time_point now);
    std::optional<MinMax> GetLocked(int64_t now_index) const;

    mutable std::mutex mutex_;
    std::array<Slot, kSlots + 1> slots_;
    ylt::metric::gauge_t min_gauge_;
    ylt::metric::gauge_t max_gauge_;
};

class MasterMetricManager {
   public:
    // --- Singleton Access ---
    static MasterMetricManager& instance();

    MasterMetricManager(const MasterMetricManager&) = delete;
    MasterMetricManager& operator=(const MasterMetricManager&) = delete;
    MasterMetricManager(MasterMetricManager&&) = delete;
    MasterMetricManager& operator=(MasterMetricManager&&) = delete;

    // Memory Storage Metrics(global & segment)
    void inc_allocated_mem_size(const std::string& segment, int64_t val = 1);
    void dec_allocated_mem_size(const std::string& segment, int64_t val = 1);
    void reset_allocated_mem_size();
    void inc_total_mem_capacity(const std::string& segment, int64_t val = 1);
    void dec_total_mem_capacity(const std::string& segment, int64_t val = 1);
    void reset_total_mem_capacity();

    void inc_mem_cache_hit_nums(int64_t val = 1);
    void inc_file_cache_hit_nums(int64_t val = 1);
    void inc_mem_cache_hit_bytes(int64_t val = 1);
    void inc_file_cache_hit_bytes(int64_t val = 1);
    int64_t get_mem_cache_hit_bytes();
    int64_t get_file_cache_hit_bytes();
    void inc_mem_cache_nums(int64_t val = 1);
    void inc_file_cache_nums(int64_t val = 1);
    int64_t get_mem_cache_nums();
    int64_t get_file_cache_nums();
    void dec_mem_cache_nums(int64_t val = 1);
    void dec_file_cache_nums(int64_t val = 1);
    void reset_cache_total_nums();

    void inc_valid_get_nums(int64_t val = 1);
    void inc_total_get_nums(int64_t val = 1);

    // NoF segment Metrics
    void inc_allocated_nof_size(const std::string& segment, int64_t val = 1);
    void dec_allocated_nof_size(const std::string& segment, int64_t val = 1);
    void reset_allocated_nof_size();
    void inc_total_nof_capacity(const std::string& segment, int64_t val = 1);
    void dec_total_nof_capacity(const std::string& segment, int64_t val = 1);
    void reset_total_nof_capacity();

    /**
     * @brief Refresh storage gauges from authoritative allocator snapshots.
     *
     * This is an observability projection. Business code must use the domain
     * snapshots directly and must not read the resulting gauges.
     */
    void project_storage_usage(const TieredStorageUsageSnapshot& snapshot);

    enum class CacheHitStat {
        MEMORY_HITS,
        SSD_HITS,
        MEMORY_TOTAL,
        SSD_TOTAL,
        MEMORY_HIT_RATE,
        SSD_HIT_RATE,
        OVERALL_HIT_RATE,
        VALID_GET_RATE,
        // Clearer aliases for Store-observed counters. The legacy names above
        // are kept to preserve RPC/API enum values.
        MEMORY_CURRENT_CACHED_OBJECTS = MEMORY_TOTAL,
        SSD_CURRENT_CACHED_OBJECTS = SSD_TOTAL,
        // These values may exceed 1.0 because the numerator is cumulative
        // while the denominator is the current cached object count.
        MEMORY_HITS_PER_CURRENT_CACHED_OBJECT = MEMORY_HIT_RATE,
        SSD_HITS_PER_CURRENT_CACHED_OBJECT = SSD_HIT_RATE,
        OVERALL_HITS_PER_CURRENT_CACHED_OBJECT = OVERALL_HIT_RATE
    };
    using CacheHitStatDict = std::unordered_map<CacheHitStat, double>;
    void add_stat_to_dict(CacheHitStatDict&, CacheHitStat, double);
    CacheHitStatDict calculate_cache_stats();

    // Memory Storage Metrics
    int64_t get_allocated_mem_size();
    int64_t get_total_mem_capacity();
    void reset_segment_allocated_mem_size(const std::string& segment);
    void reset_segment_total_mem_capacity(const std::string& segment);
    int64_t get_segment_allocated_mem_size(const std::string& segment);
    int64_t get_segment_total_mem_capacity(const std::string& segment);
    // Remove all per-segment metric labels for the given segment.
    // Called when a segment is unmounted to prevent stale 0-value entries
    // from persisting in Prometheus output (e.g. after snapshot restore
    // followed by client expiry / reaper cleanup).
    void remove_segment_metrics(const std::string& segment);

    // NoF segment Metrics
    int64_t get_allocated_nof_size();
    int64_t get_total_nof_capacity();
    int64_t get_segment_allocated_nof_size(const std::string& segment);
    int64_t get_segment_total_nof_capacity(const std::string& segment);
    // Remove all per-segment NoF metric labels for the given segment.
    void remove_nof_segment_metrics(const std::string& segment);

    // File Storage Metrics
    void inc_allocated_file_size(int64_t val = 1);
    void dec_allocated_file_size(int64_t val = 1);
    void inc_total_file_capacity(int64_t val = 1);
    void dec_total_file_capacity(int64_t val = 1);
    int64_t get_allocated_file_size();
    int64_t get_total_file_capacity();
    double get_global_file_used_ratio(void);
    // When true, get_total_file_capacity() returns INT64_MAX to indicate
    // unlimited DFS capacity instead of relying on the gauge value.
    void set_dfs_capacity_unlimited(bool unlimited);
    bool is_dfs_capacity_unlimited() const;

    // Key/Value Metrics
    void inc_key_count(int64_t val = 1);
    void dec_key_count(int64_t val = 1);
    void inc_soft_pin_key_count(int64_t val = 1);
    void dec_soft_pin_key_count(int64_t val = 1);
    void observe_value_size(int64_t size);
    int64_t get_key_count();
    int64_t get_soft_pin_key_count();

    // Cluster Metrics
    void set_active_clients(int64_t val);
    void inc_active_clients(int64_t val = 1);
    void dec_active_clients(int64_t val = 1);
    int64_t get_active_clients();

    // Snapshot Metrics
    void set_snapshot_duration_ms(int64_t size);
    void inc_snapshot_success();
    void inc_snapshot_fail();

    // Operation Statistics (Counters)
    void inc_put_start_requests(int64_t val = 1);
    void inc_put_start_failures(int64_t val = 1);
    void inc_put_start_alloc_failures(int64_t val = 1);
    void inc_put_start_partial_allocations(int64_t val = 1);
    void inc_put_end_requests(int64_t val = 1);
    void inc_put_end_failures(int64_t val = 1);
    void inc_put_revoke_requests(int64_t val = 1);
    void inc_put_revoke_failures(int64_t val = 1);
    void inc_get_replica_list_by_regex_requests(int64_t val = 1);
    void inc_get_replica_list_by_regex_failures(int64_t val = 1);
    void inc_get_replica_list_requests(int64_t val = 1);
    void inc_get_replica_list_failures(int64_t val = 1);
    void inc_exist_key_requests(int64_t val = 1);
    void inc_exist_key_failures(int64_t val = 1);
    void inc_remove_requests(int64_t val = 1);
    void inc_remove_failures(int64_t val = 1);
    void inc_remove_by_regex_requests(int64_t val = 1);
    void inc_remove_by_regex_failures(int64_t val = 1);
    void inc_remove_all_requests(int64_t val = 1);
    void inc_remove_all_failures(int64_t val = 1);
    void inc_mount_segment_requests(int64_t val = 1);
    void inc_mount_segment_failures(int64_t val = 1);
    void inc_mount_nof_segment_requests(int64_t val = 1);
    void inc_mount_nof_segment_failures(int64_t val = 1);
    void inc_unmount_segment_requests(int64_t val = 1);
    void inc_unmount_segment_failures(int64_t val = 1);
    void inc_unmount_nof_segment_requests(int64_t val = 1);
    void inc_unmount_nof_segment_failures(int64_t val = 1);
    void inc_remount_segment_requests(int64_t val = 1);
    void inc_remount_segment_failures(int64_t val = 1);
    void inc_remount_nof_segment_requests(int64_t val = 1);
    void inc_remount_nof_segment_failures(int64_t val = 1);
    void inc_ping_requests(int64_t val = 1);
    void inc_ping_failures(int64_t val = 1);
    void inc_nof_heartbeat_success_total(int64_t val = 1);
    void inc_nof_heartbeat_failure_total(int64_t val = 1);
    void inc_nof_heartbeat_timeout_total(int64_t val = 1);
    void inc_nof_segments_unmounted_by_heartbeat_total(int64_t val = 1);
    void observe_nof_heartbeat_probe_latency_ms(int64_t latency_ms);

    // Batch Operation Statistics (Counters)
    void inc_batch_exist_key_requests(int64_t items);
    void inc_batch_exist_key_failures(int64_t failed_items);
    void inc_batch_exist_key_partial_success(int64_t failed_items);
    // A BatchExistKey batch above batch_exist_max_inline_keys answered
    // unprocessed, by reason: queue_full, queue_timeout or not_serving.
    void inc_batch_exist_key_rejected(const std::string& reason);
    // Time such a batch waited for a lookup worker.
    void observe_batch_exist_key_queue_wait_ms(int64_t ms);
    void inc_batch_query_ip_requests(int64_t items);
    void inc_batch_query_ip_failures(int64_t failed_items);
    void inc_batch_query_ip_partial_success(int64_t failed_items);
    void inc_batch_replica_clear_requests(int64_t items);
    void inc_batch_replica_clear_failures(int64_t failed_items);
    void inc_batch_replica_clear_partial_success(int64_t failed_items);
    void inc_batch_get_replica_list_requests(int64_t items);
    void inc_batch_get_replica_list_failures(int64_t failed_items);
    void inc_batch_get_replica_list_partial_success(int64_t failed_items);
    void inc_batch_put_start_requests(int64_t items);
    void inc_batch_put_start_failures(int64_t failed_items);
    void inc_batch_put_start_partial_success(int64_t failed_items);
    void inc_batch_put_end_requests(int64_t items);
    void inc_batch_put_end_failures(int64_t failed_items);
    void inc_batch_put_end_partial_success(int64_t failed_items);
    void inc_batch_put_revoke_requests(int64_t items);
    void inc_batch_put_revoke_failures(int64_t failed_items);
    void inc_batch_put_revoke_partial_success(int64_t failed_items);

    // Operation Statistics Getters
    int64_t get_put_start_requests();
    int64_t get_put_start_failures();
    int64_t get_put_start_alloc_failures();
    int64_t get_put_start_partial_allocations();
    int64_t get_put_end_requests();
    int64_t get_put_end_failures();
    int64_t get_put_revoke_requests();
    int64_t get_put_revoke_failures();
    int64_t get_get_replica_list_requests();
    int64_t get_get_replica_list_failures();
    int64_t get_get_replica_list_by_regex_requests();
    int64_t get_get_replica_list_by_regex_failures();
    int64_t get_exist_key_requests();
    int64_t get_exist_key_failures();
    int64_t get_remove_requests();
    int64_t get_remove_failures();
    int64_t get_remove_by_regex_requests();
    int64_t get_remove_by_regex_failures();
    int64_t get_remove_all_requests();
    int64_t get_remove_all_failures();
    int64_t get_mount_segment_requests();
    int64_t get_mount_segment_failures();
    int64_t get_unmount_segment_requests();
    int64_t get_unmount_segment_failures();
    int64_t get_remount_segment_requests();
    int64_t get_remount_segment_failures();
    int64_t get_ping_requests();
    int64_t get_ping_failures();

    // Batch Operation Statistics Getters
    int64_t get_batch_exist_key_requests();
    int64_t get_batch_exist_key_failures();
    int64_t get_batch_exist_key_partial_successes();
    int64_t get_batch_exist_key_items();
    int64_t get_batch_exist_key_failed_items();
    int64_t get_batch_exist_key_rejected(const std::string& reason);
    int64_t get_batch_query_ip_requests();
    int64_t get_batch_query_ip_failures();
    int64_t get_batch_query_ip_partial_successes();
    int64_t get_batch_query_ip_items();
    int64_t get_batch_query_ip_failed_items();
    int64_t get_batch_replica_clear_requests();
    int64_t get_batch_replica_clear_failures();
    int64_t get_batch_replica_clear_partial_successes();
    int64_t get_batch_replica_clear_items();
    int64_t get_batch_replica_clear_failed_items();
    int64_t get_batch_get_replica_list_requests();
    int64_t get_batch_get_replica_list_failures();
    int64_t get_batch_get_replica_list_partial_successes();
    int64_t get_batch_get_replica_list_items();
    int64_t get_batch_get_replica_list_failed_items();
    int64_t get_batch_put_start_requests();
    int64_t get_batch_put_start_failures();
    int64_t get_batch_put_start_partial_successes();
    int64_t get_batch_put_start_items();
    int64_t get_batch_put_start_failed_items();
    int64_t get_batch_put_end_requests();
    int64_t get_batch_put_end_failures();
    int64_t get_batch_put_end_partial_successes();
    int64_t get_batch_put_end_items();
    int64_t get_batch_put_end_failed_items();
    int64_t get_batch_put_revoke_requests();
    int64_t get_batch_put_revoke_failures();
    int64_t get_batch_put_revoke_partial_successes();
    int64_t get_batch_put_revoke_items();
    int64_t get_batch_put_revoke_failed_items();

    // Eviction Metrics
    // total eviction metrics
    void inc_eviction_success(int64_t key_count, int64_t size);
    void inc_eviction_fail();  // not a single object is evicted
    // Eager offloads skipped by skip_offload_key_suffixes (PutEnd)
    void inc_offload_skipped_keys(int64_t val = 1);
    int64_t get_offload_skipped_keys();
    // mem eviction metrics
    void inc_mem_eviction_success(int64_t key_count, int64_t size);
    void inc_mem_eviction_fail();  // not a single object is evicted
    // nof eviction metrics
    void inc_nof_eviction_success(int64_t key_count, int64_t size);
    void inc_nof_eviction_fail();  // not a single object is evicted

    // Eviction Metrics Getters
    // total eviction metrics
    int64_t get_eviction_success();
    int64_t get_eviction_attempts();
    int64_t get_evicted_key_count();
    int64_t get_evicted_size();
    // mem eviction metrics
    int64_t get_mem_eviction_success();
    int64_t get_mem_eviction_attempts();
    int64_t get_mem_evicted_key_count();
    int64_t get_mem_evicted_size();
    // nof eviction metrics
    int64_t get_nof_eviction_success();
    int64_t get_nof_eviction_attempts();
    int64_t get_nof_evicted_key_count();
    int64_t get_nof_evicted_size();

    // PutStart Discard Metrics
    void inc_put_start_discard_cnt(int64_t count, int64_t size);
    void inc_put_start_release_cnt(int64_t count, int64_t size);

    // PutStart Discard Metrics Getters
    int64_t get_put_start_discard_cnt();
    int64_t get_put_start_release_cnt();
    int64_t get_put_start_discarded_staging_size();

    // Promotion-on-hit Metrics
    void inc_promotion_in_flight(int64_t val = 1);
    void dec_promotion_in_flight(int64_t val = 1);
    void inc_promotion_admitted(int64_t val = 1);
    void inc_promotion_completed(int64_t val = 1);
    void inc_promotion_completed_bytes(int64_t bytes);
    void inc_promotion_expired(int64_t val = 1);
    void inc_promotion_failed(int64_t val = 1);
    void inc_promotion_execution_gave_up(int64_t val = 1);
    void inc_promotion_cancelled(int64_t val = 1);
    void inc_promotion_rejected_frequency(int64_t val = 1);
    void inc_promotion_rejected_watermark(int64_t val = 1);
    void inc_promotion_rejected_cap(int64_t val = 1);

    // Tenant quota metrics
    void inc_tenant_quota_reject(const std::string& tenant_id,
                                 const std::string& reason, int64_t val = 1);
    void inc_tenant_evict_bytes(const std::string& tenant_id, int64_t bytes);

    // Promotion retry candidate metrics
    void inc_promotion_candidate_recorded(int64_t val = 1);
    void inc_promotion_candidate_admitted(int64_t val = 1);
    void inc_promotion_candidate_admission_rejected(int64_t val = 1);
    void inc_promotion_candidate_expired_evaluated(int64_t val = 1);
    void inc_promotion_candidate_expired_unevaluated(int64_t val = 1);
    void inc_promotion_candidate_dropped_limit(int64_t val = 1);

    // Promotion-on-hit Metrics Getters
    int64_t get_promotion_in_flight();
    int64_t get_promotion_admitted();
    int64_t get_promotion_completed();
    int64_t get_promotion_completed_bytes();
    int64_t get_promotion_expired();
    int64_t get_promotion_failed();
    int64_t get_promotion_execution_gave_up();
    int64_t get_promotion_cancelled();
    int64_t get_promotion_rejected_frequency();
    int64_t get_promotion_rejected_watermark();
    int64_t get_promotion_rejected_cap();
    int64_t get_promotion_candidate_recorded();
    int64_t get_promotion_candidate_admitted();
    int64_t get_promotion_candidate_admission_rejected();
    int64_t get_promotion_candidate_expired_evaluated();
    int64_t get_promotion_candidate_expired_unevaluated();
    int64_t get_promotion_candidate_dropped_limit();

    // CopyStart, CopyEnd, CopyRevoke, MoveStart, MoveEnd, MoveRevoke Metrics
    void inc_copy_start_requests(int64_t val = 1);
    void inc_copy_start_failures(int64_t val = 1);
    void inc_copy_end_requests(int64_t val = 1);
    void inc_copy_end_failures(int64_t val = 1);
    void inc_copy_revoke_requests(int64_t val = 1);
    void inc_copy_revoke_failures(int64_t val = 1);
    void inc_move_start_requests(int64_t val = 1);
    void inc_move_start_failures(int64_t val = 1);
    void inc_move_end_requests(int64_t val = 1);
    void inc_move_end_failures(int64_t val = 1);
    void inc_move_revoke_requests(int64_t val = 1);
    void inc_move_revoke_failures(int64_t val = 1);
    void inc_evict_disk_replica_requests(int64_t val = 1);
    void inc_evict_disk_replica_failures(int64_t val = 1);
    // Requests that carry their keys (NotifyOffloadSuccess,
    // BatchEvictDiskReplica), processed on the eviction thread
    void set_keyed_requests_pending(int64_t val);
    void inc_keyed_requests_refused(int64_t val = 1);
    void observe_offload_notify_request_latency_ms(int64_t ms);
    // Exclusive snapshot_mutex_ acquisitions, and the checkpoint reads that
    // wait for them (MasterService::YieldToSnapshotWriters)
    void observe_snapshot_exclusive_wait_ms(int64_t ms);
    void inc_checkpoint_writer_yields(int64_t val = 1);
    int64_t get_checkpoint_writer_yields();
    void set_disk_evict_queued_keys(int64_t val);
    void inc_disk_evict_removed_keys(int64_t val);
    void inc_disk_evict_not_found_keys(int64_t val);
    void inc_disk_evict_not_owned_keys(int64_t val);
    void inc_disk_evict_failed_keys(int64_t val);
    void observe_disk_evict_request_latency_ms(int64_t ms);
    // BatchEvictDiskReplicaIfIdle's groups (a client's buckets), by result:
    // "evicted"; "kept" (a key accessed within the idle time asked); or
    // "would_keep" (the same, evicted all the same with evict_disk_if_idle
    // off). The least idle key's seconds of each one kept or that would be.
    void inc_disk_evict_if_idle_groups(const std::string& result,
                                       int64_t groups, int64_t bytes);
    void observe_disk_evict_if_idle_least_idle(const std::vector<uint32_t>& s);
    int64_t get_disk_evict_if_idle_groups(const std::string& result);
    // Keys whose disk replica a client's eviction removed: seconds each had
    // been idle on any tier (from its lease), and those with no known access.
    void observe_disk_evicted_key_idle(const std::vector<uint32_t>& seconds,
                                       int64_t no_access_record);
    int64_t get_disk_evicted_key_idle_count();
    int64_t get_disk_evicted_keys_no_access_record();
    // Unmount cleanup on the eviction thread
    void set_unmount_cleanup_targets(int64_t val);
    void observe_unmount_cleanup_latency_ms(int64_t ms);
    void inc_unmount_cleanup_removed(int64_t replicas, int64_t objects);
    void set_unmount_cleanup_shards_left(int64_t val);
    // Memory eviction tasks of the eviction thread
    void inc_mem_evict_tasks(bool reached);
    void observe_mem_evict_task_duration_ms(int64_t ms);
    void set_mem_evict_last_task_ratios(double start_ratio, double end_ratio,
                                        double target_ratio);
    // Per task: the smallest and largest idle seconds of the keys it
    // evicted; by how many seconds its newest evicted lease is later than
    // the oldest lease kept, and the bytes evicted after that one.
    void set_mem_evict_round_idle(int64_t min_seconds, int64_t max_seconds);
    void set_mem_evict_round_inversion(double seconds, int64_t inverted_bytes);
    // Memory eviction by lease: reads that moved an object in its memory
    // list (and those that waited for the list's lock), objects in the
    // pending lists when a task started, and pending objects an event (a
    // read, a released offload, a soft pin's expiry) put back.
    void inc_mem_lru_touch(bool waited);
    void set_mem_evict_pending_objects(int64_t objects);
    void inc_mem_evict_pending_returned();
    int64_t get_mem_lru_touch();
    int64_t get_mem_lru_lock_contended();
    int64_t get_mem_evict_pending_objects();
    int64_t get_mem_evict_pending_returned();
    // Cross-host replicas: replica order by owner heartbeat
    void inc_replica_reordered_by_heartbeat(int64_t val = 1);
    void set_heartbeat_lost_clients(int64_t val);
    int64_t get_replica_reordered_by_heartbeat();
    int64_t get_heartbeat_lost_clients();
    // Client states (client-state.md 2, 4): the clients by state, the
    // memory segments of sub-healthy clients that take no allocation, and
    // the monitor rounds that fenced none in a group event.
    void set_client_states(int64_t healthy, int64_t sub_healthy,
                           int64_t expired);
    int64_t get_client_state(const std::string& state);
    void set_fenced_segments(int64_t val);
    int64_t get_fenced_segments();
    void inc_allocation_fence_suspended();
    int64_t get_allocation_fence_suspended();
    // Cross-host replicas: second replica allocation and protection state.
    // reason: "no_space" or "no_eligible_host".
    void inc_second_replica_alloc_fail(const std::string& reason);
    int64_t get_second_replica_alloc_fail(const std::string& reason);
    void inc_put_replica_write_failed(int64_t val = 1);
    int64_t get_put_replica_write_failed();
    // mem1_ssd2: second memory replicas dropped once offloaded, kept as the
    // object's only readable replica, not queued for the drop (the queue
    // full), and those waiting to be dropped, in bytes and in number.
    void inc_mem1_ssd2_dropped_replicas(int64_t val = 1);
    int64_t get_mem1_ssd2_dropped_replicas();
    void inc_mem1_ssd2_kept_replicas(int64_t val = 1);
    int64_t get_mem1_ssd2_kept_replicas();
    void inc_mem1_ssd2_skipped_replicas(int64_t val = 1);
    int64_t get_mem1_ssd2_skipped_replicas();
    // Checks that found the replica leased or pinned and put it back.
    void inc_mem1_ssd2_requeued(int64_t val = 1);
    int64_t get_mem1_ssd2_requeued();
    void set_mem1_ssd2_drop_pending(int64_t replicas, int64_t bytes);
    int64_t get_mem1_ssd2_drop_pending_bytes();
    int64_t get_mem1_ssd2_drop_pending_replicas();
    // state: "pending", "established" or "degraded"; age: "lt_1m",
    // "1m_10m", "10m_1h" or "ge_1h". Estimates from a sample of each shard.
    void set_object_protection(const std::string& state, const std::string& age,
                               int64_t objects, int64_t bytes);
    int64_t get_object_protection_objects(const std::string& state,
                                          const std::string& age);
    // Keys memory eviction evicted: the seconds each had been idle, from its
    // last access to its eviction, for the keys whose last access is known;
    // and how many had no known last access.
    void observe_mem_evicted_key_idle(const std::vector<uint32_t>& seconds);
    void inc_mem_evicted_keys_no_access_record(int64_t val);
    // Keys memory eviction trimmed: it removed some of their memory
    // replicas and kept one whose copy is pinned (by an offload). Counted
    // apart from the keys it took out of memory, which the idle metrics
    // above are about.
    void observe_mem_trimmed_key_idle(const std::vector<uint32_t>& seconds,
                                      int64_t no_access_record);

    // CopyStart, CopyEnd, CopyRevoke, MoveStart, MoveEnd, MoveRevoke Metrics
    // Getters
    int64_t get_copy_start_requests();
    int64_t get_copy_start_failures();
    int64_t get_copy_end_requests();
    int64_t get_copy_end_failures();
    int64_t get_copy_revoke_requests();
    int64_t get_copy_revoke_failures();
    int64_t get_move_start_requests();
    int64_t get_move_start_failures();
    int64_t get_move_end_requests();
    int64_t get_move_end_failures();
    int64_t get_move_revoke_requests();
    int64_t get_move_revoke_failures();
    int64_t get_evict_disk_replica_requests();
    int64_t get_evict_disk_replica_failures();
    int64_t get_keyed_requests_pending();
    int64_t get_keyed_requests_refused();
    int64_t get_disk_evict_queued_keys();
    int64_t get_disk_evict_removed_keys();
    int64_t get_disk_evict_not_found_keys();
    int64_t get_disk_evict_not_owned_keys();
    int64_t get_disk_evict_failed_keys();
    int64_t get_unmount_cleanup_targets();
    int64_t get_unmount_cleanup_removed_replicas();
    int64_t get_unmount_cleanup_removed_objects();
    int64_t get_unmount_cleanup_shards_left();
    int64_t get_mem_evict_tasks();
    int64_t get_mem_evict_tasks_short();
    double get_mem_evict_last_task_start_ratio();
    double get_mem_evict_last_task_end_ratio();
    double get_mem_evict_last_task_target_ratio();
    int64_t get_mem_evict_round_idle_min_seconds();
    int64_t get_mem_evict_round_idle_max_seconds();
    double get_mem_evict_round_inversion_seconds();
    int64_t get_mem_evict_round_inverted_bytes();
    int64_t get_mem_evicted_key_idle_count();
    int64_t get_mem_evicted_keys_no_access_record();
    int64_t get_mem_trimmed_keys();
    int64_t get_mem_trimmed_key_idle_count();
    std::optional<RecentMinMaxGauges::MinMax>
    get_mem_evicted_key_idle_recent_min_max();

    // Copy, Move, QueryTask, FetchTasks, MarkTaskToComplete Metrics
    void inc_create_copy_task_requests(int64_t val = 1);
    void inc_create_copy_task_failures(int64_t val = 1);
    void inc_create_move_task_requests(int64_t val = 1);
    void inc_create_move_task_failures(int64_t val = 1);
    void inc_query_task_requests(int64_t val = 1);
    void inc_query_task_failures(int64_t val = 1);
    void inc_fetch_tasks_requests(int64_t val = 1);
    void inc_fetch_tasks_failures(int64_t val = 1);
    void inc_update_task_requests(int64_t val = 1);
    void inc_update_task_failures(int64_t val = 1);

    // Copy, Move, QueryTask, FetchTasks, MarkTaskToComplete Metrics Getters
    int64_t get_create_copy_task_requests();
    int64_t get_create_copy_task_failures();
    int64_t get_create_move_task_requests();
    int64_t get_create_move_task_failures();
    int64_t get_query_task_requests();
    int64_t get_query_task_failures();
    int64_t get_fetch_tasks_requests();
    int64_t get_fetch_tasks_failures();
    int64_t get_update_task_requests();
    int64_t get_update_task_failures();

    // --- Serialization ---
    /**
     * @brief Serializes all managed metrics into Prometheus text format.
     * @return A string containing the metrics in Prometheus format.
     */
    std::string serialize_metrics();

    /**
     * @brief Generates a concise, human-readable summary of key metrics.
     * @return A string containing the formatted summary.
     */
    std::string get_summary_string();
    std::string get_summary_string_and_update_snapshot();

   private:
    // --- Private Constructor & Destructor ---
    MasterMetricManager();
    ~MasterMetricManager() = default;

    // Update all metrics once to ensure zero values are serialized
    void update_metrics_for_zero_output();
    std::string get_summary_string(bool update_summary_snapshot);

    struct SummaryCounters {
        int64_t exist_keys = 0;
        int64_t exist_key_fails = 0;
        int64_t put_starts = 0;
        int64_t put_start_fails = 0;
        int64_t put_start_alloc_fails = 0;
        int64_t put_start_partial_allocs = 0;
        int64_t put_ends = 0;
        int64_t put_end_fails = 0;
        int64_t put_revoke_requests = 0;
        int64_t put_revoke_fails = 0;
        int64_t get_replicas = 0;
        int64_t get_replica_fails = 0;
        int64_t removes = 0;
        int64_t remove_fails = 0;
        int64_t remove_all = 0;
        int64_t remove_all_fails = 0;
        int64_t create_move_tasks = 0;
        int64_t create_move_task_fails = 0;
        int64_t create_copy_tasks = 0;
        int64_t create_copy_task_fails = 0;
        int64_t query_tasks = 0;
        int64_t query_task_fails = 0;
        int64_t fetch_tasks = 0;
        int64_t fetch_task_fails = 0;
        int64_t copy_starts = 0;
        int64_t copy_start_fails = 0;
        int64_t copy_ends = 0;
        int64_t copy_end_fails = 0;
        int64_t copy_revokes = 0;
        int64_t copy_revoke_fails = 0;
        int64_t move_starts = 0;
        int64_t move_start_fails = 0;
        int64_t move_ends = 0;
        int64_t move_end_fails = 0;
        int64_t move_revokes = 0;
        int64_t move_revoke_fails = 0;
        int64_t evict_disk_replicas = 0;
        int64_t evict_disk_replica_fails = 0;
        int64_t batch_put_start_requests = 0;
        int64_t batch_put_start_fails = 0;
        int64_t batch_put_start_partial_successes = 0;
        int64_t batch_put_start_items = 0;
        int64_t batch_put_start_failed_items = 0;
        int64_t batch_put_end_requests = 0;
        int64_t batch_put_end_fails = 0;
        int64_t batch_put_end_partial_successes = 0;
        int64_t batch_put_end_items = 0;
        int64_t batch_put_end_failed_items = 0;
        int64_t batch_put_revoke_requests = 0;
        int64_t batch_put_revoke_fails = 0;
        int64_t batch_put_revoke_partial_successes = 0;
        int64_t batch_put_revoke_items = 0;
        int64_t batch_put_revoke_failed_items = 0;
        int64_t batch_get_replica_list_requests = 0;
        int64_t batch_get_replica_list_fails = 0;
        int64_t batch_get_replica_list_partial_successes = 0;
        int64_t batch_get_replica_list_items = 0;
        int64_t batch_get_replica_list_failed_items = 0;
        int64_t batch_exist_key_requests = 0;
        int64_t batch_exist_key_fails = 0;
        int64_t batch_exist_key_partial_successes = 0;
        int64_t batch_exist_key_items = 0;
        int64_t batch_exist_key_failed_items = 0;
        int64_t batch_query_ip_requests = 0;
        int64_t batch_query_ip_fails = 0;
        int64_t batch_query_ip_partial_successes = 0;
        int64_t batch_query_ip_items = 0;
        int64_t batch_query_ip_failed_items = 0;
        int64_t batch_replica_clear_requests = 0;
        int64_t batch_replica_clear_fails = 0;
        int64_t batch_replica_clear_partial_successes = 0;
        int64_t batch_replica_clear_items = 0;
        int64_t batch_replica_clear_failed_items = 0;
        int64_t eviction_success = 0;
        int64_t eviction_attempts = 0;
        int64_t evicted_key_count = 0;
        int64_t evicted_size = 0;
        int64_t mem_eviction_success = 0;
        int64_t mem_eviction_attempts = 0;
        int64_t mem_evicted_key_count = 0;
        int64_t mem_evicted_size = 0;
        int64_t nof_eviction_success = 0;
        int64_t nof_eviction_attempts = 0;
        int64_t nof_evicted_key_count = 0;
        int64_t nof_evicted_size = 0;
        int64_t ping = 0;
        int64_t ping_fails = 0;
        int64_t mark_task_to_complete_requests = 0;
        int64_t mark_task_to_complete_fails = 0;
    };

    struct SummarySnapshot {
        bool initialized = false;
        std::chrono::steady_clock::time_point timestamp;
        SummaryCounters counters;
    };

    // --- Metric Members ---
    std::mutex summary_snapshot_mutex_;
    SummarySnapshot summary_snapshot_;

    std::mutex storage_projection_mutex_;
    std::set<std::string> projected_mem_segments_;
    std::set<std::string> projected_nof_segments_;

    // Memory Storage Metrics
    ylt::metric::gauge_t
        mem_allocated_size_;  // Overall memory usage update for gauge
    ylt::metric::gauge_t
        mem_total_capacity_;  // Overall memory capacity update for gauge
    ylt::metric::dynamic_gauge_1t
        mem_allocated_size_per_segment_;  // Segment memory usage update for
                                          // gauge
    ylt::metric::dynamic_gauge_1t
        mem_total_capacity_per_segment_;  // Segment memory capacity update for
                                          // gauge

    // NoF Segment Metrics
    ylt::metric::gauge_t
        nof_allocated_size_;  // Overall NoF SSD usage update for gauge
    ylt::metric::gauge_t
        nof_total_capacity_;  // Overall NoF SSD capacity update for gauge
    ylt::metric::dynamic_gauge_1t
        nof_allocated_size_per_segment_;  // NoF segment usage update for
                                          // gauge
    ylt::metric::dynamic_gauge_1t
        nof_total_capacity_per_segment_;  // NoF segment capacity update for
                                          // gauge

    // File Storage Metrics
    ylt::metric::gauge_t file_allocated_size_;
    ylt::metric::gauge_t file_total_capacity_;
    std::atomic<bool> dfs_capacity_unlimited_{false};

    // Key/Value Metrics
    ylt::metric::gauge_t key_count_;
    ylt::metric::gauge_t soft_pin_key_count_;
    ylt::metric::histogram_t value_size_distribution_;

    // Cluster Metrics
    ylt::metric::gauge_t active_clients_;

    // Operation Statistics
    ylt::metric::counter_t put_start_requests_;
    ylt::metric::counter_t put_start_failures_;
    ylt::metric::counter_t put_start_alloc_failures_;
    ylt::metric::counter_t put_start_partial_allocations_;
    ylt::metric::counter_t put_end_requests_;
    ylt::metric::counter_t put_end_failures_;
    ylt::metric::counter_t put_revoke_requests_;
    ylt::metric::counter_t put_revoke_failures_;
    ylt::metric::counter_t get_replica_list_requests_;
    ylt::metric::counter_t get_replica_list_failures_;
    ylt::metric::counter_t get_replica_list_by_regex_requests_;
    ylt::metric::counter_t get_replica_list_by_regex_failures_;
    ylt::metric::counter_t exist_key_requests_;
    ylt::metric::counter_t exist_key_failures_;
    ylt::metric::counter_t remove_requests_;
    ylt::metric::counter_t remove_failures_;
    ylt::metric::counter_t remove_by_regex_requests_;
    ylt::metric::counter_t remove_by_regex_failures_;
    ylt::metric::counter_t remove_all_requests_;
    ylt::metric::counter_t remove_all_failures_;
    ylt::metric::counter_t mount_segment_requests_;
    ylt::metric::counter_t mount_segment_failures_;
    ylt::metric::counter_t unmount_segment_requests_;
    ylt::metric::counter_t unmount_segment_failures_;
    ylt::metric::counter_t remount_segment_requests_;
    ylt::metric::counter_t remount_segment_failures_;
    ylt::metric::counter_t mount_nof_segment_requests_;
    ylt::metric::counter_t mount_nof_segment_failures_;
    ylt::metric::counter_t unmount_nof_segment_requests_;
    ylt::metric::counter_t unmount_nof_segment_failures_;
    ylt::metric::counter_t remount_nof_segment_requests_;
    ylt::metric::counter_t remount_nof_segment_failures_;
    ylt::metric::counter_t ping_requests_;
    ylt::metric::counter_t ping_failures_;
    ylt::metric::counter_t nof_heartbeat_success_total_;
    ylt::metric::counter_t nof_heartbeat_failure_total_;
    ylt::metric::counter_t nof_heartbeat_timeout_total_;
    ylt::metric::counter_t nof_segments_unmounted_by_heartbeat_total_;
    ylt::metric::histogram_t nof_heartbeat_probe_latency_ms_;

    // Batch Operation Statistics
    ylt::metric::counter_t batch_exist_key_requests_;
    ylt::metric::counter_t batch_exist_key_failures_;
    ylt::metric::counter_t batch_exist_key_partial_successes_;
    ylt::metric::counter_t batch_exist_key_items_;
    ylt::metric::counter_t batch_exist_key_failed_items_;
    ylt::metric::dynamic_counter_1t batch_exist_key_rejected_;
    ylt::metric::histogram_t batch_exist_key_queue_wait_ms_;
    ylt::metric::counter_t batch_query_ip_requests_;
    ylt::metric::counter_t batch_query_ip_failures_;
    ylt::metric::counter_t batch_query_ip_partial_successes_;
    ylt::metric::counter_t batch_query_ip_items_;
    ylt::metric::counter_t batch_query_ip_failed_items_;
    ylt::metric::counter_t batch_replica_clear_requests_;
    ylt::metric::counter_t batch_replica_clear_failures_;
    ylt::metric::counter_t batch_replica_clear_partial_successes_;
    ylt::metric::counter_t batch_replica_clear_items_;
    ylt::metric::counter_t batch_replica_clear_failed_items_;
    ylt::metric::counter_t batch_get_replica_list_requests_;
    ylt::metric::counter_t batch_get_replica_list_failures_;
    ylt::metric::counter_t batch_get_replica_list_partial_successes_;
    ylt::metric::counter_t batch_get_replica_list_items_;
    ylt::metric::counter_t batch_get_replica_list_failed_items_;
    ylt::metric::counter_t batch_put_start_requests_;
    ylt::metric::counter_t batch_put_start_failures_;
    ylt::metric::counter_t batch_put_start_partial_successes_;
    ylt::metric::counter_t batch_put_start_items_;
    ylt::metric::counter_t batch_put_start_failed_items_;
    ylt::metric::counter_t batch_put_end_requests_;
    ylt::metric::counter_t batch_put_end_failures_;
    ylt::metric::counter_t batch_put_end_partial_successes_;
    ylt::metric::counter_t batch_put_end_items_;
    ylt::metric::counter_t batch_put_end_failed_items_;
    ylt::metric::counter_t batch_put_revoke_requests_;
    ylt::metric::counter_t batch_put_revoke_failures_;
    ylt::metric::counter_t batch_put_revoke_partial_successes_;
    ylt::metric::counter_t batch_put_revoke_items_;
    ylt::metric::counter_t batch_put_revoke_failed_items_;

    // Store-observed cache reuse statistics. These counters do not represent
    // end-to-end request/token-level cache hit ratio.
    ylt::metric::counter_t mem_cache_hit_nums_;
    ylt::metric::counter_t file_cache_hit_nums_;
    ylt::metric::counter_t mem_cache_hit_bytes_;
    ylt::metric::counter_t file_cache_hit_bytes_;
    ylt::metric::gauge_t mem_cache_nums_;
    ylt::metric::gauge_t file_cache_nums_;

    ylt::metric::counter_t valid_get_nums_;
    ylt::metric::counter_t total_get_nums_;

    static const inline std::unordered_map<CacheHitStat, std::string>
        stat_names_ = {{CacheHitStat::MEMORY_HITS, "memory_hits"},
                       {CacheHitStat::SSD_HITS, "ssd_hits"},
                       {CacheHitStat::MEMORY_TOTAL, "memory_total"},
                       {CacheHitStat::SSD_TOTAL, "ssd_total"},
                       {CacheHitStat::MEMORY_HIT_RATE, "memory_hit_rate"},
                       {CacheHitStat::SSD_HIT_RATE, "ssd_hit_rate"},
                       {CacheHitStat::OVERALL_HIT_RATE, "overall_hit_rate"},
                       {CacheHitStat::VALID_GET_RATE, "valid_get_rate"}};

    // Eviction Metrics
    // total eviction metrics
    ylt::metric::counter_t eviction_success_;
    ylt::metric::counter_t eviction_attempts_;
    ylt::metric::counter_t evicted_key_count_;
    ylt::metric::counter_t evicted_size_;
    // mem eviction metrics
    ylt::metric::counter_t mem_eviction_success_;
    ylt::metric::counter_t mem_eviction_attempts_;
    ylt::metric::counter_t mem_evicted_key_count_;
    ylt::metric::counter_t mem_evicted_size_;
    // nof eviction metrics
    ylt::metric::counter_t nof_eviction_success_;
    ylt::metric::counter_t nof_eviction_attempts_;
    ylt::metric::counter_t nof_evicted_key_count_;
    ylt::metric::counter_t nof_evicted_size_;

    // Skip-offload Metrics (skip_offload_key_suffixes)
    ylt::metric::counter_t offload_skipped_keys_;

    // PutStart Discard Metrics
    ylt::metric::counter_t put_start_discard_cnt_;
    ylt::metric::counter_t put_start_release_cnt_;
    ylt::metric::gauge_t put_start_discarded_staging_size_;

    // Promotion-on-hit Metrics
    ylt::metric::gauge_t promotion_in_flight_metric_;
    ylt::metric::counter_t promotion_admitted_;
    ylt::metric::counter_t promotion_completed_;
    ylt::metric::counter_t promotion_completed_bytes_;
    ylt::metric::counter_t promotion_expired_;
    ylt::metric::counter_t promotion_failed_;
    ylt::metric::counter_t promotion_execution_gave_up_;
    ylt::metric::counter_t promotion_cancelled_;
    ylt::metric::counter_t promotion_rejected_frequency_;
    ylt::metric::counter_t promotion_rejected_watermark_;
    ylt::metric::counter_t promotion_rejected_cap_;
    // Promotion retry candidate metrics
    ylt::metric::counter_t promotion_candidate_recorded_;
    ylt::metric::counter_t promotion_candidate_admitted_;
    ylt::metric::counter_t promotion_candidate_admission_rejected_;
    ylt::metric::counter_t promotion_candidate_expired_evaluated_;
    ylt::metric::counter_t promotion_candidate_expired_unevaluated_;
    ylt::metric::counter_t promotion_candidate_dropped_limit_;

    ylt::metric::dynamic_counter_2t tenant_quota_reject_total_;
    ylt::metric::dynamic_counter_1t tenant_evict_bytes_total_;

    // Snapshot Metrics
    ylt::metric::histogram_t snapshot_duration_ms_;
    ylt::metric::counter_t snapshot_success_;
    ylt::metric::counter_t snapshot_fail_;
    // CopyStart, CopyEnd, CopyRevoke, MoveStart, MoveEnd, MoveRevoke Metrics
    ylt::metric::counter_t copy_start_requests_;
    ylt::metric::counter_t copy_start_failures_;
    ylt::metric::counter_t copy_end_requests_;
    ylt::metric::counter_t copy_end_failures_;
    ylt::metric::counter_t copy_revoke_requests_;
    ylt::metric::counter_t copy_revoke_failures_;
    ylt::metric::counter_t move_start_requests_;
    ylt::metric::counter_t move_start_failures_;
    ylt::metric::counter_t move_end_requests_;
    ylt::metric::counter_t move_end_failures_;
    ylt::metric::counter_t move_revoke_requests_;
    ylt::metric::counter_t move_revoke_failures_;
    ylt::metric::counter_t evict_disk_replica_requests_;
    ylt::metric::counter_t evict_disk_replica_failures_;
    ylt::metric::gauge_t keyed_requests_pending_;
    ylt::metric::counter_t keyed_requests_refused_;
    ylt::metric::histogram_t offload_notify_request_latency_ms_;
    ylt::metric::histogram_t snapshot_exclusive_wait_ms_;
    ylt::metric::counter_t checkpoint_writer_yields_;
    ylt::metric::gauge_t disk_evict_queued_keys_;
    ylt::metric::counter_t disk_evict_removed_keys_;
    ylt::metric::counter_t disk_evict_not_found_keys_;
    ylt::metric::counter_t disk_evict_not_owned_keys_;
    ylt::metric::counter_t disk_evict_failed_keys_;
    ylt::metric::histogram_t disk_evict_request_latency_ms_;
    ylt::metric::dynamic_counter_1t disk_evict_if_idle_groups_;
    ylt::metric::dynamic_counter_1t disk_evict_if_idle_bytes_;
    ExportableEmptyHistogram disk_evict_if_idle_least_idle_seconds_;
    ExportableEmptyHistogram disk_evicted_key_idle_seconds_;
    ylt::metric::counter_t disk_evicted_keys_no_access_record_;
    ylt::metric::gauge_t unmount_cleanup_targets_;
    ylt::metric::histogram_t unmount_cleanup_latency_ms_;
    ylt::metric::counter_t unmount_cleanup_removed_replicas_;
    ylt::metric::counter_t unmount_cleanup_removed_objects_;
    ylt::metric::gauge_t unmount_cleanup_shards_left_;
    ylt::metric::counter_t mem_evict_tasks_;
    ylt::metric::counter_t mem_evict_tasks_short_;
    ylt::metric::histogram_t mem_evict_task_duration_ms_;
    ylt::metric::gauge_d mem_evict_last_task_start_ratio_;
    ylt::metric::gauge_d mem_evict_last_task_end_ratio_;
    ylt::metric::gauge_d mem_evict_last_task_target_ratio_;
    ylt::metric::gauge_t mem_evict_round_idle_min_seconds_;
    ylt::metric::gauge_t mem_evict_round_idle_max_seconds_;
    ylt::metric::gauge_d mem_evict_round_inversion_seconds_;
    ylt::metric::gauge_t mem_evict_round_inverted_bytes_;
    ylt::metric::counter_t mem_lru_touch_;
    ylt::metric::counter_t mem_lru_lock_contended_;
    ylt::metric::gauge_t mem_evict_pending_objects_;
    ylt::metric::counter_t mem_evict_pending_returned_;
    ylt::metric::counter_t replica_reordered_by_heartbeat_;
    ylt::metric::gauge_t heartbeat_lost_clients_;
    ylt::metric::dynamic_gauge_1t client_state_;
    ylt::metric::gauge_t fenced_segments_;
    ylt::metric::counter_t allocation_fence_suspended_;
    ylt::metric::dynamic_counter_1t second_replica_alloc_fail_;
    ylt::metric::counter_t put_replica_write_failed_;
    ylt::metric::counter_t mem1_ssd2_dropped_replicas_;
    ylt::metric::counter_t mem1_ssd2_kept_replicas_;
    ylt::metric::counter_t mem1_ssd2_skipped_replicas_;
    ylt::metric::counter_t mem1_ssd2_requeued_;
    ylt::metric::gauge_t mem1_ssd2_drop_pending_bytes_;
    ylt::metric::gauge_t mem1_ssd2_drop_pending_replicas_;
    ylt::metric::dynamic_gauge_2t object_protection_objects_;
    ylt::metric::dynamic_gauge_2t object_protection_bytes_;
    ExportableEmptyHistogram mem_evicted_key_idle_seconds_;
    RecentMinMaxGauges mem_evicted_key_idle_recent_;
    ylt::metric::counter_t mem_evicted_keys_no_access_record_;
    ylt::metric::counter_t mem_trimmed_keys_;
    ExportableEmptyHistogram mem_trimmed_key_idle_seconds_;

    // Copy and Move, FetchTasks, MarkTaskToComplete Metrics
    ylt::metric::counter_t create_copy_task_requests_;
    ylt::metric::counter_t create_copy_task_failures_;
    ylt::metric::counter_t create_move_task_requests_;
    ylt::metric::counter_t create_move_task_failures_;
    ylt::metric::counter_t query_task_requests_;
    ylt::metric::counter_t query_task_failures_;
    ylt::metric::counter_t fetch_tasks_requests_;
    ylt::metric::counter_t fetch_tasks_failures_;
    ylt::metric::counter_t mark_task_to_complete_requests_;
    ylt::metric::counter_t mark_task_to_complete_failures_;
};

}  // namespace mooncake
