#include "master_metric_manager.h"

#include <glog/logging.h>
#include <algorithm>
#include <iomanip>  // For std::fixed, std::setprecision
#include <limits>   // For std::numeric_limits
#include <sstream>  // For string building during serialization
#include <vector>   // Required by histogram serialization
#include <cmath>

#include "client_metric.h"  // kSsdEvictedKeyIdleBucketSeconds
#include "ec_metrics.h"
#include "jemalloc_metrics.h"
#include "segment.h"
#include "utils.h"

namespace mooncake {

namespace {

// Seconds: 10 s - 4 min, every minute to an hour, then up to a day.
std::vector<double> MemEvictedKeyIdleBuckets() {
    std::vector<double> buckets{10, 30, 60, 120, 180};
    for (int seconds = 240; seconds <= 3600; seconds += 60) {
        buckets.push_back(seconds);
    }
    for (const double seconds :
         {4500, 5400, 7200, 10800, 14400, 21600, 43200, 86400}) {
        buckets.push_back(seconds);
    }
    return buckets;
}

}  // namespace

RecentMinMaxGauges::RecentMinMaxGauges(std::string min_name,
                                       std::string min_help,
                                       std::string max_name,
                                       std::string max_help)
    : min_gauge_(std::move(min_name), std::move(min_help)),
      max_gauge_(std::move(max_name), std::move(max_help)) {}

int64_t RecentMinMaxGauges::SlotIndex(Clock::time_point now) {
    return now.time_since_epoch() / kSlot;
}

void RecentMinMaxGauges::Record(MinMax values, Clock::time_point now) {
    const int64_t index = SlotIndex(now);
    std::lock_guard<std::mutex> lock(mutex_);
    Slot& slot = slots_[index % slots_.size()];
    if (slot.index != index) {
        slot = {.index = index, .values = values};
        return;
    }
    slot.values.min = std::min(slot.values.min, values.min);
    slot.values.max = std::max(slot.values.max, values.max);
}

std::optional<RecentMinMaxGauges::MinMax> RecentMinMaxGauges::GetLocked(
    int64_t now_index) const {
    std::optional<MinMax> result;
    for (const Slot& slot : slots_) {
        if (slot.index < 0 || slot.index < now_index - kSlots ||
            slot.index > now_index) {
            continue;
        }
        if (!result) {
            result = slot.values;
            continue;
        }
        result->min = std::min(result->min, slot.values.min);
        result->max = std::max(result->max, slot.values.max);
    }
    return result;
}

std::optional<RecentMinMaxGauges::MinMax> RecentMinMaxGauges::Get(
    Clock::time_point now) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return GetLocked(SlotIndex(now));
}

void RecentMinMaxGauges::Serialize(std::string& str, Clock::time_point now) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto values = GetLocked(SlotIndex(now));
    if (!values) {
        return;
    }
    // update() also marks a gauge at 0 as changed, which ylt needs to
    // export it.
    min_gauge_.update(values->min);
    max_gauge_.update(values->max);
    min_gauge_.serialize(str);
    max_gauge_.serialize(str);
}

// --- Singleton Instance ---
MasterMetricManager& MasterMetricManager::instance() {
    // Guaranteed to be lazy initialized and thread-safe in C++11+
    static MasterMetricManager static_instance;
    return static_instance;
}

// --- Constructor ---
MasterMetricManager::MasterMetricManager()
    // Initialize Gauges
    : mem_allocated_size_(
          "master_allocated_bytes",
          "Total memory bytes currently allocated across all segments"),
      mem_total_capacity_("master_total_capacity_bytes",
                          "Total memory capacity across all mounted segments"),
      mem_allocated_size_per_segment_(
          "segment_allocated_bytes",
          "Total memory bytes currently allocated of the segment", {"segment"}),
      mem_total_capacity_per_segment_(
          "segment_total_capacity_bytes",
          "Total memory capacity of the mounted segment", {"segment"}),
      nof_allocated_size_(
          "master_nof_allocated_bytes",
          "Total nof ssd bytes currently allocated across all segments"),
      nof_total_capacity_("master_total_nof_capacity_bytes",
                          "Total nof ssd capacity across all mounted segments"),
      nof_allocated_size_per_segment_(
          "nof_segment_allocated_bytes",
          "Total nof ssd bytes currently allocated of the segment",
          {"segment"}),
      nof_total_capacity_per_segment_(
          "nof_segment_total_capacity_bytes",
          "Total nof ssd capacity of the mounted segment", {"segment"}),
      file_allocated_size_(
          "master_allocated_file_size_bytes",
          "Total bytes currently allocated for file storage in 3fs/nfs"),
      file_total_capacity_("master_total_file_capacity_bytes",
                           "Total capacity for file storage in 3fs/nfs"),
      key_count_("master_key_count",
                 "Total number of keys managed by the master"),
      soft_pin_key_count_(
          "master_soft_pin_key_count",
          "Total number of soft-pinned keys managed by the master"),
      // Initialize Histogram (4KB, 64KB, 256KB, 1MB, 4MB, 16MB, 64MB)
      value_size_distribution_(
          "master_value_size_bytes", "Distribution of object value sizes",
          {4096, 65536, 262144, 1048576, 4194304, 16777216, 67108864}),
      // Initialize cluster metrics
      active_clients_("master_active_clients",
                      "Total number of active clients"),

      // Initialize Request Counters
      put_start_requests_("master_put_start_requests_total",
                          "Total number of PutStart requests received"),
      put_start_failures_("master_put_start_failures_total",
                          "Total number of failed PutStart requests"),
      put_start_alloc_failures_(
          "master_put_start_alloc_failures_total",
          "Total number of PutStart failures caused by replica allocation "
          "failure"),
      put_start_partial_allocations_(
          "master_put_start_partial_allocations_total",
          "Total number of PutStart requests that succeeded with fewer "
          "replicas than requested (best-effort degradation)"),
      put_end_requests_("master_put_end_requests_total",
                        "Total number of PutEnd requests received"),
      put_end_failures_("master_put_end_failures_total",
                        "Total number of failed PutEnd requests"),
      put_revoke_requests_("master_put_revoke_requests_total",
                           "Total number of PutRevoke requests received"),
      put_revoke_failures_("master_put_revoke_failures_total",
                           "Total number of failed PutRevoke requests"),
      get_replica_list_requests_(
          "master_get_replica_list_requests_total",
          "Total number of GetReplicaList requests received"),
      get_replica_list_failures_(
          "master_get_replica_list_failures_total",
          "Total number of failed GetReplicaList requests"),
      get_replica_list_by_regex_requests_(
          "master_get_replica_list_by_regex_requests_total",
          "Total number of GetReplicaListByRegex requests received"),
      get_replica_list_by_regex_failures_(
          "master_get_replica_list_by_regex_failures_total",
          "Total number of failed GetReplicaListByRegex requests"),
      exist_key_requests_("master_exist_key_requests_total",
                          "Total number of ExistKey requests received"),
      exist_key_failures_("master_exist_key_failures_total",
                          "Total number of failed ExistKey requests"),
      remove_requests_("master_remove_requests_total",
                       "Total number of Remove requests received"),
      remove_failures_("master_remove_failures_total",
                       "Total number of failed Remove requests"),
      remove_by_regex_requests_(
          "master_remove_by_regex_requests_total",
          "Total number of RemoveByRegex requests received"),
      remove_by_regex_failures_(
          "master_remove_by_regex_failures_total",
          "Total number of failed RemoveByRegex requests"),
      remove_all_requests_("master_remove_all_requests_total",
                           "Total number of Remove all requests received"),
      remove_all_failures_("master_remove_all_failures_total",
                           "Total number of failed Remove all requests"),

      mount_segment_requests_("master_mount_segment_requests_total",
                              "Total number of MountSegment requests received"),
      mount_segment_failures_("master_mount_segment_failures_total",
                              "Total number of failed MountSegment requests"),
      unmount_segment_requests_(
          "master_unmount_segment_requests_total",
          "Total number of UnmountSegment requests received"),
      unmount_segment_failures_(
          "master_unmount_segment_failures_total",
          "Total number of failed UnmountSegment requests"),
      remount_segment_requests_(
          "master_remount_segment_requests_total",
          "Total number of RemountSegment requests received"),
      remount_segment_failures_(
          "master_remount_segment_failures_total",
          "Total number of failed RemountSegment requests"),
      mount_nof_segment_requests_(
          "master_mount_nof_segment_requests_total",
          "Total number of MountNoFSegment requests received"),
      mount_nof_segment_failures_(
          "master_mount_nof_segment_failures_total",
          "Total number of failed MountNoFSegment requests"),
      unmount_nof_segment_requests_(
          "master_unmount_nof_segment_requests_total",
          "Total number of UnmountNoFSegment requests received"),
      unmount_nof_segment_failures_(
          "master_unmount_nof_segment_failures_total",
          "Total number of failed UnmountNoFSegment requests"),
      remount_nof_segment_requests_(
          "master_remount_nof_segment_requests_total",
          "Total number of RemountNoFSegment requests received"),
      remount_nof_segment_failures_(
          "master_remount_nof_segment_failures_total",
          "Total number of failed RemountNoFSegment requests"),
      ping_requests_("master_ping_requests_total",
                     "Total number of ping requests received"),
      ping_failures_("master_ping_failures_total",
                     "Total number of failed ping requests"),
      nof_heartbeat_success_total_(
          "master_nof_heartbeat_success_total",
          "Total number of successful NoF heartbeat probes"),
      nof_heartbeat_failure_total_(
          "master_nof_heartbeat_failure_total",
          "Total number of failed NoF heartbeat probes"),
      nof_heartbeat_timeout_total_(
          "master_nof_heartbeat_timeout_total",
          "Total number of timed out NoF heartbeat probes"),
      nof_segments_unmounted_by_heartbeat_total_(
          "master_nof_segments_unmounted_by_heartbeat_total",
          "Total number of NoF segments unmounted due to heartbeat failures"),
      nof_heartbeat_probe_latency_ms_(
          "master_nof_heartbeat_probe_latency_ms",
          "Latency distribution of NoF heartbeat probes in milliseconds",
          {1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000}),

      // Initialize Batch Request Counters
      batch_exist_key_requests_(
          "master_batch_exist_key_requests_total",
          "Total number of BatchExistKey requests received"),
      batch_exist_key_failures_(
          "master_batch_exist_key_failures_total",
          "Total number of failed BatchExistKey requests"),
      batch_exist_key_partial_successes_(
          "master_batch_exist_key_partial_successes_total",
          "Total number of partially successful BatchExistKey requests"),
      batch_exist_key_items_(
          "master_batch_exist_key_items_total",
          "Total number of items processed in BatchExistKey requests"),
      batch_exist_key_failed_items_(
          "master_batch_exist_key_failed_items_total",
          "Total number of failed items in BatchExistKey requests"),
      batch_exist_key_rejected_(
          "master_batch_exist_key_rejected_total",
          "BatchExistKey requests queued for the lookup workers (above "
          "batch_exist_max_inline_keys) answered without a lookup, by "
          "reason: queue_full, queue_timeout or not_serving",
          {"reason"}),
      batch_exist_key_queue_wait_ms_(
          "master_batch_exist_key_queue_wait_ms",
          "Time a BatchExistKey request above batch_exist_max_inline_keys "
          "waited for a lookup worker, in milliseconds",
          {1, 5, 10, 50, 100, 200, 500, 1000, 2000, 5000}),
      batch_query_ip_requests_(
          "master_batch_query_ip_requests_total",
          "Total number of BatchQueryIp requests received"),
      batch_query_ip_failures_("master_batch_query_ip_failures_total",
                               "Total number of failed BatchQueryIp requests"),
      batch_query_ip_partial_successes_(
          "master_batch_query_ip_partial_successes_total",
          "Total number of partially successful BatchQueryIp requests"),
      batch_query_ip_items_(
          "master_batch_query_ip_items_total",
          "Total number of items processed in BatchQueryIp requests"),
      batch_query_ip_failed_items_(
          "master_batch_query_ip_failed_items_total",
          "Total number of failed items in BatchQueryIp requests"),
      batch_replica_clear_requests_(
          "master_batch_replica_clear_requests_total",
          "Total number of BatchReplicaClear requests received"),
      batch_replica_clear_failures_(
          "master_batch_replica_clear_failures_total",
          "Total number of failed BatchReplicaClear requests"),
      batch_replica_clear_partial_successes_(
          "master_batch_replica_clear_partial_successes_total",
          "Total number of partially successful BatchReplicaClear requests"),
      batch_replica_clear_items_(
          "master_batch_replica_clear_items_total",
          "Total number of items processed in BatchReplicaClear requests"),
      batch_replica_clear_failed_items_(
          "master_batch_replica_clear_failed_items_total",
          "Total number of failed items in BatchReplicaClear requests"),
      batch_get_replica_list_requests_(
          "master_batch_get_replica_list_requests_total",
          "Total number of BatchGetReplicaList requests received"),
      batch_get_replica_list_failures_(
          "master_batch_get_replica_list_failures_total",
          "Total number of failed BatchGetReplicaList requests"),
      batch_get_replica_list_partial_successes_(
          "master_batch_get_replica_list_partial_successes_total",
          "Total number of partially successful BatchGetReplicaList requests"),
      batch_get_replica_list_items_(
          "master_batch_get_replica_list_items_total",
          "Total number of items processed in BatchGetReplicaList requests"),
      batch_get_replica_list_failed_items_(
          "master_batch_get_replica_list_failed_items_total",
          "Total number of failed items in BatchGetReplicaList requests"),
      batch_put_start_requests_(
          "master_batch_put_start_requests_total",
          "Total number of BatchPutStart requests received"),
      batch_put_start_failures_(
          "master_batch_put_start_failures_total",
          "Total number of failed BatchPutStart requests"),
      batch_put_start_partial_successes_(
          "master_batch_put_start_partial_successes_total",
          "Total number of partially successful BatchPutStart requests"),
      batch_put_start_items_(
          "master_batch_put_start_items_total",
          "Total number of items processed in BatchPutStart requests"),
      batch_put_start_failed_items_(
          "master_batch_put_start_failed_items_total",
          "Total number of failed items in BatchPutStart requests"),
      batch_put_end_requests_("master_batch_put_end_requests_total",
                              "Total number of BatchPutEnd requests received"),
      batch_put_end_failures_("master_batch_put_end_failures_total",
                              "Total number of failed BatchPutEnd requests"),
      batch_put_end_partial_successes_(
          "master_batch_put_end_partial_successes_total",
          "Total number of partially successful BatchPutEnd requests"),
      batch_put_end_items_(
          "master_batch_put_end_items_total",
          "Total number of items processed in BatchPutEnd requests"),
      batch_put_end_failed_items_(
          "master_batch_put_end_failed_items_total",
          "Total number of failed items in BatchPutEnd requests"),
      batch_put_revoke_requests_(
          "master_batch_put_revoke_requests_total",
          "Total number of BatchPutRevoke requests received"),
      batch_put_revoke_failures_(
          "master_batch_put_revoke_failures_total",
          "Total number of failed BatchPutRevoke requests"),
      batch_put_revoke_partial_successes_(
          "master_batch_put_revoke_partial_successes_total",
          "Total number of partially successful BatchPutRevoke requests"),
      batch_put_revoke_items_(
          "master_batch_put_revoke_items_total",
          "Total number of items processed in BatchPutRevoke requests"),
      batch_put_revoke_failed_items_(
          "master_batch_put_revoke_failed_items_total",
          "Total number of failed items in BatchPutRevoke requests"),

      // Initialize Store-observed cache reuse metrics. These are not
      // end-to-end request/token-level cache hit ratio metrics.
      mem_cache_hit_nums_("mem_cache_hit_nums_",
                          "Total number of GetReplicaList results served from "
                          "the memory pool"),
      file_cache_hit_nums_("file_cache_hit_nums_",
                           "Total number of GetReplicaList results served from "
                           "the SSD cache"),
      mem_cache_hit_bytes_("mem_cache_hit_bytes_total",
                           "Total bytes of GetReplicaList results served from "
                           "the memory pool"),
      file_cache_hit_bytes_("file_cache_hit_bytes_total",
                            "Total bytes of GetReplicaList results served from "
                            "the SSD cache"),
      mem_cache_nums_("mem_cache_nums_",
                      "Current number of cached values in the memory pool"),
      file_cache_nums_("file_cache_nums_",
                       "Current number of cached values in SSD cache"),
      valid_get_nums_("valid_get_nums_",
                      "Total number of GetReplicaList operations that returned "
                      "at least one completed replica"),
      total_get_nums_("total_get_nums_",
                      "Total number of GetReplicaList operations"),

      // Initialize Eviction Counters
      // total eviction
      eviction_success_("master_successful_evictions_total",
                        "Total number of successful eviction operations"),
      eviction_attempts_("master_attempted_evictions_total",
                         "Total number of attempted eviction operations"),
      evicted_key_count_("master_evicted_key_count",
                         "Total number of keys evicted"),
      evicted_size_("master_evicted_size_bytes",
                    "Total bytes of evicted objects"),
      // mem eviction
      mem_eviction_success_(
          "master_successful_evictions_mem",
          "Total number of successful eviction operations in mem"),
      mem_eviction_attempts_(
          "master_attempted_evictions_mem",
          "Total number of attempted eviction operations in mem"),
      mem_evicted_key_count_("master_evicted_key_count_mem",
                             "Total number of keys evicted in mem"),
      mem_evicted_size_("master_evicted_size_bytes_mem",
                        "Total bytes of evicted objects in mem"),
      // nof eviction
      nof_eviction_success_(
          "master_successful_evictions_nof",
          "Total number of successful eviction operations in nof"),
      nof_eviction_attempts_(
          "master_attempted_evictions_nof",
          "Total number of attempted eviction operations in nof"),
      nof_evicted_key_count_("master_evicted_key_count_nof",
                             "Total number of keys evicted in nof"),
      nof_evicted_size_("master_evicted_size_bytes_nof",
                        "Total bytes of evicted objects in nof"),
      offload_skipped_keys_("master_offload_skipped_keys_total",
                            "Total number of eager offloads skipped by "
                            "skip_offload_key_suffixes"),

      // Initialize Discarded Replicas Counters
      put_start_discard_cnt_("master_put_start_discard_cnt",
                             "Total number of discarded PutStart operations"),
      put_start_release_cnt_("master_put_start_release_cnt",
                             "Total number of released PutStart operations"),
      put_start_discarded_staging_size_(
          "master_put_start_discarded_staging_size",
          "Total size of memory replicas in discarded but not yet released "
          "PutStart operations"),

      // Promotion-on-hit Metrics
      promotion_in_flight_metric_(
          "master_promotion_in_flight",
          "Current number of in-flight L2->L1 promotion tasks"),
      promotion_admitted_(
          "master_promotion_admitted_total",
          "Total promotion tasks admitted past all gates and enqueued"),
      promotion_completed_(
          "master_promotion_completed_total",
          "Total promotion tasks committed via NotifyPromotionSuccess"),
      promotion_completed_bytes_(
          "master_promotion_completed_bytes_total",
          "Total bytes promoted from LOCAL_DISK to MEMORY"),
      promotion_expired_("master_promotion_expired_total",
                         "Total promotion tasks expired via the reaper "
                         "(put_start_release_timeout_sec)"),
      promotion_failed_(
          "master_promotion_failed_total",
          "Total promotion tasks aborted by holder via "
          "NotifyPromotionFailure (holder reported a downstream failure)"),
      promotion_execution_gave_up_(
          "master_promotion_execution_gave_up_total",
          "Total promotion admission chains permanently abandoned after "
          "kMaxPromotionExecutionFailures consecutive execution failures "
          "(self-sustaining cycle stopped; reads can still re-admit)"),
      promotion_cancelled_(
          "master_promotion_cancelled_total",
          "Total promotion tasks removed because the prerequisite went "
          "away: object removal mid-flight (Remove / UpsertStart / etc.), "
          "holder-client expiry (ClearInvalidHandles), or staged replica "
          "lost (NotifyPromotionSuccess committed=false)"),
      promotion_rejected_frequency_(
          "master_promotion_rejected_frequency_total",
          "Promotion attempts rejected because CountMinSketch frequency "
          "was below promotion_admission_threshold"),
      promotion_rejected_watermark_(
          "master_promotion_rejected_watermark_total",
          "Promotion attempts rejected because DRAM was at or above the "
          "eviction high watermark"),
      promotion_rejected_cap_(
          "master_promotion_rejected_cap_total",
          "Promotion attempts rejected because promotion_in_flight was at "
          "promotion_queue_limit"),
      promotion_candidate_recorded_(
          "master_promotion_candidate_recorded_total",
          "New promotion retry candidate entries created"),
      promotion_candidate_admitted_(
          "master_promotion_candidate_admitted_total",
          "Promotion retry candidates successfully queued on background retry"),
      promotion_candidate_admission_rejected_(
          "master_promotion_candidate_admission_rejected_total",
          "Promotion retry candidates that hit a gate again during retry scan"),
      promotion_candidate_expired_evaluated_(
          "master_promotion_candidate_expired_evaluated_total",
          "Promotion retry candidates expired or exhausted during a retry "
          "scan"),
      promotion_candidate_expired_unevaluated_(
          "master_promotion_candidate_expired_unevaluated_total",
          "Promotion retry candidates that aged out before the background "
          "scheduler ever evaluated them (scan budget too small to reach "
          "their shard within the TTL window)"),
      promotion_candidate_dropped_limit_(
          "master_promotion_candidate_dropped_limit_total",
          "Promotion retry candidates dropped at record time because the "
          "global candidate count limit was reached"),
      tenant_quota_reject_total_(
          "mooncake_tenant_quota_reject_total",
          "Total number of tenant quota admission rejects",
          {"tenant_id", "reason"}),
      tenant_evict_bytes_total_(
          "mooncake_tenant_evict_bytes_total",
          "Total bytes evicted by tenant-scoped quota eviction", {"tenant_id"}),

      // Snapshot Metrics
      snapshot_duration_ms_(
          "master_snapshot_duration_ms",
          "Distribution of snapshot operation durations in milliseconds",
          {0, 500, 1000, 5000, 10000, 30000, 60000, 120000, 180000, 240000,
           300000}),
      snapshot_success_("master_snapshot_success",
                        "Total number of successful snapshot operations"),
      snapshot_fail_("master_snapshot_fail",
                     "Total number of failed snapshot operations"),

      // Initialize CopyStart, CopyEnd, CopyRevoke, MoveStart, MoveEnd,
      // MoveRevoke Counters
      copy_start_requests_("master_copy_start_requests_total",
                           "Total number of CopyStart requests received"),
      copy_start_failures_("master_copy_start_failures_total",
                           "Total number of failed CopyStart requests"),
      copy_end_requests_("master_copy_end_requests_total",
                         "Total number of CopyEnd requests received"),
      copy_end_failures_("master_copy_end_failures_total",
                         "Total number of failed CopyEnd requests"),
      copy_revoke_requests_("master_copy_revoke_requests_total",
                            "Total number of CopyRevoke requests received"),
      copy_revoke_failures_("master_copy_revoke_failures_total",
                            "Total number of failed CopyRevoke requests"),
      move_start_requests_("master_move_start_requests_total",
                           "Total number of MoveStart requests received"),
      move_start_failures_("master_move_start_failures_total",
                           "Total number of failed MoveStart requests"),
      move_end_requests_("master_move_end_requests_total",
                         "Total number of MoveEnd requests received"),
      move_end_failures_("master_move_end_failures_total",
                         "Total number of failed MoveEnd requests"),
      move_revoke_requests_("master_move_revoke_requests_total",
                            "Total number of MoveRevoke requests received"),
      move_revoke_failures_("master_move_revoke_failures_total",
                            "Total number of failed MoveRevoke requests"),
      evict_disk_replica_requests_(
          "master_evict_disk_replica_requests_total",
          "Total number of EvictDiskReplica requests received"),
      evict_disk_replica_failures_(
          "master_evict_disk_replica_failures_total",
          "Total number of failed EvictDiskReplica requests"),
      keyed_requests_pending_(
          "master_keyed_requests_pending",
          "Requests queued for or being processed by the eviction thread: "
          "NotifyOffloadSuccess, BatchEvictDiskReplica, ReMountSegment, "
          "GracefulUnmountSegment, UnmountLocalDiskSegment, RemoveAll, "
          "RemoveByRegex and GetReplicaListByRegex"),
      keyed_requests_refused_(
          "master_keyed_requests_refused_total",
          "Requests of the eviction thread answered "
          "UNAVAILABLE_IN_CURRENT_STATUS unprocessed: not serving, not "
          "started within their deadline, or their leader term ended"),
      offload_notify_request_latency_ms_(
          "master_offload_notify_request_latency_ms",
          "Time from queuing a NotifyOffloadSuccess request to answering it, "
          "in milliseconds",
          {1, 10, 50, 100, 500, 1000, 2000, 5000, 10000, 30000}),
      snapshot_exclusive_wait_ms_(
          "master_snapshot_exclusive_wait_ms",
          "Time an exclusive snapshot_mutex_ acquisition (remount, unmount, "
          "client expiry, leader start/stop) waited for the lock, in "
          "milliseconds",
          {1, 10, 50, 100, 200, 500, 1000, 2000, 5000, 10000}),
      checkpoint_writer_yields_(
          "master_checkpoint_writer_yields_total",
          "Simple HA checkpoint reads that waited for an exclusive "
          "snapshot_mutex_ acquisition before taking the lock shared"),
      disk_evict_queued_keys_(
          "master_disk_evict_queued_keys",
          "Keys of BatchEvictDiskReplica requests not processed yet"),
      disk_evict_removed_keys_(
          "master_disk_evict_removed_keys_total",
          "Queued disk eviction keys whose replica was removed"),
      disk_evict_not_found_keys_(
          "master_disk_evict_not_found_keys_total",
          "Queued disk eviction keys the master does not hold"),
      disk_evict_not_owned_keys_(
          "master_disk_evict_not_owned_keys_total",
          "Queued disk eviction keys that hold no replica of the caller"),
      disk_evict_failed_keys_(
          "master_disk_evict_failed_keys_total",
          "Queued disk eviction keys that failed with another error"),
      disk_evict_request_latency_ms_(
          "master_disk_evict_request_latency_ms",
          "Time from queuing a BatchEvictDiskReplica request to removing its "
          "last key, in milliseconds",
          {10, 100, 500, 1000, 2000, 5000, 10000, 30000, 60000, 120000}),
      disk_evict_if_idle_groups_(
          "master_disk_evict_if_idle_groups_total",
          "Groups of disk replicas (a client's buckets) of "
          "BatchEvictDiskReplicaIfIdle, by result: evicted; kept, a key "
          "accessed within the idle time the client asked (a read the "
          "client's disk did not see, such as a memory hit); would_keep, "
          "the same with evict_disk_if_idle off, evicted all the same",
          {"result"}),
      disk_evict_if_idle_bytes_(
          "master_disk_evict_if_idle_bytes_total",
          "Bytes of the objects of those groups, by result", {"result"}),
      // Seconds, 1 min - 1 day.
      disk_evict_if_idle_least_idle_seconds_(
          "master_disk_evict_if_idle_least_idle_seconds",
          "Of each group BatchEvictDiskReplicaIfIdle kept or would keep: "
          "seconds since its most recently accessed key's last access",
          {60, 300, 600, 1800, 3600, 7200, 10800, 14400, 21600, 43200, 86400},
          {}),
      // The clients' buckets (mooncake_ssd_evicted_key_idle_seconds): that
      // one counts reads of the client's disk only, this one reads of any
      // tier (memory hits too), so the two compare bucket by bucket.
      disk_evicted_key_idle_seconds_(
          "master_disk_evicted_key_idle_seconds",
          "Seconds from a key's last access on any tier (a query that "
          "granted its read lease: Get, Exist, BatchGetReplicaList; or the "
          "end of its write) to a client's SSD eviction removing its disk "
          "replica. Keys with no known last access are left out",
          kSsdEvictedKeyIdleBucketSeconds, {}),
      disk_evicted_keys_no_access_record_(
          "master_disk_evicted_keys_no_access_record_total",
          "Keys whose disk replica a client's SSD eviction removed with no "
          "known last access: restored from a snapshot without a lease, or "
          "never leased"),
      unmount_cleanup_targets_(
          "master_unmount_cleanup_targets",
          "Segments and local disks being unmounted: prepared, their "
          "replicas not yet swept by the eviction thread"),
      unmount_cleanup_latency_ms_(
          "master_unmount_cleanup_latency_ms",
          "Time from preparing an unmount to committing it, in milliseconds",
          {100, 500, 1000, 5000, 10000, 30000, 60000, 120000, 300000, 600000}),
      unmount_cleanup_removed_replicas_(
          "master_unmount_cleanup_removed_replicas_total",
          "Replicas the unmount cleanup removed"),
      unmount_cleanup_removed_objects_(
          "master_unmount_cleanup_removed_objects_total",
          "Objects the unmount cleanup erased: their last replica was "
          "removed"),
      unmount_cleanup_shards_left_(
          "master_unmount_cleanup_shards_left",
          "Shards the next unmount to commit has yet to sweep (of 1024; 0 "
          "when none is in progress)"),
      mem_evict_tasks_("master_mem_evict_tasks_total",
                       "Memory eviction tasks the eviction thread finished"),
      mem_evict_tasks_short_(
          "master_mem_evict_tasks_short_total",
          "Memory eviction tasks that ended short of their target"),
      mem_evict_task_duration_ms_(
          "master_mem_evict_task_duration_ms",
          "Time from starting a memory eviction task to its end, in "
          "milliseconds",
          {10, 100, 500, 1000, 5000, 10000, 30000, 60000, 120000, 300000}),
      mem_evict_last_task_start_ratio_(
          "master_mem_evict_last_task_start_ratio",
          "Memory usage ratio when the last memory eviction task started"),
      mem_evict_last_task_end_ratio_(
          "master_mem_evict_last_task_end_ratio",
          "Memory usage ratio when the last memory eviction task ended"),
      mem_evict_last_task_target_ratio_(
          "master_mem_evict_last_task_target_ratio",
          "Usage ratio the last memory eviction task brought the memory "
          "down to (its low watermark)"),
      mem_evict_round_idle_min_seconds_(
          "master_mem_evict_round_idle_min_seconds",
          "Smallest idle seconds among the keys the last memory eviction "
          "task took out of memory (as master_mem_evicted_key_idle_seconds; "
          "kept while a task evicts none)"),
      mem_evict_round_idle_max_seconds_(
          "master_mem_evict_round_idle_max_seconds",
          "Largest idle seconds among the keys the last memory eviction "
          "task took out of memory (as master_mem_evicted_key_idle_seconds; "
          "kept while a task evicts none)"),
      mem_evict_round_inversion_seconds_(
          "master_mem_evict_round_inversion_seconds",
          "Last memory eviction task: by how many seconds the newest lease "
          "it evicted is later than the oldest lease of an object it could "
          "have evicted and kept; above 0, it kept an object older than one "
          "it evicted"),
      mem_evict_round_inverted_bytes_(
          "master_mem_evict_round_inverted_bytes",
          "Last memory eviction task: bytes it evicted leased in a minute "
          "after the oldest lease of an object it could have evicted and "
          "kept"),
      mem_lru_touch_(
          "master_mem_lru_touch_total",
          "Reads that moved an object to the tail of its memory list "
          "(enable_global_lru_eviction: its lease moved into a later 10 s "
          "cell)"),
      mem_lru_lock_contended_(
          "master_mem_lru_lock_contended_total",
          "Of master_mem_lru_touch_total, the reads that waited for the "
          "memory list's lock"),
      mem_evict_pending_objects_(
          "master_mem_evict_pending_objects",
          "Objects in the memory eviction pending lists (they could not be "
          "evicted yet: referenced, being written, soft-pinned) when the "
          "last task by lease started"),
      mem_evict_pending_returned_(
          "master_mem_evict_pending_returned_total",
          "Pending objects an event put back in their memory list: a read, "
          "a released offload, a soft pin's expiry (the ones a task's "
          "recheck put back are in [EVICT-RESULT] pending_recheck_returned)"),
      replica_reordered_by_heartbeat_(
          "master_replica_reordered_by_heartbeat_total",
          "Replica list queries whose order changed because a replica "
          "owner's heartbeat was lost"),
      heartbeat_lost_clients_(
          "master_heartbeat_lost_clients",
          "Clients not heard from for more than 3 s (heartbeat lost), not "
          "yet expired"),
      client_state_("master_client_state",
                    "Clients by state: healthy, sub_healthy (heartbeat lost "
                    "over 3 s), expired (past client_ttl, its local disk "
                    "kept until delisted)",
                    {"state"}),
      fenced_segments_("master_fenced_segments",
                       "Memory segments of sub-healthy clients, which take no "
                       "new allocation"),
      allocation_fence_suspended_(
          "master_allocation_fence_suspended_total",
          "Client monitor rounds that fenced no sub-healthy client because "
          "they were on 3 hosts or more at once (a group event)"),
      second_replica_alloc_fail_(
          "master_second_replica_alloc_fail_total",
          "Puts left with one replica because the cross-host second replica "
          "could not be allocated, by reason",
          {"reason"}),
      put_replica_write_failed_(
          "master_put_replica_write_failed_total",
          "Memory replicas a PutEnd reported as failed or skipped and freed"),
      mem1_ssd2_dropped_replicas_(
          "master_mem1_ssd2_dropped_replicas_total",
          "mem1_ssd2: second memory replicas dropped once their owner "
          "offloaded them"),
      mem1_ssd2_kept_replicas_(
          "master_mem1_ssd2_kept_replicas_total",
          "mem1_ssd2: second memory replicas kept, being the object's only "
          "readable replica when due"),
      mem1_ssd2_skipped_replicas_(
          "master_mem1_ssd2_skipped_replicas_total",
          "mem1_ssd2: second memory replicas not queued to be dropped, the "
          "queue being full (--mem1_ssd2_drop_queue_limit); they stay until "
          "evicted"),
      mem1_ssd2_requeued_(
          "master_mem1_ssd2_requeued_total",
          "mem1_ssd2: times a second memory replica was due and not dropped "
          "(read meanwhile, or pinned), waiting another read lease"),
      mem1_ssd2_drop_pending_bytes_(
          "master_mem1_ssd2_drop_pending_bytes",
          "mem1_ssd2: bytes of second memory replicas waiting to be dropped "
          "(a read lease after their offload)"),
      mem1_ssd2_drop_pending_replicas_(
          "master_mem1_ssd2_drop_pending_replicas",
          "mem1_ssd2: second memory replicas waiting to be dropped (the "
          "queue's length, at most --mem1_ssd2_drop_queue_limit)"),
      object_protection_objects_(
          "master_object_protection_objects",
          "Objects by cross-host protection state and age (estimated from "
          "a sample of each shard)",
          {"state", "age"}),
      object_protection_bytes_(
          "master_object_protection_bytes",
          "Bytes of objects by cross-host protection state and age "
          "(estimated from a sample of each shard)",
          {"state", "age"}),
      // Seconds, 10 s - 1 day, in 1-minute steps over 4-60 min: memory
      // typically turns over in ~30-35 min in production (24 h average), and
      // the evicted keys of a task span a few minutes.
      mem_evicted_key_idle_seconds_(
          "master_mem_evicted_key_idle_seconds",
          "Seconds from a key's last access (a query that granted its read "
          "lease: Get, Exist, the replica query of an eager offload; or the "
          "end of its write) to memory eviction taking its last memory "
          "replica. Keys with no known last access, and keys that kept a "
          "memory replica (master_mem_trimmed_key_idle_seconds), are left "
          "out",
          MemEvictedKeyIdleBuckets(), {}),
      mem_evicted_key_idle_recent_(
          "master_mem_evicted_key_idle_min_seconds",
          "Smallest idle seconds among the keys memory eviction evicted in "
          "the last minute (not exported when it evicted none)",
          "master_mem_evicted_key_idle_max_seconds",
          "Largest idle seconds among the keys memory eviction evicted in "
          "the last minute (not exported when it evicted none)"),
      mem_evicted_keys_no_access_record_(
          "master_mem_evicted_keys_no_access_record_total",
          "Keys memory eviction evicted with no known last access: restored "
          "from HA state or a snapshot, which carry no lease, and not read "
          "since"),
      mem_trimmed_keys_("master_mem_trimmed_keys_total",
                        "Keys memory eviction removed some memory replicas "
                        "of and kept one, pinned by an offload"),
      mem_trimmed_key_idle_seconds_(
          "master_mem_trimmed_key_idle_seconds",
          "Seconds from a key's last access to memory eviction trimming it "
          "to one memory replica (see master_mem_trimmed_keys_total). Keys "
          "with no known last access are left out",
          {10,   30,   60,   120,   180,   300,   420,   600,  900,
           1200, 1500, 1800, 2100,  2400,  2700,  3000,  3300, 3600,
           4500, 5400, 7200, 10800, 14400, 21600, 43200, 86400},
          {}),

      /*
       * Initialize CreateMoveTask, CreateCopyTask, QueryTask, FetchTasks,
       * MarkTaskToComplete Counters
       */
      create_copy_task_requests_("master_create_copy_task_requests_total",
                                 "Total number of Copy requests received"),
      create_copy_task_failures_("master_create_copy_task_failures_total",
                                 "Total number of failed Copy requests"),
      create_move_task_requests_("master_create_move_task_requests_total",
                                 "Total number of Move requests received"),
      create_move_task_failures_("master_create_move_task_failures_total",
                                 "Total number of failed Move requests"),
      query_task_requests_("master_query_task_requests_total",
                           "Total number of QueryTask requests received"),
      query_task_failures_("master_query_task_failures_total",
                           "Total number of failed QueryTask requests"),
      fetch_tasks_requests_("master_fetch_tasks_requests_total",
                            "Total number of FetchTasks requests received"),
      fetch_tasks_failures_("master_fetch_tasks_failures_total",
                            "Total number of failed FetchTasks requests"),
      mark_task_to_complete_requests_(
          "master_update_task_requests_total",
          "Total number of MarkTaskToComplete requests received"),
      mark_task_to_complete_failures_(
          "master_update_task_failures_total",
          "Total number of failed MarkTaskToComplete requests") {
    // Update all metrics once to ensure zero values are serialized
    update_metrics_for_zero_output();
}

// --- Metric Interface Methods ---

void MasterMetricManager::update_metrics_for_zero_output() {
    // Update Gauges (use update(0) to mark as changed)
    mem_allocated_size_.update(0);
    mem_total_capacity_.update(0);
    file_allocated_size_.update(0);
    file_total_capacity_.update(0);
    key_count_.update(0);
    soft_pin_key_count_.update(0);
    active_clients_.update(0);
    mem_cache_nums_.update(0);
    file_cache_nums_.update(0);
    put_start_discarded_staging_size_.update(0);
    promotion_in_flight_metric_.update(0);

    // Memory eviction may not run for a while after a start: its first
    // evicted keys count in rate() and increase() only if these are
    // exported before.
    mem_evicted_key_idle_seconds_.ExportWhileEmpty();
    mem_evicted_keys_no_access_record_.inc(0);
    mem_trimmed_keys_.inc(0);
    mem_trimmed_key_idle_seconds_.ExportWhileEmpty();
    // As above: exported from the start, before the first drop.
    mem1_ssd2_dropped_replicas_.inc(0);
    mem1_ssd2_kept_replicas_.inc(0);
    mem1_ssd2_skipped_replicas_.inc(0);
    mem1_ssd2_requeued_.inc(0);
    mem1_ssd2_drop_pending_bytes_.update(0);
    mem1_ssd2_drop_pending_replicas_.update(0);

    // Update Counters (use inc(0) to mark as changed)
    promotion_admitted_.inc(0);
    promotion_completed_.inc(0);
    promotion_completed_bytes_.inc(0);
    promotion_expired_.inc(0);
    promotion_failed_.inc(0);
    promotion_execution_gave_up_.inc(0);
    promotion_cancelled_.inc(0);
    promotion_rejected_frequency_.inc(0);
    promotion_rejected_watermark_.inc(0);
    promotion_rejected_cap_.inc(0);
    promotion_candidate_recorded_.inc(0);
    promotion_candidate_admitted_.inc(0);
    promotion_candidate_admission_rejected_.inc(0);
    promotion_candidate_expired_evaluated_.inc(0);
    promotion_candidate_expired_unevaluated_.inc(0);
    promotion_candidate_dropped_limit_.inc(0);
    put_start_requests_.inc(0);
    put_start_failures_.inc(0);
    put_start_alloc_failures_.inc(0);
    put_start_partial_allocations_.inc(0);
    put_end_requests_.inc(0);
    put_end_failures_.inc(0);
    put_revoke_requests_.inc(0);
    put_revoke_failures_.inc(0);
    get_replica_list_requests_.inc(0);
    get_replica_list_failures_.inc(0);
    get_replica_list_by_regex_requests_.inc(0);
    get_replica_list_by_regex_failures_.inc(0);
    exist_key_requests_.inc(0);
    exist_key_failures_.inc(0);
    remove_requests_.inc(0);
    remove_failures_.inc(0);
    remove_by_regex_requests_.inc(0);
    remove_by_regex_failures_.inc(0);
    remove_all_requests_.inc(0);
    remove_all_failures_.inc(0);
    mount_segment_requests_.inc(0);
    mount_segment_failures_.inc(0);
    unmount_segment_requests_.inc(0);
    unmount_segment_failures_.inc(0);
    remount_segment_requests_.inc(0);
    remount_segment_failures_.inc(0);
    ping_requests_.inc(0);
    ping_failures_.inc(0);
    create_copy_task_requests_.inc(0);
    create_copy_task_failures_.inc(0);
    create_move_task_requests_.inc(0);
    create_move_task_failures_.inc(0);
    query_task_requests_.inc(0);
    query_task_failures_.inc(0);
    fetch_tasks_requests_.inc(0);
    fetch_tasks_failures_.inc(0);
    mark_task_to_complete_requests_.inc(0);
    mark_task_to_complete_failures_.inc(0);

    // Update CopyStart, CopyEnd, CopyRevoke, MoveStart, MoveEnd, MoveRevoke
    // counters
    copy_start_requests_.inc(0);
    copy_start_failures_.inc(0);
    copy_end_requests_.inc(0);
    copy_end_failures_.inc(0);
    copy_revoke_requests_.inc(0);
    copy_revoke_failures_.inc(0);
    move_start_requests_.inc(0);
    move_start_failures_.inc(0);
    move_end_requests_.inc(0);
    move_end_failures_.inc(0);
    move_revoke_requests_.inc(0);
    move_revoke_failures_.inc(0);
    evict_disk_replica_requests_.inc(0);
    evict_disk_replica_failures_.inc(0);
    disk_evict_removed_keys_.inc(0);
    for (const char* result : {"evicted", "kept", "would_keep"}) {
        disk_evict_if_idle_groups_.inc({result}, 0);
        disk_evict_if_idle_bytes_.inc({result}, 0);
    }
    disk_evict_if_idle_least_idle_seconds_.ExportWhileEmpty();
    disk_evicted_key_idle_seconds_.ExportWhileEmpty();
    disk_evicted_keys_no_access_record_.inc(0);
    disk_evict_not_found_keys_.inc(0);
    disk_evict_not_owned_keys_.inc(0);
    disk_evict_failed_keys_.inc(0);

    // Update Batch Request Counters
    batch_exist_key_requests_.inc(0);
    batch_exist_key_failures_.inc(0);
    batch_exist_key_partial_successes_.inc(0);
    batch_exist_key_items_.inc(0);
    batch_exist_key_failed_items_.inc(0);
    for (const char* reason : {"queue_full", "queue_timeout", "not_serving"}) {
        batch_exist_key_rejected_.inc({reason}, 0);
    }
    batch_query_ip_requests_.inc(0);
    batch_query_ip_failures_.inc(0);
    batch_query_ip_partial_successes_.inc(0);
    batch_query_ip_items_.inc(0);
    batch_query_ip_failed_items_.inc(0);
    batch_replica_clear_requests_.inc(0);
    batch_replica_clear_failures_.inc(0);
    batch_replica_clear_partial_successes_.inc(0);
    batch_replica_clear_items_.inc(0);
    batch_replica_clear_failed_items_.inc(0);
    batch_get_replica_list_requests_.inc(0);
    batch_get_replica_list_failures_.inc(0);
    batch_get_replica_list_partial_successes_.inc(0);
    batch_get_replica_list_items_.inc(0);
    batch_get_replica_list_failed_items_.inc(0);
    batch_put_start_requests_.inc(0);
    batch_put_start_failures_.inc(0);
    batch_put_start_partial_successes_.inc(0);
    batch_put_start_items_.inc(0);
    batch_put_start_failed_items_.inc(0);
    batch_put_end_requests_.inc(0);
    batch_put_end_failures_.inc(0);
    batch_put_end_partial_successes_.inc(0);
    batch_put_end_items_.inc(0);
    batch_put_end_failed_items_.inc(0);
    batch_put_revoke_requests_.inc(0);
    batch_put_revoke_failures_.inc(0);
    batch_put_revoke_partial_successes_.inc(0);
    batch_put_revoke_items_.inc(0);
    batch_put_revoke_failed_items_.inc(0);

    // Update Store-observed cache reuse metrics
    mem_cache_hit_nums_.inc(0);
    file_cache_hit_nums_.inc(0);
    mem_cache_hit_bytes_.inc(0);
    file_cache_hit_bytes_.inc(0);
    valid_get_nums_.inc(0);
    total_get_nums_.inc(0);

    // Update Eviction Counters
    eviction_success_.inc(0);
    eviction_attempts_.inc(0);
    evicted_key_count_.inc(0);
    evicted_size_.inc(0);
    offload_skipped_keys_.inc(0);

    // Update PutStart Discard Metrics
    put_start_discard_cnt_.inc(0);
    put_start_release_cnt_.inc(0);

    // Update Histogram (use observe(0) to mark as changed)
    value_size_distribution_.observe(0);
    nof_heartbeat_probe_latency_ms_.observe(0);

    // Note: dynamic_gauge_1t (mem_allocated_size_per_segment_ and
    // mem_total_capacity_per_segment_) are not initialized here because they
    // require label values. They will be initialized when first used with
    // actual segment names.
}

// Memory Storage Metrics
void MasterMetricManager::inc_allocated_mem_size(const std::string& segment,
                                                 int64_t val) {
    mem_allocated_size_.inc(val);
    if (!segment.empty()) mem_allocated_size_per_segment_.inc({segment}, val);
}

void MasterMetricManager::dec_allocated_mem_size(const std::string& segment,
                                                 int64_t val) {
    mem_allocated_size_.dec(val);
    if (!segment.empty()) mem_allocated_size_per_segment_.dec({segment}, val);
}

void MasterMetricManager::reset_allocated_mem_size() {
    mem_allocated_size_.reset();
}

void MasterMetricManager::inc_total_mem_capacity(const std::string& segment,
                                                 int64_t val) {
    mem_total_capacity_.inc(val);
    if (!segment.empty()) mem_total_capacity_per_segment_.inc({segment}, val);
}

void MasterMetricManager::dec_total_mem_capacity(const std::string& segment,
                                                 int64_t val) {
    mem_total_capacity_.dec(val);
    if (!segment.empty()) mem_total_capacity_per_segment_.dec({segment}, val);
}

void MasterMetricManager::reset_total_mem_capacity() {
    mem_total_capacity_.reset();
}

int64_t MasterMetricManager::get_allocated_mem_size() {
    return mem_allocated_size_.value();
}

int64_t MasterMetricManager::get_total_mem_capacity() {
    return mem_total_capacity_.value();
}

int64_t MasterMetricManager::get_segment_allocated_mem_size(
    const std::string& segment) {
    return mem_allocated_size_per_segment_.value({segment});
}

void MasterMetricManager::reset_segment_allocated_mem_size(
    const std::string& segment) {
    mem_allocated_size_per_segment_.update({segment}, 0);
}

void MasterMetricManager::reset_segment_total_mem_capacity(
    const std::string& segment) {
    mem_total_capacity_per_segment_.update({segment}, 0);
}

int64_t MasterMetricManager::get_segment_total_mem_capacity(
    const std::string& segment) {
    return mem_total_capacity_per_segment_.value({segment});
}

void MasterMetricManager::remove_segment_metrics(const std::string& segment) {
    mem_allocated_size_per_segment_.remove_label_value({{"segment", segment}});
    mem_total_capacity_per_segment_.remove_label_value({{"segment", segment}});
}

// NoF segment Metrics
void MasterMetricManager::inc_allocated_nof_size(const std::string& segment,
                                                 int64_t val) {
    nof_allocated_size_.inc(val);
    if (!segment.empty()) nof_allocated_size_per_segment_.inc({segment}, val);
}

void MasterMetricManager::dec_allocated_nof_size(const std::string& segment,
                                                 int64_t val) {
    nof_allocated_size_.dec(val);
    if (!segment.empty()) nof_allocated_size_per_segment_.dec({segment}, val);
}

void MasterMetricManager::reset_allocated_nof_size() {
    nof_allocated_size_.reset();
}

void MasterMetricManager::inc_total_nof_capacity(const std::string& segment,
                                                 int64_t val) {
    nof_total_capacity_.inc(val);
    if (!segment.empty()) nof_total_capacity_per_segment_.inc({segment}, val);
}

void MasterMetricManager::dec_total_nof_capacity(const std::string& segment,
                                                 int64_t val) {
    nof_total_capacity_.dec(val);
    if (!segment.empty()) nof_total_capacity_per_segment_.dec({segment}, val);
}

void MasterMetricManager::reset_total_nof_capacity() {
    nof_total_capacity_.reset();
}

int64_t MasterMetricManager::get_allocated_nof_size() {
    return nof_allocated_size_.value();
}

int64_t MasterMetricManager::get_total_nof_capacity() {
    return nof_total_capacity_.value();
}

void MasterMetricManager::project_storage_usage(
    const TieredStorageUsageSnapshot& snapshot) {
    std::lock_guard<std::mutex> lock(storage_projection_mutex_);

    auto project_tier = [](const StorageUsageSnapshot& tier,
                           ylt::metric::gauge_t& allocated,
                           ylt::metric::gauge_t& capacity,
                           ylt::metric::dynamic_gauge_1t& allocated_by_segment,
                           ylt::metric::dynamic_gauge_1t& capacity_by_segment,
                           std::set<std::string>& projected_segments) {
        allocated.update(static_cast<int64_t>(tier.used_bytes));
        capacity.update(static_cast<int64_t>(tier.capacity_bytes));

        std::set<std::string> current_segments;
        for (const auto& [segment_name, usage] : tier.segments) {
            current_segments.insert(segment_name);
            allocated_by_segment.update({segment_name},
                                        static_cast<int64_t>(usage.used_bytes));
            capacity_by_segment.update(
                {segment_name}, static_cast<int64_t>(usage.capacity_bytes));
        }
        for (const auto& segment_name : projected_segments) {
            if (!current_segments.contains(segment_name)) {
                allocated_by_segment.remove_label_value(
                    {{"segment", segment_name}});
                capacity_by_segment.remove_label_value(
                    {{"segment", segment_name}});
            }
        }
        projected_segments = std::move(current_segments);
    };

    project_tier(snapshot.memory, mem_allocated_size_, mem_total_capacity_,
                 mem_allocated_size_per_segment_,
                 mem_total_capacity_per_segment_, projected_mem_segments_);
    project_tier(snapshot.nof, nof_allocated_size_, nof_total_capacity_,
                 nof_allocated_size_per_segment_,
                 nof_total_capacity_per_segment_, projected_nof_segments_);
}

int64_t MasterMetricManager::get_segment_allocated_nof_size(
    const std::string& segment) {
    return nof_allocated_size_per_segment_.value({segment});
}

int64_t MasterMetricManager::get_segment_total_nof_capacity(
    const std::string& segment) {
    return nof_total_capacity_per_segment_.value({segment});
}

void MasterMetricManager::remove_nof_segment_metrics(
    const std::string& segment) {
    nof_allocated_size_per_segment_.remove_label_value({{"segment", segment}});
    nof_total_capacity_per_segment_.remove_label_value({{"segment", segment}});
}

// File Storage Metrics
void MasterMetricManager::inc_allocated_file_size(int64_t val) {
    file_allocated_size_.inc(val);
}
void MasterMetricManager::dec_allocated_file_size(int64_t val) {
    file_allocated_size_.dec(val);
}

void MasterMetricManager::inc_total_file_capacity(int64_t val) {
    file_total_capacity_.inc(val);
}
void MasterMetricManager::dec_total_file_capacity(int64_t val) {
    file_total_capacity_.dec(val);
}

void MasterMetricManager::set_dfs_capacity_unlimited(bool unlimited) {
    dfs_capacity_unlimited_ = unlimited;
}

bool MasterMetricManager::is_dfs_capacity_unlimited() const {
    return dfs_capacity_unlimited_;
}

int64_t MasterMetricManager::get_allocated_file_size() {
    return file_allocated_size_.value();
}

int64_t MasterMetricManager::get_total_file_capacity() {
    if (dfs_capacity_unlimited_ && file_total_capacity_.value() == 0) {
        return std::numeric_limits<int64_t>::max();
    }
    return file_total_capacity_.value();
}

double MasterMetricManager::get_global_file_used_ratio(void) {
    if (dfs_capacity_unlimited_ && file_total_capacity_.value() == 0) {
        return 0.0;
    }
    double allocated = file_allocated_size_.value();
    double capacity = file_total_capacity_.value();
    if (capacity == 0) {
        return 0.0;
    }
    return allocated / capacity;
}

// Key/Value Metrics
void MasterMetricManager::inc_key_count(int64_t val) { key_count_.inc(val); }
void MasterMetricManager::dec_key_count(int64_t val) { key_count_.dec(val); }

void MasterMetricManager::inc_soft_pin_key_count(int64_t val) {
    soft_pin_key_count_.inc(val);
}
void MasterMetricManager::dec_soft_pin_key_count(int64_t val) {
    soft_pin_key_count_.dec(val);
}

void MasterMetricManager::observe_value_size(int64_t size) {
    value_size_distribution_.observe(size);
}

int64_t MasterMetricManager::get_key_count() { return key_count_.value(); }

int64_t MasterMetricManager::get_soft_pin_key_count() {
    return soft_pin_key_count_.value();
}

// Cluster Metrics
void MasterMetricManager::set_active_clients(int64_t val) {
    active_clients_.update(val);
}

void MasterMetricManager::inc_active_clients(int64_t val) {
    active_clients_.inc(val);
}

void MasterMetricManager::dec_active_clients(int64_t val) {
    active_clients_.dec(val);
}

int64_t MasterMetricManager::get_active_clients() {
    return active_clients_.value();
}

// Store-observed cache reuse metrics
void MasterMetricManager::inc_mem_cache_hit_nums(int64_t val) {
    mem_cache_hit_nums_.inc(val);
}
void MasterMetricManager::inc_file_cache_hit_nums(int64_t val) {
    file_cache_hit_nums_.inc(val);
}
void MasterMetricManager::inc_mem_cache_hit_bytes(int64_t val) {
    mem_cache_hit_bytes_.inc(val);
}
void MasterMetricManager::inc_file_cache_hit_bytes(int64_t val) {
    file_cache_hit_bytes_.inc(val);
}
int64_t MasterMetricManager::get_mem_cache_hit_bytes() {
    return mem_cache_hit_bytes_.value();
}
int64_t MasterMetricManager::get_file_cache_hit_bytes() {
    return file_cache_hit_bytes_.value();
}
void MasterMetricManager::inc_mem_cache_nums(int64_t val) {
    mem_cache_nums_.inc(val);
}
void MasterMetricManager::inc_file_cache_nums(int64_t val) {
    file_cache_nums_.inc(val);
}
int64_t MasterMetricManager::get_mem_cache_nums() {
    return mem_cache_nums_.value();
}
int64_t MasterMetricManager::get_file_cache_nums() {
    return file_cache_nums_.value();
}
void MasterMetricManager::dec_mem_cache_nums(int64_t val) {
    mem_cache_nums_.dec(val);
}
void MasterMetricManager::dec_file_cache_nums(int64_t val) {
    file_cache_nums_.dec(val);
}
void MasterMetricManager::reset_cache_total_nums() {
    mem_cache_nums_.reset();
    file_cache_nums_.reset();
}
void MasterMetricManager::inc_valid_get_nums(int64_t val) {
    valid_get_nums_.inc(val);
}
void MasterMetricManager::inc_total_get_nums(int64_t val) {
    total_get_nums_.inc(val);
}

// Operation Statistics (Counters)
void MasterMetricManager::inc_exist_key_requests(int64_t val) {
    exist_key_requests_.inc(val);
}
void MasterMetricManager::inc_exist_key_failures(int64_t val) {
    exist_key_failures_.inc(val);
}
void MasterMetricManager::inc_put_start_requests(int64_t val) {
    put_start_requests_.inc(val);
}
void MasterMetricManager::inc_put_start_failures(int64_t val) {
    put_start_failures_.inc(val);
}
void MasterMetricManager::inc_put_start_alloc_failures(int64_t val) {
    put_start_alloc_failures_.inc(val);
}
void MasterMetricManager::inc_put_start_partial_allocations(int64_t val) {
    put_start_partial_allocations_.inc(val);
}
void MasterMetricManager::inc_put_end_requests(int64_t val) {
    put_end_requests_.inc(val);
}
void MasterMetricManager::inc_put_end_failures(int64_t val) {
    put_end_failures_.inc(val);
}
void MasterMetricManager::inc_put_revoke_requests(int64_t val) {
    put_revoke_requests_.inc(val);
}
void MasterMetricManager::inc_put_revoke_failures(int64_t val) {
    put_revoke_failures_.inc(val);
}
void MasterMetricManager::inc_get_replica_list_requests(int64_t val) {
    get_replica_list_requests_.inc(val);
}
void MasterMetricManager::inc_get_replica_list_failures(int64_t val) {
    get_replica_list_failures_.inc(val);
}
void MasterMetricManager::inc_get_replica_list_by_regex_requests(int64_t val) {
    get_replica_list_by_regex_requests_.inc(val);
}
void MasterMetricManager::inc_get_replica_list_by_regex_failures(int64_t val) {
    get_replica_list_by_regex_failures_.inc(val);
}
void MasterMetricManager::inc_remove_requests(int64_t val) {
    remove_requests_.inc(val);
}
void MasterMetricManager::inc_remove_failures(int64_t val) {
    remove_failures_.inc(val);
}
void MasterMetricManager::inc_remove_by_regex_requests(int64_t val) {
    remove_by_regex_requests_.inc(val);
}
void MasterMetricManager::inc_remove_by_regex_failures(int64_t val) {
    remove_by_regex_failures_.inc(val);
}
void MasterMetricManager::inc_remove_all_requests(int64_t val) {
    remove_all_requests_.inc(val);
}
void MasterMetricManager::inc_remove_all_failures(int64_t val) {
    remove_all_failures_.inc(val);
}
void MasterMetricManager::inc_mount_segment_requests(int64_t val) {
    mount_segment_requests_.inc(val);
}
void MasterMetricManager::inc_mount_segment_failures(int64_t val) {
    mount_segment_failures_.inc(val);
}
void MasterMetricManager::inc_mount_nof_segment_requests(int64_t val) {
    mount_nof_segment_requests_.inc(val);
}
void MasterMetricManager::inc_mount_nof_segment_failures(int64_t val) {
    mount_nof_segment_failures_.inc(val);
}
void MasterMetricManager::inc_unmount_segment_requests(int64_t val) {
    unmount_segment_requests_.inc(val);
}
void MasterMetricManager::inc_unmount_segment_failures(int64_t val) {
    unmount_segment_failures_.inc(val);
}
void MasterMetricManager::inc_unmount_nof_segment_requests(int64_t val) {
    unmount_nof_segment_requests_.inc(val);
}
void MasterMetricManager::inc_unmount_nof_segment_failures(int64_t val) {
    unmount_nof_segment_failures_.inc(val);
}
void MasterMetricManager::inc_remount_segment_requests(int64_t val) {
    remount_segment_requests_.inc(val);
}
void MasterMetricManager::inc_remount_segment_failures(int64_t val) {
    remount_segment_failures_.inc(val);
}
void MasterMetricManager::inc_remount_nof_segment_requests(int64_t val) {
    remount_nof_segment_requests_.inc(val);
}
void MasterMetricManager::inc_remount_nof_segment_failures(int64_t val) {
    remount_nof_segment_failures_.inc(val);
}
void MasterMetricManager::inc_ping_requests(int64_t val) {
    ping_requests_.inc(val);
}
void MasterMetricManager::inc_ping_failures(int64_t val) {
    ping_failures_.inc(val);
}

void MasterMetricManager::inc_nof_heartbeat_success_total(int64_t val) {
    nof_heartbeat_success_total_.inc(val);
}

void MasterMetricManager::inc_nof_heartbeat_failure_total(int64_t val) {
    nof_heartbeat_failure_total_.inc(val);
}

void MasterMetricManager::inc_nof_heartbeat_timeout_total(int64_t val) {
    nof_heartbeat_timeout_total_.inc(val);
}

void MasterMetricManager::inc_nof_segments_unmounted_by_heartbeat_total(
    int64_t val) {
    nof_segments_unmounted_by_heartbeat_total_.inc(val);
}

void MasterMetricManager::observe_nof_heartbeat_probe_latency_ms(
    int64_t latency_ms) {
    nof_heartbeat_probe_latency_ms_.observe(latency_ms);
}

// Batch Operation Statistics (Counters)
void MasterMetricManager::inc_batch_exist_key_requests(int64_t items) {
    batch_exist_key_requests_.inc(1);
    batch_exist_key_items_.inc(items);
}
void MasterMetricManager::inc_batch_exist_key_failures(int64_t failed_items) {
    batch_exist_key_failures_.inc(1);
    batch_exist_key_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_exist_key_partial_success(
    int64_t failed_items) {
    batch_exist_key_partial_successes_.inc(1);
    batch_exist_key_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_exist_key_rejected(
    const std::string& reason) {
    batch_exist_key_rejected_.inc({reason}, 1);
}
void MasterMetricManager::observe_batch_exist_key_queue_wait_ms(int64_t ms) {
    batch_exist_key_queue_wait_ms_.observe(ms);
}
void MasterMetricManager::inc_batch_query_ip_requests(int64_t items) {
    batch_query_ip_requests_.inc(1);
    batch_query_ip_items_.inc(items);
}
void MasterMetricManager::inc_batch_query_ip_failures(int64_t failed_items) {
    batch_query_ip_failures_.inc(1);
    batch_query_ip_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_query_ip_partial_success(
    int64_t failed_items) {
    batch_query_ip_partial_successes_.inc(1);
    batch_query_ip_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_replica_clear_requests(int64_t items) {
    batch_replica_clear_requests_.inc(1);
    batch_replica_clear_items_.inc(items);
}
void MasterMetricManager::inc_batch_replica_clear_failures(
    int64_t failed_items) {
    batch_replica_clear_failures_.inc(1);
    batch_replica_clear_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_replica_clear_partial_success(
    int64_t failed_items) {
    batch_replica_clear_partial_successes_.inc(1);
    batch_replica_clear_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_get_replica_list_requests(int64_t items) {
    batch_get_replica_list_requests_.inc(1);
    batch_get_replica_list_items_.inc(items);
}
void MasterMetricManager::inc_batch_get_replica_list_failures(
    int64_t failed_items) {
    batch_get_replica_list_failures_.inc(1);
    batch_get_replica_list_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_get_replica_list_partial_success(
    int64_t failed_items) {
    batch_get_replica_list_partial_successes_.inc(1);
    batch_get_replica_list_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_put_start_requests(int64_t items) {
    batch_put_start_requests_.inc(1);
    batch_put_start_items_.inc(items);
}
void MasterMetricManager::inc_batch_put_start_failures(int64_t failed_items) {
    batch_put_start_failures_.inc(1);
    batch_put_start_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_put_start_partial_success(
    int64_t failed_items) {
    batch_put_start_partial_successes_.inc(1);
    batch_put_start_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_put_end_requests(int64_t items) {
    batch_put_end_requests_.inc(1);
    batch_put_end_items_.inc(items);
}
void MasterMetricManager::inc_batch_put_end_failures(int64_t failed_items) {
    batch_put_end_failures_.inc(1);
    batch_put_end_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_put_end_partial_success(
    int64_t failed_items) {
    batch_put_end_partial_successes_.inc(1);
    batch_put_end_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_put_revoke_requests(int64_t items) {
    batch_put_revoke_requests_.inc(1);
    batch_put_revoke_items_.inc(items);
}
void MasterMetricManager::inc_batch_put_revoke_failures(int64_t failed_items) {
    batch_put_revoke_failures_.inc(1);
    batch_put_revoke_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_put_revoke_partial_success(
    int64_t failed_items) {
    batch_put_revoke_partial_successes_.inc(1);
    batch_put_revoke_failed_items_.inc(failed_items);
}

// PutStart Discard Metrics
void MasterMetricManager::inc_put_start_discard_cnt(int64_t count,
                                                    int64_t size) {
    put_start_discard_cnt_.inc(count);
    put_start_discarded_staging_size_.inc(size);
}

void MasterMetricManager::inc_put_start_release_cnt(int64_t count,
                                                    int64_t size) {
    put_start_release_cnt_.inc(count);
    put_start_discarded_staging_size_.dec(size);
}

// --- Promotion-on-hit Metrics ---
void MasterMetricManager::inc_promotion_in_flight(int64_t val) {
    promotion_in_flight_metric_.inc(val);
}
void MasterMetricManager::dec_promotion_in_flight(int64_t val) {
    promotion_in_flight_metric_.dec(val);
}
void MasterMetricManager::inc_promotion_admitted(int64_t val) {
    promotion_admitted_.inc(val);
}
void MasterMetricManager::inc_promotion_completed(int64_t val) {
    promotion_completed_.inc(val);
}
void MasterMetricManager::inc_promotion_completed_bytes(int64_t bytes) {
    promotion_completed_bytes_.inc(bytes);
}
void MasterMetricManager::inc_promotion_expired(int64_t val) {
    promotion_expired_.inc(val);
}
void MasterMetricManager::inc_promotion_failed(int64_t val) {
    promotion_failed_.inc(val);
}
void MasterMetricManager::inc_promotion_execution_gave_up(int64_t val) {
    promotion_execution_gave_up_.inc(val);
}
void MasterMetricManager::inc_promotion_cancelled(int64_t val) {
    promotion_cancelled_.inc(val);
}
void MasterMetricManager::inc_promotion_rejected_frequency(int64_t val) {
    promotion_rejected_frequency_.inc(val);
}
void MasterMetricManager::inc_promotion_rejected_watermark(int64_t val) {
    promotion_rejected_watermark_.inc(val);
}
void MasterMetricManager::inc_promotion_rejected_cap(int64_t val) {
    promotion_rejected_cap_.inc(val);
}
void MasterMetricManager::inc_promotion_candidate_recorded(int64_t val) {
    promotion_candidate_recorded_.inc(val);
}
void MasterMetricManager::inc_promotion_candidate_admitted(int64_t val) {
    promotion_candidate_admitted_.inc(val);
}
void MasterMetricManager::inc_promotion_candidate_admission_rejected(
    int64_t val) {
    promotion_candidate_admission_rejected_.inc(val);
}
void MasterMetricManager::inc_promotion_candidate_expired_evaluated(
    int64_t val) {
    promotion_candidate_expired_evaluated_.inc(val);
}
void MasterMetricManager::inc_promotion_candidate_expired_unevaluated(
    int64_t val) {
    promotion_candidate_expired_unevaluated_.inc(val);
}
void MasterMetricManager::inc_promotion_candidate_dropped_limit(int64_t val) {
    promotion_candidate_dropped_limit_.inc(val);
}

void MasterMetricManager::inc_tenant_quota_reject(const std::string& tenant_id,
                                                  const std::string& reason,
                                                  int64_t val) {
    tenant_quota_reject_total_.inc({tenant_id, reason}, val);
}

void MasterMetricManager::inc_tenant_evict_bytes(const std::string& tenant_id,
                                                 int64_t bytes) {
    tenant_evict_bytes_total_.inc({tenant_id}, bytes);
}

void MasterMetricManager::set_snapshot_duration_ms(int64_t size) {
    snapshot_duration_ms_.observe(size);
}

void MasterMetricManager::inc_snapshot_success() { snapshot_success_.inc(); }

void MasterMetricManager::inc_snapshot_fail() { snapshot_fail_.inc(); }

int64_t MasterMetricManager::get_put_start_requests() {
    return put_start_requests_.value();
}

int64_t MasterMetricManager::get_put_start_failures() {
    return put_start_failures_.value();
}

int64_t MasterMetricManager::get_put_start_alloc_failures() {
    return put_start_alloc_failures_.value();
}

int64_t MasterMetricManager::get_put_start_partial_allocations() {
    return put_start_partial_allocations_.value();
}

int64_t MasterMetricManager::get_put_end_requests() {
    return put_end_requests_.value();
}

int64_t MasterMetricManager::get_put_end_failures() {
    return put_end_failures_.value();
}

int64_t MasterMetricManager::get_put_revoke_requests() {
    return put_revoke_requests_.value();
}

int64_t MasterMetricManager::get_put_revoke_failures() {
    return put_revoke_failures_.value();
}

int64_t MasterMetricManager::get_get_replica_list_requests() {
    return get_replica_list_requests_.value();
}

int64_t MasterMetricManager::get_get_replica_list_failures() {
    return get_replica_list_failures_.value();
}

int64_t MasterMetricManager::get_get_replica_list_by_regex_requests() {
    return get_replica_list_by_regex_requests_.value();
}

int64_t MasterMetricManager::get_get_replica_list_by_regex_failures() {
    return get_replica_list_by_regex_failures_.value();
}

int64_t MasterMetricManager::get_exist_key_requests() {
    return exist_key_requests_.value();
}

int64_t MasterMetricManager::get_exist_key_failures() {
    return exist_key_failures_.value();
}

int64_t MasterMetricManager::get_remove_by_regex_requests() {
    return remove_by_regex_requests_.value();
}

int64_t MasterMetricManager::get_remove_by_regex_failures() {
    return remove_by_regex_failures_.value();
}

int64_t MasterMetricManager::get_remove_requests() {
    return remove_requests_.value();
}

int64_t MasterMetricManager::get_remove_failures() {
    return remove_failures_.value();
}

int64_t MasterMetricManager::get_remove_all_requests() {
    return remove_all_requests_.value();
}

int64_t MasterMetricManager::get_remove_all_failures() {
    return remove_all_failures_.value();
}

int64_t MasterMetricManager::get_mount_segment_requests() {
    return mount_segment_requests_.value();
}

int64_t MasterMetricManager::get_mount_segment_failures() {
    return mount_segment_failures_.value();
}

int64_t MasterMetricManager::get_unmount_segment_requests() {
    return unmount_segment_requests_.value();
}

int64_t MasterMetricManager::get_unmount_segment_failures() {
    return unmount_segment_failures_.value();
}

int64_t MasterMetricManager::get_remount_segment_requests() {
    return remount_segment_requests_.value();
}

int64_t MasterMetricManager::get_remount_segment_failures() {
    return remount_segment_failures_.value();
}

int64_t MasterMetricManager::get_ping_requests() {
    return ping_requests_.value();
}

int64_t MasterMetricManager::get_ping_failures() {
    return ping_failures_.value();
}

int64_t MasterMetricManager::get_batch_exist_key_requests() {
    return batch_exist_key_requests_.value();
}

int64_t MasterMetricManager::get_batch_exist_key_failures() {
    return batch_exist_key_failures_.value();
}

int64_t MasterMetricManager::get_batch_exist_key_partial_successes() {
    return batch_exist_key_partial_successes_.value();
}

int64_t MasterMetricManager::get_batch_exist_key_items() {
    return batch_exist_key_items_.value();
}

int64_t MasterMetricManager::get_batch_exist_key_failed_items() {
    return batch_exist_key_failed_items_.value();
}
int64_t MasterMetricManager::get_batch_exist_key_rejected(
    const std::string& reason) {
    return batch_exist_key_rejected_.value({reason});
}

int64_t MasterMetricManager::get_batch_query_ip_requests() {
    return batch_query_ip_requests_.value();
}

int64_t MasterMetricManager::get_batch_query_ip_failures() {
    return batch_query_ip_failures_.value();
}

int64_t MasterMetricManager::get_batch_query_ip_partial_successes() {
    return batch_query_ip_partial_successes_.value();
}

int64_t MasterMetricManager::get_batch_query_ip_items() {
    return batch_query_ip_items_.value();
}

int64_t MasterMetricManager::get_batch_query_ip_failed_items() {
    return batch_query_ip_failed_items_.value();
}

int64_t MasterMetricManager::get_batch_replica_clear_requests() {
    return batch_replica_clear_requests_.value();
}

int64_t MasterMetricManager::get_batch_replica_clear_failures() {
    return batch_replica_clear_failures_.value();
}

int64_t MasterMetricManager::get_batch_replica_clear_partial_successes() {
    return batch_replica_clear_partial_successes_.value();
}

int64_t MasterMetricManager::get_batch_replica_clear_items() {
    return batch_replica_clear_items_.value();
}

int64_t MasterMetricManager::get_batch_replica_clear_failed_items() {
    return batch_replica_clear_failed_items_.value();
}

int64_t MasterMetricManager::get_batch_get_replica_list_requests() {
    return batch_get_replica_list_requests_.value();
}

int64_t MasterMetricManager::get_batch_get_replica_list_failures() {
    return batch_get_replica_list_failures_.value();
}

int64_t MasterMetricManager::get_batch_get_replica_list_partial_successes() {
    return batch_get_replica_list_partial_successes_.value();
}

int64_t MasterMetricManager::get_batch_get_replica_list_items() {
    return batch_get_replica_list_items_.value();
}

int64_t MasterMetricManager::get_batch_get_replica_list_failed_items() {
    return batch_get_replica_list_failed_items_.value();
}

int64_t MasterMetricManager::get_batch_put_start_requests() {
    return batch_put_start_requests_.value();
}

int64_t MasterMetricManager::get_batch_put_start_failures() {
    return batch_put_start_failures_.value();
}

int64_t MasterMetricManager::get_batch_put_start_partial_successes() {
    return batch_put_start_partial_successes_.value();
}

int64_t MasterMetricManager::get_batch_put_start_items() {
    return batch_put_start_items_.value();
}

int64_t MasterMetricManager::get_batch_put_start_failed_items() {
    return batch_put_start_failed_items_.value();
}

int64_t MasterMetricManager::get_batch_put_end_requests() {
    return batch_put_end_requests_.value();
}

int64_t MasterMetricManager::get_batch_put_end_failures() {
    return batch_put_end_failures_.value();
}

int64_t MasterMetricManager::get_batch_put_end_partial_successes() {
    return batch_put_end_partial_successes_.value();
}

int64_t MasterMetricManager::get_batch_put_end_items() {
    return batch_put_end_items_.value();
}

int64_t MasterMetricManager::get_batch_put_end_failed_items() {
    return batch_put_end_failed_items_.value();
}

int64_t MasterMetricManager::get_batch_put_revoke_requests() {
    return batch_put_revoke_requests_.value();
}

int64_t MasterMetricManager::get_batch_put_revoke_failures() {
    return batch_put_revoke_failures_.value();
}

int64_t MasterMetricManager::get_batch_put_revoke_partial_successes() {
    return batch_put_revoke_partial_successes_.value();
}

int64_t MasterMetricManager::get_batch_put_revoke_items() {
    return batch_put_revoke_items_.value();
}

int64_t MasterMetricManager::get_batch_put_revoke_failed_items() {
    return batch_put_revoke_failed_items_.value();
}

// Eviction Metrics
void MasterMetricManager::inc_eviction_success(int64_t key_count,
                                               int64_t size) {
    evicted_key_count_.inc(key_count);
    evicted_size_.inc(size);
    eviction_success_.inc();
    eviction_attempts_.inc();
}

void MasterMetricManager::inc_eviction_fail() { eviction_attempts_.inc(); }

void MasterMetricManager::inc_mem_eviction_success(int64_t key_count,
                                                   int64_t size) {
    mem_evicted_key_count_.inc(key_count);
    mem_evicted_size_.inc(size);
    mem_eviction_success_.inc();
    mem_eviction_attempts_.inc();
}

void MasterMetricManager::inc_mem_eviction_fail() {
    mem_eviction_attempts_.inc();
}

void MasterMetricManager::inc_nof_eviction_success(int64_t key_count,
                                                   int64_t size) {
    nof_evicted_key_count_.inc(key_count);
    nof_evicted_size_.inc(size);
    nof_eviction_success_.inc();
    nof_eviction_attempts_.inc();
}

void MasterMetricManager::inc_nof_eviction_fail() {
    nof_eviction_attempts_.inc();
}

// Skip-offload Metrics
void MasterMetricManager::inc_offload_skipped_keys(int64_t val) {
    offload_skipped_keys_.inc(val);
}

int64_t MasterMetricManager::get_offload_skipped_keys() {
    return offload_skipped_keys_.value();
}

int64_t MasterMetricManager::get_eviction_success() {
    return eviction_success_.value();
}

int64_t MasterMetricManager::get_eviction_attempts() {
    return eviction_attempts_.value();
}

int64_t MasterMetricManager::get_evicted_key_count() {
    return evicted_key_count_.value();
}

int64_t MasterMetricManager::get_evicted_size() {
    return evicted_size_.value();
}

int64_t MasterMetricManager::get_mem_eviction_success() {
    return mem_eviction_success_.value();
}

int64_t MasterMetricManager::get_mem_eviction_attempts() {
    return mem_eviction_attempts_.value();
}

int64_t MasterMetricManager::get_mem_evicted_key_count() {
    return mem_evicted_key_count_.value();
}

int64_t MasterMetricManager::get_mem_evicted_size() {
    return mem_evicted_size_.value();
}

int64_t MasterMetricManager::get_nof_eviction_success() {
    return nof_eviction_success_.value();
}

int64_t MasterMetricManager::get_nof_eviction_attempts() {
    return nof_eviction_attempts_.value();
}

int64_t MasterMetricManager::get_nof_evicted_key_count() {
    return nof_evicted_key_count_.value();
}

int64_t MasterMetricManager::get_nof_evicted_size() {
    return nof_evicted_size_.value();
}

// PutStart Discard Metrics Getters
int64_t MasterMetricManager::get_put_start_discard_cnt() {
    return put_start_discard_cnt_.value();
}

int64_t MasterMetricManager::get_put_start_release_cnt() {
    return put_start_release_cnt_.value();
}

int64_t MasterMetricManager::get_put_start_discarded_staging_size() {
    return put_start_discarded_staging_size_.value();
}

// --- Promotion-on-hit Metrics Getters ---
int64_t MasterMetricManager::get_promotion_in_flight() {
    return promotion_in_flight_metric_.value();
}
int64_t MasterMetricManager::get_promotion_admitted() {
    return promotion_admitted_.value();
}
int64_t MasterMetricManager::get_promotion_completed() {
    return promotion_completed_.value();
}
int64_t MasterMetricManager::get_promotion_completed_bytes() {
    return promotion_completed_bytes_.value();
}
int64_t MasterMetricManager::get_promotion_expired() {
    return promotion_expired_.value();
}
int64_t MasterMetricManager::get_promotion_failed() {
    return promotion_failed_.value();
}
int64_t MasterMetricManager::get_promotion_execution_gave_up() {
    return promotion_execution_gave_up_.value();
}
int64_t MasterMetricManager::get_promotion_cancelled() {
    return promotion_cancelled_.value();
}
int64_t MasterMetricManager::get_promotion_rejected_frequency() {
    return promotion_rejected_frequency_.value();
}
int64_t MasterMetricManager::get_promotion_rejected_watermark() {
    return promotion_rejected_watermark_.value();
}
int64_t MasterMetricManager::get_promotion_rejected_cap() {
    return promotion_rejected_cap_.value();
}
int64_t MasterMetricManager::get_promotion_candidate_recorded() {
    return promotion_candidate_recorded_.value();
}
int64_t MasterMetricManager::get_promotion_candidate_admitted() {
    return promotion_candidate_admitted_.value();
}
int64_t MasterMetricManager::get_promotion_candidate_admission_rejected() {
    return promotion_candidate_admission_rejected_.value();
}
int64_t MasterMetricManager::get_promotion_candidate_expired_evaluated() {
    return promotion_candidate_expired_evaluated_.value();
}
int64_t MasterMetricManager::get_promotion_candidate_expired_unevaluated() {
    return promotion_candidate_expired_unevaluated_.value();
}
int64_t MasterMetricManager::get_promotion_candidate_dropped_limit() {
    return promotion_candidate_dropped_limit_.value();
}

// CopyStart, CopyEnd, CopyRevoke, MoveStart, MoveEnd, MoveRevoke Metrics
void MasterMetricManager::inc_copy_start_requests(int64_t val) {
    copy_start_requests_.inc(val);
}
void MasterMetricManager::inc_copy_start_failures(int64_t val) {
    copy_start_failures_.inc(val);
}
void MasterMetricManager::inc_copy_end_requests(int64_t val) {
    copy_end_requests_.inc(val);
}
void MasterMetricManager::inc_copy_end_failures(int64_t val) {
    copy_end_failures_.inc(val);
}
void MasterMetricManager::inc_copy_revoke_requests(int64_t val) {
    copy_revoke_requests_.inc(val);
}
void MasterMetricManager::inc_copy_revoke_failures(int64_t val) {
    copy_revoke_failures_.inc(val);
}
void MasterMetricManager::inc_move_start_requests(int64_t val) {
    move_start_requests_.inc(val);
}
void MasterMetricManager::inc_move_start_failures(int64_t val) {
    move_start_failures_.inc(val);
}
void MasterMetricManager::inc_move_end_requests(int64_t val) {
    move_end_requests_.inc(val);
}
void MasterMetricManager::inc_move_end_failures(int64_t val) {
    move_end_failures_.inc(val);
}
void MasterMetricManager::inc_move_revoke_requests(int64_t val) {
    move_revoke_requests_.inc(val);
}
void MasterMetricManager::inc_move_revoke_failures(int64_t val) {
    move_revoke_failures_.inc(val);
}
void MasterMetricManager::inc_evict_disk_replica_requests(int64_t val) {
    evict_disk_replica_requests_.inc(val);
}
void MasterMetricManager::inc_evict_disk_replica_failures(int64_t val) {
    evict_disk_replica_failures_.inc(val);
}
void MasterMetricManager::set_disk_evict_queued_keys(int64_t val) {
    disk_evict_queued_keys_.update(val);
}
void MasterMetricManager::set_keyed_requests_pending(int64_t val) {
    keyed_requests_pending_.update(val);
}
void MasterMetricManager::inc_keyed_requests_refused(int64_t val) {
    keyed_requests_refused_.inc(val);
}
void MasterMetricManager::observe_offload_notify_request_latency_ms(
    int64_t ms) {
    offload_notify_request_latency_ms_.observe(ms);
}
void MasterMetricManager::observe_snapshot_exclusive_wait_ms(int64_t ms) {
    snapshot_exclusive_wait_ms_.observe(ms);
}
void MasterMetricManager::inc_checkpoint_writer_yields(int64_t val) {
    checkpoint_writer_yields_.inc(val);
}
int64_t MasterMetricManager::get_checkpoint_writer_yields() {
    return checkpoint_writer_yields_.value();
}
int64_t MasterMetricManager::get_keyed_requests_pending() {
    return keyed_requests_pending_.value();
}
int64_t MasterMetricManager::get_keyed_requests_refused() {
    return keyed_requests_refused_.value();
}
void MasterMetricManager::inc_disk_evict_if_idle_groups(
    const std::string& result, int64_t groups, int64_t bytes) {
    disk_evict_if_idle_groups_.inc({result}, groups);
    disk_evict_if_idle_bytes_.inc({result}, bytes);
}
void MasterMetricManager::observe_disk_evict_if_idle_least_idle(
    const std::vector<uint32_t>& seconds) {
    for (const uint32_t value : seconds) {
        disk_evict_if_idle_least_idle_seconds_.observe(value);
    }
}
int64_t MasterMetricManager::get_disk_evict_if_idle_groups(
    const std::string& result) {
    return disk_evict_if_idle_groups_.value({result});
}
void MasterMetricManager::observe_disk_evicted_key_idle(
    const std::vector<uint32_t>& seconds, int64_t no_access_record) {
    for (const uint32_t value : seconds) {
        disk_evicted_key_idle_seconds_.observe(value);
    }
    if (no_access_record > 0) {
        disk_evicted_keys_no_access_record_.inc(no_access_record);
    }
}
int64_t MasterMetricManager::get_disk_evicted_key_idle_count() {
    int64_t count = 0;
    for (const auto& bucket :
         disk_evicted_key_idle_seconds_.get_bucket_counts()) {
        count += bucket->value();
    }
    return count;
}
int64_t MasterMetricManager::get_disk_evicted_keys_no_access_record() {
    return disk_evicted_keys_no_access_record_.value();
}
void MasterMetricManager::inc_disk_evict_removed_keys(int64_t val) {
    disk_evict_removed_keys_.inc(val);
}
void MasterMetricManager::inc_disk_evict_not_found_keys(int64_t val) {
    disk_evict_not_found_keys_.inc(val);
}
void MasterMetricManager::inc_disk_evict_not_owned_keys(int64_t val) {
    disk_evict_not_owned_keys_.inc(val);
}
void MasterMetricManager::inc_disk_evict_failed_keys(int64_t val) {
    disk_evict_failed_keys_.inc(val);
}
void MasterMetricManager::observe_disk_evict_request_latency_ms(int64_t ms) {
    disk_evict_request_latency_ms_.observe(ms);
}
void MasterMetricManager::set_unmount_cleanup_targets(int64_t val) {
    unmount_cleanup_targets_.update(val);
}
void MasterMetricManager::observe_unmount_cleanup_latency_ms(int64_t ms) {
    unmount_cleanup_latency_ms_.observe(ms);
}
int64_t MasterMetricManager::get_unmount_cleanup_targets() {
    return unmount_cleanup_targets_.value();
}
void MasterMetricManager::inc_unmount_cleanup_removed(int64_t replicas,
                                                      int64_t objects) {
    if (replicas > 0) {
        unmount_cleanup_removed_replicas_.inc(replicas);
    }
    if (objects > 0) {
        unmount_cleanup_removed_objects_.inc(objects);
    }
}
void MasterMetricManager::inc_replica_reordered_by_heartbeat(int64_t val) {
    replica_reordered_by_heartbeat_.inc(val);
}
void MasterMetricManager::set_heartbeat_lost_clients(int64_t val) {
    heartbeat_lost_clients_.update(val);
}
void MasterMetricManager::set_client_states(int64_t healthy,
                                            int64_t sub_healthy,
                                            int64_t expired) {
    client_state_.update({"healthy"}, healthy);
    client_state_.update({"sub_healthy"}, sub_healthy);
    client_state_.update({"expired"}, expired);
}
int64_t MasterMetricManager::get_client_state(const std::string& state) {
    return client_state_.value({state});
}
void MasterMetricManager::set_fenced_segments(int64_t val) {
    fenced_segments_.update(val);
}
int64_t MasterMetricManager::get_fenced_segments() {
    return fenced_segments_.value();
}
void MasterMetricManager::inc_allocation_fence_suspended() {
    allocation_fence_suspended_.inc();
}
int64_t MasterMetricManager::get_allocation_fence_suspended() {
    return allocation_fence_suspended_.value();
}
int64_t MasterMetricManager::get_replica_reordered_by_heartbeat() {
    return replica_reordered_by_heartbeat_.value();
}
int64_t MasterMetricManager::get_heartbeat_lost_clients() {
    return heartbeat_lost_clients_.value();
}
void MasterMetricManager::inc_second_replica_alloc_fail(
    const std::string& reason) {
    second_replica_alloc_fail_.inc({reason}, 1);
}
int64_t MasterMetricManager::get_second_replica_alloc_fail(
    const std::string& reason) {
    return second_replica_alloc_fail_.value({reason});
}
void MasterMetricManager::inc_put_replica_write_failed(int64_t val) {
    put_replica_write_failed_.inc(val);
}
int64_t MasterMetricManager::get_put_replica_write_failed() {
    return put_replica_write_failed_.value();
}
void MasterMetricManager::inc_mem1_ssd2_dropped_replicas(int64_t val) {
    mem1_ssd2_dropped_replicas_.inc(val);
}
int64_t MasterMetricManager::get_mem1_ssd2_dropped_replicas() {
    return mem1_ssd2_dropped_replicas_.value();
}
void MasterMetricManager::inc_mem1_ssd2_kept_replicas(int64_t val) {
    mem1_ssd2_kept_replicas_.inc(val);
}
int64_t MasterMetricManager::get_mem1_ssd2_kept_replicas() {
    return mem1_ssd2_kept_replicas_.value();
}
void MasterMetricManager::inc_mem1_ssd2_skipped_replicas(int64_t val) {
    mem1_ssd2_skipped_replicas_.inc(val);
}
int64_t MasterMetricManager::get_mem1_ssd2_skipped_replicas() {
    return mem1_ssd2_skipped_replicas_.value();
}
void MasterMetricManager::inc_mem1_ssd2_requeued(int64_t val) {
    mem1_ssd2_requeued_.inc(val);
}
int64_t MasterMetricManager::get_mem1_ssd2_requeued() {
    return mem1_ssd2_requeued_.value();
}
void MasterMetricManager::set_mem1_ssd2_drop_pending(int64_t replicas,
                                                     int64_t bytes) {
    mem1_ssd2_drop_pending_replicas_.update(replicas);
    mem1_ssd2_drop_pending_bytes_.update(bytes);
}
int64_t MasterMetricManager::get_mem1_ssd2_drop_pending_bytes() {
    return mem1_ssd2_drop_pending_bytes_.value();
}
int64_t MasterMetricManager::get_mem1_ssd2_drop_pending_replicas() {
    return mem1_ssd2_drop_pending_replicas_.value();
}
void MasterMetricManager::set_object_protection(const std::string& state,
                                                const std::string& age,
                                                int64_t objects,
                                                int64_t bytes) {
    object_protection_objects_.update({state, age}, objects);
    object_protection_bytes_.update({state, age}, bytes);
}
int64_t MasterMetricManager::get_object_protection_objects(
    const std::string& state, const std::string& age) {
    return object_protection_objects_.value({state, age});
}
void MasterMetricManager::set_unmount_cleanup_shards_left(int64_t val) {
    unmount_cleanup_shards_left_.update(val);
}
int64_t MasterMetricManager::get_unmount_cleanup_removed_replicas() {
    return unmount_cleanup_removed_replicas_.value();
}
int64_t MasterMetricManager::get_unmount_cleanup_removed_objects() {
    return unmount_cleanup_removed_objects_.value();
}
int64_t MasterMetricManager::get_unmount_cleanup_shards_left() {
    return unmount_cleanup_shards_left_.value();
}
void MasterMetricManager::inc_mem_evict_tasks(bool reached) {
    mem_evict_tasks_.inc();
    if (!reached) {
        mem_evict_tasks_short_.inc();
    }
}
void MasterMetricManager::observe_mem_evict_task_duration_ms(int64_t ms) {
    mem_evict_task_duration_ms_.observe(ms);
}
void MasterMetricManager::set_mem_evict_last_task_ratios(double start_ratio,
                                                         double end_ratio,
                                                         double target_ratio) {
    mem_evict_last_task_start_ratio_.update(start_ratio);
    mem_evict_last_task_end_ratio_.update(end_ratio);
    mem_evict_last_task_target_ratio_.update(target_ratio);
}
void MasterMetricManager::set_mem_evict_round_idle(int64_t min_seconds,
                                                   int64_t max_seconds) {
    mem_evict_round_idle_min_seconds_.update(min_seconds);
    mem_evict_round_idle_max_seconds_.update(max_seconds);
}
void MasterMetricManager::set_mem_evict_round_inversion(
    double seconds, int64_t inverted_bytes) {
    mem_evict_round_inversion_seconds_.update(seconds);
    mem_evict_round_inverted_bytes_.update(inverted_bytes);
}
void MasterMetricManager::inc_mem_lru_touch(bool waited) {
    mem_lru_touch_.inc();
    if (waited) {
        mem_lru_lock_contended_.inc();
    }
}
void MasterMetricManager::set_mem_evict_pending_objects(int64_t objects) {
    mem_evict_pending_objects_.update(objects);
}
void MasterMetricManager::inc_mem_evict_pending_returned() {
    mem_evict_pending_returned_.inc();
}
int64_t MasterMetricManager::get_mem_lru_touch() {
    return mem_lru_touch_.value();
}
int64_t MasterMetricManager::get_mem_lru_lock_contended() {
    return mem_lru_lock_contended_.value();
}
int64_t MasterMetricManager::get_mem_evict_pending_objects() {
    return mem_evict_pending_objects_.value();
}
int64_t MasterMetricManager::get_mem_evict_pending_returned() {
    return mem_evict_pending_returned_.value();
}
int64_t MasterMetricManager::get_mem_evict_round_idle_min_seconds() {
    return mem_evict_round_idle_min_seconds_.value();
}
int64_t MasterMetricManager::get_mem_evict_round_idle_max_seconds() {
    return mem_evict_round_idle_max_seconds_.value();
}
double MasterMetricManager::get_mem_evict_round_inversion_seconds() {
    return mem_evict_round_inversion_seconds_.value();
}
int64_t MasterMetricManager::get_mem_evict_round_inverted_bytes() {
    return mem_evict_round_inverted_bytes_.value();
}
void MasterMetricManager::observe_mem_evicted_key_idle(
    const std::vector<uint32_t>& seconds) {
    if (seconds.empty()) {
        return;
    }
    RecentMinMaxGauges::MinMax extremes{seconds.front(), seconds.front()};
    for (const uint32_t value : seconds) {
        mem_evicted_key_idle_seconds_.observe(value);
        extremes.min = std::min<int64_t>(extremes.min, value);
        extremes.max = std::max<int64_t>(extremes.max, value);
    }
    mem_evicted_key_idle_recent_.Record(extremes,
                                        RecentMinMaxGauges::Clock::now());
}
void MasterMetricManager::inc_mem_evicted_keys_no_access_record(int64_t val) {
    mem_evicted_keys_no_access_record_.inc(val);
}
void MasterMetricManager::observe_mem_trimmed_key_idle(
    const std::vector<uint32_t>& seconds, int64_t no_access_record) {
    const int64_t keys =
        static_cast<int64_t>(seconds.size()) + no_access_record;
    if (keys == 0) {
        return;
    }
    mem_trimmed_keys_.inc(keys);
    for (const uint32_t value : seconds) {
        mem_trimmed_key_idle_seconds_.observe(value);
    }
}
int64_t MasterMetricManager::get_mem_trimmed_keys() {
    return mem_trimmed_keys_.value();
}
int64_t MasterMetricManager::get_mem_trimmed_key_idle_count() {
    int64_t count = 0;
    for (const auto& bucket :
         mem_trimmed_key_idle_seconds_.get_bucket_counts()) {
        count += bucket->value();
    }
    return count;
}
int64_t MasterMetricManager::get_mem_evicted_key_idle_count() {
    int64_t count = 0;
    for (const auto& bucket :
         mem_evicted_key_idle_seconds_.get_bucket_counts()) {
        count += bucket->value();
    }
    return count;
}
int64_t MasterMetricManager::get_mem_evicted_keys_no_access_record() {
    return mem_evicted_keys_no_access_record_.value();
}
std::optional<RecentMinMaxGauges::MinMax>
MasterMetricManager::get_mem_evicted_key_idle_recent_min_max() {
    return mem_evicted_key_idle_recent_.Get(RecentMinMaxGauges::Clock::now());
}
int64_t MasterMetricManager::get_mem_evict_tasks() {
    return mem_evict_tasks_.value();
}
int64_t MasterMetricManager::get_mem_evict_tasks_short() {
    return mem_evict_tasks_short_.value();
}
double MasterMetricManager::get_mem_evict_last_task_start_ratio() {
    return mem_evict_last_task_start_ratio_.value();
}
double MasterMetricManager::get_mem_evict_last_task_end_ratio() {
    return mem_evict_last_task_end_ratio_.value();
}
double MasterMetricManager::get_mem_evict_last_task_target_ratio() {
    return mem_evict_last_task_target_ratio_.value();
}
int64_t MasterMetricManager::get_disk_evict_queued_keys() {
    return disk_evict_queued_keys_.value();
}
int64_t MasterMetricManager::get_disk_evict_removed_keys() {
    return disk_evict_removed_keys_.value();
}
int64_t MasterMetricManager::get_disk_evict_not_found_keys() {
    return disk_evict_not_found_keys_.value();
}
int64_t MasterMetricManager::get_disk_evict_not_owned_keys() {
    return disk_evict_not_owned_keys_.value();
}
int64_t MasterMetricManager::get_disk_evict_failed_keys() {
    return disk_evict_failed_keys_.value();
}

// CopyStart, CopyEnd, CopyRevoke, MoveStart, MoveEnd, MoveRevoke Metrics
// Getters
int64_t MasterMetricManager::get_copy_start_requests() {
    return copy_start_requests_.value();
}
int64_t MasterMetricManager::get_copy_start_failures() {
    return copy_start_failures_.value();
}
int64_t MasterMetricManager::get_copy_end_requests() {
    return copy_end_requests_.value();
}
int64_t MasterMetricManager::get_copy_end_failures() {
    return copy_end_failures_.value();
}
int64_t MasterMetricManager::get_copy_revoke_requests() {
    return copy_revoke_requests_.value();
}
int64_t MasterMetricManager::get_copy_revoke_failures() {
    return copy_revoke_failures_.value();
}
int64_t MasterMetricManager::get_move_start_requests() {
    return move_start_requests_.value();
}
int64_t MasterMetricManager::get_move_start_failures() {
    return move_start_failures_.value();
}
int64_t MasterMetricManager::get_move_end_requests() {
    return move_end_requests_.value();
}
int64_t MasterMetricManager::get_move_end_failures() {
    return move_end_failures_.value();
}
int64_t MasterMetricManager::get_move_revoke_requests() {
    return move_revoke_requests_.value();
}
int64_t MasterMetricManager::get_move_revoke_failures() {
    return move_revoke_failures_.value();
}
int64_t MasterMetricManager::get_evict_disk_replica_requests() {
    return evict_disk_replica_requests_.value();
}
int64_t MasterMetricManager::get_evict_disk_replica_failures() {
    return evict_disk_replica_failures_.value();
}

// Task create, query, fetch Metrics
void MasterMetricManager::inc_create_copy_task_requests(int64_t val) {
    create_copy_task_requests_.inc(val);
}
void MasterMetricManager::inc_create_copy_task_failures(int64_t val) {
    create_copy_task_failures_.inc(val);
}
void MasterMetricManager::inc_create_move_task_requests(int64_t val) {
    create_move_task_requests_.inc(val);
}
void MasterMetricManager::inc_create_move_task_failures(int64_t val) {
    create_move_task_failures_.inc(val);
}
void MasterMetricManager::inc_query_task_requests(int64_t val) {
    query_task_requests_.inc(val);
}
void MasterMetricManager::inc_query_task_failures(int64_t val) {
    query_task_failures_.inc(val);
}
void MasterMetricManager::inc_fetch_tasks_requests(int64_t val) {
    fetch_tasks_requests_.inc(val);
}
void MasterMetricManager::inc_fetch_tasks_failures(int64_t val) {
    fetch_tasks_failures_.inc(val);
}
void MasterMetricManager::inc_update_task_requests(int64_t val) {
    mark_task_to_complete_requests_.inc(val);
}
void MasterMetricManager::inc_update_task_failures(int64_t val) {
    mark_task_to_complete_failures_.inc(val);
}

// Task create, query, fetch Metrics Getters
int64_t MasterMetricManager::get_create_copy_task_requests() {
    return create_copy_task_requests_.value();
}
int64_t MasterMetricManager::get_create_copy_task_failures() {
    return create_copy_task_failures_.value();
}
int64_t MasterMetricManager::get_create_move_task_requests() {
    return create_move_task_requests_.value();
}
int64_t MasterMetricManager::get_create_move_task_failures() {
    return create_move_task_failures_.value();
}
int64_t MasterMetricManager::get_query_task_requests() {
    return query_task_requests_.value();
}
int64_t MasterMetricManager::get_query_task_failures() {
    return query_task_failures_.value();
}
int64_t MasterMetricManager::get_fetch_tasks_requests() {
    return fetch_tasks_requests_.value();
}
int64_t MasterMetricManager::get_fetch_tasks_failures() {
    return fetch_tasks_failures_.value();
}
int64_t MasterMetricManager::get_update_task_requests() {
    return mark_task_to_complete_requests_.value();
}
int64_t MasterMetricManager::get_update_task_failures() {
    return mark_task_to_complete_failures_.value();
}

// --- Serialization ---
std::string MasterMetricManager::serialize_metrics() {
    // Note: Following Prometheus style, metrics with value 0 that haven't
    // changed will not be included in the output. If all metrics are 0 and
    // unchanged, this function will return an empty string.
    std::stringstream ss;

    // Helper function to serialize a metric and append it to the stringstream
    auto serialize_metric = [&ss](auto& metric) {
        std::string metric_str;
        metric.serialize(metric_str);
        ss << metric_str;
    };

    // Serialize Gauges
    serialize_metric(mem_allocated_size_);
    serialize_metric(mem_total_capacity_);
    serialize_metric(mem_allocated_size_per_segment_);
    serialize_metric(mem_total_capacity_per_segment_);
    serialize_metric(nof_allocated_size_);
    serialize_metric(nof_total_capacity_);
    serialize_metric(nof_allocated_size_per_segment_);
    serialize_metric(nof_total_capacity_per_segment_);
    serialize_metric(file_allocated_size_);
    serialize_metric(file_total_capacity_);
    serialize_metric(key_count_);
    serialize_metric(soft_pin_key_count_);
    serialize_metric(active_clients_);

    // Serialize Histogram
    serialize_metric(value_size_distribution_);

    // Serialize Request Counters
    serialize_metric(exist_key_requests_);
    serialize_metric(exist_key_failures_);
    serialize_metric(put_start_requests_);
    serialize_metric(put_start_failures_);
    serialize_metric(put_start_alloc_failures_);
    serialize_metric(put_start_partial_allocations_);
    serialize_metric(put_end_requests_);
    serialize_metric(put_end_failures_);
    serialize_metric(put_revoke_requests_);
    serialize_metric(put_revoke_failures_);
    serialize_metric(get_replica_list_requests_);
    serialize_metric(get_replica_list_failures_);
    serialize_metric(get_replica_list_by_regex_requests_);
    serialize_metric(get_replica_list_by_regex_failures_);
    serialize_metric(remove_requests_);
    serialize_metric(remove_failures_);
    serialize_metric(remove_by_regex_requests_);
    serialize_metric(remove_by_regex_failures_);
    serialize_metric(remove_all_requests_);
    serialize_metric(remove_all_failures_);
    serialize_metric(mount_segment_requests_);
    serialize_metric(mount_segment_failures_);
    serialize_metric(unmount_segment_requests_);
    serialize_metric(unmount_segment_failures_);
    serialize_metric(remount_segment_requests_);
    serialize_metric(remount_segment_failures_);
    serialize_metric(mount_nof_segment_requests_);
    serialize_metric(mount_nof_segment_failures_);
    serialize_metric(unmount_nof_segment_requests_);
    serialize_metric(unmount_nof_segment_failures_);
    serialize_metric(remount_nof_segment_requests_);
    serialize_metric(remount_nof_segment_failures_);
    serialize_metric(ping_requests_);
    serialize_metric(ping_failures_);
    serialize_metric(nof_heartbeat_success_total_);
    serialize_metric(nof_heartbeat_failure_total_);
    serialize_metric(nof_heartbeat_timeout_total_);
    serialize_metric(nof_segments_unmounted_by_heartbeat_total_);
    serialize_metric(nof_heartbeat_probe_latency_ms_);

    // Serialize CopyStart, CopyEnd, CopyRevoke, MoveStart, MoveEnd, MoveRevoke
    // Counters
    serialize_metric(copy_start_requests_);
    serialize_metric(copy_start_failures_);
    serialize_metric(copy_end_requests_);
    serialize_metric(copy_end_failures_);
    serialize_metric(copy_revoke_requests_);
    serialize_metric(copy_revoke_failures_);
    serialize_metric(move_start_requests_);
    serialize_metric(move_start_failures_);
    serialize_metric(move_end_requests_);
    serialize_metric(move_end_failures_);
    serialize_metric(move_revoke_requests_);
    serialize_metric(move_revoke_failures_);
    serialize_metric(evict_disk_replica_requests_);
    serialize_metric(evict_disk_replica_failures_);
    serialize_metric(keyed_requests_pending_);
    serialize_metric(keyed_requests_refused_);
    serialize_metric(offload_notify_request_latency_ms_);
    serialize_metric(snapshot_exclusive_wait_ms_);
    serialize_metric(checkpoint_writer_yields_);
    serialize_metric(disk_evict_queued_keys_);
    serialize_metric(disk_evict_removed_keys_);
    serialize_metric(disk_evict_if_idle_groups_);
    serialize_metric(disk_evict_if_idle_bytes_);
    serialize_metric(disk_evict_if_idle_least_idle_seconds_);
    serialize_metric(disk_evicted_key_idle_seconds_);
    serialize_metric(disk_evicted_keys_no_access_record_);
    serialize_metric(disk_evict_not_found_keys_);
    serialize_metric(disk_evict_not_owned_keys_);
    serialize_metric(disk_evict_failed_keys_);
    serialize_metric(disk_evict_request_latency_ms_);
    serialize_metric(unmount_cleanup_targets_);
    serialize_metric(unmount_cleanup_latency_ms_);
    serialize_metric(unmount_cleanup_removed_replicas_);
    serialize_metric(unmount_cleanup_removed_objects_);
    serialize_metric(unmount_cleanup_shards_left_);
    serialize_metric(mem_evict_tasks_);
    serialize_metric(mem_evict_tasks_short_);
    serialize_metric(mem_evict_task_duration_ms_);
    serialize_metric(mem_evict_last_task_start_ratio_);
    serialize_metric(mem_evict_last_task_end_ratio_);
    serialize_metric(mem_evict_last_task_target_ratio_);
    serialize_metric(mem_evict_round_idle_min_seconds_);
    serialize_metric(mem_evict_round_idle_max_seconds_);
    serialize_metric(mem_evict_round_inversion_seconds_);
    serialize_metric(mem_evict_round_inverted_bytes_);
    serialize_metric(mem_lru_touch_);
    serialize_metric(mem_lru_lock_contended_);
    serialize_metric(mem_evict_pending_objects_);
    serialize_metric(mem_evict_pending_returned_);
    serialize_metric(replica_reordered_by_heartbeat_);
    serialize_metric(heartbeat_lost_clients_);
    serialize_metric(client_state_);
    serialize_metric(fenced_segments_);
    serialize_metric(allocation_fence_suspended_);
    serialize_metric(second_replica_alloc_fail_);
    serialize_metric(put_replica_write_failed_);
    serialize_metric(mem1_ssd2_dropped_replicas_);
    serialize_metric(mem1_ssd2_kept_replicas_);
    serialize_metric(mem1_ssd2_skipped_replicas_);
    serialize_metric(mem1_ssd2_requeued_);
    serialize_metric(mem1_ssd2_drop_pending_bytes_);
    serialize_metric(mem1_ssd2_drop_pending_replicas_);
    serialize_metric(object_protection_objects_);
    serialize_metric(object_protection_bytes_);
    serialize_metric(mem_evicted_key_idle_seconds_);
    {
        std::string metric_str;
        mem_evicted_key_idle_recent_.Serialize(
            metric_str, RecentMinMaxGauges::Clock::now());
        ss << metric_str;
    }
    serialize_metric(mem_evicted_keys_no_access_record_);
    serialize_metric(mem_trimmed_keys_);
    serialize_metric(mem_trimmed_key_idle_seconds_);

    // Serialize CreateCopyTask, CreateMoveTask, MarkTaskToComplete, QueryTask,
    // FetchTasks Request Counters
    serialize_metric(create_copy_task_requests_);
    serialize_metric(create_copy_task_failures_);
    serialize_metric(create_move_task_requests_);
    serialize_metric(create_move_task_failures_);
    serialize_metric(mark_task_to_complete_requests_);
    serialize_metric(mark_task_to_complete_failures_);
    serialize_metric(query_task_requests_);
    serialize_metric(query_task_failures_);
    serialize_metric(fetch_tasks_requests_);
    serialize_metric(fetch_tasks_failures_);

    // Serialize Batch Request Counters
    serialize_metric(batch_exist_key_requests_);
    serialize_metric(batch_exist_key_failures_);
    serialize_metric(batch_exist_key_partial_successes_);
    serialize_metric(batch_exist_key_items_);
    serialize_metric(batch_exist_key_failed_items_);
    serialize_metric(batch_exist_key_rejected_);
    serialize_metric(batch_exist_key_queue_wait_ms_);
    serialize_metric(batch_query_ip_requests_);
    serialize_metric(batch_query_ip_failures_);
    serialize_metric(batch_query_ip_partial_successes_);
    serialize_metric(batch_query_ip_items_);
    serialize_metric(batch_query_ip_failed_items_);
    serialize_metric(batch_replica_clear_requests_);
    serialize_metric(batch_replica_clear_failures_);
    serialize_metric(batch_replica_clear_partial_successes_);
    serialize_metric(batch_replica_clear_items_);
    serialize_metric(batch_replica_clear_failed_items_);
    serialize_metric(batch_get_replica_list_requests_);
    serialize_metric(batch_get_replica_list_failures_);
    serialize_metric(batch_get_replica_list_partial_successes_);
    serialize_metric(batch_get_replica_list_items_);
    serialize_metric(batch_get_replica_list_failed_items_);
    serialize_metric(batch_put_start_requests_);
    serialize_metric(batch_put_start_failures_);
    serialize_metric(batch_put_start_partial_successes_);
    serialize_metric(batch_put_start_items_);
    serialize_metric(batch_put_start_failed_items_);
    serialize_metric(batch_put_end_requests_);
    serialize_metric(batch_put_end_failures_);
    serialize_metric(batch_put_end_partial_successes_);
    serialize_metric(batch_put_end_items_);
    serialize_metric(batch_put_end_failed_items_);
    serialize_metric(batch_put_revoke_requests_);
    serialize_metric(batch_put_revoke_failures_);
    serialize_metric(batch_put_revoke_partial_successes_);
    serialize_metric(batch_put_revoke_items_);
    serialize_metric(batch_put_revoke_failed_items_);

    // Serialize Store-observed cache reuse metrics
    serialize_metric(mem_cache_hit_nums_);
    serialize_metric(file_cache_hit_nums_);
    serialize_metric(mem_cache_hit_bytes_);
    serialize_metric(file_cache_hit_bytes_);
    serialize_metric(mem_cache_nums_);
    serialize_metric(file_cache_nums_);
    serialize_metric(valid_get_nums_);
    serialize_metric(total_get_nums_);

    // Serialize Eviction Counters
    serialize_metric(eviction_success_);
    serialize_metric(eviction_attempts_);
    serialize_metric(evicted_key_count_);
    serialize_metric(evicted_size_);
    serialize_metric(mem_eviction_success_);
    serialize_metric(mem_eviction_attempts_);
    serialize_metric(mem_evicted_key_count_);
    serialize_metric(mem_evicted_size_);
    serialize_metric(nof_eviction_success_);
    serialize_metric(nof_eviction_attempts_);
    serialize_metric(nof_evicted_key_count_);
    serialize_metric(nof_evicted_size_);

    // Serialize Skip-offload Counter
    serialize_metric(offload_skipped_keys_);

    // Serialize PutStart Discard Metrics
    serialize_metric(put_start_discard_cnt_);
    serialize_metric(put_start_release_cnt_);
    serialize_metric(put_start_discarded_staging_size_);

    // Serialize Promotion-on-hit Metrics
    serialize_metric(promotion_in_flight_metric_);
    serialize_metric(promotion_admitted_);
    serialize_metric(promotion_completed_);
    serialize_metric(promotion_completed_bytes_);
    serialize_metric(promotion_expired_);
    serialize_metric(promotion_failed_);
    serialize_metric(promotion_cancelled_);
    serialize_metric(promotion_rejected_frequency_);
    serialize_metric(promotion_rejected_watermark_);
    serialize_metric(promotion_rejected_cap_);
    serialize_metric(promotion_candidate_recorded_);
    serialize_metric(promotion_candidate_admitted_);
    serialize_metric(promotion_candidate_admission_rejected_);
    serialize_metric(promotion_candidate_expired_evaluated_);
    serialize_metric(promotion_candidate_expired_unevaluated_);
    serialize_metric(promotion_candidate_dropped_limit_);
    serialize_metric(tenant_quota_reject_total_);
    serialize_metric(tenant_evict_bytes_total_);

    // Serialize Snapshot Metrics
    serialize_metric(snapshot_duration_ms_);
    serialize_metric(snapshot_success_);
    serialize_metric(snapshot_fail_);

    // The EC bucket manager's (mem1_ssd_ecN): nothing until one started.
    ss << EcMetrics::instance().Serialize();

    // Process-level jemalloc stats: nothing when jemalloc is not active.
    ss << JemallocMetrics::instance().Serialize();

    return ss.str();
}

MasterMetricManager::CacheHitStatDict
MasterMetricManager::calculate_cache_stats() {
    MasterMetricManager::CacheHitStatDict stats_dict;
    int64_t mem_cache_hits = mem_cache_hit_nums_.value();
    int64_t ssd_cache_hits = file_cache_hit_nums_.value();
    int64_t mem_total_cache = mem_cache_nums_.value();
    int64_t ssd_total_cache = file_cache_nums_.value();

    int64_t total_hits = mem_cache_hits + ssd_cache_hits;
    int64_t total_cache = mem_total_cache + ssd_total_cache;

    int64_t valid_get_nums = valid_get_nums_.value();
    int64_t total_get_nums = total_get_nums_.value();

    // These values divide cumulative Store-observed hits by the current cached
    // object count. They are not bounded request/token-level hit ratios; that
    // end-to-end metric belongs to Conductor or the inference engine.
    double mem_hits_per_current_cached_object = 0.0;
    if (mem_total_cache > 0) {
        mem_hits_per_current_cached_object =
            static_cast<double>(mem_cache_hits) /
            static_cast<double>(mem_total_cache);
        mem_hits_per_current_cached_object =
            std::round(mem_hits_per_current_cached_object * 100.0) / 100.0;
    }

    double ssd_hits_per_current_cached_object = 0.0;
    if (ssd_total_cache > 0) {
        ssd_hits_per_current_cached_object =
            static_cast<double>(ssd_cache_hits) /
            static_cast<double>(ssd_total_cache);
        ssd_hits_per_current_cached_object =
            std::round(ssd_hits_per_current_cached_object * 100.0) / 100.0;
    }

    double overall_hits_per_current_cached_object = 0.0;
    if (total_cache > 0) {
        overall_hits_per_current_cached_object =
            static_cast<double>(total_hits) / static_cast<double>(total_cache);
        overall_hits_per_current_cached_object =
            std::round(overall_hits_per_current_cached_object * 100.0) / 100.0;
    }

    double valid_get_rate = 0.0;
    if (total_get_nums > 0) {
        valid_get_rate = static_cast<double>(valid_get_nums) /
                         static_cast<double>(total_get_nums);
        valid_get_rate = std::round(valid_get_rate * 100.0) / 100.0;
    }

    add_stat_to_dict(stats_dict, CacheHitStat::MEMORY_HITS, mem_cache_hits);
    add_stat_to_dict(stats_dict, CacheHitStat::SSD_HITS, ssd_cache_hits);
    add_stat_to_dict(stats_dict, CacheHitStat::MEMORY_TOTAL, mem_total_cache);
    add_stat_to_dict(stats_dict, CacheHitStat::SSD_TOTAL, ssd_total_cache);
    add_stat_to_dict(stats_dict, CacheHitStat::MEMORY_HIT_RATE,
                     mem_hits_per_current_cached_object);
    add_stat_to_dict(stats_dict, CacheHitStat::SSD_HIT_RATE,
                     ssd_hits_per_current_cached_object);
    add_stat_to_dict(stats_dict, CacheHitStat::OVERALL_HIT_RATE,
                     overall_hits_per_current_cached_object);
    add_stat_to_dict(stats_dict, CacheHitStat::VALID_GET_RATE, valid_get_rate);
    return stats_dict;
}

void MasterMetricManager::add_stat_to_dict(
    MasterMetricManager::CacheHitStatDict& dict,
    MasterMetricManager::CacheHitStat type, double value) {
    auto it = stat_names_.find(type);
    if (it != stat_names_.end()) {
        dict[it->first] = value;
    }
}

// --- Human-Readable Summary ---
std::string MasterMetricManager::get_summary_string() {
    return get_summary_string(false);
}

std::string MasterMetricManager::get_summary_string_and_update_snapshot() {
    return get_summary_string(true);
}

std::string MasterMetricManager::get_summary_string(
    bool update_summary_snapshot) {
    std::stringstream ss;

    // --- Get current values ---
    int64_t mem_allocated = mem_allocated_size_.value();
    int64_t mem_capacity = mem_total_capacity_.value();
    int64_t nof_allocated = nof_allocated_size_.value();
    int64_t nof_capacity = nof_total_capacity_.value();
    int64_t file_allocated = file_allocated_size_.value();
    [[maybe_unused]] int64_t file_capacity = file_total_capacity_.value();
    int64_t keys = key_count_.value();
    int64_t soft_pin_keys = soft_pin_key_count_.value();
    int64_t active_clients = active_clients_.value();

    // Request counters
    int64_t exist_keys = exist_key_requests_.value();
    int64_t exist_key_fails = exist_key_failures_.value();
    int64_t put_starts = put_start_requests_.value();
    int64_t put_start_fails = put_start_failures_.value();
    int64_t put_start_alloc_fails = put_start_alloc_failures_.value();
    int64_t put_start_partial_allocs = put_start_partial_allocations_.value();
    int64_t put_ends = put_end_requests_.value();
    int64_t put_end_fails = put_end_failures_.value();
    int64_t put_revoke_requests = put_revoke_requests_.value();
    int64_t put_revoke_fails = put_revoke_failures_.value();
    int64_t get_replicas = get_replica_list_requests_.value();
    int64_t get_replica_fails = get_replica_list_failures_.value();
    int64_t removes = remove_requests_.value();
    int64_t remove_fails = remove_failures_.value();
    int64_t remove_all = remove_all_requests_.value();
    int64_t remove_all_fails = remove_all_failures_.value();
    int64_t create_move_tasks = create_move_task_requests_.value();
    int64_t create_move_task_fails = create_move_task_failures_.value();
    int64_t create_copy_tasks = create_copy_task_requests_.value();
    int64_t create_copy_task_fails = create_copy_task_failures_.value();
    int64_t query_tasks = query_task_requests_.value();
    int64_t query_task_fails = query_task_failures_.value();
    int64_t fetch_tasks = fetch_tasks_requests_.value();
    int64_t fetch_task_fails = fetch_tasks_failures_.value();

    // CopyStart, CopyEnd, CopyRevoke, MoveStart, MoveEnd, MoveRevoke counters
    int64_t copy_starts = copy_start_requests_.value();
    int64_t copy_start_fails = copy_start_failures_.value();
    int64_t copy_ends = copy_end_requests_.value();
    int64_t copy_end_fails = copy_end_failures_.value();
    int64_t copy_revokes = copy_revoke_requests_.value();
    int64_t copy_revoke_fails = copy_revoke_failures_.value();
    int64_t move_starts = move_start_requests_.value();
    int64_t move_start_fails = move_start_failures_.value();
    int64_t move_ends = move_end_requests_.value();
    int64_t move_end_fails = move_end_failures_.value();
    int64_t move_revokes = move_revoke_requests_.value();
    int64_t move_revoke_fails = move_revoke_failures_.value();
    int64_t evict_disk_replicas = evict_disk_replica_requests_.value();
    int64_t evict_disk_replica_fails = evict_disk_replica_failures_.value();

    // Batch request counters
    int64_t batch_put_start_requests = batch_put_start_requests_.value();
    int64_t batch_put_start_fails = batch_put_start_failures_.value();
    int64_t batch_put_start_partial_successes =
        batch_put_start_partial_successes_.value();
    int64_t batch_put_start_items = batch_put_start_items_.value();
    int64_t batch_put_start_failed_items =
        batch_put_start_failed_items_.value();
    int64_t batch_put_end_requests = batch_put_end_requests_.value();
    int64_t batch_put_end_fails = batch_put_end_failures_.value();
    int64_t batch_put_end_partial_successes =
        batch_put_end_partial_successes_.value();
    int64_t batch_put_end_items = batch_put_end_items_.value();
    int64_t batch_put_end_failed_items = batch_put_end_failed_items_.value();
    int64_t batch_put_revoke_requests = batch_put_revoke_requests_.value();
    int64_t batch_put_revoke_fails = batch_put_revoke_failures_.value();
    int64_t batch_put_revoke_partial_successes =
        batch_put_revoke_partial_successes_.value();
    int64_t batch_put_revoke_items = batch_put_revoke_items_.value();
    int64_t batch_put_revoke_failed_items =
        batch_put_revoke_failed_items_.value();
    int64_t batch_get_replica_list_requests =
        batch_get_replica_list_requests_.value();
    int64_t batch_get_replica_list_fails =
        batch_get_replica_list_failures_.value();
    int64_t batch_get_replica_list_partial_successes =
        batch_get_replica_list_partial_successes_.value();
    int64_t batch_get_replica_list_items =
        batch_get_replica_list_items_.value();
    int64_t batch_get_replica_list_failed_items =
        batch_get_replica_list_failed_items_.value();
    int64_t batch_exist_key_requests = batch_exist_key_requests_.value();
    int64_t batch_exist_key_fails = batch_exist_key_failures_.value();
    int64_t batch_exist_key_partial_successes =
        batch_exist_key_partial_successes_.value();
    int64_t batch_exist_key_items = batch_exist_key_items_.value();
    int64_t batch_exist_key_failed_items =
        batch_exist_key_failed_items_.value();
    int64_t batch_query_ip_requests = batch_query_ip_requests_.value();
    int64_t batch_query_ip_fails = batch_query_ip_failures_.value();
    int64_t batch_query_ip_partial_successes =
        batch_query_ip_partial_successes_.value();
    int64_t batch_query_ip_items = batch_query_ip_items_.value();
    int64_t batch_query_ip_failed_items = batch_query_ip_failed_items_.value();
    int64_t batch_replica_clear_requests =
        batch_replica_clear_requests_.value();
    int64_t batch_replica_clear_fails = batch_replica_clear_failures_.value();
    int64_t batch_replica_clear_partial_successes =
        batch_replica_clear_partial_successes_.value();
    int64_t batch_replica_clear_items = batch_replica_clear_items_.value();
    int64_t batch_replica_clear_failed_items =
        batch_replica_clear_failed_items_.value();

    // Eviction counters
    // Total counters
    int64_t eviction_success = eviction_success_.value();
    int64_t eviction_attempts = eviction_attempts_.value();
    int64_t evicted_key_count = evicted_key_count_.value();
    int64_t evicted_size = evicted_size_.value();
    // Mem eviction counters
    int64_t mem_eviction_success = mem_eviction_success_.value();
    int64_t mem_eviction_attempts = mem_eviction_attempts_.value();
    int64_t mem_evicted_key_count = mem_evicted_key_count_.value();
    int64_t mem_evicted_size = mem_evicted_size_.value();
    // NoF eviction counters
    int64_t nof_eviction_success = nof_eviction_success_.value();
    int64_t nof_eviction_attempts = nof_eviction_attempts_.value();
    int64_t nof_evicted_key_count = nof_evicted_key_count_.value();
    int64_t nof_evicted_size = nof_evicted_size_.value();

    // Ping counters
    int64_t ping = ping_requests_.value();
    int64_t ping_fails = ping_failures_.value();

    // Discard counters
    int64_t put_start_discard_cnt = put_start_discard_cnt_.value();
    int64_t put_start_release_cnt = put_start_release_cnt_.value();
    int64_t put_start_discarded_staging_size =
        put_start_discarded_staging_size_.value();

    SummaryCounters current_counters;
    current_counters.exist_keys = exist_keys;
    current_counters.exist_key_fails = exist_key_fails;
    current_counters.put_starts = put_starts;
    current_counters.put_start_fails = put_start_fails;
    current_counters.put_start_alloc_fails = put_start_alloc_fails;
    current_counters.put_start_partial_allocs = put_start_partial_allocs;
    current_counters.put_ends = put_ends;
    current_counters.put_end_fails = put_end_fails;
    current_counters.put_revoke_requests = put_revoke_requests;
    current_counters.put_revoke_fails = put_revoke_fails;
    current_counters.get_replicas = get_replicas;
    current_counters.get_replica_fails = get_replica_fails;
    current_counters.removes = removes;
    current_counters.remove_fails = remove_fails;
    current_counters.remove_all = remove_all;
    current_counters.remove_all_fails = remove_all_fails;
    current_counters.create_move_tasks = create_move_tasks;
    current_counters.create_move_task_fails = create_move_task_fails;
    current_counters.create_copy_tasks = create_copy_tasks;
    current_counters.create_copy_task_fails = create_copy_task_fails;
    current_counters.query_tasks = query_tasks;
    current_counters.query_task_fails = query_task_fails;
    current_counters.fetch_tasks = fetch_tasks;
    current_counters.fetch_task_fails = fetch_task_fails;
    current_counters.copy_starts = copy_starts;
    current_counters.copy_start_fails = copy_start_fails;
    current_counters.copy_ends = copy_ends;
    current_counters.copy_end_fails = copy_end_fails;
    current_counters.copy_revokes = copy_revokes;
    current_counters.copy_revoke_fails = copy_revoke_fails;
    current_counters.move_starts = move_starts;
    current_counters.move_start_fails = move_start_fails;
    current_counters.move_ends = move_ends;
    current_counters.move_end_fails = move_end_fails;
    current_counters.move_revokes = move_revokes;
    current_counters.move_revoke_fails = move_revoke_fails;
    current_counters.evict_disk_replicas = evict_disk_replicas;
    current_counters.evict_disk_replica_fails = evict_disk_replica_fails;
    current_counters.batch_put_start_requests = batch_put_start_requests;
    current_counters.batch_put_start_fails = batch_put_start_fails;
    current_counters.batch_put_start_partial_successes =
        batch_put_start_partial_successes;
    current_counters.batch_put_start_items = batch_put_start_items;
    current_counters.batch_put_start_failed_items =
        batch_put_start_failed_items;
    current_counters.batch_put_end_requests = batch_put_end_requests;
    current_counters.batch_put_end_fails = batch_put_end_fails;
    current_counters.batch_put_end_partial_successes =
        batch_put_end_partial_successes;
    current_counters.batch_put_end_items = batch_put_end_items;
    current_counters.batch_put_end_failed_items = batch_put_end_failed_items;
    current_counters.batch_put_revoke_requests = batch_put_revoke_requests;
    current_counters.batch_put_revoke_fails = batch_put_revoke_fails;
    current_counters.batch_put_revoke_partial_successes =
        batch_put_revoke_partial_successes;
    current_counters.batch_put_revoke_items = batch_put_revoke_items;
    current_counters.batch_put_revoke_failed_items =
        batch_put_revoke_failed_items;
    current_counters.batch_get_replica_list_requests =
        batch_get_replica_list_requests;
    current_counters.batch_get_replica_list_fails =
        batch_get_replica_list_fails;
    current_counters.batch_get_replica_list_partial_successes =
        batch_get_replica_list_partial_successes;
    current_counters.batch_get_replica_list_items =
        batch_get_replica_list_items;
    current_counters.batch_get_replica_list_failed_items =
        batch_get_replica_list_failed_items;
    current_counters.batch_exist_key_requests = batch_exist_key_requests;
    current_counters.batch_exist_key_fails = batch_exist_key_fails;
    current_counters.batch_exist_key_partial_successes =
        batch_exist_key_partial_successes;
    current_counters.batch_exist_key_items = batch_exist_key_items;
    current_counters.batch_exist_key_failed_items =
        batch_exist_key_failed_items;
    current_counters.batch_query_ip_requests = batch_query_ip_requests;
    current_counters.batch_query_ip_fails = batch_query_ip_fails;
    current_counters.batch_query_ip_partial_successes =
        batch_query_ip_partial_successes;
    current_counters.batch_query_ip_items = batch_query_ip_items;
    current_counters.batch_query_ip_failed_items = batch_query_ip_failed_items;
    current_counters.batch_replica_clear_requests =
        batch_replica_clear_requests;
    current_counters.batch_replica_clear_fails = batch_replica_clear_fails;
    current_counters.batch_replica_clear_partial_successes =
        batch_replica_clear_partial_successes;
    current_counters.batch_replica_clear_items = batch_replica_clear_items;
    current_counters.batch_replica_clear_failed_items =
        batch_replica_clear_failed_items;
    current_counters.eviction_success = eviction_success;
    current_counters.eviction_attempts = eviction_attempts;
    current_counters.evicted_key_count = evicted_key_count;
    current_counters.evicted_size = evicted_size;
    current_counters.mem_eviction_success = mem_eviction_success;
    current_counters.mem_eviction_attempts = mem_eviction_attempts;
    current_counters.mem_evicted_key_count = mem_evicted_key_count;
    current_counters.mem_evicted_size = mem_evicted_size;
    current_counters.nof_eviction_success = nof_eviction_success;
    current_counters.nof_eviction_attempts = nof_eviction_attempts;
    current_counters.nof_evicted_key_count = nof_evicted_key_count;
    current_counters.nof_evicted_size = nof_evicted_size;
    current_counters.ping = ping;
    current_counters.ping_fails = ping_fails;
    current_counters.mark_task_to_complete_requests =
        mark_task_to_complete_requests_.value();
    current_counters.mark_task_to_complete_fails =
        mark_task_to_complete_failures_.value();

    SummaryCounters previous_counters = current_counters;
    bool has_previous_summary = false;
    double elapsed_seconds = 0.0;
    const auto now = std::chrono::steady_clock::now();
    {
        std::lock_guard<std::mutex> lock(summary_snapshot_mutex_);
        has_previous_summary = summary_snapshot_.initialized;
        if (has_previous_summary) {
            previous_counters = summary_snapshot_.counters;
            elapsed_seconds =
                std::chrono::duration<double>(now - summary_snapshot_.timestamp)
                    .count();
        }
        if (update_summary_snapshot) {
            summary_snapshot_.initialized = true;
            summary_snapshot_.timestamp = now;
            summary_snapshot_.counters = current_counters;
        }
    }

    auto delta = [&](int64_t SummaryCounters::* field) {
        if (!has_previous_summary) {
            return int64_t{0};
        }
        int64_t value = current_counters.*field - previous_counters.*field;
        return value > 0 ? value : int64_t{0};
    };
    auto rate = [&](int64_t value) {
        if (elapsed_seconds <= 0.0) {
            return 0.0;
        }
        return static_cast<double>(value) / elapsed_seconds;
    };
    auto format_rate_value = [&](int64_t value) {
        std::ostringstream rate_stream;
        rate_stream << std::fixed << std::setprecision(2) << rate(value);
        return rate_stream.str();
    };
    auto format_rate_pair = [&](int64_t success, int64_t total) {
        return format_rate_value(success) + "/" + format_rate_value(total);
    };
    auto format_rate_triple = [&](int64_t success, int64_t partial_success,
                                  int64_t total) {
        return format_rate_value(success) + "/" +
               format_rate_value(partial_success) + "/" +
               format_rate_value(total);
    };

    // --- Format the summary string ---
    ss << "Mem Storage: " << byte_size_to_string(mem_allocated) << " / "
       << byte_size_to_string(mem_capacity);
    if (mem_capacity > 0) {
        ss << " (" << std::fixed << std::setprecision(1)
           << ((double)mem_allocated / (double)mem_capacity * 100.0) << "%)";
    }
    int64_t file_display_capacity = get_total_file_capacity();
    ss << " | NVMe-oF SSD: " << byte_size_to_string(nof_allocated) << " / "
       << byte_size_to_string(nof_capacity);
    if (nof_capacity > 0) {
        ss << " (" << std::fixed << std::setprecision(1)
           << ((double)nof_allocated / (double)nof_capacity * 100.0) << "%)";
    }
    ss << " | SSD Storage: " << byte_size_to_string(file_allocated) << " / "
       << byte_size_to_string(file_display_capacity);
    ss << " | Keys: " << keys << " (soft-pinned: " << soft_pin_keys << ")";
    ss << " | Clients: " << active_clients;

    // Request summary - rate per second of the last window
    ss << " | Requests (Success/Total per sec): ";
    ss << "PutStart="
       << format_rate_pair(delta(&SummaryCounters::put_starts) -
                               delta(&SummaryCounters::put_start_fails),
                           delta(&SummaryCounters::put_starts))
       << ", ";
    ss << "PutEnd="
       << format_rate_pair(delta(&SummaryCounters::put_ends) -
                               delta(&SummaryCounters::put_end_fails),
                           delta(&SummaryCounters::put_ends))
       << ", ";
    ss << "PutRevoke="
       << format_rate_pair(delta(&SummaryCounters::put_revoke_requests) -
                               delta(&SummaryCounters::put_revoke_fails),
                           delta(&SummaryCounters::put_revoke_requests))
       << ", ";
    ss << "Get="
       << format_rate_pair(delta(&SummaryCounters::get_replicas) -
                               delta(&SummaryCounters::get_replica_fails),
                           delta(&SummaryCounters::get_replicas))
       << ", ";
    ss << "Exist="
       << format_rate_pair(delta(&SummaryCounters::exist_keys) -
                               delta(&SummaryCounters::exist_key_fails),
                           delta(&SummaryCounters::exist_keys))
       << ", ";
    ss << "Del="
       << format_rate_pair(delta(&SummaryCounters::removes) -
                               delta(&SummaryCounters::remove_fails),
                           delta(&SummaryCounters::removes))
       << ", ";
    ss << "DelAll="
       << format_rate_pair(delta(&SummaryCounters::remove_all) -
                               delta(&SummaryCounters::remove_all_fails),
                           delta(&SummaryCounters::remove_all))
       << ", ";
    ss << "Ping="
       << format_rate_pair(delta(&SummaryCounters::ping) -
                               delta(&SummaryCounters::ping_fails),
                           delta(&SummaryCounters::ping))
       << ", ";
    ss << "CopyStart="
       << format_rate_pair(delta(&SummaryCounters::copy_starts) -
                               delta(&SummaryCounters::copy_start_fails),
                           delta(&SummaryCounters::copy_starts))
       << ", ";
    ss << "CopyEnd="
       << format_rate_pair(delta(&SummaryCounters::copy_ends) -
                               delta(&SummaryCounters::copy_end_fails),
                           delta(&SummaryCounters::copy_ends))
       << ", ";
    ss << "CopyRevoke="
       << format_rate_pair(delta(&SummaryCounters::copy_revokes) -
                               delta(&SummaryCounters::copy_revoke_fails),
                           delta(&SummaryCounters::copy_revokes))
       << ", ";
    ss << "MoveStart="
       << format_rate_pair(delta(&SummaryCounters::move_starts) -
                               delta(&SummaryCounters::move_start_fails),
                           delta(&SummaryCounters::move_starts))
       << ", ";
    ss << "MoveEnd="
       << format_rate_pair(delta(&SummaryCounters::move_ends) -
                               delta(&SummaryCounters::move_end_fails),
                           delta(&SummaryCounters::move_ends))
       << ", ";
    ss << "MoveRevoke="
       << format_rate_pair(delta(&SummaryCounters::move_revokes) -
                               delta(&SummaryCounters::move_revoke_fails),
                           delta(&SummaryCounters::move_revokes))
       << ", ";
    ss << "EvictDiskReplica="
       << format_rate_pair(
              delta(&SummaryCounters::evict_disk_replicas) -
                  delta(&SummaryCounters::evict_disk_replica_fails),
              delta(&SummaryCounters::evict_disk_replicas));

    // Batch request summary
    ss << " | Batch Requests "
          "(per sec, Req=Success/PartialSuccess/Total, "
          "Item=Success/Total): ";
    ss << "PutStart:(Req="
       << format_rate_triple(
              delta(&SummaryCounters::batch_put_start_requests) -
                  delta(&SummaryCounters::batch_put_start_fails) -
                  delta(&SummaryCounters::batch_put_start_partial_successes),
              delta(&SummaryCounters::batch_put_start_partial_successes),
              delta(&SummaryCounters::batch_put_start_requests))
       << ", Item="
       << format_rate_pair(
              delta(&SummaryCounters::batch_put_start_items) -
                  delta(&SummaryCounters::batch_put_start_failed_items),
              delta(&SummaryCounters::batch_put_start_items))
       << "), ";
    ss << "PutEnd:(Req="
       << format_rate_triple(
              delta(&SummaryCounters::batch_put_end_requests) -
                  delta(&SummaryCounters::batch_put_end_fails) -
                  delta(&SummaryCounters::batch_put_end_partial_successes),
              delta(&SummaryCounters::batch_put_end_partial_successes),
              delta(&SummaryCounters::batch_put_end_requests))
       << ", Item="
       << format_rate_pair(
              delta(&SummaryCounters::batch_put_end_items) -
                  delta(&SummaryCounters::batch_put_end_failed_items),
              delta(&SummaryCounters::batch_put_end_items))
       << "), ";
    ss << "PutRevoke:(Req="
       << format_rate_triple(
              delta(&SummaryCounters::batch_put_revoke_requests) -
                  delta(&SummaryCounters::batch_put_revoke_fails) -
                  delta(&SummaryCounters::batch_put_revoke_partial_successes),
              delta(&SummaryCounters::batch_put_revoke_partial_successes),
              delta(&SummaryCounters::batch_put_revoke_requests))
       << ", Item="
       << format_rate_pair(
              delta(&SummaryCounters::batch_put_revoke_items) -
                  delta(&SummaryCounters::batch_put_revoke_failed_items),
              delta(&SummaryCounters::batch_put_revoke_items))
       << "), ";
    ss << "Get:(Req="
       << format_rate_triple(
              delta(&SummaryCounters::batch_get_replica_list_requests) -
                  delta(&SummaryCounters::batch_get_replica_list_fails) -
                  delta(&SummaryCounters::
                            batch_get_replica_list_partial_successes),
              delta(&SummaryCounters::batch_get_replica_list_partial_successes),
              delta(&SummaryCounters::batch_get_replica_list_requests))
       << ", Item="
       << format_rate_pair(
              delta(&SummaryCounters::batch_get_replica_list_items) -
                  delta(&SummaryCounters::batch_get_replica_list_failed_items),
              delta(&SummaryCounters::batch_get_replica_list_items))
       << "), ";
    ss << "ExistKey:(Req="
       << format_rate_triple(
              delta(&SummaryCounters::batch_exist_key_requests) -
                  delta(&SummaryCounters::batch_exist_key_fails) -
                  delta(&SummaryCounters::batch_exist_key_partial_successes),
              delta(&SummaryCounters::batch_exist_key_partial_successes),
              delta(&SummaryCounters::batch_exist_key_requests))
       << ", Item="
       << format_rate_pair(
              delta(&SummaryCounters::batch_exist_key_items) -
                  delta(&SummaryCounters::batch_exist_key_failed_items),
              delta(&SummaryCounters::batch_exist_key_items))
       << "), ";
    ss << "QueryIp:(Req="
       << format_rate_triple(
              delta(&SummaryCounters::batch_query_ip_requests) -
                  delta(&SummaryCounters::batch_query_ip_fails) -
                  delta(&SummaryCounters::batch_query_ip_partial_successes),
              delta(&SummaryCounters::batch_query_ip_partial_successes),
              delta(&SummaryCounters::batch_query_ip_requests))
       << ", Item="
       << format_rate_pair(
              delta(&SummaryCounters::batch_query_ip_items) -
                  delta(&SummaryCounters::batch_query_ip_failed_items),
              delta(&SummaryCounters::batch_query_ip_items))
       << "), ";
    ss << "Clear:(Req="
       << format_rate_triple(
              delta(&SummaryCounters::batch_replica_clear_requests) -
                  delta(&SummaryCounters::batch_replica_clear_fails) -
                  delta(
                      &SummaryCounters::batch_replica_clear_partial_successes),
              delta(&SummaryCounters::batch_replica_clear_partial_successes),
              delta(&SummaryCounters::batch_replica_clear_requests))
       << ", Item="
       << format_rate_pair(
              delta(&SummaryCounters::batch_replica_clear_items) -
                  delta(&SummaryCounters::batch_replica_clear_failed_items),
              delta(&SummaryCounters::batch_replica_clear_items))
       << "), ";

    ss << "CreateMoveTask:(Req="
       << format_rate_pair(delta(&SummaryCounters::create_move_tasks) -
                               delta(&SummaryCounters::create_move_task_fails),
                           delta(&SummaryCounters::create_move_tasks))
       << "), ";
    ss << "CreateCopyTask:(Req="
       << format_rate_pair(delta(&SummaryCounters::create_copy_tasks) -
                               delta(&SummaryCounters::create_copy_task_fails),
                           delta(&SummaryCounters::create_copy_tasks))
       << "), ";
    ss << "QueryTask:(Req="
       << format_rate_pair(delta(&SummaryCounters::query_tasks) -
                               delta(&SummaryCounters::query_task_fails),
                           delta(&SummaryCounters::query_tasks))
       << "), ";
    ss << "FetchTasks:(Req="
       << format_rate_pair(delta(&SummaryCounters::fetch_tasks) -
                               delta(&SummaryCounters::fetch_task_fails),
                           delta(&SummaryCounters::fetch_tasks))
       << "), ";
    ss << "MarkTaskToComplete:(Req="
       << format_rate_pair(
              delta(&SummaryCounters::mark_task_to_complete_requests) -
                  delta(&SummaryCounters::mark_task_to_complete_fails),
              delta(&SummaryCounters::mark_task_to_complete_requests))
       << ")";
    // Eviction counters are cumulative. Request counters above are reported as
    // window rates, but eviction totals are used to track long-running pressure
    // and should not reset after each admin metrics snapshot.
    ss << " | Eviction: "
       << "Success/Attempts=" << eviction_success << "/" << eviction_attempts
       << ", "
       << "AllocFail=" << delta(&SummaryCounters::put_start_alloc_fails) << ", "
       << "PartialAlloc=" << delta(&SummaryCounters::put_start_partial_allocs)
       << ", "
       << "keys=" << evicted_key_count << ", "
       << "size=" << byte_size_to_string(evicted_size);
    // mem eviction
    ss << " | Mem Eviction: "
       << "Success/Attempts=" << mem_eviction_success << "/"
       << mem_eviction_attempts << ", "
       << "keys=" << mem_evicted_key_count << ", "
       << "size=" << byte_size_to_string(mem_evicted_size);
    // nof eviction
    ss << " | NoF Eviction: "
       << "Success/Attempts=" << nof_eviction_success << "/"
       << nof_eviction_attempts << ", "
       << "keys=" << nof_evicted_key_count << ", "
       << "size=" << byte_size_to_string(nof_evicted_size);

    // Discard summary
    ss << " | Discard: "
       << "Released/Total=" << put_start_release_cnt << "/"
       << put_start_discard_cnt << ", StagingSize="
       << byte_size_to_string(put_start_discarded_staging_size);

    // Promotion-on-hit summary (counters are cumulative, not deltas; the
    // gauge is current-state).
    ss << " | Promotion: "
       << "in_flight=" << promotion_in_flight_metric_.value() << ", "
       << "admitted=" << promotion_admitted_.value() << ", "
       << "completed=" << promotion_completed_.value() << ", "
       << "failed=" << promotion_failed_.value() << ", "
       << "cancelled=" << promotion_cancelled_.value() << ", "
       << "expired=" << promotion_expired_.value() << ", "
       << "bytes=" << byte_size_to_string(promotion_completed_bytes_.value())
       << ", "
       << "rejected(freq/wm/cap)=" << promotion_rejected_frequency_.value()
       << "/" << promotion_rejected_watermark_.value() << "/"
       << promotion_rejected_cap_.value();

    // Snapshot summary
    ss << " | Snapshots: "
       << "Success=" << snapshot_success_.value() << ", "
       << "Fail=" << snapshot_fail_.value();

    return ss.str();
}

}  // namespace mooncake
