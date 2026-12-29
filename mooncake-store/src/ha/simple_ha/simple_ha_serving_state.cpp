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

// Simple HA drain of the serving state into plain records (design note 04).
//
// A MasterService member kept out of master_service.cpp. A promotion uses it
// to discard serving state a request left on the standby; the move-drain and
// the promotion themselves move records through the hot store
// (simple_ha_hot_standby.cpp). The caller holds simple_ha_state_mutex_,
// client_mutex_ and snapshot_mutex_ exclusively with the serve gate closed,
// so no RPC handler or background thread mutates the serving state meanwhile.

#include <glog/logging.h>

#include "master_service.h"
#include "task_manager.h"

namespace mooncake {

using ha::simple_ha::LocalCheckpoint;
using ha::simple_ha::SegmentKind;
using ha::simple_ha::SimpleHADrainStats;

SimpleHADrainStats MasterService::DrainSimpleHAServingStateLocked(
    LocalCheckpoint& checkpoint) {
    NoteServingStateReplaced();
    SimpleHADrainStats stats;

    // Objects, one shard at a time. Each record is copied into the local
    // checkpoint and its serving object erased before the next one, so the
    // peak is ~1x of the metadata plus one object.
    for (size_t shard_idx = 0; shard_idx < kNumShards; ++shard_idx) {
        MetadataShardAccessorRW shard(this, shard_idx);
        for (auto& [tenant_id, tenant_state] : shard->tenants) {
            while (!tenant_state.promotion_tasks.empty()) {
                const std::string key =
                    tenant_state.promotion_tasks.begin()->first;
                ErasePromotionTaskIfPresent(tenant_state, key);
            }
            auto& objects = tenant_state.metadata;
            for (auto it = objects.begin(); it != objects.end();) {
                checkpoint.UpsertObject(BuildSimpleHAObjectRecord(
                    tenant_id, it->first, it->second));
                FreeDfsReplicas(it->first, it->second.GetAllReplicas());
                AccountCacheTotalRemoval(it->second);
                it = objects.erase(it);
                ++stats.objects;
            }
        }
        // The remaining per-key state (processing keys, replication / offload
        // tasks, group members) belonged to the moved objects.
        shard->tenants.clear();
        shard->disk_object_count = 0;
    }
    soft_pin_deadline_index_.Clear();
    {
        std::unique_lock<std::shared_mutex> lock(group_routing_mutex_);
        object_group_ids_.clear();
        groups_needing_lease_refresh_.clear();
    }
    {
        std::lock_guard lock(discarded_replicas_mutex_);
        discarded_replicas_.clear();
    }
    ClearCandidatesForReload();
    // Client tasks refer to replicas and segments that are gone.
    TaskManagerSerializer(&task_manager_).Reset();

    // Segments. Every replica buffer was released above, so the allocators
    // are idle when the segments are unmounted.
    {
        ScopedSegmentAccess segment_access =
            segment_manager_.getSegmentAccess();
        std::vector<std::pair<Segment, UUID>> segments;
        segment_access.GetAllSegments(segments);
        for (const auto& [segment, client_id] : segments) {
            size_t capacity = 0;
            if (segment_access.PrepareUnmountSegment(segment.id, capacity) !=
                ErrorCode::OK) {
                // Already unmounting (its cleanup runs on the eviction
                // thread): not part of the serving state. This term will not
                // commit it, so take it out of the segment manager here.
                segment_access.CommitUnmountSegment(segment.id, client_id,
                                                    segment.size);
                continue;
            }
            checkpoint.UpsertSegment(MakeSimpleHASegmentRecord(
                segment, client_id, SegmentKind::kMemory));
            segment_access.CommitUnmountSegment(segment.id, client_id,
                                                capacity);
            ++stats.memory_segments;
        }
    }
    {
        std::vector<MountedNoFSegmentSnapshot> segments;
        nof_segment_manager_.GetMountedSegmentsSnapshot(segments);
        ScopedNoFSegmentAccess segment_access =
            nof_segment_manager_.getNoFSegmentAccess();
        for (const auto& mounted : segments) {
            size_t capacity = 0;
            if (segment_access.PrepareUnmountSegment(
                    mounted.segment.id, capacity) != ErrorCode::OK) {
                continue;
            }
            checkpoint.UpsertSegment(
                MakeSimpleHASegmentRecord(mounted.segment, mounted.client_id));
            segment_access.CommitUnmountSegment(mounted.segment.id,
                                                mounted.client_id, capacity);
            ++stats.nof_segments;
        }
    }
    for (const auto& [client_id, client] :
         local_ssd_manager_.ExportPersistedState()) {
        checkpoint.UpsertSegment(MakeSimpleHALocalDiskRecord(
            client_id, client.total_capacity_bytes, client.enable_offloading));
        const auto capacity = local_ssd_manager_.UnregisterClient(client_id);
        if (capacity && *capacity > 0) {
            MasterMetricManager::instance().dec_total_file_capacity(*capacity);
        }
        ++stats.local_disk_segments;
    }
    graceful_unmount_scheduler_.RemoveIf(
        [](const GracefulUnmountDeadlineRecord&) { return true; });

    // A standby has no clients. Clients find the next leader through their
    // existing retry path and remount there.
    ok_client_.clear();
    simple_ha_pending_remount_clients_.clear();
    client_host_id_.clear();
    MasterMetricManager::instance().set_active_clients(0);

    if (enable_multi_tenants_) {
        try {
            RebuildTenantQuotaUsageFromMetadata();
        } catch (const std::exception& e) {
            LOG(ERROR) << "simple_ha: failed to reset tenant quota usage "
                          "after move-drain: "
                       << e.what();
        }
    }
    return stats;
}

}  // namespace mooncake
