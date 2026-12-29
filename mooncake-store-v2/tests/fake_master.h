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

// A stand-in for today's master, for the 2.0 tests: a coro_rpc server with
// the same service class as the client's stubs (legacy_master/wire.h), so the
// calls travel the real wire format. State is kept the way 1.x's master does
// for what the real client relies on: segments per client, NEED_REMOUNT for
// an unknown client, SEGMENT_ALREADY_EXISTS for a segment mounted again;
// for the disk tier, a LOCAL_DISK registration per client, an offload task
// queued for the owner of a memory replica's segment at PutEnd, and disk
// replicas added by NotifyOffloadSuccess and dropped by eviction notices.
// Cross-host replicas (mooncake-2.0/cross-host-replica.md 4.1), as 1.x's
// master since 27c6b864: a second memory replica on `second_on`, committed
// or freed by PutEnd's replica_outcome under the master's rules, and the
// owners' heartbeats with the replica lists. Erasure coding
// (erasure-coding.md 15.7), with `ec_rpcs`: EcHeartbeat keeps each client's
// buckets as its events and full reports say, hands out the tasks queued
// for it, and records what it was sent; EcStripeIdle answers as set; and
// BatchGetReplicaListEc (5.1) answers BatchGetReplicaList's lists with each
// LOCAL_DISK replica's location (as its owner registered it, or as set) and
// the stripe set for its bucket, members and peers as the master gives them
// (15.4 D0). Rebuilds (15.8): EcHeartbeat tells each client the degraded
// stripes set for it, and ReplaceLocalDisk moves a key's LOCAL_DISK replica
// to the caller as 1.x's master is to (G7), or answers as set, recording
// every call.
#pragma once

#include <atomic>
#include <condition_variable>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "legacy_master/wire.h"

namespace mooncake::v2::testing {

namespace lm = legacy_master;

class FakeMaster : public WrappedMasterService::Backend {
   public:
    FakeMaster() : service_(this) {}
    ~FakeMaster() override { Stop(); }

    // On a free port, or `port` (a restart at the same address); see
    // address().
    bool Start(unsigned short port = 0, size_t threads = 1) {
        server_ = std::make_unique<coro_rpc::coro_rpc_server>(threads, port);
        server_
            ->register_handler<&WrappedMasterService::MountSegment,
                               &WrappedMasterService::ReMountSegment,
                               &WrappedMasterService::UnmountSegment,
                               &WrappedMasterService::GracefulUnmountSegment,
                               &WrappedMasterService::Ping,
                               &WrappedMasterService::QuerySegmentStatusById,
                               &WrappedMasterService::BatchPutStart,
                               &WrappedMasterService::BatchPutEnd,
                               &WrappedMasterService::BatchPutRevoke,
                               &WrappedMasterService::BatchGetReplicaList,
                               &WrappedMasterService::ExistKey,
                               &WrappedMasterService::BatchExistKey,
                               &WrappedMasterService::RemoveAll,
                               &WrappedMasterService::MountLocalDiskSegment,
                               &WrappedMasterService::UnmountLocalDiskSegment,
                               &WrappedMasterService::OffloadObjectHeartbeat,
                               &WrappedMasterService::PollRemoveAll,
                               &WrappedMasterService::ReportSsdCapacity,
                               &WrappedMasterService::NotifyOffloadSuccess,
                               &WrappedMasterService::BatchEvictDiskReplica,
                               &WrappedMasterService::PromotionObjectHeartbeat,
                               &WrappedMasterService::PromotionAllocStart,
                               &WrappedMasterService::NotifyPromotionSuccess,
                               &WrappedMasterService::NotifyPromotionFailure>(
                &service_);
        // A master of before 2026-11 does not have it.
        if (evict_if_idle) {
            server_->register_handler<
                &WrappedMasterService::BatchEvictDiskReplicaIfIdle>(&service_);
        }
        // Batched promotion RPCs.
        if (batch_promotion_rpc) {
            server_->register_handler<
                &WrappedMasterService::BatchPromotionAllocStart,
                &WrappedMasterService::BatchNotifyPromotionSuccess,
                &WrappedMasterService::BatchNotifyPromotionFailure>(&service_);
        }
        // Nor one of before erasure coding.
        if (ec_rpcs) {
            server_->register_handler<&WrappedMasterService::EcHeartbeat,
                                      &WrappedMasterService::EcStripeIdle>(
                &service_);
            if (ec_get_rpc) {
                server_->register_handler<
                    &WrappedMasterService::BatchGetReplicaListEc>(&service_);
            }
            if (ec_replace_rpc) {
                server_
                    ->register_handler<&WrappedMasterService::ReplaceLocalDisk>(
                        &service_);
            }
        }
        auto started = server_->async_start();
        if (started.hasResult()) return false;
        return true;
    }
    void Stop() {
        frozen = false;
        if (server_) {
            server_->stop();
            server_.reset();
        }
    }
    std::string address() const {
        return "127.0.0.1:" + std::to_string(server_->port());
    }

    struct Call {
        std::string name;
        lm::Uuid client_id{0, 0};
        std::vector<lm::Segment> segments{};
        lm::Uuid segment_id{0, 0};
        uint64_t grace_ms = 0;
        std::string key{};
    };

    // ------------------------------------------------- what it answers
    tl::expected<void, ErrorCode> MountSegment(
        const lm::Segment& segment, const lm::Uuid& client_id) override {
        std::lock_guard lock(mutex_);
        Record({.name = "MountSegment",
                .client_id = client_id,
                .segments = {segment}});
        if (mount_error != ErrorCode::OK) {
            return tl::make_unexpected(mount_error.load());
        }
        known_clients_.insert(client_id);
        auto [it, inserted] = segments_.emplace(segment.id, segment);
        owner_[segment.id] =
            owner_.count(segment.id) ? owner_[segment.id] : client_id;
        if (!inserted) {
            return tl::make_unexpected(ErrorCode::SEGMENT_ALREADY_EXISTS);
        }
        return {};
    }
    tl::expected<void, ErrorCode> ReMountSegment(
        const std::vector<lm::Segment>& segments,
        const lm::Uuid& client_id) override {
        std::lock_guard lock(mutex_);
        Record({.name = "ReMountSegment",
                .client_id = client_id,
                .segments = segments});
        known_clients_.insert(client_id);
        for (const auto& s : segments) {
            segments_[s.id] = s;
            owner_[s.id] = client_id;
        }
        return {};
    }
    tl::expected<void, ErrorCode> UnmountSegment(
        const lm::Uuid& segment_id, const lm::Uuid& client_id) override {
        std::lock_guard lock(mutex_);
        Record({.name = "UnmountSegment",
                .client_id = client_id,
                .segment_id = segment_id});
        if (!segments_.erase(segment_id)) {
            return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
        }
        owner_.erase(segment_id);
        return {};
    }
    tl::expected<void, ErrorCode> GracefulUnmountSegment(
        const lm::Uuid& segment_id, const lm::Uuid& client_id,
        uint64_t grace_period_ms) override {
        std::lock_guard lock(mutex_);
        Record({.name = "GracefulUnmountSegment",
                .client_id = client_id,
                .segment_id = segment_id,
                .grace_ms = grace_period_ms});
        if (!segments_.count(segment_id)) {
            return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
        }
        // The fake unmounts at once; status queries then find nothing.
        segments_.erase(segment_id);
        owner_.erase(segment_id);
        return {};
    }
    tl::expected<lm::PingResponse, ErrorCode> Ping(
        const lm::Uuid& client_id) override {
        Hold();
        std::lock_guard lock(mutex_);
        ++pings_;
        cv_.notify_all();
        if (ping_error != ErrorCode::OK) {
            return tl::make_unexpected(ping_error.load());
        }
        return lm::PingResponse{
            .view_version_id = 7,
            .client_status = known_clients_.count(client_id)
                                 ? lm::ClientStatus::OK
                                 : lm::ClientStatus::NEED_REMOUNT};
    }
    tl::expected<lm::SegmentStatus, ErrorCode> QuerySegmentStatusById(
        const lm::Uuid& segment_id) override {
        std::lock_guard lock(mutex_);
        Record({.name = "QuerySegmentStatusById", .segment_id = segment_id});
        if (!segments_.count(segment_id)) {
            return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
        }
        return lm::SegmentStatus::OK;
    }

    // ----------------------------------------------------- data plane
    // Allocates each replica at the next free address of a mounted
    // segment, round robin (or `allocate_on`); objects complete at
    // PutEnd, freed at PutRevoke.
    template <typename T>
    using R = WrappedMasterService::Results<T>;
    R<WrappedMasterService::ReplicaList> BatchPutStart(
        const lm::Uuid& client_id, const std::vector<std::string>& keys,
        const std::vector<uint64_t>& sizes, const lm::ReplicateConfig& config,
        const std::string& tenant_id) override {
        Hold();
        std::lock_guard lock(mutex_);
        Record({.name = "BatchPutStart", .client_id = client_id});
        last_config = config;
        last_tenant = tenant_id;
        R<WrappedMasterService::ReplicaList> out;
        for (size_t i = 0; i < keys.size(); ++i) {
            if (objects_.count(keys[i])) {
                out.push_back(
                    tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS));
                continue;
            }
            auto it = segments_.begin();
            if (allocate_on) {
                it = segments_.find(*allocate_on);
            } else if (!segments_.empty()) {
                std::advance(it, next_segment_++ % segments_.size());
            }
            if (it == segments_.end()) {
                out.push_back(
                    tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE));
                continue;
            }
            uint64_t& used = used_[it->first];
            if (used + sizes[i] > it->second.size) {
                out.push_back(
                    tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE));
                continue;
            }
            Object object;
            object.replica = lm::ReplicaDescriptor{
                .id = ++next_replica_,
                .descriptor_variant =
                    lm::MemoryDescriptor{
                        .buffer_descriptor = {.size_ = sizes[i],
                                              .buffer_address_ =
                                                  it->second.base + used,
                                              .protocol_ = it->second.protocol,
                                              .transport_endpoint_ =
                                                  it->second.te_endpoint}},
                .status = lm::ReplicaStatus::PROCESSING};
            used += sizes[i];
            object.segment = it->first;
            object.tenant = tenant_id;
            WrappedMasterService::ReplicaList list{object.replica};
            // As mem2_ssd2: a second one on another host, for a put of
            // one memory replica; none if it does not fit (one replica).
            auto second =
                second_on ? segments_.find(*second_on) : segments_.end();
            if (second != segments_.end() && second->first != it->first &&
                config.replica_num == 1 &&
                used_[second->first] + sizes[i] <= second->second.size) {
                uint64_t& used2 = used_[second->first];
                object.second = lm::ReplicaDescriptor{
                    .id = ++next_replica_,
                    .descriptor_variant =
                        lm::MemoryDescriptor{
                            .buffer_descriptor =
                                {.size_ = sizes[i],
                                 .buffer_address_ = second->second.base + used2,
                                 .protocol_ = second->second.protocol,
                                 .transport_endpoint_ =
                                     second->second.te_endpoint}},
                    .status = lm::ReplicaStatus::PROCESSING};
                used2 += sizes[i];
                object.second_segment = second->first;
                list.push_back(*object.second);
            }
            objects_[keys[i]] = object;
            out.push_back(std::move(list));
        }
        return out;
    }
    R<void> BatchPutEnd(const lm::Uuid& client_id,
                        const std::vector<lm::ObjectMeta>& metas,
                        lm::ReplicaType, const std::string&) override {
        std::lock_guard lock(mutex_);
        R<void> out;
        for (const auto& m : metas) {
            Record(
                {.name = "BatchPutEnd", .client_id = client_id, .key = m.key});
            auto it = objects_.find(m.key);
            if (it == objects_.end()) {
                out.push_back(tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
                continue;
            }
            if (put_end_error != ErrorCode::OK) {
                out.push_back(tl::make_unexpected(put_end_error.load()));
                continue;
            }
            Object& o = it->second;
            if (m.replica_outcome) {
                // As 1.x's master: the two sets are exactly the object's
                // PROCESSING memory replicas, the written ones not empty.
                last_outcome = *m.replica_outcome;
                const auto& outcome = *m.replica_outcome;
                std::set<uint64_t> processing{o.replica.id};
                if (o.second) processing.insert(o.second->id);
                std::set<uint64_t> ok(outcome.succeeded.begin(),
                                      outcome.succeeded.end());
                std::set<uint64_t> bad(outcome.failed.begin(),
                                       outcome.failed.end());
                bool valid = !o.complete && !ok.empty() &&
                             ok.size() == outcome.succeeded.size() &&
                             bad.size() == outcome.failed.size() &&
                             ok.size() + bad.size() == processing.size();
                for (uint64_t id : ok) valid = valid && processing.count(id);
                for (uint64_t id : bad) {
                    valid = valid && processing.count(id) && !ok.count(id);
                }
                if (!valid) {
                    out.push_back(
                        tl::make_unexpected(ErrorCode::INVALID_PARAMS));
                    continue;
                }
                if (o.second && bad.count(o.second->id)) o.second.reset();
                if (bad.count(o.replica.id)) {
                    // The first failed: the second is what is left.
                    o.replica = *o.second;
                    o.segment = o.second_segment;
                    o.second.reset();
                }
            }
            o.complete = true;
            o.replica.status = lm::ReplicaStatus::COMPLETE;
            if (o.second) o.second->status = lm::ReplicaStatus::COMPLETE;
            // As 1.x: the segment's owner offloads it, if its disk takes
            // offloads.
            if (auto owner = owner_.find(it->second.segment);
                owner != owner_.end()) {
                auto disk = disks_.find(owner->second);
                if (disk != disks_.end() && disk->second.offloading) {
                    offload_queue_[owner->second].push_back(
                        {.tenant_id = it->second.tenant,
                         .key = m.key,
                         .size = static_cast<int64_t>(
                             it->second.replica.memory()
                                 ->buffer_descriptor.size_)});
                }
            }
            out.push_back({});
        }
        return out;
    }
    R<void> BatchPutRevoke(const lm::Uuid& client_id,
                           const std::vector<std::string>& keys,
                           lm::ReplicaType, const std::string&) override {
        std::lock_guard lock(mutex_);
        R<void> out;
        for (const auto& k : keys) {
            Record(
                {.name = "BatchPutRevoke", .client_id = client_id, .key = k});
            objects_.erase(k);
            out.push_back({});
        }
        return out;
    }
    R<lm::GetReplicaListResponse> BatchGetReplicaList(
        const std::vector<std::string>& keys, const std::string&) override {
        Hold();
        std::lock_guard lock(mutex_);
        ++bgrl_calls_;
        return ListLocked(keys);
    }
    R<lm::GetReplicaListResponse> ListLocked(
        const std::vector<std::string>& keys) {
        R<lm::GetReplicaListResponse> out;
        for (const auto& k : keys) {
            auto it = objects_.find(k);
            if (it == objects_.end() || !it->second.complete) {
                out.push_back(tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
                continue;
            }
            lm::GetReplicaListResponse r{.replicas = {},
                                         .lease_ttl_ms = lease_ttl_ms.load(),
                                         .object_checksum = std::nullopt};
            for (const auto& b : it->second.before) r.replicas.push_back(b);
            if (it->second.has_memory) {
                r.replicas.push_back(it->second.replica);
                if (it->second.second) {
                    r.replicas.push_back(*it->second.second);
                }
            }
            if (it->second.disk) r.replicas.push_back(*it->second.disk);
            for (const auto& a : it->second.after) r.replicas.push_back(a);
            if (heartbeats) {
                std::vector<lm::ReplicaHeartbeat> beats;
                for (const auto& replica : r.replicas) {
                    const std::string at =
                        replica.memory()
                            ? replica.memory()
                                  ->buffer_descriptor.transport_endpoint_
                        : replica.local_disk()
                            ? replica.local_disk()->transport_endpoint
                            : std::string();
                    auto lost = heartbeat_lost_.find(at);
                    beats.push_back(
                        {.heartbeat_lost_ms =
                             lost == heartbeat_lost_.end() ? 0 : lost->second,
                         .host_id = ""});
                }
                r.replica_heartbeats = std::move(beats);
            }
            out.push_back(std::move(r));
        }
        return out;
    }
    lm::BatchGetReplicaListEcResponse BatchGetReplicaListEc(
        const std::vector<std::string>& keys, const std::string&) override {
        Hold();
        std::lock_guard lock(mutex_);
        ++bgrl_ec_calls_;
        lm::BatchGetReplicaListEcResponse response;
        response.replicas = ListLocked(keys);
        response.locations.resize(keys.size());
        std::map<uint64_t, uint32_t> stripe_at;
        std::map<std::string, uint32_t> peer_at;
        auto peer = [&](const std::string& endpoint) {
            auto [it, added] = peer_at.emplace(
                endpoint, static_cast<uint32_t>(response.peers.size()));
            if (added) response.peers.push_back(endpoint);
            return it->second;
        };
        for (size_t i = 0; i < keys.size(); ++i) {
            if (!response.replicas[i]) continue;
            const auto& replicas = response.replicas[i]->replicas;
            std::vector<lm::ReplicaLocation> locations(replicas.size());
            bool any = false;
            for (size_t r = 0; r < replicas.size(); ++r) {
                const auto* d = replicas[r].local_disk();
                if (!d) continue;
                const auto at = LocationLocked(keys[i], d->transport_endpoint);
                if (!at) continue;
                any = true;
                locations[r].bucket_id = at->first;
                locations[r].offset = at->second;
                // As the master in resync: no stripe told.
                if (!ec_views) continue;
                auto of =
                    ec_stripe_of_.find({d->transport_endpoint, at->first});
                if (of == ec_stripe_of_.end()) continue;
                auto [it, added] = stripe_at.emplace(
                    of->second, static_cast<uint32_t>(response.stripes.size()));
                if (added) {
                    lm::EcStripeView view;
                    for (const auto& m : ec_stripes_[of->second]) {
                        view.members.push_back({.peer_idx = peer(m.endpoint),
                                                .bucket_id = m.bucket_id,
                                                .offset = m.offset,
                                                .body_len = m.body_len,
                                                .seal_tag = m.seal_tag});
                    }
                    response.stripes.push_back(std::move(view));
                }
                locations[r].stripe_idx = it->second;
            }
            if (any) response.locations[i] = std::move(locations);
        }
        return response;
    }
    // A key's LOCAL_DISK replica at `endpoint`: where its value is, as set,
    // else as its owner registered it (NotifyOffloadSuccess).
    std::optional<std::pair<uint64_t, uint64_t>> LocationLocked(
        const std::string& key, const std::string& endpoint) {
        if (auto it = ec_location_.find({key, endpoint});
            it != ec_location_.end()) {
            return it->second;
        }
        auto meta = disk_meta_of_.find(key);
        if (meta == disk_meta_of_.end() ||
            meta->second.transport_endpoint != endpoint ||
            meta->second.bucket_id <= 0) {
            return std::nullopt;
        }
        return std::make_pair(static_cast<uint64_t>(meta->second.bucket_id),
                              static_cast<uint64_t>(meta->second.offset));
    }
    tl::expected<bool, ErrorCode> ExistKey(const std::string& key,
                                           const std::string&) override {
        std::lock_guard lock(mutex_);
        auto it = objects_.find(key);
        return it != objects_.end() && it->second.complete;
    }
    R<bool> BatchExistKey(const std::vector<std::string>& keys,
                          const std::string&) override {
        Hold();
        std::lock_guard lock(mutex_);
        R<bool> out;
        for (const auto& k : keys) {
            auto it = objects_.find(k);
            out.push_back(it != objects_.end() && it->second.complete);
        }
        return out;
    }
    long RemoveAll(bool, const std::string&) override {
        std::lock_guard lock(mutex_);
        const long n = static_cast<long>(objects_.size());
        objects_.clear();
        used_.clear();
        return n;
    }
    // ------------------------------------------------------- disk tier
    tl::expected<void, ErrorCode> MountLocalDiskSegment(
        const lm::Uuid& client_id, bool enable_offloading) override {
        std::lock_guard lock(mutex_);
        Record({.name = "MountLocalDiskSegment", .client_id = client_id});
        disks_[client_id].offloading = enable_offloading;
        return {};
    }
    tl::expected<void, ErrorCode> UnmountLocalDiskSegment(
        const lm::Uuid& client_id) override {
        std::lock_guard lock(mutex_);
        Record({.name = "UnmountLocalDiskSegment", .client_id = client_id});
        DropDiskLocked(client_id);
        return {};
    }
    tl::expected<std::vector<lm::OffloadTaskItem>, ErrorCode>
    OffloadObjectHeartbeat(const lm::Uuid& client_id,
                           bool enable_offloading) override {
        Hold();
        std::lock_guard lock(mutex_);
        Record({.name = "OffloadObjectHeartbeat", .client_id = client_id});
        auto disk = disks_.find(client_id);
        if (disk == disks_.end()) {
            return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
        }
        disk->second.offloading = enable_offloading;
        return std::exchange(offload_queue_[client_id], {});
    }
    tl::expected<bool, ErrorCode> PollRemoveAll(
        const lm::Uuid& client_id) override {
        std::lock_guard lock(mutex_);
        if (!disks_.count(client_id)) {
            return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
        }
        return remove_all_.erase(client_id) > 0;
    }
    tl::expected<void, ErrorCode> ReportSsdCapacity(const lm::Uuid& client_id,
                                                    int64_t bytes) override {
        std::lock_guard lock(mutex_);
        Record({.name = "ReportSsdCapacity", .client_id = client_id});
        auto disk = disks_.find(client_id);
        if (disk == disks_.end()) {
            return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
        }
        disk->second.capacity = bytes;
        return {};
    }
    tl::expected<void, ErrorCode> NotifyOffloadSuccess(
        const lm::Uuid& client_id,
        const std::vector<lm::OffloadTaskItem>& tasks,
        const std::vector<lm::StorageObjectMetadata>& metas) override {
        std::lock_guard lock(mutex_);
        Record({.name = "NotifyOffloadSuccess", .client_id = client_id});
        if (tasks.size() != metas.size()) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (!disks_.count(client_id)) {
            return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
        }
        for (size_t i = 0; i < tasks.size(); ++i) {
            notified_keys_.push_back(tasks[i].key);
            if (metas[i].data_size < 0) {
                ++nacks_;
                continue;
            }
            last_disk_meta = metas[i];
            disk_meta_of_[tasks[i].key] = metas[i];
            lm::ReplicaDescriptor disk{
                .id = ++next_replica_,
                .descriptor_variant =
                    lm::LocalDiskDescriptor{
                        .client_id = client_id,
                        .object_size =
                            static_cast<uint64_t>(metas[i].data_size),
                        .transport_endpoint = metas[i].transport_endpoint},
                .status = lm::ReplicaStatus::COMPLETE};
            auto it = objects_.find(tasks[i].key);
            if (it == objects_.end()) {
                // A rescan: the object comes back with its disk replica.
                Object object{.complete = true, .has_memory = false};
                object.tenant = tasks[i].tenant_id;
                object.disk = disk;
                objects_[tasks[i].key] = object;
            } else {
                it->second.disk = disk;
            }
        }
        return {};
    }
    R<void> BatchEvictDiskReplica(const lm::Uuid& client_id,
                                  const std::vector<std::string>& keys,
                                  const std::string&,
                                  lm::ReplicaType type) override {
        std::lock_guard lock(mutex_);
        Record({.name = "BatchEvictDiskReplica", .client_id = client_id});
        return EvictDiskLocked(keys, type);
    }
    R<void> EvictDiskLocked(const std::vector<std::string>& keys,
                            lm::ReplicaType type) {
        R<void> out;
        evicted_keys_.insert(evicted_keys_.end(), keys.begin(), keys.end());
        if (evict_error != ErrorCode::OK) {
            return R<void>(keys.size(),
                           tl::make_unexpected(evict_error.load()));
        }
        for (const auto& k : keys) {
            auto it = objects_.find(k);
            if (type != lm::ReplicaType::LOCAL_DISK || it == objects_.end() ||
                !it->second.disk) {
                out.push_back(tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
                continue;
            }
            it->second.disk.reset();
            if (!it->second.has_memory) objects_.erase(it);
            ++disk_evictions_;
            out.push_back({});
        }
        return out;
    }
    // As BatchEvictDiskReplica, a group at a time, but a group with a key of
    // keep_once is kept the first time it comes (whatever min_idle: this
    // master knows better), as read keep_idle_ms ago.
    lm::BatchEvictIfIdleResponse BatchEvictDiskReplicaIfIdle(
        const lm::Uuid& client_id, const std::vector<std::string>& keys,
        const std::vector<uint32_t>& group_sizes, uint64_t min_idle_ms,
        const std::string& tenant_id, lm::ReplicaType type) override {
        lm::BatchEvictIfIdleResponse response;
        response.kept_idle_ms.assign(group_sizes.size(), -1);
        if (keys.empty() && group_sizes.empty()) return response;  // a probe
        {
            std::lock_guard lock(mutex_);
            Record({.name = "BatchEvictDiskReplicaIfIdle",
                    .client_id = client_id});
            ++if_idle_calls_;
            last_min_idle_ms_ = min_idle_ms;
            asked_keys_.insert(asked_keys_.end(), keys.begin(), keys.end());
        }
        std::vector<std::string> evicted;
        std::vector<size_t> at;
        size_t first = 0;
        for (size_t g = 0; g < group_sizes.size(); ++g) {
            const size_t end = first + group_sizes[g];
            bool keep = false;
            {
                std::lock_guard lock(mutex_);
                for (size_t i = first; i < end; ++i) {
                    if (keep_once.erase(keys[i]) > 0) keep = true;
                }
                if (keep) ++if_idle_kept_groups_;
            }
            if (keep) {
                response.kept_idle_ms[g] = keep_idle_ms;
            } else {
                for (size_t i = first; i < end; ++i) {
                    evicted.push_back(keys[i]);
                    at.push_back(i);
                }
            }
            first = end;
        }
        (void)tenant_id;
        response.results.assign(keys.size(), ErrorCode::OK);
        R<void> results;
        {
            std::lock_guard lock(mutex_);
            results = EvictDiskLocked(evicted, type);
        }
        for (size_t j = 0; j < results.size(); ++j) {
            response.results[at[j]] =
                results[j] ? ErrorCode::OK : results[j].error();
        }
        return response;
    }
    // Set before Start: whether it has BatchEvictDiskReplicaIfIdle.
    bool evict_if_idle = true;
    // Keys whose group BatchEvictDiskReplicaIfIdle keeps, once.
    std::set<std::string> keep_once;
    int64_t keep_idle_ms = 1000;
    uint64_t if_idle_calls() {
        std::lock_guard lock(mutex_);
        return if_idle_calls_;
    }
    uint64_t if_idle_kept_groups() {
        std::lock_guard lock(mutex_);
        return if_idle_kept_groups_;
    }
    uint64_t last_min_idle_ms() {
        std::lock_guard lock(mutex_);
        return last_min_idle_ms_;
    }

    tl::expected<std::vector<lm::PromotionTaskItem>, ErrorCode>
    PromotionObjectHeartbeat(const lm::Uuid& client_id) override {
        std::lock_guard lock(mutex_);
        return std::exchange(promotion_queue_[client_id], {});
    }
    tl::expected<lm::PromotionAllocStartResponse, ErrorCode>
    PromotionAllocStart(const lm::Uuid& client_id, const std::string& key,
                        const std::string&, uint64_t size,
                        const std::vector<std::string>& preferred) override {
        std::lock_guard lock(mutex_);
        Record({.name = "PromotionAllocStart",
                .client_id = client_id,
                .key = key});
        last_preferred = preferred;
        // In the preferred segment (by name), else the first.
        auto seg = segments_.begin();
        for (auto it = segments_.begin(); it != segments_.end(); ++it) {
            if (!preferred.empty() && it->second.name == preferred[0]) {
                seg = it;
                break;
            }
        }
        if (allocate_on) seg = segments_.find(*allocate_on);
        if (seg == segments_.end() ||
            used_[seg->first] + size > seg->second.size) {
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
        lm::ReplicaDescriptor r{
            .id = ++next_replica_,
            .descriptor_variant =
                lm::MemoryDescriptor{
                    .buffer_descriptor = {.size_ = size,
                                          .buffer_address_ = seg->second.base +
                                                             used_[seg->first],
                                          .protocol_ = seg->second.protocol,
                                          .transport_endpoint_ =
                                              seg->second.te_endpoint}},
            .status = lm::ReplicaStatus::PROCESSING};
        used_[seg->first] += size;
        promoting_[key] = r;
        return lm::PromotionAllocStartResponse{.memory_descriptor = r};
    }
    tl::expected<void, ErrorCode> NotifyPromotionSuccess(
        const lm::Uuid& client_id, const std::string& key,
        const std::string&) override {
        std::lock_guard lock(mutex_);
        Record({.name = "NotifyPromotionSuccess",
                .client_id = client_id,
                .key = key});
        if (fail_promotion_commit.count(key)) {
            return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
        }
        auto p = promoting_.find(key);
        auto it = objects_.find(key);
        if (p == promoting_.end() || it == objects_.end()) {
            return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        }
        it->second.replica = p->second;
        it->second.replica.status = lm::ReplicaStatus::COMPLETE;
        it->second.has_memory = true;
        promoting_.erase(p);
        return {};
    }
    tl::expected<void, ErrorCode> NotifyPromotionFailure(
        const lm::Uuid& client_id, const std::string& key,
        const std::string&) override {
        std::lock_guard lock(mutex_);
        Record({.name = "NotifyPromotionFailure",
                .client_id = client_id,
                .key = key});
        promoting_.erase(key);
        return {};
    }
    R<lm::PromotionAllocStartResponse> BatchPromotionAllocStart(
        const lm::Uuid& client_id,
        const std::vector<lm::PromotionTaskItem>& tasks,
        const std::vector<std::string>& preferred) override {
        {
            std::lock_guard lock(mutex_);
            Record({.name = "BatchPromotionAllocStart", .client_id = client_id});
        }
        R<lm::PromotionAllocStartResponse> out;
        out.reserve(tasks.size());
        for (const auto& t : tasks) {
            if (t.size <= 0) {
                out.push_back(tl::make_unexpected(ErrorCode::INVALID_PARAMS));
                continue;
            }
            out.push_back(PromotionAllocStart(
                client_id, t.key, t.tenant_id,
                static_cast<uint64_t>(t.size), preferred));
        }
        return out;
    }
    R<void> BatchNotifyPromotionSuccess(
        const lm::Uuid& client_id, const std::vector<std::string>& keys,
        const std::vector<std::string>& tenant_ids) override {
        {
            std::lock_guard lock(mutex_);
            Record(
                {.name = "BatchNotifyPromotionSuccess", .client_id = client_id});
        }
        R<void> out;
        if (keys.size() != tenant_ids.size()) {
            out.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
            return out;
        }
        out.reserve(keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            out.push_back(
                NotifyPromotionSuccess(client_id, keys[i], tenant_ids[i]));
        }
        return out;
    }
    R<void> BatchNotifyPromotionFailure(
        const lm::Uuid& client_id, const std::vector<std::string>& keys,
        const std::vector<std::string>& tenant_ids) override {
        {
            std::lock_guard lock(mutex_);
            Record(
                {.name = "BatchNotifyPromotionFailure", .client_id = client_id});
        }
        R<void> out;
        if (keys.size() != tenant_ids.size()) {
            out.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
            return out;
        }
        out.reserve(keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            out.push_back(
                NotifyPromotionFailure(client_id, keys[i], tenant_ids[i]));
        }
        return out;
    }
    bool batch_promotion_rpc = true;
    std::set<std::string> fail_promotion_commit;
    size_t promoting_count() {
        std::lock_guard lock(mutex_);
        return promoting_.size();
    }

    // ------------------------------------------------- erasure coding
    // What a client told of its buckets: the latest full report, with the
    // incremental events after it.
    struct EcClient {
        std::map<uint64_t, lm::EcBucketInfo> buckets;
        std::map<lm::EcStripeId, lm::EcParityHeader> parities;
        // A full report being received (page 0 on).
        std::map<uint64_t, lm::EcBucketInfo> full_buckets;
        std::map<lm::EcStripeId, lm::EcParityHeader> full_parities;
        uint32_t full_pages_seen = 0;
        uint64_t full_reports = 0;
        std::vector<lm::EcTask> tasks;                 // to hand out
        std::map<uint64_t, lm::EcTaskResult> results;  // by task id
        bool need_full = false;
        std::vector<lm::EcStripeId> degraded;  // told with every answer
    };
    tl::expected<lm::EcHeartbeatResponse, ErrorCode> EcHeartbeat(
        const lm::EcHeartbeatRequest& request) override {
        std::lock_guard lock(mutex_);
        ec_requests_.push_back(request);
        cv_.notify_all();
        if (ec_heartbeat_error != ErrorCode::OK) {
            return tl::make_unexpected(ec_heartbeat_error.load());
        }
        lm::EcHeartbeatResponse response{.enabled = ec_enabled.load(),
                                         .ec_epoch = ec_epoch.load()};
        if (!response.enabled) return response;
        ec_endpoint_[request.client_id] = request.rpc_endpoint;
        EcClient& c = ec_clients_[request.client_id];
        response.degraded = c.degraded;
        if (request.full) {
            if (request.page == 0) {
                c.full_buckets.clear();
                c.full_parities.clear();
                c.full_pages_seen = 0;
            }
            ++c.full_pages_seen;
            for (const auto& e : request.events) {
                c.full_buckets[e.bucket.bucket_id] = e.bucket;
            }
            for (const auto& h : request.parities) c.full_parities[h.id] = h;
            if (request.page + 1 == request.pages &&
                c.full_pages_seen == request.pages) {
                c.buckets = std::move(c.full_buckets);
                c.parities = std::move(c.full_parities);
                c.full_buckets.clear();
                c.full_parities.clear();
                ++c.full_reports;
            }
        } else {
            for (const auto& e : request.events) {
                if (e.type == lm::kEcEventSealed) {
                    c.buckets[e.bucket.bucket_id] = e.bucket;
                } else if (e.type == lm::kEcEventGone) {
                    c.buckets.erase(e.bucket.bucket_id);
                    for (auto it = c.parities.begin();
                         it != c.parities.end();) {
                        it = it->second.parity_bucket_id == e.bucket.bucket_id
                                 ? c.parities.erase(it)
                                 : std::next(it);
                    }
                }
            }
        }
        for (const auto& r : request.results) {
            if (ec_ignore_results) break;  // a new BucketManager's: unknown
            c.results.emplace(r.task_id, r);
            if (r.error == 0 && r.parity.parity_bucket_id != 0) {
                c.parities[r.parity.id] = r.parity;
            }
        }
        response.need_full = std::exchange(c.need_full, false);
        const size_t n = std::min(c.tasks.size(), ec_tasks_per_answer);
        response.tasks.assign(c.tasks.begin(), c.tasks.begin() + n);
        c.tasks.erase(c.tasks.begin(), c.tasks.begin() + n);
        response.more_tasks = !c.tasks.empty();
        return response;
    }
    tl::expected<std::vector<int64_t>, ErrorCode> EcStripeIdle(
        const std::vector<lm::EcStripeId>& stripes) override {
        std::lock_guard lock(mutex_);
        std::vector<int64_t> out;
        for (const auto& s : stripes) {
            stripe_idle_asked_.push_back(s);
            auto it = stripe_idle.find(s);
            out.push_back(it == stripe_idle.end() ? -1 : it->second);
        }
        if (stripe_idle_error != ErrorCode::OK) {
            return tl::make_unexpected(stripe_idle_error.load());
        }
        return out;
    }
    // As 1.x's master is to (erasure-coding.md 7.3, G7): a key whose
    // LOCAL_DISK replica is still from_client_id's in from_bucket_id is the
    // caller's from now on, at its new location (1); one the caller has a
    // LOCAL_DISK replica of already has its location updated, the other's
    // dropped (2); any other is gone (3). A key of replace_result answers
    // that, changing nothing.
    tl::expected<std::vector<uint8_t>, ErrorCode> ReplaceLocalDisk(
        const lm::ReplaceLocalDiskRequest& request) override {
        Hold();
        std::lock_guard lock(mutex_);
        replace_calls_.push_back(request);
        cv_.notify_all();
        if (replace_error != ErrorCode::OK) {
            return tl::make_unexpected(replace_error.load());
        }
        const std::string to = ec_endpoint_[request.client_id];
        std::vector<uint8_t> out;
        for (const auto& item : request.items) {
            if (auto forced = replace_result.find(item.key);
                forced != replace_result.end()) {
                out.push_back(forced->second);
                continue;
            }
            out.push_back(ReplaceLocked(request, item, to));
        }
        return out;
    }
    uint8_t ReplaceLocked(const lm::ReplaceLocalDiskRequest& request,
                          const lm::ReplaceLocalDiskItem& item,
                          const std::string& to) {
        auto it = objects_.find(item.key);
        if (it == objects_.end()) return lm::kReplaceGone;
        Object& o = it->second;
        // Its LOCAL_DISK replicas: the caller's, and the rebuilt member's.
        lm::LocalDiskDescriptor *mine = nullptr, *from = nullptr;
        auto look = [&](lm::ReplicaDescriptor& r) {
            auto* d =
                std::get_if<lm::LocalDiskDescriptor>(&r.descriptor_variant);
            if (!d) return;
            if (d->client_id == request.client_id) {
                mine = d;
            } else if (d->client_id == request.from_client_id) {
                from = d;
            }
        };
        if (o.has_memory) look(o.replica);
        if (o.disk) look(*o.disk);
        for (auto& r : o.before) look(r);
        for (auto& r : o.after) look(r);
        const std::pair<uint64_t, uint64_t> at{item.new_bucket_id,
                                               item.new_offset};
        if (mine) {
            ec_location_[{item.key, to}] = at;
            if (from) from->client_id = {0, 0};  // dropped: no one's
            return lm::kReplaceAlreadyOnCaller;
        }
        if (!from) return lm::kReplaceGone;
        auto was = LocationLocked(item.key, from->transport_endpoint);
        if (!was || was->first != request.from_bucket_id) {
            return lm::kReplaceGone;
        }
        ec_location_.erase({item.key, from->transport_endpoint});
        disk_meta_of_.erase(item.key);
        from->client_id = request.client_id;
        from->transport_endpoint = to;
        ec_location_[{item.key, to}] = at;
        return lm::kReplaceReplaced;
    }
    // Set before Start: whether it has EcHeartbeat and EcStripeIdle; and
    // with them, BatchGetReplicaListEc.
    bool ec_rpcs = false;
    bool ec_get_rpc = true;
    // BatchGetReplicaListEc's stripes: a member of one, by its owner's RPC
    // address and bucket id; its data members, then its parity. Off: no
    // stripe told (the master in resync).
    struct EcViewMember {
        std::string endpoint;
        uint64_t bucket_id = 0;
        uint64_t offset = 0;
        uint64_t body_len = 0;
        uint32_t seal_tag = 0;
    };
    std::atomic<bool> ec_views{true};
    void SetEcStripe(uint64_t id, std::vector<EcViewMember> members) {
        std::lock_guard lock(mutex_);
        for (size_t j = 0; j + 1 < members.size(); ++j) {
            ec_stripe_of_[{members[j].endpoint, members[j].bucket_id}] = id;
        }
        ec_stripes_[id] = std::move(members);
    }
    // Where key's value is on the disk of the real client at `endpoint`.
    void SetEcLocation(const std::string& key, const std::string& endpoint,
                       uint64_t bucket_id, uint64_t offset) {
        std::lock_guard lock(mutex_);
        ec_location_[{key, endpoint}] = {bucket_id, offset};
    }
    // Calls answered: BatchGetReplicaList, BatchGetReplicaListEc.
    uint64_t bgrl_calls() {
        std::lock_guard lock(mutex_);
        return bgrl_calls_;
    }
    uint64_t bgrl_ec_calls() {
        std::lock_guard lock(mutex_);
        return bgrl_ec_calls_;
    }
    // What EcHeartbeat answers; an error instead of every answer (not
    // taken).
    std::atomic<bool> ec_enabled{true};
    std::atomic<uint64_t> ec_epoch{0xec0001};
    std::atomic<ErrorCode> ec_heartbeat_error{ErrorCode::OK};
    // Results not recorded (task ids a new BucketManager does not know).
    std::atomic<bool> ec_ignore_results{false};
    size_t ec_tasks_per_answer = 16;
    // EcStripeIdle's answer per stripe; -1 for the others.
    std::map<lm::EcStripeId, int64_t> stripe_idle;
    void SetStripeIdle(const lm::EcStripeId& stripe, int64_t ms) {
        std::lock_guard lock(mutex_);
        stripe_idle[stripe] = ms;
    }
    // EcStripeIdle failing instead.
    std::atomic<ErrorCode> stripe_idle_error{ErrorCode::OK};
    // Set before Start: whether it has ReplaceLocalDisk.
    bool ec_replace_rpc = true;
    // ReplaceLocalDisk's answer for a key, changing nothing; the call
    // failing.
    std::map<std::string, uint8_t> replace_result;
    std::atomic<ErrorCode> replace_error{ErrorCode::OK};
    void SetReplaceResult(const std::string& key, uint8_t result) {
        std::lock_guard lock(mutex_);
        replace_result[key] = result;
    }
    std::vector<lm::ReplaceLocalDiskRequest> ReplaceCalls() {
        std::lock_guard lock(mutex_);
        return replace_calls_;
    }
    // The degraded stripes told to `client` with every answer.
    void SetDegraded(const lm::Uuid& client,
                     std::vector<lm::EcStripeId> stripes) {
        std::lock_guard lock(mutex_);
        ec_clients_[client].degraded = std::move(stripes);
    }
    // The client and RPC address of key's LOCAL_DISK replica, and where its
    // value is there; nullopt without one.
    struct DiskOwner {
        lm::Uuid client_id{0, 0};
        std::string endpoint;
        std::optional<std::pair<uint64_t, uint64_t>> location;
    };
    std::optional<DiskOwner> DiskOwnerOf(const std::string& key) {
        std::lock_guard lock(mutex_);
        auto it = objects_.find(key);
        if (it == objects_.end()) return std::nullopt;
        std::vector<const lm::ReplicaDescriptor*> all;
        if (it->second.has_memory) all.push_back(&it->second.replica);
        if (it->second.disk) all.push_back(&*it->second.disk);
        for (const auto& r : it->second.before) all.push_back(&r);
        for (const auto& r : it->second.after) all.push_back(&r);
        for (const auto* r : all) {
            const auto* d = r->local_disk();
            if (!d || d->client_id == lm::Uuid{0, 0}) continue;
            return DiskOwner{
                .client_id = d->client_id,
                .endpoint = d->transport_endpoint,
                .location = LocationLocked(key, d->transport_endpoint)};
        }
        return std::nullopt;
    }
    // As a key deleted.
    void ForgetObject(const std::string& key) {
        std::lock_guard lock(mutex_);
        objects_.erase(key);
    }
    void QueueEcTask(const lm::Uuid& client, lm::EcTask task) {
        std::lock_guard lock(mutex_);
        ec_clients_[client].tasks.push_back(std::move(task));
    }
    void AskFullReport(const lm::Uuid& client) {
        std::lock_guard lock(mutex_);
        ec_clients_[client].need_full = true;
    }
    EcClient EcState(const lm::Uuid& client) {
        std::lock_guard lock(mutex_);
        return ec_clients_[client];
    }
    std::optional<lm::EcTaskResult> EcResult(const lm::Uuid& client,
                                             uint64_t task_id) {
        std::lock_guard lock(mutex_);
        auto& results = ec_clients_[client].results;
        auto it = results.find(task_id);
        if (it == results.end()) return std::nullopt;
        return it->second;
    }
    std::vector<lm::EcHeartbeatRequest> EcRequests(const lm::Uuid& client) {
        std::lock_guard lock(mutex_);
        std::vector<lm::EcHeartbeatRequest> out;
        for (const auto& r : ec_requests_) {
            if (r.client_id == client) out.push_back(r);
        }
        return out;
    }
    std::vector<lm::EcStripeId> StripeIdleAsked() {
        std::lock_guard lock(mutex_);
        return stripe_idle_asked_;
    }
    // Every key the disk tier registered (NotifyOffloadSuccess), evicted,
    // or asked to keep (BatchEvictDiskReplicaIfIdle).
    std::vector<std::string> DiskKeysSeen() {
        std::lock_guard lock(mutex_);
        std::vector<std::string> all = notified_keys_;
        all.insert(all.end(), evicted_keys_.begin(), evicted_keys_.end());
        all.insert(all.end(), asked_keys_.begin(), asked_keys_.end());
        return all;
    }
    std::optional<lm::StorageObjectMetadata> DiskMetaOf(
        const std::string& key) {
        std::lock_guard lock(mutex_);
        auto it = disk_meta_of_.find(key);
        if (it == disk_meta_of_.end()) return std::nullopt;
        return it->second;
    }

    // Disk tier inspection and control.
    bool HasDisk(const lm::Uuid& client) {
        std::lock_guard lock(mutex_);
        return disks_.count(client) > 0;
    }
    int64_t DiskCapacity(const lm::Uuid& client) {
        std::lock_guard lock(mutex_);
        auto it = disks_.find(client);
        return it == disks_.end() ? -1 : it->second.capacity;
    }
    std::optional<lm::ReplicaDescriptor> DiskReplicaOf(const std::string& key) {
        std::lock_guard lock(mutex_);
        auto it = objects_.find(key);
        if (it == objects_.end()) return std::nullopt;
        return it->second.disk;
    }
    // As memory eviction: only the disk replica is left, if any.
    void DropMemoryReplica(const std::string& key) {
        std::lock_guard lock(mutex_);
        auto it = objects_.find(key);
        if (it == objects_.end()) return;
        it->second.has_memory = false;
        it->second.second.reset();
        if (!it->second.disk) objects_.erase(it);
    }
    // As a master restart: it knows no disk and no object.
    void ForgetDisks() {
        std::lock_guard lock(mutex_);
        disks_.clear();
        objects_.clear();
        offload_queue_.clear();
        disk_meta_of_.clear();
    }
    void RequestRemoveAll(const lm::Uuid& client) {
        std::lock_guard lock(mutex_);
        remove_all_.insert(client);
    }
    void QueuePromotion(const lm::Uuid& client, const std::string& key,
                        int64_t size) {
        std::lock_guard lock(mutex_);
        promotion_queue_[client].push_back(
            {.tenant_id = "default", .key = key, .size = size});
    }
    size_t DiskReplicaCount() {
        std::lock_guard lock(mutex_);
        size_t n = 0;
        for (const auto& [k, o] : objects_) n += o.disk.has_value();
        return n;
    }
    uint64_t nacks() {
        std::lock_guard lock(mutex_);
        return nacks_;
    }
    uint64_t disk_evictions() {
        std::lock_guard lock(mutex_);
        return disk_evictions_;
    }
    std::atomic<ErrorCode> evict_error{ErrorCode::OK};
    lm::StorageObjectMetadata last_disk_meta;
    std::vector<std::string> last_preferred;

    // A segment mounted by someone else (a peer host).
    void AddSegment(const lm::Segment& segment) {
        std::lock_guard lock(mutex_);
        segments_[segment.id] = segment;
    }
    // A complete object with this replica (an SSD one, say).
    void AddObject(const std::string& key, lm::ReplicaDescriptor replica) {
        std::lock_guard lock(mutex_);
        objects_[key] = Object{.replica = std::move(replica), .complete = true};
    }
    std::optional<lm::ReplicaDescriptor> ReplicaOf(const std::string& key) {
        std::lock_guard lock(mutex_);
        auto it = objects_.find(key);
        if (it == objects_.end()) return std::nullopt;
        return it->second.replica;
    }
    // The put's second memory replica, while it has one.
    std::optional<lm::ReplicaDescriptor> SecondReplicaOf(
        const std::string& key) {
        std::lock_guard lock(mutex_);
        auto it = objects_.find(key);
        if (it == objects_.end()) return std::nullopt;
        return it->second.second;
    }
    // Another replica of `key`, listed before the others (as the master
    // lists a LOCAL_DISK replica whose owner lost its heartbeat).
    void AddReplicaBefore(const std::string& key,
                          lm::ReplicaDescriptor replica) {
        std::lock_guard lock(mutex_);
        objects_[key].before.push_back(std::move(replica));
    }
    // Another replica of `key`, listed after the others.
    void AddReplicaAfter(const std::string& key,
                         lm::ReplicaDescriptor replica) {
        std::lock_guard lock(mutex_);
        objects_[key].after.push_back(std::move(replica));
    }
    // The heartbeat the replicas at `endpoint` (a memory replica's TE
    // address, a LOCAL_DISK replica's owner) are said to have lost, with
    // `heartbeats` on.
    void SetHeartbeatLost(const std::string& endpoint, uint64_t ms) {
        std::lock_guard lock(mutex_);
        heartbeat_lost_[endpoint] = ms;
    }

    std::optional<lm::Uuid> allocate_on;
    // As --cross_host_replica_mode=mem2_ssd2: puts of one replica get a
    // second one on this segment (when it is not the first's).
    std::optional<lm::Uuid> second_on;
    // Replica lists say the owners' heartbeats (a master with cross-host
    // replicas); off: as one without.
    std::atomic<bool> heartbeats{false};
    std::atomic<ErrorCode> put_end_error{ErrorCode::OK};
    std::optional<lm::ReplicaWriteOutcome> last_outcome;
    std::atomic<uint64_t> lease_ttl_ms{10000};
    lm::ReplicateConfig last_config;
    std::string last_tenant;

    // ----------------------------------------------------- inspection
    // As a TTL expiry or a new leader: the client must remount.
    void ForgetClients() {
        std::lock_guard lock(mutex_);
        known_clients_.clear();
        segments_.clear();
        owner_.clear();
    }
    bool HasSegment(const lm::Uuid& id) {
        std::lock_guard lock(mutex_);
        return segments_.count(id) > 0;
    }
    std::optional<lm::Segment> GetSegment(const lm::Uuid& id) {
        std::lock_guard lock(mutex_);
        auto it = segments_.find(id);
        if (it == segments_.end()) return std::nullopt;
        return it->second;
    }
    // A segment `client` mounted.
    std::optional<lm::Uuid> SegmentOf(const lm::Uuid& client) {
        std::lock_guard lock(mutex_);
        for (const auto& [segment, owner] : owner_) {
            if (owner == client) return segment;
        }
        return std::nullopt;
    }
    std::optional<lm::Uuid> Owner(const lm::Uuid& id) {
        std::lock_guard lock(mutex_);
        auto it = owner_.find(id);
        if (it == owner_.end()) return std::nullopt;
        return it->second;
    }
    std::vector<Call> Calls(const std::string& name = "") {
        std::lock_guard lock(mutex_);
        std::vector<Call> out;
        for (const auto& c : calls_) {
            if (name.empty() || c.name == name) out.push_back(c);
        }
        return out;
    }
    size_t Count(const std::string& name) { return Calls(name).size(); }
    uint64_t pings() {
        std::lock_guard lock(mutex_);
        return pings_;
    }
    // Waits until `done`, 10 s at most.
    bool WaitFor(const std::function<bool()>& done,
                 std::chrono::milliseconds within = std::chrono::seconds(10)) {
        const auto deadline = std::chrono::steady_clock::now() + within;
        while (std::chrono::steady_clock::now() < deadline) {
            if (done()) return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        return done();
    }

    std::atomic<ErrorCode> mount_error{ErrorCode::OK};
    std::atomic<ErrorCode> ping_error{ErrorCode::OK};
    // A master gone silent (a process tearing down, a host cut off): its
    // pings and data calls are held unanswered, its connections kept open,
    // and with one server thread everything after them too. Until cleared
    // (Stop clears it).
    std::atomic<bool> frozen{false};
    // Calls held while frozen.
    std::atomic<int> held{0};
    void Hold() {
        if (!frozen) return;
        ++held;
        while (frozen)
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }

   private:
    void DropDiskLocked(const lm::Uuid& client) {
        disks_.erase(client);
        offload_queue_.erase(client);
        for (auto it = objects_.begin(); it != objects_.end();) {
            const auto* d =
                it->second.disk ? it->second.disk->local_disk() : nullptr;
            if (d && d->client_id == client) {
                it->second.disk.reset();
                if (!it->second.has_memory) {
                    it = objects_.erase(it);
                    continue;
                }
            }
            ++it;
        }
    }
    void Record(Call call) {
        calls_.push_back(std::move(call));
        cv_.notify_all();
    }

    WrappedMasterService service_;
    std::unique_ptr<coro_rpc::coro_rpc_server> server_;
    std::mutex mutex_;
    std::condition_variable cv_;
    std::set<lm::Uuid> known_clients_;
    std::map<lm::Uuid, lm::Segment> segments_;
    std::map<lm::Uuid, lm::Uuid> owner_;
    struct Object {
        lm::ReplicaDescriptor replica;
        bool complete = false;
        bool has_memory = true;
        lm::Uuid segment{0, 0};
        std::string tenant = "default";
        std::optional<lm::ReplicaDescriptor> disk;
        // A put's second memory replica, on second_segment.
        std::optional<lm::ReplicaDescriptor> second;
        lm::Uuid second_segment{0, 0};
        std::vector<lm::ReplicaDescriptor> before;  // AddReplicaBefore
        std::vector<lm::ReplicaDescriptor> after;   // AddReplicaAfter
    };
    std::map<std::string, Object> objects_;
    std::map<std::string, uint64_t> heartbeat_lost_;
    std::map<lm::Uuid, uint64_t> used_;
    size_t next_segment_ = 0;
    uint64_t next_replica_ = 0;
    std::vector<Call> calls_;
    uint64_t pings_ = 0;
    struct Disk {
        bool offloading = true;
        int64_t capacity = -1;
    };
    std::map<lm::Uuid, Disk> disks_;
    std::map<lm::Uuid, std::vector<lm::OffloadTaskItem>> offload_queue_;
    std::map<lm::Uuid, std::vector<lm::PromotionTaskItem>> promotion_queue_;
    std::set<lm::Uuid> remove_all_;
    std::map<std::string, lm::ReplicaDescriptor> promoting_;
    uint64_t nacks_ = 0;
    uint64_t disk_evictions_ = 0;
    uint64_t if_idle_calls_ = 0;
    uint64_t if_idle_kept_groups_ = 0;
    uint64_t last_min_idle_ms_ = 0;
    std::vector<std::string> notified_keys_, evicted_keys_, asked_keys_;
    std::map<std::string, lm::StorageObjectMetadata> disk_meta_of_;
    std::map<lm::Uuid, EcClient> ec_clients_;
    std::vector<lm::EcHeartbeatRequest> ec_requests_;
    std::vector<lm::EcStripeId> stripe_idle_asked_;
    std::map<std::pair<std::string, uint64_t>, uint64_t> ec_stripe_of_;
    std::map<uint64_t, std::vector<EcViewMember>> ec_stripes_;
    std::map<std::pair<std::string, std::string>, std::pair<uint64_t, uint64_t>>
        ec_location_;
    uint64_t bgrl_calls_ = 0, bgrl_ec_calls_ = 0;
    std::map<lm::Uuid, std::string> ec_endpoint_;  // as EcHeartbeat says
    std::vector<lm::ReplaceLocalDiskRequest> replace_calls_;
};

}  // namespace mooncake::v2::testing
