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

#include "ec_metrics.h"

#include <array>
#include <sstream>

namespace mooncake {

namespace {

constexpr std::array<const char*, 3> kStripeStates = {"live", "encoding",
                                                      "adopting"};
constexpr std::array<const char*, 4> kEncodeResults = {"issued", "done",
                                                       "failed", "timed_out"};
constexpr std::array<const char*, 5> kInvalidationCauses = {
    "member_gone", "parity_evicted", "parity_gone", "rebuilt",
    "owner_new_instance"};
constexpr std::array<const char*, 2> kReportedResults = {"adopted", "rejected"};
constexpr std::array<const char*, 2> kEventTypes = {"sealed", "gone"};
constexpr std::array<const char*, 5> kRebuildQueues = {
    "normal", "urgent", "backoff", "running", "past_cutoff"};
constexpr std::array<const char*, 5> kRebuildResults = {
    "issued", "ok", "failed", "timed_out", "given_up"};
constexpr std::array<const char*, 3> kReplaceResults = {"replaced", "already",
                                                        "gone"};

}  // namespace

EcMetrics& EcMetrics::instance() {
    static EcMetrics metrics;
    return metrics;
}

EcMetrics::EcMetrics()
    : stripes("master_ec_stripes",
              "EC stripes of the running bucket manager by state: live "
              "(protecting), encoding (its task out), adopting (reported "
              "after a start, members being checked)",
              {"state"}),
      live_stripes_by_width("master_ec_live_stripes_by_width",
                            "Live EC stripes by width (data buckets)",
                            {"width"}),
      protected_bytes("master_ec_protected_bytes",
                      "Bytes of the reported data buckets in a live stripe"),
      unprotected_bytes("master_ec_unprotected_bytes",
                        "Bytes of the reported data buckets in no live stripe"),
      parity_bytes("master_ec_parity_bytes",
                   "Parity bytes of the live stripes (the longest member's "
                   "body each)"),
      pending_buckets("master_ec_pending_buckets",
                      "Data buckets waiting for a stripe"),
      alive_domains("master_ec_alive_domains",
                    "Fault domains with a client heard from in the last 30 s"),
      queued_items("master_ec_queued_items",
                   "Bucket events, task results and parity headers queued "
                   "for the bucket manager"),
      resyncing("master_ec_resyncing",
                "1 while the bucket manager waits for the clients' full "
                "reports after its start or a reset"),
      resync_duration_ms("master_ec_resync_duration_ms",
                         "Duration of the last wait for the clients' full "
                         "reports, in milliseconds"),
      degraded_clients("master_ec_degraded_clients",
                       "Clients gone whose local disks are kept for their "
                       "stripes (degraded)"),
      degraded_bytes("master_ec_degraded_bytes",
                     "Bytes of the degraded clients' buckets still decoded "
                     "(members of live stripes)"),
      rebuild_queue("master_ec_rebuild_queue",
                    "Degraded stripes to rebuild, by queue: normal, urgent "
                    "(a member or the parity about to be evicted), backoff "
                    "(not done, given again later), running, past_cutoff "
                    "(normal ones never decode-read and sealed before the "
                    "rebuild cutoff: not given till their owner goes)",
                    {"queue"}),
      stripes_formed("master_ec_stripes_formed_total",
                     "EC stripes formed (an encode task issued), by width",
                     {"width"}),
      encode_tasks("master_ec_encode_tasks_total",
                   "EC encode tasks by result: issued, done, failed (the "
                   "client's error), timed_out (no result in 60 s)",
                   {"result"}),
      delete_parity_tasks("master_ec_delete_parity_tasks_total",
                          "delete_parity tasks issued"),
      stripe_invalidated(
          "master_ec_stripe_invalidated_total",
          "EC stripes ended once encoded (live, or a member gone while P "
          "encoded), by cause: member_gone, parity_evicted, parity_gone (its "
          "client gone), rebuilt, owner_new_instance",
          {"cause"}),
      reported_stripes("master_ec_reported_stripes_total",
                       "Stripes of an earlier epoch reported by their "
                       "parity's client: adopted or rejected",
                       {"result"}),
      trusted_members("master_ec_trusted_members_total",
                      "Members of reported stripes taken as their parity's "
                      "header says, their owner not reported (down since "
                      "before this leader)"),
      pending_dropped("master_ec_pending_dropped_total",
                      "Data buckets dropped after waiting 5 minutes for a "
                      "stripe"),
      events("master_ec_events_total",
             "Bucket events applied, by type: sealed, gone", {"type"}),
      full_reports("master_ec_full_reports_total",
                   "Full reports of the clients' buckets completed"),
      heartbeat_rejected("master_ec_heartbeat_rejected_total",
                         "EcHeartbeat calls refused with the bucket "
                         "manager's queue full"),
      rebuild_tasks("master_ec_rebuild_tasks_total",
                    "EC rebuild tasks by result: issued, ok, failed (the "
                    "client's error), timed_out, given_up",
                    {"result"}),
      rebuilt_bytes("master_ec_rebuilt_bytes_total",
                    "Bytes of the members rebuilt on their parity's client"),
      delete_bucket_tasks("master_ec_delete_bucket_tasks_total",
                          "delete_bucket tasks issued (buckets of a client "
                          "back whose keys were rebuilt elsewhere)"),
      replace_keys("master_ec_replace_keys_total",
                   "ReplaceLocalDisk keys by result: replaced, already (on "
                   "the caller), gone",
                   {"result"}),
      kept_for_rebuild("master_ec_kept_for_rebuild_total",
                       "Groups of a client's eviction kept for a degraded "
                       "stripe's rebuild") {}

void EcMetrics::Enable() {
    if (enabled_.exchange(true)) return;
    for (const char* state : kStripeStates) stripes.update({state}, 0);
    for (const char* result : kEncodeResults) encode_tasks.inc({result}, 0);
    for (const char* cause : kInvalidationCauses) {
        stripe_invalidated.inc({cause}, 0);
    }
    for (const char* result : kReportedResults) {
        reported_stripes.inc({result}, 0);
    }
    for (const char* type : kEventTypes) events.inc({type}, 0);
    for (const char* queue : kRebuildQueues) rebuild_queue.update({queue}, 0);
    for (const char* result : kRebuildResults) {
        rebuild_tasks.inc({result}, 0);
    }
    for (const char* result : kReplaceResults) replace_keys.inc({result}, 0);
    degraded_clients.update(0);
    degraded_bytes.update(0);
    rebuilt_bytes.inc(0);
    delete_bucket_tasks.inc(0);
    kept_for_rebuild.inc(0);
    trusted_members.inc(0);
    protected_bytes.update(0);
    unprotected_bytes.update(0);
    parity_bytes.update(0);
    pending_buckets.update(0);
    alive_domains.update(0);
    queued_items.update(0);
    resyncing.update(0);
    resync_duration_ms.update(0);
    delete_parity_tasks.inc(0);
    pending_dropped.inc(0);
    full_reports.inc(0);
    heartbeat_rejected.inc(0);
}

std::string EcMetrics::Serialize() {
    if (!enabled()) return {};
    std::string out;
    stripes.serialize(out);
    live_stripes_by_width.serialize(out);
    protected_bytes.serialize(out);
    unprotected_bytes.serialize(out);
    parity_bytes.serialize(out);
    pending_buckets.serialize(out);
    alive_domains.serialize(out);
    queued_items.serialize(out);
    resyncing.serialize(out);
    resync_duration_ms.serialize(out);
    stripes_formed.serialize(out);
    encode_tasks.serialize(out);
    delete_parity_tasks.serialize(out);
    stripe_invalidated.serialize(out);
    reported_stripes.serialize(out);
    trusted_members.serialize(out);
    pending_dropped.serialize(out);
    events.serialize(out);
    full_reports.serialize(out);
    heartbeat_rejected.serialize(out);
    degraded_clients.serialize(out);
    degraded_bytes.serialize(out);
    rebuild_queue.serialize(out);
    rebuild_tasks.serialize(out);
    rebuilt_bytes.serialize(out);
    delete_bucket_tasks.serialize(out);
    replace_keys.serialize(out);
    kept_for_rebuild.serialize(out);
    return out;
}

}  // namespace mooncake
