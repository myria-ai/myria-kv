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

#include "ha/simple_ha/simple_ha_wal_applier.h"

#include <utility>

#include "ha/simple_ha/simple_ha_metrics.h"

namespace mooncake::ha::simple_ha {

WalApplyResult ApplyWalBatch(LocalCheckpoint& checkpoint,
                             std::vector<WalEntry> entries) {
    WalApplyResult result;
    result.applied_seq = checkpoint.applied_seq();

    if (checkpoint.merge_in_progress() || !checkpoint.merge_complete()) {
        result.error = "local checkpoint merge is not complete";
        return result;
    }
    if (entries.empty()) {
        result.success = true;
        return result;
    }

    // Validate the whole batch before mutating anything. A bad cursor must
    // re-checkpoint, not leave a partially applied tail.
    WalSeq expected = result.applied_seq + 1;
    for (const auto& entry : entries) {
        if (entry.seq != expected) {
            result.error = "WAL sequence is not contiguous";
            return result;
        }
        switch (entry.op) {
            case WalOp::kSetObject:
                if (!std::holds_alternative<ObjectRecord>(entry.payload)) {
                    result.error = "SET payload is not an object record";
                    return result;
                }
                break;
            case WalOp::kDelObject:
                if (!std::holds_alternative<WalDelObject>(entry.payload)) {
                    result.error = "DEL payload is not an object identity";
                    return result;
                }
                break;
            case WalOp::kMountSegment:
            case WalOp::kUpdateSegment:
                if (!std::holds_alternative<SegmentRecord>(entry.payload)) {
                    result.error = "segment payload is not a segment record";
                    return result;
                }
                break;
            case WalOp::kUnmountSegment:
                if (!std::holds_alternative<WalUnmountSegment>(
                        entry.payload)) {
                    result.error = "UNMOUNT payload is not a segment id";
                    return result;
                }
                break;
        }
        ++expected;
    }

    // SET / DEL runs go to the store whole, which may apply their shards at
    // once; a segment entry is a barrier between runs (design note 12P12D,
    // phase 4): it reaches across shards (an UNMOUNT sweeps every one).
    const WalSeq last_seq = entries.back().seq;
    std::vector<ObjectWrite> writes;
    writes.reserve(entries.size());
    const auto flush = [&checkpoint, &writes] {
        if (!writes.empty()) {
            checkpoint.ApplyObjectWrites(std::move(writes));
            writes.clear();
        }
    };
    for (auto& entry : entries) {
        switch (entry.op) {
            case WalOp::kSetObject:
                writes.push_back(ObjectWrite{
                    false, std::move(std::get<ObjectRecord>(entry.payload))});
                break;
            case WalOp::kDelObject: {
                auto& del = std::get<WalDelObject>(entry.payload);
                ObjectWrite write;
                write.erase = true;
                write.record.tenant_id = std::move(del.tenant_id);
                write.record.key = std::move(del.key);
                writes.push_back(std::move(write));
                break;
            }
            case WalOp::kMountSegment:
                flush();
                checkpoint.ApplyMount(
                    std::move(std::get<SegmentRecord>(entry.payload)));
                break;
            case WalOp::kUnmountSegment: {
                flush();
                // Sweeps every object: timed apart to show its cost.
                auto& metrics = SimpleHAMetrics::instance();
                StageTimer sweep_timer;
                checkpoint.ApplyUnmount(
                    std::get<WalUnmountSegment>(entry.payload).segment_id);
                sweep_timer.AddTo(metrics.unmount_sweep_us_total);
                metrics.unmount_sweeps_total.inc();
                break;
            }
            case WalOp::kUpdateSegment:
                flush();
                checkpoint.ApplyUpdate(
                    std::move(std::get<SegmentRecord>(entry.payload)));
                break;
        }
    }
    flush();

    if (!checkpoint.SetApplied(last_seq)) {
        result.error = "failed to advance applied sequence";
        return result;
    }
    result.success = true;
    result.applied_seq = last_seq;
    return result;
}

}  // namespace mooncake::ha::simple_ha
