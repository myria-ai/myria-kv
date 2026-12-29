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

#pragma once

#include <string>
#include <vector>

#include "ha/simple_ha/local_checkpoint.h"
#include "ha/simple_ha/wal_ring.h"

namespace mooncake::ha::simple_ha {

struct WalApplyResult {
    bool success{false};
    // Applied sequence after the batch; unchanged on failure.
    WalSeq applied_seq{0};
    std::string error;
};

/**
 * Applies one ordered WAL batch to the local checkpoint.
 *
 * All sequence numbers are validated before any mutation. Replay is only
 * allowed once the local checkpoint merge has completed. Applying the same
 * batch again is safe: SET/MOUNT/UPDATE overwrite, DEL/UNMOUNT are idempotent,
 * and `applied` advances only after the whole batch was applied.
 *
 * The caller still owns retry/backoff and the decision to re-checkpoint: a
 * sequence gap or a failed application leaves `applied` untouched so the
 * standby can pull from the same `from_seq` again.
 *
 * The entries are taken by value: pass an rvalue to let the payloads move
 * into the checkpoint instead of being copied.
 */
WalApplyResult ApplyWalBatch(LocalCheckpoint& checkpoint,
                             std::vector<WalEntry> entries);

}  // namespace mooncake::ha::simple_ha
