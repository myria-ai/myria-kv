// Copyright 2026 Mooncake Authors
//
// Backup Read for LOCAL_DISK replicas
// (docs/source/design/store/cross-host-replica.md, "Backup Read"): when the
// first phase of a staged SSD read (the owner reading into its buffer and
// answering the RPC) has not answered within a fixed threshold, or failed
// before it, the same keys are asked from their second LOCAL_DISK replica,
// and the first one read in full wins.
//
// This header holds the policy, the trigger and the per-key settlement of
// the race. It knows nothing about RPCs, so it can be tested on its own.

#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <vector>

namespace mooncake {

class OffloadBackupReadPolicy {
   public:
    using Clock = std::chrono::steady_clock;

    // MOONCAKE_OFFLOAD_BACKUP_READ_THRESHOLD_MS when unset or not positive.
    static constexpr std::chrono::milliseconds kDefaultThreshold{1000};

    explicit OffloadBackupReadPolicy(
        bool enabled, std::chrono::milliseconds threshold = kDefaultThreshold)
        : enabled_(enabled),
          threshold_(threshold.count() > 0 ? threshold : kDefaultThreshold) {}

    bool enabled() const { return enabled_; }

    // How long to wait for the first phase before sending backups, whatever
    // the batch size.
    std::chrono::milliseconds threshold() const { return threshold_; }

   private:
    const bool enabled_;
    const std::chrono::milliseconds threshold_;
};

// Why the backups of a staged read are sent, from where its primary first
// phase stands once the read stopped waiting for it (at the threshold, or
// when it answered first):
//   kNone   - it answered and succeeded: no backup;
//   kSlow   - it has not answered: a hedge, on top of a request still in
//             flight;
//   kFailed - it answered with an error (a crashed owner refuses or resets
//             the connection within milliseconds, well before the
//             threshold): sent at once, in its place.
enum class BackupTrigger { kNone, kSlow, kFailed };

inline BackupTrigger BackupTriggerOf(bool primary_answered,
                                     bool primary_succeeded) {
    if (!primary_answered) {
        return BackupTrigger::kSlow;
    }
    return primary_succeeded ? BackupTrigger::kNone : BackupTrigger::kFailed;
}

// Per-key settlement of a race between first-phase batches. Each batch
// covers some keys. A key is settled once it has been read in full from a
// batch that answered with it (second phase and checksum), or failed (every
// batch covering it failed, or answered but could not be read from). A first
// phase that answers first is not enough: a batch whose second phase fails
// leaves the key to the other batch, so a healthy but slow replica is not
// given up for a fast one that cannot be read. A batch can be released once
// each of its keys is settled. Not thread-safe: the reader drives it under
// its own lock.
class OffloadReadRace {
   public:
    // Adds a batch of `keys` (key indices); returns its index.
    size_t AddBatch(std::vector<size_t> keys) {
        for (const size_t key : keys) {
            if (key >= pending_.size()) {
                pending_.resize(key + 1, 0);
                settled_.resize(key + 1, false);
            }
            ++pending_[key];
        }
        batches_.push_back(Batch{std::move(keys), false});
        return batches_.size() - 1;
    }

    // Batch `batch` answered. On success, returns the keys to read from it:
    // those not yet settled, which stay unsettled until Read() says how the
    // read went. On failure, returns none, and settles as failed into
    // `failed` the keys no other batch can still answer.
    std::vector<size_t> Answer(size_t batch, bool success,
                               std::vector<size_t>* failed) {
        auto& entry = batches_[batch];
        entry.answered = true;
        std::vector<size_t> take;
        for (const size_t key : entry.keys) {
            --pending_[key];
            if (settled_[key]) {
                continue;
            }
            if (success) {
                take.push_back(key);
            } else {
                FailIfLastLocked(key, failed);
            }
        }
        return take;
    }

    // `key`, returned by Answer() for the batch that just answered, was read
    // from it (`ok`) or could not be. A key that could not be read is
    // settled as failed (into `failed`) only once no other batch can still
    // answer it; until then it waits for one.
    void Read(size_t key, bool ok, std::vector<size_t>* failed) {
        if (key >= settled_.size() || settled_[key]) {
            return;
        }
        if (ok) {
            settled_[key] = true;
            return;
        }
        FailIfLastLocked(key, failed);
    }

    bool AllSettled() const {
        return std::all_of(settled_.begin(), settled_.end(),
                           [](bool settled) { return settled; });
    }

    bool IsSettled(size_t key) const {
        return key < settled_.size() && settled_[key];
    }

    // Every key of `batch` is settled: its buffer is not needed any more.
    bool Releasable(size_t batch) const {
        for (const size_t key : batches_[batch].keys) {
            if (!settled_[key]) {
                return false;
            }
        }
        return true;
    }

    bool Answered(size_t batch) const { return batches_[batch].answered; }
    size_t BatchCount() const { return batches_.size(); }
    const std::vector<size_t>& KeysOf(size_t batch) const {
        return batches_[batch].keys;
    }

   private:
    void FailIfLastLocked(size_t key, std::vector<size_t>* failed) {
        if (pending_[key] != 0) {
            return;
        }
        settled_[key] = true;
        if (failed != nullptr) {
            failed->push_back(key);
        }
    }

    struct Batch {
        std::vector<size_t> keys;
        bool answered;
    };
    std::vector<Batch> batches_;
    std::vector<size_t> pending_;  // batches not yet answered, per key
    std::vector<bool> settled_;
};

}  // namespace mooncake
