// Unit tests for offload_backup_read.h: the Backup Read policy (fixed
// threshold), the trigger and the per-key settlement of a race.

#include "offload_backup_read.h"

#include <gtest/gtest.h>

#include <chrono>
#include <vector>

namespace mooncake {
namespace {

using std::chrono::milliseconds;

// The threshold is the same for every read: 1 s by default, or the one
// given; a value that is not positive falls back to the default.
TEST(OffloadBackupReadPolicyTest, FixedThreshold) {
    const OffloadBackupReadPolicy policy(true);
    EXPECT_TRUE(policy.enabled());
    EXPECT_EQ(policy.threshold(), milliseconds(1000));
    EXPECT_EQ(OffloadBackupReadPolicy(true, milliseconds(250)).threshold(),
              milliseconds(250));
    EXPECT_EQ(OffloadBackupReadPolicy(true, milliseconds(0)).threshold(),
              milliseconds(1000));
    EXPECT_EQ(OffloadBackupReadPolicy(true, milliseconds(-5)).threshold(),
              milliseconds(1000));
    EXPECT_FALSE(OffloadBackupReadPolicy(false).enabled());
}

// The first batch to answer is read from first; the batch that answers
// later is read from only for the keys the first one did not cover, and both
// batches are releasable once every key is settled.
TEST(OffloadReadRaceTest, FirstSuccessWinsPerKey) {
    OffloadReadRace race;
    const size_t primary = race.AddBatch({0, 1, 2});
    const size_t backup = race.AddBatch({0, 1});
    std::vector<size_t> failed;
    EXPECT_EQ(race.Answer(backup, true, &failed), (std::vector<size_t>{0, 1}));
    // Answering is not enough: a key settles once it has been read.
    EXPECT_FALSE(race.IsSettled(0));
    race.Read(0, true, &failed);
    race.Read(1, true, &failed);
    EXPECT_TRUE(race.Releasable(backup));
    EXPECT_FALSE(race.Releasable(primary));
    EXPECT_FALSE(race.AllSettled());
    EXPECT_EQ(race.Answer(primary, true, &failed), (std::vector<size_t>{2}));
    race.Read(2, true, &failed);
    EXPECT_TRUE(race.AllSettled());
    EXPECT_TRUE(race.Releasable(primary));
    EXPECT_TRUE(failed.empty());
}

// A failed answer settles a key only when no other batch can answer it.
TEST(OffloadReadRaceTest, FailureWaitsForTheOtherSide) {
    OffloadReadRace race;
    const size_t primary = race.AddBatch({0, 1});
    const size_t backup = race.AddBatch({0});
    std::vector<size_t> failed;
    EXPECT_TRUE(race.Answer(backup, false, &failed).empty());
    EXPECT_TRUE(failed.empty());
    EXPECT_FALSE(race.IsSettled(0));
    EXPECT_TRUE(race.Answer(primary, false, &failed).empty());
    EXPECT_EQ(failed, (std::vector<size_t>{0, 1}));
    EXPECT_TRUE(race.AllSettled());
}

// The backup answers first but its second phase fails: the key is not given
// up, the slower primary is still read from, and the primary batch stays
// needed until then.
TEST(OffloadReadRaceTest, FailedReadFallsBackToTheSlowerBatch) {
    OffloadReadRace race;
    const size_t primary = race.AddBatch({0, 1});
    const size_t backup = race.AddBatch({0});
    std::vector<size_t> failed;
    EXPECT_EQ(race.Answer(backup, true, &failed), (std::vector<size_t>{0}));
    race.Read(0, false, &failed);
    EXPECT_TRUE(failed.empty());
    EXPECT_FALSE(race.IsSettled(0));
    EXPECT_FALSE(race.Releasable(primary));
    EXPECT_EQ(race.Answer(primary, true, &failed), (std::vector<size_t>{0, 1}));
    race.Read(0, true, &failed);
    race.Read(1, true, &failed);
    EXPECT_TRUE(race.AllSettled());
    EXPECT_TRUE(failed.empty());
}

// A read that fails on the last batch able to answer the key fails the key.
TEST(OffloadReadRaceTest, FailedReadOnTheLastBatchFailsTheKey) {
    OffloadReadRace race;
    const size_t primary = race.AddBatch({0});
    const size_t backup = race.AddBatch({0});
    std::vector<size_t> failed;
    EXPECT_TRUE(race.Answer(primary, false, &failed).empty());
    EXPECT_TRUE(failed.empty());
    EXPECT_EQ(race.Answer(backup, true, &failed), (std::vector<size_t>{0}));
    race.Read(0, false, &failed);
    EXPECT_EQ(failed, (std::vector<size_t>{0}));
    EXPECT_TRUE(race.AllSettled());
}

// A primary still running is hedged; one that failed is backed up at once
// (before the threshold, as a crashed owner fails within milliseconds); one
// that succeeded is not.
TEST(BackupTriggerTest, SlowOrFailedPrimaryIsBackedUp) {
    EXPECT_EQ(BackupTriggerOf(/*primary_answered=*/false,
                              /*primary_succeeded=*/false),
              BackupTrigger::kSlow);
    EXPECT_EQ(BackupTriggerOf(true, false), BackupTrigger::kFailed);
    EXPECT_EQ(BackupTriggerOf(true, true), BackupTrigger::kNone);
}

// A primary that failed before the backup was sent: the backup batch is
// added after the failure is known, and the key is read from it.
TEST(OffloadReadRaceTest, BackupAfterAFailedPrimaryServesTheKey) {
    OffloadReadRace race;
    const size_t primary = race.AddBatch({0, 1});
    const size_t backup = race.AddBatch({0});  // key 1 has no backup
    std::vector<size_t> failed;
    EXPECT_TRUE(race.Answer(primary, false, &failed).empty());
    EXPECT_EQ(failed, (std::vector<size_t>{1}));
    EXPECT_FALSE(race.IsSettled(0));
    EXPECT_EQ(race.Answer(backup, true, &failed), (std::vector<size_t>{0}));
    race.Read(0, true, &failed);
    EXPECT_TRUE(race.AllSettled());
    EXPECT_EQ(failed, (std::vector<size_t>{1}));
}

}  // namespace
}  // namespace mooncake
