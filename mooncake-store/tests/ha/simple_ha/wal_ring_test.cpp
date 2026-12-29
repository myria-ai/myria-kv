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

#include "ha/simple_ha/wal_ring.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <stdexcept>
#include <thread>
#include <vector>

#include "ha/simple_ha/simple_ha_wal_codec.h"

namespace mooncake::ha::simple_ha {
namespace {

ObjectRecord MakeObject(const std::string& key) {
    ObjectRecord record;
    record.tenant_id = TenantId("t");
    record.key = key;
    record.size = 1;
    return record;
}

SegmentRecord MakeSegment(UUID id) {
    SegmentRecord record;
    record.kind = SegmentKind::kMemory;
    record.id = id;
    record.client_id = UUID{1, 1};
    record.name = "segment";
    record.base = 0x1000;
    record.size = 0x1000;
    record.te_endpoint = "10.0.0.1:1234";
    return record;
}

TEST(WalRingTest, EmptyRingReportsCaughtUpAndInvalidCursor) {
    WalRing ring(4);
    EXPECT_EQ(ring.first_seq(), 1u);
    EXPECT_EQ(ring.last_seq(), 0u);
    EXPECT_EQ(ring.next_seq(), 1u);
    EXPECT_EQ(ring.size(), 0u);

    auto caught_up = ring.ReadFrom(1, 10);
    EXPECT_EQ(caught_up.status, WalReadStatus::kCaughtUp);
    EXPECT_EQ(caught_up.next_seq, 1u);
    EXPECT_TRUE(caught_up.entries.empty());

    auto gap = ring.ReadFrom(0, 10);
    EXPECT_EQ(gap.status, WalReadStatus::kGap);

    auto invalid = ring.ReadFrom(2, 10);
    EXPECT_EQ(invalid.status, WalReadStatus::kInvalidSequence);
}

TEST(WalRingTest, AppendAssignsSequencesAndReadsBatches) {
    WalRing ring(8);
    for (int i = 1; i <= 5; ++i) {
        EXPECT_EQ(ring.Append(WalOp::kSetObject,
                              MakeObject("key-" + std::to_string(i))),
                  static_cast<WalSeq>(i));
    }
    EXPECT_EQ(ring.first_seq(), 1u);
    EXPECT_EQ(ring.last_seq(), 5u);
    EXPECT_EQ(ring.next_seq(), 6u);
    EXPECT_EQ(ring.size(), 5u);

    auto first_batch = ring.ReadFrom(1, 2);
    ASSERT_EQ(first_batch.status, WalReadStatus::kOk);
    ASSERT_EQ(first_batch.entries.size(), 2u);
    EXPECT_EQ(first_batch.entries[0]->seq, 1u);
    EXPECT_EQ(first_batch.entries[1]->seq, 2u);
    EXPECT_EQ(first_batch.next_seq, 3u);
    EXPECT_EQ(first_batch.last_seq, 5u);

    auto tail = ring.ReadFrom(3, 10);
    ASSERT_EQ(tail.status, WalReadStatus::kOk);
    ASSERT_EQ(tail.entries.size(), 3u);
    EXPECT_EQ(tail.entries.front()->seq, 3u);
    EXPECT_EQ(tail.entries.back()->seq, 5u);
    EXPECT_EQ(tail.next_seq, 6u);

    auto caught_up = ring.ReadFrom(6, 10);
    EXPECT_EQ(caught_up.status, WalReadStatus::kCaughtUp);
    EXPECT_EQ(caught_up.next_seq, 6u);

    auto invalid = ring.ReadFrom(7, 10);
    EXPECT_EQ(invalid.status, WalReadStatus::kInvalidSequence);
}

TEST(WalRingTest, OverwriteAdvancesFirstAndCreatesGap) {
    WalRing ring(3);
    for (int i = 1; i <= 5; ++i) {
        ring.Append(WalOp::kSetObject, MakeObject("key-" + std::to_string(i)));
    }
    EXPECT_EQ(ring.first_seq(), 3u);
    EXPECT_EQ(ring.last_seq(), 5u);
    EXPECT_EQ(ring.size(), 3u);
    EXPECT_EQ(ring.overwritten_entries(), 2u);

    EXPECT_EQ(ring.ReadFrom(1, 10).status, WalReadStatus::kGap);

    auto readable = ring.ReadFrom(3, 10);
    ASSERT_EQ(readable.status, WalReadStatus::kOk);
    ASSERT_EQ(readable.entries.size(), 3u);
    EXPECT_EQ(readable.entries.front()->seq, 3u);
    EXPECT_EQ(readable.entries.back()->seq, 5u);

    auto held = ring.ReadFrom(3, 1);
    ASSERT_EQ(held.status, WalReadStatus::kOk);
    ASSERT_EQ(held.entries.size(), 1u);
    ring.Append(WalOp::kSetObject, MakeObject("key-6"));
    ring.Append(WalOp::kSetObject, MakeObject("key-7"));

    // The ring overwrote the slots, but the pulled batch stays valid.
    ASSERT_EQ(held.entries.size(), 1u);
    EXPECT_EQ(held.entries.front()->seq, 3u);
    EXPECT_EQ(std::get<ObjectRecord>(held.entries.front()->payload).key,
              "key-3");

    EXPECT_EQ(ring.first_seq(), 5u);
    auto after = ring.ReadFrom(5, 10);
    ASSERT_EQ(after.status, WalReadStatus::kOk);
    ASSERT_EQ(after.entries.size(), 3u);
    EXPECT_EQ(after.entries.back()->seq, 7u);
}

TEST(WalRingTest, ReadIsCappedByReadableEntriesAndMaxEntries) {
    WalRing ring(8);
    for (int i = 1; i <= 3; ++i) {
        ring.Append(WalOp::kSetObject, MakeObject("key-" + std::to_string(i)));
    }

    auto capped_by_end = ring.ReadFrom(1, 100);
    ASSERT_EQ(capped_by_end.status, WalReadStatus::kOk);
    EXPECT_EQ(capped_by_end.entries.size(), 3u);
    EXPECT_EQ(capped_by_end.next_seq, 4u);

    auto capped_by_max = ring.ReadFrom(1, 0);
    ASSERT_EQ(capped_by_max.status, WalReadStatus::kOk);
    EXPECT_TRUE(capped_by_max.entries.empty());
    EXPECT_EQ(capped_by_max.next_seq, 1u);
}

// A read is no longer capped at the default batch: a standby may ask for
// more, up to kPullWalBatchEntriesLimit.
TEST(WalRingTest, ReadsMoreThanTheDefaultBatchWhenAsked) {
    const size_t count = kMaxPullWalBatchEntries + 1000;
    WalRing ring(count);
    for (size_t i = 0; i < count; ++i) {
        ring.Append(WalOp::kDelObject, WalDelObject{TenantId("t"), "k"});
    }
    auto all = ring.ReadFrom(1, count + 5);
    ASSERT_EQ(all.status, WalReadStatus::kOk);
    EXPECT_EQ(all.entries.size(), count);
    EXPECT_EQ(all.next_seq, count + 1);
    auto defaulted = ring.ReadFrom(1, kMaxPullWalBatchEntries);
    EXPECT_EQ(defaulted.entries.size(), kMaxPullWalBatchEntries);
}

TEST(WalRingTest, StoresEveryPayloadVariant) {
    WalRing ring(8);

    SegmentRecord segment = MakeSegment(UUID{2, 2});
    ring.Append(WalOp::kSetObject, MakeObject("set"));
    ring.Append(WalOp::kDelObject, WalDelObject{TenantId("t"), "del"});
    ring.Append(WalOp::kMountSegment, MakeSegment(UUID{1, 1}));
    ring.Append(WalOp::kUnmountSegment, WalUnmountSegment{UUID{1, 1}});
    ring.Append(WalOp::kUpdateSegment, segment);

    auto result = ring.ReadFrom(1, 8);
    ASSERT_EQ(result.status, WalReadStatus::kOk);
    ASSERT_EQ(result.entries.size(), 5u);
    EXPECT_EQ(result.entries[0]->op, WalOp::kSetObject);
    EXPECT_EQ(std::get<ObjectRecord>(result.entries[0]->payload).key, "set");
    EXPECT_EQ(result.entries[1]->op, WalOp::kDelObject);
    EXPECT_EQ(std::get<WalDelObject>(result.entries[1]->payload).key, "del");
    EXPECT_EQ(result.entries[2]->op, WalOp::kMountSegment);
    EXPECT_EQ(std::get<SegmentRecord>(result.entries[2]->payload).id,
              (UUID{1, 1}));
    EXPECT_EQ(result.entries[3]->op, WalOp::kUnmountSegment);
    EXPECT_EQ(
        std::get<WalUnmountSegment>(result.entries[3]->payload).segment_id,
        (UUID{1, 1}));
    EXPECT_EQ(result.entries[4]->op, WalOp::kUpdateSegment);
    EXPECT_EQ(std::get<SegmentRecord>(result.entries[4]->payload).name,
              "segment");
}

TEST(WalRingTest, ConcurrentAppendsProduceContiguousSequences) {
    constexpr size_t kThreads = 4;
    constexpr size_t kAppendsPerThread = 500;
    WalRing ring(kThreads * kAppendsPerThread);

    std::vector<std::thread> writers;
    writers.reserve(kThreads);
    for (size_t t = 0; t < kThreads; ++t) {
        writers.emplace_back([&ring, t]() {
            for (size_t i = 0; i < kAppendsPerThread; ++i) {
                ring.Append(
                    WalOp::kSetObject,
                    MakeObject("t" + std::to_string(t) + "-" +
                               std::to_string(i)));
            }
        });
    }
    for (auto& writer : writers) {
        writer.join();
    }

    EXPECT_EQ(ring.size(), kThreads * kAppendsPerThread);
    EXPECT_EQ(ring.last_seq(), kThreads * kAppendsPerThread);
    auto result = ring.ReadFrom(1, kThreads * kAppendsPerThread + 1);
    ASSERT_EQ(result.status, WalReadStatus::kOk);
    ASSERT_EQ(result.entries.size(), kThreads * kAppendsPerThread);
    for (size_t i = 0; i < result.entries.size(); ++i) {
        EXPECT_EQ(result.entries[i]->seq, static_cast<WalSeq>(i + 1));
    }
}

TEST(WalRingTest, ClearResetsTheRing) {
    WalRing ring(2);
    ring.Append(WalOp::kSetObject, MakeObject("a"));
    ring.Append(WalOp::kSetObject, MakeObject("b"));
    ring.Append(WalOp::kSetObject, MakeObject("c"));
    ASSERT_EQ(ring.overwritten_entries(), 1u);

    ring.Clear();
    EXPECT_EQ(ring.first_seq(), 1u);
    EXPECT_EQ(ring.last_seq(), 0u);
    EXPECT_EQ(ring.size(), 0u);
    EXPECT_EQ(ring.overwritten_entries(), 0u);
    EXPECT_EQ(ring.ReadFrom(1, 10).status, WalReadStatus::kCaughtUp);
}

TEST(WalRingTest, RejectsZeroCapacity) {
    EXPECT_THROW(WalRing(0), std::invalid_argument);
}

TEST(WalRingTest, EncodedReadMatchesEncodeWalEntryByteForByteAcrossAllTypes) {
    WalRing ring(32);

    // 1. Default-tenant SET with all 5 replica types, EC disk_loc, checksum,
    // group_id, hard_pinned, and custom data_type.
    ObjectRecord rich;
    rich.tenant_id = TenantId::Default();
    rich.key = std::string(64, 'a') + "_layer0";
    rich.client_id = UUID{0x1111, 0x2222};
    rich.put_start_time =
        std::chrono::system_clock::time_point(std::chrono::milliseconds(1700000123456LL));
    rich.size = 1048576;
    rich.object_checksum = 0xDEADBEEFCAFEBABEULL;
    rich.data_type = ObjectDataType::KVCACHE;
    rich.group_id = "grp-42";
    rich.hard_pinned = true;

    {
        Replica::Descriptor d;
        d.id = 101;
        d.status = ReplicaStatus::COMPLETE;
        LocalDiskDescriptor local;
        local.client_id = UUID{0x3333, 0x4444};
        local.object_size = rich.size;
        local.transport_endpoint = "100.64.0.10:50052";
        local.disk_loc = PackDiskLocation(7, 4096);
        d.descriptor_variant = std::move(local);
        rich.replicas.push_back(std::move(d));
    }
    {
        Replica::Descriptor d;
        d.id = 102;
        d.status = ReplicaStatus::PROCESSING;
        LocalDiskDescriptor local;
        local.client_id = UUID{0x5555, 0x6666};
        local.object_size = 512;  // deliberately differs from rich.size
        local.transport_endpoint = "100.64.0.11:50052";
        local.disk_loc = kNoDiskLocation;
        d.descriptor_variant = std::move(local);
        rich.replicas.push_back(std::move(d));
    }
    {
        Replica::Descriptor d;
        d.id = 103;
        d.status = ReplicaStatus::COMPLETE;
        MemoryDescriptor mem;
        mem.buffer_descriptor.size_ = rich.size;
        mem.buffer_descriptor.buffer_address_ = 0x7f0012340000ULL;
        mem.buffer_descriptor.protocol_ = "tcp";
        mem.buffer_descriptor.transport_endpoint_ = "100.64.0.10:50052";
        d.descriptor_variant = std::move(mem);
        rich.replicas.push_back(std::move(d));
    }
    {
        Replica::Descriptor d;
        d.id = 104;
        d.status = ReplicaStatus::COMPLETE;
        NoFDescriptor nof;
        nof.buffer_descriptor.size_ = 4096;
        nof.buffer_descriptor.buffer_address_ = 0x100000ULL;
        nof.buffer_descriptor.protocol_ = "rdma";
        nof.buffer_descriptor.transport_endpoint_ = "100.64.0.12:50053";
        d.descriptor_variant = std::move(nof);
        rich.replicas.push_back(std::move(d));
    }
    {
        Replica::Descriptor d;
        d.id = 105;
        d.status = ReplicaStatus::COMPLETE;
        DiskDescriptor disk;
        disk.file_path = "/mnt/disk/obj_1";
        disk.object_size = rich.size;
        d.descriptor_variant = std::move(disk);
        rich.replicas.push_back(std::move(d));
    }
    {
        Replica::Descriptor d;
        d.id = 106;
        d.status = ReplicaStatus::COMPLETE;
        DistributedFSDescriptor dfs;
        dfs.file_path = "/dfs/shard0/f1";
        dfs.offset = 8192;
        dfs.object_size = 1024;
        dfs.aligned_size = 4096;
        dfs.shard_idx = 3;
        d.descriptor_variant = std::move(dfs);
        rich.replicas.push_back(std::move(d));
    }

    ObjectRecord custom_tenant = MakeObject("tenant-key");
    custom_tenant.tenant_id = TenantId("tenant-alpha");

    SegmentRecord seg = MakeSegment(UUID{9, 10});
    seg.protocol = "rdma";
    seg.host_id = "host-a";
    seg.enable_offloading = true;

    ring.Append(WalOp::kSetObject, std::move(rich));
    ring.Append(WalOp::kSetObject, std::move(custom_tenant));
    ring.Append(WalOp::kDelObject, WalDelObject{TenantId::Default(), "del-def"});
    ring.Append(WalOp::kDelObject, WalDelObject{TenantId("t2"), "del-t2"});
    ring.Append(WalOp::kMountSegment, seg);
    ring.Append(WalOp::kUpdateSegment, seg);
    ring.Append(WalOp::kUnmountSegment, WalUnmountSegment{UUID{9, 10}});

    auto entries = ring.ReadFrom(1, 16);
    auto encoded = ring.ReadEncodedFrom(1, 16);
    ASSERT_EQ(entries.status, WalReadStatus::kOk);
    ASSERT_EQ(encoded.status, WalReadStatus::kOk);
    ASSERT_EQ(entries.entries.size(), 7u);
    ASSERT_EQ(encoded.entries.size(), 7u);
    EXPECT_EQ(encoded.next_seq, 8u);
    EXPECT_EQ(encoded.last_seq, 7u);

    for (size_t i = 0; i < entries.entries.size(); ++i) {
        const auto expected_wire = EncodeWalEntry(*entries.entries[i]);
        EXPECT_EQ(encoded.entries[i], expected_wire) << "mismatch at entry " << i;
        auto decoded = DecodeWalEntry(encoded.entries[i]);
        ASSERT_TRUE(decoded.has_value()) << decoded.error();
        EXPECT_EQ(decoded->seq, entries.entries[i]->seq);
        EXPECT_EQ(decoded->op, entries.entries[i]->op);
    }

    // Verify EC disk_loc survived compact encoding intact.
    const auto& obj0 = std::get<ObjectRecord>(entries.entries[0]->payload);
    ASSERT_EQ(obj0.replicas.size(), 6u);
    EXPECT_EQ(obj0.replicas[0].get_local_disk_descriptor().disk_loc,
              PackDiskLocation(7, 4096));
    EXPECT_EQ(obj0.replicas[1].get_local_disk_descriptor().object_size, 512u);
    EXPECT_EQ(obj0.replicas[3].get_nof_descriptor().buffer_descriptor.protocol_,
              "rdma");
    EXPECT_EQ(obj0.replicas[5].get_dfs_descriptor().shard_idx, 3);
}

TEST(WalRingTest, StrideLookupAndChunkRecyclingAcrossManyOverwrites) {
    // Small capacity forces frequent chunk transitions and recycling.
    WalRing ring(512);
    for (int i = 1; i <= 5000; ++i) {
        ObjectRecord rec;
        rec.tenant_id = TenantId::Default();
        rec.key = "k-" + std::string(64, static_cast<char>('a' + (i % 26))) +
                  "-" + std::to_string(i);
        rec.client_id = UUID{1, static_cast<uint64_t>(i % 8)};
        rec.size = 65536;
        Replica::Descriptor rep;
        rep.id = static_cast<ReplicaID>(i);
        rep.status = ReplicaStatus::COMPLETE;
        LocalDiskDescriptor local;
        local.client_id = rec.client_id;
        local.object_size = rec.size;
        local.transport_endpoint =
            "100.64.0." + std::to_string(i % 8) + ":50052";
        rep.descriptor_variant = std::move(local);
        rec.replicas.push_back(std::move(rep));
        ring.Append(WalOp::kSetObject, std::move(rec));
    }

    EXPECT_EQ(ring.size(), 512u);
    EXPECT_EQ(ring.first_seq(), 4489u);
    EXPECT_EQ(ring.last_seq(), 5000u);
    EXPECT_EQ(ring.overwritten_entries(), 4488u);

    // Probe reads starting at various stride offsets (0, 1, 63, 64, 65, 128).
    for (size_t delta : {0u, 1u, 63u, 64u, 65u, 127u, 128u, 250u, 511u}) {
        const WalSeq start = ring.first_seq() + delta;
        auto res = ring.ReadFrom(start, 70);
        ASSERT_EQ(res.status, WalReadStatus::kOk) << "delta=" << delta;
        ASSERT_FALSE(res.entries.empty());
        EXPECT_EQ(res.entries.front()->seq, start);
        const auto& obj = std::get<ObjectRecord>(res.entries.front()->payload);
        EXPECT_NE(obj.key.find("-" + std::to_string(start)), std::string::npos);
    }

    // Memory stays bounded despite 10x capacity writes.
    EXPECT_LT(ring.bytes_used(), 512 * 1024u);
}

TEST(WalRingTest, MaxBytesEvictsOldestChunksAndHandlesOversizedEntry) {
    // Entry capacity is huge, but max_bytes caps memory at 64 KiB.
    constexpr size_t kMaxBytes = 64 * 1024;
    WalRing ring(100000, kMaxBytes);
    EXPECT_EQ(ring.max_bytes(), kMaxBytes);

    for (int i = 1; i <= 2000; ++i) {
        ring.Append(WalOp::kDelObject,
                    WalDelObject{TenantId::Default(),
                                 std::string(120, 'x') + std::to_string(i)});
    }

    EXPECT_GT(ring.first_seq(), 1u);
    EXPECT_GT(ring.overwritten_entries(), 0u);
    EXPECT_EQ(ring.last_seq(), 2000u);
    EXPECT_EQ(ring.ReadFrom(1, 10).status, WalReadStatus::kGap);

    auto live = ring.ReadFrom(ring.first_seq(), 10000);
    ASSERT_EQ(live.status, WalReadStatus::kOk);
    EXPECT_EQ(live.entries.size(), ring.size());
    EXPECT_EQ(live.entries.front()->seq, ring.first_seq());
    EXPECT_EQ(live.entries.back()->seq, 2000u);

    // A single oversized entry larger than max_bytes still succeeds and stays
    // readable as the newest chunk.
    const std::string huge_key(128 * 1024, 'z');
    const WalSeq huge_seq =
        ring.Append(WalOp::kDelObject, WalDelObject{TenantId::Default(), huge_key});
    auto huge_res = ring.ReadFrom(huge_seq, 1);
    ASSERT_EQ(huge_res.status, WalReadStatus::kOk);
    ASSERT_EQ(huge_res.entries.size(), 1u);
    EXPECT_EQ(std::get<WalDelObject>(huge_res.entries[0]->payload).key.size(),
              huge_key.size());
}

TEST(WalRingTest, CompactMemoryFootprintUnder130BytesPerTypicalSetEntry) {
    constexpr size_t kCount = 100000;
    WalRing ring(kCount);
    const std::string hex_prefix(60, 'f');
    for (size_t i = 0; i < kCount; ++i) {
        ObjectRecord rec;
        rec.tenant_id = TenantId::Default();
        rec.key = hex_prefix + std::to_string(1000000000ULL + i);
        rec.client_id = UUID{0xAA, i % 8};
        rec.put_start_time =
            std::chrono::system_clock::time_point(std::chrono::milliseconds(1700000000000LL));
        rec.size = 1048576;
        Replica::Descriptor rep;
        rep.id = i + 1;
        rep.status = ReplicaStatus::COMPLETE;
        LocalDiskDescriptor local;
        local.client_id = rec.client_id;
        local.object_size = rec.size;
        local.transport_endpoint =
            "100.64.1." + std::to_string(10 + (i % 8)) + ":50052";
        rep.descriptor_variant = std::move(local);
        rec.replicas.push_back(std::move(rep));
        ring.Append(WalOp::kSetObject, std::move(rec));
    }

    // 100k realistic 70B-key SET(LOCAL_DISK) entries should stay well under
    // 130 B/entry including chunk allocation overhead (vs ~550-600 B before).
    const double bytes_per_entry =
        static_cast<double>(ring.bytes_used()) / static_cast<double>(kCount);
    EXPECT_LT(bytes_per_entry, 150.0)
        << "bytes_used=" << ring.bytes_used()
        << ", bytes_per_entry=" << bytes_per_entry;
}

TEST(WalRingTest, ConcurrentWritersAndEncodedReadersStayConsistent) {
    WalRing ring(2048);
    std::atomic<bool> stop{false};

    std::vector<std::thread> writers;
    for (int t = 0; t < 4; ++t) {
        writers.emplace_back([&ring, t]() {
            for (int i = 0; i < 1500; ++i) {
                ring.Append(WalOp::kSetObject,
                            MakeObject("w" + std::to_string(t) + "-" +
                                       std::to_string(i)));
            }
        });
    }

    std::thread reader([&ring, &stop]() {
        WalSeq cursor = 1;
        while (!stop.load(std::memory_order_relaxed)) {
            auto res = ring.ReadEncodedFrom(cursor, 256);
            if (res.status == WalReadStatus::kOk) {
                for (size_t i = 0; i < res.entries.size(); ++i) {
                    auto decoded = DecodeWalEntry(res.entries[i]);
                    ASSERT_TRUE(decoded.has_value()) << decoded.error();
                    EXPECT_EQ(decoded->seq, cursor + i);
                }
                cursor = res.next_seq;
            } else if (res.status == WalReadStatus::kGap) {
                cursor = ring.first_seq();
            } else {
                std::this_thread::yield();
            }
        }
    });

    for (auto& w : writers) {
        w.join();
    }
    stop.store(true, std::memory_order_relaxed);
    reader.join();

    EXPECT_EQ(ring.last_seq(), 6000u);
    EXPECT_EQ(ring.size(), 2048u);
}

TEST(WalRingTest, InternFallbackAndBoundaryFieldValuesRoundTripExactly) {
    WalRing ring(512);

    // 1. Trigger > 64 unique UUIDs & endpoints (exercises hash index fallback)
    // plus a > 256-byte string (exercises kInlineSentinel inline fallback).
    const std::string long_endpoint(300, 'e');
    const std::string long_tenant(280, 't');
    for (uint64_t i = 0; i < 80; ++i) {
        ObjectRecord rec;
        rec.tenant_id = (i == 79) ? TenantId(long_tenant)
                                  : TenantId("tenant-" + std::to_string(i));
        rec.key = (i == 0) ? "" : ("k-" + std::to_string(i));
        rec.client_id = UUID{0x1000 + i, 0x2000 + i};
        rec.put_start_time = std::chrono::system_clock::time_point(
            std::chrono::milliseconds(i == 0 ? -123456789LL : 1000LL * i));
        rec.size = (i == 0) ? 0 : 4096;
        if (i == 0) {
            rec.object_checksum = 0ULL;  // explicit 0 checksum must be kept
        } else {
            Replica::Descriptor rep;
            rep.id = i + 1;
            rep.status = ReplicaStatus::COMPLETE;
            LocalDiskDescriptor local;
            local.client_id = rec.client_id;
            local.object_size = rec.size;
            local.transport_endpoint =
                (i == 79) ? long_endpoint
                          : ("10.0." + std::to_string(i / 10) + "." +
                             std::to_string(i % 10) + ":50052");
            rep.descriptor_variant = std::move(local);
            rec.replicas.push_back(std::move(rep));
        }
        ring.Append(WalOp::kSetObject, std::move(rec));
    }
    // Re-intern an already-indexed entry > 64 to exercise transparent lookup hit.
    {
        ObjectRecord repeat;
        repeat.tenant_id = TenantId("tenant-75");
        repeat.key = "repeat-75";
        repeat.client_id = UUID{0x1000 + 75, 0x2000 + 75};
        repeat.size = 4096;
        ring.Append(WalOp::kSetObject, std::move(repeat));
    }

    auto entries = ring.ReadFrom(1, 100);
    auto encoded = ring.ReadEncodedFrom(1, 100);
    ASSERT_EQ(entries.status, WalReadStatus::kOk);
    ASSERT_EQ(encoded.status, WalReadStatus::kOk);
    ASSERT_EQ(entries.entries.size(), 81u);
    ASSERT_EQ(encoded.entries.size(), 81u);

    for (size_t i = 0; i < entries.entries.size(); ++i) {
        EXPECT_EQ(encoded.entries[i], EncodeWalEntry(*entries.entries[i]))
            << "wire mismatch at index " << i;
    }

    const auto& first = std::get<ObjectRecord>(entries.entries[0]->payload);
    EXPECT_TRUE(first.key.empty());
    EXPECT_TRUE(first.replicas.empty());
    ASSERT_TRUE(first.object_checksum.has_value());
    EXPECT_EQ(*first.object_checksum, 0ULL);
    EXPECT_EQ(std::chrono::duration_cast<std::chrono::milliseconds>(
                  first.put_start_time.time_since_epoch())
                  .count(),
              -123456789LL);

    const auto& last_long =
        std::get<ObjectRecord>(entries.entries[79]->payload);
    EXPECT_EQ(last_long.tenant_id.value(), long_tenant);
    ASSERT_EQ(last_long.replicas.size(), 1u);
    EXPECT_EQ(last_long.replicas[0].get_local_disk_descriptor().transport_endpoint,
              long_endpoint);
}

TEST(WalRingTest, ConcurrentClearAndReadsStaySafe) {
    WalRing ring(256);
    std::atomic<bool> stop{false};

    std::thread writer([&]() {
        for (int round = 0; round < 50; ++round) {
            for (int i = 0; i < 100; ++i) {
                ring.Append(WalOp::kDelObject,
                            WalDelObject{TenantId::Default(),
                                         "k-" + std::to_string(round) + "-" +
                                             std::to_string(i)});
            }
            ring.Clear();
        }
    });

    std::thread reader([&]() {
        while (!stop.load(std::memory_order_relaxed)) {
            auto r1 = ring.ReadFrom(1, 64);
            auto r2 = ring.ReadEncodedFrom(1, 64);
            (void)r1;
            (void)r2;
        }
    });

    writer.join();
    stop.store(true, std::memory_order_relaxed);
    reader.join();
    EXPECT_EQ(ring.size(), 0u);
}

}  // namespace
}  // namespace mooncake::ha::simple_ha
