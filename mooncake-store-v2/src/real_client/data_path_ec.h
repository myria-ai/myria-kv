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

// Erasure coding's reads in the data path (erasure-coding.md 5, 15.4): what a
// get keeps of its first query with EC on, and the decode jobs. Private to
// data_path.cpp and data_path_ec.cpp.
#pragma once

#include <cstdint>
#include <deque>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "mooncake_v2/common/error_code.h"
#include "mooncake_v2/legacy_master/wire_types.h"
#include "mooncake_v2/real_client/data_path.h"

namespace mooncake::v2::real_client {

// A key's LOCAL_DISK replica in a stripe (D0): its value at `offset` in a
// bucket that is the stripe's data member `own`, the others and the parity
// read to decode it.
struct DataPath::EcProtected {
    size_t replica = 0;  // in the key's list
    const lm::EcStripeView* stripe = nullptr;
    const std::vector<std::string>* peers = nullptr;  // the stripe's answer's
    size_t own = 0;
    uint64_t offset = 0;  // the value's, in its bucket's file
    uint64_t size = 0;    // the value's
};

// The answers of BatchGetReplicaListEc to a get (one per master asked), and
// per key what decoding it takes. On the IO thread of the get.
struct DataPath::EcGet {
    explicit EcGet(size_t n)
        : keys(n),
          prot(n),
          chosen(n, nullptr),
          direct(n, false),
          decoded(n, false) {}

    struct Answer {
        std::vector<lm::EcStripeView> stripes;
        std::vector<std::string> peers;
    };
    std::deque<Answer> answers;  // stable: the keys point into it
    struct Key {
        std::vector<lm::ReplicaLocation> locations;  // one per replica, or none
        const Answer* answer = nullptr;              // null: none asked
    };
    std::vector<Key> keys;
    // Per key: its protected replica (ChooseEc); the replica its first read
    // read; decoded without one (its host known down); decoded.
    std::vector<std::optional<EcProtected>> prot;
    std::vector<const lm::ReplicaDescriptor*> chosen;
    std::vector<bool> direct, decoded;

    // The answer for the batch's keys at `at` (all: null), `m` of them:
    // their locations kept, their replica lists returned.
    Results<lm::GetReplicaListResponse> Add(
        const std::vector<size_t>* at, size_t m,
        lm::BatchGetReplicaListEcResponse&& answer);
};

// The value of one key decoded (D3): the parity's range, as long as the
// value, then those of the other data members that reach the value
// (`length` up to the value's size: past a member's body, zeros).
struct DataPath::DecodeJob {
    size_t key = 0;
    std::vector<Part> parts;
    uint64_t size = 0;
    struct Range {
        const std::string* endpoint = nullptr;  // the member's real client
        bool local = false;  // this host's: read from the local engine
        uint64_t bucket_id = 0;
        uint32_t seal_tag = 0;
        uint64_t file_offset = 0;
        uint64_t length = 0;
        char* at = nullptr;  // in the decode staging
        ErrorCode result = ErrorCode::INTERNAL_ERROR;
    };
    std::vector<Range> ranges;
    uint64_t staging = 0;  // the decode staging its ranges take
    ErrorCode result = ErrorCode::INTERNAL_ERROR;
};

// A wave's range read whose owner may still write into its ranges
// (RangeReads::unsettled): their slots of the decode staging, quarantined
// once the wave is over.
struct DataPath::DecodeHold {
    std::string endpoint;
    lm::Uuid operation{0, 0};
    std::vector<Part> slots;
};

// A read failure that says its host or disk failed (R4): RPC_FAIL (its real
// client unreachable, or found so a moment ago), timeouts, TE's failures
// (memory read, handshake, a memory host's lease), disk read errors. Not
// OBJECT_NOT_FOUND (an eviction race) nor what a live owner answers of a
// request it does not take.
bool DecodeSignal(ErrorCode error);
// The host of an address (ip:port, [ip6]:port): without its port.
std::string_view HostPart(std::string_view endpoint);
// Where a replica is: the host of its memory's TE address, of its disk's
// real client.
std::string_view HostOf(const lm::ReplicaDescriptor& replica);

}  // namespace mooncake::v2::real_client
