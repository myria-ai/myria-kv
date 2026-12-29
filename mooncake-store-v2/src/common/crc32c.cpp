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

// Copied from mooncake-store/include/crc32c.h @ 5039f673 (the table), with
// an SSE4.2 path added that runs three blocks at a time and combines them
// the way zlib's crc32_combine does.
#include "mooncake_v2/common/crc32c.h"

#include <array>
#include <cstring>

#if defined(__x86_64__)
#include <nmmintrin.h>
#endif

namespace mooncake::v2 {
namespace {

constexpr std::array<uint32_t, 256> kTable = [] {
    std::array<uint32_t, 256> t{};
    for (uint32_t i = 0; i < 256; ++i) {
        uint32_t c = i;
        for (int k = 0; k < 8; ++k) {
            c = (c & 1) ? (0x82F63B78u ^ (c >> 1)) : (c >> 1);
        }
        t[i] = c;
    }
    return t;
}();

uint32_t ExtendTable(uint32_t v, const uint8_t* p, size_t len) {
    for (size_t i = 0; i < len; ++i) {
        v = kTable[(v ^ p[i]) & 0xFF] ^ (v >> 8);
    }
    return v;
}

// Combining crcs of adjacent blocks (zlib's crc32_combine): the register
// after A || B, started from s, is shift(crc(s, A), |B|) ^ crc(0, B), and
// shifting by n bytes multiplies by x^(8n) modulo the polynomial. Polynomials
// are bit-reflected, as the crc is: bit 31 is x^0.
constexpr uint32_t kPoly = 0x82F63B78u;

constexpr uint32_t MulModP(uint32_t a, uint32_t b) {
    uint32_t m = 1u << 31, p = 0;
    for (;;) {
        if (a & m) {
            p ^= b;
            if ((a & (m - 1)) == 0) break;
        }
        m >>= 1;
        b = (b & 1) ? (b >> 1) ^ kPoly : b >> 1;
    }
    return p;
}

// kX2n[k] = x^(2^k) mod P.
constexpr std::array<uint32_t, 32> kX2n = [] {
    std::array<uint32_t, 32> t{};
    t[0] = 1u << 30;  // x^1
    for (size_t k = 1; k < t.size(); ++k) t[k] = MulModP(t[k - 1], t[k - 1]);
    return t;
}();

#if defined(__x86_64__)
// Three blocks at a time: crc32 has a latency of 3 cycles and a throughput
// of 1, so three independent chains keep it busy where one chain waits.
// Blocks are powers of two from kMaxLog down to kMinLog bytes.
constexpr int kMinLog = 8, kMaxLog = 16;

__attribute__((target("sse4.2"))) uint32_t ExtendSse42(uint32_t v,
                                                       const uint8_t* p,
                                                       size_t len) {
    for (int log = kMaxLog; log >= kMinLog; --log) {
        const size_t block = size_t{1} << log;
        while (len >= 3 * block) {
            uint64_t a = v, b = 0, c = 0;
            const uint8_t* x = p;
            const uint8_t* y = p + block;
            const uint8_t* z = p + 2 * block;
            for (size_t i = 0; i < block; i += 8) {
                uint64_t wx, wy, wz;
                std::memcpy(&wx, x + i, 8);
                std::memcpy(&wy, y + i, 8);
                std::memcpy(&wz, z + i, 8);
                a = _mm_crc32_u64(a, wx);
                b = _mm_crc32_u64(b, wy);
                c = _mm_crc32_u64(c, wz);
            }
            // Shift a past two blocks and b past one: x^(8 * block) is
            // x^(2^(log + 3)).
            v = MulModP(kX2n[log + 4], static_cast<uint32_t>(a)) ^
                MulModP(kX2n[log + 3], static_cast<uint32_t>(b)) ^
                static_cast<uint32_t>(c);
            p += 3 * block;
            len -= 3 * block;
        }
    }
    uint64_t v64 = v;
    while (len >= 8) {
        uint64_t word;
        std::memcpy(&word, p, sizeof(word));
        v64 = _mm_crc32_u64(v64, word);
        p += 8;
        len -= 8;
    }
    v = static_cast<uint32_t>(v64);
    while (len > 0) {
        v = _mm_crc32_u8(v, *p++);
        --len;
    }
    return v;
}

const bool kHasSse42 = __builtin_cpu_supports("sse4.2");
#endif

}  // namespace

uint32_t Crc32cExtend(uint32_t crc, const void* data, size_t len) {
    const auto* p = static_cast<const uint8_t*>(data);
    uint32_t v = crc ^ 0xFFFFFFFFu;
#if defined(__x86_64__)
    v = kHasSse42 ? ExtendSse42(v, p, len) : ExtendTable(v, p, len);
#else
    v = ExtendTable(v, p, len);
#endif
    return v ^ 0xFFFFFFFFu;
}

}  // namespace mooncake::v2
