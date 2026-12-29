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

#include "mooncake_v2/real_client/ec_agent.h"

#include <sys/mman.h>

#include <algorithm>
#include <cinttypes>
#include <cstdio>
#include <cstring>
#include <future>
#include <limits>

#include <async_simple/Executor.h>
#include <async_simple/coro/Collect.h>
#include <glog/logging.h>

#include "local_engine/bucket_format.h"
#include "mooncake_v2/common/crc32c.h"
#include "mooncake_v2/local_engine/local_engine_coro.h"
#include "mooncake_v2/real_client/disk_tier.h"
#include "real_client/staging_pool.h"
#include "transfer_engine.h"

namespace mooncake::v2::real_client {

namespace le = local_engine;
using async_simple::coro::Lazy;
using Clock = std::chrono::steady_clock;

// ------------------------------------------------------------------ ec

namespace ec {

namespace {

constexpr size_t kMemberFixedBytes = 16 + 8 + 8 + 4 + 8 + 8 + 2;
constexpr size_t kHeaderFixedBytes = kParityPrefixBytes + 16 + 16 + 4;
// More members than a stripe has (N is at most 16): a header that says so
// is not one.
constexpr uint32_t kMaxMembers = 1024;

uint64_t AlignUp(uint64_t n, uint64_t a) { return (n + a - 1) / a * a; }

template <typename T>
void Put(char*& p, T v) {
    std::memcpy(p, &v, sizeof(v));
    p += sizeof(v);
}

// Reads from a bounded view; false once past its end.
class Reader {
   public:
    explicit Reader(std::string_view in) : in_(in) {}
    template <typename T>
    bool Get(T& v) {
        if (in_.size() - at_ < sizeof(T)) return false;
        std::memcpy(&v, in_.data() + at_, sizeof(T));
        at_ += sizeof(T);
        return true;
    }
    bool Get(std::string& s, size_t n) {
        if (in_.size() - at_ < n) return false;
        s.assign(in_.data() + at_, n);
        at_ += n;
        return true;
    }
    size_t at() const { return at_; }

   private:
    std::string_view in_;
    size_t at_ = 0;
};

std::optional<uint64_t> Hex16(std::string_view s) {
    uint64_t v = 0;
    for (char c : s) {
        int d;
        if (c >= '0' && c <= '9') {
            d = c - '0';
        } else if (c >= 'a' && c <= 'f') {
            d = c - 'a' + 10;
        } else {
            return std::nullopt;
        }
        v = v << 4 | static_cast<uint64_t>(d);
    }
    return v;
}

}  // namespace

std::string ParityKey(const lm::EcStripeId& stripe) {
    char hex[33];
    std::snprintf(hex, sizeof(hex), "%016" PRIx64 "%016" PRIx64, stripe.epoch,
                  stripe.seq);
    std::string key(kParityKeyPrefix);
    key.append(hex, 32);
    return key;
}

std::optional<lm::EcStripeId> ParityStripe(std::string_view key) {
    if (key.size() != kParityKeyPrefix.size() + 32 ||
        key.substr(0, kParityKeyPrefix.size()) != kParityKeyPrefix) {
        return std::nullopt;
    }
    auto epoch = Hex16(key.substr(kParityKeyPrefix.size(), 16));
    auto seq = Hex16(key.substr(kParityKeyPrefix.size() + 16, 16));
    if (!epoch || !seq) return std::nullopt;
    return lm::EcStripeId{.epoch = *epoch, .seq = *seq};
}

size_t ParityHeaderBytes(const ParityHeader& header) {
    size_t n = kHeaderFixedBytes;
    for (const auto& m : header.members) {
        n += kMemberFixedBytes + m.endpoint.size();
    }
    return n;
}

uint64_t LayOutParity(ParityHeader& header) {
    uint64_t at = ParityHeaderBytes(header);
    header.xor_len = 0;
    for (auto& m : header.members) {
        m.meta_off = at;
        at += m.meta_len;
        header.xor_len = std::max(header.xor_len, m.body_len);
    }
    header.xor_off = AlignUp(at, kParityAlign);
    return header.xor_off + header.xor_len;
}

void EncodeParityHeader(const ParityHeader& header, char* out) {
    char* p = out + kParityPrefixBytes;
    Put(p, header.stripe.epoch);
    Put(p, header.stripe.seq);
    Put(p, header.xor_off);
    Put(p, header.xor_len);
    Put(p, static_cast<uint32_t>(header.members.size()));
    for (const auto& m : header.members) {
        Put(p, m.client_id.first);
        Put(p, m.client_id.second);
        Put(p, m.bucket_id);
        Put(p, m.body_len);
        Put(p, m.seal_tag);
        Put(p, m.meta_off);
        Put(p, m.meta_len);
        Put(p, static_cast<uint16_t>(m.endpoint.size()));
        std::memcpy(p, m.endpoint.data(), m.endpoint.size());
        p += m.endpoint.size();
    }
    const auto length = static_cast<uint32_t>(p - out);
    char* q = out;
    Put(q, kParityMagic);
    Put(q, kParityFormat);
    Put(q, length);
    Put(q, Crc32c(out + kParityPrefixBytes, length - kParityPrefixBytes));
}

std::optional<uint32_t> ParityHeaderLength(std::string_view prefix) {
    Reader r(prefix);
    uint32_t magic = 0, format = 0, length = 0;
    if (!r.Get(magic) || !r.Get(format) || !r.Get(length) ||
        magic != kParityMagic || format != kParityFormat ||
        length < kHeaderFixedBytes) {
        return std::nullopt;
    }
    return length;
}

std::optional<ParityHeader> DecodeParityHeader(std::string_view bytes) {
    const auto length = ParityHeaderLength(bytes);
    if (!length || bytes.size() < *length) return std::nullopt;
    bytes = bytes.substr(0, *length);
    Reader r(bytes);
    uint32_t magic, format, len, crc, count;
    ParityHeader h;
    if (!r.Get(magic) || !r.Get(format) || !r.Get(len) || !r.Get(crc) ||
        crc != Crc32c(bytes.data() + kParityPrefixBytes,
                      bytes.size() - kParityPrefixBytes) ||
        !r.Get(h.stripe.epoch) || !r.Get(h.stripe.seq) || !r.Get(h.xor_off) ||
        !r.Get(h.xor_len) || !r.Get(count) || count > kMaxMembers) {
        return std::nullopt;
    }
    h.members.resize(count);
    for (auto& m : h.members) {
        uint16_t endpoint = 0;
        if (!r.Get(m.client_id.first) || !r.Get(m.client_id.second) ||
            !r.Get(m.bucket_id) || !r.Get(m.body_len) || !r.Get(m.seal_tag) ||
            !r.Get(m.meta_off) || !r.Get(m.meta_len) || !r.Get(endpoint) ||
            !r.Get(m.endpoint, endpoint)) {
            return std::nullopt;
        }
    }
    if (r.at() != bytes.size() || h.xor_off % kParityAlign != 0) {
        return std::nullopt;
    }
    return h;
}

void XorInto(char* __restrict dst, const char* __restrict src, size_t n) {
    size_t i = 0;
    for (; i + 8 <= n; i += 8) {
        uint64_t a, b;
        std::memcpy(&a, dst + i, 8);
        std::memcpy(&b, src + i, 8);
        a ^= b;
        std::memcpy(dst + i, &a, 8);
    }
    for (; i < n; ++i) dst[i] ^= src[i];
}

void Outbox::Compact() {
    // The entries cancelled out, dropped; the others' sequence numbers anew.
    std::deque<Entry> kept;
    for (auto& e : entries_) {
        if (!e.cancelled) kept.push_back(std::move(e));
    }
    entries_ = std::move(kept);
    unsent_sealed_.clear();
    for (size_t i = 0; i < entries_.size(); ++i) {
        const auto& e = entries_[i].event;
        if (e.type == lm::kEcEventSealed && !e.bucket.parity &&
            !entries_[i].sent) {
            unsent_sealed_[e.bucket.bucket_id] = front_seq_ + i;
        }
    }
}

bool Outbox::Sealed(const lm::EcBucketInfo& bucket) {
    if (entries_.size() >= 2 * limit_) Compact();
    if (Full()) {
        Clear();
        return false;
    }
    // A parity bucket's is never cancelled by its Gone: both are told, in
    // order. Its encode's result goes apart from the events: without them
    // the master would take the stripe for live with its parity gone.
    if (!bucket.parity) {
        unsent_sealed_[bucket.bucket_id] = front_seq_ + entries_.size();
    }
    entries_.push_back(
        {.event = {.type = lm::kEcEventSealed, .bucket = bucket}});
    ++live_;
    return true;
}

bool Outbox::Gone(uint64_t bucket_id) {
    // Both unsent: the master never hears of the bucket.
    if (auto it = unsent_sealed_.find(bucket_id); it != unsent_sealed_.end()) {
        entries_[it->second - front_seq_].cancelled = true;
        --live_;
        unsent_sealed_.erase(it);
        return true;
    }
    if (entries_.size() >= 2 * limit_) Compact();
    if (Full()) {
        Clear();
        return false;
    }
    entries_.push_back({.event = {.type = lm::kEcEventGone,
                                  .bucket = {.bucket_id = bucket_id}}});
    ++live_;
    return true;
}

std::vector<lm::EcEvent> Outbox::Take(size_t max) {
    std::vector<lm::EcEvent> out;
    while (!entries_.empty() &&
           (out.size() < max || entries_.front().cancelled)) {
        Entry& e = entries_.front();
        if (!e.cancelled) {
            if (e.event.type == lm::kEcEventSealed) {
                auto it = unsent_sealed_.find(e.event.bucket.bucket_id);
                if (it != unsent_sealed_.end() && it->second == front_seq_) {
                    unsent_sealed_.erase(it);
                }
            }
            out.push_back(std::move(e.event));
            --live_;
        }
        entries_.pop_front();
        ++front_seq_;
    }
    return out;
}

void Outbox::PutBack(std::vector<lm::EcEvent> events) {
    // Sent once: never cancelled from now on (the master may have them).
    for (auto it = events.rbegin(); it != events.rend(); ++it) {
        entries_.push_front({.event = std::move(*it), .sent = true});
        --front_seq_;
        ++live_;
    }
}

void Outbox::Clear() {
    entries_.clear();
    unsent_sealed_.clear();
    live_ = 0;
}

Pacer::Clock::duration Pacer::Of(uint64_t bytes) const {
    return std::chrono::duration_cast<Clock::duration>(
        std::chrono::duration<double>(static_cast<double>(bytes) /
                                      static_cast<double>(rate_)));
}

Pacer::Clock::duration Pacer::Take(Clock::time_point now, uint64_t bytes) {
    // Its turn: once those before it are, at the rate; past what the burst
    // lets go at once, waited for.
    const Clock::time_point due = std::max(next_, now);
    next_ = due + Of(bytes);
    const Clock::duration ahead = due - now;
    const Clock::duration burst = Of(burst_);
    return ahead > burst ? ahead - burst : Clock::duration::zero();
}

}  // namespace ec

// ------------------------------------------------------------- EcAgent

namespace {

int64_t Ms(std::chrono::system_clock::time_point t) {
    if (t == std::chrono::system_clock::time_point::min()) return 0;
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               t.time_since_epoch())
        .count();
}

int64_t NowMs() { return Ms(std::chrono::system_clock::now()); }

std::string Hex(uint64_t v) {
    char buf[17];
    std::snprintf(buf, sizeof(buf), "%016" PRIx64, v);
    return buf;
}

std::string ToString(const lm::EcStripeId& s) {
    return Hex(s.epoch) + Hex(s.seq);
}

size_t TypeIndex(uint8_t type) {
    return type >= lm::kEcTaskEncode && type <= lm::kEcTaskDeleteBucket ? type
                                                                        : 0;
}

std::chrono::milliseconds Until(Clock::time_point t) {
    const auto left = t - Clock::now();
    if (left <= Clock::duration::zero()) return std::chrono::milliseconds(0);
    return std::chrono::ceil<std::chrono::milliseconds>(left);
}

// A full report's estimate of what an event and a parity's header weigh on
// the wire, for its pages.
constexpr size_t kEventBytes = 64;
size_t HeaderBytes(const lm::EcParityHeader& h) {
    size_t n = 64;
    for (const auto& m : h.members) n += 72 + m.endpoint.size();
    return n;
}

}  // namespace

struct EcAgent::Job {
    lm::EcTask task;
    uint64_t epoch = 0;  // of the response it came in
    Clock::time_point deadline = Clock::time_point::max();
    // Its epoch is over, EC is off, or the client stops: no result, and
    // what it wrote goes.
    std::atomic<bool> abandoned{false};
    bool Over() const { return abandoned.load() || Clock::now() >= deadline; }
    ErrorCode WhyOver() const {
        return abandoned.load() ? ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS
                                : ErrorCode::LEASE_EXPIRED;
    }
};

struct EcAgent::Parity {
    lm::EcStripeId stripe;
    le::BucketInfo bucket;      // its bucket, as sealed or listed
    uint64_t value_offset = 0;  // the value's, in the bucket's file
    ec::ParityHeader header;
    int64_t last_access_ms = 0;
    bool deleting = false;  // not reported: going
    // The encode whose result the master has not taken yet; 0: none.
    uint64_t pending_task = 0;
};

// One pass over the bodies of an encode's members, or of the members a
// rebuild XORs into the parity.
struct EcAgent::Round {
    char* acc = nullptr;  // the value
    uint64_t xor_off = 0, xor_len = 0;
    // Per chunk of the XOR body: written by its first member, on the XOR
    // worker; the others XORed in.
    std::vector<uint8_t> init;
    // Per member of the task: how much of its body is read, the next chunk
    // to read, and why it failed.
    std::vector<uint64_t> length;
    std::vector<uint64_t> next;
    std::vector<ErrorCode> failed;
    uint64_t read_bytes = 0;
};

struct EcAgent::Found {
    lm::EcStripeId stripe;
    uint64_t bucket_id = 0, offset = 0, size = 0;
    int64_t last_access_ms = 0;
};

namespace {

lm::EcParityHeader WireHeader(const lm::EcStripeId& stripe,
                              const le::BucketInfo& bucket,
                              uint64_t value_offset,
                              const ec::ParityHeader& header) {
    lm::EcParityHeader h{.id = stripe,
                         .members = {},
                         .parity_bucket_id = bucket.bucket_id,
                         .parity_offset = value_offset + header.xor_off,
                         .parity_seal_tag = bucket.seal_tag,
                         .xor_len = header.xor_len};
    for (const auto& m : header.members) {
        h.members.push_back({.client_id = m.client_id,
                             .endpoint = m.endpoint,
                             .bucket_id = m.bucket_id,
                             .body_len = m.body_len,
                             .seal_tag = m.seal_tag,
                             .meta_off_in_parity = value_offset + m.meta_off,
                             .meta_len = m.meta_len});
    }
    return h;
}

lm::EcBucketInfo InfoOf(const le::BucketInfo& b) {
    return {.bucket_id = b.bucket_id,
            .body_len = b.body_len,
            .meta_len = b.meta_len,
            .seal_tag = b.seal_tag,
            .seal_time_ms = Ms(b.seal_time)};
}

}  // namespace

EcAgent::EcAgent(Options options, MasterSession* session,
                 le::LocalEngine* engine, DataPath* data,
                 TransferEngine* transfer_engine, WorkerPool* blocking,
                 coro_io::ExecutorWrapper<>* control)
    : options_(std::move(options)),
      session_(session),
      engine_(engine),
      data_(data),
      te_(transfer_engine),
      blocking_(blocking),
      control_(control),
      master_(session->client_id(), control),
      sleeper_(control),
      task_sleeper_(control),
      outbox_(options_.outbox_limit) {
    master_.set_observer(session->rpc_observer());
}

EcAgent::~EcAgent() { Stop(); }

void EcAgent::Spawn(Lazy<void> lazy) {
    in_flight_.Enter();
    std::move(lazy).via(control_).start([this](auto&&) { in_flight_.Leave(); });
}

void EcAgent::Start() {
    if (started_) return;
    started_ = true;
    Spawn(Run());
}

void EcAgent::Stop() {
    if (!started_ || stopped_) return;
    stopped_ = true;
    stopping_ = true;
    data_->SetEcReads(false);
    std::promise<void> woken;
    control_->schedule([&] {
        sleeper_.Stop();
        task_sleeper_.Stop();
        for (auto& [id, job] : jobs_) job->abandoned = true;
        // A heartbeat waiting for a master gone silent fails now.
        master_.Close();
        woken.set_value();
    });
    woken.get_future().wait();
    in_flight_.WaitIdle();
    engine_->SetBucketObserver(nullptr);
    {
        std::lock_guard lock(mutex_);
        observing_ = false;
    }
    active_ = false;
    if (xor_) xor_->Stop();
    FreeAccumulators();
    // What members may still write into stays out of use: the chunks go.
    if (recv_) data_->DropQuarantine(recv_.get());
    if (recv_registered_) {
        te_->unregisterLocalMemory(recv_->base());
        recv_registered_ = false;
    }
    recv_.reset();
}

void EcAgent::LeaderChanged(const master_router::Route& route) {
    if (route.leader.empty() || stopping_ ||
        route.cluster_id != session_->home_cluster_id()) {
        return;
    }
    control_->schedule([this, leader = route.leader] {
        if (stopping_) return;
        if (leader == left_) left_.clear();  // leading again
        if (!master_.address().empty() && master_.address() != leader) {
            left_ = master_.address();
            master_.Close();
            // EC on: the outbox cleared, a full report from scratch to the
            // new leader (3.1.2, M7), one under way given up.
            if (active_) {
                need_full_ = true;
                restart_report_ = true;
            }
        }
        // Off: probed now (section 10).
        beat_now_ = true;
        sleeper_.Wake();
    });
}

Lazy<lm::MasterClient*> EcAgent::Master() {
    // As DiskTier's: its own connection to the session's master, which a
    // master without EcHeartbeat closes at each probe.
    const auto state = session_->GetState();
    if (state.master_address.empty() || state.master_address == left_) {
        co_return &master_;
    }
    if (generation_ != state.reconnects) {
        generation_ = state.reconnects;
        co_await master_.Connect(state.master_address, /*force=*/true);
    } else if (!master_.connected() ||
               master_.address() != state.master_address) {
        co_await master_.Connect(state.master_address);
    }
    co_return &master_;
}

lm::EcHeartbeatRequest EcAgent::Request() const {
    return lm::EcHeartbeatRequest{.client_id = session_->client_id(),
                                  .rpc_endpoint = options_.endpoint,
                                  .ec_epoch_seen = epoch_.load()};
}

// ------------------------------------------------------ the heartbeat

Lazy<void> EcAgent::Run() {
    auto retry = options_.retry;
    while (!stopping_) {
        if (!active_) {
            const auto wait = co_await Probe();
            if (active_ || stopping_) continue;
            const auto until = Clock::now() + wait;
            while (!stopping_ && !beat_now_ && Clock::now() < until) {
                if (!co_await sleeper_.Sleep(Until(until))) break;
            }
            beat_now_ = false;
            continue;
        }
        {
            std::lock_guard lock(mutex_);
            if (overflowed_) need_full_ = true;
        }
        bool answered = false;
        if (need_full_) {
            answered = co_await FullReport();
        } else {
            answered = co_await Beat();
        }
        if (!active_ || stopping_) continue;
        if (answered) {
            retry = options_.retry;
            // A full report to start again (a new epoch): at once.
            if (!need_full_) co_await WaitForBeat();
            continue;
        }
        // Not taken: again after a while, sooner at a new leader.
        const auto until = Clock::now() + retry;
        retry = std::min(retry * 2, options_.idle_interval);
        while (!stopping_ && active_ && !beat_now_ && Clock::now() < until) {
            if (!co_await sleeper_.Sleep(Until(until))) break;
        }
        beat_now_ = false;
    }
}

bool EcAgent::HasWork() const {
    if (!results_.empty()) return true;
    std::lock_guard lock(mutex_);
    return outbox_.size() > 0 || overflowed_;
}

Lazy<void> EcAgent::WaitForBeat() {
    while (!stopping_ && active_ && !need_full_) {
        if (beat_now_) {
            beat_now_ = false;
            co_return;
        }
        {
            std::lock_guard lock(mutex_);
            if (overflowed_) {
                need_full_ = true;
                co_return;
            }
        }
        const auto due = last_beat_ + (HasWork() ? options_.min_interval
                                                 : options_.idle_interval);
        if (Clock::now() >= due) co_return;
        // Woken by an event (min_interval then), a task's end, a leader.
        if (!co_await sleeper_.Sleep(Until(due))) co_return;
    }
}

Lazy<std::chrono::milliseconds> EcAgent::Probe() {
    ++counters_.probes;
    lm::MasterClient* m = co_await Master();
    const std::string address = m->address();
    auto answer = co_await m->EcHeartbeat(Request());
    auto off = [&](const char* why) {
        state_ = 0;
        counters_.state = 0;
        // Said once a master and reason (section 13): the probes go on.
        const std::string said = address + "|" + why;
        if (said != off_logged_) {
            off_logged_ = said;
            LOG(INFO) << "real client: master " << address << " " << why
                      << "; EC off, asking again every "
                      << options_.probe_interval.count() / 1000 << " s";
        }
    };
    if (!answer) {
        if (answer.error() == ErrorCode::NOT_SUPPORTED) {
            probe_retry_ = options_.retry;
            off("does not have EcHeartbeat");
            co_return options_.probe_interval;
        }
        // Not answered (no master yet, failing over): asked again soon.
        const auto wait = probe_retry_;
        probe_retry_ = std::min(probe_retry_ * 2, options_.idle_interval);
        co_return std::min(wait, options_.probe_interval);
    }
    probe_retry_ = options_.retry;
    if (!answer->enabled) {
        off("has EC off");
        co_return options_.probe_interval;
    }
    if (!co_await Activate(*answer)) co_return options_.probe_interval;
    co_return std::chrono::milliseconds(0);
}

Lazy<bool> EcAgent::Activate(const lm::EcHeartbeatResponse& response) {
    // The receive chunks, registered once (TE memory: other hosts write
    // into them); kept until Stop.
    if (!recv_registered_) {
        auto pool = std::make_unique<StagingPool>(options_.receive_chunks *
                                                  options_.chunk_bytes);
        int registered = -1;
        if (pool->ok() && te_) {
            co_await blocking_->Run([&] {
                registered = te_->registerLocalMemory(
                    pool->base(), pool->size(), "*", true, true);
            });
        }
        if (registered != 0) {
            LOG(ERROR) << "real client: cannot register the " << pool->size()
                       << " bytes of EC receive buffers with TE; EC stays off";
            state_ = 0;
            counters_.state = 0;
            co_return false;
        }
        recv_ = std::move(pool);
        recv_registered_ = true;
    }
    // The decode staging (R8), the data path's, readied once the same way.
    bool decode = false;
    co_await blocking_->Run([&] {
        decode = data_->PrepareEcReads(options_.endpoint,
                                       options_.decode_staging_bytes);
    });
    if (!decode) {
        LOG(ERROR) << "real client: cannot ready the "
                   << options_.decode_staging_bytes
                   << " bytes of the EC decode staging; EC stays off";
        state_ = 0;
        counters_.state = 0;
        co_return false;
    }
    if (!xor_) xor_ = std::make_unique<WorkerPool>(1);
    epoch_ = response.ec_epoch;
    need_full_ = true;
    SetDegraded(response.degraded);
    {
        std::lock_guard lock(mutex_);
        observing_ = true;
        outbox_.Clear();
        ++outbox_generation_;
        overflowed_ = false;
        held_.clear();
        if (!discovered_) {
            parities_.clear();
            parity_bucket_.clear();
        }
    }
    // From now on every bucket sealed and gone is told; the first full
    // report's listing tells the others.
    engine_->SetBucketObserver(this);
    active_ = true;
    // Gets ask where values are and decode them (section 5).
    data_->SetEcReads(true);
    state_ = 1;
    counters_.state = 1;
    counters_.ever_active = true;
    off_logged_.clear();
    LOG(INFO) << "real client: EC on at master " << master_.address()
              << " (epoch " << Hex(response.ec_epoch)
              << "): reporting this disk's buckets";
    // Its tasks wait for the first full report (the parities on the disk
    // not known yet): dropped, the master gives them again.
    Accept(response.tasks);
    co_return true;
}

void EcAgent::Deactivate(bool disabled) {
    active_ = false;
    data_->SetEcReads(false);  // gets as before: BatchGetReplicaList
    engine_->SetBucketObserver(nullptr);
    // First: their parities marked going, not collected again below.
    DropResults([](const PendingResult&) { return true; });
    std::vector<lm::EcStripeId> parities;
    {
        std::lock_guard lock(mutex_);
        observing_ = false;
        outbox_.Clear();
        ++outbox_generation_;
        overflowed_ = false;
        held_.clear();
        for (const auto& [bucket, p] : parities_) {
            if (!p->deleting) parities.push_back(p->stripe);
        }
        parities_.clear();
        parity_bucket_.clear();
        gone_results_.clear();
    }
    for (auto& [id, job] : jobs_) job->abandoned = true;
    counters_.tasks_dropped +=
        queued_.size() + rebuilds_.size() + bucket_deletes_.size();
    for (const auto& job : queued_) jobs_.erase(job->task.task_id);
    for (const auto& job : rebuilds_) jobs_.erase(job->task.task_id);
    for (const auto& job : bucket_deletes_) jobs_.erase(job->task.task_id);
    queued_.clear();
    rebuilds_.clear();
    bucket_deletes_.clear();
    SetDegraded({});
    discovered_ = false;
    need_full_ = true;
    epoch_ = 0;
    // EC turned off at the master: its parities are of no use (section
    // 10). One without EcHeartbeat (an old leader of a pair) may give way
    // to one with it again: they stay, aging as any bucket.
    if (disabled && !parities.empty()) {
        LOG(INFO) << "real client: EC off; deleting this disk's "
                  << parities.size() << " parity buckets";
        Spawn([](EcAgent* self, std::vector<lm::EcStripeId> all) -> Lazy<void> {
            for (const auto& s : all) co_await self->RemoveParity(s);
        }(this, std::move(parities)));
    }
}

EcAgent::Told EcAgent::Failed(ErrorCode error) {
    ++counters_.heartbeat_failures;
    if (error == ErrorCode::NOT_SUPPORTED) {
        // A leader without EC (a mixed pair): off, probed again.
        LOG(INFO) << "real client: master " << master_.address()
                  << " does not have EcHeartbeat; EC off";
        Deactivate(false);
        state_ = 0;
        counters_.state = 0;
        return Told::kOff;
    }
    LOG(WARNING) << "real client: EcHeartbeat failed: " << toString(error);
    return Told::kGoOn;
}

EcAgent::Told EcAgent::Answered(const lm::EcHeartbeatResponse& response,
                                bool full_page) {
    if (!response.enabled) {
        Deactivate(true);
        state_ = 0;
        counters_.state = 0;
        return Told::kOff;
    }
    // What the master has degraded now (R3), whatever else it says.
    SetDegraded(response.degraded);
    if (response.ec_epoch != epoch_.load()) {
        NewEpoch(response.ec_epoch);
        Accept(response.tasks);
        return Told::kEpoch;
    }
    // Asked for while a full report goes: the one sent is it.
    if (response.need_full && !full_page &&
        Clock::now() - last_full_ >= options_.full_gap) {
        need_full_ = true;
    }
    if (response.more_tasks) beat_now_ = true;
    Accept(response.tasks);
    return Told::kGoOn;
}

void EcAgent::NewEpoch(uint64_t epoch) {
    LOG(INFO) << "real client: EC epoch " << Hex(epoch_.load()) << " -> "
              << Hex(epoch)
              << " (a new BucketManager): its tasks given up, a full report";
    epoch_ = epoch;
    ++counters_.epoch_changes;
    // P runs the tasks of the latest epoch only (4.3); one under way stops
    // and deletes what it wrote.
    for (auto& [id, job] : jobs_) {
        if (job->epoch != epoch) job->abandoned = true;
    }
    auto drop = [&](std::vector<std::shared_ptr<Job>>& jobs) {
        jobs.erase(std::remove_if(jobs.begin(), jobs.end(),
                                  [&](const std::shared_ptr<Job>& j) {
                                      if (!j->abandoned) return false;
                                      ++counters_.tasks_dropped;
                                      jobs_.erase(j->task.task_id);
                                      return true;
                                  }),
                   jobs.end());
    };
    std::vector<std::shared_ptr<Job>> queued(queued_.begin(), queued_.end());
    drop(queued);
    queued_.assign(queued.begin(), queued.end());
    std::vector<std::shared_ptr<Job>> rebuilds(rebuilds_.begin(),
                                               rebuilds_.end());
    drop(rebuilds);
    rebuilds_.assign(rebuilds.begin(), rebuilds.end());
    drop(bucket_deletes_);
    DropResults([&](const PendingResult& r) { return r.epoch != epoch; });
    {
        std::lock_guard lock(mutex_);
        outbox_.Clear();
        ++outbox_generation_;
    }
    need_full_ = true;
}

template <typename Which>
void EcAgent::DropResults(Which which) {
    // An encode's result the master never took: as a task not done, its
    // parity goes (4.3: a data bucket is in one stripe at most).
    std::vector<lm::EcStripeId> parities;
    std::vector<uint64_t> dropped;
    results_.erase(
        std::remove_if(results_.begin(), results_.end(),
                       [&](const PendingResult& r) {
                           if (!which(r)) return false;
                           if (r.type == lm::kEcTaskEncode &&
                               r.result.error == 0 &&
                               r.result.parity.parity_bucket_id != 0) {
                               parities.push_back(r.result.parity.id);
                           }
                           dropped.push_back(r.result.task_id);
                           return true;
                       }),
        results_.end());
    if (!dropped.empty()) {
        std::lock_guard lock(mutex_);
        for (uint64_t id : dropped) gone_results_.erase(id);
    }
    if (parities.empty()) return;
    {
        // Not in a full report from now on.
        std::lock_guard lock(mutex_);
        for (const auto& stripe : parities) {
            auto b = parity_bucket_.find(stripe);
            if (b == parity_bucket_.end()) continue;
            if (auto p = parities_.find(b->second); p != parities_.end()) {
                p->second->deleting = true;
            }
        }
    }
    LOG(INFO) << "real client: EC deleting " << parities.size()
              << " parity buckets whose encode results the master never took";
    Spawn([](EcAgent* self, std::vector<lm::EcStripeId> all) -> Lazy<void> {
        for (const auto& stripe : all) co_await self->RemoveParity(stripe);
    }(this, std::move(parities)));
}

Lazy<bool> EcAgent::Beat() {
    lm::EcHeartbeatRequest request = Request();
    uint64_t generation = 0;
    bool backlog = false;
    {
        std::lock_guard lock(mutex_);
        request.events = outbox_.Take(options_.max_events);
        generation = outbox_generation_;
        backlog = outbox_.size() > 0;
    }
    SettleResults();
    std::vector<uint64_t> sent;
    for (const auto& r : results_) {
        request.results.push_back(r.result);
        sent.push_back(r.result.task_id);
    }
    const size_t events = request.events.size();
    lm::MasterClient* m = co_await Master();
    ++counters_.heartbeats;
    last_beat_ = Clock::now();
    auto answer = co_await m->EcHeartbeat(request);
    if (!answer) {
        // Sent again as it was (B1), unless the outbox was cleared
        // meanwhile (a full report covers them).
        {
            std::lock_guard lock(mutex_);
            if (generation == outbox_generation_) {
                outbox_.PutBack(std::move(request.events));
            }
        }
        Failed(answer.error());
        co_return false;
    }
    counters_.events_sent += events;
    // More than one heartbeat's: the next at once (3.1.1).
    if (backlog) beat_now_ = true;
    // First what it says: from a new BucketManager, the results of the old
    // one's tasks were not taken (it does not know them), and go with
    // their parities (DropResults); those left were.
    Answered(*answer, /*full_page=*/false);
    Taken(sent);
    co_return true;
}

void EcAgent::Taken(const std::vector<uint64_t>& sent) {
    std::lock_guard lock(mutex_);
    results_.erase(
        std::remove_if(results_.begin(), results_.end(),
                       [&](const PendingResult& r) {
                           if (std::find(sent.begin(), sent.end(),
                                         r.result.task_id) == sent.end()) {
                               return false;
                           }
                           // The master has it: its parity going from now on is
                           // its Gone event's to tell (B4), never cancelled
                           // (Outbox).
                           gone_results_.erase(r.result.task_id);
                           auto p =
                               parities_.find(r.result.parity.parity_bucket_id);
                           if (p != parities_.end() &&
                               p->second->pending_task == r.result.task_id) {
                               p->second->pending_task = 0;
                           }
                           return true;
                       }),
        results_.end());
}

void EcAgent::ParityGone(lm::EcTaskResult& result) {
    LOG(WARNING) << "real client: the parity of stripe "
                 << ToString(result.parity.id) << " (bucket "
                 << result.parity.parity_bucket_id
                 << ") went before the master took its encode (task "
                 << result.task_id << "); reported failed";
    result.error = static_cast<int32_t>(ErrorCode::OBJECT_NOT_FOUND);
    result.parity = {};
    result.dropped_slots.clear();
    ++counters_.encode_parity_gone;
}

void EcAgent::SettleResults() {
    std::lock_guard lock(mutex_);
    if (gone_results_.empty()) return;
    for (auto& r : results_) {
        if (r.result.error == 0 && gone_results_.erase(r.result.task_id)) {
            ParityGone(r.result);
        }
    }
}

Lazy<tl::expected<std::vector<le::BucketInfo>, ErrorCode>> EcAgent::Snapshot() {
    // No parity put under way: each bucket listed is known to be a parity's
    // or not.
    auto held = co_await parity_mutex_.coScopedLock();
    struct Listing {
        std::vector<le::BucketInfo> all;
        bool first = true;
        ErrorCode result = ErrorCode::OK;
        OneShot done;
    };
    auto listing = std::make_shared<Listing>();
    auto snapshot = [this] {
        // What came before is in the listing; what comes after, in the
        // outbox (L6).
        std::lock_guard lock(mutex_);
        outbox_.Clear();
        ++outbox_generation_;
        overflowed_ = false;
    };
    engine_->SubmitListBuckets(
        [listing, snapshot](std::vector<le::BucketInfo> page,
                            le::ScanNext next) {
            if (listing->first) {
                listing->first = false;
                snapshot();
            }
            listing->all.insert(listing->all.end(), page.begin(), page.end());
            next(true);
        },
        [listing, snapshot](ErrorCode result) {
            // No bucket at all: the snapshot is now.
            if (listing->first && result == ErrorCode::OK) snapshot();
            listing->result = result;
            listing->done.Set();
        });
    co_await listing->done.Wait();
    if (listing->result != ErrorCode::OK) {
        co_return tl::make_unexpected(listing->result);
    }
    co_return std::move(listing->all);
}

Lazy<std::vector<EcAgent::Found>> EcAgent::ScanParities() {
    struct Scan {
        std::mutex mutex;
        std::vector<Found> found;
        ErrorCode result = ErrorCode::OK;
        OneShot done;
    };
    auto scan = std::make_shared<Scan>();
    engine_->SubmitScan(
        [this, scan](std::vector<le::ObjectInfo> batch, le::ScanNext next) {
            {
                std::lock_guard lock(scan->mutex);
                for (const auto& o : batch) {
                    auto stripe = ec::ParityStripe(o.key);
                    if (!stripe) continue;
                    const auto at =
                        o.last_access !=
                                std::chrono::system_clock::time_point::min()
                            ? o.last_access
                            : o.written;
                    scan->found.push_back({.stripe = *stripe,
                                           .bucket_id = o.bucket_id,
                                           .offset = o.offset,
                                           .size = o.size,
                                           .last_access_ms = Ms(at)});
                }
            }
            next(!stopping_.load());  // stopping: the rest is not needed
        },
        [scan](ErrorCode result) {
            scan->result = result;
            scan->done.Set();
        });
    co_await scan->done.Wait();
    if (scan->result != ErrorCode::OK) {
        LOG(WARNING) << "real client: looking for this disk's parity buckets "
                        "ended early: "
                     << toString(scan->result);
    }
    std::lock_guard lock(scan->mutex);
    co_return std::move(scan->found);
}

Lazy<void> EcAgent::LoadParities(const std::vector<Found>& found,
                                 const std::vector<le::BucketInfo>& listing,
                                 std::set<uint64_t>& skip) {
    std::map<uint64_t, const le::BucketInfo*> by_id;
    for (const auto& b : listing) by_id[b.bucket_id] = &b;
    std::vector<lm::EcStripeId> bad;
    size_t loaded = 0;
    for (const Found& f : found) {
        // Not reported but once its header is read: a parity's bucket is
        // never taken for a data bucket.
        skip.insert(f.bucket_id);
        auto it = by_id.find(f.bucket_id);
        if (it == by_id.end() || f.size == 0) continue;  // gone since
        const le::BucketInfo bucket = *it->second;
        std::string head(std::min<uint64_t>(f.size, ec::kParityAlign), '\0');
        auto read = [&](size_t n) -> Lazy<ErrorCode> {
            head.assign(n, '\0');
            std::vector<le::BucketRange> ranges{
                {.offset = f.offset, .dest = le::Slice{head.data(), n}}};
            const ErrorCode e = co_await le::ReadBucketRange(
                *engine_, bucket.bucket_id, bucket.seal_tag, std::move(ranges),
                le::Priority::kP2);
            co_await ResumeOn(control_);
            co_return e;
        };
        ErrorCode e = co_await read(head.size());
        auto length =
            e == ErrorCode::OK ? ec::ParityHeaderLength(head) : std::nullopt;
        if (length && *length > head.size() && *length <= f.size) {
            e = co_await read(*length);
        }
        if (e == ErrorCode::OBJECT_NOT_FOUND) continue;  // gone
        std::optional<ec::ParityHeader> header;
        if (e == ErrorCode::OK) header = ec::DecodeParityHeader(head);
        if (!header || header->stripe != f.stripe ||
            header->xor_off + header->xor_len > f.size) {
            // Unreadable: of no use to anyone.
            if (e == ErrorCode::OK) bad.push_back(f.stripe);
            continue;
        }
        std::lock_guard lock(mutex_);
        if (gone_while_discovering_.count(bucket.bucket_id)) continue;
        auto parity = std::make_unique<Parity>();
        parity->stripe = f.stripe;
        parity->bucket = bucket;
        parity->value_offset = f.offset;
        parity->header = std::move(*header);
        parity->last_access_ms = f.last_access_ms;
        parity_bucket_[f.stripe] = bucket.bucket_id;
        parities_[bucket.bucket_id] = std::move(parity);
        skip.erase(bucket.bucket_id);
        ++loaded;
    }
    if (!found.empty()) {
        LOG(INFO) << "real client: " << found.size()
                  << " parity buckets on this disk, " << loaded << " reported, "
                  << bad.size() << " unreadable";
    }
    for (const auto& s : bad) co_await RemoveParity(s);
}

Lazy<bool> EcAgent::FullReport() {
    restart_report_ = false;
    const bool first = !discovered_;
    std::vector<Found> found;
    if (first) {
        {
            std::lock_guard lock(mutex_);
            discovering_ = true;
            gone_while_discovering_.clear();
        }
        found = co_await ScanParities();
    }
    auto end_discovering = [this] {
        std::lock_guard lock(mutex_);
        discovering_ = false;
        gone_while_discovering_.clear();
    };
    if (!active_ || stopping_) {
        end_discovering();
        co_return false;
    }
    auto listing = co_await Snapshot();
    if (!listing) {
        end_discovering();
        LOG(WARNING) << "real client: listing this disk's buckets failed: "
                     << toString(listing.error());
        co_return false;
    }
    std::set<uint64_t> skip;
    if (first) {
        co_await LoadParities(found, *listing, skip);
        end_discovering();
        discovered_ = true;
    }
    // Every bucket as a Sealed event, the parities' with their stripes, and
    // the parities' headers.
    std::vector<lm::EcEvent> events;
    std::vector<lm::EcParityHeader> parities;
    {
        std::lock_guard lock(mutex_);
        events.reserve(listing->size());
        for (const auto& b : *listing) {
            if (skip.count(b.bucket_id)) continue;
            auto it = parities_.find(b.bucket_id);
            const Parity* p =
                it == parities_.end() ? nullptr : it->second.get();
            if (p && p->deleting) continue;
            lm::EcBucketInfo info = InfoOf(b);
            if (p) {
                info.parity = true;
                info.parity_of = p->stripe;
                info.last_access_ms = p->last_access_ms;
                parities.push_back(
                    WireHeader(p->stripe, b, p->value_offset, p->header));
            }
            events.push_back({.type = lm::kEcEventSealed, .bucket = info});
        }
    }
    // In pages of about page_bytes: the events, then the headers.
    struct Page {
        size_t events_end = 0, parities_end = 0;
    };
    std::vector<Page> pages;
    {
        size_t e = 0, p = 0;
        do {
            size_t bytes = 0;
            while (e < events.size() &&
                   (bytes == 0 || bytes + kEventBytes <= options_.page_bytes)) {
                bytes += kEventBytes;
                ++e;
            }
            while (e == events.size() && p < parities.size() &&
                   (bytes == 0 ||
                    bytes + HeaderBytes(parities[p]) <= options_.page_bytes)) {
                bytes += HeaderBytes(parities[p]);
                ++p;
            }
            pages.push_back({.events_end = e, .parities_end = p});
        } while (e < events.size() || p < parities.size());
    }
    const auto n = static_cast<uint32_t>(pages.size());
    auto retry = options_.retry;
    size_t e_from = 0, p_from = 0;
    for (uint32_t page = 0; page < n && active_ && !stopping_;) {
        // A new leader: from scratch (need_full_ set).
        if (restart_report_) co_return true;
        lm::EcHeartbeatRequest request = Request();
        request.full = true;
        request.page = page;
        request.pages = n;
        request.events.assign(events.begin() + e_from,
                              events.begin() + pages[page].events_end);
        request.parities.assign(parities.begin() + p_from,
                                parities.begin() + pages[page].parities_end);
        SettleResults();
        std::vector<uint64_t> sent;
        for (const auto& r : results_) {
            request.results.push_back(r.result);
            sent.push_back(r.result.task_id);
        }
        lm::MasterClient* m = co_await Master();
        ++counters_.heartbeats;
        ++counters_.full_pages;
        last_beat_ = Clock::now();
        auto answer = co_await m->EcHeartbeat(std::move(request));
        if (!answer) {
            if (Failed(answer.error()) == Told::kOff) co_return true;
            // The same page again, after a while.
            const auto until = Clock::now() + retry;
            retry = std::min(retry * 2, options_.idle_interval);
            while (!stopping_ && active_ && !beat_now_ &&
                   Clock::now() < until) {
                if (!co_await sleeper_.Sleep(Until(until))) break;
            }
            beat_now_ = false;
            continue;
        }
        // As Beat: what it says first, then the results left taken. A new
        // epoch: from scratch, with a new snapshot (need_full_).
        const Told told = Answered(*answer, /*full_page=*/true);
        Taken(sent);
        if (told != Told::kGoOn) co_return true;
        e_from = pages[page].events_end;
        p_from = pages[page].parities_end;
        ++page;
    }
    if (!active_ || stopping_ || restart_report_) co_return true;
    ++counters_.full_reports;
    last_full_ = Clock::now();
    {
        // Overflowed since the snapshot: the outbox lost events after it.
        std::lock_guard lock(mutex_);
        need_full_ = overflowed_;
    }
    LOG(INFO) << "real client: EC full report sent: " << events.size()
              << " buckets, " << parities.size() << " parities, " << n
              << " pages";
    co_return true;
}

// --------------------------------------------------------------- events

void EcAgent::SealedLocked(const le::BucketInfo& bucket, const Parity* parity) {
    lm::EcBucketInfo info = InfoOf(bucket);
    if (parity) {
        info.parity = true;
        info.parity_of = parity->stripe;
    }
    if (!outbox_.Sealed(info)) {
        overflowed_ = true;
        ++outbox_generation_;
        ++counters_.outbox_overflows;
        LOG(WARNING) << "real client: the EC outbox overflowed ("
                     << options_.outbox_limit << " events); a full report next";
    }
}

void EcAgent::GoneLocked(uint64_t bucket_id) {
    if (!outbox_.Gone(bucket_id)) {
        overflowed_ = true;
        ++outbox_generation_;
        ++counters_.outbox_overflows;
        LOG(WARNING) << "real client: the EC outbox overflowed ("
                     << options_.outbox_limit << " events); a full report next";
    }
}

void EcAgent::OnSealed(const le::BucketInfo& bucket) {
    {
        std::lock_guard lock(mutex_);
        if (!observing_) return;
        // A parity being put may be this one: told when its put says.
        if (parity_puts_ > 0) {
            held_.push_back(bucket);
            return;
        }
        SealedLocked(bucket, nullptr);
    }
    if (!wake_scheduled_.exchange(true)) {
        control_->schedule([this] {
            wake_scheduled_ = false;
            sleeper_.Wake();
        });
    }
}

void EcAgent::OnGone(uint64_t bucket_id) {
    {
        std::lock_guard lock(mutex_);
        if (!observing_) return;
        if (discovering_) gone_while_discovering_.insert(bucket_id);
        // Held, so not sent: neither is.
        auto h = std::find_if(
            held_.begin(), held_.end(),
            [&](const le::BucketInfo& b) { return b.bucket_id == bucket_id; });
        if (h != held_.end()) {
            held_.erase(h);
            return;
        }
        // A parity bucket: its stripe goes with it (B4). Its encode's
        // result not taken yet is reported failed instead (SettleResults).
        if (auto p = parities_.find(bucket_id); p != parities_.end()) {
            if (p->second->pending_task != 0) {
                gone_results_.insert(p->second->pending_task);
            }
            auto s = parity_bucket_.find(p->second->stripe);
            if (s != parity_bucket_.end() && s->second == bucket_id) {
                parity_bucket_.erase(s);
            }
            parities_.erase(p);
        }
        GoneLocked(bucket_id);
    }
    if (!wake_scheduled_.exchange(true)) {
        control_->schedule([this] {
            wake_scheduled_ = false;
            sleeper_.Wake();
        });
    }
}

// --------------------------------------------------------------- tasks

void EcAgent::Accept(std::vector<lm::EcTask> tasks) {
    for (auto& t : tasks) {
        const size_t type = TypeIndex(t.type);
        ++counters_.tasks_received[type];
        if (!discovered_ || !active_ || stopping_) {
            // Before the first full report (the parities on this disk not
            // known yet): the master gives it again after its timeout.
            ++counters_.tasks_dropped;
            continue;
        }
        // Given again while it runs, or done and not told yet.
        if (jobs_.count(t.task_id) ||
            std::any_of(results_.begin(), results_.end(),
                        [&](const PendingResult& r) {
                            return r.result.task_id == t.task_id;
                        })) {
            continue;
        }
        auto job = std::make_shared<Job>();
        job->task = std::move(t);
        job->epoch = epoch_.load();
        if (job->task.deadline_ms > 0) {
            // How long it has from now (15.7; no clocks compared).
            job->deadline =
                Clock::now() + std::chrono::milliseconds(job->task.deadline_ms);
        }
        const uint64_t id = job->task.task_id;
        switch (job->task.type) {
            case lm::kEcTaskEncode:
                if (queued_.size() >= kMaxQueued) {
                    Finish(job, {.task_id = id,
                                 .error = static_cast<int32_t>(
                                     ErrorCode::TASK_PENDING_LIMIT_EXCEEDED)});
                    break;
                }
                jobs_[id] = job;
                queued_.push_back(job);
                break;
            case lm::kEcTaskDeleteParity:
                jobs_[id] = job;
                Spawn(DeleteParity(job));
                break;
            case lm::kEcTaskDeleteBucket:
                jobs_[id] = job;
                bucket_deletes_.push_back(job);
                if (!deleting_buckets_) {
                    deleting_buckets_ = true;
                    Spawn(DeleteBuckets());
                }
                break;
            case lm::kEcTaskRebuild:
                // One given again (a new task id, the master's timeout
                // passed) is all that is done of its stripe: an older one
                // stops, its result would not be taken.
                for (auto& [other_id, other] : jobs_) {
                    if (other->task.type == lm::kEcTaskRebuild &&
                        other->task.stripe == job->task.stripe) {
                        other->abandoned = true;
                    }
                }
                if (rebuilds_.size() >= kMaxQueued) {
                    Finish(job, {.task_id = id,
                                 .error = static_cast<int32_t>(
                                     ErrorCode::TASK_PENDING_LIMIT_EXCEEDED)});
                    break;
                }
                jobs_[id] = job;
                rebuilds_.push_back(job);
                break;
            default:
                LOG(WARNING)
                    << "real client: EC task " << id << " of an unknown type "
                    << static_cast<int>(job->task.type);
                Finish(
                    job,
                    {.task_id = id,
                     .error = static_cast<int32_t>(ErrorCode::INVALID_PARAMS)});
        }
    }
    StartQueued();
}

void EcAgent::StartQueued() {
    for (size_t slot = 0; slot < kMaxEncodes; ++slot) {
        if (slot_busy_[slot] || stopping_) continue;
        // A rebuild first (one at a time, 7.4): it brings a member back,
        // an encode protects one more. One given up meanwhile (given again,
        // its parity deleted) never starts.
        while (!rebuilding_ && !rebuilds_.empty() &&
               rebuilds_.front()->abandoned) {
            jobs_.erase(rebuilds_.front()->task.task_id);
            rebuilds_.pop_front();
            ++counters_.tasks_dropped;
        }
        if (!rebuilding_ && !rebuilds_.empty()) {
            auto job = rebuilds_.front();
            rebuilds_.pop_front();
            slot_busy_[slot] = true;
            rebuilding_ = true;
            Spawn(Rebuild(std::move(job), slot));
            continue;
        }
        if (queued_.empty()) continue;
        auto job = queued_.front();
        queued_.pop_front();
        slot_busy_[slot] = true;
        Spawn(Encode(std::move(job), slot));
    }
}

void EcAgent::Finish(const std::shared_ptr<Job>& job, lm::EcTaskResult result) {
    jobs_.erase(job->task.task_id);
    const size_t type = TypeIndex(job->task.type);
    if (job->abandoned || job->epoch != epoch_.load() || !active_) {
        ++counters_.tasks_dropped;
        return;
    }
    if (job->task.type == lm::kEcTaskEncode && result.error == 0) {
        // Its parity watched until the master takes the result: gone before
        // (evicted, deleted), the result says the encode failed.
        std::lock_guard lock(mutex_);
        auto p = parities_.find(result.parity.parity_bucket_id);
        if (p == parities_.end() || p->second->stripe != result.parity.id) {
            ParityGone(result);
        } else {
            p->second->pending_task = job->task.task_id;
        }
    }
    if (result.error == 0) {
        ++counters_.tasks_done[type];
    } else {
        ++counters_.tasks_failed[type];
    }
    results_.push_back({.result = std::move(result),
                        .type = job->task.type,
                        .epoch = job->epoch});
    sleeper_.Wake();  // sent with the next heartbeat, min_interval apart
}

Lazy<void> EcAgent::Encode(std::shared_ptr<Job> job, size_t slot) {
    lm::EcTaskResult result{.task_id = job->task.task_id};
    const ErrorCode e = co_await EncodeRun(*job, slot, result);
    result.error = static_cast<int32_t>(e);
    if (e != ErrorCode::OK && !job->abandoned) {
        LOG(WARNING) << "real client: EC encode of stripe "
                     << ToString(job->task.stripe) << " (task "
                     << job->task.task_id << ") failed: " << toString(e);
    }
    slot_busy_[slot] = false;
    Finish(job, std::move(result));
    StartQueued();
}

Lazy<ErrorCode> EcAgent::EncodeRun(Job& job, size_t slot,
                                   lm::EcTaskResult& result) {
    const auto& members = job.task.members;
    const size_t k = members.size();
    if (k == 0 || k > 64) co_return ErrorCode::INVALID_PARAMS;
    for (const auto& m : members) {
        if (m.endpoint.empty() || m.endpoint.size() > 1024 ||
            m.bucket_id == 0) {
            co_return ErrorCode::INVALID_PARAMS;
        }
    }
    // Why each member is left out (OK: in).
    std::vector<ErrorCode> failed(k, ErrorCode::OK);
    // 1. The members' meta regions, all at once: a member gone (evicted, of
    // another seal tag) is left out before any of its bytes is XORed.
    std::vector<std::string> meta(k);
    {
        std::vector<Lazy<ErrorCode>> reads;
        for (size_t i = 0; i < k; ++i) {
            reads.push_back(ReadMeta(job, members[i], meta[i]));
        }
        auto done = co_await async_simple::coro::collectAll(std::move(reads));
        for (size_t i = 0; i < k; ++i) failed[i] = done[i].value();
    }
    // No receive chunk to read into, the quarantine holding them: the task
    // fails, no member left out for it.
    auto no_chunk = [](const ErrorCode& e) {
        return e == ErrorCode::BUFFER_OVERFLOW;
    };
    if (std::any_of(failed.begin(), failed.end(), no_chunk)) {
        co_return ErrorCode::BUFFER_OVERFLOW;
    }
    // 2. Their bodies XORed, read again without one that fails on the way
    // (its bytes are in the XOR already).
    auto dropped = [&] {
        result.dropped_slots.clear();
        for (size_t i = 0; i < k; ++i) {
            if (failed[i] != ErrorCode::OK) {
                result.dropped_slots.push_back(static_cast<uint32_t>(i));
            }
        }
    };
    for (;;) {
        if (job.Over()) co_return job.WhyOver();
        std::vector<size_t> in;
        ErrorCode first = ErrorCode::OK;
        for (size_t i = 0; i < k; ++i) {
            if (failed[i] == ErrorCode::OK) {
                in.push_back(i);
            } else if (first == ErrorCode::OK) {
                first = failed[i];
            }
        }
        // Members left out: on with two at least (3.3).
        if (in.empty() || (in.size() < k && in.size() < 2)) {
            dropped();
            co_return first;
        }
        ec::ParityHeader header{.stripe = job.task.stripe};
        for (size_t i : in) {
            const auto& m = members[i];
            header.members.push_back({.client_id = m.client_id,
                                      .endpoint = m.endpoint,
                                      .bucket_id = m.bucket_id,
                                      .body_len = m.body_len,
                                      .seal_tag = m.seal_tag,
                                      .meta_off = 0,
                                      .meta_len = m.meta_len});
        }
        const uint64_t length = ec::LayOutParity(header);
        char* acc = co_await Accumulator(slot, length);
        if (!acc) co_return ErrorCode::INTERNAL_ERROR;
        Round round;
        round.acc = acc;
        round.xor_off = header.xor_off;
        round.xor_len = header.xor_len;
        round.init.assign(
            (header.xor_len + options_.chunk_bytes - 1) / options_.chunk_bytes,
            0);
        round.length.assign(k, 0);
        for (size_t i = 0; i < k; ++i) round.length[i] = members[i].body_len;
        round.next.assign(k, 0);
        round.failed.assign(k, ErrorCode::OK);
        std::vector<Lazy<ErrorCode>> bodies;
        for (size_t i : in) bodies.push_back(ReadBody(job, round, i));
        auto done = co_await async_simple::coro::collectAll(std::move(bodies));
        counters_.encode_read_bytes += round.read_bytes;
        if (std::any_of(done.begin(), done.end(),
                        [&](auto& d) { return no_chunk(d.value()); })) {
            co_return ErrorCode::BUFFER_OVERFLOW;
        }
        bool again = false;
        for (size_t j = 0; j < in.size(); ++j) {
            const ErrorCode e = done[j].value();
            if (e != ErrorCode::OK && !job.Over()) {
                failed[in[j]] = e;
                again = true;
                LOG(WARNING) << "real client: EC encode of stripe "
                             << ToString(job.task.stripe) << ": member "
                             << in[j] << " (" << members[in[j]].endpoint
                             << " bucket " << members[in[j]].bucket_id
                             << ") left out: " << toString(e);
            }
        }
        if (again) continue;
        if (job.Over()) co_return job.WhyOver();
        // 3. The header and the meta copies in front of the XOR.
        co_await xor_->Run([&] {
            ec::EncodeParityHeader(header, acc);
            uint64_t end = ec::ParityHeaderBytes(header);
            for (size_t j = 0; j < in.size(); ++j) {
                const auto& m = header.members[j];
                std::memcpy(acc + m.meta_off, meta[in[j]].data(), m.meta_len);
                end = m.meta_off + m.meta_len;
            }
            std::memset(acc + end, 0, header.xor_off - end);
        });
        // 4. One put of one value: a bucket of its own (L9).
        const Written written = co_await PutParity(job, header, acc, length);
        if (written.result != ErrorCode::OK) co_return written.result;
        if (job.Over() || !written.sealed) {
            // Of an epoch over, given up, or late: what it wrote goes.
            co_await RemoveParity(job.task.stripe);
            if (job.Over()) co_return job.WhyOver();
            LOG(ERROR) << "real client: the parity of stripe "
                       << ToString(job.task.stripe)
                       << " was written without its bucket's seal seen";
            co_return ErrorCode::INTERNAL_ERROR;
        }
        counters_.parity_bytes += length;
        dropped();
        counters_.dropped_members += result.dropped_slots.size();
        // 5. Where it is (B3).
        result.parity = WireHeader(job.task.stripe, written.bucket,
                                   written.location.offset, header);
        co_return ErrorCode::OK;
    }
}

Lazy<ErrorCode> EcAgent::ReadChunk(Job& job, const lm::EcMember& member,
                                   uint64_t offset, uint64_t length,
                                   std::function<void(const char*)> use) {
    if (length == 0) co_return ErrorCode::OK;
    if (length > recv_->size()) co_return ErrorCode::INVALID_PARAMS;
    ErrorCode e = ErrorCode::INTERNAL_ERROR;
    for (int attempt = 1; attempt <= kChunkAttempts; ++attempt) {
        if (job.Over()) {
            e = job.WhyOver();
            break;
        }
        // One of the reads in flight to this host (R10), into a chunk no
        // member may still write into.
        co_await TakeFlight();
        if (job.Over()) {
            LeaveFlight();
            e = job.WhyOver();
            break;
        }
        StagingPool::Block block = co_await recv_->Acquire(length);
        if (!block.ptr) {
            LeaveFlight();
            LOG_EVERY_N(WARNING, 100)
                << "real client: no EC receive chunk of " << length
                << " bytes left, " << recv_->quarantined_bytes()
                << " bytes quarantined";
            e = ErrorCode::BUFFER_OVERFLOW;
            break;
        }
        if (job.task.type == lm::kEcTaskEncode &&
            !co_await PaceEncodeRead(length)) {
            recv_->Free(block);
            LeaveFlight();
            e = job.WhyOver();
            break;
        }
        std::vector<lm::BucketRange> ranges{
            {.bucket_id = member.bucket_id,
             .seal_tag = member.seal_tag,
             .file_offset = offset,
             .length = length,
             .dest_addr = reinterpret_cast<uint64_t>(block.ptr)}};
        auto got = co_await data_->ReadBucketRanges(
            member.endpoint, std::move(ranges),
            static_cast<uint8_t>(le::Priority::kP2));
        e = got.results.empty() ? ErrorCode::INTERNAL_ERROR : got.results[0];
        if (got.unsettled) {
            // The member may still write into it: held out until it says it
            // is done, never read; the next try into another.
            data_->QuarantineUntilSettled(
                member.endpoint, *got.unsettled, recv_.get(),
                {DataPath::Part{block.ptr, block.size}});
            if (e == ErrorCode::OK) e = ErrorCode::TRANSFER_FAIL;
        } else {
            if (e == ErrorCode::OK) co_await xor_->Run([&] { use(block.ptr); });
            recv_->Free(block);
        }
        LeaveFlight();
        // Not there (evicted, another bucket of its id): not read again.
        if (e == ErrorCode::OK || e == ErrorCode::OBJECT_NOT_FOUND ||
            e == ErrorCode::INVALID_PARAMS) {
            break;
        }
        if (attempt < kChunkAttempts &&
            !co_await task_sleeper_.Sleep(std::chrono::milliseconds(100))) {
            break;
        }
    }
    co_return e;
}

Lazy<void> EcAgent::TakeFlight() {
    if (flying_ < kInFlightChunks) {
        ++flying_;
        co_return;
    }
    OneShot ready;
    flight_waiters_.push_back(&ready);
    co_await ready.Wait();  // the one LeaveFlight handed over
}

void EcAgent::LeaveFlight() {
    if (flight_waiters_.empty()) {
        --flying_;
        return;
    }
    OneShot* next = flight_waiters_.front();
    flight_waiters_.pop_front();
    next->Set();
}

Lazy<bool> EcAgent::PaceEncodeRead(uint64_t bytes) {
    const auto wait = encode_pacer_.Take(Clock::now(), bytes);
    if (wait <= Clock::duration::zero()) co_return true;
    co_return co_await task_sleeper_.Sleep(
        std::chrono::ceil<std::chrono::milliseconds>(wait));
}

Lazy<ErrorCode> EcAgent::ReadMeta(Job& job, const lm::EcMember& member,
                                  std::string& out) {
    out.assign(member.meta_len, '\0');
    for (uint64_t off = 0; off < member.meta_len; off += options_.chunk_bytes) {
        const uint64_t n =
            std::min(options_.chunk_bytes, member.meta_len - off);
        char* to = out.data() + off;
        const ErrorCode e = co_await ReadChunk(
            job, member, member.body_len + off, n,
            [to, n](const char* chunk) { std::memcpy(to, chunk, n); });
        if (e != ErrorCode::OK) co_return e;
    }
    counters_.encode_read_bytes += member.meta_len;
    co_return ErrorCode::OK;
}

Lazy<ErrorCode> EcAgent::ReadBody(Job& job, Round& round, size_t member) {
    std::vector<Lazy<void>> lanes;
    for (size_t l = 0; l < kChunksPerMember; ++l) {
        lanes.push_back(BodyLane(job, round, member));
    }
    co_await async_simple::coro::collectAll(std::move(lanes));
    co_return round.failed[member];
}

Lazy<void> EcAgent::BodyLane(Job& job, Round& round, size_t member) {
    const lm::EcMember& m = job.task.members[member];
    const uint64_t chunk = options_.chunk_bytes;
    const uint64_t length = round.length[member];
    const uint64_t chunks = (length + chunk - 1) / chunk;
    while (round.failed[member] == ErrorCode::OK && !job.Over()) {
        const uint64_t c = round.next[member]++;
        if (c >= chunks) break;
        const uint64_t off = c * chunk;
        const uint64_t n = std::min(chunk, length - off);
        const uint64_t span = std::min(chunk, round.xor_len - off);
        char* dst = round.acc + round.xor_off + off;
        uint8_t* init = &round.init[c];
        // On the XOR worker, one chunk at a time: the first member's chunk
        // written (zeros after a short one), the others' XORed in.
        const ErrorCode e = co_await ReadChunk(
            job, m, off, n, [dst, n, span, init](const char* src) {
                if (!*init) {
                    std::memcpy(dst, src, n);
                    if (n < span) std::memset(dst + n, 0, span - n);
                    *init = 1;
                } else {
                    ec::XorInto(dst, src, n);
                }
            });
        if (e != ErrorCode::OK) {
            if (round.failed[member] == ErrorCode::OK) round.failed[member] = e;
            break;
        }
        round.read_bytes += n;
    }
}

Lazy<char*> EcAgent::Accumulator(size_t slot, uint64_t bytes) {
    Slot& s = accumulators_[slot];
    const size_t want = (std::max<uint64_t>(bytes, 1) + ec::kParityAlign - 1) /
                        ec::kParityAlign * ec::kParityAlign;
    if (s.base && s.size >= want) co_return s.base;
    co_await xor_->Run([&] {
        if (s.base) ::munmap(s.base, s.size);
        s = {};
        void* p = ::mmap(nullptr, want, PROT_READ | PROT_WRITE,
                         MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (p == MAP_FAILED) {
            PLOG(ERROR) << "real client: cannot map an EC accumulator of "
                        << want << " bytes";
            return;
        }
        s.base = static_cast<char*>(p);
        s.size = want;
    });
    co_return s.base;
}

void EcAgent::FreeAccumulators() {
    for (auto& s : accumulators_) {
        if (s.base) ::munmap(s.base, s.size);
        s = {};
    }
}

Lazy<EcAgent::Written> EcAgent::PutParity(Job& job,
                                          const ec::ParityHeader& header,
                                          char* value, uint64_t length) {
    // Not while a full report lists the buckets (Snapshot).
    auto held = co_await parity_mutex_.coScopedLock();
    Written written;
    if (job.abandoned) {
        written.result = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        co_return written;
    }
    {
        std::lock_guard lock(mutex_);
        ++parity_puts_;
    }
    OneShot done;
    std::vector<le::PutItem> items(1);
    items[0].key = ec::ParityKey(header.stripe);
    // One slice from an aligned address: written straight from it.
    items[0].value = {le::Slice{value, static_cast<size_t>(length)}};
    engine_->SubmitPut(
        std::move(items), le::Priority::kP2,
        le::PutDoneWithLocation([this, &job, &header, &written, &done](
                                    std::vector<ErrorCode> results,
                                    std::vector<le::Location> locations) {
            ParityWritten(
                job, header,
                results.empty() ? ErrorCode::INTERNAL_ERROR : results[0],
                locations.empty() ? le::Location{} : locations[0], written);
            done.Set();
        }));
    co_await done.Wait();
    co_return written;
}

void EcAgent::ParityWritten(const Job& job, const ec::ParityHeader& header,
                            ErrorCode result, le::Location location,
                            Written& written) {
    std::lock_guard lock(mutex_);
    --parity_puts_;
    written.result = result;
    written.location = location;
    if (result == ErrorCode::OK && location.bucket_id != 0) {
        // Its bucket's OnSealed came before this (PR 1): held.
        auto h = std::find_if(held_.begin(), held_.end(),
                              [&](const le::BucketInfo& b) {
                                  return b.bucket_id == location.bucket_id;
                              });
        if (h != held_.end()) {
            written.bucket = *h;
            written.sealed = true;
            held_.erase(h);
        }
        if (written.sealed && observing_) {
            auto parity = std::make_unique<Parity>();
            parity->stripe = header.stripe;
            parity->bucket = written.bucket;
            parity->value_offset = location.offset;
            parity->header = header;
            parity->last_access_ms = NowMs();
            // Of an epoch over: deleted, never told.
            parity->deleting = job.abandoned || job.epoch != epoch_.load();
            if (!parity->deleting) SealedLocked(written.bucket, parity.get());
            parity_bucket_[header.stripe] = location.bucket_id;
            parities_[location.bucket_id] = std::move(parity);
        }
    }
    if (parity_puts_ == 0) {
        // The others sealed meanwhile are data buckets.
        std::vector<le::BucketInfo> held = std::move(held_);
        held_.clear();
        if (observing_) {
            for (const auto& b : held) SealedLocked(b, nullptr);
        }
    }
    if (!wake_scheduled_.exchange(true)) {
        control_->schedule([this] {
            wake_scheduled_ = false;
            sleeper_.Wake();
        });
    }
}

Lazy<void> EcAgent::RemoveParity(lm::EcStripeId stripe) {
    {
        std::lock_guard lock(mutex_);
        if (auto b = parity_bucket_.find(stripe); b != parity_bucket_.end()) {
            if (auto p = parities_.find(b->second); p != parities_.end()) {
                p->second->deleting = true;
            }
        }
    }
    std::vector<std::string> keys{ec::ParityKey(stripe)};
    auto deleted = co_await le::Delete(*engine_, std::move(keys));
    co_await ResumeOn(control_);
    ++counters_.parities_deleted;
    if (deleted.empty() || deleted[0] != ErrorCode::OK) {
        LOG(WARNING) << "real client: deleting the parity of stripe "
                     << ToString(stripe) << " failed: "
                     << toString(deleted.empty() ? ErrorCode::INTERNAL_ERROR
                                                 : deleted[0]);
    }
}

Lazy<void> EcAgent::DeleteParity(std::shared_ptr<Job> job) {
    // An encode or a rebuild of the stripe under way or waiting (the master
    // gave up on it) stops; an encode deletes what it wrote.
    for (auto& [id, other] : jobs_) {
        if ((other->task.type == lm::kEcTaskEncode ||
             other->task.type == lm::kEcTaskRebuild) &&
            other->task.stripe == job->task.stripe) {
            other->abandoned = true;
        }
    }
    co_await RemoveParity(job->task.stripe);
    Finish(job, {.task_id = job->task.task_id, .error = 0});
}

Lazy<void> EcAgent::DeleteBuckets() {
    // A bucket goes with its keys, those whose value is in it now: found
    // by a scan (the engine has no other way), one for every bucket asked
    // for meanwhile.
    while (!bucket_deletes_.empty() && !stopping_ && active_) {
        auto batch = std::exchange(bucket_deletes_, {});
        auto targets = std::make_shared<std::set<uint64_t>>();
        // Each task's error, and the bucket it deletes (0: none).
        std::vector<ErrorCode> error(batch.size(), ErrorCode::OK);
        std::vector<uint64_t> target(batch.size(), 0);
        for (size_t j = 0; j < batch.size(); ++j) {
            const auto& task = batch[j]->task;
            // Named as a member of this client's, with its seal tag: a
            // bucket of that id but another tag (ids come again after a
            // restart) is not it, and stays.
            const uint64_t id = task.bucket_id;
            auto named =
                std::find_if(task.members.begin(), task.members.end(),
                             [&](const lm::EcMember& m) {
                                 return m.bucket_id == id &&
                                        m.client_id == session_->client_id();
                             });
            if (id == 0 || named == task.members.end()) {
                LOG(WARNING) << "real client: EC delete_bucket task "
                             << task.task_id << " does not name bucket " << id
                             << " of this client with its seal tag; not "
                                "deleted";
                error[j] = ErrorCode::INVALID_PARAMS;
                continue;
            }
            // Nothing read: whether it is there, of that tag.
            std::vector<le::BucketRange> none;
            const ErrorCode here = co_await le::ReadBucketRange(
                *engine_, id, named->seal_tag, std::move(none),
                le::Priority::kP2);
            co_await ResumeOn(control_);
            if (here != ErrorCode::OK) continue;  // not here: nothing to do
            targets->insert(id);
            target[j] = id;
        }
        ErrorCode result = ErrorCode::OK;
        if (!targets->empty()) {
            struct Scan {
                std::mutex mutex;
                std::vector<std::string> keys;
                ErrorCode result = ErrorCode::OK;
                OneShot done;
            };
            auto scan = std::make_shared<Scan>();
            engine_->SubmitScan(
                [this, scan, targets](std::vector<le::ObjectInfo> items,
                                      le::ScanNext next) {
                    {
                        std::lock_guard lock(scan->mutex);
                        for (auto& o : items) {
                            // Data keys only: reserved ones are this
                            // client's.
                            if (o.key.empty() || o.key[0] == '\0') continue;
                            if (targets->count(o.bucket_id)) {
                                scan->keys.push_back(std::move(o.key));
                            }
                        }
                    }
                    next(!stopping_.load());
                },
                [scan](ErrorCode r) {
                    scan->result = r;
                    scan->done.Set();
                });
            co_await scan->done.Wait();
            result = scan->result;
            std::vector<std::string> keys;
            {
                std::lock_guard lock(scan->mutex);
                keys = std::move(scan->keys);
            }
            if (result == ErrorCode::OK && !keys.empty()) {
                const size_t n = keys.size();
                auto deleted = co_await le::Delete(*engine_, std::move(keys));
                co_await ResumeOn(control_);
                for (const ErrorCode e : deleted) {
                    if (e != ErrorCode::OK) result = e;
                }
                LOG(INFO) << "real client: EC deleted " << n << " keys of "
                          << targets->size() << " buckets";
            }
        }
        for (size_t j = 0; j < batch.size(); ++j) {
            const ErrorCode e = error[j] != ErrorCode::OK ? error[j]
                                : target[j] != 0          ? result
                                                          : ErrorCode::OK;
            Finish(batch[j], {.task_id = batch[j]->task.task_id,
                              .error = static_cast<int32_t>(e)});
        }
    }
    deleting_buckets_ = false;
}

// ------------------------------------------------------------- rebuilds

namespace {

// A value's ttl as its record has it.
le::Ttl TtlOf(int64_t ttl_ms) {
    if (ttl_ms == le::bucket_format::kForeverTtlMs) return le::kTtlForever;
    return le::Ttl(std::max<int64_t>(ttl_ms, 0));
}

}  // namespace

Lazy<void> EcAgent::Rebuild(std::shared_ptr<Job> job, size_t slot) {
    ++counters_.rebuilds;
    const ErrorCode e = co_await RebuildRun(*job, slot);
    if (e != ErrorCode::OK && !job->abandoned) {
        LOG(WARNING) << "real client: EC rebuild of member " << job->task.slot
                     << " of stripe " << ToString(job->task.stripe) << " (task "
                     << job->task.task_id << ") failed: " << toString(e);
    }
    slot_busy_[slot] = false;
    rebuilding_ = false;
    Finish(job,
           {.task_id = job->task.task_id, .error = static_cast<int32_t>(e)});
    StartQueued();
}

Lazy<ErrorCode> EcAgent::RebuildRun(Job& job, size_t slot) {
    namespace fmt = le::bucket_format;
    const lm::EcTask& task = job.task;
    const auto& members = task.members;
    // 15.8: the data members, the parity last; X, the one rebuilt, a data
    // member.
    if (members.size() < 2 || members.size() > 65 ||
        size_t{task.slot} + 1 >= members.size()) {
        co_return ErrorCode::INVALID_PARAMS;
    }
    const size_t k = members.size() - 1;
    const lm::EcMember& x = members[task.slot];
    const std::string what = "member " + std::to_string(task.slot) +
                             " of stripe " + ToString(task.stripe) +
                             " (bucket " + std::to_string(x.bucket_id) +
                             " of " + lm::ToString(x.client_id) + ")";
    // The stripe's parity on this disk: where X's meta copy and the XOR of
    // the bodies are, and whose bodies went into it.
    Parity parity;
    bool found = false;
    {
        std::lock_guard lock(mutex_);
        auto b = parity_bucket_.find(task.stripe);
        auto p = b == parity_bucket_.end() ? parities_.end()
                                           : parities_.find(b->second);
        if (p != parities_.end() && !p->second->deleting) {
            parity = *p->second;
            found = true;
        }
    }
    const lm::EcMember& named = members.back();
    if (!found || named.bucket_id != parity.bucket.bucket_id ||
        named.seal_tag != parity.bucket.seal_tag) {
        LOG(WARNING) << "real client: EC rebuild of " << what
                     << ": the parity it names (bucket " << named.bucket_id
                     << ") is not this disk's of the stripe"
                     << (found ? "" : ", which has none");
        co_return ErrorCode::OBJECT_NOT_FOUND;
    }
    // The task's data members are the parity's, each once: the same owner,
    // bucket, seal tag and length (what was XORed).
    const auto& encoded = parity.header.members;
    if (encoded.size() != k) co_return ErrorCode::INVALID_PARAMS;
    std::vector<bool> used(k, false);
    const ec::ParityMember* xh = nullptr;
    for (size_t j = 0; j < k; ++j) {
        const lm::EcMember& m = members[j];
        size_t i = 0;
        while (i < k && (used[i] || encoded[i].client_id != m.client_id ||
                         encoded[i].bucket_id != m.bucket_id ||
                         encoded[i].seal_tag != m.seal_tag ||
                         encoded[i].body_len != m.body_len)) {
            ++i;
        }
        if (i == k || (j != task.slot &&
                       (m.endpoint.empty() || m.endpoint.size() > 1024))) {
            LOG(WARNING) << "real client: EC rebuild of " << what << ": member "
                         << j << " is not one of its parity's here";
            co_return ErrorCode::INVALID_PARAMS;
        }
        used[i] = true;
        if (j == task.slot) xh = &encoded[i];
    }
    const uint64_t body = xh->body_len;
    if (body > parity.header.xor_len) co_return ErrorCode::INVALID_PARAMS;
    LOG(INFO) << "real client: EC rebuilding " << what << ", " << body
              << " bytes, from its parity here and " << k - 1
              << " other members (task " << task.task_id << ")";
    if (job.Over()) co_return job.WhyOver();

    // 1. X's meta copy, and the XOR as far as X's body runs, from this
    // disk, the XOR into the accumulator.
    char* acc = co_await Accumulator(slot, body);
    if (!acc) co_return ErrorCode::INTERNAL_ERROR;
    std::string meta(xh->meta_len, '\0');
    {
        std::vector<le::BucketRange> ranges;
        if (!meta.empty()) {
            ranges.push_back({.offset = parity.value_offset + xh->meta_off,
                              .dest = le::Slice{meta.data(), meta.size()}});
        }
        if (body > 0) {
            ranges.push_back(
                {.offset = parity.value_offset + parity.header.xor_off,
                 .dest = le::Slice{acc, static_cast<size_t>(body)}});
        }
        if (!ranges.empty()) {
            const ErrorCode e = co_await le::ReadBucketRange(
                *engine_, parity.bucket.bucket_id, parity.bucket.seal_tag,
                std::move(ranges), le::Priority::kP2);
            co_await ResumeOn(control_);
            if (e != ErrorCode::OK) {
                LOG(WARNING) << "real client: EC rebuild of " << what
                             << ": its parity not read: " << toString(e);
                co_return ErrorCode::OBJECT_NOT_FOUND;
            }
        }
        counters_.rebuild_read_bytes += meta.size() + body;
    }
    auto records = fmt::DecodeMeta(meta);
    if (!records) {
        LOG(WARNING) << "real client: EC rebuild of " << what
                     << ": its meta copy is not a meta region";
        co_return ErrorCode::OBJECT_NOT_FOUND;
    }
    if (job.Over()) co_return job.WhyOver();

    // 2. The other data members' bodies, as far as X's runs (past a shorter
    // one's end: zeros), read as an encode reads them and XORed in (R7).
    {
        Round round;
        round.acc = acc;
        round.xor_len = body;
        // The parity's bytes are in: every member's chunk XORed in.
        round.init.assign(
            (body + options_.chunk_bytes - 1) / options_.chunk_bytes, 1);
        round.length.assign(members.size(), 0);
        round.next.assign(members.size(), 0);
        round.failed.assign(members.size(), ErrorCode::OK);
        std::vector<size_t> others;
        std::vector<Lazy<ErrorCode>> reads;
        for (size_t j = 0; j < k; ++j) {
            if (j == task.slot) continue;
            round.length[j] = std::min(members[j].body_len, body);
            if (round.length[j] == 0) continue;
            others.push_back(j);
            reads.push_back(ReadBody(job, round, j));
        }
        if (!reads.empty()) {
            auto done =
                co_await async_simple::coro::collectAll(std::move(reads));
            counters_.rebuild_read_bytes += round.read_bytes;
            if (job.Over()) co_return job.WhyOver();
            for (size_t r = 0; r < done.size(); ++r) {
                const ErrorCode e = done[r].value();
                if (e == ErrorCode::OK) continue;
                const lm::EcMember& m = members[others[r]];
                // Gone (evicted, another bucket of its id), or failing: it
                // cannot be rebuilt (8).
                LOG(WARNING)
                    << "real client: EC rebuild of " << what << ": member "
                    << others[r] << " (" << m.endpoint << " bucket "
                    << m.bucket_id << ") not read: " << toString(e);
                // No receive chunk outside the quarantine: not the member's
                // doing, said as it is.
                if (e == ErrorCode::BUFFER_OVERFLOW) co_return e;
                co_return ErrorCode::OBJECT_NOT_FOUND;
            }
        }
    }
    if (job.Over()) co_return job.WhyOver();

    // 3. X's values as its records say, each checked against its crc (8): one
    // that does not match, or lies past the body, is not written. Its
    // reserved keys are X's own, not rebuilt.
    std::vector<size_t> good;
    uint64_t dropped = 0;
    {
        std::vector<uint8_t> verdict(records->size(), 0);  // 1 good, 2 bad
        co_await xor_->Run([&] {
            for (size_t i = 0; i < records->size(); ++i) {
                const fmt::Record& r = (*records)[i];
                if (!DiskTier::SplitStorageKey(r.key)) continue;
                const bool within =
                    r.offset <= body && r.size <= body - r.offset;
                verdict[i] =
                    within && Crc32c(acc + r.offset, r.size) == r.value_crc ? 1
                                                                            : 2;
            }
        });
        for (size_t i = 0; i < verdict.size(); ++i) {
            if (verdict[i] == 1) good.push_back(i);
            dropped += verdict[i] == 2;
        }
        if (dropped > 0) {
            counters_.rebuild_crc_dropped += dropped;
            LOG(WARNING) << "real client: EC rebuild of " << what << ": "
                         << dropped
                         << " values not as their records say (crc); not "
                            "written";
        }
    }
    if (job.Over()) co_return job.WhyOver();

    // 4. Written as any value is (P2), each under its key as X had it
    // (tenant\0key): where it went, the master's to be told. The window
    // until it is told is short, and this bucket the newest: the last any
    // eviction takes.
    le::PutOutcome put;
    if (!good.empty()) {
        std::vector<le::PutItem> items;
        items.reserve(good.size());
        for (size_t i : good) {
            const fmt::Record& r = (*records)[i];
            items.push_back({.key = r.key,
                             .value = {le::Slice{acc + r.offset,
                                                 static_cast<size_t>(r.size)}},
                             .meta = r.meta,
                             .ttl = TtlOf(r.ttl_ms)});
        }
        put = co_await le::PutWithLocations(*engine_, std::move(items),
                                            le::Priority::kP2);
        co_await ResumeOn(control_);
    }
    ErrorCode result = ErrorCode::OK;  // the first value not written
    struct Placed {
        size_t record = 0;
        le::Location at;
    };
    std::vector<Placed> placed;
    for (size_t g = 0; g < good.size(); ++g) {
        const ErrorCode e =
            g < put.results.size() ? put.results[g] : ErrorCode::INTERNAL_ERROR;
        if (e != ErrorCode::OK) {
            if (result == ErrorCode::OK) result = e;
            continue;
        }
        const le::Location at =
            g < put.locations.size() ? put.locations[g] : le::Location{};
        if (at.bucket_id == 0) continue;  // a later write of the key won
        placed.push_back({.record = good[g], .at = at});
        ++counters_.rebuild_keys;
        counters_.rebuild_bytes += (*records)[good[g]].size;
    }
    if (result != ErrorCode::OK) {
        LOG(WARNING) << "real client: EC rebuild of " << what
                     << ": writing its values failed: " << toString(result);
    }

    // 5. Made this client's replicas at the master, where they are
    // (ReplaceLocalDisk: a tenant's at a time, kReplaceBatch a call); those
    // it says are gone deleted here (6).
    constexpr uint64_t kMax32 = std::numeric_limits<uint32_t>::max();
    std::map<std::string, std::vector<const Placed*>> by_tenant;
    for (const Placed& p : placed) {
        const auto split = DiskTier::SplitStorageKey((*records)[p.record].key);
        by_tenant[std::string(split->first)].push_back(&p);
    }
    std::array<uint64_t, 4> told{};
    std::vector<std::string> gone;
    ErrorCode replaced = ErrorCode::OK;
    for (const auto& [tenant, list] : by_tenant) {
        for (size_t at = 0; at < list.size() && replaced == ErrorCode::OK;
             at += kReplaceBatch) {
            const size_t end = std::min(list.size(), at + kReplaceBatch);
            lm::ReplaceLocalDiskRequest request{
                .client_id = session_->client_id(),
                .tenant_id = tenant,
                .stripe = task.stripe,
                .from_client_id = x.client_id,
                .from_bucket_id = x.bucket_id,
                .from_seal_tag = x.seal_tag,
                .items = {}};
            request.items.reserve(end - at);
            for (size_t n = at; n < end; ++n) {
                const Placed& p = *list[n];
                const fmt::Record& r = (*records)[p.record];
                // As NotifyOffloadSuccess's (R14): none over 32 bits.
                const bool fits =
                    p.at.bucket_id <= kMax32 && p.at.offset <= kMax32;
                request.items.push_back(
                    {.key =
                         std::string(DiskTier::SplitStorageKey(r.key)->second),
                     .size = r.size,
                     .new_bucket_id = fits ? p.at.bucket_id : 0,
                     .new_offset = fits ? p.at.offset : 0});
            }
            auto answer = co_await Replace(job, request);
            if (!answer) {
                replaced = answer.error();
                break;
            }
            for (size_t n = at; n < end; ++n) {
                const uint8_t kind = (*answer)[n - at];
                const size_t index =
                    kind >= lm::kReplaceReplaced && kind <= lm::kReplaceGone
                        ? kind
                        : 0;
                ++told[index];
                ++counters_.replace_results[index];
                if (kind == lm::kReplaceGone) {
                    gone.push_back((*records)[list[n]->record].key);
                }
            }
        }
        if (replaced != ErrorCode::OK) break;
    }
    if (!gone.empty()) {
        // Deleted at the master, or written again: this copy is no one's.
        auto deleted = co_await le::Delete(*engine_, std::move(gone));
        co_await ResumeOn(control_);
        for (size_t n = 0; n < deleted.size(); ++n) {
            if (deleted[n] != ErrorCode::OK) {
                LOG(WARNING) << "real client: EC rebuild of " << what
                             << ": deleting a value gone at the master failed: "
                             << toString(deleted[n]);
            }
        }
    }
    LOG(INFO) << "real client: EC rebuilt " << what << ": " << placed.size()
              << " values written here, " << dropped
              << " dropped (crc); the master took "
              << told[lm::kReplaceReplaced] << ", had "
              << told[lm::kReplaceAlreadyOnCaller] << " here already, "
              << told[lm::kReplaceGone] << " gone (deleted here), " << told[0]
              << " other"
              << (replaced != ErrorCode::OK
                      ? std::string(", ReplaceLocalDisk failed: ") +
                            toString(replaced)
                      : std::string());
    if (replaced != ErrorCode::OK) co_return replaced;
    co_return result;
}

Lazy<tl::expected<std::vector<uint8_t>, ErrorCode>> EcAgent::Replace(
    Job& job, const lm::ReplaceLocalDiskRequest& request) {
    tl::expected<std::vector<uint8_t>, ErrorCode> answer =
        tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    for (int attempt = 1; attempt <= kReplaceAttempts; ++attempt) {
        if (job.Over()) co_return tl::make_unexpected(job.WhyOver());
        lm::MasterClient* m = co_await Master();
        answer = co_await m->ReplaceLocalDisk(request);
        if (answer) break;
        const ErrorCode e = answer.error();
        LOG(WARNING) << "real client: ReplaceLocalDisk of "
                     << request.items.size() << " keys failed: " << toString(e);
        // Not answered, or not taken now: once more, a little later. A
        // master without it (NOT_SUPPORTED), or refusing: not again.
        if (e != ErrorCode::RPC_FAIL && e != ErrorCode::RPC_TIMEOUT &&
            e != ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS) {
            break;
        }
        if (attempt < kReplaceAttempts &&
            !co_await task_sleeper_.Sleep(
                std::chrono::milliseconds(100 * attempt))) {
            break;
        }
    }
    co_return answer;
}

// ------------------------------------------------------ degraded (R3)

void EcAgent::SetDegraded(std::vector<lm::EcStripeId> stripes) {
    std::sort(stripes.begin(), stripes.end());
    stripes.erase(std::unique(stripes.begin(), stripes.end()), stripes.end());
    std::lock_guard lock(mutex_);
    if (stripes.empty() != degraded_.empty()) {
        LOG(INFO) << "real client: the master has " << stripes.size()
                  << " stripes of this disk's parities degraded";
    }
    degraded_ = std::move(stripes);
    counters_.degraded = degraded_.size();
}

bool EcAgent::Degraded(const lm::EcStripeId& stripe) const {
    std::lock_guard lock(mutex_);
    return std::binary_search(degraded_.begin(), degraded_.end(), stripe);
}

void EcAgent::DegradedKept(
    const std::vector<std::pair<lm::EcStripeId, int64_t>>& kept) {
    counters_.degraded_kept += kept.size();
    // Their members' latest reads, where the master knows them (R17).
    const int64_t now = NowMs();
    std::lock_guard lock(mutex_);
    for (const auto& [stripe, idle] : kept) {
        if (idle < 0) continue;
        auto b = parity_bucket_.find(stripe);
        if (b == parity_bucket_.end()) continue;
        auto p = parities_.find(b->second);
        if (p == parities_.end()) continue;
        p->second->last_access_ms =
            std::max(p->second->last_access_ms, now - idle);
    }
}

// ------------------------------------------------------- for DiskTier

Lazy<void> EcAgent::WaitKnown(std::chrono::milliseconds max) {
    if (state_ >= 0 || stopping_) co_return;
    // Asked now, not at the next probe.
    beat_now_ = true;
    sleeper_.Wake();
    const auto until = Clock::now() + max;
    while (state_ < 0 && !stopping_ && Clock::now() < until) {
        if (!co_await task_sleeper_.Sleep(std::chrono::milliseconds(20))) break;
    }
}

Lazy<tl::expected<std::vector<int64_t>, ErrorCode>> EcAgent::StripeIdle(
    std::vector<lm::EcStripeId> stripes) {
    if (!active_ || stopping_) {
        co_return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    ++counters_.stripe_idle_calls;
    counters_.stripe_idle_stripes += stripes.size();
    lm::MasterClient* m = co_await Master();
    auto idle = co_await m->EcStripeIdle(std::move(stripes));
    if (!idle) {
        ++counters_.stripe_idle_failures;
        LOG(WARNING) << "real client: EcStripeIdle failed: "
                     << toString(idle.error());
    }
    co_return idle;
}

void EcAgent::ParitiesKept(
    const std::vector<std::pair<lm::EcStripeId, std::chrono::milliseconds>>&
        kept) {
    counters_.stripe_idle_kept += kept.size();
    const int64_t now = NowMs();
    std::lock_guard lock(mutex_);
    for (const auto& [stripe, idle] : kept) {
        auto b = parity_bucket_.find(stripe);
        if (b == parity_bucket_.end()) continue;
        auto p = parities_.find(b->second);
        if (p == parities_.end()) continue;
        p->second->last_access_ms =
            std::max(p->second->last_access_ms, now - idle.count());
    }
}

EcAgent::Stats EcAgent::GetStats() const {
    Stats s;
    s.state = counters_.state.load();
    s.ever_active = counters_.ever_active.load();
    s.ec_epoch = epoch_.load();
    s.probes = counters_.probes.load();
    s.heartbeats = counters_.heartbeats.load();
    s.heartbeat_failures = counters_.heartbeat_failures.load();
    s.full_reports = counters_.full_reports.load();
    s.full_pages = counters_.full_pages.load();
    s.events_sent = counters_.events_sent.load();
    s.outbox_overflows = counters_.outbox_overflows.load();
    s.epoch_changes = counters_.epoch_changes.load();
    s.tasks_dropped = counters_.tasks_dropped.load();
    s.encode_read_bytes = counters_.encode_read_bytes.load();
    s.parity_bytes = counters_.parity_bytes.load();
    s.dropped_members = counters_.dropped_members.load();
    s.encode_parity_gone = counters_.encode_parity_gone.load();
    s.parities_deleted = counters_.parities_deleted.load();
    s.stripe_idle_calls = counters_.stripe_idle_calls.load();
    s.stripe_idle_stripes = counters_.stripe_idle_stripes.load();
    s.stripe_idle_failures = counters_.stripe_idle_failures.load();
    s.stripe_idle_kept = counters_.stripe_idle_kept.load();
    s.rebuilds = counters_.rebuilds.load();
    s.rebuild_read_bytes = counters_.rebuild_read_bytes.load();
    s.rebuild_keys = counters_.rebuild_keys.load();
    s.rebuild_bytes = counters_.rebuild_bytes.load();
    s.rebuild_crc_dropped = counters_.rebuild_crc_dropped.load();
    for (size_t i = 0; i < s.replace_results.size(); ++i) {
        s.replace_results[i] = counters_.replace_results[i].load();
    }
    s.degraded = counters_.degraded.load();
    s.degraded_kept = counters_.degraded_kept.load();
    for (size_t i = 0; i < s.tasks_received.size(); ++i) {
        s.tasks_received[i] = counters_.tasks_received[i].load();
        s.tasks_done[i] = counters_.tasks_done[i].load();
        s.tasks_failed[i] = counters_.tasks_failed[i].load();
    }
    std::lock_guard lock(mutex_);
    s.outbox = outbox_.size();
    for (const auto& [b, p] : parities_) s.parities += !p->deleting;
    return s;
}

}  // namespace mooncake::v2::real_client
