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

// Leases on peers found unreachable (real-client.md 9.8): while one holds,
// reads of the peer fail at once instead of each waiting to find it gone.
// One table per way of reading a peer: its disk (through its real client,
// by RPC address) and its memory (by TE, by the memory engine's TE
// address), apart because in its own process a memory engine outlives its
// real client (memory-engine.md 4.4).
//
// A peer found unreachable is down for `down_for`, and probed in the
// background meanwhile by its owner (DataPath): a probe unanswered renews
// the lease, one answered ends it at once. Only if no prober runs (the data
// path stopping) does the lease run out on its own; the first read after
// it probes then (kProbeFirst). A peer no read asked about for
// `forget_after` is forgotten, its prober ended: a restarted memory engine
// listens on a new TE port, and the old one is never answered again. Any
// thread.
#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <string>

namespace mooncake::v2::real_client {

class PeerLeases {
   public:
    using Clock = std::chrono::steady_clock;

    PeerLeases(std::chrono::milliseconds down_for,
               std::chrono::milliseconds forget_after)
        : down_for_(down_for), forget_after_(forget_after) {}

    enum class Admission {
        kGo,
        kRefused,
        // Down, its lease over and no prober: the caller probes it first.
        kProbeFirst,
    };
    // `epoch`: one more each time the peer was found unreachable; a
    // connection made at an older one may be dead.
    Admission Admit(const std::string& peer, uint64_t* epoch = nullptr) {
        std::lock_guard lock(mutex_);
        auto it = peers_.find(peer);
        if (epoch) *epoch = it == peers_.end() ? 0 : it->second.epoch;
        if (it == peers_.end()) return Admission::kGo;
        Peer& p = it->second;
        p.last_asked = Clock::now();
        if (!p.down) return Admission::kGo;
        if (p.prober || p.probing || Clock::now() < p.down_until) {
            ++refused_;
            return Admission::kRefused;
        }
        p.probing = true;
        return Admission::kProbeFirst;
    }

    // Whether Admit would refuse it now, counted as Admit counts; false
    // when it would go (or probe first: the caller's call does that).
    bool Refuse(const std::string& peer) {
        std::lock_guard lock(mutex_);
        auto it = peers_.find(peer);
        if (it == peers_.end() || !it->second.down) return false;
        Peer& p = it->second;
        p.last_asked = Clock::now();
        if (p.prober || p.probing || Clock::now() < p.down_until) {
            ++refused_;
            return true;
        }
        return false;
    }

    // Whether Admit would refuse it now, for choosing among replicas
    // (mooncake-2.0/cross-host-replica.md 4.2): asked about (forget_after runs
    // from now, as 1.x counts a replica passed over as a request to its owner),
    // but neither counted as refused nor taken for a probe.
    bool IsDown(const std::string& peer) {
        std::lock_guard lock(mutex_);
        auto it = peers_.find(peer);
        if (it == peers_.end() || !it->second.down) return false;
        Peer& p = it->second;
        p.last_asked = Clock::now();
        return p.prober || p.probing || Clock::now() < p.down_until;
    }

    struct Found {
        bool tripped = false;       // it was up: now down
        bool start_prober = false;  // the caller starts one (ProberEnded)
    };
    // Found unreachable now: down for down_for from now. `failure`: by a
    // read, not by the prober's renewal (TE's own pause runs from it,
    // LastFailure; and it counts as asked about).
    Found Down(const std::string& peer, bool failure = true) {
        std::lock_guard lock(mutex_);
        Sweep();
        Peer& p = peers_[peer];
        if (failure) p.last_asked = Clock::now();
        Found found{.tripped = !p.down, .start_prober = !p.prober};
        if (found.tripped) {
            ++trips_;
            p.down_since = Clock::now();
        }
        p.down = true;
        p.probing = false;
        p.down_until = Clock::now() + down_for_;
        if (failure) p.last_failure = Clock::now();
        ++p.epoch;
        p.prober = true;
        return found;
    }
    // Answered (a probe, or a read): up again. How long it was down, if it
    // was.
    std::optional<std::chrono::milliseconds> Up(const std::string& peer) {
        std::lock_guard lock(mutex_);
        Peer& p = peers_[peer];
        p.last_ok = Clock::now();
        if (!p.down) return std::nullopt;
        p.down = false;
        p.probing = false;
        ++releases_;
        return std::chrono::duration_cast<std::chrono::milliseconds>(
            Clock::now() - p.down_since);
    }
    // The last time it answered (Up).
    Clock::time_point LastOk(const std::string& peer) {
        std::lock_guard lock(mutex_);
        auto it = peers_.find(peer);
        return it == peers_.end() ? Clock::time_point{} : it->second.last_ok;
    }
    // The prober's next round: false, and it is over, when the peer is up
    // again (a read answered meanwhile), forgotten (`*forgotten` set), or
    // `stopping`.
    bool KeepProbing(const std::string& peer, bool stopping,
                     bool* forgotten = nullptr) {
        std::lock_guard lock(mutex_);
        auto it = peers_.find(peer);
        if (it == peers_.end()) return false;
        Peer& p = it->second;
        if (p.down && !stopping &&
            Clock::now() - p.last_asked >= forget_after_) {
            peers_.erase(it);
            ++forgotten_;
            if (forgotten) *forgotten = true;
            return false;
        }
        if (p.down && !stopping) return true;
        p.prober = false;
        return false;
    }
    // The prober ended without a round (could not start, or stopped).
    void ProberEnded(const std::string& peer) {
        std::lock_guard lock(mutex_);
        auto it = peers_.find(peer);
        if (it != peers_.end()) it->second.prober = false;
    }
    // The last time a read found it unreachable.
    Clock::time_point LastFailure(const std::string& peer) {
        std::lock_guard lock(mutex_);
        auto it = peers_.find(peer);
        return it == peers_.end() ? Clock::time_point{}
                                  : it->second.last_failure;
    }

    struct Stats {
        uint64_t down = 0;      // peers down now
        uint64_t trips = 0;     // times one went down
        uint64_t releases = 0;  // times one came back
        uint64_t refused = 0;   // admissions refused
        uint64_t forgotten = 0; // down, and no longer asked about
    };
    Stats GetStats() const {
        std::lock_guard lock(mutex_);
        Stats s{.trips = trips_,
                .releases = releases_,
                .refused = refused_,
                .forgotten = forgotten_};
        for (const auto& [_, p] : peers_) s.down += p.down;
        return s;
    }

   private:
    // Up and not asked about (nor answered) for forget_after: dropped, so
    // that peers seen once do not pile up.
    void Sweep() {
        const auto now = Clock::now();
        for (auto it = peers_.begin(); it != peers_.end();) {
            const Peer& p = it->second;
            if (!p.down && !p.prober &&
                now - std::max(p.last_asked, p.last_ok) >= forget_after_) {
                it = peers_.erase(it);
            } else {
                ++it;
            }
        }
    }
    struct Peer {
        bool down = false;
        bool probing = false;  // a kProbeFirst caller is at it
        bool prober = false;   // a background prober runs
        Clock::time_point down_until{}, down_since{}, last_failure{},
            last_ok{}, last_asked{};
        uint64_t epoch = 0;
    };
    const std::chrono::milliseconds down_for_, forget_after_;
    mutable std::mutex mutex_;
    std::map<std::string, Peer> peers_;
    uint64_t trips_ = 0, releases_ = 0, refused_ = 0, forgotten_ = 0;
};

}  // namespace mooncake::v2::real_client
