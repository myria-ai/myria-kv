#pragma once

#include <glog/logging.h>

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <functional>
#include <future>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

namespace mooncake {

// Whether the per-peer breakers (PeerHealthTable) are on: unless
// MC_STORE_PEER_BREAKER is "0", "false", "no" or "off".
inline bool PeerBreakerEnabledByEnv() {
    const char* value = std::getenv("MC_STORE_PEER_BREAKER");
    if (value == nullptr) return true;
    const std::string_view v(value);
    return !(v == "0" || v == "false" || v == "no" || v == "off");
}

// How a PeerHealthTable probes. Outside the class: a nested struct with
// default member initializers cannot be a default argument in it (GCC).
struct PeerBreakerOptions {
    std::chrono::milliseconds probe_every{3000};
    std::chrono::milliseconds forget_after{60000};
    // How often the background thread looks for peers due for a probe.
    std::chrono::milliseconds tick{500};
    bool enabled = PeerBreakerEnabledByEnv();
};

// Peers -- other real clients, by an address of theirs -- found unreachable.
// A request to such a peer fails at once instead of waiting for a connect or
// transfer timeout; for a read, another replica is chosen instead where there
// is one. Requests never probe a peer: a background thread does, every
// `probe_every`, and the peer is reachable again once a probe is answered.
//
// Without this, a real client that went away (powered off, cut off) held up
// every request to it until the master expired it, each one waiting for its
// timeouts, and the transfer engine's single posting worker with it.
//
// A peer is found unreachable by the caller (PeerUnreachable), when a request
// to it fails for want of the peer. A peer no request has wanted for
// `forget_after` is no longer probed and forgotten: the next request to it
// goes out, as to any peer. Thread-safe. The clock is injected and
// ProbeDuePeers can be called directly, so tests need no real sleeps.
class PeerHealthTable {
   public:
    using Clock = std::function<std::chrono::steady_clock::time_point()>;
    // Whether `peer` answers. Blocking; bounds its own time (about 1 s).
    using Probe = std::function<bool(const std::string& peer)>;

    using Options = PeerBreakerOptions;

    enum class Event { kOpened, kRefused, kRecovered, kForgotten };
    // Called with the table's lock held: must be cheap and must not call the
    // table. No call is made after ClearObserver returns.
    using Observer = std::function<void(Event, const std::string& peer)>;

    struct Counters {
        uint64_t peers_found_unreachable = 0;
        uint64_t requests_refused = 0;
        uint64_t probes = 0;
        uint64_t probes_answered = 0;
        uint64_t peers_forgotten = 0;
    };

    // `what` names the peers in log lines, e.g. "Real client".
    PeerHealthTable(
        std::string what, Probe probe, Options options = Options(),
        Clock clock = [] { return std::chrono::steady_clock::now(); })
        : what_(std::move(what)),
          probe_(std::move(probe)),
          options_(options),
          clock_(std::move(clock)) {}

    ~PeerHealthTable() { Stop(); }

    PeerHealthTable(const PeerHealthTable&) = delete;
    PeerHealthTable& operator=(const PeerHealthTable&) = delete;

    const Options& options() const { return options_; }

    // Starts the background prober. No-op if started or disabled.
    void Start() {
        if (!options_.enabled) return;
        std::lock_guard<std::mutex> lock(thread_mutex_);
        if (running_) return;
        running_ = true;
        thread_ = std::thread([this] { Run(); });
    }

    // Stops the background prober; waits for a probe in progress.
    void Stop() {
        {
            std::lock_guard<std::mutex> lock(thread_mutex_);
            if (!running_) return;
            running_ = false;
        }
        wake_.notify_all();
        if (thread_.joinable()) thread_.join();
    }

    // Replaces the observer; returns a token for ClearObserver.
    uint64_t SetObserver(Observer observer) {
        std::lock_guard<std::mutex> lock(mutex_);
        observer_ = std::move(observer);
        return ++observer_token_;
    }

    // Removes the observer if it is still the one `token` was given for.
    void ClearObserver(uint64_t token) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (token == observer_token_) observer_ = nullptr;
    }

    // Whether a request to `peer` may go out. A refusal is counted, and
    // logged at most once a second per peer.
    bool Admit(const std::string& peer) {
        if (!options_.enabled) return true;
        uint64_t refused_to_log = 0;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            auto it = peers_.find(peer);
            if (it == peers_.end()) return true;
            const auto now = clock_();
            Health& h = it->second;
            h.last_wanted = now;
            ++counters_.requests_refused;
            ++h.refused_since_log;
            if (now - h.last_refusal_log >= std::chrono::seconds(1)) {
                refused_to_log = h.refused_since_log;
                h.refused_since_log = 0;
                h.last_refusal_log = now;
            }
            if (observer_) observer_(Event::kRefused, peer);
        }
        if (refused_to_log > 0) {
            LOG(WARNING) << "Refused " << refused_to_log
                         << " request(s) to unreachable " << what_ << " "
                         << peer;
        }
        return false;
    }

    // Whether `peer` is found unreachable, for choosing among replicas: not
    // counted as a refusal, but keeps the peer from being forgotten.
    bool IsDown(const std::string& peer) {
        if (!options_.enabled) return false;
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = peers_.find(peer);
        if (it == peers_.end()) return false;
        it->second.last_wanted = clock_();
        return true;
    }

    // A request to `peer` failed for want of the peer: it could not be
    // connected to, the request timed out, or the transfer failed. Returns
    // true if it was not already found unreachable.
    bool PeerUnreachable(const std::string& peer, const char* why) {
        if (!options_.enabled) return false;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            const auto now = clock_();
            auto [it, inserted] = peers_.try_emplace(peer);
            it->second.last_wanted = now;
            if (!inserted) return false;
            it->second.next_probe = now + options_.probe_every;
            ++counters_.peers_found_unreachable;
            if (observer_) observer_(Event::kOpened, peer);
        }
        LOG(WARNING) << what_ << " " << peer << " is unreachable (" << why
                     << "): requests to it fail at once; it is probed every "
                     << options_.probe_every.count() << " ms";
        return true;
    }

    // Probes the peers due for a probe, each on a thread of its own, and
    // waits for them; forgets the peers no request has wanted for a while.
    // The background thread calls this; tests call it directly.
    void ProbeDuePeers() {
        std::vector<std::string> due;
        std::vector<std::string> forgotten;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            const auto now = clock_();
            for (auto it = peers_.begin(); it != peers_.end();) {
                Health& h = it->second;
                if (!h.probing &&
                    now - h.last_wanted >= options_.forget_after) {
                    forgotten.push_back(it->first);
                    ++counters_.peers_forgotten;
                    if (observer_) observer_(Event::kForgotten, it->first);
                    it = peers_.erase(it);
                    continue;
                }
                if (!h.probing && now >= h.next_probe) {
                    h.probing = true;
                    ++counters_.probes;
                    due.push_back(it->first);
                }
                ++it;
            }
        }
        for (const auto& peer : forgotten) {
            LOG(INFO) << what_ << " " << peer << " not requested for "
                      << options_.forget_after.count()
                      << " ms: no longer probed";
        }
        if (due.empty()) return;

        std::vector<std::future<bool>> answers;
        answers.reserve(due.size());
        for (const auto& peer : due) {
            answers.push_back(std::async(std::launch::async, [this, peer] {
                try {
                    return probe_(peer);
                } catch (const std::exception& e) {
                    LOG(WARNING) << "Probe of " << what_ << " " << peer
                                 << " threw: " << e.what();
                    return false;
                }
            }));
        }
        for (size_t i = 0; i < due.size(); ++i) {
            ProbeFinished(due[i], answers[i].get());
        }
    }

    bool IsKnownDown(const std::string& peer) const {
        std::lock_guard<std::mutex> lock(mutex_);
        return peers_.count(peer) != 0;
    }

    Counters counters() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return counters_;
    }

   private:
    struct Health {
        bool probing = false;
        std::chrono::steady_clock::time_point next_probe{};
        std::chrono::steady_clock::time_point last_wanted{};
        std::chrono::steady_clock::time_point last_refusal_log{};
        uint64_t refused_since_log = 0;
    };

    void ProbeFinished(const std::string& peer, bool answered) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            auto it = peers_.find(peer);
            if (it == peers_.end()) return;
            if (!answered) {
                it->second.probing = false;
                it->second.next_probe = clock_() + options_.probe_every;
                return;
            }
            peers_.erase(it);
            ++counters_.probes_answered;
            if (observer_) observer_(Event::kRecovered, peer);
        }
        LOG(INFO) << what_ << " " << peer
                  << " answers a probe: requests to it go out again";
    }

    void Run() {
        std::unique_lock<std::mutex> lock(thread_mutex_);
        while (running_) {
            lock.unlock();
            ProbeDuePeers();
            lock.lock();
            wake_.wait_for(lock, options_.tick, [this] { return !running_; });
        }
    }

    const std::string what_;
    const Probe probe_;
    const Options options_;
    const Clock clock_;

    mutable std::mutex mutex_;
    std::unordered_map<std::string, Health> peers_;
    Counters counters_;
    Observer observer_;
    uint64_t observer_token_ = 0;

    std::mutex thread_mutex_;
    std::condition_variable wake_;
    bool running_ = false;
    std::thread thread_;
};

}  // namespace mooncake
