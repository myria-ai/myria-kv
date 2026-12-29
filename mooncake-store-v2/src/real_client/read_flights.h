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

// Single-flight registry for coalescing concurrent SSD reads
// (mooncake-2.0/read-coalescing.md 3.5, 4).
//
// Whole-batch subset: Acquire, Retire (for readers whose leader copies
// into waiters' caller-owned parts), Publish, Abandon, Wait, Leave,
// DetachMembers (reverse index by storage key for Put invalidation), and Clear.
// Notifier, TryTake, and kLeadOnly are omitted until a layer chooses per-key
// coalescing.
#pragma once

#include <async_simple/coro/Lazy.h>
#include <glog/logging.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include "mooncake_v2/real_client/runtime.h"

namespace mooncake::v2::real_client {

template <typename Key, typename Value, typename Payload = std::monostate,
          typename Hash = std::hash<Key>>
class ReadFlights {
    enum class WaiterState : uint8_t { kJoined, kTaken, kLeft, kDone };

    struct Waiter {
        Payload payload{};
        WaiterState state = WaiterState::kJoined;
        OneShot ready;
        std::optional<Value> result;
    };

    struct Flight {
        Key key{};
        std::vector<std::string> members;
        bool in_table = false;  // guarded by Table::mutex
        std::mutex mu;          // lock order: Table::mutex before Flight::mu
        bool retired = false;
        bool finished = false;
        std::vector<std::shared_ptr<Waiter>> waiters;
    };

    struct Table {
        mutable std::mutex mutex;
        std::unordered_map<Key, std::shared_ptr<Flight>, Hash> active;
        std::unordered_map<std::string, std::unordered_set<Flight*>> by_member;
        std::atomic<size_t> indexed_members{0};
        std::atomic<size_t> waiters{0};
    };

    static void EraseMembersLocked(Table& table, Flight& flight) {
        if (flight.members.empty()) return;
        for (const auto& m : flight.members) {
            auto mit = table.by_member.find(m);
            if (mit == table.by_member.end()) continue;
            mit->second.erase(&flight);
            if (mit->second.empty()) table.by_member.erase(mit);
        }
        table.indexed_members.store(table.by_member.size(),
                                    std::memory_order_release);
    }

    static void EraseLocked(Table& table, Flight& flight) {
        if (!flight.in_table) return;
        flight.in_table = false;
        EraseMembersLocked(table, flight);
        auto it = table.active.find(flight.key);
        if (it != table.active.end() && it->second.get() == &flight) {
            table.active.erase(it);
        }
    }

    static void DetachMemberLocked(Table& table, const std::string& member) {
        if (table.by_member.empty()) return;
        auto it = table.by_member.find(member);
        if (it == table.by_member.end()) return;
        std::vector<Flight*> doomed(it->second.begin(), it->second.end());
        for (Flight* f : doomed) EraseLocked(table, *f);
    }

   public:
    // Move-only handle returned by Acquire.
    // - Leader destroyed before Publish/Abandon automatically calls Abandon.
    // - Waiter must leave via Wait() or Leave() before destruction so the
    //   leader never writes to caller-owned payload buffers after return.
    // - Precondition: caller coroutines holding a waiter Ticket must run to
    //   completion (or remain undestroyed once IO threads stop); externally
    //   destroying a suspended frame while in kTaken triggers DFATAL in debug
    //   builds and leaves the leader writing to freed caller buffers.
    class Ticket {
       public:
        Ticket() = default;
        Ticket(Ticket&& other) noexcept
            : role_(std::exchange(other.role_, Role::kNone)),
              table_(std::move(other.table_)),
              flight_(std::move(other.flight_)),
              waiter_(std::move(other.waiter_)) {
            other.table_.reset();
        }
        Ticket& operator=(Ticket&& other) noexcept {
            if (this != &other) {
                ResetOnDestroy();
                role_ = std::exchange(other.role_, Role::kNone);
                table_ = std::move(other.table_);
                other.table_.reset();
                flight_ = std::move(other.flight_);
                waiter_ = std::move(other.waiter_);
            }
            return *this;
        }
        Ticket(const Ticket&) = delete;
        Ticket& operator=(const Ticket&) = delete;
        ~Ticket() { ResetOnDestroy(); }

        bool IsLeader() const { return role_ == Role::kLeader; }

        // Leader: detaches from table (new readers become leaders) and takes
        // payloads of all currently joined waiters. If none remain, closes the
        // flight immediately and subsequent Publish/Abandon are no-ops.
        std::vector<Payload> Retire() {
            if (role_ != Role::kLeader || !flight_) return {};
            if (auto t = table_.lock()) {
                std::lock_guard lock(t->mutex);
                EraseLocked(*t, *flight_);
            }
            std::vector<Payload> out;
            {
                std::lock_guard lock(flight_->mu);
                if (flight_->retired || flight_->finished) return {};
                flight_->retired = true;
                out.reserve(flight_->waiters.size());
                for (auto& w : flight_->waiters) {
                    if (w->state == WaiterState::kJoined) {
                        w->state = WaiterState::kTaken;
                        out.push_back(std::move(w->payload));
                    }
                }
                if (out.empty()) {
                    flight_->finished = true;
                    flight_->waiters.clear();
                }
            }
            if (out.empty()) {
                role_ = Role::kNone;
                flight_.reset();
                table_.reset();
            }
            return out;
        }

        // Leader: publishes `value` to all joined/taken waiters and wakes them
        // outside any lock. Implicitly detaches if Retire() was not called.
        void Publish(Value value) { Finish(std::move(value)); }

        // Leader: abandons the flight; waiters receive std::nullopt and reread.
        void Abandon() { Finish(std::nullopt); }

        // Waiter: suspends until leader publishes or abandons.
        async_simple::coro::Lazy<std::optional<Value>> Wait() {
            if (role_ != Role::kWaiter || !flight_ || !waiter_) {
                co_return std::nullopt;
            }
            auto flight = std::move(flight_);
            auto waiter = std::move(waiter_);
            auto table_weak = std::move(table_);
            role_ = Role::kNone;
            auto release_waiter = [&] {
                if (auto t = table_weak.lock()) {
                    t->waiters.fetch_sub(1, std::memory_order_relaxed);
                }
            };
            {
                std::lock_guard lock(flight->mu);
                if (waiter->state == WaiterState::kDone) {
                    auto out = std::move(waiter->result);
                    waiter->result.reset();
                    release_waiter();
                    co_return out;
                }
            }
            co_await waiter->ready.Wait();
            std::lock_guard lock(flight->mu);
            auto out = std::move(waiter->result);
            waiter->result.reset();
            release_waiter();
            co_return out;
        }

        // Waiter: leaves without using the result. Withdraws immediately if
        // payload was not retired yet; if already taken by the leader, waits
        // until Publish/Abandon so the leader is guaranteed done writing.
        async_simple::coro::Lazy<void> Leave() {
            if (role_ != Role::kWaiter || !flight_ || !waiter_) co_return;
            auto flight = std::move(flight_);
            auto waiter = std::move(waiter_);
            auto table_weak = std::move(table_);
            role_ = Role::kNone;
            bool wait = false;
            {
                std::lock_guard lock(flight->mu);
                if (waiter->state == WaiterState::kJoined) {
                    waiter->state = WaiterState::kLeft;
                    waiter->payload = {};
                } else if (waiter->state == WaiterState::kTaken) {
                    wait = true;
                } else {
                    waiter->result.reset();
                    waiter->payload = {};
                }
            }
            if (wait) {
                co_await waiter->ready.Wait();
                std::lock_guard lock(flight->mu);
                waiter->result.reset();
                waiter->payload = {};
            }
            if (auto t = table_weak.lock()) {
                t->waiters.fetch_sub(1, std::memory_order_relaxed);
            }
        }

       private:
        friend class ReadFlights;
        enum class Role : uint8_t { kNone, kLeader, kWaiter };

        Ticket(Role role, std::weak_ptr<Table> table,
               std::shared_ptr<Flight> flight, std::shared_ptr<Waiter> waiter)
            : role_(role),
              table_(std::move(table)),
              flight_(std::move(flight)),
              waiter_(std::move(waiter)) {}

        void Finish(std::optional<Value> value) {
            if (role_ != Role::kLeader || !flight_) return;
            auto flight = std::move(flight_);
            auto table_weak = std::move(table_);
            role_ = Role::kNone;
            if (auto t = table_weak.lock()) {
                std::lock_guard lock(t->mutex);
                EraseLocked(*t, *flight);
            }
            std::vector<std::shared_ptr<Waiter>> wake;
            {
                std::lock_guard lock(flight->mu);
                if (flight->finished) return;
                flight->retired = true;
                flight->finished = true;
                wake.reserve(flight->waiters.size());
                for (auto& w : flight->waiters) {
                    if (w->state == WaiterState::kJoined ||
                        w->state == WaiterState::kTaken) {
                        w->result = value;
                        w->state = WaiterState::kDone;
                        w->payload = {};
                        wake.push_back(std::move(w));
                    }
                }
                flight->waiters.clear();
            }
            for (auto& w : wake) w->ready.Set();
        }

        void ResetOnDestroy() {
            if (role_ == Role::kLeader) {
                Abandon();
                return;
            }
            if (role_ == Role::kWaiter && flight_ && waiter_) {
                auto flight = std::move(flight_);
                auto waiter = std::move(waiter_);
                if (auto t = table_.lock()) {
                    t->waiters.fetch_sub(1, std::memory_order_relaxed);
                }
                table_.reset();
                role_ = Role::kNone;
                std::lock_guard lock(flight->mu);
                if (waiter->state == WaiterState::kJoined) {
                    waiter->state = WaiterState::kLeft;
                    waiter->payload = {};
                    LOG(DFATAL) << "ReadFlights: waiter ticket destroyed "
                                   "before Wait() or Leave()";
                } else if (waiter->state == WaiterState::kTaken) {
                    LOG(DFATAL) << "ReadFlights: retired waiter ticket "
                                   "destroyed while leader may write payload";
                } else {
                    waiter->result.reset();
                    waiter->payload = {};
                    LOG(DFATAL) << "ReadFlights: completed waiter ticket "
                                   "destroyed without Wait() or Leave()";
                }
            }
        }

        Role role_ = Role::kNone;
        std::weak_ptr<Table> table_;
        std::shared_ptr<Flight> flight_;
        std::shared_ptr<Waiter> waiter_;
    };

    // Joins an in-flight batch for `key` (passing `payload` to the leader), or
    // creates a new flight as leader indexed by `members` for DetachMembers().
    Ticket Acquire(const Key& key, Payload payload,
                   const std::vector<std::string_view>& members = {}) {
        std::lock_guard lock(table_->mutex);
        if (auto it = table_->active.find(key); it != table_->active.end()) {
            auto flight = it->second;
            {
                std::lock_guard flock(flight->mu);
                if (!flight->retired && !flight->finished) {
                    auto waiter = std::make_shared<Waiter>();
                    waiter->payload = std::move(payload);
                    flight->waiters.push_back(waiter);
                    table_->waiters.fetch_add(1, std::memory_order_relaxed);
                    return Ticket(Ticket::Role::kWaiter, table_,
                                  std::move(flight), std::move(waiter));
                }
            }
            EraseLocked(*table_, *flight);
        }
        auto flight = std::make_shared<Flight>();
        flight->key = key;
        flight->in_table = true;
        struct Rollback {
            Table& table;
            Flight& flight;
            bool active = true;
            ~Rollback() {
                if (active) {
                    flight.in_table = false;
                    EraseMembersLocked(table, flight);
                }
            }
        } rollback{*table_, *flight};
        flight->members.reserve(members.size());
        for (std::string_view m : members) {
            std::string s(m);
            auto [bit, created] = table_->by_member.try_emplace(s);
            try {
                if (bit->second.insert(flight.get()).second) {
                    flight->members.push_back(std::move(s));
                }
            } catch (...) {
                if (created && bit->second.empty()) {
                    table_->by_member.erase(bit);
                }
                throw;
            }
        }
        if (!flight->members.empty()) {
            table_->indexed_members.store(table_->by_member.size(),
                                          std::memory_order_release);
        }
        table_->active.emplace(flight->key, flight);
        rollback.active = false;
        return Ticket(Ticket::Role::kLeader, table_, std::move(flight),
                      nullptr);
    }

    // Lock-free fast check: true iff at least one active flight is indexed by
    // member key (regardless of whether any waiter has joined it yet).
    bool has_indexed_members() const {
        return table_->indexed_members.load(std::memory_order_acquire) != 0;
    }

    // Detaches every active flight matching any member emitted by `for_each`
    // under a single table lock. `for_each` receives `void(const std::string&)`
    // so callers can reuse one scratch buffer across a batch.
    template <typename Fn>
    void DetachMembers(Fn&& for_each) {
        if (!has_indexed_members()) return;
        std::lock_guard lock(table_->mutex);
        if (table_->by_member.empty()) return;
        for_each([&](const std::string& member) {
            DetachMemberLocked(*table_, member);
        });
    }

    void Clear() {
        std::lock_guard lock(table_->mutex);
        for (auto& [k, f] : table_->active) f->in_table = false;
        table_->active.clear();
        table_->by_member.clear();
        table_->indexed_members.store(0, std::memory_order_release);
    }

    size_t size() const {
        std::lock_guard lock(table_->mutex);
        return table_->active.size();
    }
    size_t member_index_size() const {
        std::lock_guard lock(table_->mutex);
        return table_->by_member.size();
    }
    size_t waiters_in_flight() const {
        return table_->waiters.load(std::memory_order_relaxed);
    }

   private:
    std::shared_ptr<Table> table_ = std::make_shared<Table>();
};

}  // namespace mooncake::v2::real_client
