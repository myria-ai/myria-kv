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

// Follows one key in etcd through its HTTP gateway (master-router.md 5):
// /v3/kv/range for its value now, then a /v3/watch stream from the next
// revision. The stream is renewed every kRenew from where it was (a stream
// that went silent is found so), and after a failure at the next endpoint,
// backing off; a compaction past where it was reads the key again. Runs on
// one executor; the key's value goes to a callback there.
#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <future>
#include <optional>
#include <string_view>
#include <string>
#include <vector>

#include <async_simple/coro/Lazy.h>
#include <ylt/coro_io/coro_io.hpp>

namespace cinatra {
class coro_http_client;
}

namespace mooncake::v2::master_router {

class EtcdWatch {
   public:
    struct Value {
        bool exists = false;
        std::string value;
        int64_t create_revision = 0;  // a new one each time it is created
        bool operator==(const Value&) const = default;
    };
    struct Options {
        std::chrono::milliseconds renew{60000};
        std::chrono::milliseconds timeout{2000};  // a range, a connection
        std::chrono::milliseconds backoff_min{100}, backoff_max{5000};
    };
    // `on_value`: on the executor, each time the key's value (or its being
    // absent) is read and differs from the last told; the first read always
    // told. `on_tried`: once, after the first read, told or failed.
    EtcdWatch(coro_io::ExecutorWrapper<>* executor,
              std::vector<std::string> endpoints, std::string key,
              std::function<void(const Value&)> on_value,
              std::function<void()> on_tried, Options options);
    ~EtcdWatch();  // Stop()
    void Start();
    // Ends the watch and waits for it. Not on the executor.
    void Stop();
    // Ends it without waiting: nothing is told from here on. Any thread.
    void Cancel();

    const std::string& key() const { return key_; }
    // Streams begun again after the first (renewals, failures).
    uint64_t restarts() const { return restarts_.load(); }

   private:
    enum class Ended { kRenew, kCompacted, kFailed };
    async_simple::coro::Lazy<void> Run();
    // The value now and the revision it was read at, or nothing.
    struct Read {
        Value value;
        int64_t revision = 0;
    };
    async_simple::coro::Lazy<std::optional<Read>> Range(
        const std::string& endpoint);
    async_simple::coro::Lazy<Ended> Stream(const std::string& endpoint);
    async_simple::coro::Lazy<bool> Sleep(std::chrono::milliseconds d);
    void Tell(const Value& v);
    void Tried();

    coro_io::ExecutorWrapper<>* executor_;
    const std::vector<std::string> endpoints_;
    const std::string key_;
    std::function<void(const Value&)> on_value_;
    std::function<void()> on_tried_;
    const Options options_;

    // On the executor.
    std::optional<Value> told_;
    int64_t revision_ = 0;  // the newest seen
    bool tried_ = false;
    cinatra::coro_http_client* live_ = nullptr;
    coro_io::period_timer* sleeping_ = nullptr;

    std::atomic<bool> stopping_{false};
    std::atomic<uint64_t> restarts_{0};
    bool started_ = false;
    std::promise<void> done_;
    std::future<void> done_future_;
};

// One read and one compare-and-swap of a key, for the table's copies
// (master-router.md 5). Each tries the endpoints in turn; `live`, if given,
// is set to the request in flight (to close it from the executor).
struct EtcdKey {
    bool exists = false;
    std::string value;
    int64_t mod_revision = 0;  // 0: absent
    std::string key;           // EtcdList's
};
async_simple::coro::Lazy<std::optional<EtcdKey>> EtcdGet(
    coro_io::ExecutorWrapper<>* executor,
    const std::vector<std::string>& endpoints, const std::string& key,
    std::chrono::milliseconds timeout,
    cinatra::coro_http_client** live = nullptr);
// Puts `value` if the key's mod revision is still `mod_revision` (0: if
// the key is absent). True: put; false: it moved (or appeared) meanwhile;
// nothing: no endpoint answered.
async_simple::coro::Lazy<std::optional<bool>> EtcdPutIf(
    coro_io::ExecutorWrapper<>* executor,
    const std::vector<std::string>& endpoints, const std::string& key,
    const std::string& value, int64_t mod_revision,
    std::chrono::milliseconds timeout,
    cinatra::coro_http_client** live = nullptr);

// Every key under `prefix`, and the revision they were read at: the
// registered masters (master-router.md 3.1).
struct EtcdKeys {
    int64_t revision = 0;
    std::vector<EtcdKey> kvs;  // by key
};
async_simple::coro::Lazy<std::optional<EtcdKeys>> EtcdList(
    coro_io::ExecutorWrapper<>* executor,
    const std::vector<std::string>& endpoints, const std::string& prefix,
    std::chrono::milliseconds timeout);
// One condition of a transaction: a key's (or, with `prefix`, every key's
// under it; none there compares as revision 0) create or mod revision,
// equal to or less than `revision`.
struct EtcdCompare {
    enum class Target { kCreate, kMod };
    enum class Result { kEqual, kLess };
    std::string key;
    bool prefix = false;
    Target target = Target::kCreate;
    Result result = Result::kEqual;
    int64_t revision = 0;
};
// One write of a transaction: a put, or the delete of a key.
struct EtcdOp {
    std::string key;
    std::optional<std::string> value;  // nothing: delete
};
// Every op if every condition holds, in one etcd transaction. True: done;
// false: a condition failed; nothing: no endpoint answered (or one that
// did not answer in time may have done it: read again to know).
async_simple::coro::Lazy<std::optional<bool>> EtcdTxn(
    coro_io::ExecutorWrapper<>* executor,
    const std::vector<std::string>& endpoints,
    const std::vector<EtcdCompare>& compares, const std::vector<EtcdOp>& ops,
    std::chrono::milliseconds timeout,
    cinatra::coro_http_client** live = nullptr);
// EtcdTxn of one put.
async_simple::coro::Lazy<std::optional<bool>> EtcdPutIfAll(
    coro_io::ExecutorWrapper<>* executor,
    const std::vector<std::string>& endpoints,
    const std::vector<EtcdCompare>& compares, const std::string& key,
    const std::string& value, std::chrono::milliseconds timeout,
    cinatra::coro_http_client** live = nullptr);

// The endpoints of "etcd://ep1,ep2;ep3" (',' or ';', as 1.x), or nothing if
// `address` is not one.
std::optional<std::vector<std::string>> EtcdEndpoints(std::string_view address);
// "mooncake-store/<cluster_id>/master_view", as 1.x's Simple HA.
std::string MasterViewKey(std::string_view cluster_id);
std::string VnodeTableKey(std::string_view cluster_id);
// "mooncake-store/<root>/masters/<cluster_id>": a cluster's master address,
// registered by its clients on the root's etcd (master-router.md 3.1).
std::string MastersPrefix(std::string_view root_cluster_id);
std::string MastersKey(std::string_view root_cluster_id,
                       std::string_view cluster_id);
// "mooncake-store/<root>/candidates/<cluster_id>": a cluster registered
// once the table was out, waiting for the tool to add it (master-router.md
// 3.2).
std::string CandidatesPrefix(std::string_view root_cluster_id);
std::string CandidatesKey(std::string_view root_cluster_id,
                          std::string_view cluster_id);

}  // namespace mooncake::v2::master_router
