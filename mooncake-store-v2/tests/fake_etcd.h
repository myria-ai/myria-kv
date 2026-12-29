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

// An etcd that speaks its HTTP gateway as master-router reads it:
// /v3/kv/range, and /v3/watch streams (chunked, one JSON object a line),
// compactions, streams cut. Tests of master-router and the real client.
#pragma once

#include <atomic>
#include <cstring>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include <ylt/coro_http/coro_http_server.hpp>
#include <ylt/coro_io/coro_io.hpp>
#include <ylt/struct_json/json_reader.h>

namespace mooncake::v2::testing {

using namespace std::chrono_literals;

inline std::string B64(std::string_view in) {
    static constexpr char k[] =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    std::string out;
    uint32_t acc = 0;
    int bits = 0;
    for (unsigned char c : in) {
        acc = (acc << 8) | c;
        bits += 8;
        while (bits >= 6) {
            bits -= 6;
            out += k[(acc >> bits) & 63];
        }
    }
    if (bits > 0) out += k[(acc << (6 - bits)) & 63];
    while (out.size() % 4) out += '=';
    return out;
}
inline std::string UnB64(std::string_view in) {
    static constexpr char k[] =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    std::string out;
    uint32_t acc = 0;
    int bits = 0;
    for (char c : in) {
        if (c == '=') break;
        acc = (acc << 6) | uint32_t(std::strchr(k, c) - k);
        bits += 6;
        if (bits >= 8) {
            bits -= 8;
            out += char((acc >> bits) & 0xff);
        }
    }
    return out;
}

struct RangeRequest {
    std::string key;
    std::string range_end;  // empty: the key alone
};
YLT_REFL(RangeRequest, key, range_end);
struct CreateRequest {
    std::string key;
    int64_t start_revision = 0;
};
YLT_REFL(CreateRequest, key, start_revision);
struct WatchRequest {
    CreateRequest create_request;
};
YLT_REFL(WatchRequest, create_request);
struct TxnCompare {
    std::string target;  // MOD or CREATE; EQUAL or LESS
    std::string key;
    std::string range_end;  // every key in [key, range_end)
    std::string result;
    std::string mod_revision;
    std::string create_revision;
};
YLT_REFL(TxnCompare, target, key, range_end, result, mod_revision,
         create_revision);
struct TxnPut {
    std::string key;
    std::string value;
};
YLT_REFL(TxnPut, key, value);
struct TxnDelete {
    std::string key;
};
YLT_REFL(TxnDelete, key);
struct TxnOp {
    std::optional<TxnPut> request_put;
    std::optional<TxnDelete> request_delete_range;
};
YLT_REFL(TxnOp, request_put, request_delete_range);
struct TxnRequest {
    std::vector<TxnCompare> compare;
    std::vector<TxnOp> success;
};
YLT_REFL(TxnRequest, compare, success);

// etcd as its gateway answers, one revision counter, every change kept
// (back to the compaction).
class FakeEtcd {
   public:
    FakeEtcd() {
        server_ = std::make_unique<coro_http::coro_http_server>(2, 0);
        server_->set_http_handler<coro_http::POST>(
            "/v3/kv/range", [this](coro_http::coro_http_request& req,
                                   coro_http::coro_http_response& resp) {
                RangeRequest r;
                struct_json::from_json(r, req.get_body());
                std::lock_guard lock(mutex_);
                ++ranges;
                std::string kvs;
                if (!r.range_end.empty()) {
                    // [key, range_end): every key under a prefix, by key.
                    const std::string from = UnB64(r.key);
                    const std::string to = UnB64(r.range_end);
                    int n = 0;
                    for (auto it = kv_.lower_bound(from);
                         it != kv_.end() && it->first < to; ++it, ++n) {
                        kvs += (n ? "," : "") + KvJson(it->first, it->second);
                    }
                    if (n) {
                        kvs = ",\"kvs\":[" + kvs + "],\"count\":\"" +
                              std::to_string(n) + "\"";
                    }
                } else if (auto it = kv_.find(UnB64(r.key)); it != kv_.end()) {
                    kvs = ",\"kvs\":[" + KvJson(it->first, it->second) +
                          "],\"count\":\"1\"";
                }
                resp.set_status_and_content(coro_http::status_type::ok,
                                            "{\"header\":{\"revision\":\"" +
                                                std::to_string(rev_) + "\"}" +
                                                kvs + "}");
            });
        // Compare-and-swap as master-router asks it: every compare EQUAL on
        // the mod or create revision, puts on success.
        server_->set_http_handler<coro_http::POST>(
            "/v3/kv/txn", [this](coro_http::coro_http_request& req,
                                 coro_http::coro_http_response& resp) {
                TxnRequest t;
                struct_json::from_json(t, req.get_body());
                bool ok = true;
                // Compared and put under one lock, as etcd's txn is atomic.
                std::lock_guard lock(mutex_);
                {
                    ++txns;
                    for (const auto& c : t.compare) {
                        // As etcd: each key of the range compared; none
                        // there compares as revision 0.
                        std::vector<std::pair<int64_t, int64_t>> revs;
                        const std::string from = UnB64(c.key);
                        if (c.range_end.empty()) {
                            if (auto it = kv_.find(from); it != kv_.end()) {
                                revs.emplace_back(it->second.mod,
                                                  it->second.create);
                            }
                        } else {
                            const std::string to = UnB64(c.range_end);
                            for (auto it = kv_.lower_bound(from);
                                 it != kv_.end() && it->first < to; ++it) {
                                revs.emplace_back(it->second.mod,
                                                  it->second.create);
                            }
                        }
                        if (revs.empty()) revs.emplace_back(0, 0);
                        const bool mod = c.target == "MOD";
                        if (!mod && c.target != "CREATE") ok = false;
                        const int64_t want = std::strtoll(
                            (mod ? c.mod_revision : c.create_revision).c_str(),
                            nullptr, 10);
                        for (const auto& [m, cr] : revs) {
                            const int64_t have = mod ? m : cr;
                            ok &=
                                c.result == "LESS" ? have < want : have == want;
                        }
                    }
                }
                if (ok) {
                    for (const auto& op : t.success) {
                        if (op.request_put) {
                            PutLocked(UnB64(op.request_put->key),
                                      UnB64(op.request_put->value));
                        } else if (op.request_delete_range) {
                            DeleteLocked(UnB64(op.request_delete_range->key));
                        }
                    }
                }
                resp.set_status_and_content(
                    coro_http::status_type::ok,
                    "{\"header\":" + Header() +
                        (ok ? ",\"succeeded\":true" : "") + "}");
            });
        server_->set_http_handler<coro_http::POST>(
            "/v3/watch",
            [this](coro_http::coro_http_request& req,
                   coro_http::coro_http_response& resp)
                -> async_simple::coro::Lazy<void> {
                co_await Watch(req, resp);
            });
        started_ = !server_->async_start().hasResult();
    }
    ~FakeEtcd() {
        stopping_ = true;
        server_->stop();
    }
    bool started() const { return started_; }
    std::string endpoint() const {
        return "127.0.0.1:" + std::to_string(server_->port());
    }
    std::string address() const { return "etcd://" + endpoint(); }

    void Put(const std::string& key, const std::string& value) {
        std::lock_guard lock(mutex_);
        PutLocked(key, value);
    }
    void PutLocked(const std::string& key, const std::string& value) {
        ++rev_;
        auto [it, fresh] = kv_.try_emplace(key);
        if (fresh) it->second.create = rev_;
        it->second.value = value;
        it->second.mod = rev_;
        history_.push_back(Change{rev_, key, false, it->second});
    }
    void Delete(const std::string& key) {
        std::lock_guard lock(mutex_);
        DeleteLocked(key);
    }
    void DeleteLocked(const std::string& key) {
        auto it = kv_.find(key);
        if (it == kv_.end()) return;
        ++rev_;
        history_.push_back(Change{rev_, key, true, {}});
        kv_.erase(it);
    }
    // Keeps nothing at or before `rev` for watches to replay.
    void Compact() {
        std::lock_guard lock(mutex_);
        compacted_ = rev_;
    }
    // Every stream ends now (as a connection cut).
    void CutWatches() { ++cut_; }
    // Changes are kept but not streamed while paused (a stalled stream).
    void Pause(bool on) { paused_ = on; }
    int watching() const { return watching_.load(); }
    std::atomic<int> ranges{0}, txns{0};
    std::string Get(const std::string& key) {
        std::lock_guard lock(mutex_);
        auto it = kv_.find(key);
        return it == kv_.end() ? "" : it->second.value;
    }

   private:
    struct Value {
        std::string value;
        int64_t create = 0, mod = 0;
    };
    struct Change {
        int64_t rev;
        std::string key;
        bool deleted;
        Value v;
    };
    static std::string KvJson(const std::string& key, const Value& v) {
        return "{\"key\":\"" + B64(key) + "\",\"create_revision\":\"" +
               std::to_string(v.create) + "\",\"mod_revision\":\"" +
               std::to_string(v.mod) + "\",\"version\":\"1\",\"value\":\"" +
               B64(v.value) + "\"}";
    }
    std::string Header() const {
        return "{\"revision\":\"" + std::to_string(rev_) + "\"}";
    }

    async_simple::coro::Lazy<void> Watch(coro_http::coro_http_request& req,
                                         coro_http::coro_http_response& resp) {
        WatchRequest w;
        struct_json::from_json(w, req.get_body());
        const std::string key = UnB64(w.create_request.key);
        int64_t next = w.create_request.start_revision;
        const int cut = cut_.load();
        resp.set_format_type(coro_http::format_type::chunked);
        auto* conn = resp.get_conn();
        if (!co_await conn->begin_chunked()) co_return;
        ++watching_;
        std::string first;
        {
            std::lock_guard lock(mutex_);
            if (next > 0 && next <= compacted_) {
                first = "{\"result\":{\"header\":" + Header() +
                        ",\"canceled\":true,\"compact_revision\":\"" +
                        std::to_string(compacted_) + "\"}}\n";
            } else {
                first = "{\"result\":{\"header\":" + Header() +
                        ",\"created\":true}}\n";
                if (next <= 0) next = rev_ + 1;
            }
        }
        bool ok = co_await conn->write_chunked(first);
        const bool canceled = first.find("canceled") != std::string::npos;
        while (ok && !canceled && !stopping_ && cut_.load() == cut) {
            std::string out;
            if (!paused_) {
                std::lock_guard lock(mutex_);
                for (const Change& c : history_) {
                    if (c.rev < next || c.key != key) continue;
                    out +=
                        "{\"result\":{\"header\":{\"revision\":\"" +
                        std::to_string(c.rev) + "\"},\"events\":[" +
                        (c.deleted ? "{\"type\":\"DELETE\",\"kv\":{\"key\":\"" +
                                         B64(c.key) + "\",\"mod_revision\":\"" +
                                         std::to_string(c.rev) + "\"}}"
                                   : "{\"kv\":" + KvJson(c.key, c.v) + "}") +
                        "]}}\n";
                }
                next = rev_ + 1;
            }
            if (!out.empty()) ok = co_await conn->write_chunked(out);
            co_await coro_io::sleep_for(5ms);
        }
        --watching_;
        co_await conn->end_chunked();
    }

    std::unique_ptr<coro_http::coro_http_server> server_;
    bool started_ = false;
    std::atomic<bool> stopping_{false}, paused_{false};
    std::atomic<int> cut_{0}, watching_{0};
    std::mutex mutex_;
    int64_t rev_ = 1, compacted_ = 0;
    std::map<std::string, Value> kv_;
    std::vector<Change> history_;
};

}  // namespace mooncake::v2::testing
