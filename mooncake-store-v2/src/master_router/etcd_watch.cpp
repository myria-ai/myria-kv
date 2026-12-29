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

#include "master_router/etcd_watch.h"

#include <algorithm>
#include <cstring>
#include <optional>

#include <glog/logging.h>
#include <ylt/coro_http/coro_http_client.hpp>
#include <ylt/struct_json/json_reader.h>

namespace mooncake::v2::master_router {

using async_simple::coro::Lazy;

namespace {

constexpr char kBase64[] =
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

std::string Base64Encode(std::string_view in) {
    std::string out;
    out.reserve((in.size() + 2) / 3 * 4);
    size_t i = 0;
    for (; i + 2 < in.size(); i += 3) {
        const uint32_t v = (uint8_t(in[i]) << 16) | (uint8_t(in[i + 1]) << 8) |
                           uint8_t(in[i + 2]);
        out += kBase64[v >> 18];
        out += kBase64[(v >> 12) & 63];
        out += kBase64[(v >> 6) & 63];
        out += kBase64[v & 63];
    }
    if (i + 1 == in.size()) {
        const uint32_t v = uint8_t(in[i]) << 16;
        out += kBase64[v >> 18];
        out += kBase64[(v >> 12) & 63];
        out += "==";
    } else if (i + 2 == in.size()) {
        const uint32_t v = (uint8_t(in[i]) << 16) | (uint8_t(in[i + 1]) << 8);
        out += kBase64[v >> 18];
        out += kBase64[(v >> 12) & 63];
        out += kBase64[(v >> 6) & 63];
        out += '=';
    }
    return out;
}

std::optional<std::string> Base64Decode(std::string_view in) {
    std::string out;
    uint32_t acc = 0;
    int bits = 0;
    for (char c : in) {
        if (c == '=') break;
        const char* p = c ? std::strchr(kBase64, c) : nullptr;
        if (!p) return std::nullopt;
        acc = (acc << 6) | uint32_t(p - kBase64);
        bits += 6;
        if (bits >= 8) {
            bits -= 8;
            out += char((acc >> bits) & 0xff);
        }
    }
    return out;
}

int64_t ToInt(const std::string& s) {
    return s.empty() ? 0 : std::strtoll(s.c_str(), nullptr, 10);
}

// etcd's range_end for every key starting with `prefix`: it with its last
// byte one more (bytes 0xff dropped first).
std::string PrefixEnd(std::string prefix) {
    while (!prefix.empty()) {
        if (static_cast<uint8_t>(prefix.back()) < 0xff) {
            ++prefix.back();
            return prefix;
        }
        prefix.pop_back();
    }
    return std::string(1, '\0');  // every key
}

// etcd's gateway JSON: int64s as strings, fields left out when zero.
struct Kv {
    std::string key;
    std::string create_revision;
    std::string mod_revision;
    std::string value;
};
YLT_REFL(Kv, key, create_revision, mod_revision, value);
struct Header {
    std::string revision;
};
YLT_REFL(Header, revision);
struct RangeResponse {
    Header header;
    std::vector<Kv> kvs;
};
YLT_REFL(RangeResponse, header, kvs);
struct Event {
    std::string type;  // empty: PUT
    Kv kv;
};
YLT_REFL(Event, type, kv);
struct WatchResult {
    Header header;
    bool created = false;
    bool canceled = false;
    std::string compact_revision;
    std::vector<Event> events;
};
YLT_REFL(WatchResult, header, created, canceled, compact_revision, events);
struct WatchMessage {
    WatchResult result;
};
YLT_REFL(WatchMessage, result);

std::optional<EtcdWatch::Value> ValueOf(const Kv& kv) {
    auto decoded = Base64Decode(kv.value);
    if (!decoded) return std::nullopt;
    return EtcdWatch::Value{.exists = true,
                            .value = std::move(*decoded),
                            .create_revision = ToInt(kv.create_revision)};
}

std::string Url(const std::string& endpoint, const char* path) {
    return (endpoint.find("://") == std::string::npos ? "http://" : "") +
           endpoint + path;
}

}  // namespace

namespace {

struct TxnResponse {
    Header header;
    bool succeeded = false;  // left out when false
};
YLT_REFL(TxnResponse, header, succeeded);

Lazy<std::optional<std::string>> Post(coro_io::ExecutorWrapper<>* executor,
                                      const std::string& endpoint,
                                      const char* path, const std::string& body,
                                      std::chrono::milliseconds timeout,
                                      cinatra::coro_http_client** live) {
    coro_http::coro_http_client http(executor);
    http.set_conn_timeout(timeout);
    http.set_req_timeout(timeout);
    if (live) *live = &http;
    auto resp = co_await http.async_post(Url(endpoint, path), body,
                                         coro_http::req_content_type::json);
    if (live) *live = nullptr;
    if (resp.net_err || resp.status != 200) {
        LOG(WARNING) << "master-router: etcd " << endpoint << path
                     << " failed: status " << resp.status << ", "
                     << resp.net_err.message();
        co_return std::nullopt;
    }
    co_return std::string(resp.resp_body);
}

}  // namespace

Lazy<std::optional<EtcdKey>> EtcdGet(coro_io::ExecutorWrapper<>* executor,
                                     const std::vector<std::string>& endpoints,
                                     const std::string& key,
                                     std::chrono::milliseconds timeout,
                                     cinatra::coro_http_client** live) {
    for (const auto& endpoint : endpoints) {
        auto body = co_await Post(executor, endpoint, "/v3/kv/range",
                                  "{\"key\":\"" + Base64Encode(key) + "\"}",
                                  timeout, live);
        if (!body) continue;
        RangeResponse range;
        std::error_code ec;
        struct_json::from_json(range, *body, ec);
        if (ec) continue;
        EtcdKey out;
        if (!range.kvs.empty()) {
            auto value = Base64Decode(range.kvs.front().value);
            if (!value) continue;
            out.exists = true;
            out.value = std::move(*value);
            out.mod_revision = ToInt(range.kvs.front().mod_revision);
        }
        co_return out;
    }
    co_return std::nullopt;
}

Lazy<std::optional<EtcdKeys>> EtcdList(
    coro_io::ExecutorWrapper<>* executor,
    const std::vector<std::string>& endpoints, const std::string& prefix,
    std::chrono::milliseconds timeout) {
    const std::string body = "{\"key\":\"" + Base64Encode(prefix) +
                             "\",\"range_end\":\"" +
                             Base64Encode(PrefixEnd(prefix)) + "\"}";
    for (const auto& endpoint : endpoints) {
        auto answer = co_await Post(executor, endpoint, "/v3/kv/range", body,
                                    timeout, nullptr);
        if (!answer) continue;
        RangeResponse range;
        std::error_code ec;
        struct_json::from_json(range, *answer, ec);
        if (ec) continue;
        EtcdKeys out{.revision = ToInt(range.header.revision)};
        bool good = true;
        for (const auto& kv : range.kvs) {
            auto key = Base64Decode(kv.key);
            auto value = Base64Decode(kv.value);
            if (!key || !value) {
                good = false;
                break;
            }
            out.kvs.push_back(EtcdKey{.exists = true,
                                      .value = std::move(*value),
                                      .mod_revision = ToInt(kv.mod_revision),
                                      .key = std::move(*key)});
        }
        if (good) co_return out;
    }
    co_return std::nullopt;
}

Lazy<std::optional<bool>> EtcdTxn(coro_io::ExecutorWrapper<>* executor,
                                  const std::vector<std::string>& endpoints,
                                  const std::vector<EtcdCompare>& compares,
                                  const std::vector<EtcdOp>& ops,
                                  std::chrono::milliseconds timeout,
                                  cinatra::coro_http_client** live) {
    std::string body = "{\"compare\":[";
    for (size_t i = 0; i < compares.size(); ++i) {
        const EtcdCompare& c = compares[i];
        const bool create = c.target == EtcdCompare::Target::kCreate;
        if (i > 0) body += ",";
        body += std::string("{\"target\":\"") + (create ? "CREATE" : "MOD") +
                "\",\"key\":\"" + Base64Encode(c.key) + "\"";
        if (c.prefix) {
            body += ",\"range_end\":\"" + Base64Encode(PrefixEnd(c.key)) + "\"";
        }
        body += std::string(",\"result\":\"") +
                (c.result == EtcdCompare::Result::kEqual ? "EQUAL" : "LESS") +
                "\",\"" + (create ? "create_revision" : "mod_revision") +
                "\":\"" + std::to_string(c.revision) + "\"}";
    }
    body += "],\"success\":[";
    for (size_t i = 0; i < ops.size(); ++i) {
        if (i > 0) body += ",";
        const std::string k = Base64Encode(ops[i].key);
        if (ops[i].value) {
            body += "{\"request_put\":{\"key\":\"" + k + "\",\"value\":\"" +
                    Base64Encode(*ops[i].value) + "\"}}";
        } else {
            body += "{\"request_delete_range\":{\"key\":\"" + k + "\"}}";
        }
    }
    body += "]}";
    for (const auto& endpoint : endpoints) {
        auto answer = co_await Post(executor, endpoint, "/v3/kv/txn", body,
                                    timeout, live);
        if (!answer) continue;
        TxnResponse txn;
        std::error_code ec;
        struct_json::from_json(txn, *answer, ec);
        if (ec) continue;
        co_return txn.succeeded;
    }
    co_return std::nullopt;
}

Lazy<std::optional<bool>> EtcdPutIfAll(
    coro_io::ExecutorWrapper<>* executor,
    const std::vector<std::string>& endpoints,
    const std::vector<EtcdCompare>& compares, const std::string& key,
    const std::string& value, std::chrono::milliseconds timeout,
    cinatra::coro_http_client** live) {
    // Named, not braced into the call: GCC's coroutines fail on that.
    std::vector<EtcdOp> ops(1);
    ops[0].key = key;
    ops[0].value = value;
    co_return co_await EtcdTxn(executor, endpoints, compares, ops, timeout,
                               live);
}

Lazy<std::optional<bool>> EtcdPutIf(coro_io::ExecutorWrapper<>* executor,
                                    const std::vector<std::string>& endpoints,
                                    const std::string& key,
                                    const std::string& value,
                                    int64_t mod_revision,
                                    std::chrono::milliseconds timeout,
                                    cinatra::coro_http_client** live) {
    // Named, not braced into the call: GCC's coroutines fail on that.
    std::vector<EtcdCompare> compares(1);
    compares[0].key = key;
    compares[0].revision = mod_revision;
    if (mod_revision != 0) compares[0].target = EtcdCompare::Target::kMod;
    co_return co_await EtcdPutIfAll(executor, endpoints, compares, key, value,
                                    timeout, live);
}

std::optional<std::vector<std::string>> EtcdEndpoints(
    std::string_view address) {
    constexpr std::string_view kScheme = "etcd://";
    if (address.substr(0, kScheme.size()) != kScheme) return std::nullopt;
    std::vector<std::string> endpoints;
    std::string_view rest = address.substr(kScheme.size());
    while (!rest.empty()) {
        const size_t cut = rest.find_first_of(",;");
        std::string_view part = rest.substr(0, cut);
        while (!part.empty() && std::isspace(uint8_t(part.front()))) {
            part.remove_prefix(1);
        }
        while (!part.empty() && std::isspace(uint8_t(part.back()))) {
            part.remove_suffix(1);
        }
        // A URL's trailing '/': not into the request's path.
        while (!part.empty() && part.back() == '/') part.remove_suffix(1);
        if (!part.empty()) endpoints.emplace_back(part);
        if (cut == std::string_view::npos) break;
        rest.remove_prefix(cut + 1);
    }
    if (endpoints.empty()) return std::nullopt;
    return endpoints;
}

std::string MasterViewKey(std::string_view cluster_id) {
    std::string_view ns = cluster_id;
    if (!ns.empty() && ns.back() == '/') ns.remove_suffix(1);
    return "mooncake-store/" + std::string(ns) + "/master_view";
}

std::string VnodeTableKey(std::string_view cluster_id) {
    std::string_view ns = cluster_id;
    if (!ns.empty() && ns.back() == '/') ns.remove_suffix(1);
    return "mooncake-store/" + std::string(ns) + "/vnode_table";
}

std::string MastersPrefix(std::string_view root_cluster_id) {
    std::string_view ns = root_cluster_id;
    if (!ns.empty() && ns.back() == '/') ns.remove_suffix(1);
    return "mooncake-store/" + std::string(ns) + "/masters/";
}

std::string MastersKey(std::string_view root_cluster_id,
                       std::string_view cluster_id) {
    return MastersPrefix(root_cluster_id) + std::string(cluster_id);
}

std::string CandidatesPrefix(std::string_view root_cluster_id) {
    std::string_view ns = root_cluster_id;
    if (!ns.empty() && ns.back() == '/') ns.remove_suffix(1);
    return "mooncake-store/" + std::string(ns) + "/candidates/";
}

std::string CandidatesKey(std::string_view root_cluster_id,
                          std::string_view cluster_id) {
    return CandidatesPrefix(root_cluster_id) + std::string(cluster_id);
}

EtcdWatch::EtcdWatch(coro_io::ExecutorWrapper<>* executor,
                     std::vector<std::string> endpoints, std::string key,
                     std::function<void(const Value&)> on_value,
                     std::function<void()> on_tried, Options options)
    : executor_(executor),
      endpoints_(std::move(endpoints)),
      key_(std::move(key)),
      on_value_(std::move(on_value)),
      on_tried_(std::move(on_tried)),
      options_(options) {}

EtcdWatch::~EtcdWatch() { Stop(); }

void EtcdWatch::Start() {
    if (started_) return;
    started_ = true;
    done_future_ = done_.get_future();
    Run().via(executor_).start([this](auto&&) { done_.set_value(); });
}

void EtcdWatch::Cancel() {
    // Set first: a request begun after the closing below sees it at once.
    if (!started_ || stopping_.exchange(true)) return;
    executor_->schedule([this] {
        if (live_) live_->close();
        if (sleeping_) sleeping_->cancel();
    });
}

void EtcdWatch::Stop() {
    if (!started_) return;
    Cancel();
    // A request closed before its connection was made goes on (close does
    // nothing then) until its timeout: closed again until it is over.
    while (done_future_.wait_for(std::chrono::milliseconds(50)) !=
           std::future_status::ready) {
        executor_->schedule([this] {
            if (live_) live_->close();
            if (sleeping_) sleeping_->cancel();
        });
    }
    started_ = false;
}

void EtcdWatch::Tell(const Value& v) {
    if (stopping_ || (told_ && *told_ == v)) return;
    told_ = v;
    on_value_(v);
}

void EtcdWatch::Tried() {
    if (stopping_ || tried_) return;
    tried_ = true;
    if (on_tried_) on_tried_();
}

Lazy<bool> EtcdWatch::Sleep(std::chrono::milliseconds d) {
    if (stopping_) co_return false;
    coro_io::period_timer timer(executor_);
    sleeping_ = &timer;
    timer.expires_after(d);
    co_await timer.async_await();
    sleeping_ = nullptr;
    co_return !stopping_;
}

Lazy<std::optional<EtcdWatch::Read>> EtcdWatch::Range(
    const std::string& endpoint) {
    coro_http::coro_http_client http(executor_);
    http.set_conn_timeout(options_.timeout);
    http.set_req_timeout(options_.timeout);
    live_ = &http;
    if (stopping_) {
        live_ = nullptr;
        co_return std::nullopt;
    }
    auto resp =
        co_await http.async_post(Url(endpoint, "/v3/kv/range"),
                                 "{\"key\":\"" + Base64Encode(key_) + "\"}",
                                 coro_http::req_content_type::json);
    live_ = nullptr;
    if (resp.net_err || resp.status != 200) {
        if (!stopping_) {
            LOG(WARNING) << "master-router: etcd " << endpoint << ": reading "
                         << key_ << " failed: status " << resp.status << ", "
                         << resp.net_err.message();
        }
        co_return std::nullopt;
    }
    RangeResponse range;
    std::error_code ec;
    struct_json::from_json(range, resp.resp_body, ec);
    if (ec) {
        LOG(WARNING) << "master-router: etcd " << endpoint << ": bad answer "
                     << "reading " << key_ << ": " << resp.resp_body;
        co_return std::nullopt;
    }
    Read read{.value = {}, .revision = ToInt(range.header.revision)};
    if (!range.kvs.empty()) {
        auto v = ValueOf(range.kvs.front());
        if (!v) co_return std::nullopt;
        read.value = std::move(*v);
    }
    co_return read;
}

Lazy<EtcdWatch::Ended> EtcdWatch::Stream(const std::string& endpoint) {
    coro_http::coro_http_client http(executor_);
    http.set_conn_timeout(options_.timeout);
    http.set_req_timeout(options_.renew);
    std::string pending;
    bool created = false, compacted = false, bad = false;
    http.set_chunked_callback([&](std::string_view chunk) -> Lazy<void> {
        pending.append(chunk);
        size_t line_end;
        while ((line_end = pending.find('\n')) != std::string::npos) {
            const std::string line = pending.substr(0, line_end);
            pending.erase(0, line_end + 1);
            if (line.find_first_not_of(" \r\t") == std::string::npos) continue;
            WatchMessage m;
            std::error_code ec;
            struct_json::from_json(m, line, ec);
            if (ec) {
                bad = true;
                LOG(WARNING)
                    << "master-router: etcd " << endpoint
                    << ": bad watch message for " << key_ << ": " << line;
                continue;
            }
            const WatchResult& r = m.result;
            created |= r.created;
            if (r.canceled) {
                compacted = !r.compact_revision.empty();
                continue;
            }
            revision_ = std::max(revision_, ToInt(r.header.revision));
            for (const Event& e : r.events) {
                if (e.kv.key != Base64Encode(key_)) continue;
                if (e.type == "DELETE") {
                    Tell(Value{});
                } else if (auto v = ValueOf(e.kv)) {
                    Tell(*v);
                }
            }
        }
        co_return;
    });
    live_ = &http;
    if (stopping_) {
        live_ = nullptr;
        co_return Ended::kFailed;
    }
    auto resp = co_await http.async_post(
        Url(endpoint, "/v3/watch"),
        "{\"create_request\":{\"key\":\"" + Base64Encode(key_) +
            "\",\"start_revision\":" + std::to_string(revision_ + 1) + "}}",
        coro_http::req_content_type::json);
    live_ = nullptr;
    if (compacted) co_return Ended::kCompacted;
    // Cut at kRenew (a request timeout) after it began: renewed.
    if (created && !bad) co_return Ended::kRenew;
    if (!stopping_) {
        LOG(WARNING) << "master-router: etcd " << endpoint << ": watching "
                     << key_ << " failed: status " << resp.status << ", "
                     << resp.net_err.message();
    }
    co_return Ended::kFailed;
}

Lazy<void> EtcdWatch::Run() {
    size_t at = 0;
    auto backoff = options_.backoff_min;
    bool need_range = true;
    bool first = true;
    while (!stopping_) {
        const std::string& endpoint = endpoints_[at % endpoints_.size()];
        if (need_range) {
            auto read = co_await Range(endpoint);
            if (stopping_) break;
            if (!read) {
                Tried();
                ++at;
                if (!co_await Sleep(backoff)) break;
                backoff = std::min(backoff * 2, options_.backoff_max);
                continue;
            }
            revision_ = read->revision;
            Tell(read->value);
            Tried();
            need_range = false;
        }
        if (!first) ++restarts_;
        first = false;
        const Ended ended = co_await Stream(endpoint);
        if (stopping_) break;
        switch (ended) {
            case Ended::kRenew:
                backoff = options_.backoff_min;
                break;
            case Ended::kCompacted:
                // Past what etcd keeps: what it is now, then on from there.
                need_range = true;
                break;
            case Ended::kFailed:
                ++at;
                need_range = true;  // a missed delete leaves no event
                if (!co_await Sleep(backoff)) co_return;
                backoff = std::min(backoff * 2, options_.backoff_max);
                break;
        }
    }
}

}  // namespace mooncake::v2::master_router
