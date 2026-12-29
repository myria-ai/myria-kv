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

// The vnode table (master-router.md 3): read by master-router, planned by
// mooncake_vnode_table.
#include "mooncake_v2/master_router/vnode_table.h"

#include <algorithm>
#include <cctype>
#include <cmath>
#include <map>
#include <numeric>
#include <optional>
#include <set>
#include <thread>

#include <ylt/struct_json/json_reader.h>
#include <ylt/coro_io/coro_io.hpp>
#include <ylt/coro_io/io_context_pool.hpp>
#include <ylt/struct_json/json_writer.h>

#include "master_router/etcd_watch.h"
#include "master_router/table.h"

namespace mooncake::v2::master_router {

namespace {

// The table as it is written. Readers before scaling (2026-11-19) skip
// the fields they do not know: they take a table in a transition as if it
// had no `previous` (moved keys are misses for them, nothing wrong).
struct TableRange {
    uint32_t from = 0;
    uint32_t to = 0;
    std::string master;
    std::optional<std::string> previous;  // in a transition
};
YLT_REFL(TableRange, from, to, master, previous);
struct TableJson {
    int64_t version = 0;
    std::map<std::string, std::string> masters;
    std::map<std::string, double> weights;  // as planned, for scaling
    std::vector<TableRange> vnodes;
};
YLT_REFL(TableJson, version, masters, weights, vnodes);

// Each vnode's cluster, and previous owner, by id ("": none).
struct Owners {
    std::vector<std::string> owner = std::vector<std::string>(kVnodes);
    std::vector<std::string> previous = std::vector<std::string>(kVnodes);
};

// The table written: its ranges are the runs of vnodes with one owner and
// one previous; "previous":null left out.
std::string WriteTable(int64_t version,
                       std::map<std::string, std::string> masters,
                       std::map<std::string, double> weights, const Owners& o) {
    TableJson t{.version = version,
                .masters = std::move(masters),
                .weights = std::move(weights)};
    for (uint32_t v = 0; v < kVnodes;) {
        uint32_t end = v;
        while (end + 1 < kVnodes && o.owner[end + 1] == o.owner[v] &&
               o.previous[end + 1] == o.previous[v]) {
            ++end;
        }
        TableRange r{.from = v, .to = end, .master = o.owner[v]};
        if (!o.previous[v].empty()) r.previous = o.previous[v];
        t.vnodes.push_back(std::move(r));
        v = end + 1;
    }
    std::string json;
    struct_json::to_json(t, json);
    // Only the field writes it unescaped: an id's quotes are escaped.
    constexpr std::string_view kNull = ",\"previous\":null";
    for (size_t at; (at = json.find(kNull)) != std::string::npos;) {
        json.erase(at, kNull.size());
    }
    return json;
}

std::optional<std::string> BadMaster(const std::string& id,
                                     const std::string& address) {
    if (id.empty() || id.size() > kMaxName) {
        return "cluster id '" + id + "': empty or over 63 bytes";
    }
    if (!GoodAddress(address) || address.size() > 4096) {
        return "cluster " + id + ": address '" + address +
               "' is not etcd://... or host:port";
    }
    return std::nullopt;
}

}  // namespace

bool GoodAddress(const std::string& a) {
    if (EtcdEndpoints(a)) return true;
    return a.find("://") == std::string::npos &&
           a.find(':') != std::string::npos;
}

tl::expected<Table, std::string> ParseTable(const std::string& json) {
    TableJson t;
    std::error_code ec;
    struct_json::from_json(t, json, ec);
    if (ec) return tl::make_unexpected("not JSON of a table: " + ec.message());
    if (t.version <= 0) return tl::make_unexpected("no positive version");
    if (t.masters.empty()) return tl::make_unexpected("no masters");
    Table out{.json = json,
              .version = t.version,
              .masters = t.masters,
              .weights = t.weights};
    out.previous.fill(kNoPrevious);
    std::map<std::string, uint16_t> index;
    for (const auto& [id, address] : t.masters) {
        if (auto bad = BadMaster(id, address)) {
            return tl::make_unexpected(*bad);
        }
        index.emplace(id, static_cast<uint16_t>(index.size()));
    }
    for (const auto& [id, w] : t.weights) {
        if (!index.count(id) || !(w > 0) || !std::isfinite(w)) {
            return tl::make_unexpected("weights: cluster '" + id +
                                       "': not in masters, or not > 0");
        }
    }
    uint32_t next = 0;
    for (const auto& r : t.vnodes) {
        if (r.from != next || r.to < r.from || r.to >= kVnodes) {
            return tl::make_unexpected("vnodes: [" + std::to_string(r.from) +
                                       ", " + std::to_string(r.to) +
                                       "] does not go on from " +
                                       std::to_string(next));
        }
        auto it = index.find(r.master);
        if (it == index.end()) {
            return tl::make_unexpected("vnodes: cluster '" + r.master +
                                       "' is not in masters");
        }
        uint16_t before = kNoPrevious;
        if (r.previous) {
            auto p = index.find(*r.previous);
            if (p == index.end() || *r.previous == r.master) {
                return tl::make_unexpected(
                    "vnodes: previous '" + *r.previous +
                    "' is not in masters, or is the master itself");
            }
            before = p->second;
            out.transition = true;
        }
        for (uint32_t v = r.from; v <= r.to; ++v) {
            out.owner[v] = it->second;
            out.previous[v] = before;
        }
        next = r.to + 1;
    }
    if (next != kVnodes) {
        return tl::make_unexpected("vnodes stop at " + std::to_string(next));
    }
    return out;
}

async_simple::coro::Lazy<TablePut> PutTableIfNewer(
    coro_io::ExecutorWrapper<>* executor,
    const std::vector<std::string>& endpoints, const std::string& key,
    const std::string& json, int64_t version, std::function<bool()> stopping,
    cinatra::coro_http_client** live) {
    constexpr std::chrono::milliseconds kTimeout{2000};
    auto stop = [&] { return stopping && stopping(); };
    for (int attempt = 0; attempt < 8; ++attempt) {
        if (stop()) co_return TablePut::kStopped;
        auto there = co_await EtcdGet(executor, endpoints, key, kTimeout, live);
        if (!there) co_return TablePut::kFailed;
        if (there->exists) {
            auto had = ParseTable(there->value);
            if (had && had->version >= version) co_return TablePut::kNotOlder;
        }
        if (stop()) co_return TablePut::kStopped;
        auto put = co_await EtcdPutIf(executor, endpoints, key, json,
                                      there->exists ? there->mod_revision : 0,
                                      kTimeout, live);
        if (!put) co_return TablePut::kFailed;
        if (*put) co_return TablePut::kPut;
        // Moved meanwhile (another writer): read again.
    }
    co_return TablePut::kFailed;
}

namespace {

// Each vnode's index into `masters`, in proportion to their weights, at
// least one each (master-router.md 3.1): one range each in order without
// `had`; else as few moved from `had` as can be.
tl::expected<std::vector<int32_t>, std::string> PlanOwners(
    const std::vector<PlannedMaster>& masters, const Table* had) {
    if (masters.empty()) return tl::make_unexpected("no masters");
    if (masters.size() > kVnodes) {
        return tl::make_unexpected("more masters than vnodes");
    }
    std::set<std::string> ids;
    double total = 0;
    for (const auto& m : masters) {
        if (auto bad = BadMaster(m.cluster_id, m.address)) {
            return tl::make_unexpected(*bad);
        }
        if (!(m.weight > 0) || !std::isfinite(m.weight)) {
            return tl::make_unexpected("cluster " + m.cluster_id +
                                       ": the weight must be > 0");
        }
        if (!ids.insert(m.cluster_id).second) {
            return tl::make_unexpected("cluster " + m.cluster_id + " twice");
        }
        total += m.weight;
    }
    // Each one's share. Largest remainders: each its share rounded down,
    // the vnodes left to the largest fractions (the earlier on a tie);
    // then one at least each, taken from the largest.
    const size_t n = masters.size();
    std::vector<uint32_t> share(n);
    std::vector<double> fraction(n);
    uint32_t given = 0;
    for (size_t i = 0; i < n; ++i) {
        const double exact = kVnodes * masters[i].weight / total;
        share[i] = static_cast<uint32_t>(std::floor(exact));
        fraction[i] = exact - share[i];
        given += share[i];
    }
    std::vector<size_t> order(n);
    std::iota(order.begin(), order.end(), 0);
    std::stable_sort(order.begin(), order.end(), [&](size_t a, size_t b) {
        return fraction[a] > fraction[b];
    });
    for (size_t i = 0; given < kVnodes; ++i, ++given) ++share[order[i % n]];
    for (size_t i = 0; i < n; ++i) {
        if (share[i] > 0) continue;
        ++share[i];
        --share[std::max_element(share.begin(), share.end()) - share.begin()];
    }

    constexpr int32_t kFree = -1;
    std::vector<int32_t> owner(kVnodes, kFree);
    if (!had) {
        uint32_t from = 0;
        for (size_t i = 0; i < n; ++i) {
            std::fill(owner.begin() + from, owner.begin() + from + share[i],
                      static_cast<int32_t>(i));
            from += share[i];
        }
        return owner;
    }
    std::vector<std::string> had_ids;
    for (const auto& [id, address] : had->masters) had_ids.push_back(id);
    std::map<std::string, int32_t> index;
    for (size_t i = 0; i < n; ++i) {
        index.emplace(masters[i].cluster_id, static_cast<int32_t>(i));
    }
    // Kept where it is, the clusters gone freed.
    std::vector<uint32_t> held(n, 0);
    for (uint32_t v = 0; v < kVnodes; ++v) {
        auto it = index.find(had_ids[had->owner[v]]);
        if (it == index.end()) continue;
        owner[v] = it->second;
        ++held[it->second];
    }
    // Over its share: its highest vnodes freed.
    for (uint32_t v = kVnodes; v-- > 0;) {
        const int32_t o = owner[v];
        if (o != kFree && held[o] > share[o]) {
            owner[v] = kFree;
            --held[o];
        }
    }
    // The freed, lowest first, to those under their share in turn.
    size_t to = 0;
    for (uint32_t v = 0; v < kVnodes; ++v) {
        if (owner[v] != kFree) continue;
        while (held[to] >= share[to]) ++to;  // the shares add up
        owner[v] = static_cast<int32_t>(to);
        ++held[to];
    }
    return owner;
}

std::vector<std::string> IdsOf(const Table& t) {
    std::vector<std::string> ids;
    for (const auto& [id, address] : t.masters) ids.push_back(id);
    return ids;
}

}  // namespace

tl::expected<std::string, std::string> PlanTable(
    int64_t version, const std::vector<PlannedMaster>& masters,
    const std::string& previous) {
    if (version <= 0) return tl::make_unexpected("the version must be > 0");
    std::optional<Table> had;
    if (!previous.empty()) {
        auto parsed = ParseTable(previous);
        if (!parsed) {
            return tl::make_unexpected("the previous table: " + parsed.error());
        }
        if (parsed->version >= version) {
            return tl::make_unexpected(
                "the version must be past the previous table's " +
                std::to_string(parsed->version));
        }
        had = std::move(*parsed);
    }
    auto owner = PlanOwners(masters, had ? &*had : nullptr);
    if (!owner) return tl::make_unexpected(owner.error());
    std::map<std::string, std::string> addresses;
    std::map<std::string, double> weights;
    for (const auto& m : masters) {
        addresses.emplace(m.cluster_id, m.address);
        weights.emplace(m.cluster_id, m.weight);
    }
    Owners o;
    for (uint32_t v = 0; v < kVnodes; ++v) {
        o.owner[v] = masters[(*owner)[v]].cluster_id;
    }
    return WriteTable(version, std::move(addresses), std::move(weights), o);
}

tl::expected<ScalePlan, std::string> PlanScale(
    const std::string& from, const std::vector<PlannedMaster>& add,
    const std::vector<std::string>& remove) {
    auto had = ParseTable(from);
    if (!had) return tl::make_unexpected("the table: " + had.error());
    if (had->transition) {
        return tl::make_unexpected(
            "a transition is on (vnodes with previous): finish it first");
    }
    if (add.empty() && remove.empty()) {
        return tl::make_unexpected("nothing to add or remove");
    }
    const auto ids = IdsOf(*had);
    std::vector<uint32_t> count(ids.size(), 0);
    for (uint16_t o : had->owner) ++count[o];
    // The clusters with vnodes now, by id, and their weights: the table's,
    // else their vnodes scaled to a mean of 1.
    std::vector<PlannedMaster> owners;
    double sum = 0, weighed = 0;
    size_t with_weight = 0;
    for (size_t i = 0; i < ids.size(); ++i) {
        if (count[i] == 0) continue;
        owners.push_back({ids[i], had->masters.at(ids[i]), 0});
        sum += count[i];
        if (auto w = had->weights.find(ids[i]); w != had->weights.end()) {
            weighed += w->second;
            ++with_weight;
        }
    }
    const double mean_weight = with_weight > 0 ? weighed / with_weight : 1.0;
    for (auto& m : owners) {
        auto w = had->weights.find(m.cluster_id);
        if (w != had->weights.end()) {
            m.weight = w->second;
        } else if (with_weight > 0) {
            m.weight = mean_weight;
        } else {
            const size_t i =
                std::find(ids.begin(), ids.end(), m.cluster_id) - ids.begin();
            m.weight = count[i] * owners.size() / sum;
        }
    }
    double mean = 0;
    for (const auto& m : owners) mean += m.weight;
    mean /= owners.size();

    std::set<std::string> removed;
    for (const auto& id : remove) {
        const bool owns = std::any_of(
            owners.begin(), owners.end(),
            [&](const PlannedMaster& m) { return m.cluster_id == id; });
        if (!owns) {
            return tl::make_unexpected("cluster " + id +
                                       " to remove has no vnode in the table");
        }
        if (!removed.insert(id).second) {
            return tl::make_unexpected("cluster " + id + " removed twice");
        }
    }
    std::vector<PlannedMaster> planned;
    for (const auto& m : owners) {
        if (!removed.count(m.cluster_id)) planned.push_back(m);
    }
    for (auto m : add) {
        if (std::any_of(owners.begin(), owners.end(),
                        [&](const PlannedMaster& o) {
                            return o.cluster_id == m.cluster_id;
                        })) {
            return tl::make_unexpected("cluster " + m.cluster_id +
                                       " to add is in the table already");
        }
        if (m.weight == 0) m.weight = mean;
        planned.push_back(std::move(m));
    }
    if (planned.empty()) {
        return tl::make_unexpected("no cluster would be left with vnodes");
    }
    auto owner = PlanOwners(planned, &*had);
    if (!owner) return tl::make_unexpected(owner.error());

    std::map<std::string, std::string> addresses;
    std::map<std::string, double> weights;
    for (const auto& m : planned) {
        addresses.emplace(m.cluster_id, m.address);
        weights.emplace(m.cluster_id, m.weight);
    }
    ScalePlan out;
    Owners o;
    for (uint32_t v = 0; v < kVnodes; ++v) {
        o.owner[v] = planned[(*owner)[v]].cluster_id;
        const std::string& was = ids[had->owner[v]];
        if (o.owner[v] != was) {
            o.previous[v] = was;
            // Read on a miss: kept in masters, its leader followed.
            addresses.emplace(was, had->masters.at(was));
            ++out.moved;
        }
    }
    out.json = WriteTable(had->version + 1, std::move(addresses),
                          std::move(weights), o);
    return out;
}

tl::expected<Finished, std::string> FinishTable(const std::string& from) {
    auto had = ParseTable(from);
    if (!had) return tl::make_unexpected("the table: " + had.error());
    if (!had->transition) {
        return tl::make_unexpected("no transition to finish (no previous)");
    }
    const auto ids = IdsOf(*had);
    std::vector<bool> owns(ids.size(), false);
    for (uint16_t o : had->owner) owns[o] = true;
    Finished out;
    std::map<std::string, std::string> addresses;
    std::map<std::string, double> weights;
    for (size_t i = 0; i < ids.size(); ++i) {
        if (!owns[i]) {
            out.dropped.push_back(ids[i]);
            continue;
        }
        addresses.emplace(ids[i], had->masters.at(ids[i]));
        if (auto w = had->weights.find(ids[i]); w != had->weights.end()) {
            weights.emplace(ids[i], w->second);
        }
    }
    Owners o;
    for (uint32_t v = 0; v < kVnodes; ++v) o.owner[v] = ids[had->owner[v]];
    out.json = WriteTable(had->version + 1, std::move(addresses),
                          std::move(weights), o);
    return out;
}

tl::expected<uint32_t, std::string> VnodesMoved(const std::string& from,
                                                const std::string& to) {
    auto a = ParseTable(from);
    if (!a) return tl::make_unexpected("from: " + a.error());
    auto b = ParseTable(to);
    if (!b) return tl::make_unexpected("to: " + b.error());
    auto ids = [](const Table& t) {
        std::vector<std::string> out;
        for (const auto& [id, address] : t.masters) out.push_back(id);
        return out;
    };
    const auto ia = ids(*a), ib = ids(*b);
    uint32_t moved = 0;
    for (uint32_t v = 0; v < kVnodes; ++v) {
        if (ia[a->owner[v]] != ib[b->owner[v]]) ++moved;
    }
    return moved;
}

tl::expected<TableSummary, std::string> CheckTable(const std::string& json) {
    auto table = ParseTable(json);
    if (!table) return tl::make_unexpected(table.error());
    TableSummary out{.version = table->version,
                     .masters = table->masters,
                     .weights = table->weights};
    const auto ids = IdsOf(*table);
    for (const auto& id : ids) out.vnodes[id] = 0;
    for (uint32_t v = 0; v < kVnodes; ++v) {
        ++out.vnodes[ids[table->owner[v]]];
        if (table->previous[v] != kNoPrevious) {
            ++out.previous[ids[table->previous[v]]];
            ++out.moved;
        }
    }
    return out;
}

namespace {

// An endpoint one way: http:// (the scheme taken without one) and a
// trailing '/' left out, lower case (a host's name has no case).
std::string Endpoint(std::string e) {
    constexpr std::string_view kHttp = "http://";
    if (e.compare(0, kHttp.size(), kHttp) == 0) e.erase(0, kHttp.size());
    while (!e.empty() && e.back() == '/') e.pop_back();
    std::transform(e.begin(), e.end(), e.begin(),
                   [](unsigned char c) { return std::tolower(c); });
    return e;
}

}  // namespace

std::string CanonicalAddress(const std::string& address) {
    auto endpoints = EtcdEndpoints(address);
    if (!endpoints) return address;
    for (auto& e : *endpoints) e = Endpoint(e);
    std::sort(endpoints->begin(), endpoints->end());
    endpoints->erase(std::unique(endpoints->begin(), endpoints->end()),
                     endpoints->end());
    std::string out = "etcd://";
    for (size_t i = 0; i < endpoints->size(); ++i) {
        if (i > 0) out += ",";
        out += (*endpoints)[i];
    }
    return out;
}

bool SameEtcd(std::string_view a, std::string_view b) {
    const auto ea = EtcdEndpoints(a), eb = EtcdEndpoints(b);
    if (!ea || !eb) return !ea && !eb && a == b;
    std::set<std::string> in_a;
    for (const auto& e : *ea) in_a.insert(Endpoint(e));
    for (const auto& e : *eb) {
        if (in_a.count(Endpoint(e))) return true;
    }
    return false;
}

async_simple::coro::Lazy<std::map<std::string, std::string>> WithoutLeader(
    coro_io::ExecutorWrapper<>* executor,
    const std::map<std::string, std::string>& masters) {
    std::map<std::string, std::string> out;
    for (const auto& [id, address] : masters) {
        const auto endpoints = EtcdEndpoints(address);
        if (!endpoints) continue;  // host:port: the leader for good
        auto view = co_await EtcdGet(executor, *endpoints, MasterViewKey(id),
                                     std::chrono::milliseconds(2000));
        if (!view) {
            out.emplace(id, "its etcd (" + address + ") did not answer");
        } else if (!view->exists || view->value.empty()) {
            out.emplace(id, "no master leader at " + MasterViewKey(id) +
                                " on its etcd (" + address + ")");
        }
    }
    co_return out;
}

async_simple::coro::Lazy<std::optional<Registered>> ReadRegistered(
    coro_io::ExecutorWrapper<>* executor,
    const std::vector<std::string>& endpoints,
    const std::string& root_cluster_id) {
    const std::string prefix = MastersPrefix(root_cluster_id);
    auto keys = co_await EtcdList(executor, endpoints, prefix,
                                  std::chrono::milliseconds(2000));
    if (!keys) co_return std::nullopt;
    Registered out{.revision = keys->revision};
    for (const auto& kv : keys->kvs) {
        if (kv.key.size() <= prefix.size()) continue;
        out.masters.emplace(kv.key.substr(prefix.size()), kv.value);
    }
    const std::string waiting = CandidatesPrefix(root_cluster_id);
    auto candidates = co_await EtcdList(executor, endpoints, waiting,
                                        std::chrono::milliseconds(2000));
    if (!candidates) co_return std::nullopt;
    out.candidates_revision = candidates->revision;
    for (const auto& kv : candidates->kvs) {
        if (kv.key.size() <= waiting.size()) continue;
        out.candidates.emplace(kv.key.substr(waiting.size()), kv.value);
    }
    co_return out;
}

async_simple::coro::Lazy<ScalePut> PutScaledTable(
    coro_io::ExecutorWrapper<>* executor,
    const std::vector<std::string>& endpoints,
    const std::string& root_cluster_id, const std::string& json,
    int64_t table_mod, const Registered& read,
    const std::map<std::string, std::string>& admit,
    const std::vector<std::string>& drop) {
    // The table as read, and no registration nor candidate since. (Named,
    // not braced into the call: GCC's coroutines fail on that.)
    std::vector<EtcdCompare> compares(3);
    compares[0].key = VnodeTableKey(root_cluster_id);
    compares[0].target = EtcdCompare::Target::kMod;
    compares[0].revision = table_mod;
    compares[1].key = MastersPrefix(root_cluster_id);
    compares[1].prefix = true;
    compares[1].target = EtcdCompare::Target::kMod;
    compares[1].result = EtcdCompare::Result::kLess;
    compares[1].revision = read.revision + 1;
    compares[2].key = CandidatesPrefix(root_cluster_id);
    compares[2].prefix = true;
    compares[2].target = EtcdCompare::Target::kMod;
    compares[2].result = EtcdCompare::Result::kLess;
    compares[2].revision = read.candidates_revision + 1;
    std::vector<EtcdOp> ops;
    ops.push_back({.key = VnodeTableKey(root_cluster_id), .value = json});
    for (const auto& [id, address] : admit) {
        ops.push_back(
            {.key = MastersKey(root_cluster_id, id), .value = address});
        ops.push_back({.key = CandidatesKey(root_cluster_id, id)});
    }
    for (const auto& id : drop) {
        ops.push_back({.key = MastersKey(root_cluster_id, id)});
    }
    auto done = co_await EtcdTxn(executor, endpoints, compares, ops,
                                 std::chrono::milliseconds(2000));
    if (!done) co_return ScalePut::kFailed;
    co_return *done ? ScalePut::kPut : ScalePut::kChanged;
}

async_simple::coro::Lazy<FirstPut> PutFirstTable(
    coro_io::ExecutorWrapper<>* executor,
    const std::vector<std::string>& endpoints,
    const std::string& root_cluster_id, const std::string& json,
    int64_t registered_at) {
    constexpr std::chrono::milliseconds kTimeout{2000};
    const std::string key = VnodeTableKey(root_cluster_id);
    // No table (created at revision 0), and every registration as read.
    std::vector<EtcdCompare> compares(2);
    compares[0].key = key;
    compares[1].key = MastersPrefix(root_cluster_id);
    compares[1].prefix = true;
    compares[1].target = EtcdCompare::Target::kMod;
    compares[1].result = EtcdCompare::Result::kLess;
    compares[1].revision = registered_at + 1;
    auto put = co_await EtcdPutIfAll(executor, endpoints, compares, key, json,
                                     kTimeout);
    if (!put) co_return FirstPut::kFailed;
    if (*put) co_return FirstPut::kPut;
    auto there = co_await EtcdGet(executor, endpoints, key, kTimeout);
    if (!there) co_return FirstPut::kFailed;
    co_return there->exists ? FirstPut::kTableThere : FirstPut::kChanged;
}

namespace {

// The root cluster on its etcd: its table, its clients' registration of
// its master, or its master's view; nullopt: not answered.
async_simple::coro::Lazy<std::optional<bool>> RootThere(
    coro_io::ExecutorWrapper<>* executor,
    const std::vector<std::string>& endpoints,
    const std::string& root_cluster_id, std::chrono::milliseconds timeout) {
    std::vector<std::string> keys;
    keys.push_back(VnodeTableKey(root_cluster_id));
    keys.push_back(MastersKey(root_cluster_id, root_cluster_id));
    keys.push_back(MasterViewKey(root_cluster_id));
    for (const auto& key : keys) {
        auto got = co_await EtcdGet(executor, endpoints, key, timeout);
        if (!got) co_return std::nullopt;
        if (got->exists) co_return true;
    }
    co_return false;
}

async_simple::coro::Lazy<Registration> Register(
    coro_io::ExecutorWrapper<>* executor,
    const std::vector<std::string>& endpoints, std::string root_cluster_id,
    std::string cluster_id, std::string address,
    std::chrono::steady_clock::time_point deadline) {
    using R = Registration::Result;
    const std::string key = MastersKey(root_cluster_id, cluster_id);
    const std::string table_key = VnodeTableKey(root_cluster_id);
    // Neither the registration nor a table there yet. (Named, not braced
    // into the call: GCC's coroutines fail on that.)
    std::vector<EtcdCompare> absent(2);
    absent[0].key = key;
    absent[1].key = table_key;
    auto timeout_now = [&] {
        const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
            deadline - std::chrono::steady_clock::now());
        return std::clamp(left, std::chrono::milliseconds(200),
                          std::chrono::milliseconds(2000));
    };
    // A member: the root there first (its master may be starting too).
    while (cluster_id != root_cluster_id) {
        auto there = co_await RootThere(executor, endpoints, root_cluster_id,
                                        timeout_now());
        if (there && *there) break;
        if (std::chrono::steady_clock::now() >= deadline) {
            co_return Registration{.result = there ? R::kNoRoot : R::kNoAnswer};
        }
        co_await coro_io::sleep_for(std::chrono::milliseconds(200), executor);
    }
    while (true) {
        const auto timeout = timeout_now();
        auto put = co_await EtcdPutIfAll(executor, endpoints, absent, key,
                                         address, timeout);
        if (put && *put) co_return Registration{.result = R::kRegistered};
        // Refused, or not answered (and maybe put): what is there says.
        auto mine = co_await EtcdGet(executor, endpoints, key, timeout);
        std::optional<EtcdKey> table;
        if (mine) {
            table = co_await EtcdGet(executor, endpoints, table_key, timeout);
        }
        if (mine && table) {
            if (mine->exists) {
                if (CanonicalAddress(mine->value) == address) {
                    co_return Registration{.result = R::kAlready};
                }
                co_return Registration{.result = R::kOtherAddress,
                                       .there = mine->value};
            }
            if (table->exists) {
                // Tables published before registering came in: the
                // clusters they name are in.
                auto parsed = ParseTable(table->value);
                if (parsed) {
                    auto it = parsed->masters.find(cluster_id);
                    if (it != parsed->masters.end()) {
                        if (CanonicalAddress(it->second) == address) {
                            co_return Registration{.result = R::kInTable};
                        }
                        co_return Registration{.result = R::kOtherAddress,
                                               .there = it->second};
                    }
                }
                // Out without it: waiting in the candidates, put only if
                // absent there, and while not registered.
                const std::string waiting =
                    CandidatesKey(root_cluster_id, cluster_id);
                std::vector<EtcdCompare> neither(2);
                neither[0].key = waiting;
                neither[1].key = key;
                auto queued = co_await EtcdPutIfAll(
                    executor, endpoints, neither, waiting, address, timeout);
                if (queued && *queued) {
                    co_return Registration{.result = R::kCandidate};
                }
                auto there =
                    co_await EtcdGet(executor, endpoints, waiting, timeout);
                if (there && there->exists) {
                    if (CanonicalAddress(there->value) == address) {
                        co_return Registration{.result = R::kCandidate};
                    }
                    co_return Registration{.result = R::kOtherAddress,
                                           .there = there->value};
                }
                // Added meanwhile, or not answered: again.
            }
            // Neither there now (taken away meanwhile): again.
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            co_return Registration{.result = R::kNoAnswer};
        }
        co_await coro_io::sleep_for(std::chrono::milliseconds(200), executor);
    }
}

}  // namespace

const char* ToString(Registration::Result r) {
    using R = Registration::Result;
    switch (r) {
        case R::kRegistered:
            return "registered";
        case R::kAlready:
            return "registered already";
        case R::kInTable:
            return "in the vnode table";
        case R::kOtherAddress:
            return "registered at another address";
        case R::kCandidate:
            return "a candidate: the vnode table is out without it, waiting "
                   "for the tool to add it";
        case R::kNoRoot:
            return "no root cluster of that id on that etcd";
        case R::kNoAnswer:
            return "the root's etcd did not answer";
        case R::kBadRoot:
            return "the root is not etcd://...";
    }
    return "?";
}

Registration RegisterMaster(const std::string& root,
                            const std::string& root_cluster_id,
                            const std::string& cluster_id,
                            const std::string& address,
                            std::chrono::milliseconds wait) {
    const auto endpoints = EtcdEndpoints(root);
    if (!endpoints) {
        return Registration{.result = Registration::Result::kBadRoot};
    }
    coro_io::io_context_pool pool(1);
    std::thread runner([&] { pool.run(); });
    auto* executor = pool.get_executor();
    auto r = async_simple::coro::syncAwait(
        Register(executor, *endpoints, RootClusterId(root_cluster_id),
                 RootClusterId(cluster_id), CanonicalAddress(address),
                 std::chrono::steady_clock::now() + wait)
            .via(executor));
    pool.stop();
    runner.join();
    return r;
}

}  // namespace mooncake::v2::master_router
