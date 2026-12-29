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

// mooncake_vnode_table: gives the registered masters vnodes
// (master-router.md 3.1), scales them out and in (3.2), and checks a table.
//
//   mooncake_vnode_table --root=etcd://ep1,ep2 --root_cluster_id=ID
//       What the root has: the masters registered, the candidates waiting,
//       the table and its transition, if any.
//   ... [ID[@WEIGHT] ...] [--publish]          (no table yet)
//       The first table: the registered ones named (all, if none is) given
//       vnodes in proportion to their weights (1 if left out), on stdout.
//       --publish puts it, only if no registration came or changed since
//       they were read.
//   ... --add=ID[@WEIGHT],... --remove=ID,... [--publish]   (a table, no
//       transition) The candidates named given vnodes, the clusters named
//       theirs given away, at once, as few moved as can be; each moved
//       vnode keeps the cluster it was on as `previous`, which reads go to
//       on a miss. An added one's weight left out: the mean of the
//       others'. --publish puts it, the added moved from the candidates to
//       the registered.
//   ... --finish [--publish]                   (a transition on)
//       The table without `previous`: the transition over, the removed
//       clusters out of it and their registrations deleted (their clients
//       registering again wait as candidates).
//   mooncake_vnode_table --check < table.json
//       What a table holds, as master-router takes it, or why it would not.
//
// Every publish is one etcd transaction over what was read: if the table
// or a registration changed meanwhile, nothing is put (run again).
// Exit: 0 done, 1 not done (etcd, refused, changed), 2 a wrong command line.
#include <iostream>
#include <map>
#include <iterator>
#include <sstream>
#include <thread>

#include <gflags/gflags.h>
#include <ylt/coro_io/io_context_pool.hpp>

#include "master_router/etcd_watch.h"
#include "master_router/table.h"
#include "mooncake_v2/common/version.h"
#include "mooncake_v2/master_router/vnode_table.h"

DEFINE_string(root, "",
              "The root cluster's etcd (etcd://ep1,ep2), where the masters "
              "register and the table goes");
DEFINE_string(root_cluster_id, "", "The root cluster's id");
DEFINE_string(add, "", "Scale out: candidates to give vnodes, ID[@WEIGHT],...");
DEFINE_string(remove, "", "Scale in: clusters to take vnodes from, ID,...");
DEFINE_bool(finish, false,
            "End the transition: the table without previous, the removed "
            "clusters out");
DEFINE_bool(publish, false, "Put the table planned on the root's etcd");
DEFINE_bool(check, false, "Check the table on stdin and say what it holds");

namespace mr = mooncake::v2::master_router;
using async_simple::coro::syncAwait;

namespace {

struct Named {
    std::string id;
    double weight = 0;  // 0: left out
};

std::optional<Named> ParseNamed(const std::string& arg) {
    Named n{.id = arg};
    if (const size_t at = arg.rfind('@'); at != std::string::npos) {
        char* end = nullptr;
        n.weight = std::strtod(arg.c_str() + at + 1, &end);
        if (end == arg.c_str() + at + 1 || *end != '\0' || !(n.weight > 0)) {
            return std::nullopt;
        }
        n.id.resize(at);
    }
    if (n.id.empty() || n.id.find_first_of("=,") != std::string::npos) {
        return std::nullopt;
    }
    return n;
}

std::vector<std::string> SplitList(const std::string& s) {
    std::vector<std::string> out;
    std::stringstream in(s);
    for (std::string part; std::getline(in, part, ',');) {
        if (!part.empty()) out.push_back(part);
    }
    return out;
}

void Say(const mr::TableSummary& t) {
    std::cerr << "version " << t.version;
    if (t.moved > 0) {
        std::cerr << ", in a transition: " << t.moved << " vnodes ("
                  << 100.0 * t.moved / mr::kVnodes
                  << "%) read at their previous cluster on a miss";
    }
    std::cerr << "\n";
    for (const auto& [id, address] : t.masters) {
        const uint32_t n = t.vnodes.at(id);
        std::cerr << "  " << id << ": " << n << " vnodes ("
                  << 100.0 * n / mr::kVnodes << "%)";
        if (auto w = t.weights.find(id); w != t.weights.end()) {
            std::cerr << ", weight " << w->second;
        }
        if (auto p = t.previous.find(id); p != t.previous.end()) {
            std::cerr << ", previous of " << p->second;
        }
        std::cerr << ", " << address << "\n";
    }
}

int Check() {
    std::string json(std::istreambuf_iterator<char>(std::cin), {});
    while (!json.empty() && std::isspace(json.back())) json.pop_back();
    auto t = mr::CheckTable(json);
    if (!t) {
        std::cerr << "not a table master-router takes: " << t.error() << "\n";
        return 1;
    }
    Say(*t);
    return 0;
}

void SayRegistered(const mr::Registered& r) {
    std::cerr << "masters registered on " << FLAGS_root_cluster_id << ": "
              << r.masters.size() << "\n";
    for (const auto& [id, address] : r.masters) {
        std::cerr << "  " << id << ": " << address << "\n";
    }
    if (!r.candidates.empty()) {
        std::cerr << "candidates waiting (--add to give them vnodes): "
                  << r.candidates.size() << "\n";
        for (const auto& [id, address] : r.candidates) {
            std::cerr << "  " << id << ": " << address << "\n";
        }
    }
}

int SayPut(mr::ScalePut put) {
    switch (put) {
        case mr::ScalePut::kPut:
            std::cerr << "published at "
                      << mr::VnodeTableKey(FLAGS_root_cluster_id)
                      << ": clients take it as they watch it\n";
            return 0;
        case mr::ScalePut::kChanged:
            std::cerr << "not published: the table or a registration changed "
                         "meanwhile; run again\n";
            return 1;
        case mr::ScalePut::kFailed:
            std::cerr << "FAILED: the root's etcd did not answer\n";
            return 1;
    }
    return 1;
}

// Every cluster the table gives vnodes has a leader now: else its keys
// would fail (an id other than its master's --cluster_id, a wrong address,
// its master down). Said; false: not to be published.
bool AllLed(coro_io::ExecutorWrapper<>* e, const std::string& json) {
    auto t = mr::CheckTable(json);
    if (!t) return false;
    std::map<std::string, std::string> owning;
    for (const auto& [id, address] : t->masters) {
        if (t->vnodes.at(id) > 0) owning.emplace(id, address);
    }
    const auto missing = syncAwait(mr::WithoutLeader(e, owning).via(e));
    for (const auto& [id, why] : missing) {
        std::cerr << "  " << id << ": " << why << "\n";
    }
    if (!missing.empty()) {
        std::cerr << "a cluster given vnodes without a leader: its keys "
                     "would fail. Start its master, or correct its clients' "
                     "--cluster_id (as its master's) and their registration; "
                     "else leave it out\n";
    }
    return missing.empty();
}

// The root's first table.
int First(coro_io::ExecutorWrapper<>* e,
          const std::vector<std::string>& endpoints,
          const mr::Registered& registered, const std::vector<Named>& named) {
    if (registered.masters.empty()) {
        std::cerr << "none registered yet: each cluster's clients register "
                     "its master as they start (--root_master_address on "
                     "members')\n";
        return 1;
    }
    std::vector<mr::PlannedMaster> masters;
    if (named.empty()) {
        for (const auto& [id, address] : registered.masters) {
            masters.push_back({.cluster_id = id, .address = address});
        }
    }
    for (const auto& n : named) {
        auto it = registered.masters.find(n.id);
        if (it == registered.masters.end()) {
            std::cerr << "cluster " << n.id << " is not registered\n";
            return 2;
        }
        masters.push_back({.cluster_id = n.id,
                           .address = it->second,
                           .weight = n.weight > 0 ? n.weight : 1});
    }
    auto planned = mr::PlanTable(1, masters);
    if (!planned) {
        std::cerr << planned.error() << "\n";
        return 2;
    }
    std::cout << *planned << "\n";
    Say(*mr::CheckTable(*planned));
    const bool led = AllLed(e, *planned);
    if (!FLAGS_publish) {
        std::cerr << "not published (--publish to)\n";
        return 0;
    }
    if (!led) {
        std::cerr << "not published (name the clusters to give vnodes, "
                     "ID[@WEIGHT] ..., to leave one out)\n";
        return 1;
    }
    switch (syncAwait(mr::PutFirstTable(e, endpoints, FLAGS_root_cluster_id,
                                        *planned, registered.revision)
                          .via(e))) {
        case mr::FirstPut::kPut:
            std::cerr << "published at "
                      << mr::VnodeTableKey(FLAGS_root_cluster_id)
                      << ": clients take it as they watch it, the members' "
                         "copies follow\n";
            return 0;
        case mr::FirstPut::kTableThere:
            std::cerr << "not published: a table was put meanwhile\n";
            return 1;
        case mr::FirstPut::kChanged:
            std::cerr << "not published: a master registered (or changed) "
                         "meanwhile; run again\n";
            return 1;
        case mr::FirstPut::kFailed:
            std::cerr << "FAILED: the root's etcd did not answer\n";
            return 1;
    }
    return 1;
}

// Scaling out and in, or the end of a transition, over the root's table.
int Scale(coro_io::ExecutorWrapper<>* e,
          const std::vector<std::string>& endpoints,
          const mr::Registered& registered, const mr::EtcdKey& table) {
    std::string json;
    std::map<std::string, std::string> admit;
    std::vector<std::string> drop;
    if (FLAGS_finish) {
        auto finished = mr::FinishTable(table.value);
        if (!finished) {
            std::cerr << finished.error() << "\n";
            return 2;
        }
        json = finished->json;
        drop = finished->dropped;
        std::cout << json << "\n";
        Say(*mr::CheckTable(json));
        for (const auto& id : drop) {
            std::cerr << "  " << id
                      << ": out of the table, its registration deleted (its "
                         "clients registering again wait as candidates)\n";
        }
    } else {
        std::vector<mr::PlannedMaster> add;
        for (const auto& arg : SplitList(FLAGS_add)) {
            auto n = ParseNamed(arg);
            if (!n) {
                std::cerr << "--add: '" << arg << "' is not ID[@WEIGHT]\n";
                return 2;
            }
            // A candidate, or one registered before the first table but
            // left out of it.
            auto it = registered.candidates.find(n->id);
            if (it == registered.candidates.end()) {
                it = registered.masters.find(n->id);
                if (it == registered.masters.end()) {
                    std::cerr << "--add: cluster " << n->id
                              << " is neither a candidate nor registered\n";
                    return 2;
                }
            }
            add.push_back({.cluster_id = n->id,
                           .address = it->second,
                           .weight = n->weight});
            admit.emplace(n->id, it->second);
        }
        const auto remove = SplitList(FLAGS_remove);
        for (const auto& id : remove) {
            if (id == FLAGS_root_cluster_id) {
                std::cerr << "--remove: " << id
                          << " is the root, which holds the table (changing "
                             "the root is not supported)\n";
                return 2;
            }
        }
        auto plan = mr::PlanScale(table.value, add, remove);
        if (!plan) {
            std::cerr << plan.error() << "\n";
            return 2;
        }
        json = plan->json;
        std::cout << json << "\n";
        Say(*mr::CheckTable(json));
        std::cerr << "moves " << plan->moved << " of " << mr::kVnodes
                  << " vnodes (" << 100.0 * plan->moved / mr::kVnodes
                  << "%); until --finish, reads of their keys go to the "
                     "cluster they were on when the new one does not have "
                     "them\n";
    }
    // The end of a transition moves no vnode.
    const bool led = FLAGS_finish || AllLed(e, json);
    if (!FLAGS_publish) {
        std::cerr << "not published (--publish to)\n";
        return 0;
    }
    if (!led) {
        std::cerr << "not published\n";
        return 1;
    }
    return SayPut(syncAwait(
        mr::PutScaledTable(e, endpoints, FLAGS_root_cluster_id, json,
                           table.mod_revision, registered, admit, drop)
            .via(e)));
}

int Run(coro_io::ExecutorWrapper<>* e,
        const std::vector<std::string>& endpoints,
        const std::vector<Named>& named) {
    const std::string& root = FLAGS_root_cluster_id;
    auto registered = syncAwait(mr::ReadRegistered(e, endpoints, root).via(e));
    std::optional<mr::EtcdKey> table;
    if (registered) {
        table = syncAwait(mr::EtcdGet(e, endpoints, mr::VnodeTableKey(root),
                                      std::chrono::milliseconds(2000))
                              .via(e));
    }
    if (!registered || !table) {
        std::cerr << "cannot read the root's registrations and table from "
                  << FLAGS_root << "\n";
        return 1;
    }
    SayRegistered(*registered);
    const bool scaling =
        !FLAGS_add.empty() || !FLAGS_remove.empty() || FLAGS_finish;
    if (!table->exists) {
        if (scaling) {
            std::cerr << "no table yet: publish the first one (ID[@WEIGHT] "
                         "... --publish)\n";
            return 2;
        }
        return First(e, endpoints, *registered, named);
    }
    auto summary = mr::CheckTable(table->value);
    if (!summary) {
        std::cerr << "the root has a table master-router does not take ("
                  << summary.error() << ")\n";
        return 1;
    }
    std::cerr << "the root's table: ";
    Say(*summary);
    if (!named.empty()) {
        std::cerr << "the table is out: --add / --remove to scale, --finish "
                     "to end a transition\n";
        return 2;
    }
    if (!scaling) return 0;
    if (FLAGS_finish && (!FLAGS_add.empty() || !FLAGS_remove.empty())) {
        std::cerr << "--finish goes alone\n";
        return 2;
    }
    return Scale(e, endpoints, *registered, *table);
}

}  // namespace

int main(int argc, char** argv) {
    gflags::SetVersionString(mooncake::v2::DisplayVersion());
    gflags::SetUsageMessage(
        "gives the registered masters vnodes, scales them (master-router.md "
        "3.1, 3.2):\n"
        "  mooncake_vnode_table --root=etcd://... --root_cluster_id=ID "
        "[ID[@WEIGHT] ...] [--publish]\n"
        "  mooncake_vnode_table --root=... --root_cluster_id=ID "
        "--add=ID[@W],... --remove=ID,... [--publish]\n"
        "  mooncake_vnode_table --root=... --root_cluster_id=ID --finish "
        "[--publish]\n"
        "  mooncake_vnode_table --check < table.json");
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    if (FLAGS_check) return Check();
    std::vector<Named> named;
    for (int i = 1; i < argc; ++i) {
        auto n = ParseNamed(argv[i]);
        if (!n) {
            std::cerr << "'" << argv[i]
                      << "' is not ID[@WEIGHT] (addresses come from the "
                         "registered masters)\n";
            return 2;
        }
        named.push_back(*n);
    }
    const auto endpoints = mr::EtcdEndpoints(FLAGS_root);
    if (!endpoints || FLAGS_root_cluster_id.empty()) {
        gflags::ShowUsageWithFlagsRestrict(argv[0], "vnode_table_main");
        return 2;
    }
    coro_io::io_context_pool pool(1);
    std::thread runner([&] { pool.run(); });
    const int rc = Run(pool.get_executor(), *endpoints, named);
    pool.stop();
    runner.join();
    return rc;
}
