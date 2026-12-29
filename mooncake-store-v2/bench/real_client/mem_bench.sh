#!/bin/bash
# Copyright 2026 Myria AI
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Memory tier, 1.x against 2.0, on two hosts (README.md). Host A runs the
# master and every dummy client; host B only holds memory. Everything whose
# CPU time is on the critical path is on A, so A's power settings are the
# ones that matter (QOS=1: qos.sh holds deep C-states off on A).
#   remote: A puts into B's segment (RDMA writes), then reads it all back
#           (RDMA reads); with 20-30 hosts most reads are remote.
#   local:  A puts into its own segment, then reads it back (2.0 copies;
#           1.x reads by RDMA through the NIC unless V1_MEMCPY=1).
# Every value in one segment: preferred_segments. Usage:
#   mem_bench.sh <v1|v2|v2e|v2s> [procs...]   (v2: v2e, then v2s; node.sh)
# Environment: rig.env's, MEM_GB (per host, 16), QOS (0), V1_MEMCPY,
# WHERE ("remote local").
set -u
cd "$(dirname "$0")" && . ./rig.env
K=$1; shift
# v2: both 2.0 forms, one after the other (an error in either shows).
if [ "$K" = v2 ]; then "$0" v2e "$@"; exec "$0" v2s "$@"; fi
PROCS=${*:-1 4 8 16 32}
MEM=${MEM_GB:-16}
on() { local h=$1; shift; $RUN "$h" "cd $RIG; RIG=$RIG $*" < /dev/null; }
on "$A" bash stop.sh > /dev/null; on "$B" bash stop.sh > /dev/null; on "$A" bash qos.sh stop
echo "== $K memory tier, ${MEM} GiB each, clients on $IPA, QOS=${QOS:-0}${V1_MEMCPY:+, V1_MEMCPY=$V1_MEMCPY}"
on "$A" V1_MEMCPY="${V1_MEMCPY:-}" bash node.sh "$K" master "$IPA" "$DEVA" "$IPA" "$MEM"
on "$B" V1_MEMCPY="${V1_MEMCPY:-}" bash node.sh "$K" node "$IPB" "$DEVB" "$IPA" "$MEM"
SEG_A=$(on "$A" cat segment.txt); SEG_B=$(on "$B" cat segment.txt)
[ "${QOS:-0}" = 1 ] && on "$A" bash qos.sh start
sleep 3
# Where the master put the values: preferred_segments falls back to any
# segment, silently, when the name matches none.
placed() {
  on "$A" "curl -s 127.0.0.1:19213/metrics" | awk -v seg="$1" '
    /^segment_allocated_bytes/ { n = $NF; all += n; if (index($0, "\"" seg "\"")) in_seg += n }
    END { printf "    placed %.1f%% of %.2f GB in %s%s\n", all ? 100 * in_seg / all : 0, all / 1e9, seg,
                 all && in_seg < all * 0.99 ? "  <-- NOT ALL THERE" : "" }'
}
remove_all() {
  # Read objects are leased (10 s by default) and cannot be removed until
  # it ends; some outlive the first try.
  sleep 11
  on "$A" "LD_LIBRARY_PATH=$RIG python3 -c \"
import sys, time; sys.path.insert(0, '$RIG'); import store
s = store.MooncakeDistributedStore(); assert s.setup_dummy(256 << 20, 16 << 20, '$IPA:50162') == 0
r = 0
for _ in range(10):
    r += max(0, s.remove_all())
    if r >= $1: break
    time.sleep(3)
if r != $1: print('  remove_all', r, 'of', $1)\" 2>/dev/null"
}
for where in ${WHERE:-remote local}; do
  SEG=$SEG_B; [ $where = local ] && SEG=$SEG_A
  for p in $PROCS; do
    N=$((16000 / p)); [ $N -gt 2000 ] && N=2000
    PASSES=$(( (24000 + p * N - 1) / (p * N) ))
    on "$A" PREFER="$SEG" bash par.sh put "$p" "$N" "$where$p" "$IPA" | sed "s/^put/put $where/"
    placed "$SEG"
    on "$A" bash par.sh get "$p" "$N" "$where$p" "$IPA" "$PASSES" | sed "s/^get/get $where/"
    remove_all $((p * N))
  done
done
on "$A" bash qos.sh stop
on "$A" bash stop.sh > /dev/null; on "$B" bash stop.sh > /dev/null
