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

# SSD tier, 1.x against 2.0, on two hosts (README.md). Host A runs the
# master and owns every value: all are put into A's memory segment
# (preferred_segments), offloaded to A's disk, then pushed out of A's small
# memory by more puts, so the reads find them on A's disk only. Host B
# starts after that, so that none is placed in its memory (the master
# places a value elsewhere when the preferred segment is full) and none on
# its disk; it reads A's disk over the network ("remote"), at 1, 4
# and 8 processes, each level on its own subset, once (nothing promoted or
# cached between levels); then A reads a last subset from its own disk
# ("local"). Puts are paced so offload keeps up and none fails.
#   ssd_bench.sh <owner kind> <reader kind>   (v1|v2|v2e|v2s; v2: v2e,
#   then v2s; node.sh)
# Environment: rig.env's, DISK (/tmp/myria-kv-ssd-bench, both hosts), MEM_GB (1, both),
# PUSH (the reader's remote read: 2.0 push 1 / pull 0, 1.x pipelined 1 /
# not 0; default 1 for 2.0 and 0 for 1.x, as each runs by default and in
# prod), RATE (put MB/s, 50: at 100
# one 1 GiB segment drops ~13% of the puts, both kinds), SUBSET (keys per subset, 3000), QOS (0, A).
set -u
cd "$(dirname "$0")" && . ./rig.env
KO=$1; KR=$2
# v2: both 2.0 forms, one after the other (an error in either shows).
if [ "$KO" = v2 ] || [ "$KR" = v2 ]; then
  form() { if [ "$1" = v2 ]; then echo "$2"; else echo "$1"; fi; }
  for m in v2e v2s; do "$0" "$(form "$KO" $m)" "$(form "$KR" $m)"; done; exit
fi
DISK=${DISK:-/tmp/myria-kv-ssd-bench}; MEM=${MEM_GB:-1}; RATE=${RATE:-50}; SUB=${SUBSET:-3000}
PUSH_R=${PUSH:-$([ "$KR" = v1 ] && echo 0 || echo 1)}
on() { local h=$1; shift; $RUN "$h" "cd $RIG; RIG=$RIG $*" < /dev/null; }
cpu() { on "$1" "awk '{print \$14 + \$15}' /proc/\$(cat client.pid)/stat"; }
on "$A" bash stop.sh > /dev/null; on "$B" bash stop.sh > /dev/null; on "$A" bash qos.sh stop
echo "== SSD tier: owner $IPA $KO, reader $IPB $KR (push=$PUSH_R); ${MEM} GiB memory each, disk $DISK, QOS=${QOS:-0}"
on "$A" DISK="$DISK" PUSH=0 bash node.sh "$KO" master "$IPA" "$DEVA" "$IPA" "$MEM"
SEG=$(on "$A" cat segment.txt)
[ "${QOS:-0}" = 1 ] && on "$A" bash qos.sh start
sleep 3
on "$A" PREFER="$SEG" RATE="$RATE" bash par.sh put 1 $((4 * SUB)) s "$IPA" | sed 's/^put/put values/'
on "$A" PREFER="$SEG" RATE="$RATE" bash par.sh put 1 "$SUB" f "$IPA" | sed 's/^put/put filler/'
sleep 15  # the last offloads, and memory eviction
# What is left in memory (A's segment, the only one).
on "$A" "curl -s 127.0.0.1:19213/metrics" | awk '/^segment_allocated_bytes/ { printf "    in memory: %s %.2f GB\n", $1, $NF / 1e9 }'

level=0
for p in 1 4 8; do
  # B anew for each level, at a new TE endpoint. The dummy clients of the
  # level before are gone and the new ones' buffers can be mapped in B at
  # the same addresses: a pushing owner's TE, holding the old keys for
  # them, gets an RDMA access error, resets the connection and retries,
  # ~1 s (2026-11-17). Real, but not what this measures.
  on "$B" bash stop.sh > /dev/null
  on "$B" DISK="$DISK" PUSH="$PUSH_R" bash node.sh "$KR" node "$IPB" "$DEVB" "$IPA" "$MEM" > /dev/null
  sleep 3
  O0=$(cpu "$A")
  on "$B" KEY_BASE=$((level * SUB)) bash par.sh get "$p" $((SUB / p)) s "$IPB" | sed 's/^get/get remote/'
  O1=$(cpu "$A")
  echo "    owner cpu $(echo "$O0 $O1" | awk '{printf "%.2f", ($2 - $1) / 100}') s"
  level=$((level + 1))
done
on "$A" KEY_BASE=$((3 * SUB)) bash par.sh get 4 $((SUB / 4)) s "$IPA" | sed 's/^get/get local /'
on "$A" bash qos.sh stop
on "$B" bash stop.sh > /dev/null; on "$A" bash stop.sh > /dev/null
for h in "$A" "$B"; do
  # B's: the last level's only.
  on "$h" "grep -hE 'disk tier:|data path:|remote reads:' client.log | sed 's/^.*real client: /    /' | cut -c1-300; echo \"    $h error lines: \$(grep -cE '^E[0-9]' client.log)\""
done
