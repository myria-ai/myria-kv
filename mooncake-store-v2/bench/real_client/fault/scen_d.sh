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

# Scenario D (README.md): with automatic NUMA balancing on, the segment's
# pages stay on the nodes the memory engine bound them to (1.x 2fe8c179).
# One instance with a 32 GiB segment takes reads and writes for 120 s, then
# the process that holds the segment (the real client, or the memory
# engine in its own process) shows where its memfd pages are.
#   scen_d.sh
# Runs once per form in MODES (default "embed socket"). Results in
# $WORK/d-<form>.
set -u
cd "$(dirname "$0")"
WORK=${WORK:-/tmp/myria-kv-fault}
IP=${IP:?set IP to this host RDMA address}
export LD_LIBRARY_PATH=${RIG:-/tmp/rc5}
echo "numa_balancing: $(cat /proc/sys/kernel/numa_balancing)"
for form in ${MODES:-embed socket}; do
  export EMBED=0; [ "$form" = embed ] && EMBED=1
  echo "=== scenario D, memory engine: $form"
  out=$WORK/d-$form; rm -rf "$out"; mkdir -p "$out"
  ./rig.sh stop > /dev/null
  ./rig.sh master 300; ./rig.sh up 0 32 16
  PREFER=$IP:17777 python3 probe.py 50162 d 4096 65536 64 20 120 "$out/p.csv" \
    > "$out/p.log" 2>&1
  grep -h "^probe" "$out/p.log"
  holder=$WORK/i0/client.pid; [ "$form" = socket ] && holder=$WORK/i0/engine.pid
  # Per memfd mapping: its policy and the nodes its pages are on.
  sudo cat "/proc/$(cat "$holder")/numa_maps" | grep memfd | awk '{
      split("", on); for (i = 3; i <= NF; i++) if ($i ~ /^N[0-9]+=/) {
        split($i, kv, "="); on[substr(kv[1], 2)] = kv[2] }
      nodes = ""; for (n in on) nodes = nodes (nodes ? "," : "") n
      print $2, (nodes ? "pages on node " nodes : "no pages") }' |
    sort | uniq -c | tee "$out/numa_maps.txt"
  grep -E "numa_(pages_migrated|hint_faults) " /proc/vmstat
done
./rig.sh stop > /dev/null
