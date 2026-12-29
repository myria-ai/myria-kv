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

# Scenario B (README.md): the master stalls (SIGSTOP) while the dummies of a
# prefill keep calling: 30 s, then 120 s (past the 60 s dummy TTL). During
# each stall a new dummy starts and registers 1 GiB, which needs no master.
#   scen_b.sh [ranks]
# Runs once per form in MODES (default "embed socket": both, so that a
# change that breaks either shows), each on a rig of its own (rig.sh: the
# master, instances 0 and 1). Results in $WORK/b-<form>.
set -u
cd "$(dirname "$0")"
WORK=${WORK:-/tmp/myria-kv-fault}
IP=${IP:?set IP to this host RDMA address}
export LD_LIBRARY_PATH=${RIG:-/tmp/rc5}
RANKS=${1:-8}
SECS=330
run() {
  out=$1; rm -rf "$out"; mkdir -p "$out"
  ev() { echo "$(date +%s.%N) $*" >> "$out/events.txt"; }

  watch_metrics() {  # every second: time, i0 dummies, mappings, /metrics seconds
    while true; do
      t0=$(date +%s.%N)
      m=$(curl -s -m 5 localhost:9390/metrics)
      t1=$(date +%s.%N)
      echo "$m" | awk -v t="$t0" -v d="$(echo "$t1 - $t0" | bc)" '
        /^mooncake_client_dummy_clients/ {c=$2}
        /^mooncake_client_shm_mappings/ {m=$2}
        /^mooncake_client_master_connected/ {k=$2}
        END {printf "%.1f dummies %s mappings %s master_connected %s scrape %.3f s\n", t, c, m, k, d}'
      sleep 1
    done
  }
  watch_metrics > "$out/metrics.txt" & W=$!

  P=()
  for r in $(seq "$RANKS"); do
    # Half read this instance's memory, half the other's (RDMA).
    seg=$IP:17777; [ $((r % 2)) = 0 ] && seg=$IP:17778
    PREFER=$seg python3 probe.py 50162 b$r 128 65536 8 50 "$SECS" "$out/p$r.csv" \
      > "$out/p$r.log" 2>&1 & P+=($!)
  done
  PREFER=$IP:17777 python3 probe.py 50172 bx 128 65536 8 50 "$SECS" "$out/px.csv" \
    > "$out/px.log" 2>&1 & P+=($!)
  sleep 30
  for stall in 30 120; do
    ev "SIGSTOP $stall"; ./rig.sh sigstop
    sleep 10
    ev "new dummy $stall"
    python3 bigreg.py 50162 1 s$stall 0 > "$out/new$stall.log" 2>&1 &
    sleep $((stall - 10))
    ./rig.sh sigcont; ev "SIGCONT $stall"
    sleep 60
  done
  wait "${P[@]}"
  kill "$W"
  cat "$out/events.txt"
  grep -h bigreg "$out"/new*.log
  grep -h "^probe" "$out"/p*.log
}

for form in ${MODES:-embed socket}; do
  export EMBED=0; [ "$form" = embed ] && EMBED=1
  echo "=== scenario B, memory engine: $form"
  ./rig.sh stop > /dev/null
  ./rig.sh master 300; ./rig.sh up 0 16 16; ./rig.sh up 1 16 16
  run "$WORK/b-$form"
done
./rig.sh stop > /dev/null
