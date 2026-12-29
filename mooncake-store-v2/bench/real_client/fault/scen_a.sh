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

# Scenario A (README.md): several dummies register large buffers with one real
# client at once, as the PP ranks of a prefill do at start, while probes on
# both instances keep reading and writing.
#   scen_a.sh <dummies> <GiB each> [seconds]
# Runs once per form in MODES (default "embed socket": both, so that a
# change that breaks either shows), each on a rig of its own (rig.sh: the
# master, instances 0 and 1). Results in $WORK/a-<form>.
set -u
cd "$(dirname "$0")"
WORK=${WORK:-/tmp/myria-kv-fault}
IP=${IP:?set IP to this host RDMA address}
export LD_LIBRARY_PATH=${RIG:-/tmp/rc5}
N=$1; GIB=$2; SECS=${3:-300}

run() {
  out=$1; rm -rf "$out"; mkdir -p "$out"
  watch_metrics() {  # every 2 s: time, dummies, mappings, mapped GiB of i0
    while true; do
      curl -s localhost:9390/metrics | awk -v t="$(date +%s.%N)" '
        /^mooncake_client_dummy_clients/ {d=$2}
        /^mooncake_client_shm_mappings/ {m=$2}
        /^mooncake_client_shm_mapped_bytes/ {b=$2}
        END {printf "%.1f %s %s %.1f\n", t, d, m, b / 2^30}'
      sleep 2
    done
  }
  watch_metrics > "$out/metrics.txt" & W=$!

  # Each probe reads the other instance's memory: RDMA through its TE.
  PREFER=$IP:17778 python3 probe.py 50162 a0 256 65536 8 50 "$SECS" "$out/p0.csv" \
    > "$out/p0.log" 2>&1 & P0=$!
  PREFER=$IP:17777 python3 probe.py 50172 a1 256 65536 8 50 "$SECS" "$out/p1.csv" \
    > "$out/p1.log" 2>&1 & P1=$!
  sleep 20
  echo "$(date +%s.%N) start $N registrations of $GIB GiB" > "$out/events.txt"
  B=()
  for k in $(seq "$N"); do
    python3 bigreg.py 50162 "$GIB" "r$k" 120 > "$out/big$k.log" 2>&1 & B+=($!)
  done
  wait "${B[@]}"
  echo "$(date +%s.%N) registrations done" >> "$out/events.txt"
  wait "$P0" "$P1"
  kill "$W"
  cat "$out/events.txt"
  grep -h "bigreg" "$out"/big*.log
  grep -h "^probe" "$out"/p*.log
}

for form in ${MODES:-embed socket}; do
  export EMBED=0; [ "$form" = embed ] && EMBED=1
  echo "=== scenario A, memory engine: $form"
  ./rig.sh stop > /dev/null
  ./rig.sh master 300; ./rig.sh up 0 16 16; ./rig.sh up 1 16 16
  run "$WORK/a-$form"
done
./rig.sh stop > /dev/null
