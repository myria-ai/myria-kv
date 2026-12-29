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

# Scenario C (README.md): real clients with many keys on their disks crash
# and start again, while the others keep pinging and serving.
#   C1  one is killed (-9), stays down 25 s, past the master's client TTL of
#       10 s (1.x d8fa425a's incident), so the master drops its disk
#       replicas: its disk is registered again in the background;
#   C2  the same with all three at once;
#   C3  with prod's TTL (300 s): one killed (-9) and one stopped (SIGTERM),
#       back within 5 s with their client ids: the master kept their disks'
#       registration, nothing is registered again (1.x 937f1718).
# With the memory engine in the real client's process its memory goes with
# it (as 1.x's); in its own process it stays.
#   scen_c.sh [keys per instance, 3000000]
# Runs once per form in MODES (default "embed socket": both, so that a
# change that breaks either shows), on instances 0..2 (rig.sh). The disks
# are filled once (fill.py, 16 KiB values, tag f<i>) and kept across runs.
# Results in $WORK/c-<form>/<c1|c2|c3>.
set -u
cd "$(dirname "$0")"
WORK=${WORK:-/tmp/myria-kv-fault}
IP=${IP:?set IP to this host RDMA address}
export LD_LIBRARY_PATH=${RIG:-/tmp/rc5}
KEYS=${1:-3000000}
SECS=${SECS:-240}

# registered [instances]: until each (default all) has registered its disk
# with this master, or found the registration kept, after its log line
# $WORK/i<i>/from.
registered() {
  local which=${1:-0 1 2} want
  want=$(echo $which | wc -w)
  for _ in $(seq 400); do
    local n=0
    for i in $which; do
      tail -n +"$(cat "$WORK/i$i/from")" "$WORK/i$i/client.log" |
        grep -qE "rescan finished|kept this disk's registration" && n=$((n + 1))
    done
    [ $n = "$want" ] && return 0
    sleep 1
  done
  echo "  disks not registered after 400 s"; return 1
}
mark() { for i in 0 1 2; do wc -l < "$WORK/i$i/client.log" > "$WORK/i$i/from"; done; }

setup() {  # setup <client_ttl>: a fresh master, instances 0..2 on full disks
  ./rig.sh stop > /dev/null
  ./rig.sh master "$1"
  for i in 0 1 2; do KEEP_DISK=1 ./rig.sh up $i 16 64; done
  local F=()
  for i in 0 1 2; do
    [ -e "$WORK/filled_i$i" ] && continue
    PREFER=$IP:$((17777 + i)) python3 fill.py $((50162 + 10 * i)) f$i "$KEYS" 16384 256 \
      > "$WORK/fill$i.log" 2>&1 && touch "$WORK/filled_i$i" & F+=($!)
  done
  [ ${#F[@]} -gt 0 ] && { wait "${F[@]}"; tail -qn1 "$WORK"/fill*.log; }
  # A fresh master: every disk is registered again; wait for that.
  for i in 0 1 2; do echo 1 > "$WORK/i$i/from"; done
  registered
}

# crash <out> <killed (-9)> <stopped (TERM)> <seconds down>
crash() {
  local out=$1 killed=$2 stopped=$3 down=$4
  rm -rf "$out"; mkdir -p "$out"
  ev() { echo "$(date +%s.%N) $*" >> "$out/events.txt"; }
  watch() {  # every 2 s, per instance
    while true; do
      t=$(date +%s.%N)
      for i in 0 1 2; do
        curl -s -m 2 localhost:$((9390 + i))/metrics | awk -v t="$t" -v i="$i" '
          /^mooncake_client_master_ping_failures_total/ {f=$2}
          /^mooncake_ssd_registered/ {s=$2}
          /^mooncake_ssd_rescan_running/ {run=$2}
          /^mooncake_ssd_rescans_total/ {n=$2}
          /^mooncake_ssd_rescanned_keys_total/ {k=$2}
          END {printf "%.1f i%s ping_failures %s ssd_registered %s rescans %s running %s rescanned %s\n", t, i, f, s, n, run, k}'
      done
      sleep 2
    done
  }
  watch > "$out/metrics.txt" & local W=$!
  local P=()
  # Each instance's own memory; i0's and i1's disks read from i2.
  for i in 0 1 2; do
    PREFER=$IP:$((17777 + i)) python3 probe.py $((50162 + 10 * i)) c$i 128 65536 8 50 \
      "$SECS" "$out/p$i.csv" > "$out/p$i.log" 2>&1 & P+=($!)
  done
  for o in 0 1; do
    python3 reader.py 50182 f$o "$KEYS" 16384 32 200 "$SECS" "$out/r$o.csv" \
      > "$out/r$o.log" 2>&1 & P+=($!)
  done
  local expired; expired=$(grep -c "action=client_expired" "$WORK/master.log")
  sleep 30
  mark
  for i in $killed; do kill -9 "$(cat "$WORK/i$i/client.pid")"; done
  for i in $stopped; do ./rig.sh kill $i client; done  # SIGTERM, waits
  ev "down: killed [$killed] stopped [$stopped]"
  sleep "$down"
  ev "restart"
  local S=()
  for i in $killed $stopped; do ./rig.sh client $i > "$out/start$i.log" 2>&1 & S+=($!); done
  wait "${S[@]}"
  ev "up"
  wait "${P[@]}"
  kill "$W"
  # Summary.
  local t0; t0=$(awk '/down:/ {print $1}' "$out/events.txt")
  cat "$out/events.txt"
  grep -h "^probe" "$out"/p*.log
  for o in 0 1; do
    printf "reader of i%s's disk, hits per 10 s from the fault: " $o
    awk -F, -v k="$t0" '{b=int(($1-k)/10)*10; g[b]+=$4; n[b]+=$5}
      END {for(b=-20;b<=200;b+=10) if(n[b]) printf "%d:%.0f%% ", b, 100*g[b]/n[b]; print ""}' "$out/r$o.csv"
  done
  for i in $killed $stopped; do
    printf "i%s: " $i
    tail -n +"$(cat "$WORK/i$i/from")" "$WORK/i$i/client.log" |
      grep -E "real client: running|kept this disk|registering this disk|rescan (finished|stopped)" |
      awk '{printf "%s %s; ", $2, substr($0, index($0, "] ") + 2)}'
    echo
  done
  echo "master expired $(( $(grep -c "action=client_expired" "$WORK/master.log") - expired )) clients"
}

for form in ${MODES:-embed socket}; do
  export EMBED=0; [ "$form" = embed ] && EMBED=1
  echo "=== scenario C, memory engine: $form"
  setup 10
  echo "--- C1: i0 killed, down past the TTL"
  crash "$WORK/c-$form/c1" "0" "" 25
  registered 0
  echo "--- C2: all three killed, down past the TTL"
  crash "$WORK/c-$form/c2" "0 1 2" "" 25
  registered
  echo "--- C3: prod's TTL, i0 killed and i1 stopped, back within it"
  setup 300
  crash "$WORK/c-$form/c3" "0" "1" 3
done
./rig.sh stop > /dev/null
