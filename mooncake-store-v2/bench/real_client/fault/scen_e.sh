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

# Scenario E (README.md, real-client.md 9.8): another host's disk read while
# its real client goes silent (SIGSTOP 40 s: no answer, no reset, as a host
# cut off looks to its TCP peers) and then crashes (kill -9, back 30 s
# later). Instance 1 owns the values (fill.py, tag f1); instance 2 reads them
# (reader.py) and records every call. The master's TTL is prod's (300 s), so
# it keeps routing reads to instance 1 throughout.
#   scen_e.sh [keys of instance 1's, 3000000]
# Runs per form in MODES (default "embed socket") and per way of reading in
# WAYS (default "push pull"). Results in $WORK/e-<form>-<way>.
set -u
cd "$(dirname "$0")"
WORK=${WORK:-/tmp/myria-kv-fault}
IP=${IP:?set IP to this host RDMA address}
export LD_LIBRARY_PATH=${RIG:-/tmp/rc5}
KEYS=${1:-3000000}

registered() {  # registered <i>: its disk registered with this master
  for _ in $(seq 400); do
    tail -n +"$(cat "$WORK/i$1/from")" "$WORK/i$1/client.log" |
      grep -qE "rescan finished|kept this disk's registration" && return 0
    sleep 1
  done
  echo "  i$1: disk not registered after 400 s"; return 1
}

summary() {  # summary <csv> <t0>: calls per window from t0
  awk -F, -v k="$2" '
    { t = $1 - k; w = t < 0 ? "before" : t < 40 ? "silent" : t < 60 ? "back" :
                  t < 90 ? "killed" : "restarted"
      n[w]++; ok[w] += $4; keys[w] += $5; if ($3 > m[w]) m[w] = $3
      if ($3 > 0.1) slow[w]++; if ($3 > 0.1 && !first[w]) first[w] = sprintf("%+.1f", t) }
    END { split("before silent back killed restarted", ws, " ")
      for (i = 1; i <= 5; i++) { w = ws[i]
        printf "  %-9s %4d calls, %3.0f%% of keys read, max %6.2f s, %d over 100 ms%s\n", w, n[w],
               keys[w] ? 100 * ok[w] / keys[w] : 0, m[w], slow[w], first[w] ? " (first at " first[w] " s)" : "" } }' "$1"
}

for form in ${MODES:-embed socket}; do
  for way in ${WAYS:-push pull}; do
    export EMBED=0; [ "$form" = embed ] && EMBED=1
    export PUSH=1; [ "$way" = pull ] && PUSH=0
    out=$WORK/e-$form-$way; rm -rf "$out"; mkdir -p "$out"
    echo "=== scenario E, memory engine: $form, reads: $way"
    ./rig.sh stop > /dev/null
    ./rig.sh master 300
    for i in 1 2; do KEEP_DISK=1 ./rig.sh up $i 16 64; done
    if [ ! -e "$WORK/filled_i1" ]; then
      PREFER=$IP:17778 python3 fill.py 50172 f1 "$KEYS" 16384 256 > "$WORK/fill1.log" 2>&1 &&
        touch "$WORK/filled_i1"
      tail -n1 "$WORK/fill1.log"
    fi
    echo 1 > "$WORK/i1/from"  # rig.sh up started a new log
    registered 1 || continue
    python3 reader.py 50182 f1 "$KEYS" 16384 32 200 150 "$out/r.csv" > "$out/r.log" 2>&1 &
    R=$!
    sleep 20
    t0=$(date +%s.%N)
    ./rig.sh sigstop 1; sleep 40; ./rig.sh sigcont 1
    sleep 20
    kill -9 "$(cat "$WORK/i1/client.pid")"; sleep 30
    ./rig.sh client 1 > /dev/null
    wait $R
    summary "$out/r.csv" "$t0" | tee "$out/summary.txt"
    curl -s localhost:9392/metrics | grep -E "^mooncake_remote_ssd_read_batches_total" |
      sed 's/{client_mode="real",/ {/' | awk '$2 > 0 {print "  " $0}'
    grep -cE "is unreachable|answers again" "$WORK/i2/client.log" |
      sed 's/^/  breaker log lines: /'
  done
done
./rig.sh stop > /dev/null
