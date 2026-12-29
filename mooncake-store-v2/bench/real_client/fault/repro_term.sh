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

# A real client stopped (SIGTERM) right after a peer crashed: does it exit,
# and if not, where is it stuck (real-client.md 9, problem 4)? Scenario C3's
# rig: instances 0..2 with full disks, probes on each, reads of 0's and 1's
# disks from 2; then 0 is killed (-9) and 1 is sent SIGTERM at once. If 1
# is still alive after STUCK_AFTER seconds, every thread's stack goes to
# $out/stacks.txt (gdb, the binary unstripped). BIN: the real client to run
# (default $RIG/mooncake_client_v2).
#   repro_term.sh [form: embed|socket]
set -u
cd "$(dirname "$0")"
WORK=${WORK:-/tmp/myria-kv-fault}
IP=${IP:?set IP to this host RDMA address}
export LD_LIBRARY_PATH=${RIG:-/tmp/rc5}
FORM=${1:-embed}
STUCK_AFTER=${STUCK_AFTER:-8}
export EMBED=0; [ "$FORM" = embed ] && EMBED=1
out=$WORK/term-$FORM; rm -rf "$out"; mkdir -p "$out"

./rig.sh stop > /dev/null
./rig.sh master 300
for i in 0 1 2; do KEEP_DISK=1 ./rig.sh up $i 16 64; done
for i in 0 1 2; do
  [ -e "$WORK/filled_i$i" ] && continue
  PREFER=$IP:$((17777 + i)) python3 fill.py $((50162 + 10 * i)) f$i 3000000 16384 256 \
    > "$WORK/fill$i.log" 2>&1 && touch "$WORK/filled_i$i" &
done
wait
for _ in $(seq 400); do
  n=$(grep -lE "rescan finished|kept this disk" "$WORK"/i[012]/client.log | wc -l)
  [ "$n" = 3 ] && break; sleep 1
done
P=()
for i in 0 1 2; do
  PREFER=$IP:$((17777 + i)) python3 probe.py $((50162 + 10 * i)) t$i 128 65536 8 50 120 \
    "$out/p$i.csv" > "$out/p$i.log" 2>&1 & P+=($!)
done
for o in 0 1; do
  python3 reader.py 50182 f$o 3000000 16384 32 200 120 "$out/r$o.csv" > "$out/r$o.log" 2>&1 &
  P+=($!)
done
# The stopped one reads the crashed one's disk, back to back, as in C3
# (it had 5200 pushed batches from other disks): pushes in flight when 0
# goes.
for k in 1 2 3 4; do
  python3 reader.py 50172 f0 3000000 16384 32 0 120 "$out/v$k.csv" > "$out/v$k.log" 2>&1 &
  P+=($!)
done
sleep 30
victim=$(cat "$WORK/i1/client.pid")
kill -9 "$(cat "$WORK/i0/client.pid")"
kill -s TERM "$victim"
t0=$(date +%s.%N)
dumped=0
while kill -0 "$victim" 2>/dev/null; do
  el=$(echo "$(date +%s.%N) - $t0" | bc)
  if [ "$dumped" = 0 ] && [ "$(echo "$el > $STUCK_AFTER" | bc)" = 1 ]; then
    sudo gdb -p "$victim" -batch -ex "thread apply all bt" > "$out/stacks.txt" 2>&1
    dumped=1
    echo "  still alive after ${STUCK_AFTER} s: stacks in $out/stacks.txt"
  fi
  if [ "$(echo "$el > 60" | bc)" = 1 ]; then echo "  alive after 60 s, SIGKILL"; kill -9 "$victim"; break; fi
  sleep 0.2
done
echo "  i1 gone after $(echo "$(date +%s.%N) - $t0" | bc | cut -c1-5) s"
grep -E "signal 15|stopping|remote reads served|disk tier:|data path:" "$WORK/i1/client.log" |
  tail -5 | cut -c1-160
for p in "${P[@]}"; do kill "$p" 2>/dev/null; done
wait 2>/dev/null
./rig.sh stop > /dev/null
