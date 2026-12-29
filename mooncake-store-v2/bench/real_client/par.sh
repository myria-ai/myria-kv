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

# Runs on a rig host: <procs> par.py processes at once, started together,
# then one summary line; the CPU, threads and RSS are the local real
# client's over the run.
#   par.sh <put|get> <procs> <keys per proc> <tag> <real client ip> [passes]
# Environment: PREFER (see par.py), SIZE value bytes (430080), BATCH (64),
# SHARED (0: disjoint; k>0: procs 1..k share the same keys, k+1.. disjoint),
# SHUFFLE (1: reverse batch order on even shared procs), SYNC (1: per-batch
# barrier across shared procs), HTTP_PORT (9390) / HTTP_HOST (127.0.0.1 with
# fallback to $RCIP), scraped when SHARED>0 or METRICS=1 to report SSD read /
# coalesced bytes and copy latency.
RIG=${RIG:-/tmp/rc2}
cd "$RIG" || exit 1
export LD_LIBRARY_PATH=$RIG RIG
ROLE=$1; PROCS=$2; N=$3; TAG=$4; RCIP=$5; PASSES=${6:-1}
SIZE=${SIZE:-430080}; BATCH=${BATCH:-64}
SHARED=${SHARED:-0}; SHUFFLE=${SHUFFLE:-0}; SYNC=${SYNC:-0}
METRICS=${METRICS:-0}; HTTP_PORT=${HTTP_PORT:-9390}; HTTP_HOST=${HTTP_HOST:-}
PID=$(cat client.pid)
SYNC_DIR=""
if [ "$ROLE" = get ] && [ "$SHARED" -gt 1 ] && [ "$SYNC" = 1 ]; then
  SYNC_DIR=$(mktemp -d "$RIG/sync.XXXXXX")
fi
cleanup() { rm -f "$RIG"/out_*.txt; [ -n "$SYNC_DIR" ] && rm -rf "$SYNC_DIR"; }
trap cleanup EXIT
scrape() {
  local body=""
  if [ -n "$HTTP_HOST" ]; then
    body=$(curl -sf "http://$HTTP_HOST:$HTTP_PORT/metrics" 2>/dev/null) || return 1
  else
    body=$(curl -sf "http://127.0.0.1:$HTTP_PORT/metrics" 2>/dev/null) ||
      body=$(curl -sf "http://$RCIP:$HTTP_PORT/metrics" 2>/dev/null) || return 1
  fi
  printf '%s\n' "$body" | awk '
    /^mooncake_ssd_read_bytes_total/ { ssd += $NF }
    /^mooncake_client_get_coalesced_bytes_total/ { coal += $NF }
    /^mooncake_client_get_coalesce_copy_us_sum/ { csum += $NF }
    /^mooncake_client_get_coalesce_copy_us_count/ { ccnt += $NF }
    END { printf "%.0f %.0f %.0f %.0f\n", ssd+0, coal+0, csum+0, ccnt+0 }'
}
M0=""; M1=""
if [ "$SHARED" -gt 0 ] || [ "$METRICS" = 1 ]; then M0=$(scrape || true); fi
START=$(python3 -c "import time; print(time.time() + 3 + $PROCS * 0.1)")
CPU0=$(awk '{print $14 + $15}' /proc/$PID/stat)
for p in $(seq 1 "$PROCS"); do
  RC=$RCIP TAG=$TAG SHARED=$SHARED SHUFFLE=$SHUFFLE SYNC_DIR=$SYNC_DIR \
    python3 par.py "$ROLE" "$p" "$N" "$SIZE" "$BATCH" "$START" "$PASSES" \
    2>/dev/null | grep -E "^(put|get) " > "out_$p.txt" &
done
wait
CPU1=$(awk '{print $14 + $15}' /proc/$PID/stat)
if [ -n "$M0" ]; then M1=$(scrape || true); fi
THR=$(awk '/^Threads/ {print $2}' /proc/$PID/status)
RSS=$(awk '/^VmRSS/ {print $2}' /proc/$PID/status)
cat out_*.txt | python3 -c "
import sys
ok = n = wrong = 0; t = 0.0; lat = []; procs = 0; errors = {}; first = []; rest = []
shared_lat = []; solo_lat = []; shared_k = $SHARED
for line in sys.stdin:
    f = line.split(); procs += 1; pidx = int(f[1])
    ok += int(f[2]); n += int(f[3]); t = max(t, float(f[4])); wrong += int(f[5])
    mine = [float(x) for x in f[6].split(',')]
    lat += mine; first.append(mine[0]); rest += mine[1:]
    if '$ROLE' == 'get' and shared_k > 0:
        (shared_lat if pidx <= shared_k else solo_lat).extend(mine)
    for e in (f[7].split(',') if len(f) > 7 and f[7] != '-' else []):
        code, count = e.split(':'); errors[code] = errors.get(code, 0) + int(count)
lat.sort(); rest.sort()
gib = ok * $SIZE / 2**30
cpu = ($CPU1 - $CPU0) / 100
if not lat:
    print('$ROLE procs=$PROCS: NO RESULT'); sys.exit()
pct = lambda xs, q: xs[min(len(xs) - 1, int(len(xs) * q))] * 1e3
print('$ROLE procs=%-2d %d/%d ok, %d wrong, %6.2f GiB/s, batch p50 %5.1f p99 %5.1f ms, '
      '(1st batch max %.1f, rest p99 %.1f), '
      'cpu %.2f s (%.2f s/GiB), threads $THR, rss %.0f MiB%s' % (
      $PROCS, ok, n, wrong, gib / t, pct(lat, .5), pct(lat, .99), max(first) * 1e3,
      (pct(rest, .99) if rest else 0),
      cpu, cpu / max(gib, 1e-9),
      $RSS / 1024, '' if procs == $PROCS else ', %d procs failed' % ($PROCS - procs))
      + (', errors ' + ' '.join('%s:%d' % e for e in sorted(errors.items())) if errors else ''))
if shared_lat and solo_lat:
    shared_lat.sort(); solo_lat.sort()
    print('  shared(1..%d): batch p50 %5.1f p99 %5.1f ms | solo(%d..%d): batch p50 %5.1f p99 %5.1f ms' % (
          shared_k, pct(shared_lat, .5), pct(shared_lat, .99),
          shared_k + 1, $PROCS, pct(solo_lat, .5), pct(solo_lat, .99)))
m0 = '$M0'.split(); m1 = '$M1'.split()
if len(m0) == 4 and len(m1) == 4:
    d = [float(b) - float(a) for a, b in zip(m0, m1)]
    cavg = (d[2] / d[3]) if d[3] > 0 else 0.0
    print('  metrics: ssd_read %.2f GiB, coalesced %.2f GiB, copy_avg %.0f us (%d batches)' % (
          d[0] / 2**30, d[1] / 2**30, cavg, int(d[3])))
"
