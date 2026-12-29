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

# Scenario G (README.md, real-client.md 9.8): the owner host's RoCE interface
# goes down for DOWN seconds (default 60) while another host reads its memory
# and its disk. Unlike F, the owner's processes live on: its queue pairs and
# connections are still there when the interface comes back. Same rig as F
# (scen_f.sh): the reader host runs the master and instance 2, the owner host
# instances 1 (values on its disk) and 3 (values in its memory).
#
# Downing NIC (default roce, a VLAN on the RoCE bond) cuts every service of
# the owner host that uses it, not only these. Before it goes down, a
# systemd timer is set to bring it back after DOWN seconds, independent of
# ssh, together with the static routes networkd had put on it (the kernel
# drops them with the link); the script checks the link, the routes, the
# RoCE GID and a ping afterwards, and brings it back itself if the timer did
# not. ssh must not go over NIC.
#   READER_SSH="ssh user@192.0.2.10" OWNER_SSH="ssh user@192.0.2.11" \
#     READER_IP=198.51.100.10 OWNER_IP=198.51.100.11 \
#     scen_g.sh [keys on the owner's disk, 3000000]
# Environment: as scen_f.sh, and NIC (default roce), DOWN (default 60),
# MODES (default embed), WAYS (default "push pull").
set -u
cd "$(dirname "$0")"
: "${READER_SSH:?}" "${OWNER_SSH:?}"
READER_IP=${READER_IP:?set READER_IP to reader RDMA address}
OWNER_IP=${OWNER_IP:?set OWNER_IP to owner RDMA address}
READER_DEV=${READER_DEV:-mlx5_0}
OWNER_DEV=${OWNER_DEV:-mlx5_0}
RIG=${RIG:-/tmp/myria-kv-rig}
WORK=${WORK:-/tmp/myria-kv-fault}
HTTP_BASE=${HTTP_BASE:-19390}
OUT=${OUT:-/tmp/scen_g}
NIC=${NIC:-roce}
DOWN=${DOWN:-60}
KEYS=${1:-3000000}
MEM_KEYS=200000
EMBED=1 PUSH=1

at() {  # at <ssh> <ip> <dev> <command>: in the rig's directory on that host
  $1 "cd $RIG/fault && export RIG=$RIG WORK=$WORK HTTP_BASE=$HTTP_BASE \
    MASTER=$READER_IP IP=$2 DEV=$3 EMBED=$EMBED PUSH=$PUSH \
    LD_LIBRARY_PATH=$RIG && $4"
}
owner() { at "$OWNER_SSH" "$OWNER_IP" "$OWNER_DEV" "$1"; }
reader() { at "$READER_SSH" "$READER_IP" "$READER_DEV" "$1"; }

# The interface back up, its static routes again, on the owner host: run by
# the timer as root, and by this script.
owner "{ echo 'ip link set $NIC up'
         echo 'for i in \$(seq 30); do ip -br link show $NIC | grep -qw UP && break; sleep 1; done'
         ip route show dev $NIC proto static | sed 's/^/ip route replace /; s/\$/ dev $NIC proto static/'
       } > $WORK/nic_up.sh; cat $WORK/nic_up.sh | sed 's/^/  nic_up.sh: /'"

nic_up() {  # the interface up (the timer's job, unless it did not), checked
  owner "ip -br link show $NIC | grep -qw UP || { echo '  $NIC still down: bringing it up'; sudo sh $WORK/nic_up.sh; }
    sudo systemctl stop scen-g-up.timer 2>/dev/null; sudo systemctl reset-failed scen-g-up 2>/dev/null
    for i in \$(seq 20); do ping -c1 -W1 -I $OWNER_IP $READER_IP > /dev/null 2>&1 && break; sleep 1; done
    echo \"  $NIC: \$(ip -br link show $NIC | awk '{print \$2}'), static routes \$(ip route show dev $NIC proto static | wc -l), \
GIDs on it \$(grep -lx $NIC /sys/class/infiniband/$OWNER_DEV/ports/1/gid_attrs/ndevs/* 2>/dev/null | wc -l), \
\$(rdma link show $OWNER_DEV/1 | grep -o 'state [A-Z]*'), ping \$(ping -c3 -W1 -I $OWNER_IP $READER_IP | grep -o '[0-9]*% packet loss')\"
    curl -s -m 3 -o /dev/null -w '  existing mc-client /health: %{http_code}\n' localhost:9390/health"
}
trap nic_up EXIT

registered() {  # registered: the owner's disk registered with the master
  owner "for _ in \$(seq 400); do grep -qE 'rescan finished|kept this disk' \
    $WORK/i1/client.log && exit 0; sleep 1; done; exit 1" ||
    { echo "  i1: disk not registered after 400 s"; return 1; }
}

summary() {  # summary <csv> <t0>
  awk -F, -v k="$2" -v d="$DOWN" '
    { t = $1 - k; w = t < 0 ? "before" : t < d ? "down" : "back"
      n[w]++; ok[w] += $4; keys[w] += $5; if ($3 > m[w]) m[w] = $3
      if ($3 > 0.1) { slow[w]++; s[w] = s[w] sprintf(" %+.1f:%.2f", t, $3) } }
    END { split("before down back", ws, " ")
      for (i = 1; i <= 3; i++) { w = ws[i]
        printf "  %-6s %4d calls, %3.0f%% of keys read, max %6.2f s, %d over 100 ms\n", w, n[w],
               keys[w] ? 100 * ok[w] / keys[w] : 0, m[w], slow[w]
        if (slow[w]) { x = s[w]; if (length(x) > 400) x = substr(x, 1, 400) " ..."
                       print "         (at s:took s)" x } } }' "$1"
}

mkdir -p "$OUT"
for form in ${MODES:-embed}; do
  for way in ${WAYS:-push pull}; do
    EMBED=0; [ "$form" = embed ] && EMBED=1
    PUSH=1; [ "$way" = pull ] && PUSH=0
    out=$OUT/g-$form-$way; rm -rf "$out"; mkdir -p "$out"
    r=$WORK/g-$form-$way
    echo "=== scenario G, memory engine: $form, reads: $way"
    owner "./rig.sh stop > /dev/null"; reader "./rig.sh stop > /dev/null"
    reader "./rig.sh master 300"
    reader "./rig.sh up 2 16 16"
    owner "KEEP_DISK=1 ./rig.sh up 1 16 64; ./rig.sh up 3 16 16"
    owner "[ -e $WORK/filled_i1 ] || { PREFER=$OWNER_IP:17778 python3 fill.py 50172 f1 $KEYS \
      16384 256 > $WORK/fill1.log 2>&1 && touch $WORK/filled_i1; tail -n1 $WORK/fill1.log; }"
    registered || continue
    owner "PREFER=$OWNER_IP:17780 python3 fill.py 50192 m1 $MEM_KEYS 16384 256 \
      > $WORK/fillm.log 2>&1; tail -n1 $WORK/fillm.log"
    owner "for i in 1 3; do wc -l < $WORK/i\$i/client.log > $WORK/i\$i/from; done"
    reader "rm -rf $r; mkdir -p $r
      python3 reader.py 50182 f1 $KEYS 16384 32 200 150 $r/disk.csv > $r/disk.log 2>&1 &
      python3 reader.py 50182 m1 $MEM_KEYS 16384 32 200 150 $r/memory.csv > $r/memory.log 2>&1 &
      wait" &
    R=$!
    sleep 20
    t0=$(owner "sudo systemd-run -q --on-active=$DOWN --unit=scen-g-up sh $WORK/nic_up.sh &&
      sudo ip link set $NIC down && date +%s.%N")
    [ -n "$t0" ] || { echo "  taking $NIC down failed"; nic_up; wait $R; continue; }
    echo "  $NIC down at $t0"
    sleep "$((DOWN + 3))"
    nic_up
    echo "  $NIC checked $(owner "date +%s.%N" | awk -v k="$t0" '{printf "%.1f", $1 - k}') s after it went down"
    wait $R
    for kind in memory disk; do
      reader "cat $r/$kind.csv" > "$out/$kind.csv"
      echo "  reads of the owner's $kind:"
      summary "$out/$kind.csv" "$t0" | tee "$out/$kind.txt"
    done
    reader "curl -s localhost:$((HTTP_BASE + 2))/metrics" > "$out/metrics.txt"
    grep -E "^mooncake_remote_ssd_read_batches_total" "$out/metrics.txt" |
      sed 's/{client_mode="real",/ {/' | awk '$2 > 0 {print "  " $0}'
    reader "cat $WORK/i2/client.log" > "$out/reader.log"
    grep -E "is unreachable|answers again" "$out/reader.log" | cut -c1-200 | head -6 | sed 's/^/  /'
    for i in 1 3; do
      owner "tail -n +\$((\$(cat $WORK/i$i/from) + 1)) $WORK/i$i/client.log" > "$out/owner$i.log"
      echo "  owner i$i: $(grep -c '^W' "$out/owner$i.log") warnings, $(grep -c '^E' "$out/owner$i.log") errors since the readers started; alive: $(owner "kill -0 \$(cat $WORK/i$i/client.pid) 2>/dev/null && echo yes || echo no")"
    done
  done
done
owner "./rig.sh stop > /dev/null"; reader "./rig.sh stop > /dev/null"
