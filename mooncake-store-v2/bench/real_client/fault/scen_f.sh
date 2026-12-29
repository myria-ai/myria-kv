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

# Scenario F (README.md, real-client.md 9.8): a host drops off the network at
# once, as after a power cut, while another host reads its memory and its
# disk, and puts into its memory (writer.py: the Put lease). Two hosts: the
# reader host runs the master and instance 2, the owner host instances 1
# (values on its disk, and in its memory those not yet evicted, as in prod)
# and 3 (values in its memory only: 1's is full). On the
# owner host, iptables first drops the TCP of the owners' own ports (TE
# handshake, RPC, /metrics) and of their connections to the reader host's
# instance and master; then the owners are killed (-9): its queue pairs go, and RDMA packets to them are dropped
# unanswered, no RST and no FIN go out. 60 s later the rules go and the owner
# starts again, within the master's TTL (prod's, 300 s). The rules match only
# connections to or from these processes' ports (conntrack direction), so
# nothing else on the hosts is affected; they are also taken out by a
# systemd timer 150 s after they go in, should this script die.
# Run from a third host, with ssh to both:
#   READER_SSH="ssh user@192.0.2.10" OWNER_SSH="ssh user@192.0.2.11" \
#     READER_IP=198.51.100.10 OWNER_IP=198.51.100.11 \
#     scen_f.sh [keys on the owner's disk, 3000000]
# Environment: READER_IP, OWNER_IP (RoCE addresses), READER_DEV, OWNER_DEV
# (their RDMA devices), RIG (default /tmp/myria-kv-rig), WORK (default /tmp/myria-kv-fault),
# HTTP_BASE (default 19390), OUT (results here, default /tmp/scen_f), MODES,
# WAYS (as scen_e.sh). Instance 1's disk is filled once (fill.py, tag f1);
# 200000 values of tag m1 are put into instance 3's memory every run.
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
OUT=${OUT:-/tmp/scen_f}
KEYS=${1:-3000000}
MEM_KEYS=200000
DOWN=60
EMBED=1 PUSH=1  # the trap may run before the first run sets them

at() {  # at <ssh> <ip> <dev> <command>: in the rig's directory on that host
  $1 "cd $RIG/fault && export RIG=$RIG WORK=$WORK HTTP_BASE=$HTTP_BASE \
    MASTER=$READER_IP IP=$2 DEV=$3 EMBED=$EMBED PUSH=$PUSH \
    LD_LIBRARY_PATH=$RIG && $4"
}
owner() { at "$OWNER_SSH" "$OWNER_IP" "$OWNER_DEV" "$1"; }
reader() { at "$READER_SSH" "$READER_IP" "$READER_DEV" "$1"; }

ports() {  # ports <pid file>...: the TCP ports these processes listen on
  echo "for f in $*; do [ -s \$f ] && echo \$(cat \$f); done |
    while read p; do sudo ss -ltnpH | grep \"pid=\$p,\" | awk '{print \$4}' |
    sed 's/.*://'; done | sort -un | paste -sd,"
}

rules() {  # rules <I|D> <owner ports> <reader ports>
  local c="-m comment --comment scen_f -j DROP"
  echo "sudo iptables -$1 INPUT -p tcp -m multiport --dports $2 -m conntrack --ctdir ORIGINAL $c"
  echo "sudo iptables -$1 OUTPUT -p tcp -m multiport --sports $2 -m conntrack --ctdir REPLY $c"
  echo "sudo iptables -$1 OUTPUT -d $READER_IP -p tcp -m multiport --dports $3 -m conntrack --ctdir ORIGINAL $c"
  echo "sudo iptables -$1 INPUT -s $READER_IP -p tcp -m multiport --sports $3 -m conntrack --ctdir REPLY $c"
}

uncut() {  # the rules out, and the timer that would take them out
  owner "[ -s $WORK/uncut.sh ] && sh $WORK/uncut.sh 2>/dev/null; rm -f $WORK/uncut.sh
    sudo systemctl stop scen-f-uncut.timer 2>/dev/null; sudo systemctl reset-failed scen-f-uncut 2>/dev/null; true"
}
trap uncut EXIT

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
for form in ${MODES:-embed socket}; do
  for way in ${WAYS:-push pull}; do
    EMBED=0; [ "$form" = embed ] && EMBED=1
    PUSH=1; [ "$way" = pull ] && PUSH=0
    out=$OUT/f-$form-$way; rm -rf "$out"; mkdir -p "$out"
    r=$WORK/f-$form-$way
    echo "=== scenario F, memory engine: $form, reads: $way"
    owner "./rig.sh stop > /dev/null"; reader "./rig.sh stop > /dev/null"
    reader "./rig.sh master 300"
    reader "./rig.sh up 2 16 16"
    owner "KEEP_DISK=1 ./rig.sh up 1 16 64; ./rig.sh up 3 16 16"
    owner "[ -e $WORK/filled_i1 ] || { PREFER=$OWNER_IP:17778 python3 fill.py 50172 f1 $KEYS \
      16384 256 > $WORK/fill1.log 2>&1 && touch $WORK/filled_i1; tail -n1 $WORK/fill1.log; }"
    registered || continue
    owner "PREFER=$OWNER_IP:17780 python3 fill.py 50192 m1 $MEM_KEYS 16384 256 \
      > $WORK/fillm.log 2>&1; tail -n1 $WORK/fillm.log"
    op=$(owner "$(ports $WORK/i[13]/client.pid $WORK/i[13]/engine.pid)")
    rp="$(reader "$(ports "$WORK/i2/client.pid")"),51661"
    echo "  owner's ports $op; reader's $rp"
    rules I "$op" "$rp" | owner "cat > $WORK/cut.sh"
    rules D "$op" "$rp" | owner "cat > $WORK/uncut.sh"
    reader "rm -rf $r; mkdir -p $r
      python3 reader.py 50182 f1 $KEYS 16384 32 200 150 $r/disk.csv > $r/disk.log 2>&1 &
      python3 reader.py 50182 m1 $MEM_KEYS 16384 32 200 150 $r/memory.csv > $r/memory.log 2>&1 &
      PREFER=$OWNER_IP:17780 python3 writer.py 50182 w2 16384 32 200 150 $r/put.csv > $r/put.log 2>&1 &
      wait" &
    R=$!
    sleep 20
    t0=$(owner "sudo systemd-run -q --on-active=150 --unit=scen-f-uncut sh $WORK/uncut.sh &&
      sh $WORK/cut.sh && kill -9 \$(cat $WORK/i[13]/client.pid) \
        \$(cat $WORK/i[13]/engine.pid 2>/dev/null) && date +%s.%N")
    [ -n "$t0" ] || { echo "  cutting the owner off failed"; uncut; wait $R; continue; }
    echo "  owners cut off and killed at $t0"
    sleep "$DOWN"
    uncut
    if [ "$form" = embed ]; then owner "./rig.sh client 1 > /dev/null; ./rig.sh client 3 > /dev/null"
    else owner "KEEP_DISK=1 ./rig.sh up 1 16 64 > /dev/null; KEEP_DISK=1 ./rig.sh up 3 16 16 > /dev/null"; fi
    echo "  owner back after $(owner "date +%s.%N" | awk -v k="$t0" '{printf "%.1f", $1 - k}') s"
    wait $R
    for kind in memory disk put; do
      reader "cat $r/$kind.csv" > "$out/$kind.csv"
      echo "  reads of the owner's $kind:"
      summary "$out/$kind.csv" "$t0" | tee "$out/$kind.txt"
    done
    reader "curl -s localhost:$((HTTP_BASE + 2))/metrics" > "$out/metrics.txt"
    grep -E "^mooncake_remote_ssd_read_batches_total" "$out/metrics.txt" |
      sed 's/{client_mode="real",/ {/' | awk '$2 > 0 {print "  " $0}'
    reader "cat $WORK/i2/client.log" > "$out/reader.log"
    grep -E "is unreachable|answers again" "$out/reader.log" | cut -c1-200 | head -6 | sed 's/^/  /'
    grep -cE "is unreachable|answers again" "$out/reader.log" | sed 's/^/  breaker log lines: /'
  done
done
owner "./rig.sh stop > /dev/null"; reader "./rig.sh stop > /dev/null"
