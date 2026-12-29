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

# Fault scenarios on one host (README.md): the 1.x master and several 2.0
# instances, ports apart by index. An instance is a real client with its
# memory engine in its process (EMBED=1, the default: what goes to prod
# first) or in a process of its own (EMBED=0).
#   rig.sh master <client_ttl s>       start the master (wipes its log)
#   rig.sh up <i> <memory GiB> [disk GiB] [numa_nodes]
#                                      start instance i (wipes its disk tier
#                                      unless KEEP_DISK=1)
#   rig.sh client <i>                  start instance i's real client only,
#                                      keeping its disk tier (a restart)
#   rig.sh kill <i|master> [client|engine|all]   SIGTERM by PID, waits
#   rig.sh stop | sigstop [master|<i>] | sigcont [master|<i>]
# Instance i: dummy port 50162+10i, TE IP:17777+i, /metrics HTTP_BASE+i, files in
# $WORK/i<i>. Environment: BIN (the real client), EMBED, KEEP_DISK, MASTER
# (the master's address, default IP), HTTP_BASE (default 9390), PUSH (0: the real client
# pulls other hosts' disks), RIG (binaries, default /tmp/rc5), WORK
# (default /tmp/myria-kv-fault), IP (required), DEV, HB (offload heartbeat s, default 1).
set -u
RIG=${RIG:-/tmp/rc5}
WORK=${WORK:-/tmp/myria-kv-fault}
IP=${IP:?set IP to this host RDMA address}
DEV=${DEV:-mlx5_bond_0}
HB=${HB:-1}
MASTER=${MASTER:-$IP}            # the master's host (another host's too)
HTTP_BASE=${HTTP_BASE:-9390}     # /metrics of instance i: HTTP_BASE + i
BIN=${BIN:-$RIG/mooncake_client_v2}  # the real client
export LD_LIBRARY_PATH=$RIG
mkdir -p "$WORK"

pid_of() { [ -s "$1" ] && cat "$1"; }
alive() { [ -n "$1" ] && kill -0 "$1" 2>/dev/null; }
term() {  # term <pid file>: SIGTERM, wait up to 30 s
  local p; p=$(pid_of "$1") || return 0
  alive "$p" || return 0
  kill "$p"; kill -CONT "$p" 2>/dev/null  # a SIGSTOPped master too
  for _ in $(seq 120); do alive "$p" || return 0; sleep 0.25; done
  echo "  $1: still alive after 30 s, SIGKILL"; kill -9 "$p"
}

# prod runs as root; here the memlock limit (64 GiB) would fail the RDMA
# registration of a large buffer. Lifted for the shell that then becomes
# the process.
unlocked() { sudo prlimit --pid "$BASHPID" --memlock=unlimited:unlimited; exec "$@"; }

start_client() {  # start_client <i>
  local i=$1 d=$WORK/i$1
  if alive "$(pid_of "$d/client.pid")"; then
    echo "  i$i client already running, pid $(cat "$d/client.pid")"; return 1
  fi
  # The log is appended to: look past the previous process's lines.
  local from=$(( $(cat "$d/client.log" 2>/dev/null | wc -l) + 1 ))
  local memory=(--memory_engine_socket="$d/sock")
  if [ "$(cat "$d/form")" = embed ]; then
    memory=(--global_segment_size="$(cat "$d/memory_gb") GB")
    [ -s "$d/numa" ] && memory+=(--numa_nodes="$(cat "$d/numa")")
  fi
  ( unlocked "$BIN" --master_server_address="$MASTER:51661" \
      --host="$IP:$((17777 + i))" --port=$((50162 + 10 * i)) \
      --protocol=rdma --device_names="$DEV" "${memory[@]}" \
      --local_engine_path="$d/le" \
      --local_engine_capacity_gb="$(cat "$d/disk_gb")" \
      --offload_heartbeat_s="$HB" --remote_push="$([ "${PUSH:-1}" = 0 ] && echo false || echo true)" \
      --enable_http_server=true --http_port=$((HTTP_BASE + i)) \
      >> "$d/client.log" 2>&1 < /dev/null & echo $! > "$d/client.pid" )
  for _ in $(seq 240); do
    tail -n +"$from" "$d/client.log" 2>/dev/null | grep -q "real client: running" && break
    sleep 0.25
  done
  if tail -n +"$from" "$d/client.log" | grep -q "real client: running"; then
    echo "  i$i client up, pid $(cat "$d/client.pid")"
  else
    echo "  i$i client NOT UP"; tail -5 "$d/client.log"
  fi
}

case $1 in
  master)
    term "$WORK/master.pid"
    ( "$RIG/mooncake_master" --rpc_port=51661 --rpc_address="$IP" \
        --metrics_port=19213 --enable_http_metadata_server=false \
        --client_ttl="$2" --enable_offload=true \
        > "$WORK/master.log" 2>&1 < /dev/null & echo $! > "$WORK/master.pid" )
    sleep 2; echo "  master up, client_ttl $2, pid $(cat "$WORK/master.pid")" ;;
  up)
    i=$2; d=$WORK/i$i
    term "$d/client.pid"; term "$d/engine.pid"
    if [ "${KEEP_DISK:-0}" = 1 ] && [ -d "$d/le" ]; then
      find "$d" -mindepth 1 -maxdepth 1 ! -name le -exec rm -rf {} +
    else
      rm -rf "$d" "$WORK/filled_i$i"  # scen_c.sh's mark
    fi
    mkdir -p "$d"; echo "${4:-16}" > "$d/disk_gb"; echo "$3" > "$d/memory_gb"
    echo "${5:-}" > "$d/numa"
    if [ "${EMBED:-1}" = 1 ]; then
      echo embed > "$d/form"
    else
      echo socket > "$d/form"
      NUMA=(); [ -n "${5:-}" ] && NUMA=(--numa_nodes="$5")
      ( unlocked "$RIG/mooncake_memory_engine_v2" --size_gb="$3" --protocol=rdma \
          --device_names="$DEV" --host="$IP" --socket="$d/sock" --grace_ms=300 \
          "${NUMA[@]}" > "$d/engine.log" 2>&1 < /dev/null & echo $! > "$d/engine.pid" )
    fi
    start_client "$i"
    for _ in $(seq 240); do grep -q "mounted," "$d/client.log" && break; sleep 0.25; done
    grep -q "mounted," "$d/client.log" && echo "  i$i ($(cat "$d/form")) segment $IP:$((17777 + i))" ;;
  client)
    start_client "$2" ;;
  kill)
    if [ "$2" = master ]; then term "$WORK/master.pid"; exit; fi
    d=$WORK/i$2
    case ${3:-all} in
      client) term "$d/client.pid" ;;
      engine) term "$d/engine.pid" ;;
      all) term "$d/client.pid"; term "$d/engine.pid" ;;
    esac ;;
  sigstop|sigcont)  # rig.sh sigstop|sigcont [master|<i>]
    f=$WORK/master.pid; [ "${2:-master}" != master ] && f=$WORK/i$2/client.pid
    if [ "$1" = sigstop ]; then kill -s STOP "$(cat "$f")"; else kill -s CONT "$(cat "$f")"; fi ;;
  stop)
    for d in "$WORK"/i*; do
      [ -d "$d" ] && { term "$d/client.pid"; term "$d/engine.pid"; }
    done
    term "$WORK/master.pid" ;;
esac
