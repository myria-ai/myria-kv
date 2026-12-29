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

# One mooncake cluster on one host for the multi-master test (master-router.md
# 7): an etcd of its own, a Simple HA pair of 1.x masters, and one 2.0 real
# client all in one process (memory engine and local engine with it). Its
# ports are apart from the pods' and the fault rig's; processes are killed
# by PID.
#   mm.sh etcd                          start the etcd (IP:23790)
#   mm.sh master <1|2>                  start master 1 (rpc 51761) or 2 (51771)
#   mm.sh client [<root ip> <root cid>]
#                                       start the real client in this host's
#                                       cluster (its etcd, CID, as 1.x); a
#                                       member of another root's table gives
#                                       that root. Dummy port 50362, /metrics
#                                       19481. It registers this cluster's
#                                       master on the root's etcd.
#   mm.sh registered                    the masters registered on this
#                                       host's etcd (when it is the root),
#                                       and the candidates waiting
#   mm.sh kill <master1|master2|client|etcd> [-9]
#   mm.sh leader                        the cluster's master_view
#   mm.sh stop                          everything, client first
# Environment: IP (this host's RoCE address), DEV (its RDMA device), CID
# (this cluster's id), RIG (binaries, default /tmp/myria-kv-rig), WORK (default
# /tmp/myria-kv-mm).
set -u
: "${IP:?}" "${DEV:?}" "${CID:?}"
RIG=${RIG:-/tmp/myria-kv-rig}
WORK=${WORK:-/tmp/myria-kv-mm}
export LD_LIBRARY_PATH=$RIG
mkdir -p "$WORK"

pid_of() { [ -s "$WORK/$1.pid" ] && cat "$WORK/$1.pid"; }
alive() { [ -n "$1" ] && kill -0 "$1" 2>/dev/null; }
stop_one() {  # stop_one <name> [signal]: by its PID, waits up to 30 s
  local p; p=$(pid_of "$1") || return 0
  alive "$p" || return 0
  kill "-${2:-TERM}" "$p"
  for _ in $(seq 120); do alive "$p" || return 0; sleep 0.25; done
  echo "  $1: still alive after 30 s, SIGKILL"; kill -9 "$p"
}
unlocked() { sudo prlimit --pid "$BASHPID" --memlock=unlimited:unlimited; exec "$@"; }
wait_log() {  # wait_log <file> <from line> <pattern> <seconds>
  for _ in $(seq $(($4 * 4))); do
    tail -n +"$2" "$1" 2>/dev/null | grep -qE "$3" && return 0; sleep 0.25
  done; return 1
}

case $1 in
  etcd)
    alive "$(pid_of etcd)" && { echo "  etcd already running"; exit 0; }
    ( "$RIG/etcd" --name mm --data-dir "$WORK/etcd" \
        --listen-client-urls "http://$IP:23790,http://127.0.0.1:23790" \
        --advertise-client-urls "http://$IP:23790" \
        --listen-peer-urls http://127.0.0.1:23791 \
        --initial-advertise-peer-urls http://127.0.0.1:23791 \
        --initial-cluster mm=http://127.0.0.1:23791 \
        > "$WORK/etcd.log" 2>&1 < /dev/null & echo $! > "$WORK/etcd.pid" )
    for _ in $(seq 40); do
      curl -s -m 1 http://127.0.0.1:23790/health | grep -q true && break; sleep 0.25
    done
    curl -s -m 1 http://127.0.0.1:23790/health | grep -q true &&
      echo "  etcd up at $IP:23790, pid $(pid_of etcd)" || echo "  etcd NOT UP" ;;
  master)
    i=$2; port=$((51761 + 10 * (i - 1))); name=master$i
    alive "$(pid_of $name)" && { echo "  $name already running"; exit 0; }
    from=$(( $(cat "$WORK/$name.log" 2>/dev/null | wc -l) + 1 ))
    ( "${MASTER_BIN:-$RIG/ha/mooncake/mooncake_master}" --rpc_address="$IP" --rpc_port=$port \
        --metrics_port=$((19310 + i)) --enable_ha=true --ha_backend_type=etcd \
        --ha_backend_connstring="$IP:23790" --etcd_endpoints="$IP:23790" \
        --cluster_id="$CID" --client_ttl=300 --enable_offload=true \
        --enable_http_metadata_server=false --enable_snapshot=false \
        --enable_snapshot_restore=false --simple_ha_wal_slots=1048576 \
        --simple_ha_replication_port=$((port + 1)) \
        >> "$WORK/$name.log" 2>&1 < /dev/null & echo $! > "$WORK/$name.pid" )
    if wait_log "$WORK/$name.log" "$from" "role=(leader|standby)|serving as leader|role candidate -> standby|-> standby" 30; then
      echo "  $name up ($IP:$port), $(tail -n +"$from" "$WORK/$name.log" | grep -oE "serving as leader|-> standby" | head -1), pid $(pid_of $name)"
    else
      echo "  $name: no role after 30 s"; tail -3 "$WORK/$name.log"
    fi ;;
  client)
    root=${2:-} root_cid=${3:-}
    alive "$(pid_of client)" && { echo "  client already running"; exit 1; }
    from=$(( $(cat "$WORK/client.log" 2>/dev/null | wc -l) + 1 ))
    ( unlocked "$RIG/mooncake_client_v2" \
        --master_server_address="etcd://$IP:23790" --cluster_id="$CID" \
        ${root:+--root_master_address="etcd://$root:23790" --root_cluster_id="$root_cid"} \
        --host="$IP:17881" --port=50362 --protocol=rdma --device_names="$DEV" \
        --global_segment_size="16 GB" --local_engine_path="$WORK/le" \
        --local_engine_capacity_gb=32 --offload_heartbeat_s=1 \
        --enable_http_server=true --http_port=19481 \
        >> "$WORK/client.log" 2>&1 < /dev/null & echo $! > "$WORK/client.pid" )
    if wait_log "$WORK/client.log" "$from" "real client: running|start failed" 60 &&
       tail -n +"$from" "$WORK/client.log" | grep -q "real client: running"; then
      wait_log "$WORK/client.log" "$from" "mounted," 60
      echo "  client up (cluster $CID, root ${root_cid:-itself}), pid $(pid_of client)"
    else
      echo "  client NOT UP"; tail -n +"$from" "$WORK/client.log" | grep -E "^[EF]2026|start failed" | cut -c1-300 | tail -4
    fi ;;
  kill)
    stop_one "$2" "${3:-TERM}" ;;
  leader)
    k=$(printf "mooncake-store/%s/master_view" "$CID" | base64 -w0)
    curl -s -m 2 -X POST http://127.0.0.1:23790/v3/kv/range -d "{\"key\":\"$k\"}" |
      grep -oE '"value":"[^"]+"' | cut -d'"' -f4 | base64 -d; echo ;;
  registered)
    for d in masters candidates; do
      echo "  $d:"
      p=$(printf "mooncake-store/%s/%s/" "$CID" "$d")
      e=$(printf "mooncake-store/%s/%s0" "$CID" "$d")
      curl -s -m 2 -X POST http://127.0.0.1:23790/v3/kv/range \
        -d "{\"key\":\"$(printf %s "$p" | base64 -w0)\",\"range_end\":\"$(printf %s "$e" | base64 -w0)\"}" |
        python3 -c 'import base64,json,sys
for kv in json.load(sys.stdin).get("kvs", []):
    print("   ", base64.b64decode(kv["key"]).decode().rsplit("/", 1)[1], base64.b64decode(kv["value"]).decode())'
    done ;;
  stop)
    stop_one client; stop_one master1; stop_one master2; stop_one etcd ;;
esac
