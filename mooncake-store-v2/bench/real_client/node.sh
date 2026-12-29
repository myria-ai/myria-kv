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

# Runs on a rig host: starts one node of the 1.x / 2.0 comparison, in the
# rig directory (binaries, libraries and the 1.x Python module; README.md).
#   node.sh <v1|v2e|v2s> <master|node> <ip> <rdma device> <master ip> <memory GiB>
# v2e: 2.0 with the memory engine in the real client's process (what goes
# to prod first); v2s: in a process of its own. The master, when asked for,
# is the 1.x master in every case. Environment:
#   RIG   the rig directory (default /tmp/rc2)
#   DISK  where the SSD tier lives (default $RIG); offload is always on
#   PUSH  1|0. 2.0: --remote_push. 1.x: MOONCAKE_OFFLOAD_PIPELINED_REMOTE_READ
#         (the reader side; prod runs it off, so 0 is the prod setting)
#   V1_THREADS  1.x --threads (default 80, as prod)
#   HTTP_PORT   /metrics and /health, both kinds (default 9390, as prod)
#   READ_COALESCE  2.0: --read_coalesce (off|observe|on; default flag)
#   V1_MEMCPY   1: 1.x copies local replicas (MC_STORE_MEMCPY=1); unset, it
#               reads them by RDMA through the NIC, its default with RDMA
# Prints the segment name (also left in segment.txt), for preferred_segments.
set -u
RIG=${RIG:-/tmp/rc2}
cd "$RIG" || exit 1
export LD_LIBRARY_PATH=$RIG
KIND=$1; ROLE=$2; IP=$3; DEV=$4; MIP=$5; MEM=$6
PUSH=${PUSH:-0}
DISK=${DISK:-$RIG}
rm -rf "$DISK/le" "$DISK/v1disk" sock ./*.log segment.txt
if [ "$ROLE" = master ]; then
  ( ./mooncake_master --rpc_port=51661 --rpc_address="$IP" --metrics_port=19213 \
      --enable_http_metadata_server=false --client_ttl=30 --enable_offload=true \
      > master.log 2>&1 < /dev/null & echo $! > master.pid )
  sleep 2
fi
if [ "$KIND" = v2e ] || [ "$KIND" = v2s ]; then
  if [ "$KIND" = v2s ]; then
    ( ./mooncake_memory_engine_v2 --size_gb="$MEM" --protocol=rdma --device_names="$DEV" \
        --host="$IP" --socket="$RIG/sock" --grace_ms=300 > engine.log 2>&1 < /dev/null &
      echo $! > engine.pid )
    MEMORY=(--memory_engine_socket="$RIG/sock")
  else
    MEMORY=(--global_segment_size="$MEM GB")
  fi
  P=true; [ "$PUSH" = 0 ] && P=false
  COALESCE=()
  [ -n "${READ_COALESCE:-}" ] && COALESCE+=(--read_coalesce="$READ_COALESCE")
  ( ./mooncake_client_v2 --master_server_address="$MIP:51661" --host="$IP:17777" \
      --port=50162 --protocol=rdma --device_names="$DEV" "${MEMORY[@]}" \
      --local_engine_path="$DISK/le" --local_engine_capacity_gb=64 \
      --offload_heartbeat_s=1 --remote_push=$P "${COALESCE[@]}" \
      --enable_http_server=true --http_port="${HTTP_PORT:-9390}" > client.log 2>&1 < /dev/null &
    echo $! > client.pid )
  for _ in $(seq 160); do grep -q "mounted," client.log && break; sleep 0.25; done
  # The segment is named after --host (the log line gives its id).
  grep -q "mounted," client.log && echo "$IP:17777" > segment.txt
else
  mkdir -p "$DISK/v1disk"
  PIPE=false; [ "$PUSH" = 1 ] && PIPE=true
  # Set only when asked: MC_STORE_MEMCPY="" would read as on.
  MEMCPY=(); [ -n "${V1_MEMCPY:-}" ] && MEMCPY=(MC_STORE_MEMCPY="$V1_MEMCPY")
  # Production-like 1.x baseline settings: RPC and blocking I/O
  # pools of 80, offload I/O 64, copy 8, pipelined local SSD reads on. The
  # rest are the defaults. MOONCAKE_MEMCPY_THREADS is occasionally set in
  # legacy deployments but read by nothing.
  ( env MOONCAKE_OFFLOAD_FILE_STORAGE_PATH="$DISK/v1disk" \
        MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES=$((64 << 30)) \
        MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS=1 \
        MOONCAKE_BLOCK_IO_THREADS=80 MOONCAKE_OFFLOAD_IO_THREADS=64 \
        MOONCAKE_OFFLOAD_COPY_THREADS=8 \
        MOONCAKE_OFFLOAD_PIPELINED_LOCAL_READ=true \
        MOONCAKE_OFFLOAD_PIPELINED_REMOTE_READ=$PIPE "${MEMCPY[@]}" \
      ./mooncake_client_v1 --master_server_address="$MIP:51661" --host="$IP" \
      --metadata_server=P2PHANDSHAKE --port=50162 --protocol=rdma --device_names="$DEV" \
      --global_segment_size="${MEM} GB" --local_buffer_size="1 GB" \
      --threads="${V1_THREADS:-80}" --enable_offload=true \
      --enable_http_server=true --http_port="${HTTP_PORT:-9390}" \
      > client.log 2>&1 < /dev/null & echo $! > client.pid )
  for _ in $(seq 200); do grep -q "Starting real client service" client.log && break; sleep 0.25; done
  # The segment is named after the TE endpoint.
  PORT=$(sed -n 's/^.*Successfully created client on port \([0-9]*\).*$/\1/p' client.log | head -1)
  [ -n "$PORT" ] && echo "$IP:$PORT" > segment.txt
fi
if [ -s segment.txt ]; then
  echo "  $KIND $ROLE $IP up, segment $(cat segment.txt)"
else
  echo "  $KIND $ROLE $IP: NOT UP"; tail -5 client.log
fi
