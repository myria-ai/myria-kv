#!/usr/bin/env bash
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

# Simple HA failover smoke (process level, manual; not part of ctest).
#
# Starts two masters with an existing-HA configuration (--enable_ha, which
# runs Simple HA by default; they find each other through etcd) on a local
# etcd, writes keys on the elected leader with
# simple_ha_failover_smoke_driver, SIGKILLs the leader and checks that the
# survivor promotes, restores the replicated records and serves them (see the
# driver for the individual checks). Exits with the driver status.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../../.." && pwd)"
BUILD_DIR="${BUILD_DIR:-$ROOT_DIR/build}"
MASTER="${MASTER:-$BUILD_DIR/mooncake-store/src/mooncake_master}"
DRIVER="${DRIVER:-$BUILD_DIR/mooncake-store/tests/simple_ha_failover_smoke_driver}"
LOG_DIR="${LOG_DIR:-/tmp/mooncake-simple-ha-failover-smoke-$(date +%s)}"
ETCD_ENDPOINT="${ETCD_ENDPOINT:-http://127.0.0.1:2379}"
PRESENCE_WAIT_MS="${PRESENCE_WAIT_MS:-}"
CLUSTER_ID="${CLUSTER_ID:-simple_ha_failover_smoke_$$}"
NUM_KEYS="${NUM_KEYS:-50}"
PORT_A="${PORT_A:-19014}"
PORT_B="${PORT_B:-19016}"
METRICS_PORT_A="${METRICS_PORT_A:-19103}"
METRICS_PORT_B="${METRICS_PORT_B:-19104}"
# Simple HA replication ports (peer probe, checkpoint, WAL pull). Unset, each
# master uses its RPC port + 1, so the default RPC ports are not adjacent.
REPL_PORT_A="${REPL_PORT_A:-}"
REPL_PORT_B="${REPL_PORT_B:-}"
# Time for the standby to pull the WAL tail before the leader is killed.
TAIL_SYNC_SEC="${TAIL_SYNC_SEC:-3}"
SKIP_BUILD="${SKIP_BUILD:-0}"
# Design note 08: build with at most nproc/2 jobs.
JOBS="${JOBS:-$(( $(nproc) > 1 ? $(nproc) / 2 : 1 ))}"

usage() {
    cat <<EOF
Usage:
  $0

Requires a build directory configured with -DBUILD_UNIT_TESTS=ON and
-DSTORE_USE_ETCD=ON, and a reachable etcd. mooncake_master and the driver are
built first unless SKIP_BUILD=1.

Environment (defaults in parentheses):
  BUILD_DIR       build directory ($ROOT_DIR/build)
  MASTER, DRIVER  binaries (taken from BUILD_DIR)
  ETCD_ENDPOINT   etcd endpoint (http://127.0.0.1:2379)
  PRESENCE_WAIT_MS  presence wait cap (unset: the master default, 5000)
  NUM_KEYS        keys written before the failover (50)
  PORT_A, PORT_B  master RPC ports (19014, 19016)
  METRICS_PORT_A, METRICS_PORT_B  master metrics ports (19103, 19104)
  REPL_PORT_A, REPL_PORT_B  Simple HA replication ports (unset: RPC port + 1)
  TAIL_SYNC_SEC   wait before killing the leader (3)
  LOG_DIR         logs (/tmp/mooncake-simple-ha-failover-smoke-<time>)
  JOBS            build jobs (nproc / 2)
EOF
}

case "${1:-}" in
    -h | --help)
        usage
        exit 0
        ;;
    "") ;;
    *)
        usage >&2
        exit 2
        ;;
esac

if [[ "$SKIP_BUILD" != 1 ]]; then
    if ! grep -q "^STORE_USE_ETCD:BOOL=ON\$" "$BUILD_DIR/CMakeCache.txt" \
        2>/dev/null; then
        echo "error: $BUILD_DIR is not configured with -DSTORE_USE_ETCD=ON" >&2
        exit 1
    fi
    cmake --build "$BUILD_DIR" -j "$JOBS" \
        --target mooncake_master simple_ha_failover_smoke_driver
fi
if ! curl -fsS -m 3 "$ETCD_ENDPOINT/health" >/dev/null; then
    echo "error: etcd is not reachable at $ETCD_ENDPOINT" >&2
    exit 1
fi
mkdir -p "$LOG_DIR"
echo "logs: $LOG_DIR"

PIDS=()
cleanup() {
    for pid in "${PIDS[@]}"; do
        kill -9 "$pid" 2>/dev/null || true
    done
}
trap cleanup EXIT

# start_master <port> <metrics_port> <log> [<repl_port>]
start_master() {
    local args=()
    if [[ -n "${4:-}" ]]; then
        args+=(--simple_ha_replication_port="$4")
    fi
    if [[ -n "$PRESENCE_WAIT_MS" ]]; then
        args+=(--simple_ha_presence_max_wait_ms="$PRESENCE_WAIT_MS")
    fi
    # An existing-HA configuration; the Simple HA settings keep their
    # defaults.
    "$MASTER" --rpc_port="$1" --rpc_address=127.0.0.1 \
        --metrics_port="$2" --enable_ha=true \
        --ha_backend_type=etcd --etcd_endpoints="$ETCD_ENDPOINT" \
        "${args[@]}" --cluster_id="$CLUSTER_ID" \
        --default_kv_lease_ttl=10000 --client_ttl=10 --logtostderr \
        >"$3" 2>&1 &
    PIDS+=("$!")
    # Not a job: killing the leader must not print a job status line.
    disown "$!"
}

# admin_role <metrics_port>: "<role>/<ready|not-ready>" from /health, or
# "unreachable".
admin_role() {
    curl -fsS -m 2 "http://127.0.0.1:$1/health" 2>/dev/null |
        python3 -I -c 'import json, sys
h = json.load(sys.stdin)
print(h["role"] + "/" + ("ready" if h["service_ready"] else "not-ready"))' \
            2>/dev/null || echo unreachable
}

# wait_for_admin_role <metrics_port> <expected> <seconds>
# metric <metrics_port> <name>: value of an unlabeled metric, or "missing".
metric() {
    curl -fsS -m 2 "http://127.0.0.1:$1/metrics" 2>/dev/null |
        awk -v name="$2" '$1 == name { print $2; found = 1; exit }
            END { if (!found) print "missing" }'
}

# check_metric <metrics_port> <name> <expected>: records a mismatch.
check_metric() {
    local value
    value=$(metric "$1" "$2")
    if [[ "$value" != "$3" ]]; then
        echo "error: $2 on :$1 is $value, expected $3" >&2
        metrics_ok=0
    fi
}

# wait_metric <metrics_port> <name> <expected> <seconds>: waits for a value,
# then records a mismatch like check_metric.
wait_metric() {
    local deadline=$((SECONDS + $4))
    while ((SECONDS < deadline)); do
        [[ "$(metric "$1" "$2")" == "$3" ]] && return 0
        sleep 0.2
    done
    check_metric "$1" "$2" "$3"
}

wait_for_admin_role() {
    local deadline=$((SECONDS + $3))
    while ((SECONDS < deadline)); do
        [[ "$(admin_role "$1")" == "$2" ]] && return 0
        sleep 0.2
    done
    return 1
}

dump_logs() {
    for log in "$LOG_DIR"/master_*.log; do
        echo "--- tail $log"
        tail -n 20 "$log"
    done
}

# wait_for_log <pattern> <seconds> <log>...
wait_for_log() {
    local pattern="$1" deadline=$((SECONDS + $2))
    shift 2
    while ((SECONDS < deadline)); do
        for log in "$@"; do
            if grep -q "$pattern" "$log" 2>/dev/null; then
                echo "$log"
                return 0
            fi
        done
        sleep 0.1
    done
    return 1
}

LOG_A="$LOG_DIR/master_a.log"
LOG_B="$LOG_DIR/master_b.log"
start_master "$PORT_A" "$METRICS_PORT_A" "$LOG_A" "$REPL_PORT_A"
start_master "$PORT_B" "$METRICS_PORT_B" "$LOG_B" "$REPL_PORT_B"

if ! leader_log=$(wait_for_log 'simple_ha: serving as leader' 10 \
    "$LOG_A" "$LOG_B"); then
    echo "error: no leader elected" >&2
    dump_logs
    exit 1
fi
if [[ "$leader_log" == "$LOG_A" ]]; then
    LEADER_PID="${PIDS[0]}"
    LEADER="127.0.0.1:$PORT_A"
    SURVIVOR="127.0.0.1:$PORT_B"
    SURVIVOR_LOG="$LOG_B"
    LEADER_METRICS="$METRICS_PORT_A"
    SURVIVOR_METRICS="$METRICS_PORT_B"
else
    LEADER_PID="${PIDS[1]}"
    LEADER="127.0.0.1:$PORT_B"
    SURVIVOR="127.0.0.1:$PORT_A"
    SURVIVOR_LOG="$LOG_A"
    LEADER_METRICS="$METRICS_PORT_B"
    SURVIVOR_METRICS="$METRICS_PORT_A"
fi
echo "leader=$LEADER survivor=$SURVIVOR"
if ! wait_for_log 'simple_ha: following leader' 10 "$SURVIVOR_LOG" \
    >/dev/null; then
    echo "error: survivor does not follow the leader" >&2
    dump_logs
    exit 1
fi
# The admin plane serves on the leader only.
admin_ok=1
wait_for_admin_role "$LEADER_METRICS" leader/ready 10 || admin_ok=0
wait_for_admin_role "$SURVIVOR_METRICS" standby/not-ready 10 || admin_ok=0
echo "ADMIN_BEFORE leader=$(admin_role "$LEADER_METRICS")" \
    "standby=$(admin_role "$SURVIVOR_METRICS")"
# Simple HA metrics: the leader serves, the standby follows it.
metrics_ok=1
check_metric "$LEADER_METRICS" simple_ha_role 2
check_metric "$LEADER_METRICS" simple_ha_ready 1
check_metric "$SURVIVOR_METRICS" simple_ha_role 0
check_metric "$SURVIVOR_METRICS" simple_ha_ready 0
# The first BeginCheckpoint can reach the leader before its WAL is open and
# is then retried after the 1s sync backoff.
wait_metric "$SURVIVOR_METRICS" simple_ha_checkpoint_syncs_total 1 10
echo "METRICS_BEFORE leader_role=$(metric "$LEADER_METRICS" simple_ha_role)" \
    "standby_role=$(metric "$SURVIVOR_METRICS" simple_ha_role)" \
    "standby_syncs=$(metric "$SURVIVOR_METRICS" simple_ha_checkpoint_syncs_total)"

DRIVER_LOG="$LOG_DIR/driver.log"
"$DRIVER" "$LEADER" "$SURVIVOR" "$NUM_KEYS" >"$DRIVER_LOG" \
    2>"$LOG_DIR/driver.err" &
DRIVER_PID=$!
if ! wait_for_log '^WROTE' 30 "$DRIVER_LOG" >/dev/null; then
    echo "error: driver did not finish writing" >&2
    cat "$DRIVER_LOG"
    dump_logs
    exit 1
fi
sleep "$TAIL_SYNC_SEC"
# The standby has applied the leader's whole WAL.
LEADER_LAST_SEQ=$(metric "$LEADER_METRICS" simple_ha_wal_last_seq)
check_metric "$SURVIVOR_METRICS" simple_ha_applied_seq "$LEADER_LAST_SEQ"
check_metric "$LEADER_METRICS" simple_ha_peer_applied_seq "$LEADER_LAST_SEQ"
check_metric "$SURVIVOR_METRICS" simple_ha_replication_lag_entries 0
echo "METRICS_SYNCED leader_last_seq=$LEADER_LAST_SEQ" \
    "standby_applied=$(metric "$SURVIVOR_METRICS" simple_ha_applied_seq)"
echo "killing leader pid=$LEADER_PID"
kill -9 "$LEADER_PID"

driver_status=0
wait "$DRIVER_PID" || driver_status=$?
cat "$DRIVER_LOG"
echo "--- survivor Simple HA log"
grep -E 'simple_ha: (promotion decision|promotion restore|serving as leader|discarded|promoting in mixed|checkpoint merge completed)' \
    "$SURVIVOR_LOG" || true
wait_for_admin_role "$SURVIVOR_METRICS" leader/ready 10 || admin_ok=0
echo "ADMIN_AFTER survivor=$(admin_role "$SURVIVOR_METRICS")"
if ((admin_ok == 0)); then
    echo "error: admin plane role did not follow the Simple HA role" >&2
    ((driver_status == 0)) && driver_status=1
fi
# The survivor promoted once; with the leader killed, it failed open.
check_metric "$SURVIVOR_METRICS" simple_ha_role 2
check_metric "$SURVIVOR_METRICS" simple_ha_ready 1
check_metric "$SURVIVOR_METRICS" simple_ha_promotions_total 1
check_metric "$SURVIVOR_METRICS" simple_ha_restore_dropped_objects_total 0
check_metric "$SURVIVOR_METRICS" simple_ha_peer_probe_stuck 0
echo "METRICS_AFTER survivor_role=$(metric "$SURVIVOR_METRICS" simple_ha_role)" \
    "promotions=$(metric "$SURVIVOR_METRICS" simple_ha_promotions_total)" \
    "degraded=$(metric "$SURVIVOR_METRICS" simple_ha_degraded)" \
    "fail_open=$(metric "$SURVIVOR_METRICS" simple_ha_fail_open_promotions_total)"
if ((metrics_ok == 0)); then
    echo "error: Simple HA metrics did not follow the failover" >&2
    ((driver_status == 0)) && driver_status=1
fi
if ((driver_status != 0)); then
    dump_logs
fi
exit "$driver_status"
