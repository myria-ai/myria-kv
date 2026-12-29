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

# Runs on a rig host: holds a PM QoS request of 0 us on /dev/cpu_dma_latency
# (no deep C-states) until stopped; the kernel drops it when the holder
# exits, so nothing is left changed. With intel_pstate/powersave and C6, a
# thread that idles between requests wakes slowly, and the slower side of a
# comparison idles more: run both sides with it and without it.
#   qos.sh start|stop
RIG=${RIG:-/tmp/rc2}
case "$1" in
  start)
    sudo -n python3 -c "
import os, struct, time
fd = os.open('/dev/cpu_dma_latency', os.O_WRONLY)
os.write(fd, struct.pack('i', 0))
time.sleep(4 * 3600)" > /dev/null 2>&1 < /dev/null &
    echo $! > "$RIG/qos.pid"
    sleep 1
    kill -0 "$(cat "$RIG/qos.pid")" 2>/dev/null && echo "  qos held" || echo "  qos FAILED"
    ;;
  stop)
    # The sudo process and its python child.
    [ -f "$RIG/qos.pid" ] && sudo -n pkill -P "$(cat "$RIG/qos.pid")" 2>/dev/null
    [ -f "$RIG/qos.pid" ] && sudo -n kill "$(cat "$RIG/qos.pid")" 2>/dev/null
    rm -f "$RIG/qos.pid"
    ;;
esac
