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

# Runs on a rig host: stops what node.sh started, by PID (pkill -f would
# match the ssh shell running this).
RIG=${RIG:-/tmp/rc2}
cd "$RIG" || exit 1
for f in engine client; do [ -f $f.pid ] && kill -TERM "$(cat $f.pid)" 2>/dev/null; done
sleep 3
[ -f master.pid ] && kill -TERM "$(cat master.pid)" 2>/dev/null
sleep 1
for f in engine client master; do
  [ -f $f.pid ] && kill -KILL "$(cat $f.pid)" 2>/dev/null
  rm -f $f.pid
done
ps -eo pid,args | grep -E "mooncake_(client|memory_engine|master)" | grep -v grep || echo "  clean"
