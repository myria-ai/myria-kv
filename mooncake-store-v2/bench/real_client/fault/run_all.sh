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

# Every fault scenario, each in both forms of the memory engine (MODES,
# default "embed socket"; README.md). About 1.5 hours on a typical test host, the first
# time 3 minutes more to fill the disks.
#   run_all.sh > /tmp/myria-kv-fault/run_all.out 2>&1
set -u
cd "$(dirname "$0")"
./scen_a.sh 4 96 400
./scen_b.sh 8
./scen_c.sh 3000000
./scen_d.sh
./scen_e.sh 3000000
