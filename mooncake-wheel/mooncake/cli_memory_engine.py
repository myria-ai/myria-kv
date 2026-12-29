#!/usr/bin/env python3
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
"""
Minimal CLI module for mooncake_memory_engine_v2.
"""

import os
import stat
import sys


def main():
    """Run the standalone mooncake_memory_engine_v2 binary."""
    package_dir = os.path.dirname(os.path.abspath(__file__))
    bin_path = os.path.join(package_dir, "mooncake_memory_engine_v2")
    if not os.path.exists(bin_path):
        sys.stderr.write(
            "Error: mooncake_memory_engine_v2 was not built into this wheel "
            "(requires Store 2.0 with liburing and Transfer Engine).\n"
        )
        return 1

    if not os.access(bin_path, os.X_OK):
        st = os.stat(bin_path)
        os.chmod(bin_path, st.st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)

    os.execv(bin_path, [bin_path] + sys.argv[1:])


if __name__ == "__main__":
    sys.exit(main())
