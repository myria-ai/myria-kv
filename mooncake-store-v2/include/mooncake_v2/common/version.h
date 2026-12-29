// Copyright 2026 Myria AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// What a 2.0 binary was built from (as 1.x's version.h, commit 1878a6e9):
// --version, the startup log and mooncake_build_info. Set at configure time
// (CMakeLists.txt; src/common/version.cpp.in).
#pragma once

namespace mooncake::v2 {

// The wheel's version, e.g. "0.3.14".
const char* Version();
// The full commit, "-dirty" appended when tracked files were modified, or
// "unknown" without a git checkout (-DMOONCAKE_GIT_COMMIT=<sha> or the
// MOONCAKE_GIT_COMMIT environment variable then).
const char* GitCommit();
// "0.3.14 (git: abc1234def56)", as 1.x's MOONCAKE_DISPLAY_VERSION.
const char* DisplayVersion();

}  // namespace mooncake::v2
