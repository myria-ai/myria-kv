// Unknown command-line flags of mooncake_master and mooncake_client: logged
// and left out instead of failing the start, so that a command line written
// for another version (a flag added later, or one since removed) still runs.
#pragma once

#include <gflags/gflags.h>

#include <string>
#include <string_view>
#include <vector>

namespace mooncake {

// Takes out of argv the flags no gflags flag of this binary is named after,
// with the value that follows one written as "--name value", and returns
// them as written. To call before gflags::ParseCommandLineFlags, which fails
// on them; nothing after "--" is looked at.
inline std::vector<std::string> DropUnknownFlags(int* argc, char** argv) {
    std::vector<std::string> dropped;
    int out = 1;
    int i = 1;
    for (; i < *argc; ++i) {
        const std::string_view arg = argv[i];
        if (arg == "--") break;
        if (arg.size() < 2 || arg[0] != '-') {
            argv[out++] = argv[i];  // not a flag
            continue;
        }
        const std::string_view body = arg.substr(arg[1] == '-' ? 2 : 1);
        const size_t eq = body.find('=');
        const std::string name(body.substr(0, eq));
        gflags::CommandLineFlagInfo info;
        bool known = gflags::GetCommandLineFlagInfo(name.c_str(), &info);
        bool negated = false;  // --noflag
        if (!known && eq == std::string_view::npos &&
            name.rfind("no", 0) == 0) {
            negated = known =
                gflags::GetCommandLineFlagInfo(name.substr(2).c_str(), &info) &&
                info.type == "bool";
        }
        if (known) {
            argv[out++] = argv[i];
            // "--name value": the value is the flag's.
            if (eq == std::string_view::npos && !negated &&
                info.type != "bool" && i + 1 < *argc) {
                argv[out++] = argv[++i];
            }
            continue;
        }
        std::string written(arg);
        // Not known, so not known to take a value either: a word after it
        // that is no flag is taken as its value (these binaries take no
        // arguments of their own).
        if (eq == std::string_view::npos && i + 1 < *argc &&
            argv[i + 1][0] != '-') {
            written += ' ';
            written += argv[++i];
        }
        dropped.push_back(std::move(written));
    }
    for (; i < *argc; ++i) argv[out++] = argv[i];
    *argc = out;
    argv[out] = nullptr;
    return dropped;
}

// The name of a flag as DropUnknownFlags returns it: "--name=1" -> "name".
inline std::string UnknownFlagName(std::string_view written) {
    written.remove_prefix(written.size() > 1 && written[1] == '-' ? 2 : 1);
    return std::string(written.substr(0, written.find_first_of("= ")));
}

}  // namespace mooncake
