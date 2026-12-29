#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <vector>

#include <ylt/coro_rpc/coro_rpc_server.hpp>
#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {

struct BoundOffloadRpcServer {
    std::unique_ptr<coro_rpc::coro_rpc_server> server;
    uint16_t port{0};
    // Index into the candidates of the port that bound.
    size_t candidate_index{0};
};

/**
 * Starts the SSD offload RPC server on the first candidate port that binds.
 * Candidate 0 lets the OS pick a port. `register_handlers` is called on each
 * server before it starts. The listener sets SO_REUSEADDR (coro_io), so a
 * port the previous process left with connections in TIME_WAIT binds again.
 * @return INTERNAL_ERROR when no candidate binds.
 */
tl::expected<BoundOffloadRpcServer, ErrorCode> StartOffloadRpcServer(
    const std::vector<uint16_t>& candidates,
    const std::function<void(coro_rpc::coro_rpc_server&)>& register_handlers);

}  // namespace mooncake
