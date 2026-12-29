#include "offload_rpc_server.h"

#include <glog/logging.h>

namespace mooncake {

tl::expected<BoundOffloadRpcServer, ErrorCode> StartOffloadRpcServer(
    const std::vector<uint16_t>& candidates,
    const std::function<void(coro_rpc::coro_rpc_server&)>& register_handlers) {
    for (size_t i = 0; i < candidates.size(); ++i) {
        const uint16_t candidate = candidates[i];
        auto server = std::make_unique<coro_rpc::coro_rpc_server>(1, candidate,
                                                                  "0.0.0.0");
        register_handlers(*server);
        server->async_start();
        if (auto err = server->get_errc(); err) {
            LOG(WARNING) << "Offload RPC server cannot listen on port "
                         << candidate << ": " << err.message();
            continue;
        }
        BoundOffloadRpcServer bound;
        bound.port = server->port();
        bound.server = std::move(server);
        bound.candidate_index = i;
        return bound;
    }
    LOG(ERROR) << "Offload RPC server: none of " << candidates.size()
               << " candidate port(s) could be bound";
    return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
}

}  // namespace mooncake
