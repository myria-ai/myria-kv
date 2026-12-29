#pragma once

#include <ylt/coro_rpc/coro_rpc_server.hpp>

namespace mooncake {

class RealClient;

/**
 * Registers the RPC handlers mooncake_client serves to its dummy clients.
 *
 * coro_rpc runs a synchronous handler on the I/O thread its connection is
 * bound to, and every connection bound to that thread (other PP ranks'
 * requests, the dummies' pings) waits for it. The handlers that call the
 * master or move data synchronously -- exist, the zero-copy puts and
 * upserts, the gets other than batch_get_into, remove, the buffer and task
 * calls -- therefore run on a pool of their own
 * (MOONCAKE_DUMMY_RPC_THREADS threads, 32 by default): a slow master holds
 * up the requests that wait for it, not the ones beside them. They keep
 * their RPC ids, arguments and results, so dummy clients need no change.
 *
 * The handlers whose arguments are views into the request (the puts and
 * upserts that carry their values) and the cheap local ones (ping,
 * service_ready, the shm mapping calls, the hot cache) stay on the I/O
 * thread. batch_get_into already runs on the blocking I/O pool. In builds
 * with USE_ASCEND_DIRECT every handler stays on the I/O thread.
 */
void RegisterRealClientRpcService(coro_rpc::coro_rpc_server& server,
                                  RealClient& real_client);

}  // namespace mooncake
