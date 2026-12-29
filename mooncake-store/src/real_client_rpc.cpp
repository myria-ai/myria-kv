#include "real_client_rpc.h"

#include <glog/logging.h>

#include <cstdint>
#include <memory>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>

#include <async_simple/coro/Lazy.h>
#include <ylt/coro_io/coro_io.hpp>
#include <ylt/coro_io/io_context_pool.hpp>
#include <ylt/util/utils.hpp>

#include "environ.h"
#include "real_client.h"

namespace mooncake {
namespace {

class DummyRpcContextPool : public coro_io::io_context_pool {
   public:
    using coro_io::io_context_pool::io_context_pool;
};

constexpr int64_t kDefaultDummyRpcThreads = 32;
constexpr int64_t kMaxDummyRpcThreads = 1024;

unsigned GetDummyRpcWorkerThreads() {
    static const auto worker_threads = [] {
        const int64_t configured = Environ::GetInt64(
            "MOONCAKE_DUMMY_RPC_THREADS", kDefaultDummyRpcThreads);
        const bool valid = configured >= 1 && configured <= kMaxDummyRpcThreads;
        const auto selected =
            static_cast<unsigned>(valid ? configured : kDefaultDummyRpcThreads);
        if (!valid) {
            LOG(WARNING) << "Invalid MOONCAKE_DUMMY_RPC_THREADS=" << configured
                         << "; using " << selected;
        }
        LOG(INFO) << "Mooncake dummy RPC worker threads=" << selected;
        return selected;
    }();
    return worker_threads;
}

coro_io::ExecutorWrapper<>* GetDummyRpcExecutor() {
    return coro_io::get_global_block_executor<DummyRpcContextPool>(
        GetDummyRpcWorkerThreads());
}

// Serves the RealClient method `Method` from the dummy RPC pool. The handler
// is registered under the route key of `Method`, so a dummy client calling
// `Method` reaches it: same arguments, same result. The I/O thread only
// receives the request and sends the answer.
template <auto Method>
class PooledHandler;

template <typename R, typename... Args, R (RealClient::*Method)(Args...)>
class PooledHandler<Method> {
   public:
    explicit PooledHandler(RealClient* client) : client_(client) {}

    async_simple::coro::Lazy<R> Call(std::decay_t<Args>... args) {
        // The worker-thread call gets a raw pointer to heap-owned state, as
        // RealClient::batch_get_into_dummy_helper does: a capture with a
        // non-trivial destructor in both the coroutine frame and the post
        // chain is destroyed twice under GCC 11.
        struct CallState {
            RealClient* client;
            std::tuple<std::decay_t<Args>...> args;
        };
        auto state = std::make_unique<CallState>(CallState{
            client_, std::tuple<std::decay_t<Args>...>(std::move(args)...)});
        auto* s = state.get();
        auto result = co_await coro_io::post(
            [s]() -> R {
                return std::apply(
                    [s](auto&... unpacked) -> R {
                        return (s->client->*Method)(unpacked...);
                    },
                    s->args);
            },
            GetDummyRpcExecutor()->get_asio_executor());
        co_return std::move(result.value());
    }

   private:
    RealClient* client_;
};

template <auto Method>
void RegisterPooled(coro_rpc::coro_rpc_server& server,
                    RealClient& real_client) {
#ifdef USE_ASCEND_DIRECT
    // The Ascend paths set the device context of the thread they run on; keep
    // them on the I/O threads, as before.
    server.register_handler<Method>(&real_client);
#else
    // The server keeps a raw pointer to the handler and has no hook to free
    // it: the handler (one pointer) lives for the process, as the server
    // normally does. A process registering several servers (tests) keeps one
    // per registration.
    auto* handler = new PooledHandler<Method>(&real_client);
    server.register_handler<&PooledHandler<Method>::Call>(
        handler, coro_rpc::func_id<Method>());
#endif
}

}  // namespace

void RegisterRealClientRpcService(coro_rpc::coro_rpc_server& server,
                                  RealClient& real_client) {
    // Start the pool and log its size before the first request.
    GetDummyRpcWorkerThreads();

    // Cheap or local: on the I/O thread. The puts and upserts that carry
    // their values take views into the request buffer, so they stay there
    // too.
    server.register_handler<&RealClient::put_dummy_helper>(&real_client);
    server.register_handler<&RealClient::put_batch_dummy_helper>(&real_client);
    server.register_handler<&RealClient::put_parts_dummy_helper>(&real_client);
    server.register_handler<&RealClient::upsert_dummy_helper>(&real_client);
    server.register_handler<&RealClient::upsert_parts_dummy_helper>(
        &real_client);
    server.register_handler<&RealClient::upsert_batch_dummy_helper>(
        &real_client);
    server.register_handler<&RealClient::map_shm_internal>(&real_client);
    server.register_handler<&RealClient::ascend_shm_internal>(&real_client);
    server.register_handler<&RealClient::ascend_ipc_shm_internal>(&real_client);
    server.register_handler<&RealClient::ascend_unmap_shm_internal>(
        &real_client);
    server.register_handler<&RealClient::is_shm_mapped_internal>(&real_client);
    server.register_handler<&RealClient::service_ready_internal>(&real_client);
    server.register_handler<&RealClient::ping>(&real_client);
    server.register_handler<&RealClient::acquire_hot_cache>(&real_client);
    server.register_handler<&RealClient::release_hot_cache>(&real_client);
    server.register_handler<&RealClient::batch_acquire_hot_cache>(&real_client);
    server.register_handler<&RealClient::batch_release_hot_cache>(&real_client);
    server.register_handler<&RealClient::release_buffer_dummy>(&real_client);
    server.register_handler<&RealClient::allocate_buffer_dummy>(&real_client);

    // Coroutines that hand their work to a pool themselves.
    server.register_handler<&RealClient::batch_get_into_dummy_helper>(
        &real_client);
    server.register_handler<&RealClient::batch_get_offload_object>(
        &real_client);
    server.register_handler<&RealClient::batch_get_into_offload_object>(
        &real_client);
    server.register_handler<&RealClient::batch_get_into_offload_object_v2>(
        &real_client);
    server.register_handler<&RealClient::get_offload_capabilities>(
        &real_client);
    server.register_handler<&RealClient::fence_remote_restore>(&real_client);
    server.register_handler<&RealClient::release_offload_buffer>(&real_client);

    // Call the master or move data synchronously: on the dummy RPC pool.
    RegisterPooled<&RealClient::remove_internal>(server, real_client);
    RegisterPooled<&RealClient::removeByRegex_internal>(server, real_client);
    RegisterPooled<&RealClient::removeAll_internal>(server, real_client);
    RegisterPooled<&RealClient::batchRemove_internal>(server, real_client);
    RegisterPooled<&RealClient::isExist_internal>(server, real_client);
    RegisterPooled<&RealClient::batchIsExist_internal>(server, real_client);
    RegisterPooled<&RealClient::getSize_internal>(server, real_client);
    RegisterPooled<&RealClient::batch_put_from_dummy_helper>(server,
                                                             real_client);
    RegisterPooled<&RealClient::batch_put_from_multi_buffers_dummy_helper>(
        server, real_client);
    RegisterPooled<&RealClient::batch_put_from_cuda_ipc_dummy_helper>(
        server, real_client);
    RegisterPooled<&RealClient::batch_upsert_from_cuda_ipc_dummy_helper>(
        server, real_client);
    RegisterPooled<&RealClient::batch_upsert_from_multi_buffers_dummy_helper>(
        server, real_client);
    RegisterPooled<&RealClient::upsert_from_dummy_helper>(server, real_client);
    RegisterPooled<&RealClient::batch_upsert_from_dummy_helper>(server,
                                                                real_client);
    RegisterPooled<&RealClient::batch_get_into_multi_buffers_dummy_helper>(
        server, real_client);
    RegisterPooled<&RealClient::batch_get_into_cuda_ipc_dummy_helper>(
        server, real_client);
    RegisterPooled<&RealClient::get_into_range_shm_helper>(server, real_client);
    RegisterPooled<&RealClient::get_into_ranges_shm_helper>(server,
                                                            real_client);
    RegisterPooled<&RealClient::acquire_buffer_dummy>(server, real_client);
    RegisterPooled<&RealClient::batch_acquire_buffer_dummy>(server,
                                                            real_client);
    // Unregistering a large buffer from the transfer engine takes seconds.
    RegisterPooled<&RealClient::unmap_shm_internal>(server, real_client);
    RegisterPooled<&RealClient::unregister_shm_buffer_internal>(server,
                                                                real_client);
    RegisterPooled<&RealClient::create_copy_task>(server, real_client);
    RegisterPooled<&RealClient::create_move_task>(server, real_client);
    RegisterPooled<&RealClient::query_task>(server, real_client);
}

}  // namespace mooncake
