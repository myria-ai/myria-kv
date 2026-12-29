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

#include "mooncake_v2/legacy_master/master_client.h"

#include <sys/random.h>

#include <algorithm>
#include <cerrno>
#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <optional>

#include <async_simple/coro/Mutex.h>
#include <glog/logging.h>
#include <ylt/coro_http/coro_http_client.hpp>
#include <ylt/coro_io/coro_io.hpp>
#include <ylt/coro_rpc/coro_rpc_client.hpp>

#include "common.h"  // transfer engine: getHostNameWithoutPort
#include "legacy_master/wire.h"

namespace mooncake::v2::legacy_master {

using async_simple::coro::Lazy;

std::string ToString(const Uuid& id) {
    char buf[40];
    std::snprintf(buf, sizeof(buf), "%016" PRIx64 "-%016" PRIx64, id.first,
                  id.second);
    return buf;
}

Uuid NewUuid() {
    uint64_t words[2] = {0, 0};
    size_t got = 0;
    while (got < sizeof(words)) {
        const ssize_t n = getrandom(reinterpret_cast<char*>(words) + got,
                                    sizeof(words) - got, 0);
        if (n < 0) {
            if (errno == EINTR) continue;
            PLOG(FATAL) << "getrandom";
        }
        got += static_cast<size_t>(n);
    }
    return {words[0], words[1]};
}

namespace {

std::string_view Trim(std::string_view s) {
    while (!s.empty() && std::isspace(static_cast<unsigned char>(s.front()))) {
        s.remove_prefix(1);
    }
    while (!s.empty() && std::isspace(static_cast<unsigned char>(s.back()))) {
        s.remove_suffix(1);
    }
    return s;
}

bool EqualsIgnoreCase(std::string_view a, std::string_view b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) {
        if (std::tolower(static_cast<unsigned char>(a[i])) !=
            std::tolower(static_cast<unsigned char>(b[i]))) {
            return false;
        }
    }
    return true;
}

}  // namespace

std::string HostIdOf(const std::string& host) {
    const std::string_view trimmed = Trim(host);
    // TE's getHostNameWithoutPort, as 1.x.
    const std::string without_port =
        getHostNameWithoutPort(std::string(trimmed));
    const std::string_view id =
        (trimmed == "::1" || trimmed == "::") ? trimmed : Trim(without_port);
    if (id.empty() || EqualsIgnoreCase(id, "localhost") || id == "127.0.0.1" ||
        id == "0.0.0.0" || id == "::1" || id == "[::1]" || id == "::" ||
        id == "[::]") {
        return "";
    }
    return std::string(id);
}

// ---------------------------------------------------------- MasterClient

struct MasterClient::Impl {
    coro_io::ExecutorWrapper<>* executor;
    // Shared with the calls in flight: a Connect replacing it leaves them
    // their client.
    std::shared_ptr<coro_rpc::coro_rpc_client> client;
    std::string address;
    bool connected = false;
    // Held by Connect only: calls are pipelined on the connection.
    async_simple::coro::Mutex connect_mutex;
    // Close calls so far: a Connect trying again gives up on one.
    uint64_t closes = 0;
    RpcObserver* observer = nullptr;

    // The method of a qualified name (ns::WrappedMasterService::Ping).
    static std::string_view Method(std::string_view qualified) {
        const size_t colon = qualified.rfind(':');
        return colon == std::string_view::npos ? qualified
                                               : qualified.substr(colon + 1);
    }
    template <auto func>
    void Observe(std::chrono::steady_clock::time_point start, bool ok) {
        if (!observer) return;
        observer->OnRpc(Method(coro_rpc::get_func_name<func>()),
                        std::chrono::duration_cast<std::chrono::microseconds>(
                            std::chrono::steady_clock::now() - start),
                        ok);
    }

    // `on`: the connection the call went on; a later one (Connect, Close
    // meanwhile) is not marked down by it.
    void Failed(std::string_view call, const coro_rpc::rpc_error& error,
                const std::shared_ptr<coro_rpc::coro_rpc_client>& on) {
        if (on != client || on == dropped) return;  // given up on
        if (error.code == coro_rpc::errc::timed_out) {
            LOG(WARNING) << "master " << address << ": " << call
                         << " timed out";
            return;
        }
        LOG(WARNING) << "master " << address << ": " << call
                     << " failed: " << error.msg;
        connected = false;
    }

    // The calls in flight on the connection fail now (RPC_FAIL).
    void Drop() {
        if (client) client->close();
        dropped = client;
        connected = false;
    }
    // The last connection Drop closed: its calls failing are not news.
    std::shared_ptr<coro_rpc::coro_rpc_client> dropped;

    // The call's result, or RPC_FAIL / RPC_TIMEOUT; with `kMayBeMissing`,
    // NOT_SUPPORTED when the master does not have the call
    // (function_not_registered, after which ylt closes the connection).
    template <auto func, typename R, bool kMayBeMissing = false,
              typename... Args>
    Lazy<tl::expected<R, ErrorCode>> Call(std::chrono::milliseconds timeout,
                                          Args... args) {
        const auto start = std::chrono::steady_clock::now();
        if (!client || !connected) {
            Observe<func>(start, false);
            co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        auto c = client;
        coro_rpc::request_config_t config{};
        config.request_timeout_duration = timeout;
        auto sent = co_await c->send_request<func>(std::move(config), args...);
        auto result = co_await std::move(sent);
        Observe<func>(start, result.has_value());
        if (!result) {
            if (kMayBeMissing && result.error().code ==
                                     coro_rpc::errc::function_not_registered) {
                // Not news (the caller says it once); the connection is
                // closed by ylt.
                if (c == client) connected = false;
                co_return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
            }
            Failed(coro_rpc::get_func_name<func>(), result.error(), c);
            // Closed under it (ylt tells a cancel as a timeout): failed.
            co_return tl::make_unexpected(
                result.error().code == coro_rpc::errc::timed_out && c != dropped
                    ? ErrorCode::RPC_TIMEOUT
                    : ErrorCode::RPC_FAIL);
        }
        co_return std::move(result->result());
    }

    // A batch call: one error per item when the call itself failed.
    template <auto func, typename T, typename... Args>
    Lazy<std::vector<tl::expected<T, ErrorCode>>> CallBatch(size_t items,
                                                            Args... args) {
        auto result =
            co_await Call<func, std::vector<tl::expected<T, ErrorCode>>>(
                kCallTimeout, std::move(args)...);
        if (!result) {
            co_return std::vector<tl::expected<T, ErrorCode>>(
                items, tl::make_unexpected(result.error()));
        }
        if (result->size() != items) {
            LOG(ERROR) << "master " << address << ": "
                       << coro_rpc::get_func_name<func>() << " answered "
                       << result->size() << " results for " << items;
            co_return std::vector<tl::expected<T, ErrorCode>>(
                items, tl::make_unexpected(ErrorCode::RPC_FAIL));
        }
        co_return std::move(*result);
    }
};

MasterClient::MasterClient(Uuid client_id, coro_io::ExecutorWrapper<>* executor)
    : client_id_(client_id), impl_(std::make_unique<Impl>()) {
    impl_->executor = executor;
}

MasterClient::~MasterClient() = default;

Lazy<ErrorCode> MasterClient::Connect(std::string address, bool force,
                                      std::chrono::milliseconds retry_for) {
    auto lock = co_await impl_->connect_mutex.coScopedLock();
    // Another caller connected meanwhile.
    if (!force && impl_->connected && impl_->address == address) {
        co_return ErrorCode::OK;
    }
    // Given up on: what is in flight on it fails now, not at its timeout
    // (a master gone silent answers nothing, nor closes).
    impl_->Drop();
    impl_->address = std::move(address);
    const auto until = std::chrono::steady_clock::now() + retry_for;
    const uint64_t closes = impl_->closes;
    for (int attempt = 1;; ++attempt) {
        if (impl_->closes != closes) {  // closed while it waited
            LOG(WARNING) << "master " << impl_->address
                         << ": connecting given up (closed)";
            co_return ErrorCode::RPC_FAIL;
        }
        impl_->client =
            std::make_shared<coro_rpc::coro_rpc_client>(impl_->executor);
        impl_->connected = false;
        const auto ec =
            co_await impl_->client->connect(impl_->address, kConnectTimeout);
        if (!ec) {
            LOG_IF(INFO, attempt > 1) << "master " << impl_->address
                                      << ": connected, attempt " << attempt;
            impl_->connected = true;
            co_return ErrorCode::OK;
        }
        const bool again =
            impl_->closes == closes &&
            std::chrono::steady_clock::now() + kConnectRetry < until;
        if (!again) {
            LOG(WARNING) << "master " << impl_->address
                         << ": cannot connect: " << ec.message();
            co_return ErrorCode::RPC_FAIL;
        }
        LOG_IF(INFO, attempt == 1)
            << "master " << impl_->address << ": cannot connect yet ("
            << ec.message() << "), trying again for up to "
            << retry_for.count() << " ms";
        co_await coro_io::sleep_for(kConnectRetry, impl_->executor);
    }
}

bool MasterClient::connected() const { return impl_->connected; }

void MasterClient::Close() {
    ++impl_->closes;
    impl_->Drop();
}

void MasterClient::set_observer(RpcObserver* observer) {
    impl_->observer = observer;
}

const std::string& MasterClient::address() const { return impl_->address; }

Lazy<tl::expected<void, ErrorCode>> MasterClient::MountSegment(
    Segment segment) {
    co_return co_await impl_->Call<&WrappedMasterService::MountSegment, void>(
        kCallTimeout, std::move(segment), client_id_);
}

Lazy<tl::expected<void, ErrorCode>> MasterClient::ReMountSegment(
    std::vector<Segment> segments) {
    co_return co_await impl_->Call<&WrappedMasterService::ReMountSegment, void>(
        kCallTimeout, std::move(segments), client_id_);
}

Lazy<tl::expected<void, ErrorCode>> MasterClient::UnmountSegment(
    Uuid segment_id) {
    co_return co_await impl_->Call<&WrappedMasterService::UnmountSegment, void>(
        kCallTimeout, segment_id, client_id_);
}

Lazy<tl::expected<void, ErrorCode>> MasterClient::GracefulUnmountSegment(
    Uuid segment_id, uint64_t grace_ms) {
    co_return co_await impl_
        ->Call<&WrappedMasterService::GracefulUnmountSegment, void>(
            kCallTimeout, segment_id, client_id_, grace_ms);
}

Lazy<tl::expected<SegmentStatus, ErrorCode>>
MasterClient::QuerySegmentStatusById(Uuid segment_id) {
    co_return co_await impl_
        ->Call<&WrappedMasterService::QuerySegmentStatusById, SegmentStatus>(
            kCallTimeout, segment_id);
}

Lazy<tl::expected<PingResponse, ErrorCode>> MasterClient::Ping() {
    co_return co_await impl_->Call<&WrappedMasterService::Ping, PingResponse>(
        kPingTimeout, client_id_);
}

Lazy<std::vector<tl::expected<MasterClient::ReplicaList, ErrorCode>>>
MasterClient::BatchPutStart(std::vector<std::string> keys,
                            std::vector<uint64_t> sizes, ReplicateConfig config,
                            std::string tenant_id) {
    const size_t n = keys.size();
    co_return co_await impl_
        ->CallBatch<&WrappedMasterService::BatchPutStart, ReplicaList>(
            n, client_id_, std::move(keys), std::move(sizes), std::move(config),
            std::move(tenant_id));
}

Lazy<std::vector<tl::expected<void, ErrorCode>>> MasterClient::BatchPutEnd(
    std::vector<ObjectMeta> objects, ReplicaType type, std::string tenant_id) {
    const size_t n = objects.size();
    co_return co_await impl_
        ->CallBatch<&WrappedMasterService::BatchPutEnd, void>(
            n, client_id_, std::move(objects), type, std::move(tenant_id));
}

Lazy<std::vector<tl::expected<void, ErrorCode>>> MasterClient::BatchPutRevoke(
    std::vector<std::string> keys, ReplicaType type, std::string tenant_id) {
    const size_t n = keys.size();
    co_return co_await impl_
        ->CallBatch<&WrappedMasterService::BatchPutRevoke, void>(
            n, client_id_, std::move(keys), type, std::move(tenant_id));
}

Lazy<std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>>
MasterClient::BatchGetReplicaList(std::vector<std::string> keys,
                                  std::string tenant_id) {
    const size_t n = keys.size();
    co_return co_await impl_->CallBatch<
        &WrappedMasterService::BatchGetReplicaList, GetReplicaListResponse>(
        n, std::move(keys), std::move(tenant_id));
}

Lazy<tl::expected<BatchGetReplicaListEcResponse, ErrorCode>>
MasterClient::BatchGetReplicaListEc(std::vector<std::string> keys,
                                    std::string tenant_id) {
    const size_t n = keys.size();
    auto result =
        co_await impl_->Call<&WrappedMasterService::BatchGetReplicaListEc,
                             BatchGetReplicaListEcResponse, true>(
            kCallTimeout, std::move(keys), std::move(tenant_id));
    if (result &&
        (result->replicas.size() != n ||
         (!result->locations.empty() && result->locations.size() != n))) {
        LOG(ERROR) << "master " << impl_->address
                   << ": BatchGetReplicaListEc answered "
                   << result->replicas.size() << " results and "
                   << result->locations.size() << " locations for " << n;
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    co_return result;
}

Lazy<tl::expected<bool, ErrorCode>> MasterClient::ExistKey(
    std::string key, std::string tenant_id) {
    auto result = co_await impl_->Call<&WrappedMasterService::ExistKey,
                                       tl::expected<bool, ErrorCode>>(
        kCallTimeout, std::move(key), std::move(tenant_id));
    if (!result) co_return tl::make_unexpected(result.error());
    co_return std::move(*result);
}

Lazy<std::vector<tl::expected<bool, ErrorCode>>> MasterClient::BatchExistKey(
    std::vector<std::string> keys, std::string tenant_id) {
    const size_t n = keys.size();
    co_return co_await impl_
        ->CallBatch<&WrappedMasterService::BatchExistKey, bool>(
            n, std::move(keys), std::move(tenant_id));
}

Lazy<tl::expected<int64_t, ErrorCode>> MasterClient::RemoveAll(
    bool force, std::string tenant_id) {
    auto result = co_await impl_->Call<&WrappedMasterService::RemoveAll, long>(
        kCallTimeout, force, std::move(tenant_id));
    if (!result) co_return tl::make_unexpected(result.error());
    co_return static_cast<int64_t>(*result);
}

// ------------------------------------------------------------ disk tier

Lazy<tl::expected<void, ErrorCode>> MasterClient::MountLocalDiskSegment(
    bool enable_offloading) {
    co_return co_await impl_
        ->Call<&WrappedMasterService::MountLocalDiskSegment, void>(
            kCallTimeout, client_id_, enable_offloading);
}

Lazy<tl::expected<void, ErrorCode>> MasterClient::UnmountLocalDiskSegment() {
    co_return co_await impl_
        ->Call<&WrappedMasterService::UnmountLocalDiskSegment, void>(
            kCallTimeout, client_id_);
}

Lazy<tl::expected<std::vector<OffloadTaskItem>, ErrorCode>>
MasterClient::OffloadObjectHeartbeat(bool enable_offloading) {
    co_return co_await impl_
        ->Call<&WrappedMasterService::OffloadObjectHeartbeat,
               std::vector<OffloadTaskItem>>(kCallTimeout, client_id_,
                                             enable_offloading);
}

Lazy<tl::expected<bool, ErrorCode>> MasterClient::PollRemoveAll() {
    co_return co_await impl_->Call<&WrappedMasterService::PollRemoveAll, bool>(
        kCallTimeout, client_id_);
}

Lazy<tl::expected<void, ErrorCode>> MasterClient::ReportSsdCapacity(
    int64_t bytes) {
    co_return co_await impl_
        ->Call<&WrappedMasterService::ReportSsdCapacity, void>(
            kCallTimeout, client_id_, bytes);
}

Lazy<tl::expected<void, ErrorCode>> MasterClient::NotifyOffloadSuccess(
    std::vector<OffloadTaskItem> tasks,
    std::vector<StorageObjectMetadata> metadatas) {
    co_return co_await impl_
        ->Call<&WrappedMasterService::NotifyOffloadSuccess, void>(
            kCallTimeout, client_id_, std::move(tasks), std::move(metadatas));
}

Lazy<std::vector<tl::expected<void, ErrorCode>>>
MasterClient::BatchEvictDiskReplica(std::vector<std::string> keys,
                                    std::string tenant_id) {
    const size_t n = keys.size();
    co_return co_await impl_
        ->CallBatch<&WrappedMasterService::BatchEvictDiskReplica, void>(
            n, client_id_, std::move(keys), std::move(tenant_id),
            ReplicaType::LOCAL_DISK);
}

Lazy<tl::expected<BatchEvictIfIdleResponse, ErrorCode>>
MasterClient::BatchEvictDiskReplicaIfIdle(std::vector<std::string> keys,
                                          std::vector<uint32_t> group_sizes,
                                          std::chrono::milliseconds min_idle,
                                          std::string tenant_id) {
    const size_t n = keys.size(), groups = group_sizes.size();
    auto result =
        co_await impl_->Call<&WrappedMasterService::BatchEvictDiskReplicaIfIdle,
                             BatchEvictIfIdleResponse>(
            kCallTimeout, client_id_, std::move(keys), std::move(group_sizes),
            static_cast<uint64_t>(std::max<int64_t>(0, min_idle.count())),
            std::move(tenant_id), ReplicaType::LOCAL_DISK);
    if (result && (result->results.size() != n ||
                   result->kept_idle_ms.size() != groups)) {
        LOG(ERROR) << "master " << impl_->address
                   << ": BatchEvictDiskReplicaIfIdle answered "
                   << result->results.size() << " results and "
                   << result->kept_idle_ms.size() << " groups for " << n
                   << " and " << groups;
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    co_return result;
}

Lazy<tl::expected<bool, ErrorCode>> MasterClient::ProbeEvictIfIdle() {
    // Not on the shared connection: ylt closes a client's connection on any
    // error answer, function_not_registered included.
    coro_rpc::coro_rpc_client probe(impl_->executor);
    if (impl_->address.empty() ||
        co_await probe.connect(impl_->address, kConnectTimeout)) {
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    coro_rpc::request_config_t config{};
    config.request_timeout_duration = kCallTimeout;
    auto sent =
        co_await probe
            .send_request<&WrappedMasterService::BatchEvictDiskReplicaIfIdle>(
                std::move(config), client_id_, std::vector<std::string>{},
                std::vector<uint32_t>{}, uint64_t{0}, std::string{},
                ReplicaType::LOCAL_DISK);
    auto result = co_await std::move(sent);
    probe.close();
    if (result) co_return true;
    if (result.error().code == coro_rpc::errc::function_not_registered) {
        co_return false;
    }
    LOG(WARNING) << "master " << impl_->address
                 << ": probing BatchEvictDiskReplicaIfIdle failed: "
                 << result.error().msg;
    co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
}

Lazy<tl::expected<EcHeartbeatResponse, ErrorCode>> MasterClient::EcHeartbeat(
    EcHeartbeatRequest request) {
    co_return co_await impl_
        ->Call<&WrappedMasterService::EcHeartbeat, EcHeartbeatResponse, true>(
            kCallTimeout, std::move(request));
}

Lazy<tl::expected<std::vector<int64_t>, ErrorCode>> MasterClient::EcStripeIdle(
    std::vector<EcStripeId> stripes) {
    const size_t n = stripes.size();
    auto result = co_await impl_->Call<&WrappedMasterService::EcStripeIdle,
                                       std::vector<int64_t>, true>(
        kCallTimeout, std::move(stripes));
    if (result && result->size() != n) {
        LOG(ERROR) << "master " << impl_->address << ": EcStripeIdle answered "
                   << result->size() << " for " << n << " stripes";
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    co_return result;
}

Lazy<tl::expected<std::vector<uint8_t>, ErrorCode>>
MasterClient::ReplaceLocalDisk(ReplaceLocalDiskRequest request) {
    const size_t n = request.items.size();
    auto result = co_await impl_->Call<&WrappedMasterService::ReplaceLocalDisk,
                                       std::vector<uint8_t>, true>(
        kCallTimeout, std::move(request));
    if (result && result->size() != n) {
        LOG(ERROR) << "master " << impl_->address
                   << ": ReplaceLocalDisk answered " << result->size()
                   << " results for " << n << " keys";
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    co_return result;
}

Lazy<tl::expected<std::vector<PromotionTaskItem>, ErrorCode>>
MasterClient::PromotionObjectHeartbeat() {
    co_return co_await impl_
        ->Call<&WrappedMasterService::PromotionObjectHeartbeat,
               std::vector<PromotionTaskItem>>(kCallTimeout, client_id_);
}

Lazy<tl::expected<PromotionAllocStartResponse, ErrorCode>>
MasterClient::PromotionAllocStart(std::string key, std::string tenant_id,
                                  uint64_t size,
                                  std::vector<std::string> preferred_segments) {
    co_return co_await impl_->Call<&WrappedMasterService::PromotionAllocStart,
                                   PromotionAllocStartResponse>(
        kCallTimeout, client_id_, std::move(key), std::move(tenant_id), size,
        std::move(preferred_segments));
}

Lazy<tl::expected<void, ErrorCode>> MasterClient::NotifyPromotionSuccess(
    std::string key, std::string tenant_id) {
    co_return co_await impl_
        ->Call<&WrappedMasterService::NotifyPromotionSuccess, void>(
            kCallTimeout, client_id_, std::move(key), std::move(tenant_id));
}

Lazy<tl::expected<void, ErrorCode>> MasterClient::NotifyPromotionFailure(
    std::string key, std::string tenant_id) {
    co_return co_await impl_
        ->Call<&WrappedMasterService::NotifyPromotionFailure, void>(
            kCallTimeout, client_id_, std::move(key), std::move(tenant_id));
}

Lazy<std::vector<tl::expected<PromotionAllocStartResponse, ErrorCode>>>
MasterClient::BatchPromotionAllocStart(
    std::vector<PromotionTaskItem> tasks,
    std::vector<std::string> preferred_segments) {
    const size_t n = tasks.size();
    co_return co_await impl_->CallBatch<
        &WrappedMasterService::BatchPromotionAllocStart,
        PromotionAllocStartResponse>(n, client_id_, std::move(tasks),
                                     std::move(preferred_segments));
}

Lazy<std::vector<tl::expected<void, ErrorCode>>>
MasterClient::BatchNotifyPromotionSuccess(std::vector<std::string> keys,
                                          std::vector<std::string> tenant_ids) {
    const size_t n = keys.size();
    co_return co_await impl_
        ->CallBatch<&WrappedMasterService::BatchNotifyPromotionSuccess, void>(
            n, client_id_, std::move(keys), std::move(tenant_ids));
}

Lazy<std::vector<tl::expected<void, ErrorCode>>>
MasterClient::BatchNotifyPromotionFailure(std::vector<std::string> keys,
                                          std::vector<std::string> tenant_ids) {
    const size_t n = keys.size();
    co_return co_await impl_
        ->CallBatch<&WrappedMasterService::BatchNotifyPromotionFailure, void>(
            n, client_id_, std::move(keys), std::move(tenant_ids));
}

Lazy<tl::expected<bool, ErrorCode>> MasterClient::ProbeBatchPromotion() {
    // Dedicated connection so function_not_registered on older masters does not
    // drop the shared connection.
    coro_rpc::coro_rpc_client probe(impl_->executor);
    if (impl_->address.empty() ||
        co_await probe.connect(impl_->address, kConnectTimeout)) {
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    coro_rpc::request_config_t config{};
    config.request_timeout_duration = kCallTimeout;
    auto sent = co_await probe.send_request<
        &WrappedMasterService::BatchPromotionAllocStart>(
        std::move(config), client_id_, std::vector<PromotionTaskItem>{},
        std::vector<std::string>{});
    auto result = co_await std::move(sent);
    probe.close();
    if (result) co_return true;
    if (result.error().code == coro_rpc::errc::function_not_registered) {
        co_return false;
    }
    LOG(WARNING) << "master " << impl_->address
                 << ": probing BatchPromotionAllocStart failed: "
                 << result.error().msg;
    co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
}

// --------------------------------------------------------- MasterLocator

namespace {

constexpr const char* kDefaultClusterId = "mooncake_cluster";  // 1.x types.h

class DirectLocator : public MasterLocator {
   public:
    explicit DirectLocator(std::string address)
        : address_(std::move(address)) {}
    Lazy<tl::expected<Leader, ErrorCode>> Resolve() override {
        co_return Leader{.address = address_};
    }

   private:
    std::string address_;
};

constexpr char kBase64[] =
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

std::string Base64Encode(std::string_view in) {
    std::string out;
    out.reserve((in.size() + 2) / 3 * 4);
    size_t i = 0;
    for (; i + 2 < in.size(); i += 3) {
        const uint32_t v = (uint8_t(in[i]) << 16) | (uint8_t(in[i + 1]) << 8) |
                           uint8_t(in[i + 2]);
        out += kBase64[v >> 18];
        out += kBase64[(v >> 12) & 63];
        out += kBase64[(v >> 6) & 63];
        out += kBase64[v & 63];
    }
    if (i + 1 == in.size()) {
        const uint32_t v = uint8_t(in[i]) << 16;
        out += kBase64[v >> 18];
        out += kBase64[(v >> 12) & 63];
        out += "==";
    } else if (i + 2 == in.size()) {
        const uint32_t v = (uint8_t(in[i]) << 16) | (uint8_t(in[i + 1]) << 8);
        out += kBase64[v >> 18];
        out += kBase64[(v >> 12) & 63];
        out += kBase64[(v >> 6) & 63];
        out += '=';
    }
    return out;
}

std::optional<std::string> Base64Decode(std::string_view in) {
    auto value = [](char c) -> int {
        const char* p = std::strchr(kBase64, c);
        return c != '\0' && p ? int(p - kBase64) : -1;
    };
    std::string out;
    uint32_t acc = 0;
    int bits = 0;
    for (char c : in) {
        if (c == '=') break;
        const int v = value(c);
        if (v < 0) return std::nullopt;
        acc = (acc << 6) | uint32_t(v);
        bits += 6;
        if (bits >= 8) {
            bits -= 8;
            out += char((acc >> bits) & 0xff);
        }
    }
    return out;
}

// The string value of `"field":"..."` in `json`; etcd's JSON is flat
// enough here (base64 values and decimal strings hold no quotes).
std::optional<std::string> StringField(std::string_view json,
                                       std::string_view field) {
    const std::string needle = "\"" + std::string(field) + "\"";
    size_t at = json.find(needle);
    if (at == std::string_view::npos) return std::nullopt;
    at = json.find(':', at + needle.size());
    if (at == std::string_view::npos) return std::nullopt;
    at = json.find('"', at);
    if (at == std::string_view::npos) return std::nullopt;
    const size_t end = json.find('"', at + 1);
    if (end == std::string_view::npos) return std::nullopt;
    return std::string(json.substr(at + 1, end - at - 1));
}

// Reads the master view key through etcd's gRPC gateway, which etcd serves
// on its client URLs (/v3/kv/range, keys and values base64).
class EtcdLocator : public MasterLocator {
   public:
    EtcdLocator(std::vector<std::string> endpoints, std::string key,
                coro_io::ExecutorWrapper<>* executor)
        : endpoints_(std::move(endpoints)),
          key_(std::move(key)),
          executor_(executor) {}

    Lazy<tl::expected<Leader, ErrorCode>> Resolve() override {
        const std::string body = "{\"key\":\"" + Base64Encode(key_) + "\"}";
        ErrorCode last = ErrorCode::ETCD_OPERATION_ERROR;
        for (const std::string& endpoint : endpoints_) {
            const std::string url =
                (endpoint.find("://") == std::string::npos ? "http://" : "") +
                endpoint + "/v3/kv/range";
            coro_http::coro_http_client http(executor_);
            http.set_req_timeout(kTimeout);
            http.set_conn_timeout(kTimeout);
            auto resp = co_await http.async_post(
                url, body, coro_http::req_content_type::json);
            if (resp.net_err || resp.status != 200) {
                LOG(WARNING) << "etcd " << endpoint << ": reading " << key_
                             << " failed: status " << resp.status << ", "
                             << resp.net_err.message();
                continue;
            }
            const std::string_view json = resp.resp_body;
            // No "kvs": the key does not exist (no leader now).
            if (json.find("\"kvs\"") == std::string_view::npos) {
                last = ErrorCode::ETCD_KEY_NOT_EXIST;
                continue;
            }
            auto value = StringField(json, "value");
            auto decoded =
                value ? Base64Decode(*value) : std::optional<std::string>{};
            auto revision = StringField(json, "create_revision");
            if (!decoded || decoded->empty()) {
                LOG(WARNING) << "etcd " << endpoint << ": bad answer for "
                             << key_ << ": " << json;
                continue;
            }
            co_return Leader{
                .address = std::move(*decoded),
                .view_version =
                    revision ? std::strtoll(revision->c_str(), nullptr, 10)
                             : 0};
        }
        co_return tl::make_unexpected(last);
    }

   private:
    static constexpr std::chrono::seconds kTimeout{5};
    std::vector<std::string> endpoints_;
    std::string key_;
    coro_io::ExecutorWrapper<>* executor_;
};

}  // namespace

std::string MasterLocator::MasterViewKey(const std::string& cluster_id) {
    std::string ns = cluster_id;
    if (!ns.empty() && ns.back() == '/') ns.pop_back();
    return "mooncake-store/" + ns + "/master_view";
}

tl::expected<std::unique_ptr<MasterLocator>, ErrorCode> MasterLocator::Create(
    const std::string& master_server_address, const std::string& cluster_id,
    coro_io::ExecutorWrapper<>* executor) {
    const size_t scheme = master_server_address.find("://");
    if (scheme == std::string::npos) {
        if (master_server_address.find(':') == std::string::npos) {
            LOG(ERROR) << "master address '" << master_server_address
                       << "' is not host:port";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        return std::make_unique<DirectLocator>(master_server_address);
    }
    if (master_server_address.substr(0, scheme) != "etcd") {
        LOG(ERROR) << "master address '" << master_server_address
                   << "': only etcd:// is supported";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    // As 1.x: endpoints separated by ',' or ';'.
    std::vector<std::string> endpoints;
    std::string list = master_server_address.substr(scheme + 3);
    for (char& c : list) {
        if (c == ';') c = ',';
    }
    size_t start = 0;
    while (start <= list.size()) {
        const size_t comma = list.find(',', start);
        const std::string_view part = Trim(std::string_view(list).substr(
            start,
            comma == std::string::npos ? std::string::npos : comma - start));
        if (!part.empty()) endpoints.emplace_back(part);
        if (comma == std::string::npos) break;
        start = comma + 1;
    }
    if (endpoints.empty()) {
        LOG(ERROR) << "master address '" << master_server_address
                   << "': no etcd endpoint";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::string ns = cluster_id;
    if (ns.empty()) {
        const char* env = std::getenv("MC_STORE_CLUSTER_ID");
        ns = env && *env ? env : kDefaultClusterId;
    }
    return std::make_unique<EtcdLocator>(std::move(endpoints),
                                         MasterViewKey(ns), executor);
}

}  // namespace mooncake::v2::legacy_master
