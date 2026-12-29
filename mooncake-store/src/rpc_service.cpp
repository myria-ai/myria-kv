#include "rpc_service.h"

#include <cstddef>
#include <functional>
#include <optional>
#include <string_view>
#include <type_traits>

#include <ylt/coro_rpc/coro_rpc_server.hpp>
#include <ylt/util/tl/expected.hpp>

#include "master_metric_manager.h"
#include "master_service.h"
#include "rpc_helper.h"
#include "types.h"
#include "utils/scoped_vlog_timer.h"
#include "version.h"

namespace mooncake {
namespace {

using BatchExistResults = std::vector<tl::expected<bool, ErrorCode>>;
constexpr size_t kMaxBatchExistKeysForPerKeyLogging = 512;
// The BatchExistKey lookup workers. A lookup only takes shared locks, so a
// couple of workers are enough to take the large batches off the RPC I/O
// threads; two bound the cores they take from the I/O and eviction threads.
constexpr size_t kBatchExistWorkers = 2;
// Batches waiting for a worker, beyond those running. Bounds the keys held in
// the queue and, with batch_exist_queue_timeout_ms, how long a caller waits
// before an overloaded master refuses its batch.
constexpr size_t kMaxQueuedBatchExistRequests = 16;
// Reasons of master_batch_exist_key_rejected_total.
constexpr char kBatchExistQueueFull[] = "queue_full";
constexpr char kBatchExistQueueTimeout[] = "queue_timeout";
constexpr char kBatchExistNotServing[] = "not_serving";

tl::expected<TenantId, ErrorCode> ResolveRequestTenantId(std::string_view raw) {
    TenantId tenant_id{std::string(raw)};
    if (!tenant_id.IsValid()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return tenant_id;
}

tl::expected<TenantId, ErrorCode> ResolveTenantIdForWrite(
    std::string_view raw, bool enable_multi_tenants) {
    if (!enable_multi_tenants) {
        return TenantId::Default();
    }
    if (raw.empty()) {
        return tl::make_unexpected(ErrorCode::TENANT_NOT_REGISTERED);
    }
    TenantId tenant_id{std::string(raw)};
    if (!tenant_id.IsValid()) {
        return tl::make_unexpected(ErrorCode::TENANT_NOT_REGISTERED);
    }
    return tenant_id;
}

template <typename Fn>
auto WithRequestTenant(std::string_view raw, Fn&& fn) {
    using Result = std::invoke_result_t<Fn, const TenantId&>;
    auto tenant_id = ResolveRequestTenantId(raw);
    if (!tenant_id) {
        return Result(tl::make_unexpected(tenant_id.error()));
    }
    return std::invoke(std::forward<Fn>(fn), tenant_id.value());
}

template <typename Fn>
auto WithRequestTenantBatch(std::string_view raw, size_t result_count,
                            Fn&& fn) {
    using Results = std::invoke_result_t<Fn, const TenantId&>;
    auto tenant_id = ResolveRequestTenantId(raw);
    if (!tenant_id) {
        using Result = typename Results::value_type;
        return Results(result_count,
                       Result(tl::make_unexpected(tenant_id.error())));
    }
    return std::invoke(std::forward<Fn>(fn), tenant_id.value());
}

template <typename Fn>
auto WithWriteTenant(std::string_view raw, bool enable_multi_tenants, Fn&& fn) {
    using Result = std::invoke_result_t<Fn, const TenantId&>;
    auto tenant_id = ResolveTenantIdForWrite(raw, enable_multi_tenants);
    if (!tenant_id) {
        return Result(tl::make_unexpected(tenant_id.error()));
    }
    return std::invoke(std::forward<Fn>(fn), tenant_id.value());
}

// The reply of a callback-style handler whose work runs on the master's
// eviction thread: counts a failure and logs as execute_rpc does, then
// answers through `context`. It may run on any thread: the answer is
// serialized there and written on the connection's I/O thread, or dropped
// if the connection closed meanwhile.
template <typename Result, typename IncFailMetric>
auto ReplyThroughContext(coro_rpc::context<Result> context,
                         std::string_view rpc_name,
                         IncFailMetric inc_fail_metric) {
    return [context, rpc_name, inc_fail_metric,
            start = std::chrono::steady_clock::now()](Result result) mutable {
        if (!result.has_value()) {
            inc_fail_metric();
        }
        VLOG(1) << rpc_name << " answered after "
                << std::chrono::duration_cast<std::chrono::microseconds>(
                       std::chrono::steady_clock::now() - start)
                       .count()
                << " us"
                << (result.has_value()
                        ? std::string()
                        : ", error=" + std::string(toString(result.error())));
        context.response_msg(std::move(result));
    };
}

void RecordBatchExistResult(const std::vector<std::string>& keys,
                            const BatchExistResults& result,
                            ScopedVLogTimer& timer) {
    size_t failure_count = 0;
    for (size_t i = 0; i < result.size(); ++i) {
        if (!result[i].has_value()) {
            ++failure_count;
            if (keys.size() <= kMaxBatchExistKeysForPerKeyLogging) {
                LOG(ERROR) << "BatchExistKey failed for key[" << i << "] '"
                           << keys[i] << "': " << toString(result[i].error());
            }
        }
    }

    auto& metrics = MasterMetricManager::instance();
    if (failure_count == keys.size()) {
        metrics.inc_batch_exist_key_failures(failure_count);
    } else if (failure_count != 0) {
        metrics.inc_batch_exist_key_partial_success(failure_count);
    }
    if (failure_count != 0 &&
        keys.size() > kMaxBatchExistKeysForPerKeyLogging) {
        LOG(ERROR) << "BatchExistKey failed for " << failure_count << " of "
                   << keys.size() << " keys";
    }
    timer.LogResponse("total=", result.size(),
                      ", success=", result.size() - failure_count,
                      ", failures=", failure_count);
}

// Answers a BatchExistKey request that is not looked up: every key gets
// `error`. `reason` labels master_batch_exist_key_rejected_total; nullptr for
// a request that is invalid rather than refused.
void RejectBatchExist(coro_rpc::context<BatchExistResults>& context,
                      size_t total_keys, ErrorCode error, const char* reason,
                      std::optional<int64_t> queue_wait_ms = std::nullopt) {
    auto& metrics = MasterMetricManager::instance();
    metrics.inc_batch_exist_key_failures(total_keys);
    if (reason != nullptr) {
        metrics.inc_batch_exist_key_rejected(reason);
        const std::string wait_info =
            queue_wait_ms.has_value()
                ? ", queue_wait_ms=" + std::to_string(*queue_wait_ms)
                : std::string();
        LOG_EVERY_N(WARNING, 100)
            << "BatchExistKey refused a batch of " << total_keys
            << " keys unprocessed, reason=" << reason
            << ", error=" << toString(error) << wait_info << " ("
            << google::COUNTER << " refused batches so far)";
    } else {
        VLOG(1) << "BatchExistKey rejected a batch of " << total_keys
                << " keys: " << toString(error);
    }
    context.response_msg(
        BatchExistResults(total_keys, tl::make_unexpected(error)));
}

}  // namespace

WrappedMasterService::WrappedMasterService(
    const WrappedMasterServiceConfig& config,
    HttpMetadataServer* http_metadata_server,
    const std::string& http_metadata_remote_url)
    : master_service_(MasterServiceConfig(config)),
      batch_exist_max_inline_keys_(config.batch_exist_max_inline_keys),
      batch_exist_queue_timeout_(config.batch_exist_queue_timeout_ms) {
    // Configure metadata cleanup on client timeout. Prefer the co-located
    // in-process server; otherwise fall back to a separately-deployed HTTP
    // metadata server derived from the cluster configuration.
    if (http_metadata_server) {
        master_service_.setHttpMetadataServer(http_metadata_server);
    } else if (!http_metadata_remote_url.empty()) {
        master_service_.setHttpMetadataRemoteUrl(http_metadata_remote_url);
    }
    batch_exist_workers_.reserve(kBatchExistWorkers);
    for (size_t i = 0; i < kBatchExistWorkers; ++i) {
        batch_exist_workers_.emplace_back([this] { RunBatchExistWorker(); });
    }
}

WrappedMasterService::~WrappedMasterService() {
    // The workers use master_service_, destroyed after this body.
    RefuseBatchExistRequests();
    {
        std::lock_guard<std::mutex> lock(batch_exist_mutex_);
        batch_exist_stopping_ = true;
    }
    batch_exist_work_cv_.notify_all();
    for (auto& worker : batch_exist_workers_) {
        worker.join();
    }
}

void WrappedMasterService::RefuseBatchExistRequests() {
    std::deque<BatchExistRequest> refused;
    {
        std::lock_guard<std::mutex> lock(batch_exist_mutex_);
        batch_exist_accepting_ = false;
        batch_exist_refusing_.store(true, std::memory_order_release);
        refused.swap(batch_exist_queue_);
    }
    for (auto& request : refused) {
        RejectBatchExist(request.context, request.keys.size(),
                         ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS,
                         kBatchExistNotServing);
    }
    const size_t refused_count = refused.size();
    // Releases their connections before the caller stops the listener.
    refused.clear();
    {
        // A running lookup aborts at the next shard once batch_exist_refusing_
        // is set, before StopSimpleHALeader clears the WAL, and answers
        // UNAVAILABLE_IN_CURRENT_STATUS.
        std::unique_lock<std::mutex> lock(batch_exist_mutex_);
        batch_exist_idle_cv_.wait(lock,
                                  [this] { return batch_exist_running_ == 0; });
    }
    if (refused_count != 0) {
        LOG(WARNING) << "refused " << refused_count
                     << " queued BatchExistKey request(s): the client RPC "
                        "listener stops";
    }
}

void WrappedMasterService::AcceptBatchExistRequests() {
    std::lock_guard<std::mutex> lock(batch_exist_mutex_);
    batch_exist_refusing_.store(false, std::memory_order_release);
    batch_exist_accepting_ = true;
}

size_t WrappedMasterService::QueuedBatchExistRequestsForTesting() {
    std::lock_guard<std::mutex> lock(batch_exist_mutex_);
    return batch_exist_queue_.size();
}

size_t WrappedMasterService::RunningBatchExistRequestsForTesting() {
    std::lock_guard<std::mutex> lock(batch_exist_mutex_);
    return batch_exist_running_;
}

void WrappedMasterService::RunBatchExistWorker() {
    while (true) {
        {
            std::optional<BatchExistRequest> request;
            {
                std::unique_lock<std::mutex> lock(batch_exist_mutex_);
                batch_exist_work_cv_.wait(lock, [this] {
                    return batch_exist_stopping_ || !batch_exist_queue_.empty();
                });
                if (batch_exist_queue_.empty()) {
                    return;
                }
                request.emplace(std::move(batch_exist_queue_.front()));
                batch_exist_queue_.pop_front();
                ++batch_exist_running_;
            }
            ProcessBatchExistRequest(*request);
            // The request, and the connection it holds, is released before
            // RefuseBatchExistRequests can see this worker idle.
        }
        {
            std::lock_guard<std::mutex> lock(batch_exist_mutex_);
            --batch_exist_running_;
        }
        batch_exist_idle_cv_.notify_all();
    }
}

void WrappedMasterService::ProcessBatchExistRequest(
    BatchExistRequest& request) {
    const auto queue_wait =
        std::chrono::steady_clock::now() - request.enqueue_time;
    const auto queue_wait_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(queue_wait)
            .count();
    MasterMetricManager::instance().observe_batch_exist_key_queue_wait_ms(
        queue_wait_ms);
    const size_t total_keys = request.keys.size();
    if (batch_exist_queue_timeout_.count() > 0 &&
        queue_wait > batch_exist_queue_timeout_) {
        // Its caller may have given up meanwhile: do not look it up and grant
        // read leases for nobody.
        RejectBatchExist(request.context, total_keys,
                         ErrorCode::TASK_PENDING_LIMIT_EXCEEDED,
                         kBatchExistQueueTimeout, queue_wait_ms);
        return;
    }
    ScopedVLogTimer timer(1, "BatchExistKey");
    timer.LogRequest(
        "keys_count=", total_keys, ", queue_wait_us=",
        std::chrono::duration_cast<std::chrono::microseconds>(queue_wait)
            .count());
    BatchExistResults result;
    try {
        result =
            master_service_.BatchExistKey(request.keys, request.tenant_id,
                                          request.term, &batch_exist_refusing_);
    } catch (const std::exception& error) {
        LOG(ERROR) << "BatchExistKey failed: " << error.what();
        result.assign(total_keys,
                      tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
    }
    RecordBatchExistResult(request.keys, result, timer);
    request.context.response_msg(std::move(result));
}

tl::expected<MasterMetricManager::CacheHitStatDict, ErrorCode>
WrappedMasterService::CalcCacheStats() {
    return MasterMetricManager::instance().calculate_cache_stats();
}

tl::expected<bool, ErrorCode> WrappedMasterService::ExistKey(
    const std::string& key, const std::string& tenant_id) {
    return execute_rpc(
        "ExistKey",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.ExistKey(
                                             key, resolved_tenant_id);
                                     });
        },
        [&](auto& timer) { timer.LogRequest("key=", key); },
        [] { MasterMetricManager::instance().inc_exist_key_requests(); },
        [] { MasterMetricManager::instance().inc_exist_key_failures(); });
}

void WrappedMasterService::HandleBatchExistKey(BatchExistContext context,
                                               std::vector<std::string> keys,
                                               const std::string& tenant_id) {
    const size_t total_keys = keys.size();
    if (total_keys <= batch_exist_max_inline_keys_) {
        context.response_msg(BatchExistKey(keys, tenant_id));
        return;
    }

    MasterMetricManager::instance().inc_batch_exist_key_requests(total_keys);
    auto tenant = ResolveRequestTenantId(master_service_.IsTenantQuotaEnabled()
                                             ? std::string_view(tenant_id)
                                             : TenantId::kDefaultValue);
    if (!tenant) {
        RejectBatchExist(context, total_keys, tenant.error(), nullptr);
        return;
    }
    auto term = master_service_.CaptureBatchExistTerm();
    if (!term) {
        RejectBatchExist(context, total_keys, term.error(),
                         kBatchExistNotServing);
        return;
    }
    const char* refused = nullptr;
    {
        std::lock_guard<std::mutex> lock(batch_exist_mutex_);
        if (!batch_exist_accepting_) {
            refused = kBatchExistNotServing;
        } else if (batch_exist_queue_.size() >= kMaxQueuedBatchExistRequests) {
            refused = kBatchExistQueueFull;
        } else {
            batch_exist_queue_.push_back(BatchExistRequest{
                std::move(context), std::move(keys), std::move(*tenant),
                std::move(*term), std::chrono::steady_clock::now()});
        }
    }
    if (refused == nullptr) {
        batch_exist_work_cv_.notify_one();
        return;
    }
    RejectBatchExist(context, total_keys,
                     refused == kBatchExistQueueFull
                         ? ErrorCode::TASK_PENDING_LIMIT_EXCEEDED
                         : ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS,
                     refused);
}

std::vector<tl::expected<bool, ErrorCode>> WrappedMasterService::BatchExistKey(
    const std::vector<std::string>& keys, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchExistKey");
    const size_t total_keys = keys.size();
    timer.LogRequest("keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_exist_key_requests(total_keys);

    auto result = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchExistKey(keys, resolved_tenant_id);
        });

    RecordBatchExistResult(keys, result, timer);
    return result;
}

tl::expected<
    std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
    ErrorCode>
WrappedMasterService::BatchQueryIp(const std::vector<UUID>& client_ids) {
    ScopedVLogTimer timer(1, "BatchQueryIp");
    const size_t total_client_ids = client_ids.size();
    timer.LogRequest("client_ids_count=", total_client_ids);
    MasterMetricManager::instance().inc_batch_query_ip_requests(
        total_client_ids);

    auto result = master_service_.BatchQueryIp(client_ids);

    size_t failure_count = 0;
    if (!result.has_value()) {
        failure_count = total_client_ids;
    } else {
        for (size_t i = 0; i < client_ids.size(); ++i) {
            const auto& client_id = client_ids[i];
            if (result.value().find(client_id) == result.value().end()) {
                failure_count++;
                VLOG(1) << "BatchQueryIp failed for client_id[" << i << "] '"
                        << client_id << "': not found in results";
            }
        }
    }

    if (failure_count == total_client_ids) {
        MasterMetricManager::instance().inc_batch_query_ip_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_query_ip_partial_success(
            failure_count);
    }

    timer.LogResponse("total=", total_client_ids,
                      ", success=", total_client_ids - failure_count,
                      ", failures=", failure_count);
    return result;
}

tl::expected<std::vector<std::string>, ErrorCode>
WrappedMasterService::BatchReplicaClear(
    const std::vector<std::string>& object_keys, const UUID& client_id,
    const std::string& segment_name) {
    ScopedVLogTimer timer(1, "BatchReplicaClear");
    const size_t total_keys = object_keys.size();
    timer.LogRequest("object_keys_count=", total_keys,
                     ", client_id=", client_id,
                     ", segment_name=", segment_name);
    MasterMetricManager::instance().inc_batch_replica_clear_requests(
        total_keys);

    auto result =
        master_service_.BatchReplicaClear(object_keys, client_id, segment_name);

    size_t failure_count = 0;
    if (!result.has_value()) {
        failure_count = total_keys;
        LOG(WARNING) << "BatchReplicaClear failed: "
                     << toString(result.error());
    } else {
        const size_t cleared_count = result.value().size();
        failure_count = total_keys - cleared_count;
        timer.LogResponse("total=", total_keys, ", cleared=", cleared_count,
                          ", failed=", failure_count);
    }

    if (failure_count == total_keys) {
        MasterMetricManager::instance().inc_batch_replica_clear_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_replica_clear_partial_success(
            failure_count);
    }

    timer.LogResponseExpected(result);
    return result;
}

void WrappedMasterService::GetReplicaListByRegex(
    coro_rpc::context<RegexReplicaListResult> context, const std::string& str,
    const std::string& tenant_id) {
    VLOG(1) << "GetReplicaListByRegex Regex=" << str;
    MasterMetricManager::instance().inc_get_replica_list_by_regex_requests();
    auto reply =
        ReplyThroughContext(std::move(context), "GetReplicaListByRegex", [] {
            MasterMetricManager::instance()
                .inc_get_replica_list_by_regex_failures();
        });
    auto tenant = ResolveRequestTenantId(master_service_.IsTenantQuotaEnabled()
                                             ? std::string_view(tenant_id)
                                             : TenantId::kDefaultValue);
    if (!tenant) {
        reply(tl::make_unexpected(tenant.error()));
        return;
    }
    master_service_.GetReplicaListByRegexAsync(str, tenant.value(),
                                               std::move(reply));
}

tl::expected<GetReplicaListResponse, ErrorCode>
WrappedMasterService::GetReplicaList(const std::string& key,
                                     const std::string& tenant_id) {
    return execute_rpc(
        "GetReplicaList",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.GetReplicaList(
                                             key, resolved_tenant_id);
                                     });
        },
        [&](auto& timer) { timer.LogRequest("key=", key); },
        [] { MasterMetricManager::instance().inc_get_replica_list_requests(); },
        [] {
            MasterMetricManager::instance().inc_get_replica_list_failures();
        });
}

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
WrappedMasterService::BatchGetReplicaList(const std::vector<std::string>& keys,
                                          const std::string& tenant_id) {
    return BatchGetReplicaListCounted("BatchGetReplicaList", keys, tenant_id,
                                      nullptr);
}

BatchGetReplicaListEcResponse WrappedMasterService::BatchGetReplicaListEc(
    const std::vector<std::string>& keys, const std::string& tenant_id) {
    BatchGetReplicaListEcResponse response;
    response.replicas = BatchGetReplicaListCounted("BatchGetReplicaListEc",
                                                   keys, tenant_id, &response);
    return response;
}

tl::expected<EcHeartbeatResponse, ErrorCode> WrappedMasterService::EcHeartbeat(
    const EcHeartbeatRequest& request) {
    ScopedVLogTimer timer(1, "EcHeartbeat");
    timer.LogRequest("client_id=", request.client_id, ", full=", request.full,
                     ", page=", request.page, ", pages=", request.pages,
                     ", events=", request.events.size(),
                     ", results=", request.results.size(),
                     ", parities=", request.parities.size());
    auto result = master_service_.EcHeartbeat(request);
    if (result.has_value()) {
        timer.LogResponse("enabled=", result->enabled,
                          ", need_full=", result->need_full,
                          ", tasks=", result->tasks.size());
    } else {
        timer.LogResponse("error=", toString(result.error()));
    }
    return result;
}

tl::expected<std::vector<int64_t>, ErrorCode>
WrappedMasterService::EcStripeIdle(const std::vector<EcStripeId>& stripes) {
    ScopedVLogTimer timer(1, "EcStripeIdle");
    timer.LogRequest("stripes=", stripes.size());
    auto result = master_service_.EcStripeIdle(stripes);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::vector<uint8_t>, ErrorCode>
WrappedMasterService::ReplaceLocalDisk(const ReplaceLocalDiskRequest& request) {
    ScopedVLogTimer timer(1, "ReplaceLocalDisk");
    timer.LogRequest("client_id=", request.client_id,
                     ", from_client_id=", request.from_client_id,
                     ", from_bucket_id=", request.from_bucket_id,
                     ", items=", request.items.size());
    auto result = WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                        ? std::string_view(request.tenant_id)
                                        : TenantId::kDefaultValue,
                                    [&](const TenantId& tenant_id) {
                                        return master_service_.ReplaceLocalDisk(
                                            request, tenant_id);
                                    });
    if (result.has_value()) {
        timer.LogResponse("results=", result->size());
    } else {
        timer.LogResponse("error=", toString(result.error()));
    }
    return result;
}

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
WrappedMasterService::BatchGetReplicaListCounted(
    const char* rpc_name, const std::vector<std::string>& keys,
    const std::string& tenant_id, BatchGetReplicaListEcResponse* ec) {
    ScopedVLogTimer timer(1, rpc_name);
    const size_t total_keys = keys.size();
    timer.LogRequest("keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_get_replica_list_requests(
        total_keys);

    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>> results;
    results.reserve(keys.size());
    if (ec != nullptr) {
        // One (empty) per key also when the tenant is refused.
        ec->locations.assign(keys.size(), {});
    }

    results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            if (ec == nullptr) {
                return master_service_.BatchGetReplicaList(keys,
                                                           resolved_tenant_id);
            }
            auto response =
                master_service_.BatchGetReplicaListEc(keys, resolved_tenant_id);
            ec->locations = std::move(response.locations);
            ec->stripes = std::move(response.stripes);
            ec->peers = std::move(response.peers);
            return std::move(response.replicas);
        });

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            if (error == ErrorCode::OBJECT_NOT_FOUND ||
                error == ErrorCode::REPLICA_IS_NOT_READY) {
                VLOG(1) << rpc_name << " failed for key[" << i << "] '"
                        << keys[i] << "': " << toString(error);
            } else {
                LOG(ERROR) << rpc_name << " failed for key[" << i << "] '"
                           << keys[i] << "': " << toString(error);
            }
        }
    }

    if (failure_count == total_keys) {
        MasterMetricManager::instance().inc_batch_get_replica_list_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance()
            .inc_batch_get_replica_list_partial_success(failure_count);
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
WrappedMasterService::BatchGetReplicaListForAdmin(
    const std::vector<std::string>& keys, const std::string& tenant_id) {
    return WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchGetReplicaListForAdmin(
                keys, resolved_tenant_id);
        });
}

tl::expected<GetReplicaListResponse, ErrorCode>
WrappedMasterService::GetReplicaListForAdmin(const std::string& key,
                                             const std::string& tenant_id) {
    return execute_rpc(
        "GetReplicaListForAdmin",
        [&] {
            return WithRequestTenant(
                master_service_.IsTenantQuotaEnabled()
                    ? std::string_view(tenant_id)
                    : TenantId::kDefaultValue,
                [&](const TenantId& resolved_tenant_id) {
                    return master_service_.GetReplicaListForAdmin(
                        key, resolved_tenant_id);
                });
        },
        [&](auto& timer) { timer.LogRequest("key=", key); }, [] {}, [] {});
}

tl::expected<std::vector<Replica::Descriptor>, ErrorCode>
WrappedMasterService::PutStart(const UUID& client_id, const std::string& key,
                               const uint64_t slice_length,
                               const ReplicateConfig& config,
                               const std::string& tenant_id) {
    return execute_rpc(
        "PutStart",
        [&] {
            return WithWriteTenant(tenant_id,
                                   master_service_.IsTenantQuotaEnabled(),
                                   [&](const TenantId& resolved_tenant_id) {
                                       return master_service_.PutStart(
                                           client_id, key, resolved_tenant_id,
                                           slice_length, config);
                                   });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", slice_length=", slice_length);
        },
        [&] { MasterMetricManager::instance().inc_put_start_requests(); },
        [] { MasterMetricManager::instance().inc_put_start_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::PutEnd(
    const UUID& client_id, const ObjectMeta& object_meta,
    ReplicaType replica_type, const std::string& tenant_id) {
    return execute_rpc(
        "PutEnd",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.PutEnd(
                                             client_id, object_meta,
                                             resolved_tenant_id, replica_type);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", object_meta.key,
                             ", replica_type=", replica_type);
        },
        [] { MasterMetricManager::instance().inc_put_end_requests(); },
        [] { MasterMetricManager::instance().inc_put_end_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::PutRevoke(
    const UUID& client_id, const std::string& key, ReplicaType replica_type,
    const std::string& tenant_id) {
    return execute_rpc(
        "PutRevoke",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.PutRevoke(
                                             client_id, key, resolved_tenant_id,
                                             replica_type);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", replica_type=", replica_type);
        },
        [] { MasterMetricManager::instance().inc_put_revoke_requests(); },
        [] { MasterMetricManager::instance().inc_put_revoke_failures(); });
}

std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
WrappedMasterService::BatchPutStart(const UUID& client_id,
                                    const std::vector<std::string>& keys,
                                    const std::vector<uint64_t>& slice_lengths,
                                    const ReplicateConfig& config,
                                    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchPutStart");
    const size_t total_keys = keys.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_put_start_requests(total_keys);

    std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
        results;
    results.reserve(keys.size());
    auto resolved_tenant_id = ResolveTenantIdForWrite(
        tenant_id, master_service_.IsTenantQuotaEnabled());

    if (keys.size() != slice_lengths.size()) {
        LOG(ERROR) << "BatchPutStart: keys.size()=" << keys.size()
                   << " != slice_lengths.size()=" << slice_lengths.size();
        results.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    } else if (config.group_ids.has_value() &&
               config.group_ids->size() != keys.size()) {
        LOG(ERROR) << "BatchPutStart: group_ids.size()="
                   << config.group_ids->size()
                   << " != keys.size()=" << keys.size();
        results.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    } else if (!resolved_tenant_id) {
        results.assign(keys.size(),
                       tl::make_unexpected(resolved_tenant_id.error()));
    } else if (config.prefer_alloc_in_same_node) {
        ReplicateConfig new_config = config;
        for (size_t i = 0; i < keys.size(); ++i) {
            auto key_config = new_config.ForSingleKey(i);
            auto result = master_service_.PutStart(
                client_id, keys[i], resolved_tenant_id.value(),
                slice_lengths[i], key_config);
            results.emplace_back(result);
            if ((i == 0) && result.has_value()) {
                // The first memory replica: a cross-host second replica,
                // listed after it, is on another node by design.
                std::string preferred_segment;
                for (const auto& replica : result.value()) {
                    if (replica.is_memory_replica()) {
                        const auto& handles =
                            replica.get_memory_descriptor().buffer_descriptor;
                        if (!handles.transport_endpoint_.empty()) {
                            preferred_segment = handles.transport_endpoint_;
                            break;
                        }
                    }
                }
                if (!preferred_segment.empty()) {
                    new_config.preferred_segment = preferred_segment;
                }
            }
        }
    } else {
        for (size_t i = 0; i < keys.size(); ++i) {
            auto key_config = config.ForSingleKey(i);
            results.emplace_back(master_service_.PutStart(
                client_id, keys[i], resolved_tenant_id.value(),
                slice_lengths[i], key_config));
        }
    }

    size_t failure_count = 0;
    int no_available_handle_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            if (error == ErrorCode::OBJECT_ALREADY_EXISTS) {
                VLOG(1) << "BatchPutStart failed for key[" << i << "] '"
                        << keys[i] << "': " << toString(error);
            } else if (error == ErrorCode::NO_AVAILABLE_HANDLE) {
                no_available_handle_count++;
            } else {
                LOG(ERROR) << "BatchPutStart failed for key[" << i << "] '"
                           << keys[i] << "': " << toString(error);
            }
        }
    }

    if (no_available_handle_count > 0) {
        LOG(WARNING) << "BatchPutStart failed for " << no_available_handle_count
                     << " keys" << PUT_NO_SPACE_HELPER_STR;
    }

    if (failure_count == total_keys) {
        MasterMetricManager::instance().inc_batch_put_start_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_put_start_partial_success(
            failure_count);
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

std::vector<tl::expected<void, ErrorCode>> WrappedMasterService::BatchPutEnd(
    const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
    ReplicaType replica_type, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchPutEnd");
    const size_t total_keys = object_metas.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_put_end_requests(total_keys);

    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        object_metas.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchPutEnd(
                client_id, object_metas, resolved_tenant_id, replica_type);
        });

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            LOG(ERROR) << "BatchPutEnd failed for key[" << i << "] '"
                       << object_metas[i].key << "': " << toString(error);
        }
    }

    if (failure_count == total_keys) {
        MasterMetricManager::instance().inc_batch_put_end_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_put_end_partial_success(
            failure_count);
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

std::vector<tl::expected<void, ErrorCode>> WrappedMasterService::BatchPutRevoke(
    const UUID& client_id, const std::vector<std::string>& keys,
    ReplicaType replica_type, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchPutRevoke");
    const size_t total_keys = keys.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_put_revoke_requests(total_keys);

    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            std::vector<tl::expected<void, ErrorCode>> batch_results;
            batch_results.reserve(keys.size());
            for (const auto& key : keys) {
                batch_results.emplace_back(master_service_.PutRevoke(
                    client_id, key, resolved_tenant_id, replica_type));
            }
            return batch_results;
        });

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            LOG(ERROR) << "BatchPutRevoke failed for key[" << i << "] '"
                       << keys[i] << "': " << toString(error);
        }
    }

    if (failure_count == total_keys) {
        MasterMetricManager::instance().inc_batch_put_revoke_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_put_revoke_partial_success(
            failure_count);
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

tl::expected<std::vector<Replica::Descriptor>, ErrorCode>
WrappedMasterService::UpsertStart(const UUID& client_id, const std::string& key,
                                  const uint64_t slice_length,
                                  const ReplicateConfig& config,
                                  const std::string& tenant_id) {
    return execute_rpc(
        "UpsertStart",
        [&] {
            return WithWriteTenant(tenant_id,
                                   master_service_.IsTenantQuotaEnabled(),
                                   [&](const TenantId& resolved_tenant_id) {
                                       return master_service_.UpsertStart(
                                           client_id, key, resolved_tenant_id,
                                           slice_length, config);
                                   });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", slice_length=", slice_length);
        },
        [&] { MasterMetricManager::instance().inc_put_start_requests(); },
        [] { MasterMetricManager::instance().inc_put_start_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::UpsertEnd(
    const UUID& client_id, const ObjectMeta& object_meta,
    ReplicaType replica_type, const std::string& tenant_id) {
    return execute_rpc(
        "UpsertEnd",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.UpsertEnd(
                                             client_id, object_meta,
                                             resolved_tenant_id, replica_type);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", object_meta.key,
                             ", replica_type=", replica_type);
        },
        [] { MasterMetricManager::instance().inc_put_end_requests(); },
        [] { MasterMetricManager::instance().inc_put_end_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::UpsertRevoke(
    const UUID& client_id, const std::string& key, ReplicaType replica_type,
    const std::string& tenant_id) {
    return execute_rpc(
        "UpsertRevoke",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.UpsertRevoke(
                                             client_id, key, resolved_tenant_id,
                                             replica_type);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", replica_type=", replica_type);
        },
        [] { MasterMetricManager::instance().inc_put_revoke_requests(); },
        [] { MasterMetricManager::instance().inc_put_revoke_failures(); });
}

std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
WrappedMasterService::BatchUpsertStart(
    const UUID& client_id, const std::vector<std::string>& keys,
    const std::vector<uint64_t>& slice_lengths, const ReplicateConfig& config,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchUpsertStart");
    const size_t total_keys = keys.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_put_start_requests(total_keys);

    std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
        results;
    if (keys.size() != slice_lengths.size()) {
        LOG(ERROR) << "BatchUpsertStart: keys.size()=" << keys.size()
                   << " != slice_lengths.size()=" << slice_lengths.size();
        results.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    } else if (config.group_ids.has_value() &&
               config.group_ids->size() != keys.size()) {
        LOG(ERROR) << "BatchUpsertStart: group_ids.size()="
                   << config.group_ids->size()
                   << " != keys.size()=" << keys.size();
        results.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    } else if (auto resolved_tenant_id = ResolveTenantIdForWrite(
                   tenant_id, master_service_.IsTenantQuotaEnabled());
               !resolved_tenant_id) {
        results.assign(keys.size(),
                       tl::make_unexpected(resolved_tenant_id.error()));
    } else {
        results = master_service_.BatchUpsertStart(
            client_id, keys, resolved_tenant_id.value(), slice_lengths, config);
    }

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            LOG(ERROR) << "BatchUpsertStart failed for key[" << i << "] '"
                       << keys[i] << "': " << toString(error);
        }
    }

    if (failure_count == total_keys) {
        MasterMetricManager::instance().inc_batch_put_start_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_put_start_partial_success(
            failure_count);
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

std::vector<tl::expected<void, ErrorCode>> WrappedMasterService::BatchUpsertEnd(
    const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchUpsertEnd");
    const size_t total_keys = object_metas.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_put_end_requests(total_keys);

    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        object_metas.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchUpsertEnd(client_id, object_metas,
                                                  resolved_tenant_id);
        });

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            LOG(ERROR) << "BatchUpsertEnd failed for key[" << i << "] '"
                       << object_metas[i].key << "': " << toString(error);
        }
    }

    if (failure_count == total_keys) {
        MasterMetricManager::instance().inc_batch_put_end_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_put_end_partial_success(
            failure_count);
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

std::vector<tl::expected<void, ErrorCode>>
WrappedMasterService::BatchUpsertRevoke(const UUID& client_id,
                                        const std::vector<std::string>& keys,
                                        const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchUpsertRevoke");
    const size_t total_keys = keys.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_put_revoke_requests(total_keys);

    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchUpsertRevoke(client_id, keys,
                                                     resolved_tenant_id);
        });

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            LOG(ERROR) << "BatchUpsertRevoke failed for key[" << i << "] '"
                       << keys[i] << "': " << toString(error);
        }
    }

    if (failure_count == total_keys) {
        MasterMetricManager::instance().inc_batch_put_revoke_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_put_revoke_partial_success(
            failure_count);
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

tl::expected<void, ErrorCode> WrappedMasterService::Remove(
    const std::string& key, bool force, const std::string& tenant_id) {
    return execute_rpc(
        "Remove",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.Remove(
                                             key, resolved_tenant_id, force);
                                     });
        },
        [&](auto& timer) { timer.LogRequest("key=", key, ", force=", force); },
        [] { MasterMetricManager::instance().inc_remove_requests(); },
        [] { MasterMetricManager::instance().inc_remove_failures(); });
}

void WrappedMasterService::RemoveByRegex(
    coro_rpc::context<tl::expected<long, ErrorCode>> context,
    const std::string& str, bool force, const std::string& tenant_id) {
    VLOG(1) << "RemoveByRegex regex=" << str << ", force=" << force;
    MasterMetricManager::instance().inc_remove_by_regex_requests();
    auto reply = ReplyThroughContext(std::move(context), "RemoveByRegex", [] {
        MasterMetricManager::instance().inc_remove_by_regex_failures();
    });
    auto tenant = ResolveRequestTenantId(master_service_.IsTenantQuotaEnabled()
                                             ? std::string_view(tenant_id)
                                             : TenantId::kDefaultValue);
    if (!tenant) {
        reply(tl::make_unexpected(tenant.error()));
        return;
    }
    master_service_.RemoveByRegexAsync(str, tenant.value(), force,
                                       std::move(reply));
}

void WrappedMasterService::RemoveAll(coro_rpc::context<long> context,
                                     bool force, const std::string& tenant_id) {
    VLOG(1) << "RemoveAll action=remove_all_objects, force=" << force
            << ", tenant_id=" << tenant_id;
    MasterMetricManager::instance().inc_remove_all_requests();
    auto reply = [context](tl::expected<long, ErrorCode> result) mutable {
        if (!result) {
            // Answering 0 would read as "nothing to remove", and the client
            // would go on to clear its local storage. Fail the call like an
            // unreachable master instead; the client maps it to RPC_FAIL.
            context.response_error(coro_rpc::errc::io_error,
                                   toString(result.error()));
            return;
        }
        VLOG(1) << "RemoveAll items_removed=" << *result;
        context.response_msg(*result);
    };
    // Empty tenant_id => clear ALL tenants (broadcast SSD signal to every
    // client, overlapping with metadata deletion). A specific tenant_id =>
    // scoped clear (only signal clients owning that tenant's disk replicas).
    if (tenant_id.empty()) {
        master_service_.RemoveAllAsync(force, std::move(reply));
        return;
    }
    auto resolved_tenant_id = ResolveRequestTenantId(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue);
    if (!resolved_tenant_id) {
        // Keep the legacy scalar wire result, as RemoveAllObjects does.
        LOG(WARNING) << "RemoveAll rejected an invalid tenant id";
        reply(0L);
        return;
    }
    master_service_.RemoveAllAsync(*resolved_tenant_id, force,
                                   std::move(reply));
}

tl::expected<long, ErrorCode> WrappedMasterService::RemoveAllObjects(
    bool force, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "RemoveAll");
    timer.LogRequest("action=remove_all_objects, force=", force,
                     ", tenant_id=", tenant_id);
    MasterMetricManager::instance().inc_remove_all_requests();
    // MasterService::RemoveAll answers 0 when Simple HA rejects the call, so
    // the gate is read before and after it: a rejected call is reported as
    // such rather than as "nothing removed".
    const auto not_serving = [&]() -> tl::expected<long, ErrorCode> {
        timer.LogResponse("error=",
                          toString(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    };
    if (!master_service_.SimpleHAServeAllowed()) {
        return not_serving();
    }
    long result = 0;
    // Empty tenant_id => clear ALL tenants (broadcast SSD signal to every
    // client, overlapping with metadata deletion). A specific tenant_id =>
    // scoped clear (only signal clients owning that tenant's disk replicas).
    if (tenant_id.empty()) {
        result = master_service_.RemoveAll(force);
    } else {
        auto resolved_tenant_id = ResolveRequestTenantId(
            master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                                   : TenantId::kDefaultValue);
        if (!resolved_tenant_id) {
            // Keep the legacy scalar wire result; unlike the other
            // tenant-bearing RPCs, RemoveAll cannot propagate an ErrorCode
            // without a wire change.
            LOG(WARNING) << "RemoveAll rejected an invalid tenant id";
            timer.LogResponse("error=", toString(resolved_tenant_id.error()));
            return 0;
        }
        result = master_service_.RemoveAll(*resolved_tenant_id, force);
    }
    if (result == 0 && !master_service_.SimpleHAServeAllowed()) {
        return not_serving();
    }
    timer.LogResponse("items_removed=", result);
    return result;
}

std::vector<tl::expected<void, ErrorCode>> WrappedMasterService::BatchRemove(
    const std::vector<std::string>& keys, bool force,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchRemove");
    const size_t total_keys = keys.size();
    timer.LogRequest("keys_count=", total_keys, ", force=", force);
    MasterMetricManager::instance().inc_remove_requests(total_keys);

    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchRemove(keys, resolved_tenant_id, force);
        });

    size_t failure_count = 0;
    for (const auto& result : results) {
        if (!result.has_value()) {
            failure_count++;
        }
    }
    if (failure_count > 0) {
        MasterMetricManager::instance().inc_remove_failures(failure_count);
    }

    timer.LogResponse("total=", total_keys, ", failures=", failure_count);
    return results;
}

tl::expected<void, ErrorCode> WrappedMasterService::MountSegment(
    const Segment& segment, const UUID& client_id) {
    return execute_rpc(
        "MountSegment",
        [&] { return master_service_.MountSegment(segment, client_id); },
        [&](auto& timer) {
            timer.LogRequest("base=", segment.base, ", size=", segment.size,
                             ", segment_name=", segment.name,
                             ", id=", segment.id);
        },
        [] { MasterMetricManager::instance().inc_mount_segment_requests(); },
        [] { MasterMetricManager::instance().inc_mount_segment_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::MountNoFSegment(
    const NoFSegment& segment, const UUID& client_id) {
    return execute_rpc(
        "MountNoFSegment",
        [&] { return master_service_.MountNoFSegment(segment, client_id); },
        [&](auto& timer) {
            timer.LogRequest("NoF segment mount: ", "base=", segment.base,
                             ", size=", segment.size,
                             ", segment_name=", segment.name,
                             ", id=", segment.id);
        },
        [] {
            MasterMetricManager::instance().inc_mount_nof_segment_requests();
        },
        [] {
            MasterMetricManager::instance().inc_mount_nof_segment_failures();
        });
}

void WrappedMasterService::ReMountSegment(
    coro_rpc::context<tl::expected<void, ErrorCode>> context,
    const std::vector<Segment>& segments, const UUID& client_id) {
    VLOG(1) << "ReMountSegment segments_count=" << segments.size()
            << ", client_id=" << client_id;
    MasterMetricManager::instance().inc_remount_segment_requests();
    master_service_.ReMountSegmentAsync(
        segments, client_id,
        ReplyThroughContext(std::move(context), "ReMountSegment", [] {
            MasterMetricManager::instance().inc_remount_segment_failures();
        }));
}

tl::expected<void, ErrorCode> WrappedMasterService::ReMountNoFSegment(
    const std::vector<NoFSegment>& segments, const UUID& client_id) {
    return execute_rpc(
        "ReMountNoFSegment",
        [&] { return master_service_.ReMountNoFSegment(segments, client_id); },
        [&](auto& timer) {
            timer.LogRequest("NoF segment remount: ", "segments_count=",
                             segments.size(), ", client_id=", client_id);
        },
        [] {
            MasterMetricManager::instance().inc_remount_nof_segment_requests();
        },
        [] {
            MasterMetricManager::instance().inc_remount_nof_segment_failures();
        });
}

tl::expected<void, ErrorCode> WrappedMasterService::UnmountSegment(
    const UUID& segment_id, const UUID& client_id) {
    return execute_rpc(
        "UnmountSegment",
        [&] { return master_service_.UnmountSegment(segment_id, client_id); },
        [&](auto& timer) {
            timer.LogRequest("segment_id=", segment_id,
                             ", client_id=", client_id);
        },
        [] { MasterMetricManager::instance().inc_unmount_segment_requests(); },
        [] { MasterMetricManager::instance().inc_unmount_segment_failures(); });
}

void WrappedMasterService::GracefulUnmountSegment(
    coro_rpc::context<tl::expected<void, ErrorCode>> context,
    const UUID& segment_id, const UUID& client_id, uint64_t grace_period_ms) {
    VLOG(1) << "GracefulUnmountSegment segment_id=" << segment_id
            << ", client_id=" << client_id
            << ", grace_period_ms=" << grace_period_ms;
    MasterMetricManager::instance().inc_unmount_segment_requests();
    master_service_.GracefulUnmountSegmentAsync(
        segment_id, client_id, grace_period_ms,
        ReplyThroughContext(std::move(context), "GracefulUnmountSegment", [] {
            MasterMetricManager::instance().inc_unmount_segment_failures();
        }));
}

tl::expected<void, ErrorCode> WrappedMasterService::UnmountNoFSegment(
    const UUID& segment_id, const UUID& client_id) {
    return execute_rpc(
        "UnmountNoFSegment",
        [&] {
            return master_service_.UnmountNoFSegment(segment_id, client_id);
        },
        [&](auto& timer) {
            timer.LogRequest("NoF segment unmount: ", "segment_id=", segment_id,
                             ", client_id=", client_id);
        },
        [] {
            MasterMetricManager::instance().inc_unmount_nof_segment_requests();
        },
        [] {
            MasterMetricManager::instance().inc_unmount_nof_segment_failures();
        });
}

tl::expected<std::vector<NoFSegment>, ErrorCode>
WrappedMasterService::GetAllNoFSegments() {
    return execute_rpc(
        "GetAllNoFSegments",
        [&] { return master_service_.GetAllNoFSegments(); },
        [&](auto& timer) { timer.LogRequest("Get all NoF segments"); }, [] {},
        [] {});
}

tl::expected<std::vector<NoFSegmentOwnerInfo>, ErrorCode>
WrappedMasterService::GetNoFSegmentsByName(const std::string& segment_name) {
    return execute_rpc(
        "GetNoFSegmentsByName",
        [&] { return master_service_.GetNoFSegmentsByName(segment_name); },
        [&](auto& timer) { timer.LogRequest("segment_name=", segment_name); },
        [] {}, [] {});
}

tl::expected<CopyStartResponse, ErrorCode> WrappedMasterService::CopyStart(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    const std::string& src_segment,
    const std::vector<std::string>& tgt_segments) {
    return execute_rpc(
        "CopyStart",
        [&] {
            return WithWriteTenant(tenant_id,
                                   master_service_.IsTenantQuotaEnabled(),
                                   [&](const TenantId& resolved_tenant_id) {
                                       return master_service_.CopyStart(
                                           client_id, key, resolved_tenant_id,
                                           src_segment, tgt_segments);
                                   });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id,
                             ", src_segment=", src_segment,
                             ", tgt_segments_count=", tgt_segments.size());
        },
        [] { MasterMetricManager::instance().inc_copy_start_requests(); },
        [] { MasterMetricManager::instance().inc_copy_start_failures(); });
}

tl::expected<CopyStartResponse, ErrorCode>
WrappedMasterService::DynamicReplicaCopyStart(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    const std::string& src_segment,
    const std::vector<std::string>& tgt_segments,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    return execute_rpc(
        "DynamicReplicaCopyStart",
        [&] {
            return WithWriteTenant(
                tenant_id, master_service_.IsTenantQuotaEnabled(),
                [&](const TenantId& resolved_tenant_id) {
                    return master_service_.CopyStart(
                        client_id, key, resolved_tenant_id, src_segment,
                        tgt_segments, dynamic_replication_lease_id,
                        dynamic_replication_version_epoch);
                });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id,
                             ", src_segment=", src_segment,
                             ", tgt_segments_count=", tgt_segments.size());
        },
        [] { MasterMetricManager::instance().inc_copy_start_requests(); },
        [] { MasterMetricManager::instance().inc_copy_start_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::CopyEnd(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    return execute_rpc(
        "CopyEnd",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.CopyEnd(
                                             client_id, key,
                                             resolved_tenant_id);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id);
        },
        [] { MasterMetricManager::instance().inc_copy_end_requests(); },
        [] { MasterMetricManager::instance().inc_copy_end_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::DynamicReplicaCopyEnd(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    return execute_rpc(
        "DynamicReplicaCopyEnd",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.CopyEnd(
                                             client_id, key, resolved_tenant_id,
                                             dynamic_replication_lease_id,
                                             dynamic_replication_version_epoch);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id);
        },
        [] { MasterMetricManager::instance().inc_copy_end_requests(); },
        [] { MasterMetricManager::instance().inc_copy_end_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::CopyRevoke(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    return execute_rpc(
        "CopyRevoke",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.CopyRevoke(
                                             client_id, key,
                                             resolved_tenant_id);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id);
        },
        [] { MasterMetricManager::instance().inc_copy_revoke_requests(); },
        [] { MasterMetricManager::instance().inc_copy_revoke_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::DynamicReplicaCopyRevoke(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    return execute_rpc(
        "DynamicReplicaCopyRevoke",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.CopyRevoke(
                                             client_id, key, resolved_tenant_id,
                                             dynamic_replication_lease_id,
                                             dynamic_replication_version_epoch);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id);
        },
        [] { MasterMetricManager::instance().inc_copy_revoke_requests(); },
        [] { MasterMetricManager::instance().inc_copy_revoke_failures(); });
}

tl::expected<MoveStartResponse, ErrorCode> WrappedMasterService::MoveStart(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    const std::string& src_segment, const std::string& tgt_segment) {
    return execute_rpc(
        "MoveStart",
        [&] {
            return WithWriteTenant(tenant_id,
                                   master_service_.IsTenantQuotaEnabled(),
                                   [&](const TenantId& resolved_tenant_id) {
                                       return master_service_.MoveStart(
                                           client_id, key, resolved_tenant_id,
                                           src_segment, tgt_segment);
                                   });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id,
                             ", src_segment=", src_segment,
                             ", tgt_segment=", tgt_segment);
        },
        [] { MasterMetricManager::instance().inc_move_start_requests(); },
        [] { MasterMetricManager::instance().inc_move_start_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::MoveEnd(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    return execute_rpc(
        "MoveEnd",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.MoveEnd(
                                             client_id, key,
                                             resolved_tenant_id);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id);
        },
        [] { MasterMetricManager::instance().inc_move_end_requests(); },
        [] { MasterMetricManager::instance().inc_move_end_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::MoveRevoke(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    return execute_rpc(
        "MoveRevoke",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.MoveRevoke(
                                             client_id, key,
                                             resolved_tenant_id);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id);
        },
        [] { MasterMetricManager::instance().inc_move_revoke_requests(); },
        [] { MasterMetricManager::instance().inc_move_revoke_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::EvictDiskReplica(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    ReplicaType replica_type) {
    return execute_rpc(
        "EvictDiskReplica",
        [&] {
            return WithRequestTenant(
                master_service_.IsTenantQuotaEnabled()
                    ? std::string_view(tenant_id)
                    : TenantId::kDefaultValue,
                [&](const TenantId& resolved_tenant_id) {
                    return master_service_.EvictDiskReplica(
                        client_id, key, resolved_tenant_id, replica_type);
                });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id,
                             ", replica_type=", replica_type);
        },
        [] {
            MasterMetricManager::instance().inc_evict_disk_replica_requests();
        },
        [] {
            MasterMetricManager::instance().inc_evict_disk_replica_failures();
        });
}

tl::expected<void, ErrorCode> WrappedMasterService::ValidateOffloadTasks(
    const std::vector<OffloadTaskItem>& tasks) const {
    for (const auto& task : tasks) {
        auto tenant_id =
            ResolveRequestTenantId(master_service_.IsTenantQuotaEnabled()
                                       ? std::string_view(task.tenant_id)
                                       : TenantId::kDefaultValue);
        if (!tenant_id) {
            return tl::make_unexpected(tenant_id.error());
        }
    }
    return {};
}

void WrappedMasterService::BatchEvictDiskReplica(
    coro_rpc::context<std::vector<tl::expected<void, ErrorCode>>> context,
    const UUID& client_id, const std::vector<std::string>& keys,
    const std::string& tenant_id, ReplicaType replica_type) {
    VLOG(1) << "action=batch_evict_disk_replica, client_id=" << client_id
            << ", keys_count=" << keys.size() << ", tenant_id=" << tenant_id
            << ", replica_type=" << replica_type;
    MasterMetricManager::instance().inc_evict_disk_replica_requests();

    auto tenant = ResolveRequestTenantId(master_service_.IsTenantQuotaEnabled()
                                             ? std::string_view(tenant_id)
                                             : TenantId::kDefaultValue);
    if (!tenant) {
        MasterMetricManager::instance().inc_evict_disk_replica_failures();
        context.response_msg(std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::make_unexpected(tenant.error())));
        return;
    }
    // The master logs one line per request when it is processed (keys
    // unknown to the master are routine), not one per key (up to about
    // 500 K).
    master_service_.BatchEvictDiskReplicaAsync(
        client_id, keys, tenant.value(), replica_type,
        [context](std::vector<tl::expected<void, ErrorCode>> results) mutable {
            for (const auto& result : results) {
                if (!result.has_value() &&
                    result.error() != ErrorCode::OBJECT_NOT_FOUND) {
                    MasterMetricManager::instance()
                        .inc_evict_disk_replica_failures();
                    break;
                }
            }
            context.response_msg(std::move(results));
        });
}

void WrappedMasterService::BatchEvictDiskReplicaIfIdle(
    coro_rpc::context<BatchEvictIfIdleResponse> context, const UUID& client_id,
    const std::vector<std::string>& keys,
    const std::vector<uint32_t>& group_sizes, uint64_t min_idle_ms,
    const std::string& tenant_id, ReplicaType replica_type) {
    VLOG(1) << "action=batch_evict_disk_replica_if_idle, client_id="
            << client_id << ", keys_count=" << keys.size()
            << ", groups=" << group_sizes.size()
            << ", min_idle_ms=" << min_idle_ms << ", tenant_id=" << tenant_id;
    if (!keys.empty()) {
        MasterMetricManager::instance().inc_evict_disk_replica_requests();
    }
    auto tenant = ResolveRequestTenantId(master_service_.IsTenantQuotaEnabled()
                                             ? std::string_view(tenant_id)
                                             : TenantId::kDefaultValue);
    if (!tenant) {
        MasterMetricManager::instance().inc_evict_disk_replica_failures();
        BatchEvictIfIdleResponse response;
        response.results.assign(keys.size(), tenant.error());
        response.kept_idle_ms.assign(group_sizes.size(), -1);
        context.response_msg(std::move(response));
        return;
    }
    master_service_.BatchEvictDiskReplicaIfIdleAsync(
        client_id, keys, group_sizes, min_idle_ms, tenant.value(), replica_type,
        [context](BatchEvictIfIdleResponse response) mutable {
            for (const ErrorCode code : response.results) {
                if (code != ErrorCode::OK &&
                    code != ErrorCode::OBJECT_NOT_FOUND) {
                    MasterMetricManager::instance()
                        .inc_evict_disk_replica_failures();
                    break;
                }
            }
            context.response_msg(std::move(response));
        });
}

tl::expected<UUID, ErrorCode> WrappedMasterService::CreateCopyTask(
    const std::string& key, const std::string& tenant_id,
    const std::vector<std::string>& targets) {
    return execute_rpc(
        "CreateCopyTask",
        [&] {
            return WithWriteTenant(tenant_id,
                                   master_service_.IsTenantQuotaEnabled(),
                                   [&](const TenantId& resolved_tenant_id) {
                                       return master_service_.CreateCopyTask(
                                           key, resolved_tenant_id, targets);
                                   });
        },
        [&](auto& timer) {
            timer.LogRequest("key=", key, ", tenant_id=", tenant_id,
                             ", targets_size=", targets.size());
        },
        [] { MasterMetricManager::instance().inc_create_copy_task_requests(); },
        [] {
            MasterMetricManager::instance().inc_create_copy_task_failures();
        });
}

tl::expected<UUID, ErrorCode> WrappedMasterService::CreateMoveTask(
    const std::string& key, const std::string& tenant_id,
    const std::string& source, const std::string& target) {
    return execute_rpc(
        "CreateMoveTask",
        [&] {
            return WithWriteTenant(
                tenant_id, master_service_.IsTenantQuotaEnabled(),
                [&](const TenantId& resolved_tenant_id) {
                    return master_service_.CreateMoveTask(
                        key, resolved_tenant_id, source, target);
                });
        },
        [&](auto& timer) {
            timer.LogRequest("key=", key, ", tenant_id=", tenant_id,
                             ", source=", source, ", target=", target);
        },
        [] { MasterMetricManager::instance().inc_create_move_task_requests(); },
        [] {
            MasterMetricManager::instance().inc_create_move_task_failures();
        });
}

tl::expected<QueryTaskResponse, ErrorCode> WrappedMasterService::QueryTask(
    const UUID& task_id) {
    return execute_rpc(
        "QueryTask", [&] { return master_service_.QueryTask(task_id); },
        [&](auto& timer) { timer.LogRequest("task_id=", task_id); },
        [] { MasterMetricManager::instance().inc_query_task_requests(); },
        [] { MasterMetricManager::instance().inc_query_task_failures(); });
}

tl::expected<std::vector<TaskAssignment>, ErrorCode>
WrappedMasterService::FetchTasks(const UUID& client_id, size_t batch_size) {
    return execute_rpc(
        "FetchTasks",
        [&] { return master_service_.FetchTasks(client_id, batch_size); },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id,
                             ", batch_size=", batch_size);
        },
        [] { MasterMetricManager::instance().inc_fetch_tasks_requests(); },
        [] { MasterMetricManager::instance().inc_fetch_tasks_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::MarkTaskToComplete(
    const UUID& client_id, const TaskCompleteRequest& request) {
    return execute_rpc(
        "MarkTaskToComplete",
        [&] { return master_service_.MarkTaskToComplete(client_id, request); },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", task_id=", request.id);
        },
        [] { MasterMetricManager::instance().inc_update_task_requests(); },
        [] { MasterMetricManager::instance().inc_update_task_failures(); });
}

tl::expected<std::string, ErrorCode> WrappedMasterService::GetFsdir() {
    ScopedVLogTimer timer(1, "GetFsdir");
    timer.LogRequest("action=get_fsdir");

    auto result = master_service_.GetFsdir();

    timer.LogResponseExpected(result);
    return result;
}

tl::expected<GetStorageConfigResponse, ErrorCode>
WrappedMasterService::GetStorageConfig() {
    ScopedVLogTimer timer(1, "GetStorageConfig");
    timer.LogRequest("action=get_storage_config");

    auto result = master_service_.GetStorageConfig();

    timer.LogResponseExpected(result);
    return result;
}

tl::expected<PingResponse, ErrorCode> WrappedMasterService::Ping(
    const UUID& client_id) {
    ScopedVLogTimer timer(1, "Ping");
    timer.LogRequest("client_id=", client_id);

    MasterMetricManager::instance().inc_ping_requests();

    auto result = master_service_.Ping(client_id);

    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::string, ErrorCode> WrappedMasterService::ServiceReady() {
    return GetMooncakeStoreVersion();
}

void WrappedMasterService::PullWal(
    coro_rpc::context<tl::expected<SimpleHAPullWalResponse, ErrorCode>> context,
    const SimpleHAPullWalRequest& request) {
    // response_msg may be called from any thread: the reply is serialized
    // there and written on the connection's IO thread, or dropped if the
    // connection closed meanwhile.
    master_service_.PullWalAsync(
        request.session_id, request.from_seq, request.max_entries,
        request.wait_ms,
        [context](
            tl::expected<SimpleHAPullWalResponse, ErrorCode> result) mutable {
            context.response_msg(std::move(result));
        });
}

tl::expected<SimpleHABeginCheckpointResponse, ErrorCode>
WrappedMasterService::BeginCheckpoint() {
    return master_service_.BeginCheckpoint();
}

void WrappedMasterService::CheckpointChunk(
    coro_rpc::context<tl::expected<SimpleHACheckpointChunkResponse, ErrorCode>>
        context,
    const SimpleHACheckpointChunkRequest& request) {
    master_service_.CheckpointChunkAsync(
        request,
        [context](tl::expected<SimpleHACheckpointChunkResponse, ErrorCode>
                      result) mutable {
            context.response_msg(std::move(result));
        });
}

tl::expected<SimpleHAGetStateResponse, ErrorCode>
WrappedMasterService::GetState() {
    return master_service_.GetSimpleHAState();
}

TieredStorageUsageSnapshot WrappedMasterService::GetStorageUsageSnapshot()
    const {
    return master_service_.GetStorageUsageSnapshot();
}

tl::expected<std::vector<TenantQuotaSnapshot>, ErrorCode>
WrappedMasterService::ListTenantQuotaSnapshots() {
    if (!master_service_.IsTenantQuotaEnabled()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return master_service_.ListTenantQuotaSnapshots();
}

tl::expected<TenantQuotaSnapshot, ErrorCode>
WrappedMasterService::GetTenantQuotaSnapshot(const std::string& tenant_id) {
    if (!master_service_.IsTenantQuotaEnabled()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return WithRequestTenant(
        tenant_id,
        [&](const TenantId& resolved_tenant_id)
            -> tl::expected<TenantQuotaSnapshot, ErrorCode> {
            auto snapshot =
                master_service_.GetTenantQuotaSnapshot(resolved_tenant_id);
            if (!snapshot.has_value()) {
                return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
            }
            return snapshot.value();
        });
}

tl::expected<TenantQuotaSnapshot, ErrorCode>
WrappedMasterService::UpsertTenantQuotaPolicy(const std::string& tenant_id,
                                              uint64_t requested_quota_bytes) {
    if (!master_service_.IsTenantQuotaEnabled()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (tenant_id.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    TenantId resolved_tenant_id(tenant_id);
    if (!resolved_tenant_id.IsValid()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return master_service_.UpsertTenantQuotaPolicy(resolved_tenant_id,
                                                   requested_quota_bytes);
}

tl::expected<std::optional<TenantQuotaSnapshot>, ErrorCode>
WrappedMasterService::DeleteTenantQuotaPolicy(const std::string& tenant_id) {
    if (!master_service_.IsTenantQuotaEnabled()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (tenant_id.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    TenantId resolved_tenant_id(tenant_id);
    if (!resolved_tenant_id.IsValid()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return master_service_.DeleteTenantQuotaPolicy(resolved_tenant_id);
}

tl::expected<uint64_t, ErrorCode>
WrappedMasterService::GetTenantQuotaAllocatableCapacityBytes() {
    if (!master_service_.IsTenantQuotaEnabled()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return master_service_.GetTenantQuotaAllocatableCapacityBytes();
}

tl::expected<std::vector<std::string>, ErrorCode>
WrappedMasterService::GetAllKeysForAdmin() {
    // Compatibility endpoint: /get_all_keys historically listed only the
    // default tenant's keys.
    return master_service_.GetAllKeys(TenantId::Default());
}

tl::expected<std::vector<std::string>, ErrorCode>
WrappedMasterService::GetAllSegmentsForAdmin() {
    return master_service_.GetAllSegments();
}

tl::expected<std::vector<MasterService::SegmentDetailInfo>, ErrorCode>
WrappedMasterService::GetSegmentsDetailForAdmin() {
    return master_service_.GetSegmentsDetail();
}

tl::expected<std::pair<uint64_t, uint64_t>, ErrorCode>
WrappedMasterService::QuerySegmentForAdmin(const std::string& segment) {
    return master_service_.QuerySegments(segment);
}

tl::expected<void, ErrorCode> WrappedMasterService::MountLocalDiskSegment(
    const UUID& client_id, bool enable_offloading) {
    ScopedVLogTimer timer(1, "MountLocalDiskSegment");
    timer.LogRequest("action=mount_local_disk_segment");
    LOG(INFO) << "Mount local disk segment with client id is : " << client_id
              << ", enable offloading is: " << enable_offloading;
    auto result =
        master_service_.MountLocalDiskSegment(client_id, enable_offloading);

    timer.LogResponseExpected(result);
    return result;
}

void WrappedMasterService::UnmountLocalDiskSegment(
    coro_rpc::context<tl::expected<void, ErrorCode>> context,
    const UUID& client_id) {
    LOG(INFO) << "Unmount local disk segment with client id is : " << client_id;
    master_service_.UnmountLocalDiskSegmentAsync(
        client_id, ReplyThroughContext(std::move(context),
                                       "UnmountLocalDiskSegment", [] {}));
}

tl::expected<std::vector<OffloadTaskItem>, ErrorCode>
WrappedMasterService::OffloadObjectHeartbeat(const UUID& client_id,
                                             bool enable_offloading) {
    ScopedVLogTimer timer(1, "OffloadObjectHeartbeat");
    timer.LogRequest("action=offload_object_heartbeat");
    auto result =
        master_service_.OffloadObjectHeartbeat(client_id, enable_offloading);
    return result;
}

tl::expected<bool, ErrorCode> WrappedMasterService::PollRemoveAll(
    const UUID& client_id) {
    ScopedVLogTimer timer(1, "PollRemoveAll");
    timer.LogRequest("client_id=", client_id);
    auto result = master_service_.PollRemoveAll(client_id);
    timer.LogResponse("should_remove_all=",
                      result.has_value() ? result.value() : false);
    return result;
}

tl::expected<void, ErrorCode> WrappedMasterService::ReportSsdCapacity(
    const UUID& client_id, int64_t ssd_total_capacity_bytes) {
    ScopedVLogTimer timer(1, "ReportSsdCapacity");
    timer.LogRequest("client_id=", client_id,
                     ", ssd_total_capacity_bytes=", ssd_total_capacity_bytes);
    return master_service_.ReportSsdCapacity(client_id,
                                             ssd_total_capacity_bytes);
}

void WrappedMasterService::NotifyOffloadSuccess(
    coro_rpc::context<tl::expected<void, ErrorCode>> context,
    const UUID& client_id, const std::vector<OffloadTaskItem>& tasks,
    const std::vector<StorageObjectMetadata>& metadatas) {
    VLOG(1) << "action=notify_offload_success, client_id=" << client_id
            << ", tasks_count=" << tasks.size();
    if (auto valid = ValidateOffloadTasks(tasks); !valid) {
        context.response_msg(std::move(valid));
        return;
    }

    // response_msg may be called from any thread: the reply is serialized
    // there and written on the connection's IO thread, or dropped if the
    // connection closed meanwhile.
    master_service_.NotifyOffloadSuccessAsync(
        client_id, tasks, metadatas,
        [context](tl::expected<void, ErrorCode> result) mutable {
            context.response_msg(std::move(result));
        });
}

tl::expected<std::vector<PromotionTaskItem>, ErrorCode>
WrappedMasterService::PromotionObjectHeartbeat(const UUID& client_id) {
    ScopedVLogTimer timer(1, "PromotionObjectHeartbeat");
    timer.LogRequest("action=promotion_object_heartbeat");
    return master_service_.PromotionObjectHeartbeat(client_id);
}

tl::expected<PromotionAllocStartResponse, ErrorCode>
WrappedMasterService::PromotionAllocStart(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    uint64_t size, const std::vector<std::string>& preferred_segments) {
    ScopedVLogTimer timer(1, "PromotionAllocStart");
    timer.LogRequest("action=promotion_alloc_start");
    auto result = WithWriteTenant(
        tenant_id, master_service_.IsTenantQuotaEnabled(),
        [&](const TenantId& resolved_tenant_id) {
            return master_service_.PromotionAllocStart(
                client_id, key, resolved_tenant_id, size, preferred_segments);
        });
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> WrappedMasterService::NotifyPromotionSuccess(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "NotifyPromotionSuccess");
    timer.LogRequest("action=notify_promotion_success");
    auto result = WithRequestTenant(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        [&](const TenantId& resolved_tenant_id) {
            return master_service_.NotifyPromotionSuccess(client_id, key,
                                                          resolved_tenant_id);
        });
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> WrappedMasterService::NotifyPromotionFailure(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "NotifyPromotionFailure");
    timer.LogRequest("action=notify_promotion_failure");
    auto result = WithRequestTenant(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        [&](const TenantId& resolved_tenant_id) {
            return master_service_.NotifyPromotionFailure(client_id, key,
                                                          resolved_tenant_id);
        });
    timer.LogResponseExpected(result);
    return result;
}

std::vector<tl::expected<PromotionAllocStartResponse, ErrorCode>>
WrappedMasterService::BatchPromotionAllocStart(
    const UUID& client_id, const std::vector<PromotionTaskItem>& tasks,
    const std::vector<std::string>& preferred_segments) {
    ScopedVLogTimer timer(1, "BatchPromotionAllocStart");
    timer.LogRequest("action=batch_promotion_alloc_start, tasks_count=",
                     tasks.size());
    return master_service_.BatchPromotionAllocStart(client_id, tasks,
                                                    preferred_segments);
}

std::vector<tl::expected<void, ErrorCode>>
WrappedMasterService::BatchNotifyPromotionSuccess(
    const UUID& client_id, const std::vector<std::string>& keys,
    const std::vector<std::string>& tenant_ids) {
    ScopedVLogTimer timer(1, "BatchNotifyPromotionSuccess");
    timer.LogRequest("action=batch_notify_promotion_success, keys_count=",
                     keys.size());
    std::vector<tl::expected<void, ErrorCode>> results;
    if (keys.size() != tenant_ids.size()) {
        results.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
        return results;
    }
    const bool multi_tenants = master_service_.IsTenantQuotaEnabled();
    results.resize(keys.size());
    std::vector<size_t> valid_indices;
    std::vector<std::string> valid_keys;
    std::vector<TenantId> valid_tenants;
    valid_indices.reserve(keys.size());
    valid_keys.reserve(keys.size());
    valid_tenants.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        auto resolved = ResolveRequestTenantId(
            multi_tenants ? std::string_view(tenant_ids[i])
                          : TenantId::kDefaultValue);
        if (!resolved) {
            results[i] = tl::make_unexpected(resolved.error());
            continue;
        }
        valid_indices.push_back(i);
        valid_keys.push_back(keys[i]);
        valid_tenants.push_back(std::move(*resolved));
    }
    if (!valid_keys.empty()) {
        auto batch_results = master_service_.BatchNotifyPromotionSuccess(
            client_id, valid_keys, valid_tenants);
        for (size_t j = 0; j < valid_indices.size(); ++j) {
            results[valid_indices[j]] = std::move(batch_results[j]);
        }
    }
    return results;
}

std::vector<tl::expected<void, ErrorCode>>
WrappedMasterService::BatchNotifyPromotionFailure(
    const UUID& client_id, const std::vector<std::string>& keys,
    const std::vector<std::string>& tenant_ids) {
    ScopedVLogTimer timer(1, "BatchNotifyPromotionFailure");
    timer.LogRequest("action=batch_notify_promotion_failure, keys_count=",
                     keys.size());
    std::vector<tl::expected<void, ErrorCode>> results;
    if (keys.size() != tenant_ids.size()) {
        results.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
        return results;
    }
    const bool multi_tenants = master_service_.IsTenantQuotaEnabled();
    results.resize(keys.size());
    std::vector<size_t> valid_indices;
    std::vector<std::string> valid_keys;
    std::vector<TenantId> valid_tenants;
    valid_indices.reserve(keys.size());
    valid_keys.reserve(keys.size());
    valid_tenants.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        auto resolved = ResolveRequestTenantId(
            multi_tenants ? std::string_view(tenant_ids[i])
                          : TenantId::kDefaultValue);
        if (!resolved) {
            results[i] = tl::make_unexpected(resolved.error());
            continue;
        }
        valid_indices.push_back(i);
        valid_keys.push_back(keys[i]);
        valid_tenants.push_back(std::move(*resolved));
    }
    if (!valid_keys.empty()) {
        auto batch_results = master_service_.BatchNotifyPromotionFailure(
            client_id, valid_keys, valid_tenants);
        for (size_t j = 0; j < valid_indices.size(); ++j) {
            results[valid_indices[j]] = std::move(batch_results[j]);
        }
    }
    return results;
}

tl::expected<UUID, ErrorCode> WrappedMasterService::CreateDrainJob(
    const CreateDrainJobRequest& request) {
    return master_service_.CreateDrainJob(request);
}

tl::expected<QueryJobResponse, ErrorCode> WrappedMasterService::QueryDrainJob(
    const UUID& job_id) {
    return master_service_.QueryDrainJob(job_id);
}

tl::expected<void, ErrorCode> WrappedMasterService::CancelDrainJob(
    const UUID& job_id) {
    return master_service_.CancelDrainJob(job_id);
}

tl::expected<SegmentStatus, ErrorCode> WrappedMasterService::QuerySegmentStatus(
    const std::string& segment_name) {
    return master_service_.QuerySegmentStatus(segment_name);
}

tl::expected<SegmentStatus, ErrorCode>
WrappedMasterService::QuerySegmentStatusById(const UUID& segment_id) {
    return master_service_.QuerySegmentStatusById(segment_id);
}

bool WrappedMasterService::KvEventsEnabled() const {
    return master_service_.KvEventsEnabled();
}

KvEventPublisher::Stats WrappedMasterService::GetKvEventStats() const {
    return master_service_.GetKvEventStats();
}

tl::expected<void, ErrorCode> WrappedMasterService::RestoreFromStandby(
    const std::vector<StandbyObjectEntry>& objects,
    uint64_t initial_oplog_sequence_id,
    const std::vector<StandbySegmentInfo>& segments) {
    return master_service_.RestoreFromStandbySnapshot(
        objects, initial_oplog_sequence_id, segments);
}

void RegisterRpcService(
    coro_rpc::coro_rpc_server& server,
    mooncake::WrappedMasterService& wrapped_master_service) {
    RegisterClientRpcService(server, wrapped_master_service);
    RegisterSimpleHAReplicationRpcService(server, wrapped_master_service);
}

void RegisterSimpleHAReplicationRpcService(
    coro_rpc::coro_rpc_server& server,
    mooncake::WrappedMasterService& wrapped_master_service) {
    server.register_handler<&mooncake::WrappedMasterService::PullWal>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::BeginCheckpoint>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::CheckpointChunk>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::GetState>(
        &wrapped_master_service);
}

void RegisterClientRpcService(
    coro_rpc::coro_rpc_server& server,
    mooncake::WrappedMasterService& wrapped_master_service) {
    server.register_handler<&mooncake::WrappedMasterService::ExistKey>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::BatchQueryIp>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::BatchReplicaClear>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::GetReplicaListByRegex>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::GetReplicaList>(
        &wrapped_master_service);
    server
        .register_handler<&mooncake::WrappedMasterService::BatchGetReplicaList>(
            &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::BatchGetReplicaListEc>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::EcHeartbeat>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::EcStripeIdle>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::ReplaceLocalDisk>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::PutStart>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::PutEnd>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::PutRevoke>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::BatchPutStart>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::BatchPutEnd>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::BatchPutRevoke>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::UpsertStart>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::UpsertEnd>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::UpsertRevoke>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::BatchUpsertStart>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::BatchUpsertEnd>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::BatchUpsertRevoke>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::Remove>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::RemoveByRegex>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::RemoveAll>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::BatchRemove>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::MountSegment>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::MountNoFSegment>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::ReMountSegment>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::ReMountNoFSegment>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::UnmountSegment>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::GracefulUnmountSegment>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::UnmountNoFSegment>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::GetAllNoFSegments>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::GetNoFSegmentsByName>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::Ping>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::GetFsdir>(
        &wrapped_master_service);
    server
        .register_handler<&mooncake::WrappedMasterService::QuerySegmentStatus>(
            &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::QuerySegmentStatusById>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::GetStorageConfig>(
        &wrapped_master_service);
    server.register_handler<&WrappedMasterService::HandleBatchExistKey>(
        &wrapped_master_service,
        coro_rpc::func_id<&WrappedMasterService::BatchExistKey>());
    server.register_handler<&mooncake::WrappedMasterService::ServiceReady>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::MountLocalDiskSegment>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::UnmountLocalDiskSegment>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::OffloadObjectHeartbeat>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::ReportSsdCapacity>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::NotifyOffloadSuccess>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::PromotionObjectHeartbeat>(
        &wrapped_master_service);
    server
        .register_handler<&mooncake::WrappedMasterService::PromotionAllocStart>(
            &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::NotifyPromotionSuccess>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::NotifyPromotionFailure>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::BatchPromotionAllocStart>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::BatchNotifyPromotionSuccess>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::BatchNotifyPromotionFailure>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::CopyStart>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::DynamicReplicaCopyStart>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::CopyEnd>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::DynamicReplicaCopyEnd>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::CopyRevoke>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::DynamicReplicaCopyRevoke>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::MoveStart>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::MoveEnd>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::MoveRevoke>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::EvictDiskReplica>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::BatchEvictDiskReplica>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::BatchEvictDiskReplicaIfIdle>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::PollRemoveAll>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::CreateCopyTask>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::CreateMoveTask>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::QueryTask>(
        &wrapped_master_service);
    server.register_handler<&mooncake::WrappedMasterService::FetchTasks>(
        &wrapped_master_service);
    server
        .register_handler<&mooncake::WrappedMasterService::MarkTaskToComplete>(
            &wrapped_master_service);
}

}  // namespace mooncake
