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

// Copied from mooncake-store/src/types.cpp @ 5039f673 (ErrorCode only).
#include "mooncake_v2/common/error_code.h"

#include <unordered_map>

namespace mooncake::v2 {

const std::string& toString(ErrorCode errorCode) noexcept {
    static const std::unordered_map<ErrorCode, std::string> errorCodeMap = {
        {ErrorCode::OK, "OK"},
        {ErrorCode::INTERNAL_ERROR, "INTERNAL_ERROR"},
        {ErrorCode::BUFFER_OVERFLOW, "BUFFER_OVERFLOW"},
        {ErrorCode::SHARD_INDEX_OUT_OF_RANGE, "SHARD_INDEX_OUT_OF_RANGE"},
        {ErrorCode::SEGMENT_NOT_FOUND, "SEGMENT_NOT_FOUND"},
        {ErrorCode::SEGMENT_ALREADY_EXISTS, "SEGMENT_ALREADY_EXISTS"},
        {ErrorCode::CLIENT_NOT_FOUND, "CLIENT_NOT_FOUND"},
        {ErrorCode::NO_AVAILABLE_HANDLE, "NO_AVAILABLE_HANDLE"},
        {ErrorCode::INVALID_VERSION, "INVALID_VERSION"},
        {ErrorCode::INVALID_KEY, "INVALID_KEY"},
        {ErrorCode::WRITE_FAIL, "WRITE_FAIL"},
        {ErrorCode::INVALID_PARAMS, "INVALID_PARAMS"},
        {ErrorCode::ILLEGAL_CLIENT, "ILLEGAL_CLIENT"},
        {ErrorCode::INVALID_WRITE, "INVALID_WRITE"},
        {ErrorCode::INVALID_READ, "INVALID_READ"},
        {ErrorCode::INVALID_REPLICA, "INVALID_REPLICA"},
        {ErrorCode::REPLICA_IS_NOT_READY, "REPLICA_IS_NOT_READY"},
        {ErrorCode::OBJECT_NOT_FOUND, "OBJECT_NOT_FOUND"},
        {ErrorCode::OBJECT_ALREADY_EXISTS, "OBJECT_ALREADY_EXISTS"},
        {ErrorCode::OBJECT_HAS_LEASE, "OBJECT_HAS_LEASE"},
        {ErrorCode::LEASE_EXPIRED, "LEASE_EXPIRED"},
        {ErrorCode::OBJECT_HAS_REPLICATION_TASK, "OBJECT_HAS_REPLICATION_TASK"},
        {ErrorCode::OBJECT_NO_REPLICATION_TASK, "OBJECT_NO_REPLICATION_TASK"},
        {ErrorCode::REPLICA_NOT_FOUND, "REPLICA_NOT_FOUND"},
        {ErrorCode::REPLICA_ALREADY_EXISTS, "REPLICA_ALREADY_EXISTS"},
        {ErrorCode::REPLICA_IS_GONE, "REPLICA_IS_GONE"},
        {ErrorCode::OBJECT_REPLICA_BUSY, "OBJECT_REPLICA_BUSY"},
        {ErrorCode::TRANSFER_FAIL, "TRANSFER_FAIL"},
        {ErrorCode::CHECKSUM_MISMATCH, "CHECKSUM_MISMATCH"},
        {ErrorCode::RPC_FAIL, "RPC_FAIL"},
        {ErrorCode::RPC_TIMEOUT, "RPC_TIMEOUT"},
        {ErrorCode::ETCD_OPERATION_ERROR, "ETCD_OPERATION_ERROR"},
        {ErrorCode::ETCD_KEY_NOT_EXIST, "ETCD_KEY_NOT_EXIST"},
        {ErrorCode::ETCD_TRANSACTION_FAIL, "ETCD_TRANSACTION_FAIL"},
        {ErrorCode::ETCD_CTX_CANCELLED, "ETCD_CTX_CANCELLED"},
        {ErrorCode::OPLOG_ENTRY_NOT_FOUND, "OPLOG_ENTRY_NOT_FOUND"},
        {ErrorCode::K8S_LEASE_OPERATION_ERROR, "K8S_LEASE_OPERATION_ERROR"},
        {ErrorCode::K8S_LEASE_NOT_FOUND, "K8S_LEASE_NOT_FOUND"},
        {ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, "INCOMPLETE_OPLOG_CATCH_UP"},
        {ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS,
         "UNAVAILABLE_IN_CURRENT_STATUS"},
        {ErrorCode::UNAVAILABLE_IN_CURRENT_MODE, "UNAVAILABLE_IN_CURRENT_MODE"},
        {ErrorCode::NOT_SUPPORTED, "NOT_SUPPORTED"},
        {ErrorCode::FILE_NOT_FOUND, "FILE_NOT_FOUND"},
        {ErrorCode::FILE_OPEN_FAIL, "FILE_OPEN_FAIL"},
        {ErrorCode::FILE_READ_FAIL, "FILE_READ_FAIL"},
        {ErrorCode::FILE_WRITE_FAIL, "FILE_WRITE_FAIL"},
        {ErrorCode::FILE_INVALID_BUFFER, "FILE_INVALID_BUFFER"},
        {ErrorCode::FILE_LOCK_FAIL, "FILE_LOCK_FAIL"},
        {ErrorCode::FILE_INVALID_HANDLE, "FILE_INVALID_HANDLE"},
        {ErrorCode::BUCKET_NOT_FOUND, "BUCKET_NOT_FOUND"},
        {ErrorCode::BUCKET_ALREADY_EXISTS, "BUCKET_ALREADY_EXISTS"},
        {ErrorCode::KEYS_EXCEED_BUCKET_LIMIT, "KEYS_EXCEED_BUCKET_LIMIT"},
        {ErrorCode::KEYS_ULTRA_LIMIT, "KEYS_ULTRA_LIMIT"},
        {ErrorCode::UNABLE_OFFLOAD, "UNABLE_OFFLOAD"},
        {ErrorCode::UNABLE_OFFLOADING, "UNABLE_OFFLOADING"},
        {ErrorCode::SERIALIZE_UNSUPPORTED, "SERIALIZE_UNSUPPORTED"},
        {ErrorCode::SERIALIZE_FAIL, "SERIALIZE_FAIL"},
        {ErrorCode::DESERIALIZE_FAIL, "DESERIALIZE_FAIL"},
        {ErrorCode::PERSISTENT_FAIL, "PERSISTENT_FAIL"},
        {ErrorCode::TASK_NOT_FOUND, "TASK_NOT_FOUND"},
        {ErrorCode::TASK_PENDING_LIMIT_EXCEEDED, "TASK_PENDING_LIMIT_EXCEEDED"},
        {ErrorCode::JOB_NOT_FOUND, "JOB_NOT_FOUND"},
        {ErrorCode::DFS_NETWORK_TIMEOUT, "DFS_NETWORK_TIMEOUT"},
        {ErrorCode::DFS_SERVICE_UNAVAILABLE, "DFS_SERVICE_UNAVAILABLE"},
        {ErrorCode::DFS_QUOTA_EXCEEDED, "DFS_QUOTA_EXCEEDED"},
        {ErrorCode::DFS_PERMISSION_DENIED, "DFS_PERMISSION_DENIED"},
        {ErrorCode::DFS_STALE_HANDLE, "DFS_STALE_HANDLE"},
        {ErrorCode::DFS_PARTIAL_WRITE, "DFS_PARTIAL_WRITE"},
        {ErrorCode::TENANT_QUOTA_EXCEEDED, "TENANT_QUOTA_EXCEEDED"},
        {ErrorCode::TENANT_NOT_REGISTERED, "TENANT_NOT_REGISTERED"},
        {ErrorCode::TENANT_NOT_EMPTY, "TENANT_NOT_EMPTY"},
        {ErrorCode::CLOCK_STEPPED, "CLOCK_STEPPED"}};

    auto it = errorCodeMap.find(errorCode);
    static const std::string unknownError = "UNKNOWN_ERROR";
    return (it != errorCodeMap.end()) ? it->second : unknownError;
}

int32_t toInt(ErrorCode errorCode) noexcept {
    return static_cast<int32_t>(errorCode);
}

ErrorCode fromInt(int32_t errorCode) noexcept {
    return static_cast<ErrorCode>(errorCode);
}

}  // namespace mooncake::v2
