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

#include "mooncake_v2/real_client/reserved_keys.h"

#include <cstring>

#include <glog/logging.h>

#include "mooncake_v2/local_engine/local_engine_coro.h"
#include "mooncake_v2/real_client/runtime.h"

namespace mooncake::v2::real_client {

namespace le = local_engine;
using async_simple::coro::Lazy;
using legacy_master::Uuid;

namespace {

constexpr uint8_t kFormat = 1;  // first byte of every value
constexpr size_t kMaxValue = 4096;

void PutUuid(std::string* out, const Uuid& id) {
    out->append(reinterpret_cast<const char*>(&id.first), 8);
    out->append(reinterpret_cast<const char*>(&id.second), 8);
}

Uuid GetUuid(const char* p) {
    Uuid id;
    std::memcpy(&id.first, p, 8);
    std::memcpy(&id.second, p + 8, 8);
    return id;
}

}  // namespace

Lazy<tl::expected<std::optional<std::string>, ErrorCode>> ReservedKeys::Load(
    const std::string& key) {
    std::vector<char> buffer(engine_->ReadCapacity(kMaxValue));
    std::vector<le::GetItem> items(1);
    items[0].key = key;
    items[0].dest = le::Slice{buffer.data(), buffer.size()};
    auto got = co_await le::GetItems(*engine_, std::move(items));
    co_await ResumeOn(executor_);
    if (got[0].result == ErrorCode::OBJECT_NOT_FOUND) {
        co_return std::optional<std::string>{};
    }
    if (got[0].result != ErrorCode::OK) {
        co_return tl::make_unexpected(got[0].result);
    }
    co_return std::optional<std::string>(std::string(
        static_cast<const char*>(got[0].value.ptr), got[0].value.size));
}

Lazy<ErrorCode> ReservedKeys::Store(const std::string& key, std::string value) {
    std::vector<le::PutItem> items(1);
    items[0].key = key;
    items[0].value = {le::Slice{value.data(), value.size()}};
    items[0].ttl = le::kTtlForever;
    auto results = co_await le::Put(*engine_, std::move(items));
    co_await ResumeOn(executor_);
    co_return results[0];
}

Lazy<tl::expected<Uuid, ErrorCode>> ReservedKeys::LoadOrCreateInstanceId() {
    const std::string key = Key("instance_id");
    auto stored = co_await Load(key);
    if (!stored) co_return tl::make_unexpected(stored.error());
    if (stored->has_value()) {
        const std::string& v = **stored;
        if (v.size() != 17 || uint8_t(v[0]) != kFormat) {
            LOG(ERROR) << "real client: unreadable instance id in the local "
                          "engine ("
                       << v.size() << " bytes)";
            co_return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        instance_id_reused_ = true;
        co_return GetUuid(v.data() + 1);
    }
    const Uuid id = legacy_master::NewUuid();
    std::string value(1, char(kFormat));
    PutUuid(&value, id);
    const ErrorCode stored_new = co_await Store(key, std::move(value));
    if (stored_new != ErrorCode::OK) {
        co_return tl::make_unexpected(stored_new);
    }
    LOG(INFO) << "real client: new instance id " << legacy_master::ToString(id);
    co_return id;
}

Lazy<tl::expected<std::vector<Uuid>, ErrorCode>>
ReservedKeys::LoadMemorySegments() {
    auto stored = co_await Load(Key("memory_segments"));
    if (!stored) co_return tl::make_unexpected(stored.error());
    std::vector<Uuid> ids;
    if (!stored->has_value()) co_return ids;
    const std::string& v = **stored;
    if (v.empty() || uint8_t(v[0]) != kFormat || (v.size() - 1) % 16 != 0) {
        LOG(ERROR) << "real client: unreadable memory segment list in the "
                      "local engine ("
                   << v.size() << " bytes)";
        co_return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    for (size_t at = 1; at < v.size(); at += 16) {
        ids.push_back(GetUuid(v.data() + at));
    }
    co_return ids;
}

Lazy<ErrorCode> ReservedKeys::SaveMemorySegments(std::vector<Uuid> ids) {
    std::string value(1, char(kFormat));
    for (const Uuid& id : ids) PutUuid(&value, id);
    co_return co_await Store(Key("memory_segments"), std::move(value));
}

Lazy<tl::expected<bool, ErrorCode>> ReservedKeys::LoadDiskRegistered() {
    auto stored = co_await Load(Key("disk_registered"));
    if (!stored) co_return tl::make_unexpected(stored.error());
    if (!stored->has_value()) co_return false;
    const std::string& v = **stored;
    co_return v.size() == 2 && uint8_t(v[0]) == kFormat&& v[1] == 1;
}

Lazy<ErrorCode> ReservedKeys::SaveDiskRegistered(bool complete) {
    std::string value(1, char(kFormat));
    value.push_back(complete ? 1 : 0);
    co_return co_await Store(Key("disk_registered"), std::move(value));
}

Lazy<tl::expected<std::optional<std::string>, ErrorCode>>
ReservedKeys::LoadHomeCluster() {
    auto stored = co_await Load(Key("home_cluster"));
    if (!stored) co_return tl::make_unexpected(stored.error());
    if (!stored->has_value()) co_return std::nullopt;
    const std::string& v = **stored;
    if (v.size() < 2 || uint8_t(v[0]) != kFormat) {
        co_return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    co_return v.substr(1);
}

Lazy<ErrorCode> ReservedKeys::SaveHomeCluster(std::string id) {
    std::string value(1, char(kFormat));
    value += id;
    co_return co_await Store(Key("home_cluster"), std::move(value));
}

}  // namespace mooncake::v2::real_client
