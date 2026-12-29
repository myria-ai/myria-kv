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

#include "mooncake_v2/real_client/shm_registry.h"

#include "mooncake_v2/legacy_master/master_client.h"

#include <sys/mman.h>
#include <unistd.h>

#include <thread>

#include <glog/logging.h>

#include "transfer_engine.h"

namespace mooncake::v2::real_client {

ShmRegistry::~ShmRegistry() {
    // At exit: requests still holding a mapping were dropped with the IO
    // threads, and will never let it go.
    std::lock_guard lock(mutex_);
    for (auto& [id, client] : clients_) {
        for (auto& m : client.mappings) Release(*m);
    }
    for (auto& m : retired_) Release(*m);
    clients_.clear();
    retired_.clear();
}

ErrorCode ShmRegistry::Map(int fd, Uuid client, uint64_t dummy_base,
                           size_t size, bool is_local_buffer) {
    {
        std::lock_guard lock(mutex_);
        auto& c = clients_[client];
        c.last_seen = std::chrono::steady_clock::now();
        for (const auto& m : c.mappings) {
            if (m->dummy_base == dummy_base) {
                close(fd);
                return m->size == size ? ErrorCode::OK
                                       : ErrorCode::INVALID_PARAMS;
            }
        }
    }
    if (fd < 0 || size == 0) {
        if (fd >= 0) close(fd);
        return ErrorCode::INVALID_PARAMS;
    }
    void* local =
        mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (local == MAP_FAILED) {
        PLOG(ERROR) << "real client: mapping a " << size
                    << " byte dummy client segment";
        return ErrorCode::INTERNAL_ERROR;
    }
    // Remote accessible: peers write into it for remote SSD reads (step 4).
    if (engine_->registerLocalMemory(local, size, "*",
                                     /*remote_accessible=*/true,
                                     /*update_metadata=*/true) != 0) {
        LOG(ERROR) << "real client: registering a " << size
                   << " byte dummy client segment with TE failed";
        munmap(local, size);
        return ErrorCode::INTERNAL_ERROR;
    }
    // Before any use of it: a push into it says a count with it.
    registered_.fetch_add(1, std::memory_order_release);
    auto m = std::make_shared<Mapping>();
    m->client_id = client;
    m->dummy_base = dummy_base;
    m->size = size;
    m->local = static_cast<char*>(local);
    m->is_local_buffer = is_local_buffer;
    std::lock_guard lock(mutex_);
    auto& c = clients_[client];
    for (const auto& other : c.mappings) {
        if (other->dummy_base == dummy_base) {  // raced with itself
            Retire(std::move(m));
            return ErrorCode::OK;
        }
    }
    c.mappings.push_back(std::move(m));
    LOG(INFO) << "real client: dummy client " << legacy_master::ToString(client)
              << " segment mapped, " << size << " bytes"
              << (is_local_buffer ? " (local buffer)" : "");
    return ErrorCode::OK;
}

tl::expected<ShmRegistry::View, ErrorCode> ShmRegistry::Translate(
    const Uuid& client, uint64_t addr, size_t size) const {
    std::lock_guard lock(mutex_);
    auto it = clients_.find(client);
    if (it == clients_.end()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    for (const auto& m : it->second.mappings) {
        if (addr >= m->dummy_base && size <= m->size &&
            addr - m->dummy_base <= m->size - size) {
            return View{m, m->local + (addr - m->dummy_base)};
        }
    }
    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
}

tl::expected<std::pair<ShmRegistry::View, uint64_t>, ErrorCode>
ShmRegistry::Allocate(const Uuid& client, size_t size) {
    constexpr size_t kAlign = 64;
    size = (size + kAlign - 1) / kAlign * kAlign;
    std::lock_guard lock(mutex_);
    auto it = clients_.find(client);
    if (it == clients_.end()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    for (const auto& m : it->second.mappings) {
        if (!m->is_local_buffer) continue;
        uint64_t at = 0;
        for (const auto& [offset, length] : m->blocks) {
            if (offset - at >= size) break;
            at = offset + length;
        }
        if (at + size > m->size) {
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
        m->blocks[at] = size;
        return std::make_pair(View{m, m->local + at}, m->dummy_base + at);
    }
    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);  // no local buffer
}

ErrorCode ShmRegistry::Free(const Uuid& client, uint64_t dummy_addr) {
    std::lock_guard lock(mutex_);
    auto it = clients_.find(client);
    if (it == clients_.end()) return ErrorCode::INVALID_PARAMS;
    for (const auto& m : it->second.mappings) {
        if (m->is_local_buffer && dummy_addr >= m->dummy_base &&
            m->blocks.erase(dummy_addr - m->dummy_base)) {
            return ErrorCode::OK;
        }
    }
    return ErrorCode::INVALID_PARAMS;
}

ErrorCode ShmRegistry::Unmap(const Uuid& client, uint64_t dummy_base) {
    std::lock_guard lock(mutex_);
    auto it = clients_.find(client);
    if (it == clients_.end()) return ErrorCode::INVALID_PARAMS;
    auto& mappings = it->second.mappings;
    for (auto m = mappings.begin(); m != mappings.end(); ++m) {
        if ((*m)->dummy_base == dummy_base) {
            Retire(std::move(*m));
            mappings.erase(m);
            if (mappings.empty()) clients_.erase(it);
            return ErrorCode::OK;
        }
    }
    return ErrorCode::INVALID_PARAMS;
}

void ShmRegistry::UnmapAll(const Uuid& client) {
    std::lock_guard lock(mutex_);
    auto it = clients_.find(client);
    if (it == clients_.end()) return;
    for (auto& m : it->second.mappings) Retire(std::move(m));
    clients_.erase(it);
}

void ShmRegistry::Touch(const Uuid& client) {
    std::lock_guard lock(mutex_);
    auto it = clients_.find(client);
    if (it != clients_.end()) {
        it->second.last_seen = std::chrono::steady_clock::now();
    }
}

size_t ShmRegistry::ExpireIdle(std::chrono::seconds ttl) {
    const auto now = std::chrono::steady_clock::now();
    std::lock_guard lock(mutex_);
    size_t expired = 0;
    for (auto it = clients_.begin(); it != clients_.end();) {
        if (now - it->second.last_seen < ttl) {
            ++it;
            continue;
        }
        LOG(WARNING) << "real client: dummy client "
                     << legacy_master::ToString(it->first) << " silent for "
                     << ttl.count() << " s, unmapping its memory";
        for (auto& m : it->second.mappings) Retire(std::move(m));
        it = clients_.erase(it);
        ++expired;
    }
    return expired;
}

void ShmRegistry::Retire(std::shared_ptr<Mapping> m) {
    if (m) retired_.push_back(std::move(m));
}

void ShmRegistry::Release(Mapping& m) {
    if (engine_->unregisterLocalMemory(m.local, /*update_metadata=*/true) !=
        0) {
        LOG(WARNING) << "real client: unregistering a dummy client segment "
                        "from TE failed";
    }
    munmap(m.local, m.size);
}

void ShmRegistry::ReleaseRetired(bool wait) {
    while (true) {
        std::vector<std::shared_ptr<Mapping>> done;
        bool left = false;
        {
            std::lock_guard lock(mutex_);
            for (auto it = retired_.begin(); it != retired_.end();) {
                if (it->use_count() == 1) {  // no request holds it
                    done.push_back(std::move(*it));
                    it = retired_.erase(it);
                } else {
                    left = true;
                    ++it;
                }
            }
        }
        for (auto& m : done) Release(*m);
        if (!wait || !left) return;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

ShmRegistry::Stats ShmRegistry::GetStats() const {
    std::lock_guard lock(mutex_);
    Stats stats;
    stats.clients = clients_.size();
    for (const auto& [id, c] : clients_) {
        stats.mappings += c.mappings.size();
        for (const auto& m : c.mappings) stats.mapped_bytes += m->size;
    }
    stats.retired = retired_.size();
    return stats;
}

}  // namespace mooncake::v2::real_client
