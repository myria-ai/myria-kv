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

#include "mooncake_v2/common/metrics_server.h"

#include <glog/logging.h>
#include <ylt/coro_http/coro_http_server.hpp>

namespace mooncake::v2 {

struct MetricsServer::Impl {
    std::unique_ptr<coro_http::coro_http_server> server;
    std::vector<std::pair<std::string, Page>> pages;
};

MetricsServer::MetricsServer() : impl_(std::make_unique<Impl>()) {}

MetricsServer::~MetricsServer() { Stop(); }

tl::expected<void, ErrorCode> MetricsServer::Start(
    std::string who, uint16_t port, std::function<std::string()> render,
    std::function<std::pair<bool, std::string>()> health) {
    using namespace coro_http;
    if (impl_->server) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    auto server = std::make_unique<coro_http_server>(/*thread_num=*/1, port);
    server->set_http_handler<GET>(
        "/metrics", [render = std::move(render)](coro_http_request&,
                                                 coro_http_response& resp) {
            resp.add_header("Content-Type", "text/plain; version=0.0.4");
            resp.set_status_and_content(status_type::ok, render());
        });
    server->set_http_handler<GET>(
        "/health", [health = std::move(health)](coro_http_request&,
                                                coro_http_response& resp) {
            auto [healthy, body] = health();
            resp.add_header("Content-Type", "application/json");
            resp.set_status_and_content(
                healthy ? status_type::ok : status_type::service_unavailable,
                std::move(body));
        });
    for (auto& [path, page] : impl_->pages) {
        server->set_http_handler<GET>(
            path, [page = std::move(page)](coro_http_request& req,
                                           coro_http_response& resp) {
                auto [ok, body] = page([&](std::string_view name) {
                    return req.get_decode_query_value(name);
                });
                resp.add_header("Content-Type", "application/json");
                resp.set_status_and_content(
                    ok ? status_type::ok : status_type::service_unavailable,
                    std::move(body));
            });
    }
    impl_->pages.clear();
    auto started = server->async_start();
    // Ready only when listening failed.
    if (started.hasResult()) {
        LOG(ERROR) << who << ": metrics server cannot listen on port " << port
                   << ": " << started.value().message();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    LOG(INFO) << who << ": metrics on port " << server->port();
    impl_->server = std::move(server);
    return {};
}

void MetricsServer::AddPage(std::string path, Page page) {
    impl_->pages.emplace_back(std::move(path), std::move(page));
}

uint16_t MetricsServer::port() const {
    return impl_->server ? impl_->server->port() : 0;
}

void MetricsServer::Stop() {
    if (impl_ && impl_->server) {
        impl_->server->stop();
        impl_->server.reset();
    }
}

}  // namespace mooncake::v2
