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

#include "ha/simple_ha/simple_ha_rpc_listener.h"

#include <glog/logging.h>

#include <utility>

namespace mooncake::ha::simple_ha {

SimpleHARpcListener::SimpleHARpcListener(std::string name, Options options,
                                         SetupFn setup)
    : name_(std::move(name)),
      options_(std::move(options)),
      setup_(std::move(setup)) {}

SimpleHARpcListener::~SimpleHARpcListener() { Stop(); }

bool SimpleHARpcListener::Start() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (server_) {
        return true;
    }
    auto server = std::make_unique<coro_rpc::coro_rpc_server>(
        options_.thread_num, options_.port, options_.address,
        options_.conn_timeout, options_.tcp_no_delay);
    if (setup_) {
        setup_(*server);
    }
    auto done = server->async_start();
    if (done.hasResult()) {
        LOG(ERROR) << "simple_ha: failed to open the " << name_
                   << " listener on " << options_.address << ":"
                   << options_.port << ": " << done.result().value();
        return false;
    }
    server_ = std::move(server);
    done_.emplace(std::move(done));
    LOG(INFO) << "simple_ha: " << name_ << " listener opened on "
              << options_.address << ":" << options_.port;
    return true;
}

void SimpleHARpcListener::Stop() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!server_) {
        return;
    }
    // Blocks until the listener and its connections are closed.
    server_->stop();
    server_.reset();
    done_.reset();
    LOG(INFO) << "simple_ha: " << name_ << " listener closed on "
              << options_.address << ":" << options_.port;
}

bool SimpleHARpcListener::listening() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return server_ != nullptr;
}

bool SimpleHARpcListener::exited() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return done_.has_value() && done_->hasResult();
}

}  // namespace mooncake::ha::simple_ha
