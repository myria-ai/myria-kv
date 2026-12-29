#pragma once

#include <chrono>
#include <memory>
#include <optional>
#include <string>

#include <ylt/util/tl/expected.hpp>

#include "ha/ha_types.h"

namespace mooncake {
namespace ha {

class LeadershipMonitorHandle {
   public:
    virtual ~LeadershipMonitorHandle() = default;
    virtual void Stop() = 0;
};

class LeaderCoordinator {
   public:
    virtual ~LeaderCoordinator() = default;

    virtual tl::expected<std::optional<MasterView>, ErrorCode>
    ReadCurrentView() = 0;

    virtual tl::expected<AcquireLeadershipResult, ErrorCode>
    TryAcquireLeadership(const std::string& leader_address) = 0;

    virtual tl::expected<bool, ErrorCode> RenewLeadership(
        const LeadershipSession& session) = 0;

    virtual tl::expected<ViewChangeResult, ErrorCode> WaitForViewChange(
        std::optional<ViewVersionId> known_version,
        std::chrono::milliseconds timeout) = 0;

    virtual tl::expected<std::unique_ptr<LeadershipMonitorHandle>, ErrorCode>
    StartLeadershipMonitor(const LeadershipSession& session,
                           LeadershipLostCallback on_leadership_lost) = 0;

    virtual ErrorCode ReleaseLeadership(const LeadershipSession& session) = 0;

    // How long the leadership of `session` stays valid without another
    // successful renewal, as reported by the backend; zero once it is lost.
    // Lets a caller fence itself off before the lease can expire. Backends
    // that cannot report it return UNAVAILABLE_IN_CURRENT_MODE.
    virtual tl::expected<std::chrono::milliseconds, ErrorCode>
    GetLeaseRemaining(const LeadershipSession& session) {
        (void)session;
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }

    // Renews the lease of `session` once, waiting at most `timeout`, and
    // returns how long the leadership stays valid, counted from before this
    // call, without another renewal; zero once it is lost. Unlike
    // GetLeaseRemaining this does not depend on when the background renewal
    // last ran, so a caller gets the full lease after every call. Backends
    // without a one-shot renewal report GetLeaseRemaining instead.
    virtual tl::expected<std::chrono::milliseconds, ErrorCode> RenewLeaseOnce(
        const LeadershipSession& session, std::chrono::milliseconds timeout) {
        (void)timeout;
        return GetLeaseRemaining(session);
    }
};

}  // namespace ha
}  // namespace mooncake
