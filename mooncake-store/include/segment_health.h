#pragma once

#include <chrono>
#include <memory>
#include <string>

#include "peer_health_table.h"

namespace mooncake {

// Whether a TCP connection to `endpoint` ("host:port", "[v6]:port") can be
// made within `timeout`. Nothing is sent. False when `endpoint` has no port.
bool ProbeTcpConnect(const std::string& endpoint,
                     std::chrono::milliseconds timeout);

// The memory segments of other real clients found unreachable, by segment
// endpoint, shared by the clients of this process: a transfer to such a
// segment is not handed to the transfer engine, and a read picks a replica
// elsewhere where it can. Probed in the background, outside the transfer
// engine, with a TCP connection to the endpoint: in P2P handshake mode a
// segment's endpoint is its owner's handshake address. Only clients in that
// mode report failures to it (TransferSubmitter::setSegmentHealth).
std::shared_ptr<PeerHealthTable> SegmentHealth();

}  // namespace mooncake
