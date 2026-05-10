#pragma once

#include <chrono>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/types.hpp"
#include "raft/client_messages.hpp"

namespace dkvs::client {

struct Endpoint {
    NodeId        id   = 0;
    std::string   host;
    std::uint16_t port = 0;
};

// Synchronous, single-threaded client. Opens a fresh TCP connection per
// request — fine for tests and a CLI; benchmarks will use a pooled async
// client instead. Handles NotLeader redirects by remembering the last hint
// and trying it first on the next call. Expects the cluster to be small
// enough that round-tripping every endpoint isn't worth optimizing.
class SyncClient {
   public:
    SyncClient(std::vector<Endpoint> endpoints,
               ClientId client_id,
               std::chrono::milliseconds rpc_timeout = std::chrono::milliseconds{2000});

    // Returns (status, value). value is empty unless status == Ok.
    std::pair<raft::Status, std::string> get(const std::string& key);

    raft::Status put(const std::string& key, const std::string& value);

    // Returns (status, existed). existed valid only when status == Ok.
    std::pair<raft::Status, bool> erase(const std::string& key);

   private:
    template <class Req, class Resp>
    raft::Status do_call(net::MsgType req_type, net::MsgType resp_type,
                         const Req& req, Resp& out);

    std::vector<Endpoint>      endpoints_;
    ClientId                   client_id_;
    RequestId                  next_req_id_ = 1;
    std::chrono::milliseconds  timeout_;
    std::optional<NodeId>      leader_hint_;
};

}  // namespace dkvs::client
