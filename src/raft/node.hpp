#pragma once

#include <asio.hpp>

#include <chrono>
#include <map>
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "common/types.hpp"
#include "kv/store.hpp"
#include "net/client.hpp"
#include "net/server.hpp"
#include "raft/client_messages.hpp"
#include "raft/log.hpp"
#include "raft/messages.hpp"
#include "storage/wal.hpp"

namespace dkvs::raft {

enum class Role { Follower, Candidate, Leader };
const char* to_string(Role r);

struct PeerConfig {
    NodeId        id = 0;
    std::string   host;
    std::uint16_t port = 0;
};

struct NodeConfig {
    NodeId                  id = 0;
    std::uint16_t           listen_port = 0;
    std::vector<PeerConfig> peers;            // does NOT include self
    std::filesystem::path   data_dir = "./data";

    // Election timer is uniformly randomized in [election_min, election_max].
    std::chrono::milliseconds election_min{150};
    std::chrono::milliseconds election_max{300};
    std::chrono::milliseconds heartbeat_interval{50};
};

// A single Raft node. Owns the network server + outbound peer links and
// drives the Raft state machine. All Raft state mutations are serialized on
// an internal strand, so callers can interact from any thread.
class RaftNode : public std::enable_shared_from_this<RaftNode> {
   public:
    RaftNode(asio::io_context& io, NodeConfig cfg);

    void start();
    void stop();

    // Test/inspection accessors. Safe to call from any thread; values are
    // snapshots and may be racy by a single tick.
    Role     role()         const noexcept { return role_.load(std::memory_order_acquire); }
    Term     current_term() const noexcept { return term_snap_.load(std::memory_order_acquire); }
    NodeId   leader_hint()  const noexcept { return leader_snap_.load(std::memory_order_acquire); }
    NodeId   id()           const noexcept { return cfg_.id; }
    const kv::KvStore& kv() const noexcept { return kv_; }
    LogIndex commit_index() const noexcept { return commit_snap_.load(std::memory_order_acquire); }

   private:
    // ---------- driven on strand_ ----------
    void on_inbound_session(std::shared_ptr<net::Session> sess);
    void on_inbound_message(net::MsgType type, std::uint64_t corr_id,
                            std::span<const std::uint8_t> payload,
                            std::weak_ptr<net::Session> sess);
    void on_peer_message(NodeId peer, net::MsgType type, std::uint64_t corr_id,
                         std::span<const std::uint8_t> payload);

    void schedule_election_timer();
    void on_election_timeout(std::error_code ec);

    void schedule_heartbeat_timer();
    void on_heartbeat(std::error_code ec);

    void become_follower(Term term);
    void become_candidate();
    void become_leader();

    void handle_request_vote(const RequestVoteReq& req,
                             std::shared_ptr<net::Session> reply_to,
                             std::uint64_t corr_id);
    void handle_request_vote_reply(NodeId from, const RequestVoteResp& resp);

    void handle_append_entries(const AppendEntriesReq& req,
                               std::shared_ptr<net::Session> reply_to,
                               std::uint64_t corr_id);
    void handle_append_entries_reply(NodeId from, const AppendEntriesResp& resp);

    void handle_client_put(const ClientPutReq& req,
                           std::shared_ptr<net::Session> reply_to,
                           std::uint64_t corr_id);
    void handle_client_get(const ClientGetReq& req,
                           std::shared_ptr<net::Session> reply_to,
                           std::uint64_t corr_id);
    void handle_client_delete(const ClientDeleteReq& req,
                              std::shared_ptr<net::Session> reply_to,
                              std::uint64_t corr_id);

    void broadcast_request_vote();
    void send_heartbeats();
    void send_append_to(NodeId peer);

    void maybe_advance_commit();
    void apply_committed();
    void fail_pending_with_not_leader();

    void persist_state();
    std::chrono::milliseconds random_election_timeout();
    void publish_snapshots();

    // ---------- members ----------
    asio::io_context&                     io_;
    asio::strand<asio::any_io_executor>   strand_;
    asio::steady_timer                    election_timer_;
    asio::steady_timer                    heartbeat_timer_;
    NodeConfig                            cfg_;

    std::unique_ptr<net::Server>          server_;
    std::map<NodeId, std::shared_ptr<net::PeerLink>> peers_;

    storage::Wal                          wal_;
    storage::PersistentState              persistent_;  // current_term, voted_for
    RaftLog                               log_;
    kv::KvStore                           kv_;

    // Volatile Raft state
    LogIndex                              commit_index_ = 0;
    LogIndex                              last_applied_ = 0;

    // Leader-only
    std::map<NodeId, LogIndex>            next_index_;
    std::map<NodeId, LogIndex>            match_index_;
    std::map<NodeId, LogIndex>            last_sent_index_;  // last index in flight per peer

    // Pending client request (leader-only): waits for the index to commit
    // and apply, then sends the reply on the original session.
    struct PendingClient {
        enum class Kind { Put, Get, Delete } kind;
        std::weak_ptr<net::Session> session;
        std::uint64_t               corr_id = 0;
        std::string                 key;       // for Get: key to read on apply
        ClientId                    client_id = 0;
        RequestId                   request_id = 0;
    };
    std::map<LogIndex, PendingClient>     pending_;

    // Idempotent dedup table: tracks the most recent completed write per
    // client. Get requests are not deduped (they don't mutate state).
    struct AppliedReply {
        RequestId request_id = 0;
        Status    status     = Status::Internal;
        bool      existed    = false;  // for Delete
    };
    std::map<ClientId, AppliedReply>      session_table_;

    // Election-only
    std::size_t                           votes_received_ = 0;

    // Atomic snapshots for inspection from other threads.
    std::atomic<Role>     role_{Role::Follower};
    std::atomic<Term>     term_snap_{0};
    std::atomic<NodeId>   leader_snap_{kNoNode};
    std::atomic<LogIndex> commit_snap_{0};

    std::mt19937                          rng_;
    std::uint64_t                         next_corr_id_ = 1;
    bool                                  stopped_ = false;
};

}  // namespace dkvs::raft
