#include "raft/node.hpp"

#include <random>

#include "common/log.hpp"

namespace dkvs::raft {

const char* to_string(Role r) {
    switch (r) {
        case Role::Follower:  return "Follower";
        case Role::Candidate: return "Candidate";
        case Role::Leader:    return "Leader";
    }
    return "?";
}

RaftNode::RaftNode(asio::io_context& io, NodeConfig cfg)
    : io_(io),
      strand_(asio::make_strand(io.get_executor())),
      election_timer_(io),
      heartbeat_timer_(io),
      cfg_(std::move(cfg)),
      wal_(cfg_.data_dir),
      rng_(std::random_device{}()) {
    persistent_ = wal_.load_state();
    auto recovered = wal_.load_entries();
    for (auto& e : recovered) log_.append(std::move(e));
    publish_snapshots();
}

void RaftNode::start() {
    auto self = shared_from_this();
    asio::post(strand_, [self] {
        self->server_ = std::make_unique<net::Server>(
            self->io_, self->cfg_.listen_port,
            [self](std::shared_ptr<net::Session> sess) {
                self->on_inbound_session(std::move(sess));
            });
        self->server_->start();
        DKVS_INFO("raft", "node {} listening on port {}",
                  self->cfg_.id, self->server_->port());

        for (const auto& p : self->cfg_.peers) {
            auto link = std::make_shared<net::PeerLink>(self->io_, p.host, p.port);
            NodeId pid = p.id;
            link->start([self, pid](net::MsgType t, std::uint64_t c,
                                    std::span<const std::uint8_t> payload) {
                std::vector<std::uint8_t> buf(payload.begin(), payload.end());
                asio::post(self->strand_,
                           [self, pid, t, c, buf = std::move(buf)] {
                               self->on_peer_message(
                                   pid, t, c,
                                   std::span<const std::uint8_t>{buf.data(), buf.size()});
                           });
            });
            self->peers_.emplace(p.id, std::move(link));
        }

        self->become_follower(self->persistent_.current_term);
    });
}

void RaftNode::stop() {
    auto self = shared_from_this();
    asio::post(strand_, [self] {
        self->stopped_ = true;
        self->election_timer_.cancel();
        self->heartbeat_timer_.cancel();
        for (auto& [id, link] : self->peers_) link->stop();
        if (self->server_) self->server_->stop();
    });
}

// ---------- inbound (peers connect to us) ----------

void RaftNode::on_inbound_session(std::shared_ptr<net::Session> sess) {
    auto self = shared_from_this();
    std::weak_ptr<net::Session> weak = sess;
    sess->start([self, weak](net::MsgType t, std::uint64_t c,
                             std::span<const std::uint8_t> payload) {
        std::vector<std::uint8_t> buf(payload.begin(), payload.end());
        asio::post(self->strand_, [self, weak, t, c, buf = std::move(buf)] {
            self->on_inbound_message(
                t, c,
                std::span<const std::uint8_t>{buf.data(), buf.size()},
                weak);
        });
    });
}

void RaftNode::on_inbound_message(net::MsgType type, std::uint64_t corr_id,
                                  std::span<const std::uint8_t> payload,
                                  std::weak_ptr<net::Session> sess) {
    auto reply_to = sess.lock();
    try {
        switch (type) {
            case net::MsgType::RequestVote:
                handle_request_vote(decode_request_vote_req(payload), reply_to, corr_id);
                break;
            case net::MsgType::AppendEntries:
                handle_append_entries(decode_append_entries_req(payload), reply_to, corr_id);
                break;
            default:
                DKVS_DEBUG("raft", "node {} unhandled inbound msg type={}", cfg_.id,
                           static_cast<int>(type));
                break;
        }
    } catch (const net::DecodeError& e) {
        DKVS_WARN("raft", "decode error: {}", e.what());
    }
}

void RaftNode::on_peer_message(NodeId peer, net::MsgType type, std::uint64_t /*corr_id*/,
                               std::span<const std::uint8_t> payload) {
    try {
        switch (type) {
            case net::MsgType::RequestVoteReply:
                handle_request_vote_reply(peer, decode_request_vote_resp(payload));
                break;
            case net::MsgType::AppendEntriesReply:
                handle_append_entries_reply(peer, decode_append_entries_resp(payload));
                break;
            default:
                break;
        }
    } catch (const net::DecodeError& e) {
        DKVS_WARN("raft", "decode error from peer {}: {}", peer, e.what());
    }
}

// ---------- timers ----------

std::chrono::milliseconds RaftNode::random_election_timeout() {
    std::uniform_int_distribution<int> dist(
        static_cast<int>(cfg_.election_min.count()),
        static_cast<int>(cfg_.election_max.count()));
    return std::chrono::milliseconds(dist(rng_));
}

void RaftNode::schedule_election_timer() {
    auto self = shared_from_this();
    election_timer_.expires_after(random_election_timeout());
    election_timer_.async_wait(
        asio::bind_executor(strand_, [self](std::error_code ec) {
            self->on_election_timeout(ec);
        }));
}

void RaftNode::on_election_timeout(std::error_code ec) {
    if (ec || stopped_) return;
    if (role_.load() == Role::Leader) return;
    DKVS_INFO("raft", "node {} election timeout (term={})", cfg_.id,
              persistent_.current_term);
    become_candidate();
}

void RaftNode::schedule_heartbeat_timer() {
    auto self = shared_from_this();
    heartbeat_timer_.expires_after(cfg_.heartbeat_interval);
    heartbeat_timer_.async_wait(
        asio::bind_executor(strand_, [self](std::error_code ec) {
            self->on_heartbeat(ec);
        }));
}

void RaftNode::on_heartbeat(std::error_code ec) {
    if (ec || stopped_) return;
    if (role_.load() != Role::Leader) return;
    send_heartbeats();
    schedule_heartbeat_timer();
}

// ---------- role transitions ----------

void RaftNode::become_follower(Term term) {
    bool term_changed = term != persistent_.current_term;
    if (term_changed) {
        persistent_.current_term = term;
        persistent_.voted_for    = kNoNode;
        persist_state();
    }
    role_.store(Role::Follower, std::memory_order_release);
    publish_snapshots();
    DKVS_INFO("raft", "node {} -> Follower (term={})", cfg_.id, term);
    schedule_election_timer();
}

void RaftNode::become_candidate() {
    persistent_.current_term += 1;
    persistent_.voted_for    = cfg_.id;
    persist_state();
    role_.store(Role::Candidate, std::memory_order_release);
    leader_snap_.store(kNoNode, std::memory_order_release);
    votes_received_ = 1;  // self-vote
    publish_snapshots();
    DKVS_INFO("raft", "node {} -> Candidate (term={})", cfg_.id,
              persistent_.current_term);
    broadcast_request_vote();
    schedule_election_timer();

    // Single-node majority: instantly become leader.
    if (cfg_.peers.empty()) {
        become_leader();
    }
}

void RaftNode::become_leader() {
    role_.store(Role::Leader, std::memory_order_release);
    leader_snap_.store(cfg_.id, std::memory_order_release);
    next_index_.clear();
    match_index_.clear();
    LogIndex next = log_.last_index() + 1;
    for (const auto& p : cfg_.peers) {
        next_index_[p.id]  = next;
        match_index_[p.id] = 0;
    }
    publish_snapshots();
    DKVS_INFO("raft", "node {} -> Leader (term={})", cfg_.id,
              persistent_.current_term);
    send_heartbeats();
    schedule_heartbeat_timer();
}

// ---------- RequestVote ----------

void RaftNode::broadcast_request_vote() {
    RequestVoteReq req;
    req.term           = persistent_.current_term;
    req.candidate_id   = cfg_.id;
    req.last_log_index = log_.last_index();
    req.last_log_term  = log_.last_term();
    auto payload = encode_payload(req);
    for (auto& [pid, link] : peers_) {
        link->send(net::MsgType::RequestVote, next_corr_id_++,
                   std::span<const std::uint8_t>{payload.data(), payload.size()});
    }
}

void RaftNode::handle_request_vote(const RequestVoteReq& req,
                                   std::shared_ptr<net::Session> reply_to,
                                   std::uint64_t corr_id) {
    if (req.term > persistent_.current_term) {
        become_follower(req.term);
    }

    RequestVoteResp resp;
    resp.term = persistent_.current_term;
    resp.vote_granted = false;

    if (req.term < persistent_.current_term) {
        // stale term
    } else if (persistent_.voted_for != kNoNode &&
               persistent_.voted_for != req.candidate_id) {
        // already voted this term
    } else {
        // §5.4.1 up-to-date check
        bool up_to_date =
            (req.last_log_term > log_.last_term()) ||
            (req.last_log_term == log_.last_term() &&
             req.last_log_index >= log_.last_index());
        if (up_to_date) {
            persistent_.voted_for = req.candidate_id;
            persist_state();
            resp.vote_granted = true;
            // Granting a vote resets election timer (§5.2).
            schedule_election_timer();
        }
    }

    if (reply_to) {
        auto payload = encode_payload(resp);
        reply_to->send(net::MsgType::RequestVoteReply, corr_id,
                       std::span<const std::uint8_t>{payload.data(), payload.size()});
    }
}

void RaftNode::handle_request_vote_reply(NodeId /*from*/, const RequestVoteResp& resp) {
    if (resp.term > persistent_.current_term) {
        become_follower(resp.term);
        return;
    }
    if (role_.load() != Role::Candidate) return;
    if (resp.term != persistent_.current_term) return;
    if (resp.vote_granted) {
        ++votes_received_;
        std::size_t cluster_size = cfg_.peers.size() + 1;
        if (votes_received_ * 2 > cluster_size) {
            become_leader();
        }
    }
}

// ---------- AppendEntries (heartbeat + log replication) ----------

void RaftNode::send_heartbeats() {
    for (const auto& p : cfg_.peers) {
        AppendEntriesReq req;
        req.term           = persistent_.current_term;
        req.leader_id      = cfg_.id;
        LogIndex prev_idx  = next_index_[p.id] > 0 ? next_index_[p.id] - 1 : 0;
        req.prev_log_index = prev_idx;
        req.prev_log_term  = (prev_idx == 0) ? 0 : log_.term_at(prev_idx);
        req.leader_commit  = commit_index_;
        req.entries        = log_.entries_after(prev_idx);
        auto payload = encode_payload(req);
        auto it = peers_.find(p.id);
        if (it != peers_.end()) {
            it->second->send(
                net::MsgType::AppendEntries, next_corr_id_++,
                std::span<const std::uint8_t>{payload.data(), payload.size()});
        }
    }
}

void RaftNode::handle_append_entries(const AppendEntriesReq& req,
                                     std::shared_ptr<net::Session> reply_to,
                                     std::uint64_t corr_id) {
    if (req.term > persistent_.current_term) {
        become_follower(req.term);
    }

    AppendEntriesResp resp;
    resp.term    = persistent_.current_term;
    resp.success = false;

    if (req.term < persistent_.current_term) {
        // stale leader
    } else {
        // Same term: we're a follower of this leader. Reset election timer.
        leader_snap_.store(req.leader_id, std::memory_order_release);
        if (role_.load() == Role::Candidate) {
            role_.store(Role::Follower, std::memory_order_release);
        }
        schedule_election_timer();

        bool prev_ok =
            (req.prev_log_index == 0) ||
            (req.prev_log_index <= log_.last_index() &&
             log_.term_at(req.prev_log_index) == req.prev_log_term);
        if (!prev_ok) {
            // Provide a conflict hint to speed up backtracking.
            if (req.prev_log_index > log_.last_index()) {
                resp.conflict_index = log_.last_index() + 1;
                resp.conflict_term  = 0;
            } else {
                resp.conflict_term  = log_.term_at(req.prev_log_index);
                LogIndex idx = req.prev_log_index;
                while (idx > 1 && log_.term_at(idx - 1) == resp.conflict_term) --idx;
                resp.conflict_index = idx;
            }
        } else {
            log_.merge_from_leader(req.prev_log_index, req.entries);
            // Phase 4 will persist appended entries here.
            if (req.leader_commit > commit_index_) {
                commit_index_ = std::min(req.leader_commit, log_.last_index());
            }
            resp.success = true;
        }
    }

    if (reply_to) {
        auto payload = encode_payload(resp);
        reply_to->send(net::MsgType::AppendEntriesReply, corr_id,
                       std::span<const std::uint8_t>{payload.data(), payload.size()});
    }
}

void RaftNode::handle_append_entries_reply(NodeId from, const AppendEntriesResp& resp) {
    if (resp.term > persistent_.current_term) {
        become_follower(resp.term);
        return;
    }
    if (role_.load() != Role::Leader) return;
    if (resp.success) {
        // Phase 4: advance match_index_/next_index_ based on entries we sent.
        // For pure-heartbeat we do nothing; the actual advance is wired in
        // when we start tracking outstanding AppendEntries.
        (void)from;
    } else {
        // Back off nextIndex using the conflict hint.
        auto it = next_index_.find(from);
        if (it != next_index_.end() && it->second > 1) {
            it->second = std::max<LogIndex>(1, resp.conflict_index);
        }
    }
}

// ---------- helpers ----------

void RaftNode::persist_state() { wal_.save_state(persistent_); }

void RaftNode::publish_snapshots() {
    term_snap_.store(persistent_.current_term, std::memory_order_release);
}

}  // namespace dkvs::raft
