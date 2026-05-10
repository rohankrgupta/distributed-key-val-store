// Spins up a 3-node cluster on loopback and verifies that exactly one
// leader is elected within a short bound.

#include <gtest/gtest.h>

#include <asio.hpp>
#include <chrono>
#include <thread>
#include <vector>

#include "common/log.hpp"
#include "raft/node.hpp"

using namespace std::chrono_literals;

namespace {

dkvs::raft::NodeConfig make_cfg(dkvs::NodeId id, std::uint16_t port,
                                const std::vector<std::pair<dkvs::NodeId, std::uint16_t>>& peers) {
    dkvs::raft::NodeConfig c;
    c.id = id;
    c.listen_port = port;
    for (auto [pid, pport] : peers) {
        if (pid == id) continue;
        c.peers.push_back({pid, "127.0.0.1", pport});
    }
    c.election_min = 80ms;
    c.election_max = 160ms;
    c.heartbeat_interval = 25ms;
    return c;
}

}  // namespace

TEST(Election, ThreeNodeClusterElectsExactlyOneLeader) {
    dkvs::logging::set_level(dkvs::logging::Level::Warn);

    asio::io_context io;
    auto guard = asio::make_work_guard(io);

    std::vector<std::pair<dkvs::NodeId, std::uint16_t>> ports{
        {1, 19101}, {2, 19102}, {3, 19103},
    };

    std::vector<std::shared_ptr<dkvs::raft::RaftNode>> nodes;
    for (auto [id, port] : ports) {
        nodes.push_back(std::make_shared<dkvs::raft::RaftNode>(io, make_cfg(id, port, ports)));
    }

    std::thread t([&] { io.run(); });

    for (auto& n : nodes) n->start();

    // Allow up to 3s for an election to converge.
    auto deadline = std::chrono::steady_clock::now() + 3s;
    int leader_count = 0;
    while (std::chrono::steady_clock::now() < deadline) {
        leader_count = 0;
        for (auto& n : nodes) {
            if (n->role() == dkvs::raft::Role::Leader) ++leader_count;
        }
        if (leader_count == 1) break;
        std::this_thread::sleep_for(50ms);
    }
    EXPECT_EQ(leader_count, 1) << "expected exactly one leader";

    // All nodes should agree on the term within a tick.
    std::this_thread::sleep_for(100ms);
    auto t0 = nodes[0]->current_term();
    for (auto& n : nodes) EXPECT_EQ(n->current_term(), t0);

    for (auto& n : nodes) n->stop();
    guard.reset();
    io.stop();
    t.join();
}

TEST(Election, NewLeaderElectedAfterOldLeaderStops) {
    dkvs::logging::set_level(dkvs::logging::Level::Warn);

    asio::io_context io;
    auto guard = asio::make_work_guard(io);
    std::vector<std::pair<dkvs::NodeId, std::uint16_t>> ports{
        {1, 19201}, {2, 19202}, {3, 19203},
    };
    std::vector<std::shared_ptr<dkvs::raft::RaftNode>> nodes;
    for (auto [id, port] : ports) {
        nodes.push_back(std::make_shared<dkvs::raft::RaftNode>(io, make_cfg(id, port, ports)));
    }
    std::thread t([&] { io.run(); });
    for (auto& n : nodes) n->start();

    // Wait for initial leader.
    std::shared_ptr<dkvs::raft::RaftNode> leader;
    auto deadline = std::chrono::steady_clock::now() + 3s;
    while (std::chrono::steady_clock::now() < deadline) {
        for (auto& n : nodes) {
            if (n->role() == dkvs::raft::Role::Leader) { leader = n; break; }
        }
        if (leader) break;
        std::this_thread::sleep_for(50ms);
    }
    ASSERT_TRUE(leader) << "no initial leader";
    auto old_id   = leader->id();
    auto old_term = leader->current_term();

    // "Crash" the leader.
    leader->stop();

    // Expect a new leader at a higher term among the remaining two.
    deadline = std::chrono::steady_clock::now() + 3s;
    std::shared_ptr<dkvs::raft::RaftNode> new_leader;
    while (std::chrono::steady_clock::now() < deadline) {
        for (auto& n : nodes) {
            if (n->id() == old_id) continue;
            if (n->role() == dkvs::raft::Role::Leader && n->current_term() > old_term) {
                new_leader = n;
                break;
            }
        }
        if (new_leader) break;
        std::this_thread::sleep_for(50ms);
    }
    EXPECT_TRUE(new_leader) << "no new leader after old leader stopped";
    if (new_leader) {
        EXPECT_NE(new_leader->id(), old_id);
        EXPECT_GT(new_leader->current_term(), old_term);
    }

    for (auto& n : nodes) n->stop();
    guard.reset();
    io.stop();
    t.join();
}
