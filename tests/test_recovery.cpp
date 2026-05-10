// Persistence + recovery: bring up a single-node cluster, write some data,
// shut it down, restart it pointed at the same data dir, and verify the
// data survives.

#include <gtest/gtest.h>

#include <asio.hpp>
#include <chrono>
#include <filesystem>
#include <thread>

#include "client/sync_client.hpp"
#include "common/log.hpp"
#include "raft/node.hpp"

using namespace std::chrono_literals;
namespace fs = std::filesystem;

namespace {

dkvs::raft::NodeConfig single_node_cfg(std::uint16_t port, fs::path dir) {
    dkvs::raft::NodeConfig c;
    c.id = 1;
    c.listen_port = port;
    c.data_dir = std::move(dir);
    c.election_min = 60ms;
    c.election_max = 120ms;
    c.heartbeat_interval = 25ms;
    return c;
}

}  // namespace

TEST(Recovery, SingleNodeRestoresKvFromWal) {
    dkvs::logging::set_level(dkvs::logging::Level::Warn);

    auto dir = fs::temp_directory_path() /
               ("dkvs-recovery-" + std::to_string(::getpid()));
    fs::remove_all(dir);
    fs::create_directories(dir);

    constexpr std::uint16_t kPort = 19401;

    // ---- Run 1: write some data, shut down. ----
    {
        asio::io_context io;
        auto guard = asio::make_work_guard(io);
        auto node = std::make_shared<dkvs::raft::RaftNode>(io, single_node_cfg(kPort, dir));
        std::thread t([&] { io.run(); });
        node->start();

        // Wait for self-election (single-node, so quick).
        auto deadline = std::chrono::steady_clock::now() + 2s;
        while (std::chrono::steady_clock::now() < deadline &&
               node->role() != dkvs::raft::Role::Leader) {
            std::this_thread::sleep_for(20ms);
        }
        ASSERT_EQ(node->role(), dkvs::raft::Role::Leader);

        std::vector<dkvs::client::Endpoint> eps{{1, "127.0.0.1", kPort}};
        dkvs::client::SyncClient cli(eps, /*client_id=*/100);
        EXPECT_EQ(cli.put("alpha", "one"),   dkvs::raft::Status::Ok);
        EXPECT_EQ(cli.put("beta",  "two"),   dkvs::raft::Status::Ok);
        EXPECT_EQ(cli.put("gamma", "three"), dkvs::raft::Status::Ok);

        node->stop();
        guard.reset();
        io.stop();
        t.join();
    }

    // ---- Run 2: restart with the same data_dir, verify state. ----
    {
        asio::io_context io;
        auto guard = asio::make_work_guard(io);
        auto node = std::make_shared<dkvs::raft::RaftNode>(io, single_node_cfg(kPort, dir));
        std::thread t([&] { io.run(); });
        node->start();

        auto deadline = std::chrono::steady_clock::now() + 2s;
        while (std::chrono::steady_clock::now() < deadline &&
               node->role() != dkvs::raft::Role::Leader) {
            std::this_thread::sleep_for(20ms);
        }
        ASSERT_EQ(node->role(), dkvs::raft::Role::Leader);

        // Allow the leader's no-op (post-election) to commit and trigger
        // re-application of the recovered log.
        std::this_thread::sleep_for(150ms);

        std::vector<dkvs::client::Endpoint> eps{{1, "127.0.0.1", kPort}};
        dkvs::client::SyncClient cli(eps, /*client_id=*/101);

        auto [s1, v1] = cli.get("alpha");
        EXPECT_EQ(s1, dkvs::raft::Status::Ok);
        EXPECT_EQ(v1, "one");

        auto [s2, v2] = cli.get("beta");
        EXPECT_EQ(s2, dkvs::raft::Status::Ok);
        EXPECT_EQ(v2, "two");

        auto [s3, v3] = cli.get("gamma");
        EXPECT_EQ(s3, dkvs::raft::Status::Ok);
        EXPECT_EQ(v3, "three");

        node->stop();
        guard.reset();
        io.stop();
        t.join();
    }

    fs::remove_all(dir);
}
