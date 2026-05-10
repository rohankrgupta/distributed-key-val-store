#include <asio.hpp>

#include <charconv>
#include <csignal>
#include <iostream>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "common/log.hpp"
#include "raft/node.hpp"

namespace {

void usage(const char* prog) {
    std::cerr << "usage: " << prog
              << " --id <N> --listen <port>"
                 " --peers <id@host:port,id@host:port,...>"
                 " [--data-dir <path>] [--log <debug|info|warn|error>]\n";
}

bool parse_peers(std::string_view s, std::vector<dkvs::raft::PeerConfig>& out) {
    std::string buf(s);
    std::stringstream ss(buf);
    std::string tok;
    while (std::getline(ss, tok, ',')) {
        if (tok.empty()) continue;
        auto at  = tok.find('@');
        auto col = tok.find(':');
        if (at == std::string::npos || col == std::string::npos || col < at) return false;
        dkvs::raft::PeerConfig p;
        auto id_str   = tok.substr(0, at);
        auto host_str = tok.substr(at + 1, col - at - 1);
        auto port_str = tok.substr(col + 1);
        unsigned id = 0, port = 0;
        std::from_chars(id_str.data(),   id_str.data()   + id_str.size(),   id);
        std::from_chars(port_str.data(), port_str.data() + port_str.size(), port);
        if (id == 0 || port == 0) return false;
        p.id   = static_cast<dkvs::NodeId>(id);
        p.host = host_str;
        p.port = static_cast<std::uint16_t>(port);
        out.push_back(std::move(p));
    }
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    dkvs::raft::NodeConfig cfg;
    std::string log_level = "info";

    for (int i = 1; i < argc; ++i) {
        std::string_view a(argv[i]);
        auto next = [&](std::string_view name) -> std::string_view {
            if (i + 1 >= argc) {
                std::cerr << "missing value for " << name << "\n";
                std::exit(2);
            }
            return argv[++i];
        };
        if      (a == "--id")        { unsigned v = 0; auto s = next(a);
                                       std::from_chars(s.data(), s.data() + s.size(), v);
                                       cfg.id = v; }
        else if (a == "--listen")    { unsigned v = 0; auto s = next(a);
                                       std::from_chars(s.data(), s.data() + s.size(), v);
                                       cfg.listen_port = static_cast<std::uint16_t>(v); }
        else if (a == "--peers")     { if (!parse_peers(next(a), cfg.peers)) {
                                           std::cerr << "bad --peers\n"; return 2; } }
        else if (a == "--data-dir")  { cfg.data_dir = std::string(next(a)); }
        else if (a == "--log")       { log_level = std::string(next(a)); }
        else if (a == "-h" || a == "--help") { usage(argv[0]); return 0; }
        else { std::cerr << "unknown arg: " << a << "\n"; usage(argv[0]); return 2; }
    }

    if (cfg.id == 0 || cfg.listen_port == 0) {
        usage(argv[0]);
        return 2;
    }

    using L = dkvs::logging::Level;
    if      (log_level == "debug") dkvs::logging::set_level(L::Debug);
    else if (log_level == "warn")  dkvs::logging::set_level(L::Warn);
    else if (log_level == "error") dkvs::logging::set_level(L::Error);
    else                            dkvs::logging::set_level(L::Info);

    asio::io_context io;
    auto work_guard = asio::make_work_guard(io);

    auto node = std::make_shared<dkvs::raft::RaftNode>(io, cfg);
    node->start();

    asio::signal_set signals(io, SIGINT, SIGTERM);
    signals.async_wait([&](std::error_code, int) {
        DKVS_INFO("main", "shutdown signal received");
        node->stop();
        work_guard.reset();
        io.stop();
    });

    // Single worker thread keeps Raft + I/O on one executor; the strand inside
    // RaftNode protects state. Add more threads later if benchmarks demand it.
    io.run();
    return 0;
}
