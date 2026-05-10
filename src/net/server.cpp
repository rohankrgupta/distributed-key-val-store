#include "net/server.hpp"

#include "common/log.hpp"

namespace dkvs::net {

Server::Server(asio::io_context& io, std::uint16_t port, SessionFactory factory)
    : acceptor_(io),
      factory_(std::move(factory)) {
    asio::ip::tcp::endpoint ep(asio::ip::tcp::v4(), port);
    acceptor_.open(ep.protocol());
    acceptor_.set_option(asio::ip::tcp::acceptor::reuse_address(true));
    acceptor_.bind(ep);
    acceptor_.listen();
}

void Server::start() {
    do_accept();
}

void Server::stop() {
    stopping_ = true;
    std::error_code ec;
    acceptor_.close(ec);
}

void Server::do_accept() {
    acceptor_.async_accept([this](std::error_code ec, asio::ip::tcp::socket sock) {
        if (stopping_) return;
        if (ec) {
            DKVS_WARN("net", "accept error: {}", ec.message());
            return;
        }
        std::error_code nec;
        sock.set_option(asio::ip::tcp::no_delay(true), nec);
        auto session = std::make_shared<Session>(std::move(sock));
        if (factory_) factory_(session);
        do_accept();
    });
}

}  // namespace dkvs::net
