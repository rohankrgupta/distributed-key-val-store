#pragma once

#include <asio.hpp>

#include <functional>
#include <memory>

#include "net/session.hpp"

namespace dkvs::net {

// Accepts inbound TCP connections on a given port. For each accepted socket,
// a new Session is created and passed to the supplied factory, which is
// expected to wire up handlers (typically by calling Session::start).
class Server {
   public:
    using SessionFactory = std::function<void(std::shared_ptr<Session>)>;

    Server(asio::io_context& io, std::uint16_t port, SessionFactory factory);

    void start();
    void stop();

    std::uint16_t port() const noexcept { return acceptor_.local_endpoint().port(); }

   private:
    void do_accept();

    asio::ip::tcp::acceptor acceptor_;
    SessionFactory          factory_;
    bool                    stopping_ = false;
};

}  // namespace dkvs::net
