#pragma once

#include <asio.hpp>

#include <atomic>
#include <chrono>
#include <memory>
#include <string>

#include "net/session.hpp"

namespace dkvs::net {

// Maintains an outbound TCP connection to a single peer. Auto-reconnects on
// failure with bounded backoff. Provides a fire-and-forget send() that drops
// frames silently when not connected (Raft retransmits on its own cadence,
// so dropping is fine).
class PeerLink : public std::enable_shared_from_this<PeerLink> {
   public:
    PeerLink(asio::io_context& io, std::string host, std::uint16_t port);

    void start(MessageHandler handler);
    void stop();

    bool send(MsgType type, std::uint64_t corr_id, std::span<const std::uint8_t> payload);

    bool connected() const noexcept { return connected_.load(std::memory_order_acquire); }

    const std::string& host() const noexcept { return host_; }
    std::uint16_t      port() const noexcept { return port_; }

   private:
    void do_connect();
    void schedule_reconnect();
    void watch_health();

    asio::io_context&          io_;
    asio::ip::tcp::resolver    resolver_;
    asio::steady_timer         retry_timer_;
    asio::steady_timer         health_timer_;
    std::string                host_;
    std::uint16_t              port_;
    MessageHandler             handler_;
    std::shared_ptr<Session>   session_;
    std::atomic<bool>          connected_{false};
    std::atomic<bool>          stopped_{false};
    std::chrono::milliseconds  retry_delay_{50};
};

}  // namespace dkvs::net
