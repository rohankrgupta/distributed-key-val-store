#include "net/client.hpp"

#include "common/log.hpp"

namespace dkvs::net {

constexpr auto kRetryMin = std::chrono::milliseconds(50);
constexpr auto kRetryMax = std::chrono::milliseconds(2000);

PeerLink::PeerLink(asio::io_context& io, std::string host, std::uint16_t port)
    : io_(io),
      resolver_(io),
      retry_timer_(io),
      health_timer_(io),
      host_(std::move(host)),
      port_(port) {}

void PeerLink::start(MessageHandler handler) {
    handler_ = std::move(handler);
    do_connect();
}

void PeerLink::stop() {
    stopped_.store(true, std::memory_order_release);
    retry_timer_.cancel();
    health_timer_.cancel();
    if (session_) session_->close();
}

bool PeerLink::send(MsgType type, std::uint64_t corr_id,
                    std::span<const std::uint8_t> payload) {
    if (!connected_.load(std::memory_order_acquire) || !session_) return false;
    return session_->send(type, corr_id, payload);
}

void PeerLink::do_connect() {
    if (stopped_.load(std::memory_order_acquire)) return;
    auto self = shared_from_this();
    resolver_.async_resolve(
        host_, std::to_string(port_),
        [self](std::error_code ec, const asio::ip::tcp::resolver::results_type& results) {
            if (ec || self->stopped_.load(std::memory_order_acquire)) {
                self->schedule_reconnect();
                return;
            }
            auto sock = std::make_shared<asio::ip::tcp::socket>(self->io_);
            asio::async_connect(
                *sock, results,
                [self, sock](std::error_code ec2, const asio::ip::tcp::endpoint&) {
                    if (ec2 || self->stopped_.load(std::memory_order_acquire)) {
                        self->schedule_reconnect();
                        return;
                    }
                    std::error_code nec;
                    sock->set_option(asio::ip::tcp::no_delay(true), nec);
                    self->session_ = std::make_shared<Session>(std::move(*sock));
                    self->session_->start(
                        [h = self->handler_](MsgType t, std::uint64_t c,
                                             std::span<const std::uint8_t> p) {
                            if (h) h(t, c, p);
                        });
                    self->connected_.store(true, std::memory_order_release);
                    self->retry_delay_ = kRetryMin;
                    DKVS_INFO("net", "connected to {}:{}", self->host_, self->port_);
                    self->watch_health();
                });
        });
}

void PeerLink::watch_health() {
    if (stopped_.load(std::memory_order_acquire)) return;
    auto self = shared_from_this();
    health_timer_.expires_after(std::chrono::milliseconds(100));
    health_timer_.async_wait([self](std::error_code ec) {
        if (ec || self->stopped_.load(std::memory_order_acquire)) return;
        if (self->session_ && self->session_->is_open()) {
            self->watch_health();
        } else {
            self->connected_.store(false, std::memory_order_release);
            DKVS_INFO("net", "disconnected from {}:{}", self->host_, self->port_);
            self->schedule_reconnect();
        }
    });
}

void PeerLink::schedule_reconnect() {
    if (stopped_.load(std::memory_order_acquire)) return;
    auto self = shared_from_this();
    retry_timer_.expires_after(retry_delay_);
    retry_timer_.async_wait([self](std::error_code ec) {
        if (ec || self->stopped_.load(std::memory_order_acquire)) return;
        self->retry_delay_ = std::min<std::chrono::milliseconds>(self->retry_delay_ * 2, kRetryMax);
        self->do_connect();
    });
}

}  // namespace dkvs::net
