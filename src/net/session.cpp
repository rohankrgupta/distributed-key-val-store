#include "net/session.hpp"

#include "common/log.hpp"

namespace dkvs::net {

Session::Session(asio::ip::tcp::socket sock)
    : sock_(std::move(sock)),
      strand_(asio::make_strand(sock_.get_executor())) {}

void Session::start(MessageHandler handler) {
    handler_ = std::move(handler);
    asio::dispatch(strand_, [self = shared_from_this()] { self->do_read_header(); });
}

void Session::close() {
    bool expected = false;
    if (!closed_.compare_exchange_strong(expected, true)) return;
    asio::post(strand_, [self = shared_from_this()] {
        std::error_code ec;
        self->sock_.shutdown(asio::ip::tcp::socket::shutdown_both, ec);
        self->sock_.close(ec);
    });
}

bool Session::send(MsgType type, std::uint64_t corr_id, std::span<const std::uint8_t> payload) {
    if (closed_.load(std::memory_order_acquire)) return false;
    if (payload.size() > kMaxPayload) {
        DKVS_ERROR("net", "send: payload too large ({} bytes)", payload.size());
        return false;
    }

    std::vector<std::uint8_t> frame(kHeaderSize + payload.size());
    FrameHeader h;
    h.type    = type;
    h.corr_id = corr_id;
    h.length  = static_cast<std::uint32_t>(payload.size());
    std::array<std::uint8_t, kHeaderSize> hdr_arr{};
    encode_header(h, hdr_arr);
    std::memcpy(frame.data(), hdr_arr.data(), kHeaderSize);
    if (!payload.empty()) {
        std::memcpy(frame.data() + kHeaderSize, payload.data(), payload.size());
    }

    asio::post(strand_,
               [self = shared_from_this(), f = std::move(frame)]() mutable {
                   self->tx_queue_.push_back(std::move(f));
                   if (!self->writing_) {
                       self->writing_ = true;
                       self->do_write();
                   }
               });
    return true;
}

void Session::do_read_header() {
    auto self = shared_from_this();
    asio::async_read(
        sock_,
        asio::buffer(hdr_buf_),
        asio::bind_executor(strand_,
                            [self](std::error_code ec, std::size_t /*n*/) {
                                if (ec) {
                                    self->close();
                                    return;
                                }
                                auto h = decode_header({self->hdr_buf_});
                                if (!h) {
                                    DKVS_WARN("net", "bad header, closing session");
                                    self->close();
                                    return;
                                }
                                self->do_read_payload(*h);
                            }));
}

void Session::do_read_payload(FrameHeader h) {
    payload_buf_.assign(h.length, 0);
    auto self = shared_from_this();
    if (h.length == 0) {
        if (handler_) handler_(h.type, h.corr_id, {});
        do_read_header();
        return;
    }
    asio::async_read(
        sock_,
        asio::buffer(payload_buf_),
        asio::bind_executor(strand_,
                            [self, h](std::error_code ec, std::size_t /*n*/) {
                                if (ec) {
                                    self->close();
                                    return;
                                }
                                if (self->handler_) {
                                    self->handler_(h.type, h.corr_id,
                                                   std::span<const std::uint8_t>{
                                                       self->payload_buf_.data(),
                                                       self->payload_buf_.size()});
                                }
                                self->do_read_header();
                            }));
}

void Session::do_write() {
    auto self = shared_from_this();
    auto& f = tx_queue_.front();
    asio::async_write(
        sock_,
        asio::buffer(f),
        asio::bind_executor(strand_,
                            [self](std::error_code ec, std::size_t /*n*/) {
                                if (ec) {
                                    self->close();
                                    return;
                                }
                                self->tx_queue_.pop_front();
                                if (self->tx_queue_.empty()) {
                                    self->writing_ = false;
                                } else {
                                    self->do_write();
                                }
                            }));
}

}  // namespace dkvs::net
