#pragma once

#include <asio.hpp>

#include <atomic>
#include <deque>
#include <functional>
#include <memory>
#include <span>

#include "net/frame.hpp"

namespace dkvs::net {

// Callback invoked once per fully decoded frame. The payload span is only
// valid for the duration of the call — copy if you need to keep it.
using MessageHandler = std::function<void(MsgType type,
                                          std::uint64_t corr_id,
                                          std::span<const std::uint8_t> payload)>;

// Half-duplex framed read/write over a single TCP socket.
//
// All operations must be invoked on the executor associated with the socket
// (we use a strand). The session deletes itself when the socket closes by
// virtue of no more shared_ptr references being held.
class Session : public std::enable_shared_from_this<Session> {
   public:
    explicit Session(asio::ip::tcp::socket sock);

    void start(MessageHandler handler);
    void close();

    // Enqueue a frame. Safe to call from any thread; posts to the socket's
    // executor. Returns false if the session is already closed.
    bool send(MsgType type, std::uint64_t corr_id, std::span<const std::uint8_t> payload);

    bool is_open() const noexcept { return !closed_.load(std::memory_order_acquire); }

   private:
    void do_read_header();
    void do_read_payload(FrameHeader h);
    void do_write();

    asio::ip::tcp::socket           sock_;
    asio::strand<asio::any_io_executor> strand_;
    MessageHandler                  handler_;
    std::array<std::uint8_t, kHeaderSize> hdr_buf_{};
    std::vector<std::uint8_t>       payload_buf_;
    std::deque<std::vector<std::uint8_t>> tx_queue_;  // each entry is full frame bytes
    bool                            writing_ = false;
    std::atomic<bool>               closed_{false};
};

}  // namespace dkvs::net
