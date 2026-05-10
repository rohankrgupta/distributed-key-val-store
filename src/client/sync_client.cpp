#include "client/sync_client.hpp"

#include <asio.hpp>

#include <cstring>

#include "common/log.hpp"
#include "net/frame.hpp"

namespace dkvs::client {

namespace {

// Send req_type/payload, read one response frame, return (type, payload).
std::optional<std::pair<net::MsgType, std::vector<std::uint8_t>>>
sync_round_trip(const Endpoint& ep, net::MsgType req_type, std::uint64_t corr_id,
                const std::vector<std::uint8_t>& payload,
                std::chrono::milliseconds timeout) {
    asio::io_context io;
    asio::ip::tcp::resolver resolver(io);
    asio::ip::tcp::socket   sock(io);

    std::error_code ec;
    auto results = resolver.resolve(ep.host, std::to_string(ep.port), ec);
    if (ec) return std::nullopt;

    asio::connect(sock, results, ec);
    if (ec) return std::nullopt;

    sock.set_option(asio::ip::tcp::no_delay(true), ec);

    // Write request frame
    net::FrameHeader hdr;
    hdr.type    = req_type;
    hdr.corr_id = corr_id;
    hdr.length  = static_cast<std::uint32_t>(payload.size());
    std::array<std::uint8_t, net::kHeaderSize> hdr_buf{};
    net::encode_header(hdr, hdr_buf);

    std::vector<std::uint8_t> frame;
    frame.reserve(net::kHeaderSize + payload.size());
    frame.insert(frame.end(), hdr_buf.begin(), hdr_buf.end());
    frame.insert(frame.end(), payload.begin(), payload.end());

    asio::write(sock, asio::buffer(frame), ec);
    if (ec) return std::nullopt;

    // Read response frame, with a deadline.
    asio::steady_timer deadline(io);
    deadline.expires_after(timeout);
    deadline.async_wait([&](std::error_code) { sock.cancel(); });

    std::array<std::uint8_t, net::kHeaderSize> resp_hdr_buf{};
    asio::read(sock, asio::buffer(resp_hdr_buf), ec);
    if (ec) return std::nullopt;

    auto resp_hdr = net::decode_header({resp_hdr_buf});
    if (!resp_hdr) return std::nullopt;

    std::vector<std::uint8_t> resp_payload(resp_hdr->length);
    if (resp_hdr->length > 0) {
        asio::read(sock, asio::buffer(resp_payload), ec);
        if (ec) return std::nullopt;
    }

    return std::make_pair(resp_hdr->type, std::move(resp_payload));
}

}  // namespace

SyncClient::SyncClient(std::vector<Endpoint> endpoints, ClientId client_id,
                       std::chrono::milliseconds rpc_timeout)
    : endpoints_(std::move(endpoints)),
      client_id_(client_id),
      timeout_(rpc_timeout) {}

template <class Req, class Resp>
raft::Status SyncClient::do_call(net::MsgType req_type, net::MsgType resp_type,
                                 const Req& req, Resp& out) {
    auto payload = encode_payload(req);
    std::uint64_t corr = next_req_id_;

    // Try up to 2 * cluster_size attempts before giving up.
    std::size_t max_attempts = endpoints_.size() * 2 + 1;
    std::size_t cursor = 0;

    // Order endpoints by leader_hint_ first.
    std::vector<Endpoint> order;
    order.reserve(endpoints_.size());
    if (leader_hint_) {
        for (const auto& e : endpoints_) {
            if (e.id == *leader_hint_) order.push_back(e);
        }
    }
    for (const auto& e : endpoints_) {
        if (!leader_hint_ || e.id != *leader_hint_) order.push_back(e);
    }

    for (std::size_t attempt = 0; attempt < max_attempts; ++attempt) {
        const auto& ep = order[cursor % order.size()];
        ++cursor;

        auto rr = sync_round_trip(ep, req_type, corr, payload, timeout_);
        if (!rr || rr->first != resp_type) {
            continue;
        }
        try {
            // Caller-supplied decoder fills `out`.
            out = Resp::decode(std::span<const std::uint8_t>{rr->second.data(),
                                                             rr->second.size()});
        } catch (...) {
            continue;
        }
        if (out.status == raft::Status::NotLeader) {
            if (out.leader_hint != 0) {
                leader_hint_ = out.leader_hint;
                // Re-order so the hinted leader is next.
                for (std::size_t i = cursor; i < cursor + order.size(); ++i) {
                    if (order[i % order.size()].id == out.leader_hint) {
                        cursor = i;
                        break;
                    }
                }
            }
            continue;
        }
        return out.status;
    }
    return raft::Status::Timeout;
}

// We need a tiny adapter so the templated do_call can decode each Resp via
// a static method. Define them inline here as wrappers around the existing
// free decode functions.
struct PutR : raft::ClientPutResp {
    static PutR decode(std::span<const std::uint8_t> p) {
        PutR r;
        static_cast<raft::ClientPutResp&>(r) = raft::decode_client_put_resp(p);
        return r;
    }
};
struct GetR : raft::ClientGetResp {
    static GetR decode(std::span<const std::uint8_t> p) {
        GetR r;
        static_cast<raft::ClientGetResp&>(r) = raft::decode_client_get_resp(p);
        return r;
    }
};
struct DelR : raft::ClientDeleteResp {
    static DelR decode(std::span<const std::uint8_t> p) {
        DelR r;
        static_cast<raft::ClientDeleteResp&>(r) = raft::decode_client_delete_resp(p);
        return r;
    }
};

raft::Status SyncClient::put(const std::string& key, const std::string& value) {
    raft::ClientPutReq req;
    req.client_id  = client_id_;
    req.request_id = next_req_id_++;
    req.key   = key;
    req.value = value;
    PutR out;
    return do_call<raft::ClientPutReq, PutR>(net::MsgType::ClientPut,
                                             net::MsgType::ClientPutReply, req, out);
}

std::pair<raft::Status, std::string> SyncClient::get(const std::string& key) {
    raft::ClientGetReq req;
    req.client_id  = client_id_;
    req.request_id = next_req_id_++;
    req.key   = key;
    GetR out;
    auto s = do_call<raft::ClientGetReq, GetR>(net::MsgType::ClientGet,
                                               net::MsgType::ClientGetReply, req, out);
    return {s, std::move(out.value)};
}

std::pair<raft::Status, bool> SyncClient::erase(const std::string& key) {
    raft::ClientDeleteReq req;
    req.client_id  = client_id_;
    req.request_id = next_req_id_++;
    req.key   = key;
    DelR out;
    auto s = do_call<raft::ClientDeleteReq, DelR>(net::MsgType::ClientDelete,
                                                  net::MsgType::ClientDeleteReply, req, out);
    return {s, out.existed};
}

}  // namespace dkvs::client
