#include "raft/client_messages.hpp"

namespace dkvs::raft {

const char* to_string(Status s) {
    switch (s) {
        case Status::Ok:        return "Ok";
        case Status::NotLeader: return "NotLeader";
        case Status::NotFound:  return "NotFound";
        case Status::Timeout:   return "Timeout";
        case Status::Internal:  return "Internal";
    }
    return "?";
}

namespace {
void put_id(net::Writer& w, ClientId c, RequestId r) {
    w.put_u64(c);
    w.put_u64(r);
}
void get_id(net::Reader& r, ClientId& c, RequestId& q) {
    c = r.get_u64();
    q = r.get_u64();
}
}  // namespace

std::vector<std::uint8_t> encode_payload(const ClientPutReq& m) {
    net::Writer w; put_id(w, m.client_id, m.request_id);
    w.put_string(m.key); w.put_string(m.value);
    return w.take();
}
std::vector<std::uint8_t> encode_payload(const ClientGetReq& m) {
    net::Writer w; put_id(w, m.client_id, m.request_id);
    w.put_string(m.key);
    return w.take();
}
std::vector<std::uint8_t> encode_payload(const ClientDeleteReq& m) {
    net::Writer w; put_id(w, m.client_id, m.request_id);
    w.put_string(m.key);
    return w.take();
}
std::vector<std::uint8_t> encode_payload(const ClientPutResp& m) {
    net::Writer w; w.put_u8(static_cast<std::uint8_t>(m.status));
    w.put_u32(m.leader_hint);
    return w.take();
}
std::vector<std::uint8_t> encode_payload(const ClientGetResp& m) {
    net::Writer w; w.put_u8(static_cast<std::uint8_t>(m.status));
    w.put_u32(m.leader_hint); w.put_string(m.value);
    return w.take();
}
std::vector<std::uint8_t> encode_payload(const ClientDeleteResp& m) {
    net::Writer w; w.put_u8(static_cast<std::uint8_t>(m.status));
    w.put_u32(m.leader_hint); w.put_bool(m.existed);
    return w.take();
}

ClientPutReq decode_client_put_req(std::span<const std::uint8_t> p) {
    net::Reader r(p); ClientPutReq m;
    get_id(r, m.client_id, m.request_id);
    m.key = r.get_string(); m.value = r.get_string();
    return m;
}
ClientGetReq decode_client_get_req(std::span<const std::uint8_t> p) {
    net::Reader r(p); ClientGetReq m;
    get_id(r, m.client_id, m.request_id);
    m.key = r.get_string();
    return m;
}
ClientDeleteReq decode_client_delete_req(std::span<const std::uint8_t> p) {
    net::Reader r(p); ClientDeleteReq m;
    get_id(r, m.client_id, m.request_id);
    m.key = r.get_string();
    return m;
}
ClientPutResp decode_client_put_resp(std::span<const std::uint8_t> p) {
    net::Reader r(p); ClientPutResp m;
    m.status = static_cast<Status>(r.get_u8());
    m.leader_hint = r.get_u32();
    return m;
}
ClientGetResp decode_client_get_resp(std::span<const std::uint8_t> p) {
    net::Reader r(p); ClientGetResp m;
    m.status = static_cast<Status>(r.get_u8());
    m.leader_hint = r.get_u32();
    m.value = r.get_string();
    return m;
}
ClientDeleteResp decode_client_delete_resp(std::span<const std::uint8_t> p) {
    net::Reader r(p); ClientDeleteResp m;
    m.status = static_cast<Status>(r.get_u8());
    m.leader_hint = r.get_u32();
    m.existed = r.get_bool();
    return m;
}

}  // namespace dkvs::raft
