#include "raft/messages.hpp"

namespace dkvs::raft {

void encode(net::Writer& w, const Command& c) {
    w.put_u8(static_cast<std::uint8_t>(c.op));
    w.put_string(c.key);
    w.put_string(c.value);
    w.put_u64(c.client_id);
    w.put_u64(c.request_id);
}

Command decode_command(net::Reader& r) {
    Command c;
    c.op         = static_cast<CmdOp>(r.get_u8());
    c.key        = r.get_string();
    c.value      = r.get_string();
    c.client_id  = r.get_u64();
    c.request_id = r.get_u64();
    return c;
}

void encode(net::Writer& w, const LogEntry& e) {
    w.put_u64(e.term);
    w.put_u64(e.index);
    encode(w, e.cmd);
}

LogEntry decode_log_entry(net::Reader& r) {
    LogEntry e;
    e.term  = r.get_u64();
    e.index = r.get_u64();
    e.cmd   = decode_command(r);
    return e;
}

std::vector<std::uint8_t> encode_payload(const RequestVoteReq& m) {
    net::Writer w;
    w.put_u64(m.term);
    w.put_u32(m.candidate_id);
    w.put_u64(m.last_log_index);
    w.put_u64(m.last_log_term);
    return w.take();
}
std::vector<std::uint8_t> encode_payload(const RequestVoteResp& m) {
    net::Writer w;
    w.put_u64(m.term);
    w.put_bool(m.vote_granted);
    return w.take();
}
std::vector<std::uint8_t> encode_payload(const AppendEntriesReq& m) {
    net::Writer w;
    w.put_u64(m.term);
    w.put_u32(m.leader_id);
    w.put_u64(m.prev_log_index);
    w.put_u64(m.prev_log_term);
    w.put_u64(m.leader_commit);
    w.put_u32(static_cast<std::uint32_t>(m.entries.size()));
    for (const auto& e : m.entries) encode(w, e);
    return w.take();
}
std::vector<std::uint8_t> encode_payload(const AppendEntriesResp& m) {
    net::Writer w;
    w.put_u64(m.term);
    w.put_bool(m.success);
    w.put_u64(m.conflict_index);
    w.put_u64(m.conflict_term);
    return w.take();
}

RequestVoteReq decode_request_vote_req(std::span<const std::uint8_t> p) {
    net::Reader r(p);
    RequestVoteReq m;
    m.term           = r.get_u64();
    m.candidate_id   = r.get_u32();
    m.last_log_index = r.get_u64();
    m.last_log_term  = r.get_u64();
    return m;
}
RequestVoteResp decode_request_vote_resp(std::span<const std::uint8_t> p) {
    net::Reader r(p);
    RequestVoteResp m;
    m.term         = r.get_u64();
    m.vote_granted = r.get_bool();
    return m;
}
AppendEntriesReq decode_append_entries_req(std::span<const std::uint8_t> p) {
    net::Reader r(p);
    AppendEntriesReq m;
    m.term           = r.get_u64();
    m.leader_id      = r.get_u32();
    m.prev_log_index = r.get_u64();
    m.prev_log_term  = r.get_u64();
    m.leader_commit  = r.get_u64();
    auto n           = r.get_u32();
    m.entries.reserve(n);
    for (std::uint32_t i = 0; i < n; ++i) m.entries.push_back(decode_log_entry(r));
    return m;
}
AppendEntriesResp decode_append_entries_resp(std::span<const std::uint8_t> p) {
    net::Reader r(p);
    AppendEntriesResp m;
    m.term           = r.get_u64();
    m.success        = r.get_bool();
    m.conflict_index = r.get_u64();
    m.conflict_term  = r.get_u64();
    return m;
}

}  // namespace dkvs::raft
