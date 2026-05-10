#pragma once

#include <string>
#include <vector>

#include "common/types.hpp"
#include "net/frame.hpp"

namespace dkvs::raft {

// State machine command applied to the KV store. Encoded into a LogEntry.
enum class CmdOp : std::uint8_t { Noop = 0, Put = 1, Delete = 2 };

struct Command {
    CmdOp       op = CmdOp::Noop;
    std::string key;
    std::string value;  // empty for Delete/Noop
    ClientId    client_id = 0;
    RequestId   request_id = 0;
};

struct LogEntry {
    Term     term  = kInitialTerm;
    LogIndex index = kNoIndex;
    Command  cmd;
};

void encode(net::Writer& w, const Command& c);
Command decode_command(net::Reader& r);
void encode(net::Writer& w, const LogEntry& e);
LogEntry decode_log_entry(net::Reader& r);

// ---------- Raft RPCs ----------

struct RequestVoteReq {
    Term     term = 0;
    NodeId   candidate_id = 0;
    LogIndex last_log_index = 0;
    Term     last_log_term = 0;
};
struct RequestVoteResp {
    Term term = 0;
    bool vote_granted = false;
};

struct AppendEntriesReq {
    Term                   term = 0;
    NodeId                 leader_id = 0;
    LogIndex               prev_log_index = 0;
    Term                   prev_log_term = 0;
    LogIndex               leader_commit = 0;
    std::vector<LogEntry>  entries;
};
struct AppendEntriesResp {
    Term     term = 0;
    bool     success = false;
    // Hint used by the leader to back-step nextIndex faster on conflict.
    LogIndex conflict_index = 0;
    Term     conflict_term  = 0;
};

std::vector<std::uint8_t> encode_payload(const RequestVoteReq& m);
std::vector<std::uint8_t> encode_payload(const RequestVoteResp& m);
std::vector<std::uint8_t> encode_payload(const AppendEntriesReq& m);
std::vector<std::uint8_t> encode_payload(const AppendEntriesResp& m);

RequestVoteReq    decode_request_vote_req(std::span<const std::uint8_t> p);
RequestVoteResp   decode_request_vote_resp(std::span<const std::uint8_t> p);
AppendEntriesReq  decode_append_entries_req(std::span<const std::uint8_t> p);
AppendEntriesResp decode_append_entries_resp(std::span<const std::uint8_t> p);

}  // namespace dkvs::raft
