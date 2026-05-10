#pragma once

#include <string>
#include <vector>

#include "common/types.hpp"
#include "net/frame.hpp"

namespace dkvs::raft {

// Status codes returned to clients. NotLeader carries a hint to the leader
// in the reply so the client knows where to retry without bouncing through
// every node. Conflict is reserved for future CAS support.
enum class Status : std::uint8_t {
    Ok          = 0,
    NotLeader   = 1,
    NotFound    = 2,
    Timeout     = 3,
    Internal    = 4,
};

const char* to_string(Status s);

// ---------- requests ----------

struct ClientPutReq {
    ClientId    client_id  = 0;
    RequestId   request_id = 0;
    std::string key;
    std::string value;
};

struct ClientGetReq {
    ClientId    client_id  = 0;
    RequestId   request_id = 0;
    std::string key;
};

struct ClientDeleteReq {
    ClientId    client_id  = 0;
    RequestId   request_id = 0;
    std::string key;
};

// ---------- replies ----------

// All replies share a (status, leader_hint) preamble. leader_hint is the
// node id the client should retry against when status == NotLeader, or 0
// if unknown.
struct ClientPutResp {
    Status      status      = Status::Internal;
    NodeId      leader_hint = 0;
};

struct ClientGetResp {
    Status      status      = Status::Internal;
    NodeId      leader_hint = 0;
    std::string value;       // valid only when status == Ok
};

struct ClientDeleteResp {
    Status      status      = Status::Internal;
    NodeId      leader_hint = 0;
    bool        existed     = false;  // valid only when status == Ok
};

std::vector<std::uint8_t> encode_payload(const ClientPutReq& m);
std::vector<std::uint8_t> encode_payload(const ClientGetReq& m);
std::vector<std::uint8_t> encode_payload(const ClientDeleteReq& m);
std::vector<std::uint8_t> encode_payload(const ClientPutResp& m);
std::vector<std::uint8_t> encode_payload(const ClientGetResp& m);
std::vector<std::uint8_t> encode_payload(const ClientDeleteResp& m);

ClientPutReq     decode_client_put_req(std::span<const std::uint8_t> p);
ClientGetReq     decode_client_get_req(std::span<const std::uint8_t> p);
ClientDeleteReq  decode_client_delete_req(std::span<const std::uint8_t> p);
ClientPutResp    decode_client_put_resp(std::span<const std::uint8_t> p);
ClientGetResp    decode_client_get_resp(std::span<const std::uint8_t> p);
ClientDeleteResp decode_client_delete_resp(std::span<const std::uint8_t> p);

}  // namespace dkvs::raft
