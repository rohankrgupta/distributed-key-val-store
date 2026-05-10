#include <gtest/gtest.h>

#include "raft/messages.hpp"

using namespace dkvs::raft;

TEST(RaftMessages, RequestVoteRoundtrip) {
    RequestVoteReq m{42, 7, 100, 41};
    auto bytes = encode_payload(m);
    auto back  = decode_request_vote_req({bytes.data(), bytes.size()});
    EXPECT_EQ(back.term,           42u);
    EXPECT_EQ(back.candidate_id,   7u);
    EXPECT_EQ(back.last_log_index, 100u);
    EXPECT_EQ(back.last_log_term,  41u);
}

TEST(RaftMessages, AppendEntriesRoundtrip) {
    AppendEntriesReq m;
    m.term = 5;
    m.leader_id = 3;
    m.prev_log_index = 10;
    m.prev_log_term  = 4;
    m.leader_commit  = 9;
    LogEntry e;
    e.term = 5; e.index = 11;
    e.cmd.op = CmdOp::Put; e.cmd.key = "foo"; e.cmd.value = "bar";
    e.cmd.client_id = 7; e.cmd.request_id = 99;
    m.entries = {e};

    auto bytes = encode_payload(m);
    auto back  = decode_append_entries_req({bytes.data(), bytes.size()});
    EXPECT_EQ(back.term, 5u);
    EXPECT_EQ(back.leader_id, 3u);
    EXPECT_EQ(back.prev_log_index, 10u);
    EXPECT_EQ(back.prev_log_term,  4u);
    EXPECT_EQ(back.leader_commit,  9u);
    ASSERT_EQ(back.entries.size(), 1u);
    EXPECT_EQ(back.entries[0].cmd.key, "foo");
    EXPECT_EQ(back.entries[0].cmd.value, "bar");
    EXPECT_EQ(back.entries[0].cmd.client_id, 7u);
    EXPECT_EQ(back.entries[0].cmd.request_id, 99u);
    EXPECT_EQ(back.entries[0].cmd.op, CmdOp::Put);
}
