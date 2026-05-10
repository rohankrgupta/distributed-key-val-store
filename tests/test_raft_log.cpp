#include <gtest/gtest.h>

#include "raft/log.hpp"

using namespace dkvs::raft;

namespace {
LogEntry mk(dkvs::Term t, std::string key = {}) {
    LogEntry e;
    e.term = t;
    e.cmd.op  = key.empty() ? CmdOp::Noop : CmdOp::Put;
    e.cmd.key = std::move(key);
    return e;
}
}

TEST(RaftLog, AppendAndQuery) {
    RaftLog log;
    EXPECT_TRUE(log.empty());
    EXPECT_EQ(log.last_index(), 0u);
    EXPECT_EQ(log.last_term(),  0u);

    auto i1 = log.append(mk(1));
    auto i2 = log.append(mk(1, "k1"));
    auto i3 = log.append(mk(2, "k2"));
    EXPECT_EQ(i1, 1u);
    EXPECT_EQ(i2, 2u);
    EXPECT_EQ(i3, 3u);
    EXPECT_EQ(log.last_index(), 3u);
    EXPECT_EQ(log.last_term(),  2u);

    EXPECT_EQ(log.term_at(0), 0u);
    EXPECT_EQ(log.term_at(1), 1u);
    EXPECT_EQ(log.term_at(3), 2u);
    EXPECT_THROW((void)log.term_at(4), std::out_of_range);
}

TEST(RaftLog, EntriesAfter) {
    RaftLog log;
    log.append(mk(1));
    log.append(mk(1));
    log.append(mk(2));
    auto v = log.entries_after(1);
    ASSERT_EQ(v.size(), 2u);
    EXPECT_EQ(v[0].index, 2u);
    EXPECT_EQ(v[1].index, 3u);
    EXPECT_TRUE(log.entries_after(3).empty());
}

TEST(RaftLog, MergeFromLeader_NoConflict) {
    RaftLog log;
    log.append(mk(1));
    std::vector<LogEntry> from_leader = {mk(1), mk(2)};
    log.merge_from_leader(/*prev_log_index=*/1, from_leader);
    EXPECT_EQ(log.last_index(), 3u);
    EXPECT_EQ(log.term_at(2), 1u);
    EXPECT_EQ(log.term_at(3), 2u);
}

TEST(RaftLog, MergeFromLeader_TruncatesOnConflict) {
    RaftLog log;
    log.append(mk(1));
    log.append(mk(2));   // index 2, term 2 — will be conflicting
    log.append(mk(2));   // index 3, term 2 — should be truncated

    std::vector<LogEntry> from_leader = {mk(3), mk(3)};  // new entries at idx 2,3 term 3
    log.merge_from_leader(/*prev_log_index=*/1, from_leader);
    EXPECT_EQ(log.last_index(), 3u);
    EXPECT_EQ(log.term_at(2), 3u);
    EXPECT_EQ(log.term_at(3), 3u);
}

TEST(RaftLog, MergeFromLeader_IdempotentRetry) {
    RaftLog log;
    log.append(mk(1));
    log.append(mk(1));
    auto before = log.last_index();
    std::vector<LogEntry> already_have = {mk(1)};
    log.merge_from_leader(/*prev_log_index=*/1, already_have);
    EXPECT_EQ(log.last_index(), before);
}
