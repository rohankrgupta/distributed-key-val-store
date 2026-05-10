#pragma once

#include <cstddef>
#include <optional>
#include <vector>

#include "raft/messages.hpp"

namespace dkvs::raft {

// In-memory Raft log. Index 0 is reserved (entries are 1-indexed in Raft);
// internally entries are stored in a vector with entries_[i].index == i+1.
//
// Persistence is bolted on via storage::Wal at the RaftNode level — this
// class is intentionally storage-agnostic so it can be unit-tested in isolation.
class RaftLog {
   public:
    RaftLog();

    LogIndex last_index() const noexcept;
    Term     last_term()  const noexcept;
    bool     empty()      const noexcept { return entries_.empty(); }
    std::size_t size()    const noexcept { return entries_.size(); }

    // Returns the term of the entry at `idx`, or 0 if idx == 0.
    // Throws std::out_of_range if idx > last_index().
    Term term_at(LogIndex idx) const;

    // Returns nullopt if idx is out of range.
    std::optional<LogEntry> get(LogIndex idx) const;

    // Append a single entry. Its `index` field is set automatically.
    LogIndex append(LogEntry entry);

    // Truncate the log so that the last entry is at `last_kept`.
    // Used when reconciling with the leader's prev_log_index/prev_log_term.
    void truncate_after(LogIndex last_kept);

    // Returns entries (idx_from .. last_index()] inclusive on the right,
    // exclusive on the left. Used by the leader to build AppendEntries.
    std::vector<LogEntry> entries_after(LogIndex idx_from) const;

    struct MergeResult {
        bool                    truncated      = false;  // any pre-existing entry was dropped
        LogIndex                truncated_to   = 0;       // log was truncated so last index = this
        std::vector<LogEntry>   newly_appended;           // entries actually added (in order)
    };

    // Apply the log replication rules from §5.3 of the Raft paper:
    // for each leader-supplied entry, if there's a conflict at the same
    // index, truncate from there and append. Already-present matching
    // entries are skipped (idempotent). The result tells the caller exactly
    // what changed so the WAL can be kept in sync without rewriting every
    // time.
    MergeResult merge_from_leader(LogIndex prev_log_index,
                                  const std::vector<LogEntry>& entries);

   private:
    // entries_[0] has index=1; we keep no sentinel.
    std::vector<LogEntry> entries_;
};

}  // namespace dkvs::raft
