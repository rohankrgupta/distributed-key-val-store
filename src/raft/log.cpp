#include "raft/log.hpp"

#include <stdexcept>

namespace dkvs::raft {

RaftLog::RaftLog() = default;

LogIndex RaftLog::last_index() const noexcept {
    return entries_.empty() ? 0 : entries_.back().index;
}

Term RaftLog::last_term() const noexcept {
    return entries_.empty() ? 0 : entries_.back().term;
}

Term RaftLog::term_at(LogIndex idx) const {
    if (idx == 0) return 0;
    if (idx > last_index()) throw std::out_of_range("term_at: idx > last_index");
    return entries_[idx - 1].term;
}

std::optional<LogEntry> RaftLog::get(LogIndex idx) const {
    if (idx == 0 || idx > last_index()) return std::nullopt;
    return entries_[idx - 1];
}

LogIndex RaftLog::append(LogEntry entry) {
    entry.index = last_index() + 1;
    entries_.push_back(std::move(entry));
    return entries_.back().index;
}

void RaftLog::truncate_after(LogIndex last_kept) {
    if (last_kept >= last_index()) return;
    entries_.resize(last_kept);  // size now equals last_kept
}

std::vector<LogEntry> RaftLog::entries_after(LogIndex idx_from) const {
    std::vector<LogEntry> out;
    if (idx_from >= last_index()) return out;
    out.reserve(last_index() - idx_from);
    for (LogIndex i = idx_from + 1; i <= last_index(); ++i) {
        out.push_back(entries_[i - 1]);
    }
    return out;
}

RaftLog::MergeResult RaftLog::merge_from_leader(LogIndex prev_log_index,
                                                const std::vector<LogEntry>& entries) {
    MergeResult out;
    LogIndex idx = prev_log_index;
    for (const auto& e : entries) {
        ++idx;
        if (idx <= last_index()) {
            if (entries_[idx - 1].term == e.term) {
                continue;  // already present, skip
            }
            // Conflict: drop everything from here on.
            entries_.resize(idx - 1);
            out.truncated    = true;
            out.truncated_to = idx - 1;
        }
        LogEntry copy = e;
        copy.index = idx;
        entries_.push_back(copy);
        out.newly_appended.push_back(std::move(copy));
    }
    return out;
}

}  // namespace dkvs::raft
