#include "storage/wal.hpp"

namespace dkvs::storage {

Wal::Wal(std::filesystem::path dir) : dir_(std::move(dir)) {}

PersistentState Wal::load_state() { return state_; }

std::vector<raft::LogEntry> Wal::load_entries() { return entries_; }

void Wal::save_state(const PersistentState& s) { state_ = s; }

void Wal::append_entries(const std::vector<raft::LogEntry>& entries) {
    entries_.insert(entries_.end(), entries.begin(), entries.end());
}

void Wal::truncate_after(LogIndex last_kept) {
    while (!entries_.empty() && entries_.back().index > last_kept) {
        entries_.pop_back();
    }
}

}  // namespace dkvs::storage
