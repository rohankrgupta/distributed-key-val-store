#pragma once

#include <filesystem>
#include <optional>
#include <string>
#include <vector>

#include "raft/messages.hpp"

namespace dkvs::storage {

// Persistent Raft state — required for safety across crashes.
struct PersistentState {
    Term     current_term = kInitialTerm;
    NodeId   voted_for    = kNoNode;
};

// Write-ahead log abstraction. The phase-1 implementation is a stub that
// keeps state in memory; phase-4 will replace this with an append-only file
// + fsync + replay on boot. The interface is shaped so that swap-in is local.
class Wal {
   public:
    explicit Wal(std::filesystem::path dir);

    // Recover persistent state and the existing log entries from disk.
    // Phase 1: returns defaults (no-op); kept here so RaftNode can call it.
    PersistentState load_state();
    std::vector<raft::LogEntry> load_entries();

    // Persist the updated state. Phase 1: in-memory only.
    void save_state(const PersistentState& s);

    // Append entries to the log. Phase 1: in-memory only.
    void append_entries(const std::vector<raft::LogEntry>& entries);

    // Truncate the persisted log so its last index is `last_kept`.
    void truncate_after(LogIndex last_kept);

   private:
    std::filesystem::path           dir_;
    PersistentState                 state_;
    std::vector<raft::LogEntry>     entries_;
};

}  // namespace dkvs::storage
