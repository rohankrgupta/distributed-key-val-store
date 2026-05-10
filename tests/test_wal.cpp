// Tests the on-disk WAL: round-trip, replay across "process restart"
// (re-opening the same dir), and tail-truncation tolerance for a partially
// written record (simulated crash mid-fsync).

#include <gtest/gtest.h>

#include <cstdio>
#include <filesystem>
#include <fstream>

#include "raft/messages.hpp"
#include "storage/wal.hpp"

namespace fs = std::filesystem;

namespace {

class TempDir {
   public:
    TempDir() {
        path_ = fs::temp_directory_path() /
                ("dkvs-wal-" + std::to_string(::getpid()) + "-" +
                 std::to_string(reinterpret_cast<std::uintptr_t>(this)));
        fs::create_directories(path_);
    }
    ~TempDir() {
        std::error_code ec;
        fs::remove_all(path_, ec);
    }
    const fs::path& path() const { return path_; }
   private:
    fs::path path_;
};

dkvs::raft::LogEntry mk(dkvs::Term term, dkvs::LogIndex idx, std::string key, std::string val) {
    dkvs::raft::LogEntry e;
    e.term = term;
    e.index = idx;
    e.cmd.op = dkvs::raft::CmdOp::Put;
    e.cmd.key = std::move(key);
    e.cmd.value = std::move(val);
    return e;
}

}  // namespace

TEST(Wal, StateRoundtripAcrossReopen) {
    TempDir tmp;
    {
        dkvs::storage::Wal wal(tmp.path());
        dkvs::storage::PersistentState s{/*term=*/42, /*voted_for=*/7};
        wal.save_state(s);
    }
    dkvs::storage::Wal wal2(tmp.path());
    auto s = wal2.load_state();
    EXPECT_EQ(s.current_term, 42u);
    EXPECT_EQ(s.voted_for, 7u);
}

TEST(Wal, EntriesRoundtripAcrossReopen) {
    TempDir tmp;
    {
        dkvs::storage::Wal wal(tmp.path());
        wal.append_entries({mk(1, 1, "a", "1"), mk(1, 2, "b", "2")});
        wal.append_entries({mk(2, 3, "c", "3")});
    }
    dkvs::storage::Wal wal2(tmp.path());
    auto entries = wal2.load_entries();
    ASSERT_EQ(entries.size(), 3u);
    EXPECT_EQ(entries[0].cmd.key, "a");
    EXPECT_EQ(entries[1].cmd.key, "b");
    EXPECT_EQ(entries[2].cmd.key, "c");
    EXPECT_EQ(entries[2].term, 2u);
}

TEST(Wal, TruncateAfterRewritesFile) {
    TempDir tmp;
    dkvs::storage::Wal wal(tmp.path());
    wal.append_entries({mk(1, 1, "a", "1"), mk(1, 2, "b", "2"), mk(1, 3, "c", "3")});
    wal.truncate_after(1);
    dkvs::storage::Wal wal2(tmp.path());
    auto entries = wal2.load_entries();
    ASSERT_EQ(entries.size(), 1u);
    EXPECT_EQ(entries[0].cmd.key, "a");
}

TEST(Wal, PartialTailRecordIsIgnored) {
    TempDir tmp;
    {
        dkvs::storage::Wal wal(tmp.path());
        wal.append_entries({mk(1, 1, "a", "1"), mk(1, 2, "b", "2")});
    }
    // Simulate a crash mid-fsync: append garbage bytes at the end.
    auto path = tmp.path() / "log.bin";
    std::ofstream out(path, std::ios::binary | std::ios::app);
    const char garbage[] = {0x12, 0x34, 0x56};
    out.write(garbage, sizeof(garbage));
    out.close();

    dkvs::storage::Wal wal2(tmp.path());
    auto entries = wal2.load_entries();
    ASSERT_EQ(entries.size(), 2u);  // garbage discarded, prior records intact
    EXPECT_EQ(entries[1].cmd.key, "b");
}
