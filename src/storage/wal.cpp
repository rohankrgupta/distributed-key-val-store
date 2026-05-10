#include "storage/wal.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <stdexcept>
#include <string>
#include <system_error>

#include "common/log.hpp"
#include "net/frame.hpp"

namespace dkvs::storage {

namespace fs = std::filesystem;

namespace {

constexpr std::uint32_t kRecordMagic = 0x4C415752;  // "RWAL" LE
constexpr std::uint32_t kStateMagic  = 0x54415453;  // "STAT" LE

// Standard CRC-32 (IEEE 802.3 polynomial 0xEDB88320). Tiny inline table-free
// version is fine here — WAL writes are dominated by fsync, not CRC math.
std::uint32_t crc32(const std::uint8_t* data, std::size_t n) {
    std::uint32_t crc = 0xFFFFFFFFu;
    for (std::size_t i = 0; i < n; ++i) {
        crc ^= data[i];
        for (int k = 0; k < 8; ++k) {
            crc = (crc >> 1) ^ (0xEDB88320u & -(crc & 1u));
        }
    }
    return crc ^ 0xFFFFFFFFu;
}

void put_u32_le(std::uint8_t* p, std::uint32_t v) {
    p[0] = static_cast<std::uint8_t>(v);
    p[1] = static_cast<std::uint8_t>(v >> 8);
    p[2] = static_cast<std::uint8_t>(v >> 16);
    p[3] = static_cast<std::uint8_t>(v >> 24);
}
std::uint32_t get_u32_le(const std::uint8_t* p) {
    return static_cast<std::uint32_t>(p[0])
         | (static_cast<std::uint32_t>(p[1]) << 8)
         | (static_cast<std::uint32_t>(p[2]) << 16)
         | (static_cast<std::uint32_t>(p[3]) << 24);
}

class FdGuard {
   public:
    explicit FdGuard(int fd) : fd_(fd) {}
    ~FdGuard() { if (fd_ >= 0) ::close(fd_); }
    FdGuard(const FdGuard&) = delete;
    FdGuard& operator=(const FdGuard&) = delete;
    int get() const { return fd_; }
    int release() { int t = fd_; fd_ = -1; return t; }
   private:
    int fd_;
};

void must_fsync(int fd) {
    if (::fsync(fd) != 0) {
        throw std::system_error(errno, std::generic_category(), "fsync");
    }
}

void must_write(int fd, const void* p, std::size_t n) {
    const auto* b = static_cast<const std::uint8_t*>(p);
    while (n > 0) {
        ssize_t w = ::write(fd, b, n);
        if (w < 0) {
            if (errno == EINTR) continue;
            throw std::system_error(errno, std::generic_category(), "write");
        }
        b += static_cast<std::size_t>(w);
        n -= static_cast<std::size_t>(w);
    }
}

// Read up to n bytes; returns the number actually read. Short reads at EOF
// are normal at the tail of a partially-written record.
std::size_t read_some(int fd, void* p, std::size_t n) {
    auto* b = static_cast<std::uint8_t*>(p);
    std::size_t total = 0;
    while (total < n) {
        ssize_t r = ::read(fd, b + total, n - total);
        if (r == 0) break;
        if (r < 0) {
            if (errno == EINTR) continue;
            throw std::system_error(errno, std::generic_category(), "read");
        }
        total += static_cast<std::size_t>(r);
    }
    return total;
}

}  // namespace

Wal::Wal(fs::path dir) : dir_(std::move(dir)) {
    std::error_code ec;
    fs::create_directories(dir_, ec);
    if (ec) {
        DKVS_WARN("wal", "create_directories({}) failed: {}", dir_.string(), ec.message());
    }
}

PersistentState Wal::load_state() {
    auto path = dir_ / "state.dat";
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) return PersistentState{};
    FdGuard g(fd);

    std::array<std::uint8_t, 4 + 4 + 8 + 4 + 4> buf{};
    auto n = read_some(g.get(), buf.data(), buf.size());
    if (n != buf.size()) return PersistentState{};

    if (get_u32_le(buf.data()) != kStateMagic) return PersistentState{};
    auto crc_stored = get_u32_le(buf.data() + 4);
    auto crc_calc   = crc32(buf.data() + 8, buf.size() - 8);
    if (crc_calc != crc_stored) {
        DKVS_WARN("wal", "state.dat CRC mismatch — ignoring");
        return PersistentState{};
    }

    PersistentState s;
    s.current_term = static_cast<Term>(get_u32_le(buf.data() + 8))
                   | (static_cast<Term>(get_u32_le(buf.data() + 12)) << 32);
    s.voted_for    = get_u32_le(buf.data() + 16);
    state_ = s;
    return s;
}

std::vector<raft::LogEntry> Wal::load_entries() {
    auto path = dir_ / "log.bin";
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) return {};
    FdGuard g(fd);

    std::vector<raft::LogEntry> entries;
    std::array<std::uint8_t, 12> hdr_buf{};  // magic(4) | crc(4) | length(4)
    while (true) {
        auto n = read_some(g.get(), hdr_buf.data(), hdr_buf.size());
        if (n == 0) break;       // clean EOF
        if (n != hdr_buf.size()) {
            DKVS_WARN("wal", "log.bin truncated header — stopping replay");
            break;
        }
        auto magic  = get_u32_le(hdr_buf.data());
        auto crc    = get_u32_le(hdr_buf.data() + 4);
        auto length = get_u32_le(hdr_buf.data() + 8);
        if (magic != kRecordMagic || length > net::kMaxPayload) {
            DKVS_WARN("wal", "log.bin bad header — stopping replay");
            break;
        }
        std::vector<std::uint8_t> body(length);
        auto br = read_some(g.get(), body.data(), body.size());
        if (br != length) {
            DKVS_WARN("wal", "log.bin truncated body — stopping replay");
            break;
        }
        if (crc32(body.data(), body.size()) != crc) {
            DKVS_WARN("wal", "log.bin record CRC mismatch — stopping replay");
            break;
        }
        try {
            net::Reader r(std::span<const std::uint8_t>{body.data(), body.size()});
            entries.push_back(raft::decode_log_entry(r));
        } catch (const net::DecodeError& e) {
            DKVS_WARN("wal", "decode error during replay: {}", e.what());
            break;
        }
    }
    entries_ = entries;
    return entries;
}

void Wal::save_state(const PersistentState& s) {
    state_ = s;
    auto tmp = dir_ / "state.dat.tmp";
    auto path = dir_ / "state.dat";
    int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) throw std::system_error(errno, std::generic_category(), "open state.tmp");
    FdGuard g(fd);

    std::array<std::uint8_t, 4 + 4 + 8 + 4 + 4> buf{};
    put_u32_le(buf.data() + 8,  static_cast<std::uint32_t>(s.current_term));
    put_u32_le(buf.data() + 12, static_cast<std::uint32_t>(s.current_term >> 32));
    put_u32_le(buf.data() + 16, s.voted_for);
    // 4 bytes of zero padding after voted_for (buf indices 20..23) for alignment.
    put_u32_le(buf.data(),     kStateMagic);
    put_u32_le(buf.data() + 4, crc32(buf.data() + 8, buf.size() - 8));

    must_write(g.get(), buf.data(), buf.size());
    must_fsync(g.get());
    g.release();
    ::close(fd);

    if (::rename(tmp.c_str(), path.c_str()) != 0) {
        throw std::system_error(errno, std::generic_category(), "rename state.dat");
    }
    // Best-effort fsync of the directory so the rename is durable.
    int dfd = ::open(dir_.c_str(), O_RDONLY);
    if (dfd >= 0) { ::fsync(dfd); ::close(dfd); }
}

void Wal::append_entries(const std::vector<raft::LogEntry>& entries) {
    if (entries.empty()) return;
    entries_.insert(entries_.end(), entries.begin(), entries.end());

    auto path = dir_ / "log.bin";
    int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (fd < 0) throw std::system_error(errno, std::generic_category(), "open log.bin");
    FdGuard g(fd);

    for (const auto& e : entries) {
        net::Writer w;
        encode(w, e);
        const auto& body = w.data();

        std::array<std::uint8_t, 12> hdr{};
        put_u32_le(hdr.data(),     kRecordMagic);
        put_u32_le(hdr.data() + 4, crc32(body.data(), body.size()));
        put_u32_le(hdr.data() + 8, static_cast<std::uint32_t>(body.size()));

        must_write(g.get(), hdr.data(), hdr.size());
        if (!body.empty()) must_write(g.get(), body.data(), body.size());
    }
    must_fsync(g.get());
}

void Wal::truncate_after(LogIndex last_kept) {
    while (!entries_.empty() && entries_.back().index > last_kept) {
        entries_.pop_back();
    }
    // Rewrite log.bin from scratch. Truncations are rare (only on the
    // follower's conflict path) so the cost of a full rewrite is acceptable
    // — we trade complexity for durability simplicity.
    auto tmp  = dir_ / "log.bin.tmp";
    auto path = dir_ / "log.bin";
    int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) throw std::system_error(errno, std::generic_category(), "open log.bin.tmp");
    FdGuard g(fd);

    for (const auto& e : entries_) {
        net::Writer w;
        encode(w, e);
        const auto& body = w.data();

        std::array<std::uint8_t, 12> hdr{};
        put_u32_le(hdr.data(),     kRecordMagic);
        put_u32_le(hdr.data() + 4, crc32(body.data(), body.size()));
        put_u32_le(hdr.data() + 8, static_cast<std::uint32_t>(body.size()));
        must_write(g.get(), hdr.data(), hdr.size());
        if (!body.empty()) must_write(g.get(), body.data(), body.size());
    }
    must_fsync(g.get());
    g.release();
    ::close(fd);
    if (::rename(tmp.c_str(), path.c_str()) != 0) {
        throw std::system_error(errno, std::generic_category(), "rename log.bin");
    }
    int dfd = ::open(dir_.c_str(), O_RDONLY);
    if (dfd >= 0) { ::fsync(dfd); ::close(dfd); }
}

}  // namespace dkvs::storage
