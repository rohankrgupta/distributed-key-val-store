#pragma once

#include <array>
#include <bit>
#include <cstdint>
#include <cstring>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace dkvs::net {

// Wire format (little-endian):
//   magic   : u32  ('D','K','V','1' = 0x31564B44 LE)
//   version : u16
//   type    : u16  (MsgType)
//   corr_id : u64
//   length  : u32  (bytes of payload that follow)
//   payload : bytes[length]
//
// All multi-byte integers are little-endian on the wire. The Writer/Reader
// helpers below assume the host is little-endian and static_assert that.

static_assert(std::endian::native == std::endian::little,
              "Only little-endian hosts are supported");

constexpr std::uint32_t kFrameMagic   = 0x31564B44;  // "DKV1" LE
constexpr std::uint16_t kFrameVersion = 1;
constexpr std::size_t   kHeaderSize   = 4 + 2 + 2 + 8 + 4;  // = 20 bytes
constexpr std::uint32_t kMaxPayload   = 16u * 1024u * 1024u;  // 16 MiB sanity cap

enum class MsgType : std::uint16_t {
    // Raft inter-node
    RequestVote        = 1,
    RequestVoteReply   = 2,
    AppendEntries      = 3,
    AppendEntriesReply = 4,
    InstallSnapshot    = 5,
    InstallSnapshotReply = 6,

    // Client <-> node
    ClientGet          = 100,
    ClientGetReply     = 101,
    ClientPut          = 102,
    ClientPutReply     = 103,
    ClientDelete       = 104,
    ClientDeleteReply  = 105,
};

struct FrameHeader {
    std::uint32_t magic   = kFrameMagic;
    std::uint16_t version = kFrameVersion;
    MsgType       type{};
    std::uint64_t corr_id = 0;
    std::uint32_t length  = 0;
};

// Encode a header into 20 bytes. Writes exactly kHeaderSize bytes.
void encode_header(const FrameHeader& h, std::array<std::uint8_t, kHeaderSize>& out) noexcept;

// Decode a header. Returns nullopt if the magic/version are wrong or length exceeds cap.
std::optional<FrameHeader> decode_header(std::span<const std::uint8_t, kHeaderSize> in) noexcept;

// ---------- Payload codec ----------
//
// Hand-rolled payload encoding: little-endian fixed widths, length-prefixed
// strings/bytes (u32 length + bytes), length-prefixed vectors. Reader throws
// on truncation; the caller is expected to catch and treat as a malformed peer.

class DecodeError : public std::runtime_error {
   public:
    using std::runtime_error::runtime_error;
};

class Writer {
   public:
    void put_u8 (std::uint8_t  v) { buf_.push_back(v); }
    void put_u16(std::uint16_t v) { append_le(v); }
    void put_u32(std::uint32_t v) { append_le(v); }
    void put_u64(std::uint64_t v) { append_le(v); }
    void put_i32(std::int32_t  v) { append_le(static_cast<std::uint32_t>(v)); }
    void put_i64(std::int64_t  v) { append_le(static_cast<std::uint64_t>(v)); }
    void put_bool(bool v)         { put_u8(v ? 1 : 0); }

    void put_bytes(std::span<const std::uint8_t> b) {
        put_u32(static_cast<std::uint32_t>(b.size()));
        buf_.insert(buf_.end(), b.begin(), b.end());
    }
    void put_string(std::string_view s) {
        put_u32(static_cast<std::uint32_t>(s.size()));
        buf_.insert(buf_.end(),
                    reinterpret_cast<const std::uint8_t*>(s.data()),
                    reinterpret_cast<const std::uint8_t*>(s.data() + s.size()));
    }

    const std::vector<std::uint8_t>& data() const noexcept { return buf_; }
    std::vector<std::uint8_t>&& take() noexcept { return std::move(buf_); }

   private:
    template <class T>
    void append_le(T v) {
        for (std::size_t i = 0; i < sizeof(T); ++i) {
            buf_.push_back(static_cast<std::uint8_t>((v >> (8 * i)) & 0xFF));
        }
    }
    std::vector<std::uint8_t> buf_;
};

class Reader {
   public:
    explicit Reader(std::span<const std::uint8_t> in) : buf_(in) {}

    std::uint8_t  get_u8 () { return read_le<std::uint8_t>(); }
    std::uint16_t get_u16() { return read_le<std::uint16_t>(); }
    std::uint32_t get_u32() { return read_le<std::uint32_t>(); }
    std::uint64_t get_u64() { return read_le<std::uint64_t>(); }
    std::int32_t  get_i32() { return static_cast<std::int32_t>(read_le<std::uint32_t>()); }
    std::int64_t  get_i64() { return static_cast<std::int64_t>(read_le<std::uint64_t>()); }
    bool          get_bool(){ return get_u8() != 0; }

    std::vector<std::uint8_t> get_bytes() {
        auto n = get_u32();
        require(n);
        std::vector<std::uint8_t> out(buf_.data() + pos_, buf_.data() + pos_ + n);
        pos_ += n;
        return out;
    }
    std::string get_string() {
        auto n = get_u32();
        require(n);
        std::string s(reinterpret_cast<const char*>(buf_.data() + pos_), n);
        pos_ += n;
        return s;
    }

    bool exhausted() const noexcept { return pos_ == buf_.size(); }

   private:
    template <class T>
    T read_le() {
        require(sizeof(T));
        T v = 0;
        for (std::size_t i = 0; i < sizeof(T); ++i) {
            v |= static_cast<T>(static_cast<T>(buf_[pos_ + i]) << (8 * i));
        }
        pos_ += sizeof(T);
        return v;
    }
    void require(std::size_t n) {
        if (pos_ + n > buf_.size()) {
            throw DecodeError("frame payload truncated");
        }
    }
    std::span<const std::uint8_t> buf_;
    std::size_t pos_ = 0;
};

}  // namespace dkvs::net
