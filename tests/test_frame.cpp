#include <gtest/gtest.h>

#include "net/frame.hpp"

using namespace dkvs::net;

TEST(Frame, HeaderRoundtrip) {
    FrameHeader h;
    h.type    = MsgType::RequestVote;
    h.corr_id = 0xCAFEBABEDEADBEEFULL;
    h.length  = 42;
    std::array<std::uint8_t, kHeaderSize> buf{};
    encode_header(h, buf);
    auto decoded = decode_header({buf});
    ASSERT_TRUE(decoded.has_value());
    EXPECT_EQ(decoded->magic,   kFrameMagic);
    EXPECT_EQ(decoded->version, kFrameVersion);
    EXPECT_EQ(decoded->type,    MsgType::RequestVote);
    EXPECT_EQ(decoded->corr_id, h.corr_id);
    EXPECT_EQ(decoded->length,  42u);
}

TEST(Frame, RejectsBadMagic) {
    std::array<std::uint8_t, kHeaderSize> buf{};
    buf.fill(0xAA);
    EXPECT_FALSE(decode_header({buf}).has_value());
}

TEST(Frame, WriterReaderRoundtrip) {
    Writer w;
    w.put_u32(0x12345678);
    w.put_u64(0xAABBCCDDEEFF0011ULL);
    w.put_string("hello world");
    w.put_bool(true);
    w.put_bool(false);

    auto bytes = w.take();
    Reader r(std::span<const std::uint8_t>{bytes.data(), bytes.size()});
    EXPECT_EQ(r.get_u32(), 0x12345678u);
    EXPECT_EQ(r.get_u64(), 0xAABBCCDDEEFF0011ULL);
    EXPECT_EQ(r.get_string(), "hello world");
    EXPECT_TRUE(r.get_bool());
    EXPECT_FALSE(r.get_bool());
    EXPECT_TRUE(r.exhausted());
}

TEST(Frame, ReaderTruncationThrows) {
    std::vector<std::uint8_t> bytes = {0x01, 0x02};  // not enough for u32
    Reader r(std::span<const std::uint8_t>{bytes.data(), bytes.size()});
    EXPECT_THROW(r.get_u32(), DecodeError);
}
