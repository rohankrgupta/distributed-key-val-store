#include "net/frame.hpp"

namespace dkvs::net {

namespace {
template <class T>
void put_le(std::uint8_t*& p, T v) {
    for (std::size_t i = 0; i < sizeof(T); ++i) {
        *p++ = static_cast<std::uint8_t>((v >> (8 * i)) & 0xFF);
    }
}
template <class T>
T get_le(const std::uint8_t*& p) {
    T v = 0;
    for (std::size_t i = 0; i < sizeof(T); ++i) {
        v |= static_cast<T>(static_cast<T>(*p++) << (8 * i));
    }
    return v;
}
}  // namespace

void encode_header(const FrameHeader& h, std::array<std::uint8_t, kHeaderSize>& out) noexcept {
    auto* p = out.data();
    put_le<std::uint32_t>(p, h.magic);
    put_le<std::uint16_t>(p, h.version);
    put_le<std::uint16_t>(p, static_cast<std::uint16_t>(h.type));
    put_le<std::uint64_t>(p, h.corr_id);
    put_le<std::uint32_t>(p, h.length);
}

std::optional<FrameHeader> decode_header(std::span<const std::uint8_t, kHeaderSize> in) noexcept {
    const auto* p = in.data();
    FrameHeader h;
    h.magic   = get_le<std::uint32_t>(p);
    h.version = get_le<std::uint16_t>(p);
    h.type    = static_cast<MsgType>(get_le<std::uint16_t>(p));
    h.corr_id = get_le<std::uint64_t>(p);
    h.length  = get_le<std::uint32_t>(p);
    if (h.magic != kFrameMagic) return std::nullopt;
    if (h.version != kFrameVersion) return std::nullopt;
    if (h.length > kMaxPayload) return std::nullopt;
    return h;
}

}  // namespace dkvs::net
