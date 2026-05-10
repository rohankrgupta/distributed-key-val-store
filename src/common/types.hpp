#pragma once

#include <cstdint>
#include <string>

namespace dkvs {

using NodeId = std::uint32_t;
using Term = std::uint64_t;
using LogIndex = std::uint64_t;
using ClientId = std::uint64_t;
using RequestId = std::uint64_t;

constexpr NodeId kNoNode = 0;
constexpr Term kInitialTerm = 0;
constexpr LogIndex kNoIndex = 0;

}  // namespace dkvs
