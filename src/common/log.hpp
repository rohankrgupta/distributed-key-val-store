#pragma once

#include <format>
#include <iostream>
#include <mutex>
#include <string_view>

namespace dkvs::logging {

enum class Level { Debug, Info, Warn, Error };

void set_level(Level lvl);
Level current_level();
void log_line(Level lvl, std::string_view tag, std::string_view msg);

template <class... Args>
void log(Level lvl, std::string_view tag, std::format_string<Args...> fmt, Args&&... args) {
    if (lvl < current_level()) return;
    log_line(lvl, tag, std::format(fmt, std::forward<Args>(args)...));
}

}  // namespace dkvs::logging

#define DKVS_DEBUG(tag, ...) ::dkvs::logging::log(::dkvs::logging::Level::Debug, tag, __VA_ARGS__)
#define DKVS_INFO(tag, ...)  ::dkvs::logging::log(::dkvs::logging::Level::Info,  tag, __VA_ARGS__)
#define DKVS_WARN(tag, ...)  ::dkvs::logging::log(::dkvs::logging::Level::Warn,  tag, __VA_ARGS__)
#define DKVS_ERROR(tag, ...) ::dkvs::logging::log(::dkvs::logging::Level::Error, tag, __VA_ARGS__)
