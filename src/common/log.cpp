#include "common/log.hpp"

#include <atomic>
#include <chrono>
#include <iomanip>
#include <sstream>

namespace dkvs::logging {

namespace {
std::atomic<Level> g_level{Level::Info};
std::mutex g_mu;

const char* level_name(Level l) {
    switch (l) {
        case Level::Debug: return "DEBUG";
        case Level::Info:  return "INFO";
        case Level::Warn:  return "WARN";
        case Level::Error: return "ERROR";
    }
    return "?";
}
}  // namespace

void set_level(Level lvl) { g_level.store(lvl, std::memory_order_relaxed); }
Level current_level()      { return g_level.load(std::memory_order_relaxed); }

void log_line(Level lvl, std::string_view tag, std::string_view msg) {
    using namespace std::chrono;
    auto now = system_clock::now();
    auto t = system_clock::to_time_t(now);
    auto us = duration_cast<microseconds>(now.time_since_epoch()) % seconds(1);
    std::tm tm{};
    localtime_r(&t, &tm);

    std::ostringstream oss;
    oss << std::put_time(&tm, "%H:%M:%S") << '.' << std::setw(6) << std::setfill('0') << us.count()
        << " [" << level_name(lvl) << "] " << tag << ": " << msg << '\n';

    std::lock_guard<std::mutex> g(g_mu);
    std::cerr << oss.str();
}

}  // namespace dkvs::logging
