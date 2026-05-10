#pragma once

#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>

namespace dkvs::kv {

// In-memory key-value store. The Raft layer applies committed log entries
// here in index order on the strand thread, so the store sees a single
// writer. Reads can come from other threads (e.g. from the network handler
// before the request is routed onto the strand), so we still take a mutex.
class KvStore {
   public:
    void put(const std::string& key, std::string value);
    bool erase(const std::string& key);
    std::optional<std::string> get(const std::string& key) const;
    std::size_t size() const;

   private:
    mutable std::mutex                                     mu_;
    std::unordered_map<std::string, std::string>           data_;
};

}  // namespace dkvs::kv
