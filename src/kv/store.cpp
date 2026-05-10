#include "kv/store.hpp"

namespace dkvs::kv {

void KvStore::put(const std::string& key, std::string value) {
    std::lock_guard<std::mutex> g(mu_);
    data_[key] = std::move(value);
}

bool KvStore::erase(const std::string& key) {
    std::lock_guard<std::mutex> g(mu_);
    return data_.erase(key) > 0;
}

std::optional<std::string> KvStore::get(const std::string& key) const {
    std::lock_guard<std::mutex> g(mu_);
    auto it = data_.find(key);
    if (it == data_.end()) return std::nullopt;
    return it->second;
}

std::size_t KvStore::size() const {
    std::lock_guard<std::mutex> g(mu_);
    return data_.size();
}

}  // namespace dkvs::kv
