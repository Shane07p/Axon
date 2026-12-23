#include "axon/transfer/session.hpp"

#include <sys/random.h>

#include <algorithm>
#include <cerrno>
#include <iterator>
#include <utility>

#include "axon/log.hpp"
#include "sys_error.hpp"

namespace axon {
namespace {

std::uint64_t random_id() {
    std::uint64_t id = 0;
    while (::getrandom(&id, sizeof id, 0) != static_cast<ssize_t>(sizeof id)) {
        if (errno != EINTR) {
            detail::throw_errno("getrandom");
        }
    }
    return id;
}

}  // namespace

Session::Session(std::uint64_t id, std::shared_ptr<const Topic> topic)
    : id_{id}, topic_{std::move(topic)}, sent_(topic_->files.size()) {
    for (const auto& f : topic_->files) {
        total_bytes_ += f.size;
    }
}

std::uint64_t Session::bytes_left() const {
    const std::lock_guard lock{mu_};
    return total_bytes_ - (stats_.payload - stats_.redundant);
}

void Session::connected() {
    const std::lock_guard lock{mu_};
    ++stats_.connections;
    last_active_ = Clock::now();
}

void Session::record_sent(std::uint32_t file_id, std::uint64_t offset, std::uint64_t length) {
    const std::lock_guard lock{mu_};
    auto& sent = sent_.at(file_id);
    std::uint64_t begin = offset;
    std::uint64_t end = offset + length;
    stats_.payload += length;
    // Merge the new range with every earlier one it overlaps or touches.
    auto it = sent.upper_bound(begin);
    if (it != sent.begin() && std::prev(it)->second >= begin) {
        --it;
    }
    while (it != sent.end() && it->first <= end) {
        stats_.redundant += std::min(it->second, offset + length) - std::max(it->first, offset);
        begin = std::min(begin, it->first);
        end = std::max(end, it->second);
        it = sent.erase(it);
    }
    sent.emplace_hint(it, begin, end);
    last_active_ = Clock::now();
}

SessionStats Session::stats() const {
    const std::lock_guard lock{mu_};
    return stats_;
}

Session::Clock::time_point Session::last_active() const {
    const std::lock_guard lock{mu_};
    return last_active_;
}

std::shared_ptr<Session> SessionTable::create(std::shared_ptr<const Topic> topic) {
    const std::lock_guard lock{mu_};
    expire_idle();
    std::uint64_t id = 0;
    while (id == 0 || sessions_.contains(id)) {
        id = random_id();
    }
    auto session = std::make_shared<Session>(id, topic);
    sessions_.emplace(id, session);
    return session;
}

std::shared_ptr<Session> SessionTable::find(std::uint64_t id) {
    const std::lock_guard lock{mu_};
    expire_idle();
    const auto it = sessions_.find(id);
    return it == sessions_.end() ? nullptr : it->second;
}

void SessionTable::finish(std::uint64_t id) {
    const std::lock_guard lock{mu_};
    sessions_.erase(id);
}

std::size_t SessionTable::size() const {
    const std::lock_guard lock{mu_};
    return sessions_.size();
}

void SessionTable::expire_idle() {
    const auto now = Session::Clock::now();
    const auto expired = std::erase_if(sessions_, [&](const auto& entry) {
        // use_count 1: only the table holds it, so no connection is using it.
        return entry.second.use_count() == 1 && now - entry.second->last_active() > ttl_;
    });
    if (expired > 0) {
        log_msg("expired {} idle session(s)", expired);
    }
}

}  // namespace axon
