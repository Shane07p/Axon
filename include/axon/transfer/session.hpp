#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <utility>

#include "axon/storage/dataset.hpp"

namespace axon {

namespace detail {
// Counts one open connection for as long as it lives.
struct ReleaseSlot {
    void operator()(std::atomic<std::size_t>* open) const noexcept { open->fetch_sub(1); }
};
using ConnectionSlot = std::unique_ptr<std::atomic<std::size_t>, ReleaseSlot>;
}  // namespace detail

struct SessionStats {
    std::uint64_t payload = 0;    // file bytes sent
    std::uint64_t redundant = 0;  // of those, bytes this session had been sent before
    std::uint32_t connections = 0;
};

// One client's download of one topic, which may span many connections.
// Thread-safe: several connections may use it at once.
class Session {
public:
    using Clock = std::chrono::steady_clock;

    Session(std::uint64_t id, std::shared_ptr<const Topic> topic);

    [[nodiscard]] std::uint64_t id() const noexcept { return id_; }
    [[nodiscard]] const Topic& topic() const noexcept { return *topic_; }
    [[nodiscard]] Clock::time_point started() const noexcept { return started_; }

    void connected();

    // Records that bytes [offset, offset + length) of `file_id` were sent, and
    // how many of them had been sent before.
    void record_sent(std::uint32_t file_id, std::uint64_t offset, std::uint64_t length);

    [[nodiscard]] SessionStats stats() const;
    [[nodiscard]] Clock::time_point last_active() const;

    // File bytes of the topic not yet sent in this session.
    [[nodiscard]] std::uint64_t bytes_left() const;

private:
    const std::uint64_t id_;
    const std::shared_ptr<const Topic> topic_;
    std::uint64_t total_bytes_ = 0;  // set once in the constructor
    const Clock::time_point started_ = Clock::now();
    mutable std::mutex mu_;
    // What was sent: disjoint ranges, from {file id, start} to end. Guarded by mu_.
    std::map<std::pair<std::uint32_t, std::uint64_t>, std::uint64_t> sent_;
    SessionStats stats_;  // guarded by mu_
    Clock::time_point last_active_ = started_;
};

// The live sessions of a server. Thread-safe.
class SessionTable {
public:
    // A session with no connection and no activity for `idle_ttl` is dropped.
    // So is the one idle for longest when there are `max_sessions` already.
    SessionTable(std::chrono::milliseconds idle_ttl, std::size_t max_sessions)
        : ttl_{idle_ttl}, max_sessions_{max_sessions} {}

    // A new session with a random, unguessable, non-zero id.
    [[nodiscard]] std::shared_ptr<Session> create(std::shared_ptr<const Topic> topic);

    // nullptr if the id is unknown, finished or expired.
    [[nodiscard]] std::shared_ptr<Session> find(std::uint64_t id);

    void finish(std::uint64_t id);
    [[nodiscard]] std::size_t size() const;

private:
    void expire_idle();  // requires mu_

    const std::chrono::milliseconds ttl_;
    const std::size_t max_sessions_;
    mutable std::mutex mu_;
    std::unordered_map<std::uint64_t, std::shared_ptr<Session>> sessions_;
};

}  // namespace axon
