#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "axon/protocol/messages.hpp"

namespace axon {

// The server answered with ERR.
class ServerError : public std::runtime_error {
public:
    ServerError(proto::ErrCode c, const std::string& reason);
    proto::ErrCode code;
};

// The server broke the protocol: an unexpected message, offset or size.
class ProtocolError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

// A downloaded file does not match the CRC-32 the server announced.
class IntegrityError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

// How fetch() reconnects after a lost connection.
struct RetryPolicy {
    // Give up after this many attempts in a row that receive nothing.
    int max_failures = 8;
    // Wait before reconnecting: starts at first_delay, doubles after each
    // attempt without progress up to max_delay, with random jitter.
    std::chrono::milliseconds first_delay{50};
    std::chrono::milliseconds max_delay{2000};
};

struct FetchRequest {
    std::string host{};
    std::uint16_t port = 0;
    std::string topic{};
    std::filesystem::path output{};  // files land in output/topic/
    std::size_t connections = 1;     // parallel connections sharing the download
    std::chrono::milliseconds timeout{std::chrono::seconds{30}};  // per send or receive
    RetryPolicy retry{};  // per connection
    // Called before each reconnect with the reason and the wait. With several
    // connections it may be called from several threads at once.
    std::function<void(const std::string& reason, std::chrono::milliseconds wait)> on_retry{};
};

struct FetchStats {
    std::size_t files = 0;
    std::uint64_t bytes = 0;     // size of the topic
    std::uint64_t received = 0;  // file bytes that came over the network
    std::uint64_t kept = 0;      // bytes retained when the latest new session opened
    std::size_t connections = 0;
    std::chrono::duration<double> elapsed{};
};

// Downloads every file of a topic into output/topic/, creating it if needed.
// Each file is written to a temporary file (temp_path), checked against its
// CRC-32, then renamed into place: a file under its real name is always
// complete. Other files in the folder are left alone.
//
// With connections > 1, that many connections share one session and take
// chunks from a common queue, a batch at a time: a small file is one chunk, a
// large one is split, so its chunks may arrive in any order.
//
// A connection lost part-way is resumed: its unfinished chunks go back to the
// front of the queue (another connection may take them at once), and it
// reconnects with backoff and rejoins the session. Every chunk continues from
// the exact byte it has. If the server no longer knows the session (it was
// restarted, say), a new session is opened, and every file whose name, size
// and hashes are unchanged keeps what was already downloaded; the others start
// over. The very first connect is not retried, so a wrong address fails at once.
// A server that is BUSY is tried again with the same backoff.
// Progress is checkpointed about once a second and on failure; rerunning fetch
// keeps saved data for unchanged files, including files already completed.
// A file that changed on the server also means a new session, at most
// retry.max_failures times: a topic that keeps changing ends in ServerError.
//
// Throws std::invalid_argument for an invalid topic name, ServerError,
// ProtocolError, IntegrityError, std::system_error for disk errors, and
// NetworkError / ConnectionClosed once retrying gives up.
FetchStats fetch(const FetchRequest& req);

// Where fetch() writes file `name` of a topic before it is complete: a fixed
// length hidden name in the topic's folder `dir`, derived from `name` alone.
std::filesystem::path temp_path(const std::filesystem::path& dir, std::string_view name);

// Asks the server which topics it has, in name order. Throws ServerError,
// ProtocolError, or std::system_error / ConnectionClosed.
std::vector<proto::TopicInfo> list_topics(
    const std::string& host, std::uint16_t port,
    std::chrono::milliseconds timeout = std::chrono::seconds{30});

}  // namespace axon
