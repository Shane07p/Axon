#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>

#include "axon/fault/fault.hpp"
#include "axon/fd.hpp"
#include "axon/net/socket.hpp"
#include "axon/storage/dataset.hpp"
#include "axon/transfer/session.hpp"

namespace axon {

namespace detail {
class SessionWorker;
struct Stream;
}  // namespace detail

struct ServerConfig {
    // A client that sends nothing (or stops reading) for this long is dropped.
    std::chrono::milliseconds idle_timeout{std::chrono::seconds{60}};
    // So is one whose first message is not complete after this long in total.
    std::chrono::milliseconds handshake_timeout{std::chrono::seconds{10}};
    // Clients beyond this many connections are told BUSY.
    std::size_t max_connections = 256;
    // Beyond this many sessions, the one unused for longest is forgotten.
    std::size_t max_sessions = 1024;
    // A session no connection has used for this long can no longer be resumed.
    std::chrono::milliseconds session_ttl{std::chrono::minutes{10}};
    // For testing recovery: cut connections on purpose (probability 0 = never).
    FaultConfig fault{};
};

// Totals over sessions that finished (the client sent ACK).
struct ServerStats {
    std::uint64_t sessions_finished = 0;
    std::uint64_t payload_bytes = 0;    // file bytes sent
    std::uint64_t redundant_bytes = 0;  // of those, bytes the same session was sent before
};

// Serves a Dataset over TCP. Each new connection gets a short-lived thread
// for its handshake (GET or LIST); a download's connections are then served
// together by one thread per session, with poll() and non-blocking sockets.
class Server {
public:
    Server(Dataset dataset, Listener listener, ServerConfig config = {});
    ~Server();
    Server(const Server&) = delete;
    Server& operator=(const Server&) = delete;

    // Accepts and serves clients until stop(). Then closes the listening
    // socket (clients still waiting to be accepted get a reset), closes every
    // connection and joins its thread before returning.
    void run();

    // Makes run() return. Async-signal-safe, so a signal handler may call it.
    void stop() noexcept;

    [[nodiscard]] std::uint16_t port() const noexcept { return port_; }
    [[nodiscard]] ServerStats stats() const;

private:
    struct Conn {
        std::uint64_t id = 0;
        Socket sock;  // stays open until the thread is joined, so shutdown() never hits a reused fd
        detail::ConnectionSlot slot;
        Session::Clock::time_point deadline{};  // for the first message; guarded by mu_
        std::atomic<bool> done{false};
        std::jthread thread;  // declared last: joined before the socket closes
    };

    int close_late_handshakes();  // returns how long poll() may wait
    void spawn(Socket sock);
    void refuse_busy(Socket sock);
    void serve(Conn& conn);  // runs on the connection's thread
    void handshake(Conn& conn, const std::string& who);
    void hand_off(const std::shared_ptr<Session>& session, detail::Stream stream);
    Socket take_socket(Conn& conn);
    void finish(const Session& session, const std::string& who);
    void reap();  // joins finished handshake threads and session workers
    void close_all() noexcept;

    struct TopicSlot {
        std::shared_ptr<const Topic> latest{};   // guarded by topics_mu_; sessions share it
        std::mutex scan_mu{};                    // one rescan at a time; others wait for its result
        Session::Clock::time_point next_scan{};  // guarded by scan_mu
    };
    std::shared_ptr<const Topic> fresh_topic(const std::string& name);
    proto::Topics summarize();

    std::mutex topics_mu_;
    std::map<std::string, TopicSlot> topics_;  // topics are only added in the constructor
    Listener listener_;
    std::uint16_t port_;
    ServerConfig config_;
    SessionTable sessions_;
    std::atomic<std::uint64_t> sessions_finished_{0};
    std::atomic<std::uint64_t> payload_bytes_{0};
    std::atomic<std::uint64_t> redundant_bytes_{0};
    Fd wake_;  // eventfd that stop() writes to wake poll()
    std::atomic<bool> stopping_{false};
    std::atomic<std::size_t> open_{0};  // connections; outlives every ConnectionSlot
    std::mutex mu_;          // guards conns_, next_id_ and each Conn's sock
    std::list<Conn> conns_;  // a list, so a Conn never moves while its thread runs
    std::uint64_t next_id_ = 1;
    std::mutex workers_mu_;  // guards workers_
    std::unordered_map<std::uint64_t, std::unique_ptr<detail::SessionWorker>> workers_;  // by session id
};

}  // namespace axon
