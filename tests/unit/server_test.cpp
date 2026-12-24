#include <sys/socket.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "axon/net/socket.hpp"
#include "axon/protocol/bytes.hpp"
#include "axon/protocol/frame.hpp"
#include "axon/storage/dataset.hpp"
#include "axon/transfer/client.hpp"
#include "axon/transfer/server.hpp"
#include "test_servers.hpp"
#include "test_util.hpp"

namespace {

namespace fs = std::filesystem;
using namespace axon::proto;
using namespace std::chrono_literals;
using axon::Dataset;
using axon::ServerConfig;
using axon::Socket;
using axon::test::write_file;

std::string pattern(std::size_t n) {
    std::string s(n, '\0');
    for (std::size_t i = 0; i < n; ++i) {
        s[i] = static_cast<char>('a' + i % 26);
    }
    return s;
}

// A server on a free loopback port, run on its own thread.
class ServerTest : public axon::test::TempDirTest {
protected:
    const std::string big = pattern(150'000);  // spans several DATA frames

    void SetUp() override {
        TempDirTest::SetUp();
        write_file(dir_ / "animals" / "big.bin", big);
        write_file(dir_ / "animals" / "cat.txt", "meow");
        write_file(dir_ / "animals" / "empty.txt", "");
    }

    void start(ServerConfig config = {.idle_timeout = 5s}) { server_.emplace(dir_, config); }

    void TearDown() override {
        server_.reset();
        TempDirTest::TearDown();  // also checks the server closed every descriptor
    }

    Socket connect() const { return Socket::connect("127.0.0.1", server_->port()); }

    std::optional<axon::test::LiveServer> server_;
};

Message ask(Socket& sock, MessageReader& reader, const Message& msg) {
    send_message(sock, msg);
    auto reply = reader.read(sock);
    if (!reply) {
        throw std::runtime_error("server closed without replying");
    }
    return std::move(*reply);
}

Err expect_err(Socket& sock, const Message& msg) {
    MessageReader reader;
    const auto reply = ask(sock, reader, msg);
    if (!std::holds_alternative<Err>(reply)) {
        ADD_FAILURE() << "expected ERR, got type " << static_cast<std::uint32_t>(type_of(reply));
        return {};
    }
    EXPECT_FALSE(reader.read(sock).has_value()) << "server should close after ERR";
    return std::get<Err>(reply);
}

// Collects DATA frames until `length` bytes of file `id` from `offset` arrived.
std::string receive(Socket& sock, MessageReader& reader, std::uint32_t id, std::uint64_t offset,
                    std::uint64_t length) {
    std::string out;
    while (out.size() < length) {
        const auto msg = reader.read(sock);
        if (!msg || !std::holds_alternative<Data>(*msg)) {
            ADD_FAILURE() << "expected DATA";
            return out;
        }
        const auto& d = std::get<Data>(*msg);
        EXPECT_EQ(d.file_id, id);
        EXPECT_EQ(d.offset, offset + out.size());
        out.append(reinterpret_cast<const char*>(d.bytes.data()), d.bytes.size());
    }
    return out;
}

// What one connection delivered before it ended.
struct Delivery {
    std::string bytes;           // file bytes of complete DATA frames, in order
    bool cut_mid_frame = false;  // the stream ended inside a frame
};

// Reads DATA frames until `length` bytes arrived or the connection ends.
Delivery receive_until_cut(Socket& sock, MessageReader& reader, std::uint64_t length) {
    Delivery d;
    try {
        while (d.bytes.size() < length) {
            const auto msg = reader.read(sock);
            if (!msg) {
                break;
            }
            const auto& data = std::get<Data>(*msg);
            d.bytes.append(reinterpret_cast<const char*>(data.bytes.data()), data.bytes.size());
        }
    } catch (const axon::ConnectionClosed&) {
        d.cut_mid_frame = true;
    }
    return d;
}

// --- the happy path ---

TEST_F(ServerTest, ServesListAndRangesUntilAck) {
    start();
    auto sock = connect();
    MessageReader reader;
    const auto ok = std::get<Ok>(ask(sock, reader, Get{.topic = "animals"}));
    std::vector<std::string> warnings;
    EXPECT_EQ(ok.files, axon::scan_topic(dir_ / "animals", warnings).files);
    ASSERT_TRUE(ok.files.has_value());
    ASSERT_EQ(ok.files.value().size(), 3u);
    ASSERT_EQ((*ok.files)[0].name, "big.bin");

    send_message(sock, Req{{{.file_id = 0, .offset = 0, .length = big.size()}}});
    EXPECT_EQ(receive(sock, reader, 0, 0, big.size()), big);

    // Two ranges in one REQ arrive in order; a range may start mid-file.
    send_message(sock, Req{{{.file_id = 1, .offset = 1, .length = 3},
                            {.file_id = 0, .offset = 70'000, .length = 5}}});
    EXPECT_EQ(receive(sock, reader, 1, 1, 3), "eow");
    EXPECT_EQ(receive(sock, reader, 0, 70'000, 5), big.substr(70'000, 5));

    send_message(sock, Ack{});
    EXPECT_FALSE(reader.read(sock).has_value()) << "server should close after ACK";
}

// --- sessions ---

TEST_F(ServerTest, EachDownloadGetsItsOwnSession) {
    start();
    auto a = connect();
    auto b = connect();
    MessageReader ra;
    MessageReader rb;
    const auto ok_a = std::get<Ok>(ask(a, ra, Get{.topic = "animals"}));
    const auto ok_b = std::get<Ok>(ask(b, rb, Get{.topic = "animals"}));
    EXPECT_NE(ok_a.session_id, 0u);
    EXPECT_NE(ok_a.session_id, ok_b.session_id);
}

TEST_F(ServerTest, ResumesAtTheExactByteAfterACut) {
    start();
    std::uint64_t session = 0;
    std::string got;
    {
        auto sock = connect();
        MessageReader reader;
        session = std::get<Ok>(ask(sock, reader, Get{.topic = "animals"})).session_id;
        send_message(sock, Req{{{.file_id = 0, .offset = 0, .length = big.size()}}});
        got = receive(sock, reader, 0, 0, 2 * max_data_len);  // two frames, then the line drops
    }

    auto sock = connect();
    MessageReader reader;
    const auto ok = std::get<Ok>(ask(sock, reader, Get{.topic = "animals", .session_id = session}));
    EXPECT_EQ(ok.session_id, session);
    EXPECT_FALSE(ok.files.has_value()) << "the client already has the list";
    const std::uint64_t at = got.size();
    send_message(sock, Req{{{.file_id = 0, .offset = at, .length = big.size() - at}}});
    got += receive(sock, reader, 0, at, big.size() - at);
    EXPECT_EQ(got, big);
    send_message(sock, Ack{});
    EXPECT_FALSE(reader.read(sock).has_value());

    server_->stop();
    const auto stats = server_->stats();
    EXPECT_EQ(stats.sessions_finished, 1u);
    // Bytes in flight at the cut were sent twice; every byte still reached
    // the client exactly once.
    EXPECT_EQ(stats.payload_bytes - stats.redundant_bytes, big.size());
}

TEST_F(ServerTest, ResumeCanAskForTheListAgain) {
    start();
    auto first = connect();
    MessageReader r1;
    const auto ok = std::get<Ok>(ask(first, r1, Get{.topic = "animals"}));
    auto again = connect();
    MessageReader r2;
    const auto resumed = std::get<Ok>(
        ask(again, r2, Get{.topic = "animals", .session_id = ok.session_id, .want_list = true}));
    EXPECT_EQ(resumed.files, ok.files);
}

TEST_F(ServerTest, SessionBelongsToOneTopic) {
    write_file(dir_ / "plants" / "fern.txt", "green");
    start();
    auto first = connect();
    MessageReader reader;
    const auto ok = std::get<Ok>(ask(first, reader, Get{.topic = "animals"}));
    auto other = connect();
    EXPECT_EQ(expect_err(other, Get{.topic = "plants", .session_id = ok.session_id}).code,
              ErrCode::TopicMismatch);
}

TEST_F(ServerTest, AckEndsTheSession) {
    start();
    std::uint64_t session = 0;
    {
        auto sock = connect();
        MessageReader reader;
        session = std::get<Ok>(ask(sock, reader, Get{.topic = "animals"})).session_id;
        send_message(sock, Ack{});
        EXPECT_FALSE(reader.read(sock).has_value());
    }
    auto sock = connect();
    EXPECT_EQ(expect_err(sock, Get{.topic = "animals", .session_id = session}).code,
              ErrCode::SessionNotFound);
}

TEST_F(ServerTest, AbandonedSessionExpires) {
    start({.idle_timeout = 5s, .session_ttl = 100ms});
    std::uint64_t session = 0;
    {
        auto sock = connect();
        MessageReader reader;
        session = std::get<Ok>(ask(sock, reader, Get{.topic = "animals"})).session_id;
    }  // the client gives up
    std::this_thread::sleep_for(300ms);
    auto sock = connect();
    EXPECT_EQ(expect_err(sock, Get{.topic = "animals", .session_id = session}).code,
              ErrCode::SessionNotFound);
}

// --- the session event loop ---

// --- limits ---

TEST_F(ServerTest, ConnectionsBeyondTheLimitAreToldBusy) {
    start({.idle_timeout = 5s, .max_connections = 2});
    auto active = connect();
    MessageReader reader;
    (void)ask(active, reader, Get{.topic = "animals"});
    std::optional<Socket> silent = connect();  // no request yet, but it counts too
    for (int i = 0; i < 3; ++i) {
        auto extra = connect();
        MessageReader r;
        const auto reply = ask(extra, r, List{});
        ASSERT_TRUE(std::holds_alternative<Err>(reply));
        EXPECT_EQ(std::get<Err>(reply).code, ErrCode::Busy);
    }
    send_message(active, Req{{{.file_id = 1, .offset = 0, .length = 4}}});
    EXPECT_EQ(receive(active, reader, 1, 0, 4), "meow") << "the others are not disturbed";

    silent.reset();  // makes room, as soon as the server notices
    bool served = false;
    for (int i = 0; i < 500 && !served; ++i) {
        auto next = connect();
        MessageReader r;
        served = std::holds_alternative<Topics>(ask(next, r, List{}));
        std::this_thread::sleep_for(10ms);
    }
    EXPECT_TRUE(served);
}

TEST_F(ServerTest, FinishedConnectionsMakeRoomAtOnce) {
    start({.idle_timeout = 5s, .max_connections = 1});
    for (int i = 0; i < 200; ++i) {
        auto sock = connect();
        MessageReader reader;
        ASSERT_TRUE(std::holds_alternative<Topics>(ask(sock, reader, List{}))) << "connection " << i;
        ASSERT_FALSE(reader.read(sock).has_value());
    }
}

TEST_F(ServerTest, SlowHandshakeIsCutOffInTotalTimeNotPerRead) {
    start({.idle_timeout = 5s, .handshake_timeout = 300ms});
    auto quick = connect();
    MessageReader reader;
    (void)ask(quick, reader, Get{.topic = "animals"});

    auto slow = connect();
    const auto t0 = std::chrono::steady_clock::now();
    const auto frame = encode_frame(Get{.topic = std::string(200, 'x')});
    bool closed = false;
    for (std::size_t i = 0; i < frame.size() && !closed; ++i) {  // would take 10 s
        try {
            slow.send_all(std::span{frame}.subspan(i, 1));
        } catch (const axon::NetworkError&) {
            closed = true;
        }
        std::this_thread::sleep_for(50ms);
    }
    EXPECT_TRUE(closed);
    EXPECT_GE(std::chrono::steady_clock::now() - t0, 300ms);
    EXPECT_LT(std::chrono::steady_clock::now() - t0, 3s);

    send_message(quick, Req{{{.file_id = 1, .offset = 0, .length = 4}}});
    EXPECT_EQ(receive(quick, reader, 1, 0, 4), "meow") << "the limit is for the first message only";
}

TEST_F(ServerTest, HandshakeLimitDoesNotCoverTheReply) {
    for (int i = 0; i < 16'000; ++i) {  // a file list of 4.8 MB, more than socket buffers hold
        write_file(dir_ / "wide" / (std::string(240, 'n') + std::to_string(10'000 + i)), "");
    }
    start({.idle_timeout = 5s, .handshake_timeout = 300ms});
    auto sock = connect();
    const int tiny = 4096;
    ::setsockopt(sock.fd(), SOL_SOCKET, SO_RCVBUF, &tiny, sizeof tiny);
    send_message(sock, Get{.topic = "wide"});
    std::this_thread::sleep_for(700ms);  // the server is still sending when the limit passes
    MessageReader reader;
    const auto reply = reader.read(sock);
    ASSERT_TRUE(reply.has_value());
    ASSERT_TRUE(std::holds_alternative<Ok>(*reply));
    const auto& files = std::get<Ok>(*reply).files;
    ASSERT_TRUE(files.has_value());
    EXPECT_EQ(files.value().size(), 16'000u);
}

TEST_F(ServerTest, OnlyALimitedNumberOfRangesMayWait) {
    start();
    const auto requests = [](int count) {  // several REQ frames, sent as one write
        std::vector<std::byte> all;
        for (int i = 0; i < count; ++i) {
            const auto frame = encode_frame(Req{std::vector<Range>(16, {.file_id = 1, .offset = 0, .length = 4})});
            all.insert(all.end(), frame.begin(), frame.end());
        }
        return all;
    };
    auto polite = connect();
    MessageReader r1;
    (void)ask(polite, r1, Get{.topic = "animals"});
    polite.send_all(requests(4));
    for (int i = 0; i < 64; ++i) {
        ASSERT_EQ(receive(polite, r1, 1, 0, 4), "meow");
    }

    auto greedy = connect();
    MessageReader r2;
    (void)ask(greedy, r2, Get{.topic = "animals"});
    greedy.send_all(requests(5));
    const auto reply = r2.read(greedy);
    ASSERT_TRUE(reply.has_value());
    ASSERT_TRUE(std::holds_alternative<Err>(*reply));
    EXPECT_EQ(std::get<Err>(*reply).code, ErrCode::BadRequest);
}

TEST_F(ServerTest, RefusedClientThatKeepsSendingButNeverReadsIsDropped) {
    const std::string huge = pattern(20'000'000);
    write_file(dir_ / "animals" / "huge.bin", huge);  // sorts last: file id 3
    start({.idle_timeout = 1s});
    auto sock = connect();
    const int tiny = 4096;
    ::setsockopt(sock.fd(), SOL_SOCKET, SO_RCVBUF, &tiny, sizeof tiny);
    MessageReader reader;
    (void)ask(sock, reader, Get{.topic = "animals"});
    send_message(sock, Req{{{.file_id = 3, .offset = 0, .length = huge.size()}}});
    // Each request wakes the server, which then tops up its socket buffer until
    // a frame only partly fits: the refusal queued behind that frame is stuck.
    for (int i = 0; i < 20; ++i) {
        send_message(sock, Req{{{.file_id = 1, .offset = 0, .length = 4}}});
        std::this_thread::sleep_for(25ms);
    }
    const auto t0 = std::chrono::steady_clock::now();
    bool closed = false;
    while (!closed && std::chrono::steady_clock::now() - t0 < 8s) {
        try {
            send_message(sock, List{});  // not allowed here: the first one is refused
        } catch (const axon::NetworkError&) {
            closed = true;
        }
        std::this_thread::sleep_for(50ms);
    }
    EXPECT_TRUE(closed);
}

TEST_F(ServerTest, ClientThatNeverStopsSendingDoesNotStarveTheSessionsOthers) {
    start();
    auto sock = connect();
    MessageReader r1;
    const auto session = std::get<Ok>(ask(sock, r1, Get{.topic = "animals"})).session_id;
    auto flood = connect();
    MessageReader r2;
    (void)ask(flood, r2, Get{.topic = "animals", .session_id = session});
    const std::jthread sender{[&flood] {
        const std::vector<std::byte> junk(1 << 20);
        try {
            for (;;) {
                flood.send_all(junk);
            }
        } catch (const axon::NetworkError&) {  // the server drops it in the end
        }
    }};
    std::this_thread::sleep_for(100ms);
    const auto t0 = std::chrono::steady_clock::now();
    send_message(sock, Req{{{.file_id = 1, .offset = 0, .length = 4}}});
    EXPECT_EQ(receive(sock, r1, 1, 0, 4), "meow");
    EXPECT_LT(std::chrono::steady_clock::now() - t0, 2s);
}

TEST_F(ServerTest, SlowReaderDoesNotStallTheSessionsOtherConnections) {
    const std::string huge = pattern(20'000'000);
    write_file(dir_ / "animals" / "huge.bin", huge);  // sorts last: file id 3
    start();
    auto stalled = connect();
    const int tiny = 4096;
    ::setsockopt(stalled.fd(), SOL_SOCKET, SO_RCVBUF, &tiny, sizeof tiny);
    MessageReader r1;
    const auto ok = std::get<Ok>(ask(stalled, r1, Get{.topic = "animals"}));
    ASSERT_TRUE(ok.files.has_value());
    ASSERT_EQ(ok.files.value().at(3).name, "huge.bin");
    send_message(stalled, Req{{{.file_id = 3, .offset = 0, .length = huge.size()}}});
    // `stalled` never reads, so the server's buffers for it fill up and stay full.
    const auto session = ok.session_id;

    auto quick = connect();
    MessageReader r2;
    (void)ask(quick, r2, Get{.topic = "animals", .session_id = session});
    const auto t0 = std::chrono::steady_clock::now();
    send_message(quick, Req{{{.file_id = 0, .offset = 0, .length = big.size()}}});
    EXPECT_EQ(receive(quick, r2, 0, 0, big.size()), big);
    EXPECT_LT(std::chrono::steady_clock::now() - t0, 2s) << "served by the same thread, not blocked by it";

    // And `stalled` really is stuck mid-file, not refused: its first frame is
    // the start of huge.bin.
    const auto first = r1.read(stalled);
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(std::holds_alternative<Data>(*first));
    EXPECT_EQ(std::get<Data>(*first).file_id, 3u);
    EXPECT_EQ(std::get<Data>(*first).offset, 0u);
    send_message(quick, Ack{});
}

TEST_F(ServerTest, ConnectionsThatDropLeaveTheSessionsOthersRunning) {
    // Far more than the socket buffers hold, so every transfer is still going
    // when the connections drop.
    const std::string huge = pattern(20'000'000);
    write_file(dir_ / "animals" / "huge.bin", huge);   // file id 3
    write_file(dir_ / "animals" / "huge2.bin", huge);  // file id 4
    start();
    const std::uint64_t n = huge.size();

    auto steady = connect();
    MessageReader rs;
    const auto ok = std::get<Ok>(ask(steady, rs, Get{.topic = "animals"}));
    ASSERT_TRUE(ok.files.has_value());
    ASSERT_EQ(ok.files.value().at(4).name, "huge2.bin");
    const Get resume{.topic = "animals", .session_id = ok.session_id};
    const auto join = [&](MessageReader& reader) {
        auto sock = connect();
        (void)std::get<Ok>(ask(sock, reader, resume));
        return sock;
    };
    const auto reset = [](Socket& sock) {
        const linger hard{.l_onoff = 1, .l_linger = 0};
        ::setsockopt(sock.fd(), SOL_SOCKET, SO_LINGER, &hard, sizeof hard);
        sock = Socket{};
    };
    MessageReader rb;
    MessageReader unused;
    auto busy = join(rb);
    auto idle = join(unused);
    auto left = join(unused);

    send_message(steady, Req{{{.file_id = 4, .offset = 0, .length = n}}});
    send_message(busy, Req{{{.file_id = 3, .offset = 0, .length = n}}});
    std::string got = receive(steady, rs, 4, 0, 2 * max_data_len);
    std::string part = receive(busy, rb, 3, 0, 2 * max_data_len);
    // Every way the server sees a connection drop: a reset with data in
    // flight (send or recv fails, by timing), a reset while idle (recv
    // fails), a clean close (end of stream).
    reset(busy);
    reset(idle);
    left = Socket{};

    got += receive(steady, rs, 4, got.size(), n - got.size());
    EXPECT_EQ(got.size(), n);
    EXPECT_TRUE(got == huge) << "the drops did not disturb the connection still downloading";

    // The session outlives the dropped connections: the busy one's file
    // resumes on a new connection where its delivery stopped.
    auto again = connect();
    MessageReader ra;
    (void)std::get<Ok>(ask(again, ra, resume));
    const std::uint64_t at = part.size();
    send_message(again, Req{{{.file_id = 3, .offset = at, .length = n - at}}});
    part += receive(again, ra, 3, at, n - at);
    EXPECT_TRUE(part == huge);
    send_message(again, Ack{});
    EXPECT_FALSE(ra.read(again).has_value());
    EXPECT_FALSE(rs.read(steady).has_value()) << "ACK closes every connection of the session";

    server_->stop();
    const auto stats = server_->stats();
    EXPECT_EQ(stats.sessions_finished, 1u);
    EXPECT_EQ(stats.payload_bytes - stats.redundant_bytes, 2 * n) << "each byte of both files counted once";
}

TEST_F(ServerTest, PipelinedRequestsAreServedInOrder) {
    start();
    auto sock = connect();
    MessageReader reader;
    (void)ask(sock, reader, Get{.topic = "animals"});
    send_message(sock, Req{{{.file_id = 1, .offset = 0, .length = 4}}});
    send_message(sock, Req{{{.file_id = 0, .offset = 10, .length = 100'000}}});
    EXPECT_EQ(receive(sock, reader, 1, 0, 4), "meow");
    EXPECT_EQ(receive(sock, reader, 0, 10, 100'000), big.substr(10, 100'000));
}

TEST_F(ServerTest, ErrorQueuedBehindDataArrivesAfterIt) {
    start();
    auto sock = connect();
    MessageReader reader;
    (void)ask(sock, reader, Get{.topic = "animals"});
    send_message(sock, Req{{{.file_id = 0, .offset = 0, .length = big.size()},
                            {.file_id = 1, .offset = 0, .length = 99}}});  // cat.txt is 4 bytes
    EXPECT_EQ(receive(sock, reader, 0, 0, big.size()), big) << "the good range comes first, whole";
    const auto reply = reader.read(sock);
    ASSERT_TRUE(reply.has_value());
    ASSERT_TRUE(std::holds_alternative<Err>(*reply));
    EXPECT_EQ(std::get<Err>(*reply).code, ErrCode::BadRange);
    EXPECT_FALSE(reader.read(sock).has_value()) << "then the connection closes";
}

TEST_F(ServerTest, GarbageMidStreamIsAnsweredAfterTheFrameInFlight) {
    const std::string huge = pattern(5'000'000);
    write_file(dir_ / "animals" / "huge.bin", huge);  // file id 3
    start();
    auto sock = connect();
    MessageReader reader;
    (void)ask(sock, reader, Get{.topic = "animals"});
    send_message(sock, Req{{{.file_id = 3, .offset = 0, .length = huge.size()}}});
    std::array<std::byte, frame_header_len> garbage{};
    axon::store_be(std::span{garbage}.first<4>(), tag("NOPE"));
    sock.send_all(garbage);  // arrives while DATA is streaming

    // Whatever DATA came first is whole and in order; then ERR; then the end.
    std::uint64_t at = 0;
    for (;;) {
        const auto msg = reader.read(sock);
        ASSERT_TRUE(msg.has_value()) << "expected ERR before the end";
        if (const auto* d = std::get_if<Data>(&*msg)) {
            ASSERT_EQ(d->offset, at);
            ASSERT_TRUE(std::ranges::equal(d->bytes, std::as_bytes(std::span{huge}.subspan(at, d->bytes.size()))));
            at += d->bytes.size();
            continue;
        }
        ASSERT_TRUE(std::holds_alternative<Err>(*msg));
        EXPECT_EQ(std::get<Err>(*msg).code, ErrCode::BadRequest);
        break;
    }
    EXPECT_FALSE(reader.read(sock).has_value());
}

TEST_F(ServerTest, ConnectionIdleAfterItsHandshakeIsDropped) {
    start({.idle_timeout = 200ms});
    auto sock = connect();
    MessageReader reader;
    (void)ask(sock, reader, Get{.topic = "animals"});  // then silence
    const auto t0 = std::chrono::steady_clock::now();
    EXPECT_FALSE(reader.read(sock).has_value());
    EXPECT_GE(std::chrono::steady_clock::now() - t0, 150ms);
}

// --- fault injection ---

TEST_F(ServerTest, FaultInjectionCutsInsideADataFrame) {
    start({.idle_timeout = 5s, .fault = {.probability = 1, .seed = 7}});
    auto sock = connect();
    MessageReader reader;
    (void)ask(sock, reader, Get{.topic = "animals"});
    // Ask for every byte of the topic, so the cut point (drawn over all of it) is inside.
    send_message(sock, Req{{{.file_id = 0, .offset = 0, .length = big.size()},
                            {.file_id = 1, .offset = 0, .length = 4}}});
    const Delivery d = receive_until_cut(sock, reader, big.size() + 4);
    EXPECT_TRUE(d.cut_mid_frame) << "the stream should end inside a DATA frame";
    EXPECT_LT(d.bytes.size(), big.size() + 4);
}

TEST_F(ServerTest, CutPointIsDrawnOverOneConnectionsShare) {
    // Like the C version: with 4 connections each carries about a quarter, so
    // the cut lands in the first quarter of what is left.
    start({.idle_timeout = 5s, .fault = {.probability = 1, .seed = 7}});
    const std::uint64_t total = big.size() + 4;
    for (int attempt = 0; attempt < 5; ++attempt) {
        auto sock = connect();
        MessageReader reader;
        (void)ask(sock, reader, Get{.topic = "animals", .connections = 4});
        send_message(sock, Req{{{.file_id = 0, .offset = 0, .length = big.size()},
                                {.file_id = 1, .offset = 0, .length = 4}}});
        const Delivery d = receive_until_cut(sock, reader, total);
        EXPECT_TRUE(d.cut_mid_frame);
        EXPECT_LE(d.bytes.size(), total / 4);
    }
}

TEST_F(ServerTest, ListIsNeverCut) {
    start({.idle_timeout = 5s, .fault = {.probability = 1, .seed = 7}});
    auto sock = connect();
    MessageReader reader;
    EXPECT_TRUE(std::holds_alternative<Topics>(ask(sock, reader, List{})));
}

TEST_F(ServerTest, ResumingThroughRepeatedCutsDeliversEveryByteOnce) {
    start({.idle_timeout = 5s, .fault = {.probability = 0.8, .seed = 11}});
    std::string got;
    std::uint64_t session = 0;
    int attempts = 0;
    int cuts = 0;
    while (got.size() < big.size()) {
        ASSERT_LT(++attempts, 50) << "no progress";
        auto sock = connect();
        MessageReader reader;
        session = std::get<Ok>(ask(sock, reader, Get{.topic = "animals", .session_id = session}))
                      .session_id;
        const std::uint64_t at = got.size();
        send_message(sock, Req{{{.file_id = 0, .offset = at, .length = big.size() - at}}});
        const Delivery d = receive_until_cut(sock, reader, big.size() - at);
        got += d.bytes;
        cuts += d.cut_mid_frame ? 1 : 0;
        if (!d.cut_mid_frame && got.size() == big.size()) {
            send_message(sock, Ack{});
            EXPECT_FALSE(reader.read(sock).has_value());
        }
    }
    EXPECT_EQ(got, big);
    EXPECT_GE(cuts, 2) << "with p = 0.8 several connections should have been cut";

    server_->stop();
    const auto stats = server_->stats();
    EXPECT_EQ(stats.sessions_finished, 1u);
    EXPECT_EQ(stats.payload_bytes - stats.redundant_bytes, big.size());
}

TEST_F(ServerTest, ServesManyClientsAtOnce) {
    start();
    std::vector<std::string> got(8);
    {
        std::vector<std::jthread> clients;
        for (auto& out : got) {
            clients.emplace_back([this, &out] {
                auto sock = connect();
                MessageReader reader;
                (void)ask(sock, reader, Get{.topic = "animals"});
                send_message(sock, Req{{{.file_id = 0, .offset = 0, .length = big.size()}}});
                out = receive(sock, reader, 0, 0, big.size());
                send_message(sock, Ack{});
            });
        }
    }
    for (const auto& out : got) {
        EXPECT_EQ(out, big);
    }
}

TEST_F(ServerTest, ListsTopicsWithFileCountsAndSizes) {
    write_file(dir_ / "plants" / "fern.txt", "green");
    start();
    auto sock = connect();
    MessageReader reader;
    const auto topics = std::get<Topics>(ask(sock, reader, List{}));
    const Topics expected{{{"animals", 3, big.size() + 4}, {"plants", 1, 5}}};
    EXPECT_EQ(topics, expected);
    EXPECT_FALSE(reader.read(sock).has_value()) << "server should close after TOPS";
}

// --- refusals ---

TEST_F(ServerTest, RefusesListFromOtherProtocolVersion) {
    start();
    auto sock = connect();
    EXPECT_EQ(expect_err(sock, List{.version = 1}).code, ErrCode::BadVersion);
}

TEST_F(ServerTest, RefusesUnknownTopic) {
    start();
    auto sock = connect();
    EXPECT_EQ(expect_err(sock, Get{.topic = "zebras"}).code, ErrCode::UnknownTopic);
}

TEST_F(ServerTest, RefusesOtherProtocolVersion) {
    start();
    for (const auto version : {1u, 99u}) {
        auto sock = connect();
        EXPECT_EQ(expect_err(sock, Get{.version = static_cast<std::uint16_t>(version), .topic = "animals"}).code,
                  ErrCode::BadVersion);
    }
}

TEST_F(ServerTest, RefusesSessionResume) {
    start();
    auto sock = connect();
    EXPECT_EQ(expect_err(sock, Get{.topic = "animals", .session_id = 7}).code,
              ErrCode::SessionNotFound);
}

TEST_F(ServerTest, FirstMessageMustBeGet) {
    start();
    auto sock = connect();
    EXPECT_EQ(expect_err(sock, Ack{}).code, ErrCode::BadRequest);
}

TEST_F(ServerTest, MalformedFrameGetsBadRequest) {
    start();
    auto sock = connect();
    std::array<std::byte, frame_header_len> header{};
    axon::store_be(std::span{header}.first<4>(), tag("NOPE"));
    sock.send_all(header);
    MessageReader reader;
    const auto reply = reader.read(sock);
    ASSERT_TRUE(reply.has_value());
    ASSERT_TRUE(std::holds_alternative<Err>(*reply));
    EXPECT_EQ(std::get<Err>(*reply).code, ErrCode::BadRequest);
}

TEST_F(ServerTest, RefusesRangesOutsideTheFiles) {
    start();
    for (const Range bad : {Range{.file_id = 9, .offset = 0, .length = 1},
                            Range{.file_id = 1, .offset = 0, .length = 5},     // cat.txt is 4 bytes
                            Range{.file_id = 2, .offset = 0, .length = 1}}) {  // empty.txt
        auto sock = connect();
        MessageReader reader;
        (void)ask(sock, reader, Get{.topic = "animals"});
        send_message(sock, Req{{bad}});
        const auto reply = reader.read(sock);
        ASSERT_TRUE(reply.has_value());
        ASSERT_TRUE(std::holds_alternative<Err>(*reply)) << "file " << bad.file_id;
        EXPECT_EQ(std::get<Err>(*reply).code, ErrCode::BadRange);
    }
}

TEST_F(ServerTest, ReportsFileThatShrankSinceTheScan) {
    start();
    auto sock = connect();
    MessageReader reader;
    (void)ask(sock, reader, Get{.topic = "animals"});
    fs::resize_file(dir_ / "animals" / "big.bin", 10);
    send_message(sock, Req{{{.file_id = 0, .offset = 0, .length = big.size()}}});
    const auto reply = reader.read(sock);
    ASSERT_TRUE(reply.has_value());
    ASSERT_TRUE(std::holds_alternative<Err>(*reply));
    EXPECT_EQ(std::get<Err>(*reply).code, ErrCode::FileChanged);
}

TEST_F(ServerTest, ReportsAFileDeletedSinceTheScanAsChanged) {
    start();
    auto sock = connect();
    MessageReader reader;
    (void)ask(sock, reader, Get{.topic = "animals"});
    fs::remove(dir_ / "animals" / "big.bin");
    EXPECT_EQ(expect_err(sock, Req{{{.file_id = 0, .offset = 0, .length = 10}}}).code, ErrCode::FileChanged);
}

TEST_F(ServerTest, SessionsOpenedDuringARescanWaitForIt) {
    const auto path = dir_ / "slow" / "x";
    write_file(path, "old");
    start();
    axon::test::rewrite_file(path, std::string(32'000'000, 'n'));  // long enough to hash for all to arrive
    std::vector<std::jthread> clients;
    for (int i = 0; i < 4; ++i) {
        clients.emplace_back([this] {
            auto sock = connect();
            MessageReader reader;
            const auto reply = ask(sock, reader, Get{.topic = "slow"});
            ASSERT_TRUE(std::holds_alternative<Ok>(reply));
            const auto& files = std::get<Ok>(reply).files;
            ASSERT_TRUE(files.has_value());
            EXPECT_EQ(files.value()[0].size, 32'000'000u);
        });
    }
}

TEST_F(ServerTest, RescansAreLimitedToOncePerTopicPerSecond) {
    write_file(dir_ / "rate" / "x", "old");
    start();
    axon::test::rewrite_file(dir_ / "rate" / "x", "one");
    auto first = connect();
    MessageReader r1;
    const auto one = std::get<Ok>(ask(first, r1, Get{.topic = "rate"}));
    ASSERT_TRUE(one.files.has_value());
    EXPECT_EQ(one.files.value()[0], axon::test::file_entry("x", "one"));
    axon::test::rewrite_file(dir_ / "rate" / "x", "two");
    auto limited = connect();
    EXPECT_EQ(expect_err(limited, Get{.topic = "rate"}).code, ErrCode::FileChanged);
    std::this_thread::sleep_for(1100ms);
    auto later = connect();
    MessageReader r2;
    const auto two = std::get<Ok>(ask(later, r2, Get{.topic = "rate"}));
    ASSERT_TRUE(two.files.has_value());
    EXPECT_EQ(two.files.value()[0], axon::test::file_entry("x", "two"));
}

TEST_F(ServerTest, EditDuringARangeIsRejectedWhileAnotherSnapshotKeepsServing) {
    const std::string old(16'000'000, 'a');
    const std::string steady = pattern(4'000'000);
    write_file(dir_ / "work" / "a", old);
    write_file(dir_ / "work" / "b", steady);
    start({.idle_timeout = 20s});  // `other` waits, unread, while TSan hashes 16 MB
    auto changing = connect();
    auto other = connect();
    const int small = 65536;
    ::setsockopt(changing.fd(), SOL_SOCKET, SO_RCVBUF, &small, sizeof small);
    ::setsockopt(other.fd(), SOL_SOCKET, SO_RCVBUF, &small, sizeof small);
    MessageReader rc;
    MessageReader ro;
    const auto first = std::get<Ok>(ask(changing, rc, Get{.topic = "work"}));
    (void)ask(other, ro, Get{.topic = "work"});
    std::atomic<unsigned> listings{0};
    std::jthread catalog{[&](std::stop_token stop) {
        try {
            while (!stop.stop_requested()) {
                EXPECT_EQ(axon::list_topics("127.0.0.1", server_->port(), 5s).size(), 2u);
                ++listings;
                std::this_thread::sleep_for(50ms);
            }
        } catch (const std::exception& e) {
            ADD_FAILURE() << e.what();
        }
    }};
    send_message(changing, Req{{{.file_id = 0, .offset = 0, .length = old.size()}}});
    send_message(other, Req{{{.file_id = 1, .offset = 0, .length = steady.size()}}});
    auto got_other = receive(other, ro, 1, 0, max_data_len);
    const auto first_frame = rc.read(changing);
    ASSERT_TRUE(first_frame.has_value());
    ASSERT_TRUE(std::holds_alternative<Data>(*first_frame));
    std::size_t received = std::get<Data>(*first_frame).bytes.size();
    axon::test::rewrite_file(dir_ / "work" / "a", std::string(old.size(), 'b'));
    bool changed = false;
    while (received < old.size()) {
        const auto msg = rc.read(changing);
        ASSERT_TRUE(msg.has_value());
        if (const auto* err = std::get_if<Err>(&*msg)) {
            EXPECT_EQ(err->code, ErrCode::FileChanged);
            changed = true;
            break;
        }
        received += std::get<Data>(*msg).bytes.size();
    }
    EXPECT_TRUE(changed) << "an edit after the range began must be checked after a read";
    auto fresh = connect();
    MessageReader rf;
    const auto manifest = std::get<Ok>(ask(fresh, rf, Get{.topic = "work"}));
    ASSERT_TRUE(first.files.has_value());
    ASSERT_TRUE(manifest.files.has_value());
    EXPECT_NE(first.files.value()[0].sha256, manifest.files.value()[0].sha256);
    // The new manifest proves replacement happened before the older session drains.
    got_other += receive(other, ro, 1, got_other.size(), steady.size() - got_other.size());
    EXPECT_EQ(got_other.size(), steady.size());
    EXPECT_TRUE(got_other == steady);
    send_message(other, Ack{});
    send_message(fresh, Req{{{.file_id = 0, .offset = 0, .length = 128}}});
    EXPECT_EQ(receive(fresh, rf, 0, 0, 128), std::string(128, 'b'));
    send_message(fresh, Ack{});
    EXPECT_GT(listings.load(), 1u) << "LIST ran while snapshots were being refreshed";
}

// --- lifecycle ---

TEST_F(ServerTest, StopClosesConnectedClientsPromptly) {
    start();
    auto idle = connect();  // connected, never sends anything
    auto mid = connect();   // stopped mid-session
    MessageReader reader;
    (void)ask(mid, reader, Get{.topic = "animals"});

    const auto t0 = std::chrono::steady_clock::now();
    server_->stop();  // returns once run() has joined every connection thread
    EXPECT_LT(std::chrono::steady_clock::now() - t0, 2s);

    // `idle` may not have been accepted yet when stop() came (the kernel can
    // queue the two handshakes in either order): then the closed listener
    // resets it. Either way it must end, not hang.
    const auto ended = [](Socket& sock) {
        try {
            MessageReader r;
            return !r.read(sock).has_value();
        } catch (const axon::NetworkError&) {
            return true;
        }
    };
    EXPECT_TRUE(ended(idle));
    EXPECT_FALSE(reader.read(mid).has_value());
    server_.reset();
}

TEST_F(ServerTest, ClientsStillQueuedAtStopAreRefusedNotLeftHanging) {
    start();
    server_->stop();
    // The server is still alive but stopped: connecting must fail, not queue.
    EXPECT_THROW((void)connect(), axon::NetworkError);
}

TEST_F(ServerTest, DropsClientThatStaysSilent) {
    start({.idle_timeout = 200ms});
    auto sock = connect();
    const auto t0 = std::chrono::steady_clock::now();
    MessageReader reader;
    EXPECT_FALSE(reader.read(sock).has_value());  // the server hangs up on us
    EXPECT_GE(std::chrono::steady_clock::now() - t0, 150ms);
}

}  // namespace
