#include <sys/socket.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <format>
#include <fstream>
#include <mutex>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "axon/crc32.hpp"
#include "axon/net/socket.hpp"
#include "axon/protocol/frame.hpp"
#include "axon/transfer/client.hpp"
#include "transfer/checkpoint.hpp"
#include "test_servers.hpp"
#include "test_util.hpp"

namespace {

namespace fs = std::filesystem;
using namespace axon::proto;
using namespace std::chrono_literals;
using axon::FetchStats;
using axon::Socket;
using axon::detail::Chunk;
using axon::detail::chunk_size;
using axon::test::FakeServer;
using axon::test::LiveServer;
using axon::test::write_file;
using axon::test::file_entry;

// The whole file; empty if it does not exist.
std::string read_file(const fs::path& p) {
    std::error_code ec;
    const auto size = fs::file_size(p, ec);
    if (ec) {
        return {};
    }
    std::string s(size, '\0');
    std::ifstream{p, std::ios::binary}.read(s.data(), static_cast<std::streamsize>(size));
    return s;
}

std::vector<std::string> listing(const fs::path& dir) {
    std::vector<std::string> out;
    for (const auto& e : fs::directory_iterator{dir}) {
        out.push_back(e.path().filename().string());
    }
    std::ranges::sort(out);
    return out;
}

std::uint32_t crc_of(std::string_view s) {
    return axon::crc32_update(0, std::as_bytes(std::span{s.data(), s.size()}));
}

std::span<const std::byte> bytes(std::string_view s) {
    return std::as_bytes(std::span{s.data(), s.size()});
}

class FetchTest : public axon::test::TempDirTest {
protected:
    fs::path data() const { return dir_ / "data"; }
    fs::path out() const { return dir_ / "out"; }

    FetchStats fetch_from(std::uint16_t port, const std::string& topic) const {
        return axon::fetch(
            {.host = "127.0.0.1", .port = port, .topic = topic, .output = out(), .timeout = 5s});
    }

    // Every file of data()/topic must be in out()/topic with the same bytes,
    // and nothing else (no leftover temporary files).
    void expect_identical(const std::string& topic) const {
        const auto want = listing(data() / topic);
        ASSERT_EQ(listing(out() / topic), want);
        for (const auto& name : want) {
            EXPECT_EQ(read_file(out() / topic / name), read_file(data() / topic / name)) << name;
        }
    }
};

// --- against the real server ---

TEST_F(FetchTest, DownloadsEveryFileByteForByte) {
    std::string binary(300'000, '\0');  // every byte value, over several DATA frames
    for (std::size_t i = 0; i < binary.size(); ++i) {
        binary[i] = static_cast<char>(i * 131 % 256);
    }
    write_file(data() / "animals" / "big.bin", binary);
    write_file(data() / "animals" / "cat.txt", "meow");
    write_file(data() / "animals" / "empty.txt", "");
    write_file(data() / "animals" / std::string(255, 'n'), "longest name");  // no room for ".part"

    LiveServer server{data()};
    const FetchStats stats = fetch_from(server.port(), "animals");
    expect_identical("animals");
    EXPECT_EQ(stats.files, 4u);
    EXPECT_EQ(stats.bytes, binary.size() + 4 + 12);
}

TEST_F(FetchTest, ManyFilesAreRequestedInBatches) {
    for (int i = 0; i < 40; ++i) {
        write_file(data() / "many" / std::format("f{:02}", i), std::format("file {}", i));
    }
    LiveServer server{data()};
    EXPECT_EQ(fetch_from(server.port(), "many").files, 40u);
    expect_identical("many");
}

TEST_F(FetchTest, RefetchReplacesFilesAndLeavesOthersAlone) {
    write_file(data() / "t" / "a.txt", "new");
    write_file(out() / "t" / "a.txt", "old contents");
    write_file(out() / "t" / "mine.txt", "not from the server");
    LiveServer server{data()};
    (void)fetch_from(server.port(), "t");
    EXPECT_EQ(read_file(out() / "t" / "a.txt"), "new");
    EXPECT_EQ(read_file(out() / "t" / "mine.txt"), "not from the server");
}

TEST_F(FetchTest, StaleTemporaryFileIsOverwritten) {
    write_file(data() / "t" / "a.txt", "short");
    write_file(axon::temp_path(out() / "t", "a.txt"), std::string(100'000, 'x'));
    LiveServer server{data()};
    (void)fetch_from(server.port(), "t");
    expect_identical("t");
}

TEST_F(FetchTest, UnknownTopicIsAServerError) {
    write_file(data() / "t" / "a.txt", "a");
    LiveServer server{data()};
    try {
        (void)fetch_from(server.port(), "zebras");
        FAIL() << "fetch should have failed";
    } catch (const axon::ServerError& e) {
        EXPECT_EQ(e.code, ErrCode::UnknownTopic) << e.what();
    }
    EXPECT_FALSE(fs::exists(out() / "zebras"));
}

TEST_F(FetchTest, FileThatShrankOnTheServerUsesAFreshManifest) {
    write_file(data() / "t" / "a.bin", std::string(200'000, 'a'));
    LiveServer server{data()};
    fs::resize_file(data() / "t" / "a.bin", 10);
    EXPECT_EQ(fetch_from(server.port(), "t").bytes, 10u);
    EXPECT_EQ(read_file(out() / "t" / "a.bin"), std::string(10, 'a'));
}

TEST_F(FetchTest, ListsTheServersTopics) {
    write_file(data() / "plants" / "fern.txt", "green");
    write_file(data() / "animals" / "cat.txt", "meow");
    write_file(data() / "animals" / "dog.txt", "woof!");
    std::filesystem::create_directories(data() / "empty");
    LiveServer server{data()};
    const std::vector<TopicInfo> expected{{"animals", 2, 9}, {"empty", 0, 0}, {"plants", 1, 5}};
    EXPECT_EQ(axon::list_topics("127.0.0.1", server.port(), 5s), expected);
}

TEST_F(FetchTest, ListOfAnEmptyDatasetIsEmpty) {
    std::filesystem::create_directories(data());
    LiveServer server{data()};
    EXPECT_TRUE(axon::list_topics("127.0.0.1", server.port(), 5s).empty());
}

TEST_F(FetchTest, ListGetsProtocolErrorForAWrongReply) {
    const FakeServer server{[](Socket& sock) {
        MessageReader reader;
        (void)reader.read(sock);
        send_message(sock, Ack{});
    }};
    EXPECT_THROW((void)axon::list_topics("127.0.0.1", server.port(), 5s), axon::ProtocolError);
}

// --- surviving lost connections ---

TEST_F(FetchTest, SurvivesFrequentCutsAndResumesAtTheExactByte) {
    std::string big(3'000'000, '\0');
    for (std::size_t i = 0; i < big.size(); ++i) {
        big[i] = static_cast<char>(i * 7 % 251);
    }
    write_file(data() / "t" / "big.bin", big);
    std::uint64_t total = big.size();
    for (int i = 0; i < 20; ++i) {
        const std::string small(1000 + static_cast<std::size_t>(i) * 3000, static_cast<char>('a' + i));
        write_file(data() / "t" / std::format("small-{:02}", i), small);
        total += small.size();
    }
    LiveServer server{data(), {.idle_timeout = 5s, .fault = {.probability = 0.7, .seed = 3}}};
    std::size_t retries = 0;
    const FetchStats stats = axon::fetch(
        {.host = "127.0.0.1",
         .port = server.port(),
         .topic = "t",
         .output = out(),
         .timeout = 5s,
         // Only 3 attempts in a row may fail without progress, so surviving
         // more cuts than that shows progress resets the count.
         .retry = {.max_failures = 3, .first_delay = 1ms, .max_delay = 10ms},
         .on_retry = [&retries](const std::string&, std::chrono::milliseconds) { ++retries; }});
    expect_identical("t");
    EXPECT_EQ(stats.bytes, total);
    EXPECT_GT(stats.connections, 4u) << "p = 0.7 should have cut more than 3 connections";
    EXPECT_EQ(retries, stats.connections - 1);

    server.stop();
    const auto s = server.stats();
    EXPECT_EQ(s.sessions_finished, 1u);
    EXPECT_EQ(s.payload_bytes - s.redundant_bytes, total) << "every byte reached the client once";
    // The client keeps every byte that arrived, even from a frame cut short,
    // and asks again from exactly there: nothing is ever sent twice.
    EXPECT_EQ(s.redundant_bytes, 0u);
}

// A scripted file of `n` bytes, sent in DATA frames by the fake servers below.
std::string patterned(std::size_t n) {
    std::string s(n, '\0');
    for (std::size_t i = 0; i < n; ++i) {
        s[i] = static_cast<char>(i * 13 % 256);
    }
    return s;
}

// Sends up to `frames` DATA frames of file `id` from byte `from`.
void send_frames(Socket& sock, std::string_view content, std::size_t from, std::size_t frames,
                 std::uint32_t id = 0) {
    for (std::size_t f = 0; f < frames && from < content.size(); ++f) {
        const std::size_t n = std::min(max_data_len, content.size() - from);
        send_message(sock, Data{.file_id = id, .offset = from, .bytes = bytes(content.substr(from, n))});
        from += n;
    }
}

TEST_F(FetchTest, ResumesAtTheExactByteEvenMidFrame) {
    const std::string content = patterned(300'000);
    const FileEntry entry = file_entry("x.bin", content);
    std::uint64_t resumed_at = 0;
    {
        const FakeServer server{
            [&](Socket& sock, int i) {
                MessageReader reader;
                (void)reader.read(sock);  // GET
                send_message(sock, Ok{.session_id = 9, .files = std::vector<FileEntry>{entry}});
                const auto req = std::get<Req>(*reader.read(sock));
                if (i == 0) {
                    send_frames(sock, content, 0, 2);  // two whole frames...
                    const Data third{.file_id = 0,
                                     .offset = 2 * max_data_len,
                                     .bytes = bytes(std::string_view{content}.substr(2 * max_data_len,
                                                                                     max_data_len))};
                    send_truncated(sock, third, data_header_len + 1000);  // ...and part of a third
                    return;
                }
                resumed_at = req.ranges.at(0).offset;
                send_frames(sock, content, resumed_at, content.size());
                (void)reader.read(sock);  // ACK
            },
            2};
        (void)axon::fetch({.host = "127.0.0.1",
                           .port = server.port(),
                           .topic = "t",
                           .output = out(),
                           .timeout = 5s,
                           .retry = {.first_delay = 1ms, .max_delay = 1ms}});
    }
    EXPECT_EQ(resumed_at, 2 * max_data_len + 1000) << "the bytes of the cut frame are kept too";
    EXPECT_EQ(read_file(out() / "t" / "x.bin"), content);
}

TEST_F(FetchTest, ResumesAfterAConnectionReset) {
    const std::string content = patterned(200'000);
    const FileEntry entry = file_entry("x.bin", content);
    {
        const FakeServer server{
            [&](Socket& sock, int i) {
                MessageReader reader;
                (void)reader.read(sock);  // GET
                send_message(sock, Ok{.session_id = 9, .files = std::vector<FileEntry>{entry}});
                const auto req = std::get<Req>(*reader.read(sock));
                if (i == 0) {
                    send_frames(sock, content, 0, 1);
                    const linger abort_on_close{.l_onoff = 1, .l_linger = 0};
                    ::setsockopt(sock.fd(), SOL_SOCKET, SO_LINGER, &abort_on_close,
                                 sizeof abort_on_close);
                    return;  // closing now sends a TCP reset: the client sees ECONNRESET
                }
                send_frames(sock, content, req.ranges.at(0).offset, content.size());
                (void)reader.read(sock);  // ACK
            },
            2};
        const FetchStats stats = axon::fetch({.host = "127.0.0.1",
                                              .port = server.port(),
                                              .topic = "t",
                                              .output = out(),
                                              .timeout = 5s,
                                              .retry = {.first_delay = 1ms, .max_delay = 1ms}});
        EXPECT_EQ(stats.connections, 2u);
    }
    EXPECT_EQ(read_file(out() / "t" / "x.bin"), content);
}

struct Named {
    std::string name;
    std::string content;
};

struct AfterLoss {
    std::vector<Get> gets;     // the GET of each connection
    std::vector<Range> asked;  // what the client asked of the new session
    FetchStats stats;
};

// The first session delivers a.txt whole and half of b.txt, then the server
// forgets it (restarted, say); the new session lists `now`.
AfterLoss after_lost_session(const fs::path& out, const std::string& topic, const std::vector<Named>& now) {
    const auto entries = [](const std::vector<Named>& files) {
        std::vector<FileEntry> list;
        for (const Named& f : files) {
            list.push_back(file_entry(f.name, f.content));
        }
        return list;
    };
    AfterLoss r{.gets = std::vector<Get>(3), .asked = {}, .stats = {}};
    {
        const FakeServer server{
            [&](Socket& sock, int i) {
                MessageReader reader;
                r.gets[static_cast<std::size_t>(i)] = std::get<Get>(*reader.read(sock));
                if (i == 0) {
                    send_message(sock,
                                 Ok{.session_id = 77, .files = entries({{"a.txt", "abcdef"}, {"b.txt", "ghijkl"}})});
                    (void)reader.read(sock);  // REQ
                    send_message(sock, Data{.file_id = 0, .offset = 0, .bytes = bytes("abcdef")});
                    send_message(sock, Data{.file_id = 1, .offset = 0, .bytes = bytes("ghi")});
                    return;  // hang up
                }
                if (i == 1) {
                    send_message(sock, Err{.code = ErrCode::SessionNotFound, .reason = "restarted"});
                    return;
                }
                send_message(sock, Ok{.session_id = 88, .files = entries(now)});
                while (const auto msg = reader.read(sock)) {
                    if (std::holds_alternative<Ack>(*msg)) {
                        return;
                    }
                    for (const Range& range : std::get<Req>(*msg).ranges) {
                        r.asked.push_back(range);
                        const std::string_view content = now.at(range.file_id).content;
                        send_message(sock, Data{.file_id = range.file_id,
                                                .offset = range.offset,
                                                .bytes = bytes(content.substr(range.offset, range.length))});
                    }
                }
            },
            3};
        r.stats = axon::fetch({.host = "127.0.0.1",
                               .port = server.port(),
                               .topic = topic,
                               .output = out,
                               .timeout = 5s,
                               .retry = {.first_delay = 1ms, .max_delay = 1ms}});
    }
    return r;
}

TEST_F(FetchTest, NewSessionKeepsWhatArrivedOfUnchangedFiles) {
    const auto same = after_lost_session(out(), "same", {{"a.txt", "abcdef"}, {"b.txt", "ghijkl"}});
    EXPECT_EQ(same.gets[1].session_id, 77u) << "the client tries to resume first";
    EXPECT_EQ(same.gets[2].session_id, 0u);
    EXPECT_TRUE(same.gets[2].want_list);
    EXPECT_EQ(same.asked, (std::vector<Range>{{.file_id = 1, .offset = 3, .length = 3}}))
        << "a.txt is done, b.txt continues where it stopped";
    EXPECT_EQ(same.stats.received, same.stats.bytes) << "no byte came twice";
    EXPECT_EQ(same.stats.kept, 9u);
    EXPECT_EQ(read_file(out() / "same" / "a.txt"), "abcdef");
    EXPECT_EQ(read_file(out() / "same" / "b.txt"), "ghijkl");

    // A new file sorts first: the others keep their progress under new ids.
    const auto shifted =
        after_lost_session(out(), "shifted", {{"0.txt", "new"}, {"a.txt", "abcdef"}, {"b.txt", "ghijkl"}});
    EXPECT_EQ(shifted.asked, (std::vector<Range>{{.file_id = 0, .offset = 0, .length = 3},
                                                 {.file_id = 2, .offset = 3, .length = 3}}));
    EXPECT_EQ(read_file(out() / "shifted" / "b.txt"), "ghijkl");
}

TEST_F(FetchTest, NewSessionStartsChangedFilesOver) {
    const auto changed = after_lost_session(out(), "changed", {{"a.txt", "abcdef"}, {"b.txt", "GHIJKL"}});
    EXPECT_EQ(changed.asked, (std::vector<Range>{{.file_id = 1, .offset = 0, .length = 6}}));
    EXPECT_EQ(changed.stats.kept, 6u) << "changed bytes are not counted as retained";
    EXPECT_EQ(read_file(out() / "changed" / "b.txt"), "GHIJKL");

    // b.txt is gone from the server: its temporary file goes too.
    const auto gone = after_lost_session(out(), "gone", {{"a.txt", "abcdef"}});
    EXPECT_TRUE(gone.asked.empty());
    EXPECT_EQ(listing(out() / "gone"), std::vector<std::string>{"a.txt"});
}

TEST_F(FetchTest, ServerRestartMidDownloadKeepsWhatArrived) {
    const std::string content = patterned(2'000'000);
    for (int i = 0; i < 4; ++i) {
        write_file(data() / "t" / std::format("f{}", i), content);
    }
    // The first server cuts each connection within its half of the topic, so
    // the download cannot finish there. Neither reconnects before the restart.
    std::optional<LiveServer> server{
        std::in_place, data(),
        axon::ServerConfig{.idle_timeout = 5s, .fault = {.probability = 1, .seed = 1}}};
    const std::uint16_t port = server->port();
    std::atomic<int> retries = 0;
    std::atomic<bool> restarted = false;
    std::atomic<bool> ended = false;
    FetchStats stats;
    std::exception_ptr error;
    std::jthread client{[&] {
        try {
            stats = axon::fetch({.host = "127.0.0.1",
                                 .port = port,
                                 .topic = "t",
                                 .output = out(),
                                 .connections = 2,
                                 .timeout = 5s,
                                 .on_retry = [&](const std::string&, std::chrono::milliseconds) {
                                     ++retries;
                                     restarted.wait(false);
                                 }});
        } catch (...) {
            error = std::current_exception();
        }
        ended = true;
    }};
    while (retries < 2 && !ended) {
        std::this_thread::sleep_for(1ms);
    }
    server.reset();
    server.emplace(data(), axon::ServerConfig{.idle_timeout = 5s}, port);
    restarted = true;
    restarted.notify_all();
    client.join();
    if (error) {
        std::rethrow_exception(error);
    }
    expect_identical("t");
    EXPECT_EQ(retries, 3) << "two cut connections, then one new session";
    EXPECT_EQ(stats.received, stats.bytes) << "what arrived before the restart was not fetched again";
    EXPECT_GT(stats.kept, 0u);
    server->stop();
    EXPECT_EQ(server->stats().sessions_finished, 1u) << "the download finished on the restarted server";
    EXPECT_EQ(server->stats().payload_bytes, stats.bytes - stats.kept);
}

TEST_F(FetchTest, GivesUpAfterAttemptsThatReceiveNothing) {
    const FakeServer server{
        [](Socket& sock, int) {
            MessageReader reader;
            (void)reader.read(sock);
            send_message(sock, Ok{.session_id = 5, .files = std::vector<FileEntry>{{"x", 10, 0}}});
        },  // then hangs up before any DATA, every time
        3};
    std::size_t retries = 0;
    EXPECT_THROW((void)axon::fetch({.host = "127.0.0.1",
                                    .port = server.port(),
                                    .topic = "t",
                                    .output = out(),
                                    .timeout = 2s,
                                    .retry = {.max_failures = 3, .first_delay = 1ms, .max_delay = 1ms},
                                    .on_retry = [&retries](const std::string&,
                                                           std::chrono::milliseconds) { ++retries; }}),
                 axon::ConnectionClosed);
    EXPECT_EQ(retries, 2u) << "three attempts in all";
}

TEST_F(FetchTest, DiskErrorsAreNotRetried) {
    write_file(data() / "t" / "a.txt", "a");
    write_file(out(), "a file where the output folder should be");
    LiveServer server{data()};
    std::size_t retries = 0;
    EXPECT_THROW((void)axon::fetch({.host = "127.0.0.1",
                                    .port = server.port(),
                                    .topic = "t",
                                    .output = out(),
                                    .on_retry = [&retries](const std::string&,
                                                           std::chrono::milliseconds) { ++retries; }}),
                 fs::filesystem_error);
    EXPECT_EQ(retries, 0u);
}

// --- parallel connections ---

// A topic of `files` files of varied size, two of them large.
std::uint64_t write_topic(const fs::path& dir, int files) {
    std::uint64_t total = 0;
    for (int i = 0; i < files; ++i) {
        const std::size_t size = i < 2 ? 1'000'000 : static_cast<std::size_t>(i) * 2'500;
        std::string content(size, '\0');
        for (std::size_t b = 0; b < size; ++b) {
            content[b] = static_cast<char>((b * 31 + static_cast<std::size_t>(i)) % 256);
        }
        write_file(dir / std::format("f{:03}.bin", i), content);
        total += size;
    }
    return total;
}

TEST_F(FetchTest, ParallelDownloadsGiveIdenticalFiles) {
    const std::uint64_t total = write_topic(data() / "t", 42);
    for (const std::size_t n : {1u, 2u, 4u, 8u}) {
        SCOPED_TRACE(std::format("{} connection(s)", n));
        fs::remove_all(out());
        LiveServer server{data()};
        const FetchStats stats = axon::fetch(
            {.host = "127.0.0.1", .port = server.port(), .topic = "t", .output = out(), .connections = n,
             .timeout = 5s});
        expect_identical("t");
        EXPECT_EQ(stats.bytes, total);
        // A connection that starts after the others finished everything never
        // connects at all, so this is at most n; the hand-over test below
        // pins down real parallel use.
        EXPECT_LE(stats.connections, n) << "each connection joins at most once when nothing fails";
        server.stop();
        EXPECT_EQ(server.stats().sessions_finished, 1u);
        EXPECT_EQ(server.stats().redundant_bytes, 0u);
    }
}

TEST_F(FetchTest, ParallelDownloadSurvivesFrequentCuts) {
    const std::uint64_t total = write_topic(data() / "t", 42);
    LiveServer server{data(), {.idle_timeout = 5s, .fault = {.probability = 0.7, .seed = 5}}};
    const FetchStats stats = axon::fetch({.host = "127.0.0.1",
                                          .port = server.port(),
                                          .topic = "t",
                                          .output = out(),
                                          .connections = 4,
                                          .timeout = 5s,
                                          .retry = {.max_failures = 4, .first_delay = 1ms,
                                                    .max_delay = 10ms}});
    // How many cuts land depends on thread timing, so only what must always
    // hold is checked here; ConnectionThatIsCutHandsItsFileToAnother pins the
    // hand-over itself.
    expect_identical("t");
    EXPECT_GE(stats.connections, 4u);
    server.stop();
    EXPECT_EQ(server.stats().payload_bytes, total) << "every byte sent exactly once";
    EXPECT_EQ(server.stats().redundant_bytes, 0u);
}

TEST_F(FetchTest, DownloadsWithFewerConnectionsThanAskedWhenTheServerIsBusy) {
    for (int i = 0; i < 40; ++i) {
        write_file(data() / "t" / std::to_string(i), std::string(50'000, static_cast<char>('a' + i % 26)));
    }
    LiveServer server{data(), {.idle_timeout = 5s, .max_connections = 2}};
    std::atomic<int> refused = 0;
    (void)axon::fetch({.host = "127.0.0.1",
                       .port = server.port(),
                       .topic = "t",
                       .output = out(),
                       .connections = 8,
                       .timeout = 5s,
                       .on_retry = [&](const std::string& why, auto) { refused += why.find("BUSY") != std::string::npos ? 1 : 0; }});
    EXPECT_GT(refused, 0);
    expect_identical("t");
}

TEST_F(FetchTest, WaitsForABusyServer) {
    FakeServer server{[](Socket& sock, int index) {
                          MessageReader reader;
                          (void)reader.read(sock);  // GET
                          if (index < 2) {
                              send_message(sock, Err{.code = ErrCode::Busy, .reason = "full"});
                              return;
                          }
                          send_message(sock, Ok{.session_id = 7, .files = std::vector{file_entry("x", "abc")}});
                          (void)reader.read(sock);  // REQ
                          send_message(sock, Data{.bytes = bytes("abc")});
                          (void)reader.read(sock);  // ACK
                      },
                      3};
    EXPECT_EQ(fetch_from(server.port(), "t").connections, 3u);
    EXPECT_EQ(read_file(out() / "t" / "x"), "abc");
}

TEST_F(FetchTest, ConnectionThatIsCutHandsItsFileToAnother) {
    // Both files span several frames, so whichever one the first connection
    // asks for (that depends on thread timing) can be cut mid-frame.
    const std::vector<std::string> content{patterned(300'000), patterned(200'000)};
    const std::vector<FileEntry> files{file_entry("big.bin", content[0]), file_entry("small.bin", content[1])};
    std::vector<Req> on_second;  // what the second connection was asked for
    std::array<std::uint16_t, 2> hints{};
    std::uint32_t cut_file = 99;
    {
        const FakeServer server{
            [&](Socket& sock, int i) {
                MessageReader reader;
                hints[static_cast<std::size_t>(i)] = std::get<Get>(*reader.read(sock)).connections;
                send_message(sock, Ok{.session_id = 7, .files = i == 0 ? std::optional{files}
                                                                       : std::nullopt});
                if (i == 0) {  // cut 1000 bytes into the second frame of whatever it asked for
                    const auto req = std::get<Req>(*reader.read(sock));
                    cut_file = req.ranges.at(0).file_id;
                    const std::string_view file{content[cut_file]};
                    send_frames(sock, file, 0, 1, cut_file);
                    const Data second{.file_id = cut_file,
                                      .offset = max_data_len,
                                      .bytes = bytes(file.substr(max_data_len, max_data_len))};
                    send_truncated(sock, second, data_header_len + 1000);
                    return;
                }
                while (const auto msg = reader.read(sock)) {
                    if (std::holds_alternative<Ack>(*msg)) {
                        return;
                    }
                    const auto& req = on_second.emplace_back(std::get<Req>(*msg));
                    for (const Range& r : req.ranges) {
                        send_frames(sock, content[r.file_id], r.offset, content[r.file_id].size(),
                                    r.file_id);
                    }
                }
            },
            2};
        // The cut connection backs off for seconds, so the other one takes its
        // file over long before it could; it wakes as soon as all is done.
        const auto t0 = std::chrono::steady_clock::now();
        const FetchStats stats = axon::fetch({.host = "127.0.0.1",
                                              .port = server.port(),
                                              .topic = "t",
                                              .output = out(),
                                              .connections = 2,
                                              .timeout = 5s,
                                              .retry = {.first_delay = 6s, .max_delay = 6s}});
        EXPECT_EQ(stats.connections, 2u) << "the cut connection found nothing left to do";
        EXPECT_LT(std::chrono::steady_clock::now() - t0, 2s) << "it must not sleep out its backoff";
    }
    EXPECT_EQ(read_file(out() / "t" / "big.bin"), content[0]);
    EXPECT_EQ(read_file(out() / "t" / "small.bin"), content[1]);
    // In whatever order things happened, the second connection asked for the
    // cut file from the exact byte the first one had.
    ASSERT_LT(cut_file, 2u);
    const auto took_over = std::ranges::find_if(
        on_second, [&](const Req& r) { return r.ranges.at(0).file_id == cut_file; });
    ASSERT_NE(took_over, on_second.end()) << "the second connection took the cut file over";
    EXPECT_EQ(took_over->ranges.at(0).offset, max_data_len + 1000) << "at its exact byte";
    EXPECT_EQ(hints, (std::array<std::uint16_t, 2>{2, 2})) << "each GET says how many connections share";
}

TEST_F(FetchTest, NoMoreConnectionsThanFiles) {
    write_file(data() / "t" / "a.txt", "a");
    write_file(data() / "t" / "b.txt", "b");
    LiveServer server{data()};
    const FetchStats stats = axon::fetch(
        {.host = "127.0.0.1", .port = server.port(), .topic = "t", .output = out(), .connections = 8});
    EXPECT_LE(stats.connections, 2u) << "never more connections than files";
    expect_identical("t");
}

TEST_F(FetchTest, FatalErrorStopsEveryConnectionPromptly) {
    write_topic(data() / "t", 30);
    LiveServer server{data()};
    fs::create_directories(out() / "t" / "f000.bin");  // a file cannot be renamed over a directory
    std::size_t retries = 0;
    const auto t0 = std::chrono::steady_clock::now();
    EXPECT_THROW((void)axon::fetch({.host = "127.0.0.1",
                                    .port = server.port(),
                                    .topic = "t",
                                    .output = out(),
                                    .connections = 4,
                                    .timeout = 20s,
                                    .on_retry = [&retries](const std::string&,
                                                           std::chrono::milliseconds) { ++retries; }}),
                 fs::filesystem_error);
    EXPECT_LT(std::chrono::steady_clock::now() - t0, 5s) << "the other connections must not linger";
    EXPECT_EQ(retries, 0u) << "an abort is not a reconnect";
}

TEST_F(FetchTest, FatalErrorWakesAConnectionStuckOnASilentServer) {
    const std::string good = patterned(1000);
    const std::vector<FileEntry> files{file_entry("slow.bin", good), {"bad.bin", 3, 0}};
    {
        const FakeServer server{
            [&](Socket& sock, int i) {
                MessageReader reader;
                (void)reader.read(sock);  // GET
                send_message(sock, Ok{.session_id = 7, .files = i == 0 ? std::optional{files}
                                                                       : std::nullopt});
                const auto req = std::get<Req>(*reader.read(sock));
                if (req.ranges.at(0).file_id == 1) {  // bad.bin: CRC will not match
                    send_message(sock, Data{.file_id = 1, .offset = 0, .bytes = bytes("abc")});
                }
                while (reader.read(sock)) {  // slow.bin: say nothing, until the client hangs up
                }
            },
            2};
        const auto t0 = std::chrono::steady_clock::now();
        EXPECT_THROW((void)axon::fetch({.host = "127.0.0.1",
                                        .port = server.port(),
                                        .topic = "t",
                                        .output = out(),
                                        .connections = 2,
                                        .timeout = 20s}),
                     axon::IntegrityError);
        EXPECT_LT(std::chrono::steady_clock::now() - t0, 2s)
            << "the connection waiting on slow.bin must be woken, not left to time out";
    }
}

// Serves REQs for `content` (file id -> bytes) until ACK or the client leaves.
void serve_requests(Socket& sock, MessageReader& reader, const std::vector<std::string>& content) {
    while (const auto msg = reader.read(sock)) {
        if (std::holds_alternative<Ack>(*msg)) {
            return;
        }
        for (const Range& r : std::get<Req>(*msg).ranges) {
            for (std::uint64_t pos = r.offset; pos < r.offset + r.length;) {
                const std::size_t n = std::min<std::uint64_t>(max_data_len, r.offset + r.length - pos);
                send_message(sock, Data{.file_id = r.file_id,
                                        .offset = pos,
                                        .bytes = bytes(std::string_view{content[r.file_id]}.substr(pos, n))});
                pos += n;
            }
        }
    }
}

TEST_F(FetchTest, SessionLostDuringAParallelDownloadOpensANewOne) {
    const std::vector<std::string> content{patterned(100'000), patterned(50'000)};
    const std::vector<FileEntry> files{file_entry("a.bin", content[0]), file_entry("b.bin", content[1])};
    std::vector<Get> gets(4);
    {
        const FakeServer server{
            [&](Socket& sock, int i) {
                MessageReader reader;
                gets[static_cast<std::size_t>(i)] = std::get<Get>(*reader.read(sock));
                switch (i) {
                    case 0:  // first session; sends nothing until the client hangs up,
                             // which it does only by aborting after connection 1 is refused
                        send_message(sock, Ok{.session_id = 7, .files = files});
                        while (reader.read(sock)) {
                        }
                        return;
                    case 1:  // the second connection finds the session gone
                        send_message(sock, Err{.code = ErrCode::SessionNotFound, .reason = "gone"});
                        return;
                    default:  // a fresh session, served properly
                        send_message(sock, Ok{.session_id = 8, .files = i == 2 ? std::optional{files}
                                                                               : std::nullopt});
                        serve_requests(sock, reader, content);
                }
            },
            4};
        (void)axon::fetch({.host = "127.0.0.1",
                           .port = server.port(),
                           .topic = "t",
                           .output = out(),
                           .connections = 2,
                           .timeout = 5s,
                           .retry = {.first_delay = 1ms, .max_delay = 1ms}});
    }
    EXPECT_EQ(read_file(out() / "t" / "a.bin"), content[0]);
    EXPECT_EQ(read_file(out() / "t" / "b.bin"), content[1]);
    EXPECT_EQ(gets[1].session_id, 7u);
    EXPECT_EQ(gets[2].session_id, 0u) << "after the loss a new session is opened";
    EXPECT_EQ(gets[3].session_id, 8u) << "and the second connection joins it";
}

// --- before or without a server ---

TEST_F(FetchTest, InvalidTopicIsRejectedBeforeConnecting) {
    // Port 1 has no server: getting invalid_argument proves nothing was dialled.
    EXPECT_THROW((void)fetch_from(1, "../etc"), std::invalid_argument);
    EXPECT_THROW((void)fetch_from(1, ""), std::invalid_argument);
}

TEST_F(FetchTest, RefusedFirstConnectionFailsAtOnce) {
    const std::uint16_t port = axon::Listener::listen("127.0.0.1", 0).local_port();  // now closed
    const auto t0 = std::chrono::steady_clock::now();
    try {
        (void)fetch_from(port, "t");
        FAIL() << "fetch should have failed";
    } catch (const axon::NetworkError& e) {
        EXPECT_EQ(e.code(), std::errc::connection_refused) << e.what();
    }
    EXPECT_LT(std::chrono::steady_clock::now() - t0, 500ms) << "a wrong address is not retried";
}

// --- against servers that misbehave ---

// Answers GET with a one-file list and the first REQ with `data`, then waits
// for the client to hang up.
FakeServer serve_one_file(FileEntry entry, Data data) {
    return FakeServer{[entry, data](Socket& sock) {
        MessageReader reader;
        (void)reader.read(sock);
        send_message(sock, Ok{.files = std::vector<FileEntry>{entry}});
        (void)reader.read(sock);
        send_message(sock, data);
        while (reader.read(sock)) {
        }
    }};
}

TEST_F(FetchTest, CorruptFileIsRejectedAndNotKept) {
    static constexpr std::string_view content = "abc";
    const FakeServer server = serve_one_file({"x.txt", 3, crc_of(content) ^ 1},
                                             {.file_id = 0, .offset = 0, .bytes = bytes(content)});
    EXPECT_THROW((void)fetch_from(server.port(), "t"), axon::IntegrityError);
    EXPECT_EQ(listing(out() / "t"), std::vector<std::string>{".axon-state"})
        << "neither x.txt nor its .part may remain";
    const auto saved = axon::detail::load_checkpoint(out() / "t" / ".axon-state");
    ASSERT_EQ(saved.size(), 1u);
    EXPECT_FALSE(saved[0].done) << "all its bytes arrived, but it is not finished";
}

TEST_F(FetchTest, DataAtTheWrongOffsetIsAProtocolError) {
    static constexpr std::string_view content = "abc";
    const FakeServer server = serve_one_file({"x.txt", 4, 0},
                                             {.file_id = 0, .offset = 1, .bytes = bytes(content)});
    EXPECT_THROW((void)fetch_from(server.port(), "t"), axon::ProtocolError);
    EXPECT_FALSE(fs::exists(out() / "t" / "x.txt"));
}

TEST_F(FetchTest, TooMuchDataIsAProtocolError) {
    static constexpr std::string_view content = "abcdef";
    const FakeServer server = serve_one_file({"x.txt", 3, crc_of("abc")},
                                             {.file_id = 0, .offset = 0, .bytes = bytes(content)});
    EXPECT_THROW((void)fetch_from(server.port(), "t"), axon::ProtocolError);
}

TEST_F(FetchTest, HangUpIsReportedOnceRetryingGivesUp) {
    const FakeServer server{[](Socket& sock) {
        MessageReader reader;
        (void)reader.read(sock);
        send_message(sock, Ok{.session_id = 1, .files = std::vector<FileEntry>{{"x.txt", 10, 0}}});
        (void)reader.read(sock);
    }};  // returns, closing the socket before any DATA
    EXPECT_THROW((void)axon::fetch({.host = "127.0.0.1",
                                    .port = server.port(),
                                    .topic = "t",
                                    .output = out(),
                                    .retry = {.max_failures = 1}}),
                 axon::ConnectionClosed);
    EXPECT_FALSE(fs::exists(out() / "t" / "x.txt"));
}

TEST_F(FetchTest, ServerErrorTextCannotInjectTerminalCodes) {
    const FakeServer server{[](Socket& sock) {
        MessageReader reader;
        (void)reader.read(sock);
        send_message(sock, Err{.code = ErrCode::Internal, .reason = "bad\x1b[2Jthing\n"});
    }};
    try {
        (void)fetch_from(server.port(), "t");
        FAIL() << "fetch should have failed";
    } catch (const axon::ServerError& e) {
        EXPECT_EQ(std::string_view{e.what()}, "server refused: INTERNAL: bad?[2Jthing?");
    }
}

TEST_F(FetchTest, RerunResumesTheCheckpointSavedOnFailure) {
    const std::vector<std::string> content{"done", patterned(1000)};
    const std::vector<FileEntry> files{file_entry("a", content[0]), file_entry("b", content[1])};
    {
        const FakeServer server{[&](Socket& sock, int i) {
            MessageReader reader;
            (void)reader.read(sock);
            send_message(sock, Ok{.session_id = 7, .files = files});
            if (i == 0) {
                (void)reader.read(sock);
                send_message(sock, Data{.file_id = 0, .bytes = bytes(content[0])});
                send_truncated(sock, Data{.file_id = 1, .bytes = bytes(content[1])}, data_header_len + 600);
            }
        }, 2};
        EXPECT_THROW((void)axon::fetch({.host = "127.0.0.1", .port = server.port(), .topic = "t",
                                        .output = out(), .timeout = 5s,
                                        .retry = {.max_failures = 1, .first_delay = 1ms, .max_delay = 1ms}}),
                     axon::ConnectionClosed);
    }
    const auto state = out() / "t" / ".axon-state";
    const auto saved = axon::detail::load_checkpoint(state);
    ASSERT_EQ(saved.size(), 2u);
    EXPECT_TRUE(saved[0].done);
    EXPECT_EQ(saved[1].chunks, (std::vector<Chunk>{{600, crc_of(std::string_view{content[1]}.substr(0, 600))}}));
    std::vector<Range> asked;
    {
        const FakeServer server{[&](Socket& sock) {
            MessageReader reader;
            EXPECT_EQ(std::get<Get>(*reader.read(sock)).session_id, 0u);
            send_message(sock, Ok{.session_id = 8, .files = files});
            asked = std::get<Req>(*reader.read(sock)).ranges;
            send_frames(sock, content[1], asked.at(0).offset, 1, 1);
            (void)reader.read(sock);
        }};
        const FetchStats stats = fetch_from(server.port(), "t");
        EXPECT_EQ(stats.received, 400u);
        EXPECT_EQ(stats.kept, 604u);
    }
    EXPECT_EQ(asked, (std::vector<Range>{{.file_id = 1, .offset = 600, .length = 400}}));
    EXPECT_EQ(read_file(out() / "t" / "a"), content[0]);
    EXPECT_EQ(read_file(out() / "t" / "b"), content[1]);
    EXPECT_FALSE(fs::exists(state));
}

// Two chunks, the second one short; no part of it looks like another.
std::string two_chunks() {
    std::string s(chunk_size + 100'000, '\0');
    for (std::size_t i = 0; i < s.size(); ++i) {
        s[i] = static_cast<char>((i ^ (i >> 8) * 31 ^ (i >> 16) * 17) % 256);
    }
    return s;
}

TEST_F(FetchTest, ConnectionsShareALargeFileAndResumeItsChunks) {
    const std::string content = two_chunks();
    const std::vector<FileEntry> files{{"x", content.size(), crc_of(content)}};
    std::mutex mu;
    std::vector<Range> asked;  // guarded by mu
    std::atomic<bool> second_chunk_asked = false;
    {
        const FakeServer server{[&](Socket& sock, int) {
            MessageReader reader;
            const auto get = std::get<Get>(*reader.read(sock));
            send_message(sock, Ok{.session_id = 5, .files = get.want_list ? std::optional{files} : std::nullopt});
            while (const auto msg = reader.read(sock)) {
                if (std::holds_alternative<Ack>(*msg)) {
                    return;
                }
                const Range r = std::get<Req>(*msg).ranges.at(0);
                {
                    const std::lock_guard lock{mu};
                    asked.push_back(r);
                }
                if (r.offset == 0) {  // the first chunk: two frames, then a cut in the third
                    for (int ms = 0; ms < 5000 && !second_chunk_asked; ++ms) {
                        std::this_thread::sleep_for(1ms);
                    }
                    EXPECT_TRUE(second_chunk_asked) << "the other connection must not wait for this one";
                    send_frames(sock, content, 0, 2);
                    const Data third{.offset = 2 * max_data_len,
                                     .bytes = bytes(content).subspan(2 * max_data_len, max_data_len)};
                    send_truncated(sock, third, data_header_len + 1000);
                    return;
                }
                second_chunk_asked = second_chunk_asked || r.offset == chunk_size;
                send_frames(sock, std::string_view{content}.substr(0, r.offset + r.length), r.offset, 200);
            }
        }, 3};
        const FetchStats stats = axon::fetch({.host = "127.0.0.1", .port = server.port(), .topic = "t",
                                              .output = out(), .connections = 2, .timeout = 10s,
                                              .retry = {.first_delay = 1ms, .max_delay = 1ms}});
        EXPECT_EQ(stats.received, content.size()) << "no byte came twice";
    }
    std::ranges::sort(asked, {}, &Range::offset);
    const std::uint64_t got = 2 * max_data_len + 1000;
    EXPECT_EQ(asked, (std::vector<Range>{{.file_id = 0, .offset = 0, .length = chunk_size},
                                         {.file_id = 0, .offset = got, .length = chunk_size - got},
                                         {.file_id = 0, .offset = chunk_size, .length = 100'000}}));
    EXPECT_TRUE(read_file(out() / "t" / "x") == content);
}

TEST_F(FetchTest, RerunResumesEachChunkFromTheCheckpoint) {
    const std::string content = two_chunks();
    const std::string_view view = content;
    const FileEntry entry{"x", content.size(), crc_of(content)};
    std::string part = content;  // the first chunk has 1000 bytes, the second is complete
    std::fill(part.begin() + 1000, part.begin() + chunk_size, '?');
    write_file(axon::temp_path(out() / "t", "x"), part);
    axon::detail::save_checkpoint(
        out() / "t" / ".axon-state",
        std::vector<axon::detail::Saved>{
            {entry, false, {{1000, crc_of(view.substr(0, 1000))}, {100'000, crc_of(view.substr(chunk_size))}}}});
    std::vector<Range> asked;
    {
        const FakeServer server{[&](Socket& sock) {
            MessageReader reader;
            (void)reader.read(sock);
            send_message(sock, Ok{.session_id = 8, .files = std::vector<FileEntry>{entry}});
            asked = std::get<Req>(*reader.read(sock)).ranges;
            send_frames(sock, view.substr(0, chunk_size), 1000, 200);
            (void)reader.read(sock);
        }};
        EXPECT_EQ(fetch_from(server.port(), "t").kept, 101'000u);
    }
    EXPECT_EQ(asked, (std::vector<Range>{{.file_id = 0, .offset = 1000, .length = chunk_size - 1000}}));
    EXPECT_TRUE(read_file(out() / "t" / "x") == content);
}

// Killed after the last byte arrived but before the file got its name.
TEST_F(FetchTest, ReceivedButUnfinishedFileIsFinishedWithoutARequest) {
    const FileEntry entry = file_entry("x", "abcdef");
    write_file(axon::temp_path(out() / "t", "x"), "abcdef");
    axon::detail::save_checkpoint(out() / "t" / ".axon-state",
                                  std::vector<axon::detail::Saved>{{entry, false, {{6, entry.crc}}}});
    {
        const FakeServer server{[&](Socket& sock) {
            MessageReader reader;
            (void)reader.read(sock);
            send_message(sock, Ok{.session_id = 8, .files = std::vector<FileEntry>{entry}});
            EXPECT_TRUE(std::holds_alternative<Ack>(*reader.read(sock)));
        }};
        EXPECT_EQ(fetch_from(server.port(), "t").received, 0u);
    }
    EXPECT_EQ(read_file(out() / "t" / "x"), "abcdef");
}

TEST_F(FetchTest, AbsurdFileSizesAreRefused) {
    const FakeServer server = serve_one_file({"x", std::uint64_t{1} << 60, 0}, {.file_id = 0});
    EXPECT_THROW((void)fetch_from(server.port(), "t"), axon::ProtocolError);
    EXPECT_FALSE(fs::exists(out() / "t"));
}

TEST_F(FetchTest, CheckpointBehindTheTemporaryFileDiscardsTheUnsavedTail) {
    const std::string content = patterned(1000);
    const FileEntry entry = file_entry("x", content);
    write_file(axon::temp_path(out() / "t", "x"), content.substr(0, 600) + std::string(600, '?'));
    const std::vector<axon::detail::Saved> saved{{entry, false, {{600, crc_of(content.substr(0, 600))}}}};
    axon::detail::save_checkpoint(out() / "t" / ".axon-state", saved);
    std::uint64_t offset = 0;
    {
        const FakeServer server{[&](Socket& sock) {
            MessageReader reader;
            (void)reader.read(sock);
            send_message(sock, Ok{.session_id = 8, .files = std::vector<FileEntry>{entry}});
            offset = std::get<Req>(*reader.read(sock)).ranges.at(0).offset;
            send_frames(sock, content, offset, 1);
            (void)reader.read(sock);
        }};
        EXPECT_EQ(fetch_from(server.port(), "t").received, 400u);
    }
    EXPECT_EQ(offset, 600u);
    EXPECT_EQ(read_file(out() / "t" / "x"), content);
    EXPECT_FALSE(fs::exists(out() / "t" / ".axon-state"));
}

TEST_F(FetchTest, InvalidOrUnusableSavedFilesStartOver) {
    const FileEntry entry = file_entry("x", "abcdef");
    for (int kind = 0; kind < 6; ++kind) {
        SCOPED_TRACE(kind);
        fs::remove_all(out());
        const auto dir = out() / "t";
        fs::create_directories(dir);
        auto old = entry;
        if (kind == 1) {
            old.sha256[0] ^= std::byte{1};  // same name, size and CRC, different identity
        }
        std::vector<axon::detail::Saved> saved{{old, true, {}}};
        if (kind < 4) {
            saved = {{old, false, {{3, crc_of("abc")}}}};
        }
        axon::detail::save_checkpoint(dir / ".axon-state", saved);
        if (kind == 0) {
            write_file(dir / ".axon-state", "damaged");
        }
        if (kind <= 1 || kind == 3) {
            write_file(axon::temp_path(dir, "x"), kind == 3 ? "ab" : "abc");
        }
        if (kind == 5) {
            write_file(dir / "x", "wrong size");
        }
        const FakeServer server{[&](Socket& sock) {
            MessageReader reader;
            (void)reader.read(sock);
            send_message(sock, Ok{.session_id = 8, .files = std::vector<FileEntry>{entry}});
            EXPECT_EQ(std::get<Req>(*reader.read(sock)).ranges.at(0).offset, 0u);
            send_message(sock, Data{.bytes = bytes("abcdef")});
            (void)reader.read(sock);
        }};
        EXPECT_EQ(fetch_from(server.port(), "t").received, 6u);
        EXPECT_EQ(read_file(dir / "x"), "abcdef");
        EXPECT_FALSE(fs::exists(dir / ".axon-state"));
    }
}

TEST_F(FetchTest, CheckpointIsPublishedOncePerSecondWhileTheDownloadIsRunning) {
    const FileEntry entry = file_entry("x", "abcdef");
    const auto start = std::chrono::steady_clock::now();
    bool too_early = false;
    std::vector<axon::detail::Saved> during;
    {
        const FakeServer server{[&](Socket& sock) {
            MessageReader reader;
            (void)reader.read(sock);
            send_message(sock, Ok{.session_id = 7, .files = std::vector<FileEntry>{entry}});
            (void)reader.read(sock);
            send_message(sock, Data{.bytes = bytes("ab")});
            std::this_thread::sleep_for(100ms);
            too_early = fs::exists(out() / "t" / ".axon-state") && std::chrono::steady_clock::now() - start < 1s;
            std::this_thread::sleep_for(1s);
            send_message(sock, Data{.offset = 2, .bytes = bytes("c")});
            const auto until = std::chrono::steady_clock::now() + 5s;
            do {
                during = axon::detail::load_checkpoint(out() / "t" / ".axon-state");
                if (!during.empty()) {
                    break;
                }
                std::this_thread::sleep_for(1ms);
            } while (std::chrono::steady_clock::now() < until);
            send_message(sock, Data{.offset = 3, .bytes = bytes("def")});
            (void)reader.read(sock);
        }};
        (void)fetch_from(server.port(), "t");
    }
    EXPECT_FALSE(too_early);
    ASSERT_EQ(during.size(), 1u);
    EXPECT_EQ(during[0], (axon::detail::Saved{entry, false, {{3, crc_of("abc")}}}));
    EXPECT_FALSE(fs::exists(out() / "t" / ".axon-state"));
}

TEST_F(FetchTest, CheckpointNamesCannotBeOverwrittenByDownloadedFiles) {
    for (const std::string name : {".axon-state", ".axon-state.tmp"}) {
        const FakeServer server{[&](Socket& sock) {
            MessageReader reader;
            (void)reader.read(sock);
            send_message(sock, Ok{.session_id = 7, .files = std::vector<FileEntry>{{name, 0, 0}}});
        }};
        EXPECT_THROW((void)fetch_from(server.port(), "t"), axon::ProtocolError);
    }
}

TEST_F(FetchTest, SameSizeEditBetweenFetchesUsesTheNewContent) {
    write_file(data() / "t" / "x", "before");
    LiveServer server{data()};
    (void)fetch_from(server.port(), "t");
    axon::test::rewrite_file(data() / "t" / "x", "AFTER!");
    (void)fetch_from(server.port(), "t");
    EXPECT_EQ(read_file(out() / "t" / "x"), "AFTER!");
}

TEST_F(FetchTest, ChangedCompletedCheckpointFileIsNotSkipped) {
    write_file(data() / "t" / "x", "before");
    write_file(out() / "t" / "x", "before");
    const std::vector<axon::detail::Saved> saved{{file_entry("x", "before"), true, {}}};
    axon::detail::save_checkpoint(out() / "t" / ".axon-state", saved);
    LiveServer server{data()};
    axon::test::rewrite_file(data() / "t" / "x", "AFTER!");
    EXPECT_EQ(fetch_from(server.port(), "t").received, 6u);
    EXPECT_EQ(read_file(out() / "t" / "x"), "AFTER!");
}

TEST_F(FetchTest, SessionsLostAgainAndAgainGiveUpWithinTheRetryLimit) {
    struct Case {
        ErrCode code;
        bool during_handshake;
    };
    const std::string content = "abcdef";
    for (const auto& [code, during_handshake] : {Case{ErrCode::FileChanged, false}, Case{ErrCode::FileChanged, true},
                                                 Case{ErrCode::SessionNotFound, false}}) {
        SCOPED_TRACE(std::string{to_string(code)} + (during_handshake ? " to GET" : " to REQ"));
        std::atomic<int> attempts{0};
        const FakeServer server{[&, code, during_handshake](Socket& sock, int i) {
            MessageReader reader;
            (void)reader.read(sock);
            ++attempts;
            if (i == 3) {
                send_message(sock, Err{.code = ErrCode::Internal, .reason = "retry limit exceeded"});
                return;
            }
            if (!during_handshake) {
                send_message(sock, Ok{.session_id = 7, .files = std::vector<FileEntry>{file_entry("x", content)}});
                (void)reader.read(sock);
                if (code == ErrCode::FileChanged) {  // bytes must not make up for a change
                    const auto at = static_cast<std::size_t>(i);
                    send_message(sock, Data{.offset = at, .bytes = bytes(content).subspan(at, 1)});
                }
            }
            send_message(sock, Err{.code = code, .reason = "once more"});
        }, 4};
        try {
            (void)axon::fetch({.host = "127.0.0.1", .port = server.port(), .topic = "t",
                                .output = out(), .timeout = 5s,
                                .retry = {.max_failures = 3, .first_delay = 1ms, .max_delay = 1ms}});
            FAIL() << "must not loop forever";
        } catch (const axon::ServerError& e) {
            EXPECT_EQ(e.code, code);
        }
        EXPECT_EQ(attempts, 3);
    }
}

TEST_F(FetchTest, GivingUpAfterALostSessionReportsTheLaterError) {
    const FakeServer server{[](Socket& sock, int i) {
        MessageReader reader;
        (void)reader.read(sock);
        send_message(sock, Ok{.session_id = 7, .files = std::vector<FileEntry>{file_entry("x", "abc")}});
        (void)reader.read(sock);
        if (i == 0) {
            send_message(sock, Err{.code = ErrCode::SessionNotFound, .reason = "gone"});
        }  // later connections are closed without a word
    }, 3};
    EXPECT_THROW((void)axon::fetch({.host = "127.0.0.1", .port = server.port(), .topic = "t",
                                    .output = out(), .timeout = 5s,
                                    .retry = {.max_failures = 2, .first_delay = 1ms, .max_delay = 1ms}}),
                 axon::ConnectionClosed);
}

TEST_F(FetchTest, SessionsThatBringBytesDoNotCountAgainstTheRetryLimit) {
    const std::string content = "abcde";
    const FakeServer server{[&](Socket& sock, int i) {
        MessageReader reader;
        (void)reader.read(sock);
        send_message(sock, Ok{.session_id = 7, .files = std::vector<FileEntry>{file_entry("x", content)}});
        (void)reader.read(sock);
        const auto at = static_cast<std::size_t>(i);  // one byte per session, then it is gone
        send_message(sock, Data{.offset = at, .bytes = bytes(content).subspan(at, 1)});
        if (at + 1 < content.size()) {
            send_message(sock, Err{.code = ErrCode::SessionNotFound, .reason = "gone"});
        } else {
            (void)reader.read(sock);  // ACK
        }
    }, 5};
    (void)axon::fetch({.host = "127.0.0.1", .port = server.port(), .topic = "t",
                       .output = out(), .timeout = 5s,
                       .retry = {.max_failures = 2, .first_delay = 1ms, .max_delay = 1ms}});
    EXPECT_EQ(read_file(out() / "t" / "x"), content);
}

}  // namespace
