#include "axon/transfer/client.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <exception>
#include <format>
#include <mutex>
#include <optional>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "axon/crc32.hpp"
#include "axon/fault/fault.hpp"
#include "axon/net/socket.hpp"
#include "axon/protocol/bytes.hpp"
#include "axon/protocol/frame.hpp"
#include "axon/storage/file.hpp"
#include "transfer/checkpoint.hpp"

namespace axon {
namespace {

namespace fs = std::filesystem;
using namespace proto;
using Clock = std::chrono::steady_clock;

// Bounds the memory a server can make us use by announcing huge files (64 TiB).
constexpr std::uint64_t max_chunks = 8 * 1024 * 1024;

// Server-supplied text is shown in a terminal: drop control characters so it
// cannot carry escape sequences.
std::string printable(std::string_view s) {
    std::string out{s};
    for (char& c : out) {
        const auto u = static_cast<unsigned char>(c);
        if (u < 0x20 || u == 0x7F) {
            c = '?';
        }
    }
    return out;
}

[[noreturn]] void protocol_error(const std::string& what) {
    throw ProtocolError("protocol error: " + what);
}

// The next message; ERR becomes ServerError.
Message next(Socket& sock, MessageReader& reader) {
    auto msg = reader.read(sock);
    if (!msg) {
        throw ConnectionClosed("the server closed the connection");
    }
    if (const auto* err = std::get_if<Err>(&*msg)) {
        throw ServerError(err->code, err->reason);
    }
    return std::move(*msg);
}

// When one connection retries: exponential backoff with jitter, and a limit
// on attempts in a row that make no progress.
class Backoff {
public:
    Backoff(const RetryPolicy& policy, std::uint64_t seed)
        : policy_{policy}, delay_{policy.first_delay}, jitter_{seed} {}

    // After a failed attempt: false once it is time to give up.
    bool failed(bool made_progress) {
        if (made_progress) {
            failures_ = 0;
            delay_ = policy_.first_delay;
            return true;
        }
        return ++failures_ < policy_.max_failures;
    }

    std::chrono::milliseconds next_wait() {
        const auto wait =
            std::chrono::duration_cast<std::chrono::milliseconds>(delay_ * (0.5 + 0.5 * jitter_.unit()));
        delay_ = std::min(delay_ * 2, policy_.max_delay);
        return wait;
    }

private:
    const RetryPolicy& policy_;
    std::chrono::milliseconds delay_;
    SplitMix64 jitter_;
    int failures_ = 0;
};

struct FileProgress {
    // Guarded by Download::mu_, except that the connection holding a chunk may
    // read its fields without the lock (only it changes them).
    std::vector<detail::Chunk> chunks{};
    std::size_t left = 0;  // chunks still to finish
    bool done = false;     // checked and renamed into place
};

// What connections take from the queue: a chunk of a file.
struct Task {
    std::uint32_t file = 0;
    std::uint32_t chunk = 0;
};

// One download: a session shared by several connections, each on its own
// thread, taking chunks of files from a common queue.
class Download {
public:
    explicit Download(const FetchRequest& req)
        : req_{req}, dir_{req.output / req.topic}, seed_{static_cast<std::uint64_t>(
                                                       Clock::now().time_since_epoch().count())} {}

    FetchStats run();

private:
    // A connection's socket and reader, kept together.
    struct Link {
        Socket sock;
        MessageReader reader;
    };

    Link open_session();  // a new session; retried once a session was lost
    void restore();
    void checkpoint(bool force = false);
    void adopt(const std::vector<FileEntry>& files);
    Link connect(const Get& get);
    void work(Link first);
    void worker(std::size_t index, std::optional<Link> link);
    void take_chunks(Link& link, std::vector<Task>& mine, std::uint64_t& received);
    void receive_chunk(Link& link, Task task, std::uint64_t& received, std::vector<std::byte>& buf);
    void finish_chunk(Task task);

    // Queue operations, all under mu_.
    std::vector<Task> claim(bool& send_ack);
    void give_back(std::vector<Task>& tasks);
    void abort(std::exception_ptr error, bool session_lost);
    bool is_aborted();
    bool all_done();
    bool sleep_unless_aborted(std::chrono::milliseconds wait);

    // Tells the server how many connections share the download.
    std::uint16_t connections_hint() const {
        return static_cast<std::uint16_t>(std::min<std::size_t>(req_.connections, 0xFFFF));
    }
    // The bytes of a chunk that are still missing.
    Range missing(Task task) const {
        const std::uint64_t got = progress_[task.file].chunks[task.chunk].got;
        return {.file_id = task.file,
                .offset = task.chunk * detail::chunk_size + got,
                .length = detail::chunk_length(files_[task.file].size, task.chunk) - got};
    }
    void track(Socket* sock, bool live);
    void reset();

    const FetchRequest& req_;
    const fs::path dir_;
    const std::uint64_t seed_;
    bool connected_once_ = false;  // only touched before the workers start
    std::atomic<std::size_t> connections_{0};
    std::atomic<std::uint64_t> received_{0};

    // Set while no worker runs, read-only while they do.
    std::uint64_t session_ = 0;
    std::uint64_t kept_ = 0;
    std::vector<FileEntry> files_;

    std::mutex mu_;
    std::condition_variable cv_;
    std::vector<FileProgress> progress_;  // by file id; see FileProgress
    std::deque<Task> todo_;               // guarded by mu_
    std::size_t done_ = 0;                // files, guarded by mu_
    std::vector<Socket*> live_;           // guarded by mu_: sockets to shut on abort
    bool aborted_ = false;                // guarded by mu_
    bool session_lost_ = false;           // guarded by mu_
    bool ack_claimed_ = false;            // guarded by mu_
    std::exception_ptr fatal_;            // guarded by mu_
    std::exception_ptr last_error_;       // guarded by mu_
    std::exception_ptr changed_;          // a FileChanged reply, guarded by mu_
    bool saving_ = false;                 // guarded by mu_: a connection is saving a checkpoint
    Clock::time_point last_save_ = Clock::now();  // guarded by mu_
};

FetchStats Download::run() {
    const auto start = Clock::now();
    restore();
    Backoff changes{req_.retry, seed_};
    try {
        for (;;) {
            work(open_session());
            // Every worker has finished; nothing else touches the state now.
            if (fatal_) {
                std::rethrow_exception(fatal_);
            }
            if (done_ == files_.size()) {
                break;
            }
            if (!session_lost_) {
                std::rethrow_exception(last_error_);  // every connection gave up
            }
            if (changed_) {
                if (!changes.failed(false)) {
                    std::rethrow_exception(changed_);
                }
                const auto wait = changes.next_wait();
                if (req_.on_retry) {
                    req_.on_retry("server refused: FILE_CHANGED; opening a new session", wait);
                }
                std::this_thread::sleep_for(wait);
            }
            reset();  // the server forgot the session: open a new one
        }
        fs::remove(dir_ / ".axon-state");
    } catch (...) {
        try {
            if (!files_.empty()) {
                checkpoint(true);
            }
        } catch (const std::exception&) {  // preserve the original failure if the disk cannot save
        }
        throw;
    }
    FetchStats stats{
        .files = files_.size(), .received = received_.load(), .kept = kept_,
        .connections = connections_.load()};
    for (const FileEntry& f : files_) {
        stats.bytes += f.size;
    }
    stats.elapsed = Clock::now() - start;
    return stats;
}

void Download::restore() {
    for (detail::Saved& s : detail::load_checkpoint(dir_ / ".axon-state")) {
        files_.push_back(s.entry);
        FileProgress& p = progress_.emplace_back();
        try {
            if (s.done) {
                p.done = File::open_read(dir_ / s.entry.name).size() == s.entry.size;
                continue;
            }
            std::uint64_t end = 0;  // of the bytes the checkpoint vouches for
            for (std::size_t i = 0; i < s.chunks.size(); ++i) {
                end = s.chunks[i].got > 0 ? i * detail::chunk_size + s.chunks[i].got : end;
            }
            if (File::open_read(temp_path(dir_, s.entry.name)).size() >= end) {
                p.chunks = std::move(s.chunks);
            }
        } catch (const std::system_error&) {  // missing or unusable data starts over
        }
    }
}

// Saves the progress of every file, at most about once a second unless forced.
// Whichever connection finds it due does the work; the others carry on.
void Download::checkpoint(bool force) {
    std::vector<detail::Saved> saved;
    {
        const std::lock_guard lock{mu_};
        if (!force && (saving_ || done_ == files_.size() || Clock::now() - last_save_ < std::chrono::seconds{1})) {
            return;
        }
        saving_ = true;
        for (std::size_t id = 0; id < files_.size(); ++id) {
            saved.push_back({files_[id], progress_[id].done, progress_[id].chunks});
        }
    }
    detail::save_checkpoint(dir_ / ".axon-state", saved);
    const std::lock_guard lock{mu_};
    saving_ = false;
    last_save_ = Clock::now();
}

Download::Link Download::connect(const Get& get) {
    Link link{.sock = Socket::connect(req_.host, req_.port), .reader = MessageReader{}};
    ++connections_;
    link.sock.set_timeouts(req_.timeout);
    send_message(link.sock, get);
    return link;
}

Download::Link Download::open_session() {
    Backoff backoff{req_.retry, seed_};
    for (;;) {
        try {
            Link link =
                connect(Get{.topic = req_.topic, .connections = connections_hint(), .want_list = true});
            connected_once_ = true;
            const Message reply = next(link.sock, link.reader);
            const auto* ok = std::get_if<Ok>(&reply);
            if (ok == nullptr || !ok->files) {
                protocol_error("expected OK with the file list");
            }
            std::uint64_t chunks = 0;  // cannot overflow: a list has far fewer than 2^20 files
            for (const FileEntry& f : *ok->files) {
                if (f.name == ".axon-state" || f.name == ".axon-state.tmp") {
                    protocol_error("file name is reserved for download checkpoints");
                }
                chunks += detail::chunk_count(f.size);
            }
            if (chunks > max_chunks) {
                protocol_error("the topic is too large");
            }
            session_ = ok->session_id;
            fs::create_directories(dir_);
            adopt(*ok->files);
            return link;
        } catch (const NetworkError&) {
            if (!connected_once_ || !backoff.failed(false)) {
                throw;  // a wrong address fails at once
            }
        } catch (const ConnectionClosed&) {
            if (!backoff.failed(false)) {
                throw;
            }
        } catch (const ServerError& e) {
            const bool passing = e.code == ErrCode::FileChanged || e.code == ErrCode::Busy;
            if (!passing || !backoff.failed(false)) {
                throw;
            }
        }
        std::this_thread::sleep_for(backoff.next_wait());
    }
}

// Takes the file list of a new session. A file listed with the same name,
// size and hashes as before keeps its progress (a finished file stays
// finished); any other starts from scratch. Unfinished files that are no
// longer listed lose their temporary file.
void Download::adopt(const std::vector<FileEntry>& files) {
    std::vector<FileProgress> progress(files.size());
    for (std::size_t old = 0; old < files_.size(); ++old) {
        const auto same = std::ranges::find(files, files_[old]);
        if (same != files.end()) {
            progress[static_cast<std::size_t>(same - files.begin())] = std::move(progress_[old]);
        } else if (!progress_[old].done) {
            std::error_code ec;
            fs::remove(temp_path(dir_, files_[old].name), ec);
        }
    }
    files_ = files;
    progress_ = std::move(progress);
    todo_.clear();
    done_ = 0;
    kept_ = 0;
    for (std::uint32_t id = 0; id < files_.size(); ++id) {
        FileProgress& p = progress_[id];
        if (p.done) {
            kept_ += files_[id].size;
            ++done_;
            continue;
        }
        p.chunks.resize(static_cast<std::size_t>(detail::chunk_count(files_[id].size)));
        p.left = 0;
        for (std::uint32_t c = 0; c < p.chunks.size(); ++c) {
            kept_ += p.chunks[c].got;
            if (missing({id, c}).length > 0) {
                todo_.push_back({id, c});
                ++p.left;
            }
        }
        if (p.left == 0) {  // empty, or received but not renamed: one task to finish it
            todo_.push_back({id, 0});
            p.left = 1;
        }
    }
}

void Download::work(Link first) {
    // No more connections than there are chunks to share out.
    const std::size_t n = std::clamp<std::size_t>(req_.connections, 1, std::max<std::size_t>(todo_.size(), 1));
    std::vector<std::jthread> workers;
    workers.reserve(n);
    workers.emplace_back([this, link = std::move(first)]() mutable { worker(0, std::move(link)); });
    for (std::size_t i = 1; i < n; ++i) {
        workers.emplace_back([this, i] { worker(i, std::nullopt); });
    }
}  // the jthreads join here

void Download::worker(std::size_t index, std::optional<Link> link) {
    Backoff backoff{req_.retry, seed_ ^ (index * 0x9E3779B97F4A7C15ULL)};
    std::vector<Task> mine;  // chunks this connection holds
    for (;;) {
        std::uint64_t received = 0;
        std::exception_ptr error;
        std::string reason;
        try {
            if (!link) {
                if (all_done()) {
                    return;  // the others finished meanwhile: no need to reconnect
                }
                link = connect(
                    Get{.topic = req_.topic, .session_id = session_, .connections = connections_hint()});
                track(&link->sock, true);
                const Message reply = next(link->sock, link->reader);
                const auto* ok = std::get_if<Ok>(&reply);
                if (ok == nullptr || ok->session_id != session_) {
                    protocol_error("expected OK for our session");
                }
            } else {
                track(&link->sock, true);
            }
            take_chunks(*link, mine, received);
            track(&link->sock, false);
            return;
        } catch (const ServerError& e) {
            if (e.code == ErrCode::SessionNotFound || e.code == ErrCode::FileChanged) {
                abort(e.code == ErrCode::FileChanged ? std::current_exception() : nullptr, true);
            } else if (e.code == ErrCode::Busy) {
                error = std::current_exception();
                reason = e.what();
            } else {
                abort(std::current_exception(), false);
            }
        } catch (const ConnectionClosed& e) {
            error = std::current_exception();
            reason = e.what();
        } catch (const NetworkError& e) {
            error = std::current_exception();
            reason = e.what();
        } catch (...) {
            abort(std::current_exception(), false);
        }
        if (link) {
            track(&link->sock, false);
            link.reset();
        }
        give_back(mine);
        if (!error || is_aborted()) {
            return;  // a fatal error or a lost session ends every connection
        }
        if (!backoff.failed(received > 0)) {
            const std::lock_guard lock{mu_};
            last_error_ = error;  // this connection gives up; the others may carry on
            return;
        }
        const auto wait = backoff.next_wait();
        if (req_.on_retry) {
            req_.on_retry(reason, wait);
        }
        if (!sleep_unless_aborted(wait)) {
            return;
        }
    }
}

// Claims batches of chunks and receives them until none are left.
void Download::take_chunks(Link& link, std::vector<Task>& mine, std::uint64_t& received) {
    std::vector<std::byte> buf(max_data_len);
    for (;;) {
        bool send_ack = false;
        mine = claim(send_ack);
        if (mine.empty()) {
            if (send_ack) {
                try {
                    // A courtesy that lets the server drop the session: the
                    // files are already complete, so a failure here is harmless.
                    send_message(link.sock, Ack{});
                } catch (const std::exception&) {
                }
            }
            return;
        }
        Req batch;
        for (const Task task : mine) {
            if (const Range range = missing(task); range.length > 0) {
                batch.ranges.push_back(range);
            }
        }
        if (!batch.ranges.empty()) {
            send_message(link.sock, batch);
        }
        while (!mine.empty()) {
            receive_chunk(link, mine.front(), received, buf);
            finish_chunk(mine.front());
            mine.erase(mine.begin());
        }
    }
}

// Receives the missing bytes of a chunk (the next range the server sends,
// unless nothing is missing). DATA payloads are written as they arrive, not
// frame by frame, so a connection cut mid-frame keeps every byte that got
// through. Other connections may be writing other chunks of the same file.
void Download::receive_chunk(Link& link, Task task, std::uint64_t& received,
                             std::vector<std::byte>& buf) {
    detail::Chunk& chunk = progress_[task.file].chunks[task.chunk];
    const FileEntry& entry = files_[task.file];
    Range want = missing(task);
    if (want.length == 0) {
        return;
    }
    File part = File::open_write(temp_path(dir_, entry.name));
    while (want.length > 0) {
        const auto header = read_frame_header(link.sock);
        if (!header) {
            throw ConnectionClosed("the server closed the connection");
        }
        if (header->type != static_cast<std::uint32_t>(MsgType::Data)) {
            const Message msg = link.reader.read_payload(link.sock, *header);
            if (const auto* err = std::get_if<Err>(&msg)) {
                throw ServerError(err->code, err->reason);
            }
            protocol_error(std::format("expected DATA for {}", printable(entry.name)));
        }
        if (header->length <= data_header_len || header->length > data_header_len + max_data_len) {
            protocol_error(std::format("DATA frame of {} bytes", header->length));
        }
        std::array<std::byte, data_header_len> head{};
        if (!link.sock.recv_all(head)) {
            throw ConnectionClosed("connection closed inside a DATA frame");
        }
        ByteReader fields{head};
        const std::uint32_t file_id = fields.get_u32();
        const std::uint64_t offset = fields.get_u64();
        std::size_t left = header->length - data_header_len;
        if (file_id != want.file_id || offset != want.offset) {
            protocol_error(std::format("expected DATA for file {} at offset {}, got file {} at {}",
                                       want.file_id, want.offset, file_id, offset));
        }
        if (left > want.length) {
            protocol_error(std::format("more DATA than requested of {}", printable(entry.name)));
        }
        while (left > 0) {
            const std::size_t n = link.sock.recv_some(std::span{buf}.first(std::min(left, buf.size())));
            if (n == 0) {
                throw ConnectionClosed(std::format("connection closed {} bytes into a DATA frame",
                                                   header->length - data_header_len - left));
            }
            const auto piece = std::span{buf}.first(n);
            part.write_at(piece, want.offset);
            want.offset += n;
            want.length -= n;
            const std::uint32_t crc = crc32_update(chunk.crc, piece);
            {
                const std::lock_guard lock{mu_};
                chunk.crc = crc;
                chunk.got += n;
            }
            received += n;
            received_.fetch_add(n, std::memory_order_relaxed);
            left -= n;
            checkpoint();
        }
    }
}

// The connection that finishes a file's last chunk checks the whole file and
// renames it into place.
void Download::finish_chunk(Task task) {
    FileProgress& p = progress_[task.file];
    {
        const std::lock_guard lock{mu_};
        if (--p.left > 0) {
            return;
        }
    }
    const FileEntry& entry = files_[task.file];
    const fs::path part = temp_path(dir_, entry.name);
    std::uint32_t crc = 0;
    for (std::size_t i = 0; i < p.chunks.size(); ++i) {
        crc = crc32_combine(crc, p.chunks[i].crc, detail::chunk_length(entry.size, i));
    }
    if (crc != entry.crc) {
        std::error_code ec;
        fs::remove(part, ec);
        throw IntegrityError(std::format("{} is corrupt: CRC-32 {:08x}, expected {:08x}",
                                         printable(entry.name), crc, entry.crc));
    }
    File::open_write(part).truncate(entry.size);  // creates an empty file; cuts a longer stale one
    fs::rename(part, dir_ / entry.name);
    {
        const std::lock_guard lock{mu_};
        p.done = true;
        p.chunks.clear();
        ++done_;
    }
    cv_.notify_all();
    checkpoint();
}

// Waits for work and claims a batch of it: up to max_req_ranges chunks, fewer
// when that leaves something for the other connections. Empty when everything
// is done (send_ack is set for the one connection that should say so) or the
// download was aborted.
std::vector<Task> Download::claim(bool& send_ack) {
    std::unique_lock lock{mu_};
    cv_.wait(lock, [this] { return aborted_ || !todo_.empty() || done_ == files_.size(); });
    if (aborted_ || todo_.empty()) {
        send_ack = !aborted_ && !std::exchange(ack_claimed_, true);
        return {};
    }
    const std::size_t share = (todo_.size() + req_.connections - 1) / req_.connections;
    const auto n = static_cast<std::ptrdiff_t>(std::clamp<std::size_t>(share, 1, max_req_ranges));
    std::vector<Task> batch(todo_.begin(), todo_.begin() + n);
    todo_.erase(todo_.begin(), todo_.begin() + n);
    return batch;
}

// A lost connection hands its unfinished chunks back, to the front of the
// queue so they are picked up next.
void Download::give_back(std::vector<Task>& tasks) {
    if (tasks.empty()) {
        return;
    }
    {
        const std::lock_guard lock{mu_};
        todo_.insert(todo_.begin(), tasks.begin(), tasks.end());
    }
    tasks.clear();
    cv_.notify_all();
}

// Stops every connection: shuts their sockets so none stays blocked.
void Download::abort(std::exception_ptr error, bool session_lost) {
    {
        const std::lock_guard lock{mu_};
        if (error) {
            auto& destination = session_lost ? changed_ : fatal_;
            if (!destination) {
                destination = std::move(error);
            }
        }
        session_lost_ = session_lost_ || session_lost;
        aborted_ = true;
        for (Socket* sock : live_) {
            sock->shutdown();
        }
    }
    cv_.notify_all();
}

bool Download::is_aborted() {
    const std::lock_guard lock{mu_};
    return aborted_;
}

bool Download::all_done() {
    const std::lock_guard lock{mu_};
    return done_ == files_.size();
}

// Sleeps before a reconnect; wakes early if the download was aborted (returns
// false) or finished meanwhile (the caller then sees all_done()).
bool Download::sleep_unless_aborted(std::chrono::milliseconds wait) {
    std::unique_lock lock{mu_};
    cv_.wait_for(lock, wait, [this] { return aborted_ || done_ == files_.size(); });
    return !aborted_;
}

void Download::track(Socket* sock, bool live) {
    const std::lock_guard lock{mu_};
    if (live) {
        live_.push_back(sock);
        if (aborted_) {
            sock->shutdown();  // aborted while it was connecting
        }
    } else {
        std::erase(live_, sock);
    }
}

// After a lost session; files_ and progress_ stay for adopt() to reuse.
void Download::reset() {
    session_ = 0;
    live_.clear();
    aborted_ = false;
    session_lost_ = false;
    ack_claimed_ = false;
    last_error_ = nullptr;
    changed_ = nullptr;
}

}  // namespace

ServerError::ServerError(ErrCode c, const std::string& reason)
    : std::runtime_error{std::format("server refused: {}: {}", to_string(c), printable(reason))},
      code{c} {}

fs::path temp_path(const fs::path& dir, std::string_view name) {
    std::uint64_t hash = 0xcbf29ce484222325;  // FNV-1a
    for (const char c : name) {
        hash = (hash ^ static_cast<unsigned char>(c)) * 0x100000001b3;
    }
    return dir / std::format(".axon-{:016x}.part", hash);
}

FetchStats fetch(const FetchRequest& req) {
    if (!is_valid_topic(req.topic)) {
        throw std::invalid_argument(std::format("invalid topic name '{}'", printable(req.topic)));
    }
    if (req.connections == 0) {
        throw std::invalid_argument("connections must be at least 1");
    }
    Download download{req};
    return download.run();
}

std::vector<TopicInfo> list_topics(const std::string& host, std::uint16_t port,
                                   std::chrono::milliseconds timeout) {
    Socket sock = Socket::connect(host, port);
    sock.set_timeouts(timeout);
    MessageReader reader;
    send_message(sock, List{});
    Message reply = next(sock, reader);
    auto* topics = std::get_if<Topics>(&reply);
    if (topics == nullptr) {
        protocol_error("expected TOPS");
    }
    return std::move(topics->topics);
}

}  // namespace axon
