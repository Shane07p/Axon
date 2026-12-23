#include "transfer/checkpoint.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <system_error>
#include <unordered_set>

#include "axon/crc32.hpp"
#include "axon/protocol/bytes.hpp"
#include "axon/storage/file.hpp"
#include "sys_error.hpp"

namespace axon::detail {
namespace fs = std::filesystem;

namespace {

constexpr std::uint16_t format_version = 3;  // also change it if chunk_size changes

// A finished file with a one-byte name: name (2 + 1), size (8), CRC-32 (4),
// SHA-256 (32), done (1).
constexpr std::size_t min_record = 2 + 1 + 8 + 4 + 32 + 1;

}  // namespace

std::vector<Saved> load_checkpoint(const fs::path& file) {
    try {
        const File in = File::open_read(file);
        const auto size = in.size();
        // Bound allocation before reading an untrusted local file.
        if (size < 14 || size > 64 * 1024 * 1024) {
            return {};
        }
        std::vector<std::byte> buf(static_cast<std::size_t>(size));
        if (in.read_at(buf, 0) != buf.size()) {
            return {};
        }
        const auto body = std::span{buf}.first(buf.size() - 4);
        if (crc32_update(0, body) != load_be<std::uint32_t>(std::span{buf}.last<4>())) {
            return {};
        }
        ByteReader r{body};
        if (r.get_u32() != proto::tag("AXST") || r.get_u16() != format_version) {
            return {};
        }
        const auto count = r.get_u32();
        if (count > r.remaining() / min_record) {
            return {};
        }
        std::vector<Saved> saved;
        saved.reserve(count);
        std::unordered_set<std::string_view> seen;
        for (std::uint32_t i = 0; i < count; ++i) {
            const auto name = r.get_str();
            if (!proto::is_valid_filename(name) || !seen.insert(name).second) {
                return {};
            }
            Saved& s = saved.emplace_back();
            s.entry = {std::string{name}, r.get_u64(), r.get_u32()};
            std::ranges::copy(r.get_bytes(s.entry.sha256.size()), s.entry.sha256.begin());
            s.done = r.get_u8() != 0;
            const std::uint64_t chunks = s.done ? 0 : chunk_count(s.entry.size);
            for (std::uint64_t c = 0; c < chunks; ++c) {  // too many simply run out of input
                s.chunks.push_back({r.get_u64(), r.get_u32()});
                if (s.chunks.back().got > chunk_length(s.entry.size, c)) {
                    return {};
                }
            }
        }
        r.expect_end();
        return saved;
    } catch (const DecodeError&) {
        return {};
    } catch (const std::system_error&) {
        return {};
    }
}

void save_checkpoint(const fs::path& file, std::span<const Saved> files) {
    ByteWriter w;
    w.put_u32(proto::tag("AXST"));
    w.put_u16(format_version);
    w.put_u32(static_cast<std::uint32_t>(files.size()));
    for (const Saved& s : files) {
        w.put_str(s.entry.name);
        w.put_u64(s.entry.size);
        w.put_u32(s.entry.crc);
        w.put_bytes(s.entry.sha256);
        w.put_u8(static_cast<std::uint8_t>(s.done));
        for (const Chunk& chunk : s.chunks) {  // their number follows from the file size
            w.put_u64(chunk.got);
            w.put_u32(chunk.crc);
        }
    }
    w.put_u32(crc32_update(0, w.view()));
    const fs::path tmp = file.string() + ".tmp";
    const fs::path parent = file.has_parent_path() ? file.parent_path() : fs::path{"."};
    try {
        const Fd dir{::open(parent.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC)};
        if (!dir) {
            throw_errno("open", parent.native());
        }
        File out = File::open_write(tmp);
        out.truncate(0);
        out.write_at(w.view(), 0);
        // One flush for the state and every file it describes. Flushing each
        // file as it finishes made many small files over ten times slower.
        if (::syncfs(dir.get()) != 0) {
            throw_errno("syncfs", parent.native());
        }
        fs::rename(tmp, file);
        while (::fsync(dir.get()) != 0) {
            if (errno != EINTR) {
                throw_errno("fsync", parent.native());
            }
        }
    } catch (...) {
        std::error_code ec;
        fs::remove(tmp, ec);
        throw;
    }
}

}  // namespace axon::detail
