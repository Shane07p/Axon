#include "axon/storage/dataset.hpp"

#include <algorithm>
#include <cstdint>
#include <span>
#include <stdexcept>
#include <system_error>
#include <utility>

#include "axon/crc32.hpp"
#include "axon/sha256.hpp"
#include "axon/storage/file.hpp"

namespace axon {
namespace {

namespace fs = std::filesystem;

constexpr std::size_t read_chunk = 64 * 1024;

// Reads the file once for both hashes, checking that nobody writes to it
// meanwhile; takes them from `previous` if the file has not changed since.
std::pair<proto::FileEntry, FileStamp> measure(const fs::path& path, std::string name,
                                               const Topic* previous, std::vector<std::byte>& buf) {
    const File f = File::open_read(path);
    const FileStamp stamp = f.stamp();
    if (previous != nullptr) {
        const auto& files = previous->files;
        const auto it = std::ranges::lower_bound(files, name, {}, &proto::FileEntry::name);
        if (it != files.end() && it->name == name &&
            previous->stamps.at(static_cast<std::size_t>(it - files.begin())) == stamp) {
            return {*it, stamp};
        }
    }
    proto::FileEntry e{.name = std::move(name)};
    Sha256 hash;
    for (;;) {
        const std::size_t n = f.read_at(buf, e.size);
        if (f.stamp() != stamp) {
            throw std::runtime_error("file changed while scanning " + path.string());
        }
        e.crc = crc32_update(e.crc, std::span{buf}.first(n));
        hash.update(std::span{buf}.first(n));
        e.size += n;
        if (n < buf.size()) {
            e.sha256 = hash.finish();
            return {std::move(e), stamp};
        }
    }
}

}  // namespace

Topic scan_topic(const fs::path& dir, std::vector<std::string>& warnings, const Topic* previous) {
    if (!fs::is_directory(fs::symlink_status(dir))) {
        throw fs::filesystem_error("not a topic directory", dir,
                                   std::make_error_code(std::errc::not_a_directory));
    }
    Topic t{.name = dir.filename().string(), .dir = dir};
    std::vector<std::byte> buf(read_chunk);
    std::vector<std::pair<proto::FileEntry, FileStamp>> files;
    std::error_code list_ec;
    for (fs::directory_iterator it{dir, list_ec}, end; !list_ec && it != end;
         it.increment(list_ec)) {
        const std::string file = it->path().filename().string();
        const std::string where = "skipped " + t.name + "/" + file + ": ";
        std::error_code ec;
        const fs::file_status st = it->symlink_status(ec);
        if (fs::is_symlink(st)) {
            warnings.push_back(where + "symlinks are not followed");
        } else if (fs::is_directory(st)) {
            warnings.push_back(where + "nested folders are not transferred");
        } else if (!fs::is_regular_file(st)) {
            warnings.push_back(where + "not a regular file");
        } else if (!proto::is_valid_filename(file)) {
            warnings.push_back(where + "name cannot be sent");
        } else {
            try {
                files.push_back(measure(it->path(), file, previous, buf));
            } catch (const std::system_error& e) {
                warnings.push_back(where + e.what());
            }
        }
    }
    if (list_ec) {
        throw fs::filesystem_error("cannot list topic", dir, list_ec);
    }
    std::ranges::sort(files, [](const auto& a, const auto& b) { return a.first.name < b.first.name; });
    for (auto& [entry, stamp] : files) {
        t.files.push_back(std::move(entry));
        t.stamps.push_back(stamp);
    }
    return t;
}

Dataset Dataset::scan(const fs::path& root) {
    std::error_code open_ec;
    fs::directory_iterator topics{root, open_ec};
    if (open_ec) {
        throw fs::filesystem_error("cannot open dataset folder", root, open_ec);
    }
    Dataset d;
    for (const fs::directory_entry& entry : topics) {
        const std::string name = entry.path().filename().string();
        std::error_code ec;
        const fs::file_status st = entry.symlink_status(ec);
        if (fs::is_symlink(st)) {
            d.warnings_.push_back("skipped " + name + ": symlinks are not followed");
        } else if (!fs::is_directory(st)) {
            d.warnings_.push_back("skipped " + name + ": not a topic folder");
        } else if (!proto::is_valid_topic(name)) {
            d.warnings_.push_back("skipped topic '" + name + "': name cannot be requested");
        } else {
            try {
                d.topics_.push_back(scan_topic(entry.path(), d.warnings_));
            } catch (const fs::filesystem_error& e) {
                d.warnings_.push_back("skipped topic " + name + ": cannot list it: " +
                                      e.code().message());
            } catch (const std::runtime_error& e) {
                d.warnings_.push_back("skipped topic " + name + ": " + e.what());
            }
        }
    }
    std::ranges::sort(d.topics_, {}, &Topic::name);
    return d;
}

}  // namespace axon
