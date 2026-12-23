#pragma once

#include <cstddef>
#include <filesystem>
#include <string>
#include <vector>

#include "axon/protocol/messages.hpp"
#include "axon/storage/file.hpp"

namespace axon {

struct Topic {
    std::string name{};
    std::filesystem::path dir{};
    std::vector<proto::FileEntry> files{};  // sorted by name; a file's id is its index
    std::vector<FileStamp> stamps{};        // of the same files when they were hashed; never sent

    [[nodiscard]] std::filesystem::path file_path(std::size_t id) const {
        return dir / files.at(id).name;
    }
};

// Scans one topic. A file with the same name and stamp as in `previous` keeps
// its hashes instead of being read again. Throws if the folder cannot be listed
// or a file changes while it is read, so the result always describes real files.
[[nodiscard]] Topic scan_topic(const std::filesystem::path& dir, std::vector<std::string>& warnings,
                               const Topic* previous = nullptr);

// The topics under a root folder, scanned once: every sub-folder is a topic
// and every regular file directly inside it is one of its files. Symlinks,
// nested folders, unreadable files and names the protocol cannot carry are
// skipped and reported in warnings(); so is a topic with a file that is being
// written during the scan.
class Dataset {
public:
    // Throws std::filesystem::filesystem_error if `root` cannot be listed.
    [[nodiscard]] static Dataset scan(const std::filesystem::path& root);

    [[nodiscard]] const std::vector<Topic>& topics() const noexcept { return topics_; }
    [[nodiscard]] const std::vector<std::string>& warnings() const noexcept { return warnings_; }

private:
    std::vector<Topic> topics_;  // sorted by name
    std::vector<std::string> warnings_;
};

}  // namespace axon
