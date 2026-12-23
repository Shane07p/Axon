#pragma once

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <span>
#include <vector>

#include "axon/protocol/messages.hpp"

namespace axon::detail {

// Files are fetched, and their progress is saved, in chunks of this size. The
// last chunk is shorter; an empty file has one empty chunk.
inline constexpr std::uint64_t chunk_size = 8 * 1024 * 1024;

constexpr std::uint64_t chunk_count(std::uint64_t file_size) {
    return file_size == 0 ? 1 : (file_size - 1) / chunk_size + 1;
}

constexpr std::uint64_t chunk_length(std::uint64_t file_size, std::uint64_t index) {
    return std::min(chunk_size, file_size - index * chunk_size);
}

struct Chunk {
    std::uint64_t got = 0;  // bytes received, from the start of the chunk
    std::uint32_t crc = 0;  // CRC-32 of those bytes
    bool operator==(const Chunk&) const = default;
};

struct Saved {
    proto::FileEntry entry{};
    bool done = false;            // checked and renamed into place
    std::vector<Chunk> chunks{};  // empty once done
    bool operator==(const Saved&) const = default;
};

// Missing, unreadable or malformed state means a fresh download.
std::vector<Saved> load_checkpoint(const std::filesystem::path& file);

// Replaces the old state atomically. Everything already written to that file
// system, the downloaded files included, is on disk before the new state is.
void save_checkpoint(const std::filesystem::path& file, std::span<const Saved> files);

}  // namespace axon::detail
