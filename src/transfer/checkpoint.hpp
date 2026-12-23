#pragma once

#include <cstdint>
#include <filesystem>
#include <span>
#include <vector>

#include "axon/protocol/messages.hpp"

namespace axon::detail {

struct Saved {
    proto::FileEntry entry{};
    std::uint64_t have = 0;
    std::uint32_t have_crc = 0;
    bool operator==(const Saved&) const = default;
};

// Missing, unreadable or malformed state means a fresh download.
std::vector<Saved> load_checkpoint(const std::filesystem::path& file);

// Replaces the old state atomically. Everything already written to that file
// system, the downloaded files included, is on disk before the new state is.
void save_checkpoint(const std::filesystem::path& file, std::span<const Saved> files);

}  // namespace axon::detail
