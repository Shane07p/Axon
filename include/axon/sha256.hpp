#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>

namespace axon {

// Incremental SHA-256 (FIPS 180-4). Feed bytes in any number of pieces.
class Sha256 {
public:
    void update(std::span<const std::byte> data) noexcept;

    // Returns the digest without consuming the state, so more bytes may follow.
    [[nodiscard]] std::array<std::byte, 32> finish() const noexcept;

private:
    void block(std::span<const std::byte, 64> data) noexcept;

    std::array<std::uint32_t, 8> state_{
        0x6a09e667u, 0xbb67ae85u, 0x3c6ef372u, 0xa54ff53au,
        0x510e527fu, 0x9b05688cu, 0x1f83d9abu, 0x5be0cd19u};
    std::array<std::byte, 64> buffer_{};
    std::size_t used_ = 0;
    std::uint64_t bytes_ = 0;
};

}  // namespace axon
