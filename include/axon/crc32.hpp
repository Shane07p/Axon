#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>

namespace axon {

namespace detail {

constexpr std::array<std::uint32_t, 256> make_crc32_table() noexcept {
    std::array<std::uint32_t, 256> table{};
    for (std::uint32_t i = 0; i < 256; ++i) {
        std::uint32_t c = i;
        for (int k = 0; k < 8; ++k) {
            c = (c & 1) != 0 ? 0xEDB88320u ^ (c >> 1) : c >> 1;
        }
        table[i] = c;
    }
    return table;
}

inline constexpr auto crc32_table = make_crc32_table();  // built at compile time

}  // namespace detail

// CRC-32 (IEEE 802.3, the one zlib, gzip and PNG use). Start from 0 and feed
// the data in any number of pieces: crc = crc32_update(crc, piece).
[[nodiscard]] constexpr std::uint32_t crc32_update(std::uint32_t crc,
                                                   std::span<const std::byte> data) noexcept {
    crc = ~crc;
    for (const std::byte b : data) {
        crc = detail::crc32_table[(crc ^ std::to_integer<std::uint32_t>(b)) & 0xFFu] ^ (crc >> 8);
    }
    return ~crc;
}

namespace detail {

// The product of two polynomials over GF(2), modulo the CRC-32 polynomial.
// Bits are reflected as in the CRC: the top bit is the coefficient of x^0.
constexpr std::uint32_t crc32_multiply(std::uint32_t a, std::uint32_t b) noexcept {
    std::uint32_t product = 0;
    for (std::uint32_t bit = 1u << 31; bit != 0; bit >>= 1) {
        if ((a & bit) != 0) {
            product ^= b;
        }
        b = (b & 1) != 0 ? 0xEDB88320u ^ (b >> 1) : b >> 1;  // b *= x
    }
    return product;
}

}  // namespace detail

// The CRC-32 of A followed by B, given crc(A), crc(B) and the length of B in
// bytes, so that parts of a file can be checksummed in any order.
[[nodiscard]] constexpr std::uint32_t crc32_combine(std::uint32_t crc_a, std::uint32_t crc_b,
                                                    std::uint64_t length_b) noexcept {
    // Appending length_b bytes multiplies crc(A) by x^(8 * length_b), computed
    // here by repeated squaring.
    std::uint32_t shift = 1u << 31;   // x^0
    std::uint32_t square = 1u << 23;  // x^8
    for (; length_b != 0; length_b >>= 1) {
        if ((length_b & 1) != 0) {
            shift = detail::crc32_multiply(shift, square);
        }
        square = detail::crc32_multiply(square, square);
    }
    return detail::crc32_multiply(crc_a, shift) ^ crc_b;
}

}  // namespace axon
