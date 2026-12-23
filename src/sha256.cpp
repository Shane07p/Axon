#include "axon/sha256.hpp"

#include <algorithm>
#include <bit>

#include "axon/protocol/bytes.hpp"

namespace axon {
namespace {

// FIPS 180-4, section 4.2.2: the SHA-256 round constants.
constexpr std::array<std::uint32_t, 64> constants{
    0x428a2f98u, 0x71374491u, 0xb5c0fbcfu, 0xe9b5dba5u, 0x3956c25bu, 0x59f111f1u, 0x923f82a4u, 0xab1c5ed5u,
    0xd807aa98u, 0x12835b01u, 0x243185beu, 0x550c7dc3u, 0x72be5d74u, 0x80deb1feu, 0x9bdc06a7u, 0xc19bf174u,
    0xe49b69c1u, 0xefbe4786u, 0x0fc19dc6u, 0x240ca1ccu, 0x2de92c6fu, 0x4a7484aau, 0x5cb0a9dcu, 0x76f988dau,
    0x983e5152u, 0xa831c66du, 0xb00327c8u, 0xbf597fc7u, 0xc6e00bf3u, 0xd5a79147u, 0x06ca6351u, 0x14292967u,
    0x27b70a85u, 0x2e1b2138u, 0x4d2c6dfcu, 0x53380d13u, 0x650a7354u, 0x766a0abbu, 0x81c2c92eu, 0x92722c85u,
    0xa2bfe8a1u, 0xa81a664bu, 0xc24b8b70u, 0xc76c51a3u, 0xd192e819u, 0xd6990624u, 0xf40e3585u, 0x106aa070u,
    0x19a4c116u, 0x1e376c08u, 0x2748774cu, 0x34b0bcb5u, 0x391c0cb3u, 0x4ed8aa4au, 0x5b9cca4fu, 0x682e6ff3u,
    0x748f82eeu, 0x78a5636fu, 0x84c87814u, 0x8cc70208u, 0x90befffau, 0xa4506cebu, 0xbef9a3f7u, 0xc67178f2u};

}  // namespace

void Sha256::block(std::span<const std::byte, 64> data) noexcept {
    std::array<std::uint32_t, 64> w{};
    for (std::size_t i = 0; i < 16; ++i) {
        w[i] = load_be<std::uint32_t>(data.subspan(i * 4).first<4>());
    }
    for (std::size_t i = 16; i < w.size(); ++i) {
        const auto x = w[i - 15];
        const auto y = w[i - 2];
        const auto s0 = std::rotr(x, 7) ^ std::rotr(x, 18) ^ (x >> 3);
        const auto s1 = std::rotr(y, 17) ^ std::rotr(y, 19) ^ (y >> 10);
        w[i] = w[i - 16] + s0 + w[i - 7] + s1;
    }
    auto [a, b, c, d, e, f, g, h] = state_;
    for (std::size_t i = 0; i < w.size(); ++i) {
        const auto s1 = std::rotr(e, 6) ^ std::rotr(e, 11) ^ std::rotr(e, 25);
        const auto choose = (e & f) ^ (~e & g);
        const auto t1 = h + s1 + choose + constants[i] + w[i];
        const auto s0 = std::rotr(a, 2) ^ std::rotr(a, 13) ^ std::rotr(a, 22);
        const auto majority = (a & b) ^ (a & c) ^ (b & c);
        const auto t2 = s0 + majority;
        h = g;
        g = f;
        f = e;
        e = d + t1;
        d = c;
        c = b;
        b = a;
        a = t1 + t2;
    }
    const std::array words{a, b, c, d, e, f, g, h};
    for (std::size_t i = 0; i < state_.size(); ++i) {
        state_[i] += words[i];
    }
}

void Sha256::update(std::span<const std::byte> data) noexcept {
    bytes_ += static_cast<std::uint64_t>(data.size());
    if (used_ != 0) {
        const auto n = std::min(data.size(), buffer_.size() - used_);
        std::ranges::copy(data.first(n), buffer_.begin() + static_cast<std::ptrdiff_t>(used_));
        used_ += n;
        data = data.subspan(n);
        if (used_ < buffer_.size()) {
            return;
        }
        block(buffer_);
        used_ = 0;
    }
    while (data.size() >= buffer_.size()) {
        block(data.first<64>());
        data = data.subspan(64);
    }
    std::ranges::copy(data, buffer_.begin());
    used_ = data.size();
}

std::array<std::byte, 32> Sha256::finish() const noexcept {
    Sha256 hash = *this;
    hash.buffer_[hash.used_++] = std::byte{0x80};
    // The length occupies the last eight bytes; padding may need another block.
    if (hash.used_ > 56) {
        std::fill(hash.buffer_.begin() + static_cast<std::ptrdiff_t>(hash.used_),
                  hash.buffer_.end(), std::byte{0});
        hash.block(hash.buffer_);
        hash.used_ = 0;
    }
    std::fill(hash.buffer_.begin() + static_cast<std::ptrdiff_t>(hash.used_),
              hash.buffer_.begin() + 56, std::byte{0});
    store_be(std::span{hash.buffer_}.last<8>(), bytes_ * 8);
    hash.block(hash.buffer_);
    std::array<std::byte, 32> out{};
    for (std::size_t i = 0; i < hash.state_.size(); ++i) {
        store_be(std::span{out}.subspan(i * 4).first<4>(), hash.state_[i]);
    }
    return out;
}

}  // namespace axon
