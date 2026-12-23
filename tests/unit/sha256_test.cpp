#include <array>
#include <cstddef>
#include <span>
#include <string>
#include <string_view>

#include <gtest/gtest.h>

#include "axon/sha256.hpp"

namespace {

std::span<const std::byte> bytes(std::string_view s) {
    return std::as_bytes(std::span{s.data(), s.size()});
}

std::string hex(std::span<const std::byte> digest) {
    constexpr std::string_view digits = "0123456789abcdef";
    std::string out;
    for (const std::byte b : digest) {
        const auto u = std::to_integer<unsigned>(b);
        out += digits[u >> 4];
        out += digits[u & 15];
    }
    return out;
}

std::array<std::byte, 130> patterned() {
    std::array<std::byte, 130> input{};
    for (std::size_t i = 0; i < input.size(); ++i) {
        input[i] = static_cast<std::byte>((i * 37 + 11) % 256);
    }
    return input;
}

TEST(Sha256, StandardVectors) {
    // FIPS example messages and NIST's NSRL test data:
    // https://www.nist.gov/itl/ai/ai-standards-and-guidelines-group/nsrl-test-data
    struct Vector { std::string_view message; std::string_view digest; };
    constexpr std::array vectors{
        Vector{"", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"},
        Vector{"abc", "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"},
        Vector{"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq",
               "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"},
        Vector{"abcdefghbcdefghicdefghijdefghijkefghijklfghijklmghijklmnhijklmno"
               "ijklmnopjklmnopqklmnopqrlmnopqrsmnopqrstnopqrstu",
               "cf5b16a778af8380036ce59e7b0492370b249b11e8f07a51afac45037afee9d1"}};
    for (const auto& v : vectors) {
        axon::Sha256 hash;
        hash.update(bytes(v.message));
        EXPECT_EQ(hex(hash.finish()), v.digest) << v.message;
    }
}

TEST(Sha256, MillionAs) {
    axon::Sha256 hash;
    const std::string piece(1000, 'a');
    for (int i = 0; i < 1000; ++i) {
        hash.update(bytes(piece));
    }
    EXPECT_EQ(hex(hash.finish()), "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0");
}

TEST(Sha256, EverySplitAcrossBlockAndPaddingBoundaries) {
    const auto input = patterned();
    for (std::size_t length = 0; length <= input.size(); ++length) {
        const auto data = std::span{input}.first(length);
        axon::Sha256 whole;
        whole.update(data);
        const auto expected = whole.finish();
        for (std::size_t cut = 0; cut <= length; ++cut) {
            axon::Sha256 split;
            split.update(data.first(cut));
            split.update({});
            split.update(data.subspan(cut));
            EXPECT_EQ(split.finish(), expected) << "length " << length << ", split " << cut;
        }
    }
}

TEST(Sha256, BinaryPaddingEdgesHaveKnownDigests) {
    // Independent SHA-256 digests from Python hashlib, not our one-shot path.
    struct Vector { std::size_t length; std::string_view digest; };
    constexpr std::array vectors{
        Vector{55, "2900465fcb533e05a158fd2b3be0e5e3b03740d83060aa3580e0d98a96bf2384"},
        Vector{56, "31454ff48ef36af2f08fd511bdc37d9d5855ac23e992e5ff5445cb6b7674a674"},
        Vector{63, "5f6401b96532c36de4e65beec0409b69b1d181864c8009b7a04f43e5d56350d1"},
        Vector{64, "94eb5de4943613fd048dc93393ab06877405faa39c11f53e9386083339833e7e"},
        Vector{65, "fc518669b6eb4b4dd91827ecacef86689c725bd5bab888fd3b26dbb196eec954"},
        Vector{119, "b0dc41b1a384e2f1203f0351b38fbeaafceef577ce1191d5bfc25da39f721eae"},
        Vector{120, "5df24dd802ac26132ce608dcb5f09841eef039ee0f152acf98d26d17fe4e88e6"},
        Vector{127, "0fe729ff19257bd6fec853acc2ea355f6b34b58e6c0f684c3e188fcdfcd9baae"},
        Vector{128, "0aedd4856f8eba0963627336ad5144a9a7dbe12498e6066f0165fc97d8ddee4c"},
        Vector{130, "d35b74124cb85cfac62bfeaf3a9771efab3e0ef88fc43702c35a6efe09467cc1"}};
    const auto input = patterned();
    for (const auto& v : vectors) {
        axon::Sha256 hash;
        hash.update(std::span{input}.first(v.length));
        EXPECT_EQ(hex(hash.finish()), v.digest) << "length " << v.length;
    }
}

TEST(Sha256, FinishPreservesTheStateForFurtherUpdates) {
    axon::Sha256 hash;
    hash.update(bytes("abc"));
    const auto digest = hash.finish();
    EXPECT_EQ(hash.finish(), digest);
    hash.update(bytes("def"));
    EXPECT_EQ(hex(hash.finish()), "bef57ec7f53a6d40beb640a780a639c83bc29ac8a9816f1fc6c5c6dcd93c4721");
}

}  // namespace
