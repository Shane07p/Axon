#pragma once

#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

#include <gtest/gtest.h>

#include "axon/crc32.hpp"
#include "axon/protocol/messages.hpp"
#include "axon/sha256.hpp"

namespace axon::test {

inline proto::FileEntry file_entry(std::string name, std::string_view content) {
    const auto data = std::as_bytes(std::span{content.data(), content.size()});
    Sha256 hash;
    hash.update(data);
    return {std::move(name), content.size(), crc32_update(0, data), hash.finish()};
}

inline std::size_t open_fd_count() {
    const std::filesystem::directory_iterator it{"/proc/self/fd"};
    return static_cast<std::size_t>(std::distance(begin(it), end(it)));
}

// Fails the test if it ends with a different number of open file descriptors
// than it started with.
class NoFdLeak : public ::testing::Test {
protected:
    void SetUp() override { fds_before_ = open_fd_count(); }
    void TearDown() override {
        EXPECT_EQ(open_fd_count(), fds_before_) << "file descriptor leak";
    }

private:
    std::size_t fds_before_ = 0;
};

// NoFdLeak plus a fresh, empty temporary directory `dir_` per test.
class TempDirTest : public NoFdLeak {
protected:
    void SetUp() override {
        NoFdLeak::SetUp();
        std::string tmpl = (std::filesystem::temp_directory_path() / "axon-test-XXXXXX").string();
        ASSERT_NE(::mkdtemp(tmpl.data()), nullptr);
        dir_ = tmpl;
    }
    void TearDown() override {
        if (!dir_.empty()) {
            std::error_code ec;
            std::filesystem::remove_all(dir_, ec);
        }
        NoFdLeak::TearDown();
    }

    std::filesystem::path dir_;
};

inline void write_file(const std::filesystem::path& path, std::string_view content) {
    std::filesystem::create_directories(path.parent_path());
    std::ofstream{path, std::ios::binary}.write(content.data(),
                                                static_cast<std::streamsize>(content.size()));
}

inline void rewrite_file(const std::filesystem::path& path, std::string_view content) {
    const auto before = std::filesystem::last_write_time(path);
    write_file(path, content);
    // Give rapid edits distinct timestamps even on a filesystem with a coarse clock.
    std::filesystem::last_write_time(path, before + std::chrono::seconds{1});
}

}  // namespace axon::test
