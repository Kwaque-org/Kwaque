#pragma once

#include <array>
#include <bit>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <stdexcept>
#include <string>
#include <string_view>

namespace kwaque::codec::testing::format_fixture {
// Small checked-in artifacts only. Large qualification keeps fragmented owners.
// `path` is from the workspace's root; a longer file than `maximum` is refused.
inline std::string read_file(std::string_view path, std::size_t maximum) {
    const auto* directory = std::getenv("TEST_SRCDIR");
    const auto* workspace = std::getenv("TEST_WORKSPACE");
    const auto root = directory && workspace
                        ? std::string{directory} + "/" + workspace + "/"
                        : std::string{};
    std::ifstream file{root + std::string{path}};
    if (!file) throw std::runtime_error("cannot open format fixture");
    std::string result;
    result.reserve(maximum);
    std::string token;
    while (file >> token) {
        if (token.size() % 2 != 0 || token.size() > 8192)
            throw std::runtime_error("invalid format fixture hex");
        for (std::size_t at = 0; at < token.size(); at += 2) {
            unsigned octet = 0;
            const auto parsed = std::from_chars(
              token.data() + at, token.data() + at + 2, octet, 16);
            if (
              parsed.ec != std::errc{} || parsed.ptr != token.data() + at + 2
              || result.size() == maximum)
                throw std::runtime_error("invalid format fixture extent");
            result.push_back(
              std::bit_cast<char>(static_cast<std::uint8_t>(octet)));
        }
    }
    if (!file.eof()) throw std::runtime_error("cannot read format fixture");
    return result;
}
inline std::string read(std::string_view name) {
    return read_file(
      "src/codec/tests/testdata/formats/" + std::string{name} + ".hex", 4096);
}

// A content digest fixture holds exactly the 16-byte digest value.
inline std::array<unsigned char, 16> digest(std::string_view name) {
    const auto wire = read(name);
    if (wire.size() != 16) throw std::runtime_error("invalid digest fixture");
    std::array<unsigned char, 16> result{};
    for (std::size_t i = 0; i < result.size(); ++i)
        result[i] = static_cast<unsigned char>(wire[i]);
    return result;
}
} // namespace kwaque::codec::testing::format_fixture
