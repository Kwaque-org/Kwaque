#include "src/broker/identity_text.h"

#include <array>
#include <cstddef>

namespace kwaque::broker {

std::string
identity_text(std::span<const std::uint8_t, model::cluster_id::width> octets) {
    static constexpr std::string_view digits = "0123456789abcdef";
    std::string text;
    text.reserve(36);
    for (std::size_t index = 0; index < octets.size(); ++index) {
        if (index == 4 || index == 6 || index == 8 || index == 10) {
            text.push_back('-');
        }
        text.push_back(digits[octets[index] >> 4U]);
        text.push_back(digits[octets[index] & 0x0fU]);
    }
    return text;
}

std::optional<model::cluster_id> parse_cluster_id(std::string_view text) {
    if (text.size() != 36) {
        return std::nullopt;
    }
    std::array<std::uint8_t, model::cluster_id::width> octets{};
    std::size_t octet = 0;
    const auto nibble = [](char c) -> int {
        if (c >= '0' && c <= '9') {
            return c - '0';
        }
        if (c >= 'a' && c <= 'f') {
            return c - 'a' + 10;
        }
        if (c >= 'A' && c <= 'F') {
            return c - 'A' + 10;
        }
        return -1;
    };
    for (std::size_t index = 0; index < text.size();) {
        if (index == 8 || index == 13 || index == 18 || index == 23) {
            if (text[index] != '-') {
                return std::nullopt;
            }
            ++index;
            continue;
        }
        const int high = nibble(text[index]);
        const int low = nibble(text[index + 1]);
        if (high < 0 || low < 0) {
            return std::nullopt;
        }
        octets[octet++] = static_cast<std::uint8_t>((high << 4) | low);
        index += 2;
    }
    auto made = model::cluster_id::make(octets);
    if (!made) {
        return std::nullopt;
    }
    return *made;
}

} // namespace kwaque::broker
