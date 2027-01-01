#pragma once

#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/codec/wire.h"
#include "src/model/topic_policy.h"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace kwaque::metadata::detail {

// A text states its length and ends on eight bytes.
[[nodiscard]] constexpr std::size_t text_bytes(std::size_t length) noexcept {
    return (sizeof(std::uint16_t) + length + 7) / 8 * 8;
}
inline void
write_text(codec::wire_writer& out, std::string_view text) noexcept {
    out.number(static_cast<std::uint16_t>(text.size()))
      .text(text)
      .zeros(text_bytes(text.size()) - sizeof(std::uint16_t) - text.size());
}
// The text that begins where the reader is, with `end` the end of what it
// reads; nothing for one that is longer than `most` or goes past that.
[[nodiscard]] inline std::optional<std::string_view>
read_text(codec::wire_reader& in, std::size_t end, std::size_t most) noexcept {
    constexpr auto stated = sizeof(std::uint16_t);
    if (in.size() + stated > end) {
        in.require(false, 0);
        return std::nullopt;
    }
    const std::size_t left = end - in.size();
    const std::size_t length = in.number<std::uint16_t>();
    if (length > most || text_bytes(length) > left) {
        in.require(false, stated);
        return std::nullopt;
    }
    const auto text = in.text(length);
    in.zeros(text_bytes(length) - stated - length);
    return text;
}

// What a string of so many bytes takes beside itself, charged: a short one lies
// within it, and a longer one has an end.
[[nodiscard]] constexpr byte_count text_charge(std::size_t length) noexcept {
    return length + 1 < sizeof(std::string)
             ? byte_count{}
             : bytes::charge(byte_count{length + 1});
}

inline constexpr std::size_t policy_bytes = 64;
void write_policy(codec::wire_writer& out, const model::topic_policy&) noexcept;
// Nothing for values that make no policy.
[[nodiscard]] std::optional<model::topic_policy>
read_policy(codec::wire_reader& in) noexcept;

} // namespace kwaque::metadata::detail
