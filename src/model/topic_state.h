#pragma once

#include <cstdint>

namespace kwaque::model {

// A topic's life and a range's, whose values are the metadata's formats'. Each
// only goes forward, and from any state to its deletion.
enum class topic_state : std::uint8_t {
    active = 1,
    // Takes no append; its ranges are being sealed.
    sealing = 2,
    sealed = 3,
    // Its name is free, and its ranges are being removed.
    deleting = 4,
};

enum class range_state : std::uint8_t {
    active = 1,
    // Takes no segment after the one it has.
    sealing = 2,
    // Its end is fixed for good.
    sealed = 3,
    deleting = 4,
};

[[nodiscard]] constexpr bool is_valid(topic_state state) noexcept {
    return state >= topic_state::active && state <= topic_state::deleting;
}
[[nodiscard]] constexpr bool is_valid(range_state state) noexcept {
    return state >= range_state::active && state <= range_state::deleting;
}

} // namespace kwaque::model
