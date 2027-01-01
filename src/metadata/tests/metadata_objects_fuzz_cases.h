#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>

namespace kwaque::metadata::testing {
inline constexpr std::size_t metadata_objects_fuzz_max_input = 16384;

// What the bytes behind an input's first are.
enum class fuzzed : std::uint8_t {
    command,
    topic,
    topic_range,
    range,
    // The pages of a snapshot behind the group's own: of each its class, how
    // many objects it states and its length (low then high), and its bytes.
    snapshot,
    group_state,
    closed_segment,
    manifest_run,
    producer,
};
inline constexpr std::uint8_t fuzzed_count = 9;

// Nothing, when it holds; else one word for the rule that broke. Runs on a
// reactor thread.
[[nodiscard]] std::string_view
check_objects_case(std::span<const std::uint8_t> input);
// Ends the process on a rule that broke.
void exercise_objects_case(std::span<const std::uint8_t> input);
} // namespace kwaque::metadata::testing
