#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>

namespace kwaque::raft::testing {
inline constexpr std::size_t metadata_journal_fuzz_max_input = 16384;

// What is done to one checked-in record or page before it is decoded where the
// fixtures say it lies. Whatever is sealed has its two checksums made again.
enum class journal_mutation : std::uint8_t {
    none,
    truncated,
    // One bit flipped and nothing made again.
    flipped,
    flipped_sealed,
    // Bytes of the script written over the record, three a byte (where, low
    // then high, and what), sealed.
    edited,
    // The script itself in the record's place, sealed when the first bit of
    // flags asks.
    raw,
};
inline constexpr std::uint8_t journal_mutation_count = 6;

// The eight bytes that begin a script: the fixture by its place in the table,
// the layout the decoder is fed, flags, the mutation, where (low then high),
// which bit, and one spare.
struct journal_case_control final {
    std::uint8_t fixture{0}, layout{0}, flags{0}, mutation{0};
    std::uint8_t low{0}, high{0}, bit{0}, spare{0};
};
inline constexpr std::size_t journal_case_control_bytes = 8;

// The names of the fixtures the control counts.
[[nodiscard]] std::span<const std::string_view> journal_case_fixtures();

// Nothing, when it holds; else one word for the rule that broke. Runs on a
// reactor thread.
[[nodiscard]] std::string_view
check_journal_case(journal_case_control, std::span<const std::uint8_t> script);

// The fuzz entry's body: the control, then the script. Ends the process on a
// rule that broke.
void exercise_journal_case(std::span<const std::uint8_t>);
} // namespace kwaque::raft::testing
