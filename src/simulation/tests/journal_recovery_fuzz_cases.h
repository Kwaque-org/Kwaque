#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace kwaque::simulation::testing {

inline constexpr std::size_t journal_recovery_fuzz_max_input = 8 * 32;

// What is done to one place of one of a journal's files before a start reads
// them.
enum class journal_edit : std::uint8_t {
    none,
    // A bit.
    flip,
    // A run of bytes.
    zeros,
    junk,
    // A sector of a write that never came.
    torn,
    // What lies at the same place of another file, or at another of this one.
    foreign,
    moved,
    // A field of a record changed and its sums made again, so that only what it
    // says can tell.
    forged,
    cut,
    removed
};
inline constexpr std::uint8_t journal_edit_count = 10;

// The eight bytes of one edit: the file, what is done, where (in 64-byte steps,
// low then high), how long a run or which bit, a value, and two that say where
// else.
struct journal_edit_control final {
    std::uint8_t file{0}, edit{0}, low{0}, high{0};
    std::uint8_t length{0}, value{0}, other_low{0}, other_high{0};
};

struct journal_recovery_seen final {
    // Edits that changed a byte, whether one of them changed more than one
    // block, and whether one was forged.
    std::size_t changed{0};
    bool wide{false}, forged{false};
    // One of them changed something that every start needs: a file's header,
    // what is certified of the head, or a record that holds an entry of a log.
    bool vital{false};
    // The start's read changed the device.
    bool wrote{false};
    bool sound{false};
    // A group as the journal never held it, or that is gone or ends before what
    // it was told is durable for good.
    bool invented{false}, shorter{false};
    // A sound journal was repaired and gone on in, and the next start found it
    // sound with the same logs.
    bool went_on{false};
};
// Nothing when what is declared holds; else one word for the rule that broke.
//  - `baseline`: an untouched journal is sound, and whole.
//  - `wrote`: a read changes nothing.
//  - `invented`: no group is there or is as it never was, unless a record was
//    forged.
//  - `refused`: with one block damaged that no start needs, a journal is sound.
//  - `dropped`: with one block damaged, a sound journal has every entry that a
//    later write vouches for. More may take that write too.
//  - `stuck`: what one start serves the next one serves.
[[nodiscard]] std::string_view
journal_recovery_verdict(const journal_recovery_seen&) noexcept;

struct journal_recovery_result final {
    std::string word;
    std::string about;
    journal_recovery_seen seen;
};
// On a Seastar thread.
[[nodiscard]] journal_recovery_result
  exercise_journal_recovery(std::span<const journal_edit_control>);

[[nodiscard]] std::vector<journal_edit_control>
journal_edits_of(std::span<const std::uint8_t> input);

// The fuzz entry's body: edits of eight bytes each. Ends the process on a rule
// that broke.
void fuzz_journal_recovery(std::span<const std::uint8_t> input);

} // namespace kwaque::simulation::testing
