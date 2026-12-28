#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>

namespace kwaque::simulation::testing {

// Eight bytes of header and sixty-four calls of three.
inline constexpr std::size_t journal_stage_max_input = 8 + 3 * 64;

struct journal_stage_report final {
    // `holds`, or the first thing that does not: `lost` (a start serves a group
    // without a command that was answered, or as no order of its commands
    // leaves it), `names` (a file beside the journal that no marker names),
    // `room` (a journal at rest that still needs something given back),
    // `refused` (a start or a command that must be taken), `failed` (the
    // journal ended with its device sound), `hang` or `threw`.
    std::string word{"holds"};
    std::string about;
    std::uint64_t lives{0}, answered{0}, carried{0}, snapshots{0}, refused{0},
      files_begun{0}, damage_refused{0};

    [[nodiscard]] bool holds() const noexcept { return word == "holds"; }
};

// Runs what the bytes say against a shard's journal with everything over it, on
// a device of its own: commands of several groups, a device that fills and
// empties, snapshots that are held, restarts and crashes. Every byte string is
// a run. Each start's groups are compared with the commands that they were
// given, in the order that they were. Called on a Seastar thread.
[[nodiscard]] journal_stage_report
run_journal_stage(std::span<const std::uint8_t> bytes);

} // namespace kwaque::simulation::testing
