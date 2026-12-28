#pragma once

#include "src/raft/tests/journal_history.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace kwaque::simulation::testing {

// A header and forty-eight calls: what a run finishes well inside an input's
// time.
inline constexpr std::size_t journal_history_fuzz_max_input = 8 + 4 * 48;

inline constexpr std::size_t journal_cut_lives = 2;
// A write of one of the journal's files: the file as the device knows it, and
// which write of it, counted from its making.
struct journal_file_write final {
    std::uint64_t object{0}, nth{0};
};
// Where a run is cut: in each life, the power goes once the device has taken
// this many writes and flushes, counted from the life's first. A life begins
// with its start, the first one with the history.
struct journal_cuts final {
    std::array<std::optional<std::uint64_t>, journal_cut_lives> at{};
    // The allocation that fails, of those made in the journal's calls and in
    // the device's events. A build that injects none fails none.
    std::optional<std::uint64_t> allocation{};
    // The first cut takes the process and not the power: what was being written
    // is there to be read, and is not durable.
    bool dead{false};
    // The power goes again as soon as the start after the first cut serves.
    // Everything it found was durable by then.
    bool again{false};
    // The block damaged before the last of those starts, of those that hold
    // something, in place of what the history says. The ones that tell of
    // a whole file come first.
    std::optional<std::uint64_t> struck{};
    // The write that fails, as the history's header says: one of a run's
    // `writes`, which `listing` asks for.
    std::optional<journal_file_write> failing{};
    bool listing{false};
};
struct journal_history_report final {
    // `holds`, or the first thing that does not: `lost` (what a start found is
    // not what was answered, or is no state the groups ever had), `differs`
    // (the journal and its model), `refused` (a call or a start that must be
    // taken), `room` (what a compaction left is not given back), `threw`,
    // `hang` or `exhausted`.
    std::string word{"holds"};
    std::string about;
    std::uint32_t lives{0};
    std::uint64_t batches{0}, files_begun{0}, damage_refused{0};
    // The lives that a failure of the device ended, and the crashes that found
    // a write on its way.
    std::uint32_t failures{0}, torn{0};
    // Of the first lives, the writes and flushes the device took, and whether
    // the life's cut came before it ended.
    std::array<std::uint64_t, journal_cut_lives> changes{};
    std::array<bool, journal_cut_lives> reached{};
    // The allocations that could have failed.
    std::uint64_t allocations{0};
    // The blocks that held something at the first start after a crash, and
    // those of them that tell of a whole file.
    std::uint64_t held{0}, telling{0};
    // Every write since the first call.
    std::vector<journal_file_write> writes{};

    [[nodiscard]] bool holds() const noexcept { return word == "holds"; }
};

// Runs a history of one shard's journal on a device of its own, in files that a
// few calls fill, beside a model of its groups: what the groups answer is
// compared after every call, and what each start finds with every state that
// the calls accepted before it left. Called on a Seastar thread.
[[nodiscard]] journal_history_report run_journal_history(
  const raft::testing::journal_history& history, const journal_cuts& cuts = {});

} // namespace kwaque::simulation::testing
