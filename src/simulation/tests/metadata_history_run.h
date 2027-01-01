#pragma once

#include "src/storage/tests/choice_stack.h"

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <vector>

namespace kwaque::simulation::testing {

// Eight bytes of header and sixty-four calls of three.
inline constexpr std::size_t metadata_history_max_input = 8 + 3 * 64;

struct metadata_history_report final {
    // `holds`, or the first thing that does not: `answer` (one that no order of
    // the commands gives), `refused` (none, while the broker serves and nobody
    // left), `failed` (a journal that ended with its device sound), `state`
    // (one that no order makes, after a start or
    // at rest), `examined` (objects that do not hold together), `restart` (a
    // start that makes other objects than there were), `ledger` (what is
    // counted is not what is there), `limit` (more under way than can be
    // judged), `hang` or `threw`.
    std::string word{"holds"};
    std::string about;
    std::uint64_t lives{0}, crashes{0}, commands{0}, answered{0}, open{0},
      left{0}, snapshots{0}, loaded{0};
    // The steps of a range that were applied.
    std::uint64_t written{0};
    // The topics at the end, by what a client knows of them.
    std::vector<std::string> topics;

    [[nodiscard]] bool holds() const noexcept { return word == "holds"; }
};

struct metadata_history_how final {
    std::uint16_t shards{1};
    std::uint32_t ring{4};
    std::uint32_t units{4};
    // More than a run ever fills, so that the journal asks for no snapshot by
    // itself: a shard writes one at a time, and those of a run are its own.
    std::uint32_t files{8};
    // Of what a crash finds on its way to the device, in a hundred.
    std::uint8_t kept{0};
    // How often each kind of call comes is drawn for the run, some never.
    bool mixed{false};
    // Writes take long enough for others to come beside them.
    bool slow{false};
    // Each call is answered before the next, and the power goes between two
    // alone: what the calls leave is then the same on every broker.
    bool apart{false};
    std::uint64_t seed{1};
};

// Runs what the calls say against the metadata of a whole broker, on as many
// virtual shards as `how` says: clients' commands and the broker's own steps
// from any shard, some again and some at once, snapshots, restarts, and the
// power going. Every byte string is a run. In a thread.
[[nodiscard]] metadata_history_report run_metadata_history(
  const metadata_history_how&, std::span<const std::uint8_t> calls);
// The header is the first eight bytes.
[[nodiscard]] metadata_history_report
run_metadata_history(std::span<const std::uint8_t> bytes);

// Two creations of one name, one of them sent twice and from two shards, and
// the deletion of the topic that comes of them: in an order, at a distance from
// each other and with the power going at a moment that `choices` has. All
// of it, or enough of each to run at every change.
[[nodiscard]] metadata_history_report
run_metadata_order(storage::testing::choice_stack& choices, bool all);

} // namespace kwaque::simulation::testing
