#pragma once

#include "src/metadata/apply.h"

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <vector>

namespace kwaque::metadata::testing {

// So many steps of three bytes.
inline constexpr std::size_t state_history_max_input = std::size_t{3} * 256;

struct state_history_report final {
    // Nothing where all of it holds, or the first thing that does not, and the
    // step that it came with.
    std::string broke;
    std::size_t step{0};
    std::uint64_t applied{0}, refused{0}, defects{0}, garbled{0}, restarts{0},
      walks{0};
    // Every command that was taken into the log, as it was written there, and
    // what it was answered.
    std::vector<std::string> log;
    std::vector<command_verdict> told;
};

// What the bytes say as commands of one vnode, one after another: good ones,
// old ones, ones with numbers from the edges of what they may be, and ones that
// were garbled and still read as a command; with snapshots, and starts from
// one, between them. Each is held to the model, and all of them to a replay
// from the first. In a thread.
[[nodiscard]] state_history_report
run_state_history(std::span<const std::uint8_t> bytes);

// An answer or a defect as text of one word.
[[nodiscard]] std::string text_of(const command_verdict&);

} // namespace kwaque::metadata::testing
