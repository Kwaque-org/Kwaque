#pragma once

#include "src/metadata/apply.h"
#include "src/metadata/group_machine.h"
#include "src/observability/event.h"
#include "src/raft/journal_types.h"

#include <seastar/util/noncopyable_function.hh>

#include <array>
#include <cstddef>
#include <optional>
#include <span>
#include <string>

namespace kwaque::broker {

// Told of what the commands of a shard's groups decided, on that shard, once
// each was applied, with its place in its group's log; and with none of what
// many did together.
using decision_hook = seastar::noncopyable_function<void(
  raft::log_index, const metadata::decision&) noexcept>;

// Told of each command that changed a topic, or that was refused in its log, on
// its group's shard.
using command_hook = seastar::noncopyable_function<void(
  const metadata::applied_command&) noexcept>;

struct metadata_event final {
    observability::event_severity severity;
    std::array<observability::event_field, observability::event_fields_max> all;
    std::size_t count{0};
    [[nodiscard]] std::span<const observability::event_field>
    fields() const noexcept {
        return std::span{all}.first(count);
    }
};
// What was decided, why, about which range and how much of it.
[[nodiscard]] metadata_event
event_of(raft::log_index at, const metadata::decision&) noexcept;
// What a command did, to which topic, and what it was answered.
[[nodiscard]] metadata_event
event_of(const metadata::applied_command&) noexcept;

// The same for whoever reads the log, of one that was applied and changed a
// topic itself: with the topic's name, and who asked for it and why, in their
// own words. In one line, whatever those are. Nothing for a step of a range.
[[nodiscard]] std::optional<std::string>
line_of(const metadata::applied_command&);

} // namespace kwaque::broker
