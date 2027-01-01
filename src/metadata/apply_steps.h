#pragma once

#include "src/metadata/commands.h"
#include "src/model/topic_state.h"

#include <array>
#include <cstddef>
#include <cstdint>

namespace kwaque::metadata {

// What a command does to an object in a state. States only go forward, so a
// command that comes again finds its work done.
enum class step : std::uint8_t {
    // Not from this state, nor from any after it.
    refused,
    // Its work stands: it is answered as one that was applied, and changes
    // nothing.
    done,
    goes
};

// Of a topic, by its state: active, sealing, sealed, deleting.
struct topic_steps final {
    command_kind kind;
    std::array<step, 4> from;
};
inline constexpr std::array topic_step_table{
  topic_steps{
    command_kind::seal_topic,
    {step::goes, step::done, step::done, step::refused}},
  topic_steps{
    command_kind::topic_sealed,
    {step::refused, step::goes, step::done, step::refused}},
  topic_steps{
    command_kind::delete_topic,
    {step::goes, step::goes, step::goes, step::done}},
  topic_steps{
    command_kind::purge_topic,
    {step::refused, step::refused, step::refused, step::goes}},
};
[[nodiscard]] constexpr step
step_of(command_kind kind, model::topic_state from) noexcept {
    for (const auto& steps : topic_step_table)
        if (steps.kind == kind)
            return steps.from.at(static_cast<std::size_t>(from) - 1);
    return step::refused;
}

} // namespace kwaque::metadata
