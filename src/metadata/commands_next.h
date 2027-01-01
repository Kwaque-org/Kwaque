#pragma once

#include "src/metadata/objects_range.h"
#include "src/model/epoch.h"
#include "src/model/topic_state.h"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>

namespace kwaque::metadata {

// What the broker does for an object so that what a client asked of its topic
// comes to its end. Each is told from the state alone, so nothing is kept of
// how far one came, and whoever asks again after a start goes on from there.
enum class workflow_step : std::uint8_t {
    seal_range,
    delete_range,
    topic_sealed,
    purge_topic,
    update_range_policy,
};
[[nodiscard]] std::string_view to_string(workflow_step) noexcept;

// Of a range, given what its topic is and the version of its policy, which the
// range takes before all else: nothing waits for that. None while one is under
// way that ends by itself.
[[nodiscard]] std::optional<workflow_step> next_step(
  model::topic_state of_topic,
  model::policy_version of_its_policy,
  const range&) noexcept;

// Whether a range that is there keeps its topic from its own next step.
[[nodiscard]] bool
is_unfinished(model::topic_state of_topic, const range&) noexcept;
// Of a topic, given how many of its ranges, wherever they are, are unfinished.
[[nodiscard]] std::optional<workflow_step>
next_step(model::topic_state, std::size_t unfinished) noexcept;

} // namespace kwaque::metadata
