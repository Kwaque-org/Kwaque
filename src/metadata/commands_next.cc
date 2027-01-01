#include "src/metadata/commands_next.h"

#include "src/metadata/objects_range.h"
#include "src/model/epoch.h"
#include "src/model/topic_state.h"

#include <cstddef>
#include <optional>
#include <string_view>

namespace kwaque::metadata {

std::string_view to_string(workflow_step step) noexcept {
    switch (step) {
    case workflow_step::seal_range:
        return "seal_range";
    case workflow_step::delete_range:
        return "delete_range";
    case workflow_step::topic_sealed:
        return "topic_sealed";
    case workflow_step::purge_topic:
        return "purge_topic";
    case workflow_step::update_range_policy:
        return "update_range_policy";
    }
    return "unknown";
}

std::optional<workflow_step> next_step(
  model::topic_state of_topic,
  model::policy_version of_its_policy,
  const range& of) noexcept {
    // One that is to go is asked for nothing more.
    if (
      of_topic != model::topic_state::deleting && is_behind(of, of_its_policy))
        return workflow_step::update_range_policy;
    switch (of_topic) {
    case model::topic_state::active:
        break;
    case model::topic_state::sealing:
    case model::topic_state::sealed:
        if (of.state == model::range_state::active)
            return workflow_step::seal_range;
        break;
    case model::topic_state::deleting:
        if (of.state != model::range_state::deleting && !of.deletion_asked)
            return workflow_step::delete_range;
        break;
    }
    return std::nullopt;
}

bool is_unfinished(model::topic_state of_topic, const range& of) noexcept {
    switch (of_topic) {
    case model::topic_state::active:
        break;
    case model::topic_state::sealing:
    case model::topic_state::sealed:
        return of.state == model::range_state::active
               || of.state == model::range_state::sealing;
    case model::topic_state::deleting:
        return true;
    }
    return false;
}

std::optional<workflow_step>
next_step(model::topic_state of, std::size_t unfinished) noexcept {
    if (unfinished != 0) return std::nullopt;
    if (of == model::topic_state::sealing) return workflow_step::topic_sealed;
    if (of == model::topic_state::deleting) return workflow_step::purge_topic;
    return std::nullopt;
}

} // namespace kwaque::metadata
