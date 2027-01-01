#pragma once

#include "src/base/units.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/state_account.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/outcome.h"
#include "src/model/served_time.h"
#include "src/model/topic_policy.h"

#include <cstdint>
#include <expected>
#include <optional>

namespace kwaque::metadata {

// A change of a topic's policy that a client asks for, over the version of it
// that the client saw. A retry has the same request ID.
struct topic_alteration final {
    model::command_id request;
    model::topic_id topic;
    model::policy_version expected;
    // Those that the request names, and those that take the broker's defaults
    // again. Any other stays as it is, but that one which nobody ever named
    // makes way for them.
    model::topic_policy_values policy{};
    model::policy_field_set reset{};
    // Records may leave sooner than they would have. Nothing brings them back.
    bool may_expire_data{false};
    command_note note{};
    // Only says what would come of it.
    bool validate_only{false};
};

struct altered_policy final {
    // Of one that is applied, the version of the policy that it made, or that
    // stands where it changes nothing.
    command_answer answer;
    // The policy of that version, while the topic has it.
    std::optional<model::topic_policy> policy{};
    // What it lets go at once of the topic's ranges.
    std::uint64_t segments{0};
    byte_count bytes{};
};
using alteration_outcome
  = std::expected<altered_policy, model::proposer_outcome>;

struct judged_alteration final {
    altered_policy would;
    // Whether there is a command to propose, with the policy that it says.
    bool goes{false};
    // What the topic's ranges here will then be planned for beyond what they
    // are, whichever policies they have by then.
    planned_load more{};
};
// The first field by which records may leave sooner under the one policy than
// under the other. It is told from the fields alone: what is refused of a topic
// is refused whatever the topic holds that day.
[[nodiscard]] std::optional<model::policy_field> shortened(
  const model::topic_policy& from, const model::topic_policy& to) noexcept;

// What the request comes to over the policy that the topic has: resolved once,
// here, by the one who proposes it. The version that the command compares then
// says that this was the policy which it was resolved over. Refused if it
// lowers what the topic keeps, whoever named the field, and does not say that
// it may.
[[nodiscard]] judged_alteration judge_alteration(
  const group_objects&,
  const topic_alteration&,
  const model::topic_policy& defaults,
  const model::policy_limits&,
  model::served_time now);

} // namespace kwaque::metadata
