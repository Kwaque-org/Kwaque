#pragma once

#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects_held.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"

namespace kwaque::metadata::detail {

// What each command of a topic would answer, given the group whose key it has,
// and the most that it adds to what the group holds.
[[nodiscard]] command_verdict
judge(const group_objects&, const command&, const create_topic&) noexcept;
[[nodiscard]] command_verdict
judge(const group_objects&, const command&, const seal_topic&) noexcept;
[[nodiscard]] command_verdict
judge(const group_objects&, const command&, const topic_sealed&) noexcept;
[[nodiscard]] command_verdict
judge(const group_objects&, const command&, const delete_topic&) noexcept;
[[nodiscard]] command_verdict
judge(const group_objects&, const command&, const purge_topic&) noexcept;
[[nodiscard]] command_verdict
judge(const group_objects&, const command&, const alter_topic_policy&) noexcept;

[[nodiscard]] byte_count
growth(const group_objects&, const create_topic&) noexcept;
[[nodiscard]] byte_count
growth(const group_objects&, const seal_topic&) noexcept;
[[nodiscard]] byte_count
growth(const group_objects&, const topic_sealed&) noexcept;
[[nodiscard]] byte_count
growth(const group_objects&, const delete_topic&) noexcept;
[[nodiscard]] byte_count
growth(const group_objects&, const purge_topic&) noexcept;
[[nodiscard]] byte_count
growth(const group_objects&, const alter_topic_policy&) noexcept;

// Whether a step of a topic is still to be done.
[[nodiscard]] bool
goes(const group_objects&, command_kind, const model::topic_id&) noexcept;
// Whether an alteration that is judged to be applied is not a copy of one that
// was.
[[nodiscard]] bool
goes(const group_objects&, const command&, const alter_topic_policy&) noexcept;

// Does what a command that is judged to be applied says, unless its work
// stands. `by` is its place, and `of` what else it is.
void apply(
  group_objects&, model::log_index by, const command& of, const create_topic&);
void apply(
  group_objects&, model::log_index by, const command& of, const seal_topic&);
void apply(
  group_objects&, model::log_index by, const command& of, const topic_sealed&);
void apply(
  group_objects&, model::log_index by, const command& of, const delete_topic&);
void apply(
  group_objects&, model::log_index by, const command& of, const purge_topic&);
void apply(
  group_objects&,
  model::log_index by,
  const command& of,
  const alter_topic_policy&);

} // namespace kwaque::metadata::detail
