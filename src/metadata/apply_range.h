#pragma once

#include "src/base/units.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects_held.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/served_time.h"

#include <concepts>
#include <optional>

namespace kwaque::metadata::detail {

template<typename Body>
concept of_a_range = requires(const Body& body) {
    { body.range } -> std::convertible_to<model::range_id>;
};

// What a command of a range would do to it, given the group whose key it has.
struct range_step final {
    // One that is applied to a range or a topic's part of it answers with the
    // range's epoch, one of its policy with the version that it has, one of a
    // segment with where the range's closed segments
    // end, one that raises its start with that, and one that lets go of rows
    // with where those that are left begin: as each is after it. So whoever
    // asks again learns how it stands.
    command_verdict answer;
    // Whether it changes anything. One whose work stands is answered as one
    // that was applied.
    bool goes{false};
};
[[nodiscard]] range_step look(const group_objects&, const seal_range&) noexcept;
[[nodiscard]] range_step
look(const group_objects&, const delete_range&) noexcept;
[[nodiscard]] range_step
look(const group_objects&, const update_range_policy&) noexcept;
[[nodiscard]] range_step
look(const group_objects&, const open_segment&) noexcept;
[[nodiscard]] range_step look(const group_objects&, const begin_roll&) noexcept;
[[nodiscard]] range_step look(const group_objects&, const fail_roll&) noexcept;
[[nodiscard]] range_step
look(const group_objects&, const seal_segment&) noexcept;
[[nodiscard]] range_step look(const group_objects&, const trim_range&) noexcept;
[[nodiscard]] range_step
look(const group_objects&, const segments_deleted&) noexcept;
[[nodiscard]] range_step
look(const group_objects&, const declare_lost&) noexcept;
// The one of them that the time decides.
[[nodiscard]] range_step look(
  const group_objects&, const expire_segments&, model::served_time at) noexcept;
template<of_a_range Body>
[[nodiscard]] range_step
look(const group_objects& of, const Body& body, model::served_time) noexcept {
    return look(of, body);
}

template<of_a_range Body>
[[nodiscard]] command_verdict
judge(const group_objects& of, const command& what, const Body& body) noexcept {
    return look(of, body, what.proposed_at).answer;
}

// What each adds at the most to what the group's objects take. Those that end a
// segment find its row counted already.
template<of_a_range Body>
[[nodiscard]] byte_count growth(const group_objects&, const Body&) noexcept {
    return {};
}
[[nodiscard]] byte_count
growth(const group_objects&, const open_segment&) noexcept;
[[nodiscard]] byte_count
growth(const group_objects&, const begin_roll&) noexcept;
// Of those whose records the range keeps, the record.
[[nodiscard]] byte_count
growth(const group_objects&, const expire_segments&) noexcept;
[[nodiscard]] byte_count
growth(const group_objects&, const trim_range&) noexcept;
[[nodiscard]] byte_count
growth(const group_objects&, const declare_lost&) noexcept;

// Those that somebody may ask the reason of tell what they did.
[[nodiscard]] std::optional<decision> apply(
  group_objects&,
  model::log_index by,
  const command& of,
  const expire_segments&);
[[nodiscard]] std::optional<decision> apply(
  group_objects&, model::log_index by, const command& of, const trim_range&);
[[nodiscard]] std::optional<decision> apply(
  group_objects&, model::log_index by, const command& of, const declare_lost&);
[[nodiscard]] std::optional<decision> apply(
  group_objects&, model::log_index by, const command& of, const begin_roll&);
void apply(
  group_objects&,
  model::log_index by,
  const command& of,
  const segments_deleted&);
void apply(
  group_objects&, model::log_index by, const command& of, const seal_range&);
void apply(
  group_objects&, model::log_index by, const command& of, const delete_range&);
void apply(
  group_objects&,
  model::log_index by,
  const command& of,
  const update_range_policy&);
void apply(
  group_objects&, model::log_index by, const command& of, const open_segment&);
void apply(
  group_objects&, model::log_index by, const command& of, const fail_roll&);
void apply(
  group_objects&, model::log_index by, const command& of, const seal_segment&);

} // namespace kwaque::metadata::detail
