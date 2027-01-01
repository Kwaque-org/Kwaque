#pragma once

#include "src/base/units.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects_held.h"
#include "src/model/metadata_group.h"

#include <concepts>

namespace kwaque::metadata::detail {

template<typename Body>
concept of_producers = std::same_as<Body, init_producer>
                       || std::same_as<Body, expire_producers>
                       || std::same_as<Body, producers_active>;

[[nodiscard]] command_verdict
judge(const group_objects&, const command&, const init_producer&) noexcept;
// Those of many answer how many they were applied to: the others are gone, or
// are not what their proposer saw.
[[nodiscard]] command_verdict
judge(const group_objects&, const command&, const expire_producers&) noexcept;
[[nodiscard]] command_verdict
judge(const group_objects&, const command&, const producers_active&) noexcept;

// Whether one that would be applied changes anything.
[[nodiscard]] bool
changes(const group_objects&, const command&, const init_producer&) noexcept;
[[nodiscard]] bool
changes(const group_objects&, const command&, const expire_producers&) noexcept;
[[nodiscard]] bool
changes(const group_objects&, const command&, const producers_active&) noexcept;

// None but of one that makes a producer.
[[nodiscard]] byte_count
growth(const group_objects&, const init_producer&) noexcept;
[[nodiscard]] byte_count
growth(const group_objects&, const expire_producers&) noexcept;
[[nodiscard]] byte_count
growth(const group_objects&, const producers_active&) noexcept;

void apply(
  group_objects&, model::log_index by, const command& of, const init_producer&);
void apply(
  group_objects&,
  model::log_index by,
  const command& of,
  const expire_producers&);
void apply(
  group_objects&,
  model::log_index by,
  const command& of,
  const producers_active&);

} // namespace kwaque::metadata::detail
