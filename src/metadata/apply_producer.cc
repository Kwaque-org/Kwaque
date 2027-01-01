#include "src/metadata/apply_producer.h"

#include "src/base/units.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_producer.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/outcome.h"
#include "src/model/served_time.h"
#include "src/model/vnode.h"

#include <algorithm>
#include <cstdint>
#include <expected>
#include <functional>

namespace kwaque::metadata::detail {
namespace {
using enum model::metadata_result;

template<typename Producers, typename Id = std::identity>
bool are_here(
  const group_objects& of, const Producers& producers, Id id = {}) noexcept {
    return std::ranges::all_of(
      producers,
      [&](const model::producer_id& one) {
          return of.is_place_of(model::key_hash(one));
      },
      id);
}

// The producer, if it still is what whoever wants it gone saw, and was not in
// use for as long as that asks.
const producer* expired(
  const group_objects& of,
  const producer_at& one,
  const expire_producers& body,
  model::served_time at) noexcept {
    const auto* found = of.producers.find(one.producer);
    if (!found || found->epoch != one.epoch) return nullptr;
    const auto kept_until = found->active_at.checked_add(body.idle);
    return kept_until && *kept_until <= at ? found : nullptr;
}
} // namespace

command_verdict judge(
  const group_objects& of, const command&, const init_producer& body) noexcept {
    if (!of.is_place_of(model::key_hash(body.producer)))
        return std::unexpected(command_defect::foreign_group);
    const auto* found = of.producers.find(body.producer);
    if (!found && body.fresh)
        return command_answer::with(
          producer_init::made, model::producer_epoch::make(1).value(), {});
    // One of another tenant's is as if it were not there.
    if (!found || (!body.fresh && found->tenant != body.tenant))
        return command_answer::with(unknown_producer, std::uint64_t{0});
    if (body.fresh)
        return command_answer::with(illegal_transition, std::uint64_t{0});
    if (body.expected.is_valid()) {
        // Whoever raised the epoch since then without naming one took it from
        // this client for good.
        if (body.expected == found->last_epoch)
            return command_answer::with(
              producer_init::repeated, found->epoch, found->last_epoch);
        if (body.expected != found->epoch)
            return command_answer::with(producer_fenced, found->epoch.value());
    }
    const auto next = found->epoch.checked_successor();
    if (!next) return command_answer::with(epoch_exhausted, std::uint64_t{0});
    return command_answer::with(producer_init::bumped, *next, body.expected);
}

command_verdict judge(
  const group_objects& of,
  const command& what,
  const expire_producers& body) noexcept {
    if (!are_here(of, body.producers, &producer_at::producer))
        return std::unexpected(command_defect::foreign_group);
    const auto gone = std::ranges::count_if(
      body.producers, [&](const producer_at& one) {
          return expired(of, one, body, what.proposed_at) != nullptr;
      });
    return command_answer::with(applied, static_cast<std::uint64_t>(gone));
}

command_verdict judge(
  const group_objects& of,
  const command&,
  const producers_active& body) noexcept {
    if (!are_here(of, body.producers))
        return std::unexpected(command_defect::foreign_group);
    const auto there = std::ranges::count_if(
      body.producers, [&](const model::producer_id& one) {
          return of.producers.find(one) != nullptr;
      });
    return command_answer::with(applied, static_cast<std::uint64_t>(there));
}

bool changes(
  const group_objects&, const command&, const init_producer&) noexcept {
    return true;
}
bool changes(
  const group_objects& of,
  const command& what,
  const expire_producers& body) noexcept {
    return std::ranges::any_of(body.producers, [&](const producer_at& one) {
        return expired(of, one, body, what.proposed_at) != nullptr;
    });
}
bool changes(
  const group_objects& of,
  const command&,
  const producers_active& body) noexcept {
    return std::ranges::any_of(
      body.producers, [&](const model::producer_id& one) {
          return of.producers.find(one) != nullptr;
      });
}

byte_count growth(const group_objects& of, const init_producer& body) noexcept {
    if (of.producers.find(body.producer)) return {};
    const auto first = of.producers.size() == 0 ? producer_table::nodes()
                                                : byte_count{};
    return byte_count{producer_charge().value() + first.value()};
}
byte_count growth(const group_objects&, const expire_producers&) noexcept {
    return {};
}
byte_count growth(const group_objects&, const producers_active&) noexcept {
    return {};
}

void apply(
  group_objects& of,
  model::log_index by,
  const command& what,
  const init_producer& body) {
    if (!of.producers.find(body.producer)) {
        of.producers.insert(
          body.producer,
          {.id = body.producer,
           .tenant = body.tenant,
           .epoch = model::producer_epoch::make(1).value(),
           .last_epoch = {},
           .active_at = what.proposed_at},
          by);
        return;
    }
    of.producers.change(body.producer, by, [&](producer& found) {
        found.active_at = what.proposed_at;
        if (body.expected.is_valid() && body.expected == found.last_epoch)
            return;
        found.epoch = found.epoch.checked_successor().value();
        found.last_epoch = body.expected;
    });
}

void apply(
  group_objects& of,
  model::log_index,
  const command& what,
  const expire_producers& body) {
    for (const auto& one : body.producers)
        if (expired(of, one, body, what.proposed_at))
            of.producers.erase(one.producer);
}

void apply(
  group_objects& of,
  model::log_index by,
  const command& what,
  const producers_active& body) {
    for (const auto& one : body.producers)
        of.producers.change(one, by, [&](producer& found) {
            found.active_at = what.proposed_at;
        });
}

} // namespace kwaque::metadata::detail
