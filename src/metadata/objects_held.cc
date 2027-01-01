#include "src/metadata/objects_held.h"

#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_table.h"
#include "src/metadata/objects_wire.h"
#include "src/metadata/state_account.h"
#include "src/model/identity.h"
#include "src/model/topic_name.h"
#include "src/model/topic_policy.h"

#include <cstdint>

namespace kwaque::metadata {

byte_count topic_copy_charge() noexcept {
    // The view with the longest name, the route with its two lists, a place for
    // each in a table, and the owner's entry.
    constexpr std::uint64_t view = 144, route = 80, starts = 8, leaves = 40,
                            owner = 90;
    const auto charge = [](std::uint64_t of) {
        return bytes::charge(byte_count{of}).value();
    };
    return byte_count{
      charge(view) + detail::text_charge(model::topic_name_bytes_max).value()
      + charge(route) + charge(starts) + charge(leaves) + owner
      + 2 * detail::table_place_charge<model::topic_id>().value()};
}

planned_load creation_plan(
  const model::topic_policy& policy, std::uint32_t shards) noexcept {
    auto all = segments_charge(segments_planned(policy));
    all += {
      .own = topic_plan_charge().value(),
      .shared = shards * topic_copy_charge().value()};
    return all;
}

planned_load plan_growth(
  const model::topic_policy& from, const model::topic_policy& to) noexcept {
    const auto less = segments_planned(from), more = segments_planned(to);
    if (more <= less) return {};
    auto by = segments_charge(more);
    by -= segments_charge(less);
    return by;
}

planned_load group_objects::ahead_of(const model::range_id& id) const noexcept {
    const auto* there = ranges.find(id);
    if (!there || !takes_appends(*there)) return {};
    const auto* topic = topics.find(there->topic);
    return topic && is_behind(*there, topic->policy_version)
             ? plan_growth(there->policy, topic->policy)
             : planned_load{};
}
planned_load group_objects::ahead_of(const model::topic_id& id) const noexcept {
    planned_load all;
    topic_ranges.each(
      topic_range_key{id, {}}, [&](const topic_range_key& key, const auto&) {
          if (key.topic != id) return false;
          all += ahead_of(key.range);
          return true;
      });
    return all;
}
planned_load group_objects::ahead_of_all() const noexcept {
    planned_load all;
    ranges.each(std::nullopt, [&](const model::range_id& id, const range&) {
        all += ahead_of(id);
        return true;
    });
    return all;
}
std::uint64_t
group_objects::writable_of(const model::topic_id& id) const noexcept {
    std::uint64_t all = 0;
    topic_ranges.each(
      topic_range_key{id, {}}, [&](const topic_range_key& key, const auto&) {
          if (key.topic != id) return false;
          const auto* there = ranges.find(key.range);
          all += there && takes_appends(*there) ? 1U : 0U;
          return true;
      });
    return all;
}

} // namespace kwaque::metadata
