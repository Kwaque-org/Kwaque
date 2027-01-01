#include "src/metadata/alteration.h"

#include "src/base/units.h"
#include "src/metadata/apply.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_manifest.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_topic.h"
#include "src/model/identity.h"
#include "src/model/outcome.h"
#include "src/model/served_time.h"
#include "src/model/topic_policy.h"

#include <algorithm>
#include <cstdint>
#include <optional>

namespace kwaque::metadata {
namespace {
using enum model::metadata_result;

// Of a topic's ranges that lie here, by the rule that an expiry is held to.
void count_what_goes(
  altered_policy& into,
  const group_objects& of,
  const model::topic_id& topic,
  const model::topic_policy& policy,
  model::served_time now) {
    of.topic_ranges.each(
      topic_range_key{topic, {}}, [&](const topic_range_key& key, const auto&) {
          if (key.topic != topic) return false;
          const auto* there = of.ranges.find(key.range);
          if (!there) return true;
          const auto& rows = there->segments;
          const auto gone = rows.ended_by(there->begin);
          const auto to = std::max(
            gone,
            allowed_by(policy, rows, fixed_segments(*there), now).segments());
          into.segments += to - gone;
          into.bytes = byte_count{
            into.bytes.value() + rows.readable_from(gone)
            - rows.readable_from(to)};
          return true;
      });
}
} // namespace

std::optional<model::policy_field> shortened(
  const model::topic_policy& from, const model::topic_policy& to) noexcept {
    using enum model::policy_field;
    const auto less = [&](model::policy_field field) {
        return to.values().number(field) < from.values().number(field);
    };
    if (less(retention_time)) return retention_time;
    if (less(retention_bytes)) return retention_bytes;
    // Nothing goes by its size before its retries are forgotten.
    if (
      less(retry_window)
      && to.values().retention_bytes != model::unlimited_bytes)
        return retry_window;
    return std::nullopt;
}

judged_alteration judge_alteration(
  const group_objects& of,
  const topic_alteration& what,
  const model::topic_policy& defaults,
  const model::policy_limits& limits,
  model::served_time now) {
    const auto* found = of.topics.find(what.topic);
    if (
      const auto told = alter_answer(
        of, what.request, what.topic, what.expected)) {
        judged_alteration made{.would = {.answer = *told}};
        if (
          told->result == applied
          && told->number() == found->policy_version.value()) {
            made.would.policy = found->policy;
            count_what_goes(made.would, of, what.topic, found->policy, now);
        }
        return made;
    }
    const auto& stands = found->policy;
    const auto policy = model::resolve_policy(
      &stands, what.policy, what.reset, defaults, limits);
    if (!policy)
        return {
          .would = {
            .answer = command_answer::invalid(
              policy.error().field, policy.error().most)}};
    judged_alteration made{.would = {.policy = *policy}};
    made.goes = !(*policy == stands);
    made.would.answer = command_answer::with(
      applied, found->policy_version.value() + (made.goes ? 1 : 0));
    count_what_goes(made.would, of, what.topic, *policy, now);
    if (
      const auto field = shortened(stands, *policy);
      field && !what.may_expire_data) {
        made.would.answer = command_answer::with(
          would_expire_data, static_cast<std::uint64_t>(*field));
        made.goes = false;
        return made;
    }
    const auto each = plan_growth(stands, *policy);
    const auto ranges = of.writable_of(what.topic);
    made.more = {.own = each.own * ranges, .shared = each.shared * ranges};
    return made;
}

} // namespace kwaque::metadata
