#include "src/metadata/apply_topic.h"

#include "src/base/units.h"
#include "src/metadata/apply.h"
#include "src/metadata/apply_steps.h"
#include "src/metadata/commands.h"
#include "src/metadata/commands_next.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_topic.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/outcome.h"
#include "src/model/topic_state.h"
#include "src/model/vnode.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <optional>
#include <utility>
#include <variant>

namespace kwaque::metadata::detail {
namespace {
using enum model::metadata_result;

command_verdict answer(model::metadata_result with, std::uint64_t number) {
    return command_answer::with(with, number);
}

// What a client's command was answered that the topic still knows of.
const topic_answer* kept(
  const topic& of, const model::command_id& id, topic_change change) noexcept {
    const auto at = std::ranges::find_if(
      of.answers, [&](const topic_answer& one) {
          return one.command == id && one.change == change;
      });
    return at == of.answers.end() ? nullptr : &*at;
}

// Of a command that goes, the epoch is that of the state that it makes.
command_verdict judge_step(
  const group_objects& of,
  command_kind kind,
  const model::topic_id& id,
  const topic* found) noexcept {
    if (!of.is_place_of(model::key_hash(id)))
        return std::unexpected(command_defect::foreign_group);
    if (!found) return answer(not_found, 0);
    switch (step_of(kind, found->state)) {
    case step::refused:
        break;
    case step::done:
        return answer(applied, found->epoch.value());
    case step::goes:
        return answer(applied, found->epoch.value() + 1);
    }
    return answer(illegal_transition, static_cast<std::uint64_t>(found->state));
}

// A client's change of a topic's state: a copy of one that was applied is
// answered as that was, and else one that finds its work done, or can do it to
// the topic that its client saw.
template<typename Body>
command_verdict judge_change(
  const group_objects& of,
  const model::command_id& id,
  const Body& body,
  command_kind kind,
  topic_change change) noexcept {
    const auto* found = of.topics.find(body.topic);
    if (found)
        if (const auto* before = kept(*found, id, change))
            return answer(applied, before->epoch.value());
    const auto verdict = judge_step(of, kind, body.topic, found);
    if (!verdict || verdict->result != applied) return verdict;
    if (
      step_of(kind, found->state) == step::goes
      && body.expected != found->epoch)
        return answer(stale_epoch, found->epoch.value());
    return verdict;
}

// What the answer that a topic comes to keep adds at the most, whichever were
// accepted before.
byte_count
one_answer_more(const group_objects& of, const model::topic_id& id) noexcept {
    const auto* found = of.topics.find(id);
    if (!found) return {};
    return byte_count{
      topic_allocates(found->name.text().size(), topic_answers_max).value()
      - allocated_bytes(*found).value()};
}

// Whether a topic has more rows of ranges than one command removes.
bool has_more_rows(const group_objects& of, const model::topic_id& id) {
    std::size_t rows = 0;
    of.topic_ranges.each(
      topic_range_key{id, {}}, [&](const topic_range_key& key, const auto&) {
          return key.topic == id && ++rows <= purged_rows_max;
      });
    return rows > purged_rows_max;
}

// Whether a step that ends what was asked of a topic comes too early: of the
// `most` first rows, one is of a range that lies here and is not done yet. What
// lies elsewhere is its proposer's to know.
bool comes_early(
  const group_objects& of, const topic& what, std::size_t most) noexcept {
    std::size_t rows = 0;
    bool early = false;
    of.topic_ranges.each(
      topic_range_key{what.id, {}},
      [&](const topic_range_key& key, const auto&) {
          if (key.topic != what.id || rows++ == most) return false;
          const auto* there = of.ranges.find(key.range);
          early = there && is_unfinished(what.state, *there);
          return !early;
      });
    return early;
}

// Whether the change of the policy that made the version above `seen` may have
// been any client's: the answer that would say whose it was is not kept.
bool may_be_forgotten(const topic& of, model::policy_version seen) noexcept {
    return seen < of.policy_version
           && std::ranges::none_of(
             of.answers,
             [&](const topic_answer& one) {
                 return one.change == topic_change::altered
                        && one.version.value() == seen.value() + 1;
             });
}

void go_to(topic& of, model::topic_state state, const command& by) noexcept {
    of.state = state;
    of.epoch = of.epoch.checked_successor().value();
    of.changed_at = by.proposed_at;
}
void keep(topic& of, const command& by, topic_change change) {
    if (of.answers.size() == topic_answers_max)
        of.answers.erase(of.answers.begin());
    of.answers.push_back(
      {.command = by.id,
       .change = change,
       .epoch = of.epoch,
       .version = change == topic_change::altered ? of.policy_version
                                                  : model::policy_version{}});
}
} // namespace

bool goes(
  const group_objects& of,
  command_kind kind,
  const model::topic_id& id) noexcept {
    const auto* found = of.topics.find(id);
    return found && step_of(kind, found->state) == step::goes;
}

bool goes(
  const group_objects& of,
  const command& what,
  const alter_topic_policy& body) noexcept {
    return !alter_answer(of, what.id, body.topic, body.expected);
}

command_verdict judge(
  const group_objects& of,
  const command& what,
  const create_topic& body) noexcept {
    const model::name_key name{body.tenant, body.name};
    if (
      !of.is_place_of(model::key_hash(name))
      || !of.is_place_of(model::key_hash(body.topic))
      || !of.is_place_of(model::key_hash(body.first_range)))
        return std::unexpected(command_defect::foreign_group);
    // The name may be free by now, or another's: the topic was made all the
    // same.
    const auto* there = of.topics.find(body.topic);
    if (there && there->creating_command == what.id)
        return command_answer::with(same_request, there->id);
    if (const auto taken = name_answer(of, name, what.id)) return *taken;
    if (there || of.ranges.find(body.first_range))
        return std::unexpected(command_defect::taken_identity);
    return command_answer::with(applied, body.topic);
}

command_verdict judge(
  const group_objects& of,
  const command& what,
  const seal_topic& body) noexcept {
    const auto verdict = judge_change(
      of, what.id, body, command_kind::seal_topic, topic_change::sealed);
    if (!verdict || verdict->result != illegal_transition) return verdict;
    // It is being deleted. If it was sealed before that by a command that is
    // not known any more, it may have been this one.
    const auto& found = *of.topics.find(body.topic);
    const bool was_sealed = found.epoch.value() > 2;
    const bool known = std::ranges::any_of(
      found.answers, [](const topic_answer& one) {
          return one.change == topic_change::sealed;
      });
    return was_sealed && !known ? answer(outcome_unknown, found.epoch.value())
                                : verdict;
}
command_verdict judge(
  const group_objects& of, const command&, const topic_sealed& body) noexcept {
    const auto* found = of.topics.find(body.topic);
    if (
      goes(of, command_kind::topic_sealed, body.topic)
      && comes_early(of, *found, of.topic_ranges.size()))
        return answer(
          illegal_transition, static_cast<std::uint64_t>(found->state));
    return judge_step(of, command_kind::topic_sealed, body.topic, found);
}
command_verdict judge(
  const group_objects& of,
  const command& what,
  const delete_topic& body) noexcept {
    return judge_change(
      of, what.id, body, command_kind::delete_topic, topic_change::deleted);
}
command_verdict judge(
  const group_objects& of, const command&, const purge_topic& body) noexcept {
    const auto* found = of.topics.find(body.topic);
    const auto verdict = judge_step(
      of, command_kind::purge_topic, body.topic, found);
    if (!verdict || verdict->result != applied) return verdict;
    // A range whose topic is gone would be there for good.
    if (comes_early(of, *found, purged_rows_max))
        return answer(
          illegal_transition, static_cast<std::uint64_t>(found->state));
    // Whether it is to be proposed again.
    return answer(applied, has_more_rows(of, body.topic) ? 1 : 0);
}

command_verdict judge(
  const group_objects& of,
  const command& what,
  const alter_topic_policy& body) noexcept {
    if (!of.is_place_of(model::key_hash(body.topic)))
        return std::unexpected(command_defect::foreign_group);
    if (const auto told = alter_answer(of, what.id, body.topic, body.expected))
        return *told;
    return answer(applied, body.expected.value() + 1);
}

byte_count growth(const group_objects&, const create_topic& body) noexcept {
    return byte_count{
      topic_table::charge(topic_allocates(body.name.text().size(), 0)).value()
      + topic_range_table::charge(byte_count{}).value()
      + range_table::charge(byte_count{}).value()
      + topic_names::charge().value() + topic_table::nodes().value()
      + topic_range_table::nodes().value() + range_table::nodes().value()
      + topic_names::nodes().value()};
}
byte_count growth(const group_objects& of, const seal_topic& body) noexcept {
    return one_answer_more(of, body.topic);
}
byte_count growth(const group_objects&, const topic_sealed&) noexcept {
    return {};
}
byte_count growth(const group_objects& of, const delete_topic& body) noexcept {
    return one_answer_more(of, body.topic);
}
byte_count growth(const group_objects&, const purge_topic&) noexcept {
    return {};
}
byte_count
growth(const group_objects& of, const alter_topic_policy& body) noexcept {
    return one_answer_more(of, body.topic);
}

void apply(
  group_objects& of,
  model::log_index by,
  const command& what,
  const create_topic& body) {
    const auto epoch = model::topic_epoch::make(1).value();
    const auto version = model::policy_version::make(1).value();
    const auto generation = model::range_generation::make(1).value();
    const auto routing = model::range_routing_epoch::make(1).value();
    of.topics.insert(
      body.topic,
      {.id = body.topic,
       .tenant = body.tenant,
       .name = body.name,
       .creating_command = what.id,
       .epoch = epoch,
       .created_at = what.proposed_at,
       .changed_at = what.proposed_at,
       .policy_version = version,
       .policy = body.policy,
       .largest_batch = body.policy.values().maximum_batch_bytes,
       .state = model::topic_state::active,
       .answers = {}},
      by);
    of.names.claim(*of.topics.find(body.topic));
    const topic_range row{
      .place
      = {.range = body.first_range, .topic = body.topic, .generation = generation},
      .routing_epoch = routing,
      .created_at = what.proposed_at,
      .retired_at = {}};
    of.topic_ranges.insert(row.key(), row, by);
    range first{
      .id = body.first_range,
      .topic = body.topic,
      .generation = generation,
      .routing_epoch = routing,
      .epoch = model::range_epoch::make(1).value(),
      .policy_version = version,
      .policy = body.policy,
      .created_at = what.proposed_at,
      .next_generation = model::segment_generation::make(1).value()};
    of.ranges.insert(body.first_range, std::move(first), by);
}

void apply(
  group_objects& of,
  model::log_index by,
  const command& what,
  const seal_topic& body) {
    if (!goes(of, command_kind::seal_topic, body.topic)) return;
    of.topics.change(body.topic, by, [&](topic& found) {
        go_to(found, model::topic_state::sealing, what);
        keep(found, what, topic_change::sealed);
    });
}
void apply(
  group_objects& of,
  model::log_index by,
  const command& what,
  const topic_sealed& body) {
    if (!goes(of, command_kind::topic_sealed, body.topic)) return;
    of.topics.change(body.topic, by, [&](topic& found) {
        go_to(found, model::topic_state::sealed, what);
    });
}
void apply(
  group_objects& of,
  model::log_index by,
  const command& what,
  const delete_topic& body) {
    if (!goes(of, command_kind::delete_topic, body.topic)) return;
    of.names.release(*of.topics.find(body.topic));
    of.topics.change(body.topic, by, [&](topic& found) {
        go_to(found, model::topic_state::deleting, what);
        keep(found, what, topic_change::deleted);
    });
}
void apply(
  group_objects& of,
  model::log_index,
  const command&,
  const purge_topic& body) {
    const bool more = has_more_rows(of, body.topic);
    of.topic_ranges.erase_while(
      topic_range_key{body.topic, {}},
      purged_rows_max,
      [&](const topic_range_key& key) { return key.topic == body.topic; });
    if (!more) of.topics.erase(body.topic);
}

void apply(
  group_objects& of,
  model::log_index by,
  const command& what,
  const alter_topic_policy& body) {
    if (!goes(of, what, body)) return;
    of.topics.change(body.topic, by, [&](topic& found) {
        found.policy_version = found.policy_version.checked_successor().value();
        found.policy = body.policy;
        found.largest_batch = std::max(
          found.largest_batch, body.policy.values().maximum_batch_bytes);
        keep(found, what, topic_change::altered);
    });
}

} // namespace kwaque::metadata::detail

namespace kwaque::metadata {
std::optional<command_answer> alter_answer(
  const group_objects& of,
  const model::command_id& request,
  const model::topic_id& id,
  model::policy_version expected) noexcept {
    using enum model::metadata_result;
    const auto* found = of.topics.find(id);
    if (!found) return command_answer::with(not_found, std::uint64_t{0});
    if (
      const auto* before = detail::kept(*found, request, topic_change::altered))
        return command_answer::with(applied, before->version.value());
    const auto now = found->policy_version.value();
    if (detail::may_be_forgotten(*found, expected))
        return command_answer::with(outcome_unknown, now);
    if (found->state == model::topic_state::deleting)
        return command_answer::with(
          illegal_transition, static_cast<std::uint64_t>(found->state));
    if (expected != found->policy_version)
        return command_answer::with(stale_epoch, now);
    return std::nullopt;
}
} // namespace kwaque::metadata
