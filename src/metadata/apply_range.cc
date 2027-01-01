#include "src/metadata/apply_range.h"

#include "src/base/units.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_manifest.h"
#include "src/metadata/objects_range.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/outcome.h"
#include "src/model/position.h"
#include "src/model/served_time.h"
#include "src/model/topic_state.h"

#include <algorithm>
#include <cstdint>
#include <expected>
#include <limits>
#include <optional>
#include <utility>

namespace kwaque::metadata::detail {
namespace {
using enum model::metadata_result;
using state = model::range_state;

range_step refused(model::metadata_result with, std::uint64_t number) noexcept {
    return {command_answer::with(with, number), false};
}
range_step refused_in(const range& of) noexcept {
    return refused(illegal_transition, static_cast<std::uint64_t>(of.state));
}
// It is of another segment than the one that the range has. A generation tells
// the segments of a range apart as an epoch does its states, so the answer is
// the one that the next segment is to have.
range_step refused_as_old(const range& of) noexcept {
    return refused(stale_epoch, of.next_generation.value());
}
range_step beyond(model::range_logical_end bound) noexcept {
    return refused(out_of_range, bound.value());
}
range_step stands(std::uint64_t number) noexcept {
    return {command_answer::with(applied, number), false};
}
range_step goes(std::uint64_t number) noexcept {
    return {command_answer::with(applied, number), true};
}

// The range, if the group is its place and has it; else what to answer.
std::expected<const range*, range_step>
find(const group_objects& of, const model::range_id& id) noexcept {
    if (!of.is_place_of(model::key_hash(id)))
        return std::unexpected(
          range_step{std::unexpected(command_defect::foreign_group), false});
    if (const auto* found = of.ranges.find(id)) return found;
    return std::unexpected(refused(not_found, 0));
}

bool is_active(
  const range& of,
  const model::segment_id& segment,
  model::segment_generation generation) noexcept {
    return of.active && of.active->segment == segment
           && of.active->generation == generation;
}

// Whether its topic, if that lies here, still sends it keys or readers. Nothing
// brings a range back, and a topic without it is one that no start takes.
bool is_needed(const group_objects& of, const range& what) noexcept {
    const auto* topic = of.topics.find(what.topic);
    if (!topic || topic->state == model::topic_state::deleting) return false;
    const auto* row = of.topic_ranges.find({what.topic, what.id});
    return row && !row->place.retired;
}

// The lowest that a segment may end which begins there. The range's start may
// lie within it, by a trim, and only ever rises: what it goes on with below
// that would be acknowledged and never read.
model::range_logical_end
least_end(const range& of, model::range_logical_end begin) noexcept {
    return std::max(begin, of.begin);
}

// Where a segment lies that a failure may still end below what a roll said.
std::optional<std::uint32_t>
place_of_falling(const range& of, const model::segment_id& segment) noexcept {
    const auto fixed = fixed_segments(of);
    if (fixed == of.segments.size() || of.segments[fixed].segment != segment)
        return std::nullopt;
    return fixed;
}

// Above every offset that the segment can have given.
model::range_logical_end furthest_end(const range_segment& active) noexcept {
    return active.origin
      .checked_add(model::range_logical_count{segment_offsets_max})
      .value_or(
        model::range_logical_end{std::numeric_limits<std::uint64_t>::max()});
}
// Where the oldest row begins.
model::range_logical_end first_begin(const range& of) noexcept {
    return of.segments.empty() ? of.end : of.segments[0].begin;
}
// Whether a row ends there, with so many up to it.
bool ends_a_row(
  const range& of,
  std::uint32_t rows,
  model::range_logical_end offset) noexcept {
    return rows != 0 && of.segments[rows - 1].end == offset;
}
// The place of the row that begins there and is of that segment.
std::optional<std::uint32_t>
place_of(const range& of, const lost_segment& what) noexcept {
    const auto at = of.segments.ended_by(what.begin);
    if (
      at == of.segments.size() || of.segments[at].begin != what.begin
      || of.segments[at].segment != what.segment)
        return std::nullopt;
    return at;
}
bool is_active(const range& of, const lost_segment& what) noexcept {
    return of.active && of.active->segment == what.segment
           && of.active->origin == what.begin;
}

// Of a command that took records away, with the policy that the range has.
retention_record made_record(
  const range& of,
  model::log_index by,
  const command& what,
  retention_action action) noexcept {
    const auto& policy = of.policy.values();
    return {
      .action = action,
      .first = by,
      .last = by,
      .since = what.proposed_at,
      .until = what.proposed_at,
      .version = of.policy_version,
      .retention_time = policy.retention_time,
      .retention_bytes = policy.retention_bytes,
      .retry_window = policy.retry_window,
      .command = what.id,
      .reason = {},
      .by = {}};
}
decision told_of(
  command_kind kind,
  decision_reason reason,
  const range& of,
  const retention_record& record) noexcept {
    return {
      .kind = kind,
      .reason = reason,
      .range = of.id,
      .items = record.segments,
      .bytes = record.bytes,
      .from = record.from,
      .to = record.to};
}
// Nothing below `start` can be read from here on.
void raise_start(
  range& of, model::range_logical_end start, retention_record& record) {
    const auto before = of.segments.ended_by(of.begin);
    const auto after = of.segments.ended_by(start);
    record.segments = after - before;
    record.bytes = byte_count{
      of.segments.readable_from(before) - of.segments.readable_from(after)};
    record.from = std::exchange(of.begin, start);
    record.to = start;
}

// The range goes on from an end that was fixed: one that waited for that is
// sealed, or deleted if it was asked for.
void go_on(range& of, model::served_time at) noexcept {
    of.closed_segments = of.segments.size();
    if (of.active || of.state != state::sealing) return;
    of.state = of.deletion_asked ? state::deleting : state::sealed;
    of.deletion_asked = false;
    of.epoch = of.epoch.checked_successor().value();
    of.sealed_at = at;
    if (of.state == state::deleting) of.begin = of.end;
}
// One that is being deleted is gone with the last of its segments.
void drop_if_done(group_objects& of, const model::range_id& id) {
    const auto& left = *of.ranges.find(id);
    if (left.state == state::deleting && left.segments.empty())
        of.ranges.erase(id);
}

// What the row of one more segment takes, which is nothing while the last piece
// of the range's list has room. It is counted from when the segment is opened.
// Another such command that was accepted before changes nothing of it: this one
// goes only if the range still has the segment that it was judged by. Rows that
// are let go of in between give back more than it may add then.
byte_count one_more(const group_objects& of, const model::range_id& id) {
    const auto* found = of.ranges.find(id);
    if (!found) return {};
    const auto rows = found->closed_segments + (found->active ? 1U : 0U);
    return byte_count{
      manifest::charge(rows + 1).value() - manifest::charge(rows).value()};
}
} // namespace

range_step look(const group_objects& of, const seal_range& body) noexcept {
    const auto found = find(of, body.range);
    if (!found) return found.error();
    const auto& now = **found;
    return now.state == state::active ? goes(now.epoch.value() + 1)
                                      : stands(now.epoch.value());
}

range_step look(const group_objects& of, const delete_range& body) noexcept {
    const auto found = find(of, body.range);
    if (!found) return found.error();
    const auto& now = **found;
    if (now.state == state::deleting || now.deletion_asked)
        return stands(now.epoch.value());
    if (is_needed(of, now)) return refused_in(now);
    // While it is sealing it is only marked, and in no other state until its
    // end is fixed.
    return goes(now.epoch.value() + (now.state == state::sealing ? 0 : 1));
}

range_step
look(const group_objects& of, const update_range_policy& body) noexcept {
    const auto found = find(of, body.range);
    if (!found) return found.error();
    const auto& now = **found;
    // Nothing is decided by it any more in one that goes. One that the topic,
    // if that lies here, has left behind is not taken either: the later one is
    // owed, and nobody would have reserved what this one may need.
    const auto* topic = of.topics.find(now.topic);
    const bool overtaken = topic && body.version < topic->policy_version;
    return now.state == state::deleting || overtaken
               || body.version <= now.policy_version
             ? stands(now.policy_version.value())
             : goes(body.version.value());
}

range_step look(const group_objects& of, const open_segment& body) noexcept {
    const auto found = find(of, body.range);
    if (!found) return found.error();
    const auto& now = **found;
    // A copy of one that was applied finds its segment, though the range takes
    // no other by now.
    if (is_active(now, body.segment, body.generation))
        return stands(now.end.value());
    if (now.state != state::active) return refused_in(now);
    if (now.active || body.generation != now.next_generation)
        return refused_as_old(now);
    if (body.origin != now.end) return beyond(now.end);
    if (now.closed_segments + 1 > range_segments_max)
        return refused(manifest_full, 0);
    return goes(now.end.value());
}

range_step look(const group_objects& of, const begin_roll& body) noexcept {
    const auto found = find(of, body.range);
    if (!found) return found.error();
    const auto& now = **found;
    if (is_active(now, body.successor, body.successor_generation))
        return body.cut == now.active->origin ? stands(now.end.value())
                                              : beyond(now.active->origin);
    if (now.state != state::active) return refused_in(now);
    if (!is_active(now, body.active, body.active_generation))
        return refused_as_old(now);
    if (const auto least = least_end(now, now.active->origin); body.cut < least)
        return beyond(least);
    // One that ends where it began leaves no row.
    if (
      body.cut != now.active->origin
      && now.closed_segments + 2 > range_segments_max)
        return refused(manifest_full, 0);
    return goes(body.cut.value());
}

range_step look(const group_objects& of, const fail_roll& body) noexcept {
    const auto found = find(of, body.range);
    if (!found) return found.error();
    const auto& now = **found;
    if (now.active && now.active->segment == body.segment) {
        const auto least = least_end(now, now.active->origin);
        return body.end < least ? beyond(least) : goes(body.end.value());
    }
    // An end falls once, and only while nothing was built on it: a segment
    // opened after it holds what was acknowledged. Whoever still has the
    // range's segment for a successor to throw away is not told that it is
    // gone.
    const auto at = place_of_falling(now, body.segment);
    if (!at)
        return now.active && now.active->segment == body.successor
                 ? refused_in(now)
                 : stands(now.end.value());
    const auto& row = now.segments[*at];
    if (body.successor.is_nil() && body.end == row.end)
        return goes(body.end.value());
    if (body.successor != now.active->segment) return refused_as_old(now);
    if (const auto least = least_end(now, row.begin); body.end < least)
        return beyond(least);
    if (body.end > row.end) return beyond(row.end);
    return goes(body.end.value());
}

range_step look(const group_objects& of, const seal_segment& body) noexcept {
    const auto found = find(of, body.range);
    if (!found) return found.error();
    const auto& now = **found;
    // Its segments go as they are.
    if (now.state == state::deleting) return stands(now.end.value());
    if (is_active(now, body.segment, body.generation)) {
        // Whoever gives no reason believes that a roll ended it.
        if (body.reasons.empty()) return refused_as_old(now);
        if (body.begin != now.active->origin) return beyond(now.active->origin);
        const auto least = least_end(now, now.active->origin);
        return body.end < least ? beyond(least) : goes(body.end.value());
    }
    switch (state_of(now, body.generation)) {
    case generation_state::closed: {
        const auto& row = *now.segments.find(body.generation);
        if (row.segment != body.segment) break;
        // Wherever it ended, nobody reads it.
        if (row.state == closed_state::lost) return stands(now.end.value());
        if (row.begin != body.begin) return beyond(row.begin);
        if (row.end != body.end) return beyond(row.end);
        // It is sealed once, and every copy of it as the same.
        if (row.state == closed_state::sealed && row.facts != body.facts)
            return refused_in(now);
        return row.state == closed_state::closing ? goes(now.end.value())
                                                  : stands(now.end.value());
    }
    case generation_state::discarded:
    case generation_state::collected:
        return stands(now.end.value());
    case generation_state::active:
    case generation_state::unknown:
        break;
    }
    return refused_as_old(now);
}

range_step look(
  const group_objects& of,
  const expire_segments& body,
  model::served_time at) noexcept {
    const auto found = find(of, body.range);
    if (!found) return found.error();
    const auto& now = **found;
    if (body.start <= now.begin) return stands(now.begin.value());
    if (now.state == state::deleting) return refused_in(now);
    const auto passed = now.segments.ended_by(body.start);
    if (!ends_a_row(now, passed, body.start))
        return beyond(
          passed == 0 ? now.begin
                      : std::max(now.begin, now.segments[passed - 1].end));
    // What is opened after an end that falls would lie below the start.
    const auto fixed = fixed_segments(now);
    if (passed > fixed) return refused_in(now);
    // It was allowed when it was proposed, and time only grows: the policy
    // keeps more by now, or a loss left less of what it keeps.
    if (passed > allowed_by(now.policy, now.segments, fixed, at).segments())
        return refused(stale_epoch, now.policy_version.value());
    return goes(body.start.value());
}

range_step look(const group_objects& of, const trim_range& body) noexcept {
    const auto found = find(of, body.range);
    if (!found) return found.error();
    const auto& now = **found;
    if (body.before <= now.begin) return stands(now.begin.value());
    if (now.state == state::deleting) return refused_in(now);
    // No end is fixed below the start, so one above every end that there can be
    // would leave the range with none.
    const auto most = now.active ? furthest_end(*now.active) : now.end;
    return body.before > most ? beyond(most) : goes(body.before.value());
}

range_step
look(const group_objects& of, const segments_deleted& body) noexcept {
    const auto found = find(of, body.range);
    if (!found) return found.error();
    const auto& now = **found;
    if (body.through <= first_begin(now))
        return stands(first_begin(now).value());
    // The row of an end that may still fall is what that finds the successor
    // by, which goes with it.
    const auto passed = now.segments.ended_by(body.through);
    if (
      body.through > now.begin || !ends_a_row(now, passed, body.through)
      || passed > fixed_segments(now))
        return refused_in(now);
    return goes(body.through.value());
}

range_step look(const group_objects& of, const declare_lost& body) noexcept {
    const auto found = find(of, body.range);
    if (!found) return found.error();
    const auto& now = **found;
    if (now.state == state::deleting) return stands(now.end.value());
    bool any = false, active = false, last = false;
    for (const auto& one : body.segments) {
        if (is_active(now, one)) {
            active = true;
        } else if (const auto at = place_of(now, one)) {
            any |= now.segments[*at].state != closed_state::lost;
            last |= *at + 1 == now.segments.size();
        } else if (one.begin >= first_begin(now)) {
            return refused(not_found, 0);
        }
        // Its row went, and nobody reads it any more.
    }
    if (!active) return any ? goes(now.end.value()) : stands(now.end.value());
    // If the end of the one before it falls, nothing that this one holds was
    // acknowledged, and it goes with that and is no loss. An end that is fixed
    // over it could not fall any more, and what is above it would be missed.
    const bool may_fall = fixed_segments(now) != now.segments.size();
    if (may_fall && !last) return refused_in(now);
    return goes(furthest_end(*now.active).value());
}

byte_count growth(const group_objects& of, const open_segment& body) noexcept {
    return one_more(of, body.range);
}
byte_count growth(const group_objects& of, const begin_roll& body) noexcept {
    return one_more(of, body.range);
}
namespace {
byte_count record_growth(
  const group_objects& of,
  const model::range_id& id,
  const command_note& note) noexcept {
    const auto* found = of.ranges.find(id);
    return found ? one_record_more(*found, note.reason.size(), note.by.size())
                 : byte_count{};
}
} // namespace
byte_count
growth(const group_objects& of, const expire_segments& body) noexcept {
    return record_growth(of, body.range, {});
}
byte_count growth(const group_objects& of, const trim_range& body) noexcept {
    return record_growth(of, body.range, body.note);
}
byte_count growth(const group_objects& of, const declare_lost& body) noexcept {
    return record_growth(of, body.range, body.note);
}

void apply(
  group_objects& of,
  model::log_index by,
  const command& what,
  const seal_range& body) {
    if (!look(of, body).goes) return;
    of.ranges.change(body.range, by, [&](range& now) {
        now.state = state::sealing;
        if (now.active)
            now.epoch = now.epoch.checked_successor().value();
        else
            go_on(now, what.proposed_at);
    });
}

void apply(
  group_objects& of,
  model::log_index by,
  const command& what,
  const delete_range& body) {
    if (!look(of, body).goes) return;
    of.ranges.change(body.range, by, [&](range& now) {
        if (now.state == state::sealed) {
            now.state = state::deleting;
            now.epoch = now.epoch.checked_successor().value();
            now.begin = now.end;
            return;
        }
        now.deletion_asked = true;
        const bool was_active = std::exchange(now.state, state::sealing)
                                == state::active;
        if (!now.active)
            go_on(now, what.proposed_at);
        else if (was_active)
            now.epoch = now.epoch.checked_successor().value();
    });
    drop_if_done(of, body.range);
}

namespace {
range_segment made_active(
  const model::segment_id& segment,
  model::segment_generation generation,
  model::range_logical_end origin,
  const segment_limits& limits,
  model::log_index by) noexcept {
    return {
      .segment = segment,
      .generation = generation,
      .origin = origin,
      .opened = by,
      .maximum_data = limits.maximum_data,
      .maximum_lifetime = limits.maximum_lifetime,
      .retry_depth = limits.retry_depth};
}
// The active segment ends there. One that holds nothing leaves no row.
void close_active(
  range& of,
  model::range_logical_end end,
  end_reasons reasons,
  model::served_time at) {
    const auto active = *std::exchange(of.active, std::nullopt);
    if (end != active.origin)
        of.segments.close(
          {.segment = active.segment,
           .generation = active.generation,
           .begin = active.origin,
           .end = end,
           .ended_at = at,
           .facts = {},
           .reasons = reasons});
    of.end = end;
}
} // namespace

void apply(
  group_objects& of,
  model::log_index by,
  const command&,
  const update_range_policy& body) {
    if (!look(of, body).goes) return;
    of.ranges.change(body.range, by, [&](range& now) {
        now.policy_version = body.version;
        now.policy = body.policy;
    });
}

void apply(
  group_objects& of,
  model::log_index by,
  const command&,
  const open_segment& body) {
    if (!look(of, body).goes) return;
    of.ranges.change(body.range, by, [&](range& now) {
        now.active = made_active(
          body.segment, body.generation, body.origin, body.limits, by);
        now.next_generation = body.generation.checked_successor().value();
    });
}

namespace {
// Of a segment that could have gone on, why it did not.
std::optional<decision_reason> choice_of(end_reasons of) noexcept {
    // Those that none could have gone on from, and its range's end.
    constexpr std::uint16_t forced = 0x20ff;
    if ((of.bits() & forced) != 0) return std::nullopt;
    using enum end_reason;
    for (const auto& [reason, told] :
         {std::pair{idle_age, decision_reason::idle_age},
          std::pair{admin, decision_reason::admin},
          std::pair{policy, decision_reason::policy},
          std::pair{device_low, decision_reason::device_low},
          std::pair{device_stalled, decision_reason::device_stalled}})
        if (of.has(reason)) return told;
    return std::nullopt;
}
} // namespace

std::optional<decision> apply(
  group_objects& of,
  model::log_index by,
  const command& what,
  const begin_roll& body) {
    if (!look(of, body).goes) return std::nullopt;
    std::optional<decision> made;
    of.ranges.change(body.range, by, [&](range& now) {
        if (const auto why = choice_of(body.reasons))
            made = decision{
              .kind = command_kind::begin_roll,
              .reason = *why,
              .range = now.id,
              .items = 1,
              .bytes = {},
              .from = now.active->origin,
              .to = body.cut};
        close_active(now, body.cut, body.reasons, what.proposed_at);
        now.active = made_active(
          body.successor, body.successor_generation, body.cut, body.limits, by);
        now.next_generation
          = body.successor_generation.checked_successor().value();
        go_on(now, what.proposed_at);
    });
    return made;
}

void apply(
  group_objects& of,
  model::log_index by,
  const command& what,
  const fail_roll& body) {
    if (!look(of, body).goes) return;
    const auto why = body.failure == segment_failure::recovered
                       ? end_reason::recovered
                       : end_reason::failed;
    of.ranges.change(body.range, by, [&](range& now) {
        if (now.active->segment == body.segment) {
            close_active(now, body.end, end_reasons{why}, what.proposed_at);
        } else if (body.successor.is_nil()) {
            now.segments.shorten(body.end, why, what.proposed_at);
        } else {
            // Its successor's generation was given, and is no other's.
            now.active.reset();
            now.segments.shorten(body.end, why, what.proposed_at);
            now.end = body.end;
        }
        go_on(now, what.proposed_at);
    });
    drop_if_done(of, body.range);
}

void apply(
  group_objects& of,
  model::log_index by,
  const command& what,
  const seal_segment& body) {
    if (!look(of, body).goes) return;
    of.ranges.change(body.range, by, [&](range& now) {
        if (is_active(now, body.segment, body.generation))
            close_active(now, body.end, body.reasons, what.proposed_at);
        if (const auto at = now.segments.place_of(body.generation)) {
            now.segments.complete(*at, body.facts);
            now.last_append = std::max(now.last_append, body.facts.max_append);
        }
        go_on(now, what.proposed_at);
    });
    drop_if_done(of, body.range);
}

std::optional<decision> apply(
  group_objects& of,
  model::log_index by,
  const command& what,
  const expire_segments& body) {
    if (!look(of, body, what.proposed_at).goes) return std::nullopt;
    std::optional<decision> made;
    of.ranges.change(body.range, by, [&](range& now) {
        const auto rules = allowed_by(
          now.policy, now.segments, fixed_segments(now), what.proposed_at);
        const auto passed = now.segments.ended_by(body.start);
        auto record = made_record(now, by, what, retention_action::expired);
        record.by_time = passed <= rules.by_time;
        record.by_bytes = passed <= rules.by_bytes;
        raise_start(now, body.start, record);
        made = told_of(
          command_kind::expire_segments,
          !record.by_bytes  ? decision_reason::retention_time
          : !record.by_time ? decision_reason::retention_bytes
                            : decision_reason::retention_time_and_bytes,
          now,
          record);
        keep_record(now, std::move(record));
    });
    return made;
}

std::optional<decision> apply(
  group_objects& of,
  model::log_index by,
  const command& what,
  const trim_range& body) {
    if (!look(of, body).goes) return std::nullopt;
    std::optional<decision> made;
    of.ranges.change(body.range, by, [&](range& now) {
        auto record = made_record(now, by, what, retention_action::trimmed);
        record.reason = body.note.reason;
        record.by = body.note.by;
        raise_start(now, body.before, record);
        made = told_of(
          command_kind::trim_range,
          decision_reason::operator_request,
          now,
          record);
        keep_record(now, std::move(record));
    });
    return made;
}

void apply(
  group_objects& of,
  model::log_index by,
  const command&,
  const segments_deleted& body) {
    if (!look(of, body).goes) return;
    of.ranges.change(body.range, by, [&](range& now) {
        const auto rows = now.segments.ended_by(body.through);
        now.released_generation = now.segments[rows - 1].generation;
        now.segments.release(rows);
        now.closed_segments = now.segments.size();
    });
    drop_if_done(of, body.range);
}

std::optional<decision> apply(
  group_objects& of,
  model::log_index by,
  const command& what,
  const declare_lost& body) {
    if (!look(of, body).goes) return std::nullopt;
    std::optional<decision> made;
    of.ranges.change(body.range, by, [&](range& now) {
        auto record = made_record(now, by, what, retention_action::lost);
        record.reason = body.note.reason;
        record.by = body.note.by;
        for (const auto& one : body.segments) {
            if (is_active(now, one))
                close_active(
                  now,
                  furthest_end(*now.active),
                  end_reasons{end_reason::failed},
                  what.proposed_at);
            const auto at = place_of(now, one);
            if (!at || now.segments[*at].state == closed_state::lost) continue;
            const auto was = now.segments[*at];
            now.segments.lose(*at);
            // What is below the start had left already.
            if (was.end <= now.begin) continue;
            if (record.segments++ == 0) record.from = was.begin;
            record.to = was.end;
            if (was.state == closed_state::sealed)
                record.bytes = byte_count{
                  record.bytes.value() + was.facts.data.value()};
        }
        if (record.segments != 0) {
            made = told_of(
              command_kind::declare_lost,
              decision_reason::operator_request,
              now,
              record);
            keep_record(now, std::move(record));
        }
        go_on(now, what.proposed_at);
    });
    drop_if_done(of, body.range);
    return made;
}

} // namespace kwaque::metadata::detail
