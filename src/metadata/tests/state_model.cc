#include "src/metadata/tests/state_model.h"

#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_examine.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_manifest.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_topic.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/keyspace.h"
#include "src/model/metadata_group.h"
#include "src/model/outcome.h"
#include "src/model/topic_name.h"
#include "src/model/topic_policy.h"
#include "src/model/topic_state.h"
#include "src/model/vnode.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <limits>
#include <optional>
#include <string>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::metadata::testing {
namespace {
using enum model::metadata_result;
using state = model::topic_state;

command_answer said(model::metadata_result result, std::uint64_t number) {
    return command_answer::with(result, number);
}
command_answer illegal(state now) {
    return said(illegal_transition, static_cast<std::uint64_t>(now));
}
command_answer illegal(model::range_state now) {
    return said(illegal_transition, static_cast<std::uint64_t>(now));
}
constexpr std::uint64_t none = std::numeric_limits<std::uint64_t>::max();
// Where one that began there ends that is lost as it takes appends, which is no
// further than offsets go.
std::uint64_t lost_end(std::uint64_t begin) {
    return begin > none - segment_offsets_max ? none
                                              : begin + segment_offsets_max;
}

// Which commands they were is for the group's log to say. Without the times it
// is not known either what the policy's rules came to.
bool says(
  const retention_record& has,
  const state_model::modelled_record& meant,
  bool times) {
    const auto& policy = meant.policy;
    return has.action == meant.action && has.reason == meant.reason
           && has.by == meant.by && has.segments == meant.segments
           && has.bytes.value() == meant.bytes && has.from.value() == meant.from
           && has.to.value() == meant.to && has.version.value() == meant.version
           && has.retention_time == policy.retention_time
           && has.retention_bytes == policy.retention_bytes
           && has.retry_window == policy.retry_window && has.first <= has.last
           && (!times
               || (has.by_time == meant.by_time && has.by_bytes == meant.by_bytes
                   && has.since.nanoseconds() == meant.since
                   && has.until.nanoseconds() == meant.until
                   && has.command == meant.command));
}
} // namespace

bool state_model::is_mine(std::uint64_t hash) const {
    return model::vnode_of(ring_, hash) == number_;
}

std::optional<command_answer> state_model::remembered(
  const modelled_topic& of,
  const model::command_id& request,
  topic_change change) const {
    for (const auto& one : of.answers)
        if (one.request == request && one.change == change)
            return said(
              applied,
              change == topic_change::altered ? one.version : one.epoch);
    return std::nullopt;
}
void state_model::went(
  modelled_topic& of,
  state to,
  std::uint64_t at,
  std::optional<kept_answer> answer) {
    of.state = to;
    ++of.epoch;
    of.changed = at;
    if (!answer) return;
    answer->epoch = of.epoch;
    of.answers.push_back(*answer);
    if (of.answers.size() > 4) of.answers.erase(of.answers.begin());
}

std::optional<model::topic_id> state_model::named(
  const model::tenant_id& tenant, const std::string& name) const {
    for (const auto& [id, one] : topics_)
        if (
          one.state != state::deleting && one.tenant == tenant
          && one.name == name)
            return id;
    return std::nullopt;
}

command_verdict state_model::create(
  const model::command_id& request, const create_topic& of, std::uint64_t at) {
    const auto there = topics_.find(of.topic);
    // The same entry a second time.
    if (there != topics_.end() && there->second.creator == request)
        return command_answer::with(same_request, of.topic);
    const std::string name{of.name.text()};
    if (const auto holder = named(of.tenant, name))
        return topics_.at(*holder).creator == request
                 ? command_answer::with(same_request, *holder)
                 : said(name_taken, 0);
    if (there != topics_.end() || ranges_.contains(of.first_range))
        return std::unexpected(command_defect::taken_identity);
    topics_.emplace(
      of.topic,
      modelled_topic{
        of.tenant, name, request, of.policy, of.first_range, at, at});
    topics_.at(of.topic).largest
      = of.policy.values().maximum_batch_bytes.value();
    ranges_.emplace(of.first_range, modelled_range{of.topic, of.policy, at});
    return command_answer::with(applied, of.topic);
}

command_answer state_model::seal(
  const model::command_id& request,
  const model::topic_id& id,
  std::uint64_t expected,
  std::uint64_t at) {
    const auto found = topics_.find(id);
    if (found == topics_.end()) return said(not_found, 0);
    auto& of = found->second;
    if (auto before = remembered(of, request, topic_change::sealed))
        return *before;
    if (of.state == state::deleting) {
        // A seal may have been this one, once no seal is remembered.
        const bool known = std::ranges::any_of(of.answers, [](const auto& one) {
            return one.change == topic_change::sealed;
        });
        return of.was_sealed && !known ? said(outcome_unknown, of.epoch)
                                       : illegal(of.state);
    }
    if (of.state != state::active) return said(applied, of.epoch);
    if (expected != of.epoch) return said(stale_epoch, of.epoch);
    of.was_sealed = true;
    went(of, state::sealing, at, kept_answer{request, topic_change::sealed, 0});
    return said(applied, of.epoch);
}

command_answer
state_model::sealed(const model::topic_id& id, std::uint64_t at) {
    const auto found = topics_.find(id);
    if (found == topics_.end()) return said(not_found, 0);
    auto& of = found->second;
    if (of.state == state::active || of.state == state::deleting)
        return illegal(of.state);
    if (of.state == state::sealing) {
        const auto range = ranges_.find(of.range);
        if (
          range != ranges_.end()
          && (range->second.state == model::range_state::active || range->second.state == model::range_state::sealing))
            return illegal(of.state);
        went(of, state::sealed, at);
    }
    return said(applied, of.epoch);
}

command_answer state_model::remove(
  const model::command_id& request,
  const model::topic_id& id,
  std::uint64_t expected,
  std::uint64_t at) {
    const auto found = topics_.find(id);
    if (found == topics_.end()) return said(not_found, 0);
    auto& of = found->second;
    if (auto before = remembered(of, request, topic_change::deleted))
        return *before;
    if (of.state == state::deleting) return said(applied, of.epoch);
    if (expected != of.epoch) return said(stale_epoch, of.epoch);
    went(
      of, state::deleting, at, kept_answer{request, topic_change::deleted, 0});
    return said(applied, of.epoch);
}

command_answer state_model::purge(const model::topic_id& id) {
    const auto found = topics_.find(id);
    if (found == topics_.end()) return said(not_found, 0);
    if (
      found->second.state != state::deleting
      || ranges_.contains(found->second.range))
        return illegal(found->second.state);
    topics_.erase(found);
    return said(applied, 0);
}

command_answer state_model::alter(
  const model::command_id& request,
  const model::topic_id& id,
  std::uint64_t expected,
  const model::topic_policy& policy) {
    const auto found = topics_.find(id);
    if (found == topics_.end()) return said(not_found, 0);
    auto& of = found->second;
    if (auto before = remembered(of, request, topic_change::altered))
        return *before;
    // The version after the one that it names was made: by whom?
    const bool made = expected < of.version;
    const bool known = std::ranges::any_of(
      of.answers, [&](const auto& one) { return one.version == expected + 1; });
    if (made && !known) return said(outcome_unknown, of.version);
    if (of.state == state::deleting) return illegal(of.state);
    if (expected != of.version) return said(stale_epoch, of.version);
    ++of.version;
    of.policy = policy;
    of.largest = std::max(
      of.largest, policy.values().maximum_batch_bytes.value());
    of.answers.push_back(
      {request, topic_change::altered, of.epoch, of.version});
    if (of.answers.size() > 4) of.answers.erase(of.answers.begin());
    return said(applied, of.version);
}
command_answer
state_model::apply(const update_range_policy& what, std::uint64_t) {
    const auto found = ranges_.find(what.range);
    if (found == ranges_.end()) return said(not_found, 0);
    auto& of = found->second;
    const auto topic = topics_.find(of.topic);
    const bool overtaken = topic != topics_.end()
                           && what.version.value() < topic->second.version;
    if (
      of.state != model::range_state::deleting
      && what.version.value() > of.version && !overtaken) {
        of.version = what.version.value();
        of.policy = what.policy;
    }
    return said(applied, of.version);
}

state_model::modelled_segment* state_model::ended(
  modelled_range& of,
  std::uint64_t end,
  end_reasons reasons,
  bool by_roll,
  std::uint64_t at) {
    // Only the last roll may still fail.
    for (auto& one : of.segments)
        one.may_fall = false;
    of.end = end;
    if (of.segments.back().begin == end) {
        of.segments.pop_back();
        return nullptr;
    }
    auto& last = of.segments.back();
    last.end = end;
    last.ended = at;
    last.reasons = reasons;
    last.may_fall = by_roll;
    return &last;
}
void state_model::settle(const model::range_id& id, std::uint64_t at) {
    auto& of = ranges_.at(id);
    if (of.state != model::range_state::sealing || of.open()) return;
    ++of.epoch;
    of.ended = at;
    of.state = of.deletion_asked ? model::range_state::deleting
                                 : model::range_state::sealed;
    of.deletion_asked = false;
    if (of.state != model::range_state::deleting) return;
    of.begin = of.end;
    if (of.segments.empty()) ranges_.erase(id);
}

command_answer state_model::apply(const seal_range& what, std::uint64_t at) {
    const auto found = ranges_.find(what.range);
    if (found == ranges_.end()) return said(not_found, 0);
    auto& of = found->second;
    if (of.state != model::range_state::active) return said(applied, of.epoch);
    const auto after = of.epoch + 1;
    of.state = model::range_state::sealing;
    if (of.open())
        of.epoch = after;
    else
        settle(what.range, at);
    return said(applied, after);
}
command_answer state_model::apply(const delete_range& what, std::uint64_t at) {
    const auto found = ranges_.find(what.range);
    if (found == ranges_.end()) return said(not_found, 0);
    auto& of = found->second;
    if (of.state == model::range_state::deleting || of.deletion_asked)
        return said(applied, of.epoch);
    // Its topic goes first.
    if (
      const auto topic = topics_.find(of.topic);
      topic != topics_.end() && topic->second.state != state::deleting)
        return illegal(of.state);
    if (of.state == model::range_state::sealing) {
        of.deletion_asked = true;
        return said(applied, of.epoch);
    }
    const auto after = of.epoch + 1;
    if (of.state == model::range_state::sealed) {
        of.epoch = after;
        of.state = model::range_state::deleting;
        of.begin = of.end;
        if (of.segments.empty()) ranges_.erase(found);
        return said(applied, after);
    }
    of.state = model::range_state::sealing;
    of.deletion_asked = true;
    if (of.open())
        of.epoch = after;
    else
        settle(what.range, at);
    return said(applied, after);
}
command_answer state_model::apply(const open_segment& what, std::uint64_t) {
    const auto found = ranges_.find(what.range);
    if (found == ranges_.end()) return said(not_found, 0);
    auto& of = found->second;
    const auto generation = what.generation.value();
    const auto* open = of.open();
    if (open && open->id == what.segment && open->generation == generation)
        return said(applied, of.end);
    if (of.state != model::range_state::active) return illegal(of.state);
    if (open) return said(stale_epoch, of.next);
    if (generation != of.next) return said(stale_epoch, of.next);
    if (what.origin.value() != of.end) return said(out_of_range, of.end);
    ++of.next;
    of.segments.push_back({what.segment, generation, of.end, what.limits});
    return said(applied, of.end);
}
command_answer state_model::apply(const begin_roll& what, std::uint64_t at) {
    const auto found = ranges_.find(what.range);
    if (found == ranges_.end()) return said(not_found, 0);
    auto& of = found->second;
    const auto* open = of.open();
    const auto is_open =
      [&](const model::segment_id& id, model::segment_generation which) {
          return open && open->id == id && open->generation == which.value();
      };
    if (is_open(what.successor, what.successor_generation))
        return what.cut.value() == open->begin
                 ? said(applied, of.end)
                 : said(out_of_range, open->begin);
    if (of.state != model::range_state::active) return illegal(of.state);
    if (!is_open(what.active, what.active_generation))
        return said(stale_epoch, of.next);
    // The range never ends below its start.
    if (
      const auto least = std::max(open->begin, of.begin);
      what.cut.value() < least)
        return said(out_of_range, least);
    ended(of, what.cut.value(), what.reasons, true, at);
    of.segments.push_back({what.successor, of.next++, of.end, what.limits});
    return said(applied, of.end);
}
command_answer state_model::apply(const fail_roll& what, std::uint64_t at) {
    const auto found = ranges_.find(what.range);
    if (found == ranges_.end()) return said(not_found, 0);
    auto& of = found->second;
    const auto end = what.end.value();
    const end_reasons why{
      what.failure == segment_failure::recovered ? end_reason::recovered
                                                 : end_reason::failed};
    if (const auto* open = of.open(); open && open->id == what.segment) {
        if (const auto least = std::max(open->begin, of.begin); end < least)
            return said(out_of_range, least);
        ended(of, end, why, false, at);
        settle(what.range, at);
        return said(applied, end);
    }
    const auto count = of.segments.size();
    const auto* open = of.open();
    if (
      !open || count < 2 || of.segments[count - 2].id != what.segment
      || !of.segments[count - 2].may_fall || of.segments[count - 2].sealed
      || of.segments[count - 2].lost)
        // The one that it wants gone is what the range has.
        return open && open->id == what.successor ? illegal(of.state)
                                                  : said(applied, of.end);
    auto& rolled = of.segments[count - 2];
    if (what.successor.is_nil() && end == *rolled.end) {
        rolled.may_fall = false;
        rolled.ended = at;
        rolled.reasons = end_reasons{
          static_cast<std::uint16_t>(rolled.reasons.bits() | why.bits())};
        return said(applied, end);
    }
    if (open->id != what.successor) return said(stale_epoch, of.next);
    if (const auto least = std::max(rolled.begin, of.begin); end < least)
        return said(out_of_range, least);
    if (end > *rolled.end) return said(out_of_range, *rolled.end);
    // Both ends as if there had been no roll.
    auto reasons = rolled.reasons;
    of.segments.pop_back();
    of.segments.back().end.reset();
    reasons.add(
      what.failure == segment_failure::recovered ? end_reason::recovered
                                                 : end_reason::failed);
    ended(of, end, reasons, false, at);
    settle(what.range, at);
    return said(applied, end);
}
command_answer state_model::apply(const seal_segment& what, std::uint64_t at) {
    const auto found = ranges_.find(what.range);
    if (found == ranges_.end()) return said(not_found, 0);
    auto& of = found->second;
    if (of.state == model::range_state::deleting) return said(applied, of.end);
    const auto generation = what.generation.value();
    if (generation >= of.next) return said(stale_epoch, of.next);
    const auto one = std::ranges::find(
      of.segments, generation, &modelled_segment::generation);
    // It held nothing, or went long ago.
    if (one == of.segments.end()) return said(applied, of.end);
    if (one->id != what.segment || (!one->end && what.reasons.empty()))
        return said(stale_epoch, of.next);
    if (one->lost) return said(applied, of.end);
    if (one->begin != what.begin.value()) return said(out_of_range, one->begin);
    if (one->end.value_or(what.end.value()) != what.end.value())
        return said(out_of_range, *one->end);
    if (!one->end && what.end.value() < of.begin)
        return said(out_of_range, of.begin);
    if (one->sealed)
        return *one->sealed == what.facts ? said(applied, of.end)
                                          : illegal(of.state);
    auto* row = &*one;
    if (!one->end) row = ended(of, what.end.value(), what.reasons, false, at);
    if (row) {
        row->sealed = what.facts;
        of.last_append = std::max(
          of.last_append, what.facts.max_append.unix_nanoseconds());
    }
    const auto end = of.end;
    settle(what.range, at);
    return said(applied, end);
}

std::size_t state_model::fixed(const modelled_range& of) {
    std::size_t count = 0;
    for (const auto& one : of.segments) {
        const bool falls = one.may_fall && !one.sealed && !one.lost
                           && of.open();
        if (!one.end || falls) break;
        ++count;
    }
    return count;
}
state_model::going
state_model::may_go(const modelled_range& of, std::uint64_t at) {
    const auto& kept = of.policy.values();
    going all;
    for (std::size_t i = 0; i != fixed(of); ++i) {
        const auto age = at - of.segments[i].ended;
        if (age < kept.retry_window.nanoseconds()) break;
        std::uint64_t after = 0;
        for (auto j = i + 1; j < of.segments.size(); ++j)
            after += of.segments[j].readable();
        if (age > kept.retention_time.nanoseconds()) all.by_time = i + 1;
        if (after >= kept.retention_bytes.value()) all.by_bytes = i + 1;
    }
    return all;
}
void state_model::say(modelled_range& of, modelled_record made) {
    made.version = of.version;
    made.policy = of.policy.values();
    std::vector<modelled_record> others;
    for (const auto& one : of.records) {
        if (
          std::tie(one.action, one.reason, one.by, one.version)
          != std::tie(made.action, made.reason, made.by, made.version)) {
            others.push_back(one);
            continue;
        }
        made.by_time = made.by_time || one.by_time;
        made.by_bytes = made.by_bytes || one.by_bytes;
        made.segments += one.segments;
        made.bytes += one.bytes;
        made.from = std::min(made.from, one.from);
        made.to = std::max(made.to, one.to);
        made.since = one.since;
    }
    others.push_back(std::move(made));
    if (others.size() > 4) others.erase(others.begin());
    of.records = std::move(others);
}
void state_model::raise(
  modelled_range& of, std::uint64_t to, modelled_record made) {
    made.from = of.begin;
    made.to = to;
    for (const auto& one : of.segments)
        if (one.end && *one.end > of.begin && *one.end <= to) {
            ++made.segments;
            made.bytes += one.readable();
        }
    of.begin = to;
    say(of, std::move(made));
}

command_answer state_model::apply(
  const expire_segments& what,
  std::uint64_t at,
  const model::command_id& command) {
    const auto found = ranges_.find(what.range);
    if (found == ranges_.end()) return said(not_found, 0);
    auto& of = found->second;
    const auto to = what.start.value();
    if (to <= of.begin) return said(applied, of.begin);
    if (of.state == model::range_state::deleting) return illegal(of.state);
    auto below = of.begin;
    std::size_t count = 0;
    for (const auto& one : of.segments)
        if (one.end && *one.end <= to) {
            below = std::max(below, *one.end);
            ++count;
        }
    if (below != to) return said(out_of_range, below);
    if (count > fixed(of)) return illegal(of.state);
    const auto allowed = may_go(of, at);
    if (count > std::max(allowed.by_time, allowed.by_bytes))
        return said(stale_epoch, of.version);
    raise(
      of,
      to,
      {.action = retention_action::expired,
       .by_time = count <= allowed.by_time,
       .by_bytes = count <= allowed.by_bytes,
       .since = at,
       .until = at,
       .command = command});
    return said(applied, to);
}
command_answer state_model::apply(
  const trim_range& what, std::uint64_t at, const model::command_id& command) {
    const auto found = ranges_.find(what.range);
    if (found == ranges_.end()) return said(not_found, 0);
    auto& of = found->second;
    const auto to = what.before.value();
    if (to <= of.begin) return said(applied, of.begin);
    if (of.state == model::range_state::deleting) return illegal(of.state);
    const auto* open = of.open();
    const auto most = open ? lost_end(open->begin) : of.end;
    if (to > most) return said(out_of_range, most);
    raise(
      of,
      to,
      {.action = retention_action::trimmed,
       .reason = what.note.reason,
       .by = what.note.by,
       .since = at,
       .until = at,
       .command = command});
    return said(applied, to);
}
command_answer state_model::apply(const segments_deleted& what, std::uint64_t) {
    const auto found = ranges_.find(what.range);
    if (found == ranges_.end()) return said(not_found, 0);
    auto& of = found->second;
    const auto through = what.through.value();
    const bool any = !of.segments.empty() && of.segments.front().end;
    const auto first = any ? of.segments.front().begin : of.end;
    if (through <= first) return said(applied, first);
    std::size_t count = 0;
    while (count != fixed(of) && *of.segments[count].end < through)
        ++count;
    if (
      count == fixed(of) || *of.segments[count].end != through
      || through > of.begin)
        return illegal(of.state);
    of.released = of.segments[count].generation;
    of.segments.erase(
      of.segments.begin(),
      of.segments.begin() + static_cast<std::ptrdiff_t>(count + 1));
    if (of.state == model::range_state::deleting && of.segments.empty())
        ranges_.erase(found);
    return said(applied, through);
}
command_answer state_model::apply(
  const declare_lost& what,
  std::uint64_t at,
  const model::command_id& command) {
    const auto found = ranges_.find(what.range);
    if (found == ranges_.end()) return said(not_found, 0);
    auto& of = found->second;
    if (of.state == model::range_state::deleting) return said(applied, of.end);
    const auto named = [&](const lost_segment& one) {
        return std::ranges::find_if(of.segments, [&](const auto& held) {
            return held.id == one.segment && held.begin == one.begin.value();
        });
    };
    const auto first = of.segments.empty() ? of.end : of.segments.front().begin;
    bool takes_appends = false, before_it = false;
    for (const auto& one : what.segments) {
        const auto held = named(one);
        // One that was let go of is lost to everybody.
        if (held == of.segments.end()) {
            if (one.begin.value() >= first) return said(not_found, 0);
            continue;
        }
        if (!held->end) takes_appends = true;
        before_it |= held + 1 != of.segments.end() && !(held + 1)->end;
    }
    // Whether anything in it was acknowledged is not known yet.
    const auto closed = of.segments.size() - (of.open() ? 1 : 0);
    if (takes_appends && !before_it && fixed(of) != closed)
        return illegal(of.state);
    modelled_record made{
      .action = retention_action::lost,
      .reason = what.note.reason,
      .by = what.note.by,
      .from = none,
      .since = at,
      .until = at,
      .command = command};
    for (const auto& one : what.segments) {
        const auto at_it = named(one);
        if (at_it == of.segments.end() || at_it->lost) continue;
        auto* held = &*at_it;
        if (!held->end)
            held = ended(
              of,
              lost_end(held->begin),
              end_reasons{end_reason::failed},
              false,
              at);
        // One that begins where all offsets end holds none.
        if (!held) continue;
        const auto bytes = held->readable();
        held->lost = true;
        if (*held->end <= of.begin) continue;
        ++made.segments;
        made.bytes += bytes;
        made.from = std::min(made.from, held->begin);
        made.to = std::max(made.to, *held->end);
    }
    if (made.segments != 0) say(of, std::move(made));
    const auto end = of.end;
    settle(what.range, at);
    return said(applied, end);
}

command_answer state_model::apply(const init_producer& what, std::uint64_t at) {
    const auto found = producers_.find(what.producer);
    const auto answer = [](producer_init how, const modelled_producer& of) {
        return command_answer::with(
          how,
          model::producer_epoch::make(of.epoch).value(),
          model::producer_epoch::make(of.last).value_or(
            model::producer_epoch{}));
    };
    if (found == producers_.end()) {
        if (!what.fresh) return said(unknown_producer, 0);
        const auto made = producers_.emplace(
          what.producer, modelled_producer{what.tenant, 1, 0, at});
        return answer(producer_init::made, made.first->second);
    }
    auto& of = found->second;
    if (what.fresh) return said(illegal_transition, 0);
    if (of.tenant != what.tenant) return said(unknown_producer, 0);
    const auto expected = what.expected.value();
    if (expected != 0 && expected == of.last) {
        of.active = at;
        return answer(producer_init::repeated, of);
    }
    if (expected != 0 && expected != of.epoch)
        return said(producer_fenced, of.epoch);
    of = {of.tenant, of.epoch + 1, expected, at};
    return answer(producer_init::bumped, of);
}
command_answer
state_model::apply(const expire_producers& what, std::uint64_t at) {
    const auto before = producers_.size();
    for (const auto& one : what.producers) {
        const auto found = producers_.find(one.producer);
        if (
          found != producers_.end() && found->second.epoch == one.epoch.value()
          && at - found->second.active >= what.idle.nanoseconds())
            producers_.erase(found);
    }
    return said(applied, before - producers_.size());
}
command_answer
state_model::apply(const producers_active& what, std::uint64_t at) {
    std::uint64_t there = 0;
    for (const auto& one : what.producers)
        if (
          const auto found = producers_.find(one); found != producers_.end()) {
            found->second.active = at;
            ++there;
        }
    return said(applied, there);
}

command_verdict state_model::apply(const command& of) {
    const auto at = of.proposed_at.nanoseconds();
    const auto refused = [](command_defect why) {
        return command_verdict{std::unexpected(why)};
    };
    const bool vnode = std::holds_alternative<vnode_bootstrap>(of.body);
    if (vnode || std::holds_alternative<catalog_bootstrap>(of.body)) {
        // A vnode is made by its own first command, and once.
        if (!vnode || std::get<vnode_bootstrap>(of.body).vnode != number_)
            return refused(command_defect::foreign_group);
        if (made_) return refused(command_defect::out_of_place);
        if (at == 0) return refused(command_defect::stale_stamp);
        made_ = std::get<vnode_bootstrap>(of.body).identity;
        newest_ = at;
        return command_answer{};
    }
    if (!made_) return refused(command_defect::out_of_place);
    if (at <= newest_) return refused(command_defect::stale_stamp);
    const auto told = std::visit(
      [&]<typename Body>(const Body& body) -> command_verdict {
          if constexpr (std::is_same_v<Body, create_topic>) {
              if (
                !is_mine(
                  model::key_hash(model::name_key{body.tenant, body.name}))
                || !is_mine(model::key_hash(body.topic))
                || !is_mine(model::key_hash(body.first_range)))
                  return refused(command_defect::foreign_group);
              return create(of.id, body, at);
          } else if constexpr (requires { body.range; }) {
              if (!is_mine(model::key_hash(body.range)))
                  return refused(command_defect::foreign_group);
              if constexpr (requires { apply(body, at, of.id); })
                  return apply(body, at, of.id);
              else
                  return apply(body, at);
          } else if constexpr (requires { body.producer; }) {
              if (!is_mine(model::key_hash(body.producer)))
                  return refused(command_defect::foreign_group);
              return apply(body, at);
          } else if constexpr (requires { body.producers; }) {
              for (const auto& one : body.producers) {
                  const auto id = [&] {
                      if constexpr (requires { one.producer; })
                          return one.producer;
                      else
                          return one;
                  }();
                  if (!is_mine(model::key_hash(id)))
                      return refused(command_defect::foreign_group);
              }
              return apply(body, at);
          } else if constexpr (requires { body.topic; }) {
              // One that remembers a request does so before all else.
              if (!is_mine(model::key_hash(body.topic)))
                  return refused(command_defect::foreign_group);
              if constexpr (std::is_same_v<Body, seal_topic>)
                  return seal(of.id, body.topic, body.expected.value(), at);
              else if constexpr (std::is_same_v<Body, delete_topic>)
                  return remove(of.id, body.topic, body.expected.value(), at);
              else if constexpr (std::is_same_v<Body, topic_sealed>)
                  return sealed(body.topic, at);
              else if constexpr (std::is_same_v<Body, alter_topic_policy>)
                  return alter(
                    of.id, body.topic, body.expected.value(), body.policy);
              else
                  return purge(body.topic);
          } else
              return command_answer{};
      },
      of.body);
    if (told) newest_ = at;
    return told;
}

void state_model::is_known_as(
  const model::topic_id& own, const model::topic_id& topic) {
    auto one = topics_.extract(own);
    if (one.empty()) return;
    if (
      const auto range = ranges_.find(one.mapped().range);
      range != ranges_.end())
        range->second.topic = topic;
    one.key() = topic;
    topics_.insert(std::move(one));
}

void state_model::range_is_known_as(
  const model::topic_id& topic, const model::range_id& range) {
    const auto of = topics_.find(topic);
    if (of == topics_.end() || of->second.range == range) return;
    if (auto one = ranges_.extract(of->second.range); !one.empty()) {
        one.key() = range;
        ranges_.insert(std::move(one));
    }
    of->second.range = range;
}

void state_model::is_seen_as(const group_objects& of) {
    of.topics.each(
      std::nullopt, [&](const model::topic_id& id, const topic& there) {
          if (topics_.contains(id)) return true;
          const auto own = std::ranges::find_if(topics_, [&](const auto& held) {
              const auto& one = held.second;
              return !of.topics.find(held.first)
                     && one.creator == there.creating_command
                     && one.name == there.name.text()
                     && one.state == there.state
                     && one.epoch == there.epoch.value();
          });
          if (own != topics_.end())
              is_known_as(model::topic_id{own->first}, id);
          return true;
      });
    of.ranges.each(
      std::nullopt, [&](const model::range_id& id, const range& there) {
          if (ranges_.contains(id)) return true;
          const auto own = std::ranges::find_if(ranges_, [&](const auto& held) {
              return !of.ranges.find(held.first)
                     && held.second.topic == there.topic;
          });
          if (own == ranges_.end()) return true;
          auto one = ranges_.extract(own);
          if (
            const auto topic = topics_.find(there.topic);
            topic != topics_.end() && topic->second.range == one.key())
              topic->second.range = id;
          one.key() = id;
          ranges_.insert(std::move(one));
          return true;
      });
}

std::string
state_model::differs_from(const group_objects& of, bool times) const {
    if (times && of.self.has_value() != made_.has_value())
        return "the group itself";
    if (times && !made_) return "";
    if (
      times
      && (of.self->identity != *made_ || of.self->last_proposed_at.nanoseconds() != newest_))
        return "the group's own state";
    if (
      of.topics.size() != topics_.size()
      || of.topic_ranges.size() != topics_.size())
        return "how many topics or rows there are";
    if (of.ranges.size() != ranges_.size()) return "how many ranges there are";
    std::size_t names = 0;
    for (const auto& [id, one] : topics_) {
        const auto* there = of.topics.find(id);
        if (!there) return "a topic that is not there";
        std::vector<kept_answer> answers;
        for (const auto& kept : there->answers) {
            answers.push_back(
              {kept.command,
               kept.change,
               kept.epoch.value(),
               kept.version.value()});
        }
        if (
          there->id != id || there->tenant != one.tenant
          || there->name.text() != one.name
          || there->creating_command != one.creator
          || there->policy_version.value() != one.version
          || !(there->policy == one.policy)
          || there->largest_batch.value() != one.largest)
            return "what a topic was made as, or its policy";
        if (there->state != one.state) return "a topic's state";
        if (there->epoch.value() != one.epoch) return "a topic's epoch";
        if (answers != one.answers) return "a topic's kept answers";
        if (
          times
          && (there->created_at.nanoseconds() != one.created
              || there->changed_at.nanoseconds() != one.changed))
            return "a topic's times";
        const auto* holder = of.names.find(there->key());
        if (one.state == state::deleting ? holder == there : holder != there)
            return "who has a name";
        names += one.state == state::deleting ? 0 : 1;

        const auto* row = of.topic_ranges.find({id, one.range});
        if (
          !row || row->place.retired || !row->place.parents[0].is_nil()
          || row->place.generation.value() != 1
          || row->routing_epoch.value() != 1
          || !(row->place.interval == model::keyspace_interval::root())
          || row->retired_at.is_valid()
          || (times && row->created_at.nanoseconds() != one.created))
            return "a topic's row of its range";
    }
    if (of.names.size() != names) return "how many names there are";
    planned_load ahead;
    for (const auto& [id, one] : topics_) {
        const auto range = ranges_.find(one.range);
        if (range == ranges_.end() || range->second.version >= one.version)
            continue;
        const auto now = range->second.state;
        if (
          now != model::range_state::active
          && now != model::range_state::sealing)
            continue;
        const auto has = segments_planned(range->second.policy);
        const auto comes = segments_planned(one.policy);
        if (comes <= has) continue;
        ahead += segments_charge(comes);
        ahead -= segments_charge(has);
    }
    if (of.ahead != ahead) return "what ranges are planned for";
    for (const auto& [id, one] : ranges_) {
        const auto* there = of.ranges.find(id);
        if (!there) return "a range that is not there";
        if (there->state != one.state) return "a range's state";
        if (there->epoch.value() != one.epoch) return "a range's epoch";
        if (
          there->begin.value() != one.begin || there->end.value() != one.end
          || there->next_generation.value() != one.next)
            return "where a range begins or ends";
        if (
          there->id != id || there->topic != one.topic
          || !(there->policy == one.policy) || there->generation.value() != 1
          || there->routing_epoch.value() != 1
          || there->policy_version.value() != one.version
          || !(there->interval == model::keyspace_interval::root())
          || there->parents != decltype(there->parents){}
          || there->children != decltype(there->children){}
          || there->deletion_asked != one.deletion_asked
          || there->released_generation.value() != one.released
          || there->last_append.unix_nanoseconds() != one.last_append
          || (times && (there->created_at.nanoseconds() != one.created || there->sealed_at.nanoseconds() != one.ended)))
            return "a range";
        const auto* open = one.open();
        if (there->active.has_value() != (open != nullptr))
            return "whether a range has an active segment";
        if (
          open
          && (there->active->segment != open->id || there->active->generation.value() != open->generation || there->active->origin.value() != open->begin || there->active->maximum_data != open->limits.maximum_data || there->active->maximum_lifetime != open->limits.maximum_lifetime || there->active->retry_depth != open->limits.retry_depth || there->active->opened.value() == 0))
            return "a range's active segment";
        const auto closed = one.segments.size() - (open ? 1 : 0);
        if (
          there->closed_segments != closed || there->segments.size() != closed)
            return "how many closed segments a range has";
        for (std::uint32_t i = 0; i != closed; ++i) {
            const auto& row = there->segments[i];
            const auto& meant = one.segments[i];
            if (
              row.segment != meant.id
              || row.generation.value() != meant.generation
              || row.begin.value() != meant.begin
              || row.end.value() != *meant.end || row.reasons != meant.reasons
              || row.state
                   != (meant.lost     ? closed_state::lost
                       : meant.sealed ? closed_state::sealed
                                      : closed_state::closing)
              || row.facts != meant.sealed.value_or(segment_facts{})
              || (times && row.ended_at.nanoseconds() != meant.ended))
                return "a closed segment";
        }
        if (fixed_segments(*there) != fixed(one))
            return "whether an end may fall";
        if (!std::ranges::equal(
              there->records,
              one.records,
              [&](const retention_record& has, const modelled_record& meant) {
                  return says(has, meant, times);
              }))
            return "why records left a range";
    }
    if (of.producers.size() != producers_.size())
        return "how many producers there are";
    for (const auto& [id, one] : producers_) {
        const auto* there = of.producers.find(id);
        if (!there) return "a producer that is not there";
        if (
          there->id != id || there->tenant != one.tenant
          || there->epoch.value() != one.epoch
          || there->last_epoch.value() != one.last
          || (times && there->active_at.nanoseconds() != one.active))
            return "a producer";
    }
    return "";
}

std::string state_model::key(std::uint64_t at) const {
    std::string all = made_ ? "+" : "-";
    const auto put = [&all](const auto& id) {
        for (const auto octet : id.bytes())
            all += static_cast<char>(octet);
    };
    const auto number = [&all](std::uint64_t value) {
        all += std::to_string(value);
        all += ',';
    };
    const auto policy = [&](const model::topic_policy& of) {
        const auto& values = of.values();
        number(values.set.bits());
        for (std::size_t i = 0; i != model::policy_field_count; ++i)
            number(values.number(static_cast<model::policy_field>(i)));
    };
    for (const auto& [id, one] : topics_) {
        all += 't';
        put(id);
        put(one.creator);
        put(one.range);
        all += one.name;
        all += static_cast<char>('0' + static_cast<int>(one.state));
        all += static_cast<char>('0' + one.epoch);
        all += one.was_sealed ? 's' : 'n';
        for (const auto& kept : one.answers) {
            put(kept.request);
            all += kept.change == topic_change::sealed    ? 'S'
                   : kept.change == topic_change::deleted ? 'D'
                                                          : 'A';
            all += static_cast<char>('0' + kept.epoch);
            number(kept.version);
        }
        number(one.version);
        number(one.largest);
        policy(one.policy);
    }
    for (const auto& [id, one] : ranges_) {
        all += 'r';
        put(id);
        put(one.topic);
        number(static_cast<std::uint64_t>(one.state));
        number(one.deletion_asked ? 1 : 0);
        number(one.version);
        policy(one.policy);
        for (const auto value : {one.epoch, one.begin, one.end, one.next})
            number(value);
        number(static_cast<std::uint64_t>(one.last_append));
        for (const auto& segment : one.segments) {
            put(segment.id);
            number(segment.generation);
            number(segment.begin);
            number(segment.end.value_or(none));
            number(segment.reasons.bits());
            // Of the last alone does it say anything still.
            const bool falls = segment.may_fall && one.open()
                               && &segment + 1 == one.open();
            // Whether its records are older than they are kept.
            const bool old
              = segment.end
                && at - segment.ended
                     > one.policy.values().retention_time.nanoseconds();
            number(
              (old ? 8 : 0) + (segment.lost ? 4 : 0) + (falls ? 2 : 0)
              + (segment.sealed ? 1 : 0));
        }
        number(one.released);
        // Of what they come to nothing depends.
        for (const auto& record : one.records) {
            all += record.reason;
            number(record.version);
            number(static_cast<std::uint64_t>(record.action));
        }
    }
    for (const auto& [id, one] : producers_) {
        all += 'p';
        put(id);
        put(one.tenant);
        number(one.epoch);
        number(one.last);
        // As the least time says that some may go after.
        number(at - one.active >= least_idle_time.nanoseconds() ? 1 : 0);
    }
    return all;
}

void state_model::examined(
  std::vector<examined_fault>& faults, std::vector<examined_step>& owed) const {
    const model::group_id group{model::group_kind::vnode, number_};
    for (const auto& [id, one] : topics_) {
        using ranges = model::range_state;
        const auto found = ranges_.find(one.range);
        const bool there = found != ranges_.end();
        const auto now = there ? found->second.state : ranges::deleting;
        const bool asked = there && found->second.deletion_asked;
        // One that was made under an identity that a row still names.
        if (there && found->second.topic != id) {
            faults.push_back({relation::description, group, id, one.range});
        }
        if (
          there
          && (found->second.version > one.version || (found->second.version == one.version && !(found->second.policy == one.policy))))
            faults.push_back({relation::policy, group, id, one.range});
        const bool takes_appends = now == ranges::active
                                   || now == ranges::sealing;
        if (one.state == state::deleting) {
            if (!there)
                owed.push_back({workflow_step::purge_topic, id, {}});
            else if (now != ranges::deleting && !asked)
                owed.push_back({workflow_step::delete_range, id, one.range});
            continue;
        }
        if (!there)
            faults.push_back({relation::listed, group, id, one.range});
        else if (
          asked || now == ranges::deleting
          || (one.state == state::active && now != ranges::active)
          || (one.state == state::sealed && takes_appends))
            faults.push_back({relation::state, group, id, one.range});
        // Before all else, a range takes the policy that its topic has.
        if (
          there && now != ranges::deleting
          && found->second.version < one.version)
            owed.push_back({workflow_step::update_range_policy, id, one.range});
        else if (one.state != state::active && there && now == ranges::active)
            owed.push_back({workflow_step::seal_range, id, one.range});
        if (one.state == state::sealing && !(there && takes_appends))
            owed.push_back({workflow_step::topic_sealed, id, {}});
    }
}

} // namespace kwaque::metadata::testing
