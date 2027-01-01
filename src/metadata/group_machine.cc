#include "src/metadata/group_machine.h"

#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_table.h"
#include "src/metadata/state_account.h"
#include "src/metadata/state_load.h"
#include "src/metadata/state_walk.h"
#include "src/model/served_time.h"
#include "src/raft/journal_types.h"
#include "src/raft/single_voter.h"
#include "src/raft/snapshot_pages.h"
#include "src/raft/snapshot_source.h"
#include "src/runtime/error.h"
#include "src/runtime/time.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/util/defer.hh>

#include <fmt/format.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <expected>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>
#include <variant>

namespace kwaque::metadata {
namespace {
// Of a group that had no command.
class nothing final : public raft::snapshot_source {
public:
    [[nodiscard]] std::optional<raft::snapshot_objects> next() override {
        return std::nullopt;
    }
};
} // namespace

byte_count group_machine::at_rest(std::uint32_t groups) noexcept {
    return byte_count{
      groups
      * (bytes::charge(byte_count{sizeof(group)}).value()
         + detail::table_place_charge<raft::group_id>().value())};
}

group_machine::group& group_machine::at(const raft::group_id& id) {
    const auto held = groups_.lower_bound(id);
    if (held != groups_.end() && held->first == id) return *held->second;
    return put(std::make_unique<group>(id));
}
group_machine::group& group_machine::put(std::unique_ptr<group> made) {
    const auto id = made->objects.group;
    const auto [at, first] = groups_.try_emplace(id, std::move(made));
    KWAQUE_INVARIANT(
      invariant_id{"KQ-METADATA-GROUP-ONCE"},
      first,
      "a group was given a state beside the one that it has");
    state_.settle(0, at_rest(1).value());
    counts_ += at->second->objects.counts();
    plan({}, at->second->objects.planned(shards_));
    return *at->second;
}

std::expected<group_machine::grant_type, state_account::shortage>
group_machine::allow(raft::group_id id, const command& what) noexcept {
    const auto held = groups_.find(id);
    const auto adds = held == groups_.end()
                        ? growth(group_objects{id}, what)
                        : growth(held->second->objects, what);
    if (!adds.grows) return grant_type{state_.go_on(adds.most), {}};
    auto room = adds.makes_producer ? state_.grow_producer(adds.most)
                                    : state_.grow(adds.most);
    if (!room) return std::unexpected(room.error());
    return grant_type{std::move(*room), {}};
}

std::uint64_t group_machine::producers_over() const noexcept {
    const auto own = state_.producers_over();
    const auto for_others = state_.producers_before_others();
    if (for_others <= own) return own;
    const bool walked = std::ranges::any_of(groups_, [](const auto& one) {
        return one.second->objects.producers.walked();
    });
    return walked ? own : for_others;
}

planned_load group_machine::planned() const noexcept {
    auto all = planned_;
    all.own += at_rest(static_cast<std::uint32_t>(groups_.size())).value();
    return all;
}
planned_load group_machine::planned_with(
  raft::group_id id, const model::topic_policy& policy) const noexcept {
    const auto held = groups_.find(id);
    return held == groups_.end()
             ? group_objects{id}.planned_with(policy, shards_)
             : held->second->objects.planned_with(policy, shards_);
}
void group_machine::plan(
  const planned_load& before, const planned_load& now) noexcept {
    if (before == now) return;
    planned_ -= before;
    planned_ += now;
    if (tell_plan_) tell_plan_(plan_context_, planned());
}

void group_machine::serving() noexcept {
    for (const auto& [id, group] : groups_)
        if (group->objects.self)
            newest_ = std::max(newest_, group->objects.self->last_proposed_at);
    base_ = newest_;
    since_ = now_();
    serving_ = true;
}

model::served_time group_machine::served() const noexcept {
    KWAQUE_INVARIANT(
      invariant_id{"KQ-METADATA-SERVING"},
      serving_,
      "the time of a shard was asked for before it serves");
    const auto elapsed = now_().checked_elapsed_since(since_).value_or(
      runtime::monotonic_duration{});
    return base_.checked_add(elapsed).value_or(base_);
}

model::served_time
group_machine::next_stamp(const raft::group_id& id) const noexcept {
    constexpr runtime::monotonic_duration one{1};
    model::served_time last;
    if (const auto held = groups_.find(id); held != groups_.end()) {
        last = held->second->stamped;
        if (held->second->objects.self)
            last = std::max(last, held->second->objects.self->last_proposed_at);
    }
    return std::max(served(), last.checked_add(one).value_or(last));
}

void group_machine::stamp(const raft::log_command& of) noexcept {
    const auto at = next_stamp(of.group);
    if (const auto held = groups_.find(of.group); held != groups_.end())
        held->second->stamped = at;
    newest_ = std::max(newest_, at);
    KWAQUE_INVARIANT(
      invariant_id{"KQ-METADATA-STAMP"},
      stamp_command(of.data, at),
      "a command was proposed in more than one piece");
}

group_machine::result_type
group_machine::judge(raft::group_id id, command& what) const noexcept {
    what.proposed_at = next_stamp(id);
    const auto held = groups_.find(id);
    return held == groups_.end() ? metadata::judge(group_objects{id}, what)
                                 : metadata::judge(held->second->objects, what);
}

bool group_machine::changes(
  raft::group_id id, const command& what) const noexcept {
    const auto held = groups_.find(id);
    return held == groups_.end()
           || metadata::changes(held->second->objects, what);
}

bool changes_a_topic(command_kind kind) noexcept {
    switch (kind) {
    case command_kind::create_topic:
    case command_kind::seal_topic:
    case command_kind::topic_sealed:
    case command_kind::delete_topic:
    case command_kind::purge_topic:
    case command_kind::alter_topic_policy:
    case command_kind::seal_range:
    case command_kind::delete_range:
    case command_kind::update_range_policy:
        return true;
    default:
        return false;
    }
}

group_machine::about
group_machine::look_at(const group_objects& of, const command& what) noexcept {
    about found{
      .changes = metadata::changes(of, what),
      .topic = {},
      .name = {},
      .policy = {}};
    std::visit(
      [&]<typename Body>(const Body& body) {
          if constexpr (requires { body.topic; })
              found.topic = body.topic;
          else if constexpr (requires { body.range; }) {
              if (const auto* there = of.ranges.find(body.range))
                  found.topic = there->topic;
          }
      },
      what.body);
    if (std::holds_alternative<alter_topic_policy>(what.body))
        if (const auto* there = of.topics.find(found.topic))
            found.policy = there->policy;
    try {
        if (const auto* made = std::get_if<create_topic>(&what.body))
            found.name = made->name.text();
        else if (const auto* there = of.topics.find(found.topic))
            found.name = there->name.text();
    } catch (const std::bad_alloc&) {
        // It is told of by its identity.
    }
    return found;
}

group_machine::result_type
group_machine::apply(const raft::log_command& of) noexcept {
    const auto what = decode_command(of.data);
    result_type done;
    if (what) {
        auto& in = at(of.group);
        const auto before = in.objects.held();
        const auto planned = in.objects.planned(shards_);
        const auto producers = in.objects.producers.size();
        const auto counted = in.objects.counts();
        std::optional<about> told;
        if (serving_ && tell_commanded_ && changes_a_topic(kind_of(what->body)))
            told = look_at(in.objects, *what);
        std::optional<decision> decided;
        done = metadata::apply(in.objects, of.at.index, *what, &decided);
        state_.settle(before, in.objects.held());
        state_.settle_producers(producers, in.objects.producers.size());
        plan(planned, in.objects.planned(shards_));
        counts_ += in.objects.counts();
        counts_ -= counted;
        in.applied = of.at.index;
        const bool tells
          = told && done
            && (done->result == model::metadata_result::applied ? told->changes : done->result != model::metadata_result::same_request);
        if (tells)
            tell_commanded_(
              commanded_context_,
              {.group = of.group,
               .at = of.at.index,
               .what = *what,
               .answer = *done,
               .topic = told->topic,
               .name = told->name,
               .before = told->policy ? &*told->policy : nullptr});
        if (serving_) {
            if (decided && tell_decided_)
                tell_decided_(
                  decided_context_, of.group, of.at.index, *decided);
            const bool crowded = state_.producers_over() != 0
                                 || state_.producers_before_others() != 0;
            if (crowded && tell_crowded_) tell_crowded_(crowded_context_);
        }
    } else {
        done = std::unexpected(
          what.error().code() == errc::unsupported_format
            ? command_defect::unknown
            : command_defect::malformed);
    }
    if (done) {
        ++answered_.at(static_cast<std::size_t>(done->result));
        return done;
    }
    if (serving_) {
        // Nobody is answered, and no snapshot is taken of what comes after it.
        std::array<char, max_invariant_context_size> text;
        const auto written = fmt::format_to_n(
          text.data(),
          text.size(),
          "{} {} has at index {} a command that {}",
          of.group.kind == raft::group_kind::vnode ? "vnode" : "catalog",
          of.group.number,
          of.at.index.value(),
          to_string(done.error()));
        KWAQUE_INVARIANT(
          invariant_id{"KQ-METADATA-APPLY"},
          done.has_value(),
          std::string_view(text.data(), std::min(written.size, text.size())));
    }
    refuse({of.group, of.at.index, done.error()});
    return done;
}
void group_machine::refuse(refused_state why) noexcept {
    if (!refused_) refused_ = why;
}

std::unique_ptr<raft::snapshot_source> group_machine::walk(raft::group_id id) {
    const auto held = groups_.find(id);
    if (held == groups_.end()) return std::make_unique<nothing>();
    auto& of = *held->second;
    return std::make_unique<state_walk>(of.objects, state_, of.applied);
}

byte_count group_machine::state_bytes(raft::group_id id) const noexcept {
    const auto held = groups_.find(id);
    return held == groups_.end() ? byte_count{}
                                 : snapshot_bytes(held->second->objects);
}

seastar::future<runtime::result<void>>
group_machine::restore(raft::group_id id, raft::snapshot_pages& pages) {
    const auto as_of = pages.identity().last_index;
    auto made = std::make_unique<group>(id);
    made->applied = as_of;
    // Before the group that it fills.
    state_load load{made->objects, state_, as_of};
    // As much as is given back where it ends before it is whole.
    const auto left = seastar::defer(
      [this]() noexcept { most_read_ = most_read(); });
    std::optional<snapshot_defect> why;
    for (;;) {
        if (low_on_memory_())
            co_return runtime::failure(
              runtime::operation_error{
                errc::resource_exhausted, runtime::operation_kind::resource});
        const auto page = co_await pages.next();
        if (!page) co_return runtime::failure(page.error());
        if (!*page) break;
        // All are read whatever they hold: damage is told before it.
        if (!why) why = load.take((*page)->head, (*page)->objects);
    }
    if (!why) why = co_await load.finish();
    if (why) {
        refuse({id, as_of, *why});
    } else {
        put(std::move(made));
        load.keep();
    }
    co_return runtime::result<void>{};
}

const group_objects* group_machine::objects(raft::group_id id) const noexcept {
    const auto held = groups_.find(id);
    return held == groups_.end() ? nullptr : &held->second->objects;
}
const group_state* group_machine::find(raft::group_id id) const noexcept {
    const auto* held = objects(id);
    return held && held->self ? &*held->self : nullptr;
}

} // namespace kwaque::metadata
