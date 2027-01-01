#include "src/metadata/proposer.h"

#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/metadata/apply.h"
#include "src/metadata/capacity.h"
#include "src/metadata/commands.h"
#include "src/metadata/group_machine.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_topic.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/outcome.h"
#include "src/model/topic_name.h"
#include "src/raft/journal.h"
#include "src/raft/single_voter.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>

#include <expected>
#include <new>
#include <optional>
#include <string_view>
#include <utility>

namespace kwaque::metadata {

std::string_view to_string(short_of what) noexcept {
    switch (what) {
    case short_of::state:
        return "state";
    case short_of::reservations:
        return "reservations";
    case short_of::proposal:
        return "proposal";
    }
    return "unknown";
}

command_answer proposer::told(
  command_kind kind,
  command_answer answer,
  runtime::monotonic_time offered,
  short_of what) noexcept {
    assert_current();
    using enum model::metadata_result;
    const bool done = answer.result == applied || answer.result == same_request;
    ++(done ? counts_.done : counts_.refused);
    counts_.nanoseconds += now()
                             .checked_elapsed_since(offered)
                             .value_or(runtime::monotonic_duration{})
                             .nanoseconds();
    if (answer.result == metadata_exhausted) {
        ++counts_.exhausted;
        if (with_.exhausted) with_.exhausted(kind, what, answer);
    }
    return answer;
}

seastar::future<command_outcome> proposer::commit(
  model::group_id to,
  command_body body,
  std::optional<model::command_id> id,
  proposal_terms terms,
  reservations::ticket_ptr reserved,
  std::optional<runtime::monotonic_time> offered) {
    assert_current();
    const auto since = offered.value_or(now());
    const auto kind = kind_of(body);
    auto lacking = short_of::state;
    auto outcome = co_await propose(
      to, std::move(body), id, terms, std::move(reserved), lacking);
    if (outcome) co_return told(kind, *outcome, since, lacking);
    co_return outcome;
}

seastar::future<command_outcome> proposer::propose(
  model::group_id to,
  command_body body,
  std::optional<model::command_id> id,
  proposal_terms terms,
  reservations::ticket_ptr reserved,
  short_of& lacking) {
    assert_current();
    const auto lane = traits_of(kind_of(body)).grows
                        ? raft::journal_lane::ordinary
                        : raft::journal_lane::freeing;
    std::optional<driver::command> proposed;
    // For want of what the proposal itself takes. Only what comes before its
    // acceptance asks for any.
    const auto refused_memory = [&lacking] {
        lacking = short_of::proposal;
        return command_answer::exhausted(raft::proposal_slot_bytes, {});
    };
    try {
        command what{
          .id = id ? *id : mint<model::command_id>(),
          // Its own is set as it is accepted.
          .proposed_at = {},
          .wall_at = with_.wall_clock(),
          .body = std::move(body)};
        const auto judged = machine_.judge(to, what);
        // Whoever routes and mints made one that no proposer makes.
        KWAQUE_INVARIANT(
          invariant_id{"KQ-METADATA-PROPOSAL"},
          judged.has_value(),
          to_string(judged ? command_defect{} : judged.error()));
        if (
          judged->result != model::metadata_result::applied
          || !machine_.changes(to, what))
            co_return *judged;
        auto room = machine_.allow(to, what);
        if (!room)
            co_return command_answer::exhausted(
              room.error().needed, room.error().left);
        room->reserved = std::move(reserved);
        auto group = log_.group(to);
        auto data = encode_command(what);
        KWAQUE_INVARIANT(
          invariant_id{"KQ-METADATA-COMMAND"},
          data || data.error().code() == errc::resource_exhausted,
          "a command was proposed that cannot be written");
        if (!group || !data) co_return refused_memory();
        proposed.emplace(std::move(*group), std::move(*data), std::move(*room));
    } catch (const std::bad_alloc&) {
        co_return refused_memory();
    }
    auto told = co_await driver_.propose(
      std::move(*proposed), lane, terms.abort, terms.deadline);
    if (told) co_return std::move(**told);
    if (const auto end = raft::outcome_of(told.error()))
        co_return std::unexpected(*end);
    KWAQUE_INVARIANT(
      invariant_id{"KQ-METADATA-PROPOSAL-SIZE"},
      told.error().cause.code() == errc::resource_exhausted,
      "a command was proposed that no write takes");
    co_return refused_memory();
}

std::optional<command_answer> proposer::named(
  model::group_id of,
  const model::name_key& name,
  const model::command_id& request) const noexcept {
    const auto* group = machine_.objects(of);
    return group ? name_answer(*group, name, request) : std::nullopt;
}
judged_alteration proposer::judge(
  model::group_id of,
  const topic_alteration& what,
  const model::topic_policy& defaults,
  const model::policy_limits& limits) const {
    const auto* group = machine_.objects(of);
    if (!group)
        return {
          .would = {
            .answer = command_answer::with(
              model::metadata_result::not_found, std::uint64_t{0})}};
    return judge_alteration(*group, what, defaults, limits, machine_.served());
}
command_answer proposer::room_for(model::group_id to, command_body body) {
    const auto room = machine_.allow(to, {.body = std::move(body)});
    return room ? command_answer{}
                : command_answer::exhausted(
                    room.error().needed, room.error().left);
}

seastar::future<std::optional<topic>>
proposer::read(model::group_id of, model::topic_id id) const {
    assert_current();
    const auto* group = machine_.objects(of);
    const auto* found = group ? group->topics.find(id) : nullptr;
    co_return found ? std::optional{*found} : std::nullopt;
}
seastar::future<std::optional<topic>>
proposer::read(model::group_id of, model::name_key name) const {
    assert_current();
    const auto* group = machine_.objects(of);
    const auto* found = group ? group->names.find(name) : nullptr;
    co_return found ? std::optional{*found} : std::nullopt;
}

} // namespace kwaque::metadata
