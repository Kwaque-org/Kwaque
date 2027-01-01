#pragma once

#include "src/base/units.h"
#include "src/metadata/apply.h"
#include "src/metadata/capacity.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/state_account.h"
#include "src/metadata/state_load.h"
#include "src/model/outcome.h"
#include "src/model/served_time.h"
#include "src/model/topic_policy.h"
#include "src/raft/journal_types.h"
#include "src/raft/single_voter.h"
#include "src/raft/snapshot_pages.h"
#include "src/raft/snapshot_source.h"
#include "src/runtime/error.h"
#include "src/runtime/time.h"

#include <seastar/core/future.hh>

#include <absl/container/btree_map.h>

#include <algorithm>
#include <array>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <variant>

namespace kwaque::metadata {

// A command that no proposer makes, or a snapshot that no broker writes, in
// what was committed.
struct refused_state final {
    raft::group_id group;
    // The command's, or the last that the snapshot holds.
    raft::log_index at;
    std::variant<command_defect, snapshot_defect> why;
};

// Whether a command is one that a client changes a topic by, or a step that the
// broker takes so that this comes to its end. What takes records away, and what
// a range's writer says, is told of as what it decided.
[[nodiscard]] bool changes_a_topic(command_kind) noexcept;
// Such a one, that was in its group's log, and what came of it there.
struct applied_command final {
    raft::group_id group;
    raft::log_index at;
    const command& what;
    command_answer answer;
    // Nil where it is not known here, as the name is empty.
    model::topic_id topic;
    std::string_view name;
    // Of an alteration that was applied, the policy before it; else null.
    const model::topic_policy* before{nullptr};
};

// The state of a shard's groups, as the driver of their logs makes it, and the
// time that the shard has served, by which their commands are stamped.
//
// That time is one for the shard: it goes on from the newest stamp that its
// logs hold, by the monotonic clock. So a start loses what passed since the
// shard's last command, and never counts what passed while it was down; and
// however the date is set, no age is more than what was served.
class group_machine final {
public:
    using result_type = command_verdict;
    // What goes with a command until it was applied or never will be: room for
    // what it may add, what it took of the ledger, and of a creation its name.
    struct grant_type final {
        state_account::promise room;
        reservations::ticket_ptr reserved;
    };
    using clock = runtime::monotonic_time (*)() noexcept;
    using memory_look = bool (*)() noexcept;
    using plan_change = void (*)(void* context, const planned_load&) noexcept;
    using commanded = void (*)(void* context, const applied_command&) noexcept;
    using decided = void (*)(
      void* context,
      const raft::group_id&,
      raft::log_index,
      const decision&) noexcept;
    using crowded = void (*)(void* context) noexcept;

    // `bound` is what the groups' state may hold in memory. What the logs
    // brought is held whatever it takes, and only commands are refused by it.
    // A snapshot is not read on where `low_on_memory` says that the shard has
    // little left. The broker has `shards`, each with a copy of what its topics
    // are found by.
    group_machine(
      clock now,
      byte_count bound,
      memory_look low_on_memory = []() noexcept { return false; },
      std::uint32_t shards = 1) noexcept
      : now_(now)
      , low_on_memory_(low_on_memory)
      , state_(bound, producer_charge())
      , shards_(shards) {}
    // What so many groups hold with nothing in them.
    [[nodiscard]] static byte_count at_rest(std::uint32_t groups) noexcept;

    // Every command that the logs held was applied, and this build's own are
    // from here on. So a defect ends the process now, where before it is kept
    // for whoever asks refused().
    void serving() noexcept;

    // At least a nanosecond above the group's command before it. Whoever
    // proposes to a group knows its state: its first command is applied before
    // there is a second.
    void stamp(const raft::log_command&) noexcept;
    result_type apply(const raft::log_command&) noexcept;
    // What the command would answer now, stamped as it would be.
    [[nodiscard]] result_type
    judge(raft::group_id, command& what) const noexcept;
    // Whether it has anything to do, where that is that it would be applied: by
    // the stamp that it was judged by.
    [[nodiscard]] bool changes(raft::group_id, const command&) const noexcept;
    // Room for what the command may add to the state, to be proposed with it;
    // or what it lacks.
    [[nodiscard]] std::expected<grant_type, state_account::shortage>
    allow(raft::group_id, const command& what) noexcept;

    [[nodiscard]] std::unique_ptr<raft::snapshot_source> walk(raft::group_id);
    [[nodiscard]] byte_count state_bytes(raft::group_id) const noexcept;
    [[nodiscard]] seastar::future<runtime::result<void>>
    restore(raft::group_id, raft::snapshot_pages&);

    // None before the group's first command.
    [[nodiscard]] const group_state* find(raft::group_id) const noexcept;
    [[nodiscard]] const group_objects* objects(raft::group_id) const noexcept;
    // What the logs and snapshots brought, or the state holds, at the most.
    [[nodiscard]] byte_count most_read() const noexcept {
        return std::max(most_read_, state_.held());
    }
    // The first of them, after which nothing here is to be used.
    [[nodiscard]] const std::optional<refused_state>& refused() const noexcept {
        return refused_;
    }
    // What the groups are planned to hold on a broker of so many shards, and
    // who is told of each change of it while commands are applied.
    [[nodiscard]] planned_load planned() const noexcept;
    // By how much that grows with one more topic of the group.
    [[nodiscard]] planned_load
    planned_with(raft::group_id, const model::topic_policy&) const noexcept;
    void tell_plan(plan_change with, void* context) noexcept {
        tell_plan_ = with;
        plan_context_ = context;
    }
    // Who is told of each command that decided something, once it is applied:
    // of none that the logs brought. The state has it by then, whatever
    // becomes of the telling.
    void tell_decisions(decided with, void* context) noexcept {
        tell_decided_ = with;
        decided_context_ = context;
    }
    // Who is told of each that changes a topic, once it is applied: of one that
    // changed something and of one that was refused, though it was not as it
    // was proposed. Of none that the logs brought.
    void tell_commands(commanded with, void* context) noexcept {
        tell_commanded_ = with;
        commanded_context_ = context;
    }
    // How many producers have to go before others have room. What goes while a
    // walk is open is kept for that, so then none makes room for the rest of
    // the state.
    [[nodiscard]] std::uint64_t producers_over() const noexcept;
    // Who is told, by a command applied while it serves, that some have to.
    void tell_crowded(crowded with, void* context) noexcept {
        tell_crowded_ = with;
        crowded_context_ = context;
    }
    // Each group that had a command.
    template<std::invocable<const raft::group_id&, const group_objects&> Take>
    void each(Take&& take) const {
        for (const auto& [id, one] : groups_)
            take(id, std::as_const(one->objects));
    }
    [[nodiscard]] const state_account& state() const noexcept { return state_; }
    [[nodiscard]] state_account& state() noexcept { return state_; }
    // What there is, beside the producers that the account counts.
    [[nodiscard]] const object_counts& counts() const noexcept {
        return counts_;
    }
    // While it serves: the time by which a command would be stamped now, and
    // the newest one that was.
    [[nodiscard]] model::served_time served() const noexcept;
    [[nodiscard]] model::served_time newest() const noexcept { return newest_; }
    // The commands that were answered so, those read back among them.
    [[nodiscard]] std::uint64_t
    answered(model::metadata_result with) const noexcept {
        return answered_.at(static_cast<std::size_t>(with));
    }

private:
    struct group final {
        explicit group(const raft::group_id& id) noexcept
          : objects{id} {}
        group_objects objects;
        // The newest that the objects are of.
        raft::log_index applied;
        // Of the newest command accepted, applied or not.
        model::served_time stamped;
    };
    // Apart, so that a group made beside others moves none of them.
    using groups = absl::btree_map<raft::group_id, std::unique_ptr<group>>;
    group& at(const raft::group_id& id);
    group& put(std::unique_ptr<group>);
    void plan(const planned_load& before, const planned_load& now) noexcept;
    void refuse(refused_state) noexcept;
    // What is known of a command before it is applied that is not after it.
    struct about final {
        bool changes{false};
        model::topic_id topic;
        std::string name;
        std::optional<model::topic_policy> policy;
    };
    [[nodiscard]] static about
    look_at(const group_objects&, const command&) noexcept;
    [[nodiscard]] model::served_time
    next_stamp(const raft::group_id&) const noexcept;

    clock now_;
    memory_look low_on_memory_;
    byte_count most_read_;
    state_account state_;
    groups groups_;
    std::uint32_t shards_;
    planned_load planned_;
    object_counts counts_;
    plan_change tell_plan_{nullptr};
    void* plan_context_{nullptr};
    commanded tell_commanded_{nullptr};
    void* commanded_context_{nullptr};
    decided tell_decided_{nullptr};
    void* decided_context_{nullptr};
    crowded tell_crowded_{nullptr};
    void* crowded_context_{nullptr};
    std::optional<refused_state> refused_;
    // Set by serving(): the newest stamp then, and when that was.
    bool serving_{false};
    model::served_time base_;
    runtime::monotonic_time since_;
    model::served_time newest_;
    std::array<
      std::uint64_t,
      static_cast<std::size_t>(model::metadata_result_last) + 1>
      answered_{};
};
static_assert(raft::log_machine<group_machine>);

} // namespace kwaque::metadata
