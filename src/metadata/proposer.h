#pragma once

#include "src/metadata/alteration.h"
#include "src/metadata/apply.h"
#include "src/metadata/capacity.h"
#include "src/metadata/commands.h"
#include "src/metadata/group_machine.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/state_account.h"
#include "src/model/identity.h"
#include "src/model/identity_mint.h"
#include "src/model/metadata_group.h"
#include "src/model/outcome.h"
#include "src/model/topic_name.h"
#include "src/model/topic_policy.h"
#include "src/raft/journal.h"
#include "src/raft/single_voter.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/time.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/util/noncopyable_function.hh>

#include <cstdint>
#include <expected>
#include <optional>
#include <span>
#include <string_view>

namespace kwaque::metadata {

// What a command was answered, or how its proposal ended with no answer.
using command_outcome = std::expected<command_answer, model::proposer_outcome>;

// Of the commands that a shard's groups answered since its start: those that
// were done or found done, those that were refused, of them the ones for want
// of memory, and the time from the offer of each to its answer. One whose
// proposal ended with no answer is not among them; if that was by the deadline
// of its caller, it is counted where it was asked.
struct command_counts final {
    std::uint64_t done{0}, refused{0}, exhausted{0}, timed_out{0},
      nanoseconds{0};
    bool operator==(const command_counts&) const = default;
};

// Which memory a command did not fit.
enum class short_of : std::uint8_t {
    // What the shard's state may hold.
    state,
    // What the broker's shards may be planned for.
    reservations,
    // What a proposal takes while it is on its way.
    proposal,
};
[[nodiscard]] std::string_view to_string(short_of) noexcept;

// Proposes commands to the groups of its shard, on that shard.
//
// A command is judged by the state that is applied before it is proposed, so
// one that would be refused writes nothing; and judged again as it is applied,
// since others were accepted in between. It waits for nothing that the journal
// does not make it wait for, has no order but the log's, and tries nothing
// again.
class proposer final : public runtime::shard_affine {
public:
    using driver = raft::single_voter<group_machine>;
    struct providers final {
        // For people: no rule of the metadata reads it.
        runtime::wall_time (*wall_clock)() noexcept;
        // Fills in what no other identity has.
        seastar::noncopyable_function<void(
          std::span<std::uint8_t, model::command_id::width>) noexcept>
          entropy;
        runtime::monotonic_time (*now)() noexcept;
        // Told of each that is refused for want of memory.
        seastar::noncopyable_function<void(
          command_kind, short_of, const command_answer&) noexcept>
          exhausted;
    };

    // All of them outlive it.
    proposer(
      group_machine& machine,
      raft::journal& log,
      driver& groups,
      providers with) noexcept
      : machine_(machine)
      , log_(log)
      , driver_(groups)
      , with_(std::move(with)) {}

    // By the client's request ID, or one of its own. All up to the journal's
    // wait is done in the caller's turn, so that commands proposed in one share
    // a write. What it reserved goes with it. Counted from now, or from when it
    // was offered to the shard.
    [[nodiscard]] seastar::future<command_outcome> commit(
      model::group_id,
      command_body,
      std::optional<model::command_id>,
      proposal_terms,
      reservations::ticket_ptr = {},
      std::optional<runtime::monotonic_time> offered = std::nullopt);
    // Counts one that was answered before there was anything to propose.
    command_answer told(
      command_kind,
      command_answer,
      runtime::monotonic_time offered,
      short_of = short_of::state) noexcept;
    void timed_out() noexcept { ++counts_.timed_out; }
    [[nodiscard]] runtime::monotonic_time now() const noexcept {
        return with_.now();
    }
    [[nodiscard]] const command_counts& counts() const noexcept {
        return counts_;
    }

    // What a request for a topic of that name is answered where there is one.
    [[nodiscard]] std::optional<command_answer> named(
      model::group_id,
      const model::name_key&,
      const model::command_id& request) const noexcept;
    // What one more topic of that group is planned for.
    [[nodiscard]] planned_load planned_with(
      model::group_id of, const model::topic_policy& policy) const noexcept {
        return machine_.planned_with(of, policy);
    }
    // What a change of a policy would come to now.
    [[nodiscard]] judged_alteration judge(
      model::group_id,
      const topic_alteration&,
      const model::topic_policy& defaults,
      const model::policy_limits&) const;
    // Whether the state has room for what the command adds: `applied`, or what
    // it lacks. Nothing is kept for it.
    [[nodiscard]] command_answer room_for(model::group_id, command_body);

    // The state that is applied is the committed one here, so what is read of
    // it was so after it was asked for. Another reader of the log would first
    // have to learn how far it is committed: these are where it would wait.
    // Each may throw what an allocation does.
    [[nodiscard]] seastar::future<std::optional<topic>>
      read(model::group_id, model::topic_id) const;
    [[nodiscard]] seastar::future<std::optional<topic>>
      read(model::group_id, model::name_key) const;

    template<typename Id>
    [[nodiscard]] Id mint() noexcept {
        drawing from{with_};
        return model::mint_object_id<Id>(from);
    }
    // One that lies in the vnode of a key of this hash, in every ring.
    template<typename Id>
    [[nodiscard]] seastar::future<Id> mint_near(std::uint64_t hash) {
        // Drawn from once, before this returns.
        drawing from{with_};
        return model::mint_object_id_near<Id>(from, hash);
    }

private:
    group_machine& machine_;
    raft::journal& log_;
    driver& driver_;
    struct drawing final {
        providers& from;
        void
        fill(std::span<std::uint8_t, model::command_id::width> into) noexcept {
            from.entropy(into);
        }
    };

    [[nodiscard]] seastar::future<command_outcome> propose(
      model::group_id,
      command_body,
      std::optional<model::command_id>,
      proposal_terms,
      reservations::ticket_ptr,
      short_of& lacking);

    providers with_;
    command_counts counts_;
};

} // namespace kwaque::metadata
