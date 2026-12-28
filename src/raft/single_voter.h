#pragma once

#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/model/identity.h"
#include "src/model/outcome.h"
#include "src/raft/group_log.h"
#include "src/raft/journal.h"
#include "src/raft/journal_batch.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/journal_types.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/error.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/time.h"
#include "src/runtime/waiting.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/util/critical_alloc_section.hh>

#include <boost/intrusive/list.hpp>

#include <array>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

namespace kwaque::raft {

// A command on its way into a group's log. Its machine may still write what
// depends on its place there.
struct log_command final {
    group_id group;
    log_point at;
    bytes::fragmented_buffer& data;
};

// What the groups' logs drive. Every replica that applies the same commands in
// the same order comes to the same state, so what depends on a clock or on
// chance is in the command: stamp() writes it, once its place is known.
template<typename Machine>
concept log_machine = requires(Machine& machine, const log_command& command) {
    typename Machine::result_type;
    requires std::is_nothrow_move_constructible_v<
      typename Machine::result_type>;
    // As the command is accepted: neither suspends nor allocates.
    { machine.stamp(command) } noexcept -> std::same_as<void>;
    // Once it is committed, each once and in the order of its group's log. An
    // allocation that fails here ends the process: a command that one replica
    // applied and another did not is worse.
    {
        machine.apply(command)
    } noexcept -> std::same_as<typename Machine::result_type>;
};

// How a proposal ended with no result.
enum class proposal_end : std::uint8_t {
    // Before it was accepted: it never happened.
    refused,
    // Its caller's deadline or abort ended the wait for the result.
    left,
    // The journal failed before it was reported durable.
    lost
};
// One accepted is in the log, or is lost with the process: only its request ID
// tells.
struct unresolved_proposal final {
    runtime::operation_error cause;
    proposal_end end{proposal_end::refused};

    [[nodiscard]] constexpr bool accepted() const noexcept {
        return end != proposal_end::refused;
    }
};
// What the proposer is told. None for a proposal refused for what it is, or
// for want of memory, which are answers of their own.
[[nodiscard]] constexpr std::optional<model::proposer_outcome>
outcome_of(const unresolved_proposal& of) noexcept {
    using enum model::proposer_outcome;
    const auto code = of.cause.code();
    switch (of.end) {
    case proposal_end::lost:
        return closed_after_acceptance;
    case proposal_end::left:
        return code == errc::timed_out ? timed_out_after_acceptance
                                       : aborted_after_acceptance;
    case proposal_end::refused:
        break;
    }
    if (code == errc::timed_out) return timed_out_before_acceptance;
    if (code == errc::aborted) return aborted_before_acceptance;
    if (code == errc::closed) return closed_before_acceptance;
    return std::nullopt;
}

// Drives a shard's groups whose only voter is this replica: what is durable is
// committed. Consensus among several takes its place over the same journal.
//
// A proposal is a command, or one for each of two groups that are applied
// together or not at all. It is accepted in one step, which gives each command
// its index, its term and its stamp; from then on nothing its caller does
// changes what happens to it. One fiber applies what is durable, in the
// journal's order, from the bytes that were proposed.
template<log_machine Machine>
class single_voter final : public runtime::shard_affine {
public:
    using result_type = typename Machine::result_type;
    struct command final {
        group_log_ptr group;
        bytes::fragmented_buffer data;
    };
    struct results final {
        result_type first;
        std::optional<result_type> second{};
    };
    using answer = std::expected<results, unresolved_proposal>;

    // The journal's start, whose groups it has applied to `machine` as
    // replaying() does. `apply` is the group that commands are applied in.
    single_voter(
      Machine& machine,
      journal& log,
      model::broker_id broker,
      seastar::scheduling_group apply) noexcept
      : machine_(&machine)
      , log_(&log)
      , broker_(broker)
      , group_(apply) {}
    single_voter(const single_voter&) = delete;
    single_voter& operator=(const single_voter&) = delete;
    single_voter(single_voter&&) = delete;
    single_voter& operator=(single_voter&&) = delete;
    ~single_voter() {
        KWAQUE_INVARIANT(
          invariant_id{"KQ-SINGLE-VOTER-CLOSED"},
          accepted_.empty() && (!started_ || closed_),
          "a driver was destroyed before its close ended");
    }

    // For the read of the journal: applies every command it holds.
    [[nodiscard]] static journal_apply replaying(Machine& machine) {
        return
          [&machine](
            this auto,
            const group_log& group,
            log_index from,
            journal_entries& read) -> seastar::future<runtime::result<void>> {
              auto index = read.first_index().value();
              for (const auto& place : read.entries()) {
                  const log_index at{index++};
                  if (at < from || place.head.kind != entry_kind::command)
                      continue;
                  auto data = read.data(place);
                  if (!data)
                      co_return runtime::failure(
                        runtime::operation_error{
                          to_errc(data.error())
                            .value_or(errc::invariant_violation),
                          runtime::operation_kind::journal});
                  {
                      seastar::memory::scoped_critical_alloc_section whole;
                      static_cast<void>(machine.apply(
                        {group.id(), {place.head.term, at}, *data}));
                  }
                  co_await seastar::coroutine::maybe_yield();
              }
              co_return runtime::result<void>{};
          };
    }

    // Takes the groups over in a term that no life had before. Refuses the
    // journal if a group has any member but its replica on this broker: what it
    // holds is then not known to be committed.
    [[nodiscard]] runtime::result<void> start() {
        assert_current();
        const auto groups = log_->groups();
        for (const auto& group : groups)
            if (!alone(*group))
                return runtime::failure(
                  runtime::operation_error{
                    errc::unsupported_format,
                    runtime::operation_kind::journal});
        for (const auto& group : groups) {
            const auto replica = group->state()->replica;
            group->open_with(
              {.term = term(),
               .vote = voter_key{broker_, replica},
               .commit = group->last_index(),
               .replica = replica});
        }
        started_ = true;
        applier_ = seastar::with_scheduling_group(
          group_, [this] { return apply_accepted(); });
        return {};
    }

    // Of every entry accepted in this life.
    [[nodiscard]] log_term term() const noexcept {
        return log_term{log_->start_number()};
    }

    // Answers what applying the command gave. A deadline or an abort before the
    // proposal is accepted ends it, one after that only the wait.
    [[nodiscard]] seastar::future<answer> propose(
      command one,
      journal_lane lane,
      seastar::abort_source* abort = nullptr,
      const runtime::deadlines_handle* deadlines = nullptr,
      std::optional<runtime::monotonic_time> deadline = std::nullopt) {
        return drive(
          std::move(one), std::nullopt, lane, abort, deadlines, deadline);
    }
    // For two different groups of the shard: nothing is applied between them.
    [[nodiscard]] seastar::future<answer> propose(
      command one,
      command other,
      journal_lane lane,
      seastar::abort_source* abort = nullptr,
      const runtime::deadlines_handle* deadlines = nullptr,
      std::optional<runtime::monotonic_time> deadline = std::nullopt) {
        return drive(
          std::move(one), std::move(other), lane, abort, deadlines, deadline);
    }

    // Accepts nothing more. Every proposal accepted is written, applied and
    // answered, and the journal is closed. Answers its first failure.
    [[nodiscard]] seastar::future<runtime::result<void>> close() {
        assert_current();
        closing_ = true;
        // It accepts nothing from this call on, so what is accepted is known.
        auto ended = co_await log_->close();
        changed_.signal();
        co_await std::exchange(applier_, seastar::make_ready_future<>());
        co_await proposals_.close();
        closed_ = true;
        co_return ended;
    }

private:
    struct slot;
    // The caller's side, in its frame.
    struct caller final {
        // Its own until it is accepted, then the driver's until it is applied.
        std::unique_ptr<slot> offered;
        slot* accepted{nullptr};
        std::optional<answer> told;
        runtime::waiter<answer> waits;
    };
    // A proposal from its making until it is applied.
    struct slot final
      : boost::intrusive::list_base_hook<
          boost::intrusive::link_mode<boost::intrusive::normal_link>> {
        slot(
          single_voter& of,
          caller& asks,
          command one,
          std::optional<command> other)
          : driver(&of)
          , from(&asks)
          , first(std::move(one))
          , second(std::move(other)) {
            append(first, views[0]);
            if (second) append(*second, views[1]);
            batch.on_accept(&single_voter::on_accepted, this);
        }
        void append(command& what, journal_entry_view& view) {
            view = {driver->term(), entry_kind::command, &what.data};
            batch.append(what.group, {&view, 1});
        }
        [[nodiscard]] log_command placed(command& what, std::size_t i) {
            return {what.group->id(), {driver->term(), index[i]}, what.data};
        }

        single_voter* driver;
        // None once it no longer waits.
        caller* from;
        command first;
        std::optional<command> second;
        std::array<journal_entry_view, 2> views;
        std::array<log_index, 2> index;
        journal_batch batch;
    };
    static_assert(
      sizeof(slot) - sizeof(journal_batch) <= 256
        && sizeof(slot) <= proposal_slot_bytes.value(),
      "a proposal takes more than the journal reserved for it");

    // Whether the group's only member is its replica on this broker.
    [[nodiscard]] bool alone(const group_log& group) const noexcept {
        const auto now = group.configuration_at(group.last_index());
        return now && (*now)->members().size() == 1
               && (*now)->voters().size() == 1
               && (*now)->voters().front()
                    == voter_key{broker_, group.state()->replica};
    }

    static void on_accepted(journal_batch& batch, void* context) noexcept {
        auto& of = *static_cast<slot*>(context);
        const auto changes = batch.changes();
        of.index[0] = changes[0].first;
        of.driver->machine_->stamp(of.placed(of.first, 0));
        if (of.second) {
            of.index[1] = changes[1].first;
            of.driver->machine_->stamp(of.placed(*of.second, 1));
        }
        of.from->accepted = of.from->offered.release();
        of.driver->accepted_.push_back(of);
        of.driver->changed_.signal();
    }

    seastar::future<answer> drive(
      command one,
      std::optional<command> other,
      journal_lane lane,
      seastar::abort_source* abort,
      const runtime::deadlines_handle* deadlines,
      std::optional<runtime::monotonic_time> deadline) {
        assert_current();
        const auto holder = proposals_.try_hold();
        if (!holder || closing_ || !started_) co_return refused(errc::closed);
        caller self;
        try {
            self.offered = std::make_unique<slot>(
              *this, self, std::move(one), std::move(other));
        } catch (const std::bad_alloc&) {
            co_return refused(errc::resource_exhausted);
        }
        const auto taken = co_await log_->propose(
          self.offered->batch, lane, abort, deadlines, deadline);
        if (!taken)
            co_return std::unexpected(unresolved_proposal{taken.error()});
        // It may have been applied before this went on.
        if (self.told) co_return std::move(*self.told);
        auto told = co_await self.waits.enlist(
          waiting_, abort, deadlines, deadline);
        if (told) co_return std::move(*told);
        if (self.accepted) self.accepted->from = nullptr;
        co_return std::unexpected(
          unresolved_proposal{told.error(), proposal_end::left});
    }
    [[nodiscard]] static answer refused(errc code) noexcept {
        return std::unexpected(
          unresolved_proposal{
            runtime::operation_error{code, runtime::operation_kind::journal}});
    }

    seastar::future<> apply_accepted() {
        for (;;) {
            while (accepted_.empty()) {
                if (closing_) co_return;
                co_await changed_.when();
            }
            // Reports come in the order of acceptance, and none but failures
            // after the first failure.
            auto& oldest = accepted_.front();
            const auto durable = co_await oldest.batch.reported();
            finish(oldest, durable ? applied(oldest) : unresolved(durable));
            co_await seastar::coroutine::maybe_yield();
        }
    }
    [[nodiscard]] static answer
    unresolved(const runtime::result<void>& failed) noexcept {
        return std::unexpected(
          unresolved_proposal{failed.error(), proposal_end::lost});
    }
    [[nodiscard]] answer applied(slot& of) noexcept {
        seastar::memory::scoped_critical_alloc_section whole;
        results given{machine_->apply(of.placed(of.first, 0))};
        if (of.second)
            given.second.emplace(machine_->apply(of.placed(*of.second, 1)));
        return given;
    }
    void finish(slot& of, answer given) noexcept {
        if (auto* asks = std::exchange(of.from, nullptr)) {
            asks->accepted = nullptr;
            if (asks->waits.waiting())
                static_cast<void>(asks->waits.tell(
                  runtime::result<answer>{std::in_place, std::move(given)}));
            else
                asks->told.emplace(std::move(given));
        }
        accepted_.pop_front();
        // Gives its units back.
        delete &of;
    }

    Machine* machine_;
    journal* log_;
    model::broker_id broker_;
    seastar::scheduling_group group_;
    boost::intrusive::list<slot, boost::intrusive::constant_time_size<false>>
      accepted_;
    boost::intrusive::
      list<runtime::waiter<answer>, boost::intrusive::constant_time_size<false>>
        waiting_;
    seastar::condition_variable changed_;
    seastar::future<> applier_{seastar::make_ready_future<>()};
    seastar::gate proposals_;
    bool started_{false}, closing_{false}, closed_{false};
};

} // namespace kwaque::raft
