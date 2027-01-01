#pragma once

#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/metadata/alteration.h"
#include "src/metadata/apply.h"
#include "src/metadata/capacity.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/proposer.h"
#include "src/metadata/state_account.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/outcome.h"
#include "src/model/topic_name.h"
#include "src/model/topic_policy.h"
#include "src/model/vnode.h"
#include "src/raft/journal.h"
#include "src/runtime/cross_shard.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/error.h"
#include "src/runtime/shard_affinity.h"
#include "src/runtime/time.h"
#include "src/runtime/waiting.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/util/noncopyable_function.hh>

#include <boost/intrusive/list.hpp>

#include <algorithm>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::metadata {

// The shard of each vnode, by the groups that every shard's journal holds.
class vnode_routes final {
public:
    // `held` is the vnodes of each shard, in the order of the shards. Nothing
    // where one of the ring is held twice or by none.
    [[nodiscard]] static std::optional<vnode_routes> make(
      std::uint32_t ring_size,
      std::span<const std::vector<std::uint32_t>> held);

    [[nodiscard]] std::uint32_t ring_size() const noexcept {
        return static_cast<std::uint32_t>(shards_.size());
    }
    [[nodiscard]] model::group_id group_of(std::uint64_t hash) const noexcept {
        return {model::group_kind::vnode, model::vnode_of(ring_size(), hash)};
    }
    [[nodiscard]] std::uint32_t shard_of(model::group_id of) const noexcept {
        return shards_[of.number];
    }

private:
    explicit vnode_routes(std::vector<std::uint16_t> shards) noexcept
      : shards_(std::move(shards)) {}
    std::vector<std::uint16_t> shards_;
};

// A topic that a client asks for. A retry has the same request ID.
struct topic_creation final {
    model::command_id request;
    // The broker's default where a client names none.
    std::optional<model::tenant_id> tenant{};
    model::topic_name name;
    // Those that the request names are its own; the others are the broker's
    // defaults, brought into what those and its storage leave them.
    model::topic_policy_values policy{};
    command_note note{};
    // Only says whether it would be made.
    bool validate_only{false};
};
// A producer that a client begins to append with. One that it does not name is
// made; one that it names gets another epoch, so that whoever still has the one
// before it is fenced.
struct producer_start final {
    std::optional<model::producer_id> producer{};
    // The broker's default where a client names none.
    std::optional<model::tenant_id> tenant{};
    // The epoch that the client has, if it has any.
    std::optional<model::producer_epoch> expected{};
};
struct producer_answer final {
    model::producer_id producer;
    command_outcome outcome;
};
// A change that a client asks for of what is there, and a step that the broker
// takes by itself.
using change_body
  = std::variant<seal_topic, delete_topic, trim_range, declare_lost>;
using step_body = std::variant<
  topic_sealed,
  purge_topic,
  seal_range,
  delete_range,
  update_range_policy,
  open_segment,
  begin_roll,
  fail_roll,
  seal_segment,
  expire_segments,
  segments_deleted>;

using topic_found
  = std::expected<std::optional<topic>, model::proposer_outcome>;

// The service groups of the calls between shards. A call of one may wait for
// calls of those after it, and for none of its own or before it: two shards
// whose calls waited for calls of the same group would wait for each other for
// good once they had taken all the units there are between the two.
struct service_groups final {
    // What a client asks for that adds to the metadata, which may have to wait
    // for room. The rest would wait behind it for as long, with it what makes
    // the room.
    seastar::smp_service_group growth;
    // The other commands and the reads that a client asks for.
    seastar::smp_service_group requests;
    // Those that the broker takes by itself, and again apart from them the ones
    // that add to the metadata: a roll that waits for room must not keep back
    // the seal that makes it.
    seastar::smp_service_group step_growth;
    seastar::smp_service_group steps;
    // What a request has to have done on other shards, whose handlers call
    // nobody.
    seastar::smp_service_group installs;
    // What each has between any two shards, and as many of a shard with itself.
    struct units_a_pair final {
        std::uint32_t growth, requests, step_growth, steps, installs;
    } units;
};
// Of a group of so many for all of a shard's peers, as the calls' queues divide
// them.
[[nodiscard]] constexpr std::uint32_t
units_a_pair(std::uint32_t of_group, std::uint32_t shards) noexcept {
    const auto others = std::max(shards, 2U) - 1;
    return std::max(of_group, others) / others;
}

namespace detail {
[[nodiscard]] constexpr model::proposer_outcome
ended_before(const runtime::operation_error& why) noexcept {
    using enum model::proposer_outcome;
    return why.code() == errc::timed_out ? timed_out_before_acceptance
           : why.code() == errc::aborted ? aborted_before_acceptance
                                         : closed_before_acceptance;
}

// What is asked of a group's shard, how it is answered where the shard asked
// has no memory for it, and what is known of it once its caller has left.
struct commanding {
    // Whether its caller may go before it is answered.
    static constexpr bool may_leave = true;
    using answer = command_outcome;
    static answer without_memory() noexcept {
        return command_answer::exhausted(raft::proposal_slot_bytes, {});
    }
    static model::proposer_outcome
    left(const runtime::operation_error& why) noexcept {
        return *raft::outcome_of({why, raft::proposal_end::left});
    }
};
struct creating final : commanding {
    static constexpr bool grows() noexcept { return true; }
    [[nodiscard]] std::optional<command_kind> counts_as() const noexcept {
        if (what.validate_only) return std::nullopt;
        return command_kind::create_topic;
    }
    topic_creation what;
    model::tenant_id tenant;
    model::topic_policy policy;
};
struct altering final : commanding {
    using answer = alteration_outcome;
    static answer without_memory() noexcept {
        return altered_policy{
          .answer = command_answer::exhausted(raft::proposal_slot_bytes, {})};
    }
    static constexpr bool grows() noexcept { return false; }
    [[nodiscard]] std::optional<command_kind> counts_as() const noexcept {
        if (what.validate_only) return std::nullopt;
        return command_kind::alter_topic_policy;
    }
    // Its topic's.
    model::group_id group;
    topic_alteration what;
};
struct committing final : commanding {
    std::optional<model::command_id> request;
    // Its key's.
    model::group_id group;
    command_body body;
    [[nodiscard]] bool grows() const noexcept {
        return traits_of(kind_of(body)).grows;
    }
    [[nodiscard]] std::optional<command_kind> counts_as() const noexcept {
        return kind_of(body);
    }
};
// What changes nothing may as well never have been asked.
template<typename Answer>
struct looking {
    static constexpr bool may_leave = true;
    static constexpr bool grows() noexcept { return false; }
    static constexpr std::optional<command_kind> counts_as() noexcept {
        return std::nullopt;
    }
    using answer = Answer;
    // The registry has no code for this one: to its caller it is as if the
    // shard were not there.
    static answer without_memory() noexcept {
        return std::unexpected(
          model::proposer_outcome::closed_before_acceptance);
    }
    static model::proposer_outcome
    left(const runtime::operation_error& why) noexcept {
        return ended_before(why);
    }
};
struct finding final : looking<topic_found> {
    std::
      variant<model::topic_id, std::pair<model::tenant_id, model::topic_name>>
        key;
};
// Of the ledger's shard, by another or itself. Whoever asked is there until the
// answer: what the ledger took is to be known.
struct room_asked final
  : looking<std::expected<
      std::expected<void, state_account::shortage>,
      model::proposer_outcome>> {
    static constexpr bool may_leave = false;
    static answer without_memory() noexcept {
        return answer::value_type{
          std::unexpect, raft::proposal_slot_bytes, byte_count{}};
    }
    std::uint32_t by;
    planned_load load;
    bool take;
};
struct plan_told final : looking<std::expected<bool, model::proposer_outcome>> {
    static constexpr bool may_leave = false;
    std::uint32_t by;
    plan_change change;
};

// What crosses to another shard for a call: the services of all of them, whose
// address is the one shared part, and what is asked, by value.
template<typename Peers, typename Ask>
struct peer_call final {
    const Peers* peers;
    std::uint32_t to;
    Ask ask;
    std::optional<runtime::monotonic_time> deadline;
};
} // namespace detail

// Takes the metadata's commands and reads on any shard, and has each done on
// the shard of its key's group.
//
// Every answer is a value. A caller that leaves, by its deadline or its abort,
// ends its wait: before its call is under way nothing of it happens, and after
// that it runs to its end without it.
template<typename Shards>
class service final : public runtime::shard_affine {
public:
    // Of every shard, each slot written by its own; outlives them all.
    struct peers final {
        mutable std::vector<service*> at;
    };
    struct providers final {
        Shards* shards;
        const peers* others;
        service_groups groups;
        // Whoever calls, and from wherever.
        seastar::scheduling_group runs;
        runtime::deadlines_handle deadlines;
        vnode_routes routes;
        model::tenant_id default_tenant;
        // What the shards' storage decides of a policy.
        model::topic_policy defaults;
        byte_count maximum_batch;
        seastar::noncopyable_function<byte_count(byte_count segment)>
          empty_segment_takes;
        // What every shard has and is planned to hold at first, by its number:
        // the ledger's beginning.
        std::vector<capacity_ledger::shard> shards_held;
    };

    service(providers with, proposer& proposes)
      : with_(std::move(with))
      , here_(with_.shards->current())
      , proposer_(proposes)
      , reservations_(
          {.ask =
             [this](
               const planned_load& load,
               bool take,
               const proposal_terms& terms) noexcept {
                 return ask_ledger(load, take, terms);
             },
           .tell =
             [this](const plan_change& by) noexcept { return tell_ledger(by); },
           .deadlines = with_.deadlines},
          with_.shards_held.at(here_).planned) {
        const auto count = with_.shards->count();
        KWAQUE_INVARIANT(
          invariant_id{"KQ-METADATA-SERVICE-PEERS"},
          with_.others->at.size() == count && with_.shards_held.size() == count,
          "a shard's metadata service does not fit the broker's shards");
        if (here_ == ledger_shard) ledger_.emplace(with_.shards_held);
        pairs_.reserve(count);
        for (unsigned i = 0; i != count; ++i)
            pairs_.push_back(std::make_unique<pair>(with_.groups.units));
        with_.others->at[here_] = this;
    }
    ~service() {
        KWAQUE_INVARIANT(
          invariant_id{"KQ-METADATA-SERVICE-CLOSED"},
          closed_,
          "a shard's metadata service was destroyed before its close ended");
        with_.others->at[here_] = nullptr;
    }
    service(const service&) = delete;
    service& operator=(const service&) = delete;
    service(service&&) = delete;
    service& operator=(service&&) = delete;

    // Once every shard's groups take commands. Before that every call is
    // answered as closed.
    void open() {
        assert_current();
        if (refuses_) return;
        open_ = true;
        reservations_.start();
    }
    // Takes no more of what clients ask for, and ends those that are not under
    // way; the broker's own steps go on.
    void refuse_requests() noexcept {
        assert_current();
        refuses_ = true;
        for (auto& one : pairs_) {
            one->growth.broken();
            one->requests.broken();
        }
    }
    // The same of everything. What is under way goes on until it is answered,
    // which the driver's close brings about.
    void refuse() noexcept {
        refuse_requests();
        open_ = false;
        for (auto& one : pairs_) {
            one->step_growth.broken();
            one->steps.broken();
            one->installs.broken();
        }
    }
    // After the driver's close: every call that was under way is answered,
    // those of this shard's callers and those that it runs for others.
    [[nodiscard]] seastar::future<> close() noexcept {
        assert_current();
        refuse();
        co_await inside_.close();
        co_await reservations_.stop();
        closed_ = true;
    }

    // Answers `applied` with the topic's identity, or with none where it was
    // only to be validated: that it would be made, and not what of its policy
    // the broker would have filled in.
    [[nodiscard]] seastar::future<command_outcome>
    create(topic_creation what, proposal_terms terms = {}) {
        assert_current();
        constexpr auto kind = command_kind::create_topic;
        const bool counts = !what.validate_only;
        if (const auto bound = beyond(what.note))
            co_return out_of(kind, *bound, counts);
        if (what.request.is_nil() || (what.tenant && what.tenant->is_nil()))
            co_return out_of(kind, least_value, counts);
        const auto policy = model::resolve_policy(
          nullptr,
          what.policy,
          {},
          with_.defaults,
          {with_.maximum_batch, with_.empty_segment_takes});
        if (!policy)
            co_return refused(
              kind,
              command_answer::invalid(
                policy.error().field, policy.error().most),
              counts);
        const auto tenant = what.tenant.value_or(with_.default_tenant);
        const auto to = with_.routes.group_of(
          model::key_hash(model::name_key{tenant, what.name}));
        co_return co_await requested(
          to, detail::creating{{}, std::move(what), tenant, *policy}, terms);
    }
    // Answers with the policy that the topic has then. Its ranges take it after
    // that, one by one: until then each goes on by the one that it has.
    [[nodiscard]] seastar::future<alteration_outcome>
    alter(topic_alteration what, proposal_terms terms = {}) {
        assert_current();
        const auto bound = beyond(what.note);
        if (
          bound || what.request.is_nil() || what.topic.is_nil()
          || !what.expected.is_valid())
            co_return altered_policy{
              .answer = out_of(
                command_kind::alter_topic_policy,
                bound.value_or(least_value),
                !what.validate_only)};
        const auto to = with_.routes.group_of(model::key_hash(what.topic));
        co_return co_await requested(
          to, detail::altering{{}, to, std::move(what)}, terms);
    }
    [[nodiscard]] seastar::future<command_outcome> change(
      model::command_id request, change_body what, proposal_terms terms = {}) {
        assert_current();
        if (auto* lost = std::get_if<declare_lost>(&what))
            std::ranges::sort(lost->segments, {}, &lost_segment::begin);
        const auto bound = std::visit(
          [&](const auto& body) {
              return request.is_nil() ? std::optional{least_value}
                                      : beyond(body);
          },
          what);
        if (bound)
            co_return out_of(
              std::visit(
                [](const auto& body) { return kind_of(command_body{body}); },
                what),
              *bound);
        const auto to = group_of(what);
        co_return co_await requested(
          to,
          detail::committing{{}, request, to, widened(std::move(what))},
          terms);
    }
    // Answers with the producer's epoch and what was done for it. Whoever had
    // an epoch of one that was bumped is not fenced yet.
    [[nodiscard]] seastar::future<producer_answer>
    begin_producer(producer_start what, proposal_terms terms = {}) {
        assert_current();
        const bool fresh = !what.producer;
        const auto id = fresh ? proposer_.template mint<model::producer_id>()
                              : *what.producer;
        const auto tenant = what.tenant.value_or(with_.default_tenant);
        if (
          id.is_nil() || tenant.is_nil() || (fresh && what.expected)
          || (what.expected && !what.expected->is_valid()))
            co_return producer_answer{
              id, out_of(command_kind::init_producer, least_value)};
        const auto to = with_.routes.group_of(model::key_hash(id));
        co_return producer_answer{
          id,
          co_await requested(
            to,
            detail::committing{
              {},
              std::nullopt,
              to,
              init_producer{
                id,
                tenant,
                what.expected.value_or(model::producer_epoch{}),
                fresh}},
            terms)};
    }
    // By its client, which has nothing unresolved and does not come back.
    // Answers whether it went: its epoch may be another's by now.
    [[nodiscard]] seastar::future<command_outcome>
    close_producer(producer_at what, proposal_terms terms = {}) {
        assert_current();
        if (what.producer.is_nil() || !what.epoch.is_valid())
            co_return out_of(command_kind::expire_producers, least_value);
        const auto to = with_.routes.group_of(model::key_hash(what.producer));
        co_return co_await requested(
          to,
          detail::committing{
            {},
            std::nullopt,
            to,
            expire_producers{expiry_reason::closed, {}, {what}}},
          terms);
    }
    // Waits for as long as it takes, unless its caller gives it up.
    [[nodiscard]] seastar::future<command_outcome>
    step(step_body what, seastar::abort_source* abort = nullptr) {
        assert_current();
        const auto to = group_of(what);
        detail::committing ask{{}, std::nullopt, to, widened(std::move(what))};
        const bool grows = ask.grows();
        return call(
          with_.routes.shard_of(to),
          std::move(ask),
          grows ? &pair::step_growth : &pair::steps,
          grows ? with_.groups.step_growth : with_.groups.steps,
          {.abort = abort});
    }
    // As it is on the shard that has it, whichever shard asks.
    [[nodiscard]] seastar::future<topic_found>
    find(model::topic_id id, proposal_terms terms = {}) {
        assert_current();
        return requested(
          with_.routes.group_of(model::key_hash(id)),
          detail::finding{{}, id},
          terms);
    }
    [[nodiscard]] seastar::future<topic_found> find(
      std::optional<model::tenant_id> tenant,
      model::topic_name name,
      proposal_terms terms = {}) {
        assert_current();
        const auto of = tenant.value_or(with_.default_tenant);
        const auto to = with_.routes.group_of(
          model::key_hash(model::name_key{of, name}));
        return requested(
          to, detail::finding{{}, std::pair{of, std::move(name)}}, terms);
    }

    // Told of each change by the shard's state.
    void plan(const planned_load& now) noexcept { reservations_.plan(now); }
    [[nodiscard]] const reservations& on_their_way() const noexcept {
        return reservations_;
    }
    [[nodiscard]] const std::optional<capacity_ledger>&
    ledger() const noexcept {
        return ledger_;
    }
    // The calls that this shard made or runs and that have not ended, those
    // that their caller left among them.
    [[nodiscard]] std::size_t under_way() const noexcept {
        return inside_.get_count();
    }
    [[nodiscard]] const vnode_routes& routes() const noexcept {
        return with_.routes;
    }

private:
    static constexpr std::uint32_t ledger_shard = 0;

    struct pair final {
        explicit pair(const typename service_groups::units_a_pair& of) noexcept
          : growth(of.growth)
          , requests(of.requests)
          , step_growth(of.step_growth)
          , steps(of.steps)
          , installs(of.installs) {}
        runtime::unit_queue growth, requests, step_growth, steps, installs;
    };
    // A call that its caller may leave: held by both until each is done.
    template<typename Answer>
    struct flight final {
        std::optional<Answer> told;
        boost::intrusive::list<
          runtime::waiter<Answer>,
          boost::intrusive::constant_time_size<false>>
          list;
        runtime::waiter<Answer> waits;
    };

    // Of an identity or an epoch: none is zero.
    static constexpr std::uint64_t least_value = 1;
    [[nodiscard]] static std::optional<std::uint64_t>
    beyond(const command_note& of) noexcept {
        if (of.reason.size() > reason_bytes_max) return reason_bytes_max;
        if (of.by.size() > operator_bytes_max) return operator_bytes_max;
        return std::nullopt;
    }
    [[nodiscard]] static std::optional<std::uint64_t>
    beyond(const auto& of) noexcept {
        if constexpr (requires { of.expected; })
            if (!of.expected.is_valid()) return least_value;
        if constexpr (requires { of.segments; }) {
            if (of.segments.empty()) return least_value;
            if (of.segments.size() > lost_segments_max)
                return lost_segments_max;
            // In their order by now: two that begin at one offset.
            const auto twice = std::ranges::adjacent_find(
              of.segments, {}, &lost_segment::begin);
            if (twice != of.segments.end()) return twice->begin.value();
        }
        return beyond(of.note);
    }
    // Counted where it was asked: no other shard hears of it.
    // One that was only to be validated is no command.
    command_answer refused(
      command_kind kind, command_answer why, bool counts = true) noexcept {
        return counts ? proposer_.told(kind, why, proposer_.now()) : why;
    }
    command_answer out_of(
      command_kind kind, std::uint64_t bound, bool counts = true) noexcept {
        return refused(
          kind,
          command_answer::with(model::metadata_result::out_of_range, bound),
          counts);
    }
    template<typename... Bodies>
    [[nodiscard]] static command_body
    widened(std::variant<Bodies...> of) noexcept {
        return std::visit(
          [](auto& body) { return command_body{std::move(body)}; }, of);
    }
    template<typename... Bodies>
    [[nodiscard]] model::group_id
    group_of(const std::variant<Bodies...>& of) const noexcept {
        return with_.routes.group_of(
          std::visit(
            [](const auto& body) {
                if constexpr (requires { body.range; })
                    return model::key_hash(body.range);
                else
                    return model::key_hash(body.topic);
            },
            of));
    }

    // For want of what the call itself takes.
    template<typename Ask>
    [[nodiscard]] typename Ask::answer
    without_memory(std::optional<command_kind> kind) noexcept {
        if (kind)
            proposer_.told(
              *kind,
              command_answer::exhausted(raft::proposal_slot_bytes, {}),
              proposer_.now(),
              short_of::proposal);
        return Ask::without_memory();
    }
    template<typename Ask>
    [[nodiscard]] seastar::future<typename Ask::answer>
    requested(model::group_id to, Ask ask, proposal_terms terms) {
        const bool grows = ask.grows();
        auto told = co_await call(
          with_.routes.shard_of(to),
          std::move(ask),
          grows ? &pair::growth : &pair::requests,
          grows ? with_.groups.growth : with_.groups.requests,
          terms);
        // Wherever it waited: for a unit, a name, the ledger or the journal.
        using enum model::proposer_outcome;
        if constexpr (std::derived_from<Ask, detail::commanding>)
            if (
              !told
              && (told.error() == timed_out_before_acceptance || told.error() == timed_out_after_acceptance))
                proposer_.timed_out();
        co_return told;
    }
    [[nodiscard]] static std::unexpected<model::proposer_outcome>
    closed() noexcept {
        return std::unexpected(
          model::proposer_outcome::closed_before_acceptance);
    }

    template<typename Ask>
    [[nodiscard]] seastar::future<typename Ask::answer> call(
      std::uint32_t to,
      Ask ask,
      runtime::unit_queue pair::* lane,
      seastar::smp_service_group group,
      proposal_terms terms) {
        using answer = typename Ask::answer;
        auto holder = inside_.try_hold();
        if (!holder || !open_) co_return closed();
        // Those of the pair that this shard's calls take are as many as the
        // group has, so that none waits where neither its deadline nor its
        // abort would end it. The shard's calls to itself take theirs too:
        // what each waits with is memory.
        auto& queue = (*pairs_[to]).*lane;
        const auto granted
          = terms.deadline ? co_await queue.wait(
                               1, terms.abort, with_.deadlines, *terms.deadline)
                           : co_await queue.wait(1, terms.abort);
        if (!granted)
            co_return std::unexpected(detail::ended_before(granted.error()));
        runtime::unit_queue::units units{queue, 1};
        if (terms.abort && terms.abort->abort_requested())
            co_return std::unexpected(
              detail::ended_before(runtime::ended_by(*terms.abort)));
        if (to == here_) co_return co_await answered(std::move(ask), terms);
        // Had before the call is under way, which nothing of its caller's ends.
        seastar::lw_shared_ptr<flight<answer>> shared;
        if (terms.abort && Ask::may_leave) try {
                shared = seastar::make_lw_shared<flight<answer>>();
            } catch (const std::bad_alloc&) {
                co_return without_memory<Ask>(ask.counts_as());
            }
        auto reply = send(to, std::move(ask), group, terms.deadline);
        if (!shared) co_return co_await std::move(reply);
        static_cast<void>(carry(
          shared, std::move(reply), std::move(units), std::move(*holder)));
        if (!shared->told) {
            auto told = co_await shared->waits.enlist(
              shared->list,
              terms.abort,
              static_cast<const runtime::deadlines_handle*>(nullptr),
              std::nullopt);
            if (told) co_return std::move(*told);
            // It may have been answered as the wait ended.
            if (!shared->told)
                co_return std::unexpected(Ask::left(told.error()));
        }
        co_return std::move(*shared->told);
    }
    // Whatever becomes of its caller.
    template<typename Answer>
    static seastar::future<> carry(
      seastar::lw_shared_ptr<flight<Answer>> of,
      seastar::future<Answer> reply,
      runtime::unit_queue::units,
      seastar::gate::holder) {
        auto told = co_await std::move(reply);
        if (of->waits.waiting())
            static_cast<void>(of->waits.tell(
              runtime::result<Answer>{std::in_place, std::move(told)}));
        else
            of->told.emplace(std::move(told));
    }
    template<typename Ask>
    seastar::future<typename Ask::answer> send(
      std::uint32_t to,
      Ask ask,
      seastar::smp_service_group group,
      std::optional<runtime::monotonic_time> deadline) {
        const auto kind = ask.counts_as();
        try {
            co_return co_await with_.shards->invoke_on(
              to,
              group,
              [](detail::peer_call<peers, Ask> of) {
                  auto* there = of.peers->at[of.to];
                  return there
                           ? there->run(std::move(of.ask), of.deadline)
                           : seastar::make_ready_future<typename Ask::answer>(
                               closed());
              },
              detail::peer_call<peers, Ask>{
                with_.others, to, std::move(ask), deadline});
        } catch (const std::bad_alloc&) {
            // Refused to the call itself, which then did not begin.
        }
        co_return without_memory<Ask>(kind);
    }
    template<typename Ask>
    seastar::future<typename Ask::answer>
    run(Ask ask, std::optional<runtime::monotonic_time> deadline) {
        const auto holder = inside_.try_hold();
        if (!holder || !open_) co_return closed();
        co_return co_await answered(
          std::move(ask), proposal_terms{.deadline = deadline});
    }
    template<typename Ask>
    seastar::future<typename Ask::answer>
    answered(Ask ask, proposal_terms terms) {
        const auto kind = ask.counts_as();
        try {
            co_return co_await seastar::with_scheduling_group(
              with_.runs,
              [this, &ask, terms] { return here(std::move(ask), terms); });
        } catch (const std::bad_alloc&) {
        }
        co_return without_memory<Ask>(kind);
    }

    seastar::future<command_outcome>
    here(detail::creating ask, proposal_terms terms) {
        const auto offered = proposer_.now();
        const auto told =
          [&](command_answer answer, short_of what = short_of::state) {
              return ask.what.validate_only
                       ? answer
                       : proposer_.told(
                           command_kind::create_topic, answer, offered, what);
          };
        const model::name_key name{ask.tenant, ask.what.name};
        const auto hash = model::key_hash(name);
        const auto group = with_.routes.group_of(hash);
        auto alone = co_await reservations_.begin(name, terms);
        if (!alone)
            co_return std::unexpected(detail::ended_before(alone.error()));
        auto ticket = std::move(*alone);
        // A name that is there is answered whether or not a topic would fit.
        if (const auto taken = proposer_.named(group, name, ask.what.request))
            co_return told(*taken);
        const auto load = proposer_.planned_with(group, ask.policy);
        const auto room = ask.what.validate_only
                            ? co_await reservations_.check(load, terms)
                            : co_await reservations_.take(*ticket, load, terms);
        if (!room)
            co_return std::unexpected(detail::ended_before(room.error()));
        if (!*room)
            co_return told(
              command_answer::exhausted(
                room->error().needed, room->error().left),
              short_of::reservations);
        create_topic body{
          .topic = {},
          .tenant = ask.tenant,
          .name = ask.what.name,
          .first_range = {},
          .policy = ask.policy,
          .note = std::move(ask.what.note)};
        if (ask.what.validate_only)
            co_return proposer_.room_for(group, std::move(body));
        body.topic = co_await proposer_.template mint_near<model::topic_id>(
          hash);
        body.first_range
          = co_await proposer_.template mint_near<model::range_id>(hash);
        co_return co_await proposer_.commit(
          group,
          std::move(body),
          ask.what.request,
          terms,
          std::move(ticket),
          offered);
    }
    seastar::future<alteration_outcome>
    here(detail::altering ask, proposal_terms terms) {
        const auto offered = proposer_.now();
        const auto& what = ask.what;
        const auto judge = [&] {
            return proposer_.judge(
              ask.group,
              what,
              with_.defaults,
              {with_.maximum_batch, with_.empty_segment_takes});
        };
        auto judged = judge();
        reservations::ticket_ptr reserved;
        if (judged.more != planned_load{} && !what.validate_only) {
            // Another copy may be on its way with the room that there is.
            auto alone = co_await reservations_.begin(what.topic, terms);
            if (!alone)
                co_return std::unexpected(detail::ended_before(alone.error()));
            reserved = std::move(*alone);
            judged = judge();
        }
        const auto told =
          [&](command_answer answer, short_of lacks = short_of::state) {
              return what.validate_only ? answer
                                        : proposer_.told(
                                            command_kind::alter_topic_policy,
                                            answer,
                                            offered,
                                            lacks);
          };
        if (!judged.goes) {
            judged.would.answer = told(judged.would.answer);
            co_return std::move(judged.would);
        }
        if (judged.more != planned_load{}) {
            const auto room
              = what.validate_only
                  ? co_await reservations_.check(judged.more, terms)
                  : co_await reservations_.take(*reserved, judged.more, terms);
            if (!room)
                co_return std::unexpected(detail::ended_before(room.error()));
            if (!*room)
                co_return altered_policy{
                  .answer = told(
                    command_answer::exhausted(
                      room->error().needed, room->error().left),
                    short_of::reservations)};
        }
        if (what.validate_only) co_return std::move(judged.would);
        // If the topic had another policy meanwhile this one is refused.
        const auto outcome = co_await proposer_.commit(
          ask.group,
          alter_topic_policy{
            what.topic, what.expected, *judged.would.policy, what.note},
          what.request,
          terms,
          std::move(reserved),
          offered);
        if (!outcome) co_return std::unexpected(outcome.error());
        if (outcome->result != model::metadata_result::applied)
            co_return altered_policy{.answer = *outcome};
        judged.would.answer = *outcome;
        co_return std::move(judged.would);
    }
    seastar::future<command_outcome>
    here(detail::committing ask, proposal_terms terms) {
        return proposer_.commit(
          ask.group, std::move(ask.body), ask.request, terms);
    }
    seastar::future<topic_found> here(detail::finding ask, proposal_terms) {
        if (const auto* id = std::get_if<model::topic_id>(&ask.key))
            co_return co_await proposer_.read(
              with_.routes.group_of(model::key_hash(*id)), *id);
        const auto& [tenant, name] = std::get<1>(ask.key);
        const model::name_key key{tenant, name};
        co_return co_await proposer_.read(
          with_.routes.group_of(model::key_hash(key)), key);
    }
    seastar::future<detail::room_asked::answer>
    here(detail::room_asked ask, proposal_terms) {
        co_return ask.take ? ledger_->take(ask.by, ask.load)
                           : ledger_->check(ask.by, ask.load);
    }
    seastar::future<detail::plan_told::answer>
    here(detail::plan_told ask, proposal_terms) {
        ledger_->change(ask.by, ask.change);
        co_return true;
    }

    template<typename Ask>
    seastar::future<typename Ask::answer>
    to_ledger(Ask ask, proposal_terms terms) {
        return call(
          ledger_shard,
          std::move(ask),
          &pair::installs,
          with_.groups.installs,
          terms);
    }
    seastar::future<reservations::providers::answer>
    ask_ledger(planned_load load, bool take, proposal_terms terms) noexcept {
        auto told = co_await to_ledger(
          detail::room_asked{{}, here_, load, take}, terms);
        if (told) co_return std::move(*told);
        using enum model::proposer_outcome;
        co_return runtime::failure(
          runtime::operation_error{
            told.error() == timed_out_before_acceptance ? errc::timed_out
            : told.error() == aborted_before_acceptance ? errc::aborted
                                                        : errc::closed,
            runtime::operation_kind::runtime});
    }
    seastar::future<runtime::result<void>>
    tell_ledger(plan_change by) noexcept {
        if (co_await to_ledger(detail::plan_told{{}, here_, by}, {}))
            co_return runtime::result<void>{};
        co_return runtime::failure(
          runtime::operation_error{
            errc::closed, runtime::operation_kind::runtime});
    }

    providers with_;
    std::uint32_t here_;
    proposer& proposer_;
    reservations reservations_;
    std::optional<capacity_ledger> ledger_;
    std::vector<std::unique_ptr<pair>> pairs_;
    seastar::gate inside_;
    bool open_{false}, refuses_{false}, closed_{false};
};

} // namespace kwaque::metadata

// Opted in each: values, whose memory may be freed on another shard than it was
// taken on.
template<typename Peers, typename Ask>
struct kwaque::runtime::enable_cross_shard_value<
  kwaque::metadata::detail::peer_call<Peers, Ask>> : std::true_type {};
template<>
struct kwaque::runtime::enable_cross_shard_value<
  kwaque::metadata::command_outcome> : std::true_type {};
template<>
struct kwaque::runtime::enable_cross_shard_value<kwaque::metadata::topic_found>
  : std::true_type {};
template<>
struct kwaque::runtime::enable_cross_shard_value<
  kwaque::metadata::alteration_outcome> : std::true_type {};
template<>
struct kwaque::runtime::enable_cross_shard_value<
  kwaque::metadata::detail::room_asked::answer> : std::true_type {};
template<>
struct kwaque::runtime::enable_cross_shard_value<
  kwaque::metadata::detail::plan_told::answer> : std::true_type {};
