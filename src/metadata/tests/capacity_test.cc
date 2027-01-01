#include "src/base/error.h"
#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/metadata/apply.h"
#include "src/metadata/capacity.h"
#include "src/metadata/commands.h"
#include "src/metadata/group_machine.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/service.h"
#include "src/metadata/state_account.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/topic_name.h"
#include "src/model/topic_policy.h"
#include "src/model/topic_state.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/error.h"
#include "src/runtime/testing/contracts/hand_alarm.h"
#include "src/runtime/testing/reactor_tasks.h"
#include "src/runtime/time.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::metadata {
namespace {
using testing::draws;
using testing::held_group;
using testing::identity;
using testing::named;

constexpr std::uint64_t second = 1'000'000'000;
constexpr std::uint64_t day = 86'400 * second;
// Longer than a deadline is late.
constexpr std::uint64_t short_while = second / 50;

model::topic_policy policy_of(std::uint64_t retention, std::uint64_t lifetime) {
    auto values = model::standard_topic_policy;
    values.assign(model::policy_field::retry_window, 60 * second);
    values.assign(model::policy_field::segment_lifetime, lifetime);
    values.assign(model::policy_field::retention_time, retention);
    return model::topic_policy::make(values).value();
}

// A segment a lifetime for as long as they are kept, or for a week.
TEST(CapacityTest, ARangeIsPlannedByItsPolicy) {
    EXPECT_EQ(segments_planned(policy_of(7 * day, 3'600 * second)), 179U);
    EXPECT_EQ(segments_planned(policy_of(7 * day, day)), 10U);
    EXPECT_EQ(
      segments_planned(policy_of(model::unlimited_time.nanoseconds(), day)),
      10U);
    EXPECT_EQ(segments_planned(policy_of(day, day)), 4U);
    EXPECT_EQ(segments_planned(policy_of(7 * day, 60 * second)), 10'613U);
    // Every policy there may be is planned for less than a range may list.
    const auto times = model::bounds_of(model::policy_field::segment_lifetime);
    EXPECT_LT(segments_planned(policy_of(times.most, times.least)), 65'536U);
    EXPECT_GE(segments_planned(policy_of(times.most, times.most)), 3U);
    if (bytes::native_charge_profile) {
        const auto plan = [](std::uint64_t lifetime) {
            return creation_plan(policy_of(7 * day, lifetime), 1);
        };
        EXPECT_EQ(
          plan(3'600 * second),
          (planned_load{.own = 38'136, .shared = 103'680}));
        EXPECT_EQ(plan(day), (planned_load{.own = 9'368, .shared = 6'674}));
        EXPECT_EQ(topic_plan_charge(), byte_count{5'240});
        EXPECT_EQ(topic_copy_charge(), byte_count{934});
    }
}

// What a creation is counted for is what the state is then planned for, but for
// the nodes that a table takes with its first object; a range that takes no
// more appends is planned for what it has.
TEST(CapacityTest, WhatACreationTakesIsTheStates) {
    held_group group;
    constexpr std::uint32_t shards = 4;
    const auto planned = [&] { return group.objects.planned(shards); };
    EXPECT_EQ(planned(), planned_load{});
    planned_load sum;
    std::vector<create_topic> made;
    for (const auto lifetime : {3'600 * second, day, 60 * second}) {
        made.push_back(group.topic_of(
          group.name("t" + std::to_string(lifetime) + "-"),
          policy_of(7 * day, lifetime)));
        const auto more = group.objects.planned_with(
          made.back().policy, shards);
        // The first of a group brings its tables' nodes too.
        const auto alone = creation_plan(made.back().policy, shards);
        EXPECT_EQ(more.shared, alone.shared);
        EXPECT_EQ(more.own > alone.own, made.size() == 1);
        ASSERT_TRUE(group.run(made.back()));
        sum += more;
        EXPECT_EQ(planned(), sum);
    }
    EXPECT_EQ(
      creation_plan(made[0].policy, 8).shared
        - creation_plan(made[0].policy, 4).shared,
      4 * topic_copy_charge().value());
    const auto& first = made.front();
    const auto closed = [&](model::range_state state, std::uint32_t segments) {
        group.objects.ranges.change(
          first.first_range, group.at, [&](range& of) {
              of.state = state;
              of.closed_segments = segments;
          });
        auto expected = sum;
        expected -= segments_charge(segments_planned(first.policy));
        expected += segments_charge(segments);
        return expected;
    };
    const auto few = closed(model::range_state::sealed, 5);
    EXPECT_EQ(planned(), few);
    // One that closed more than it was planned for is planned for those.
    const auto more = closed(model::range_state::active, 1'000);
    EXPECT_EQ(planned(), more);
    ASSERT_TRUE(group.objects.ranges.erase(first.first_range));
    sum -= creation_plan(first.policy, shards);
    EXPECT_EQ(planned(), sum);
}

// With the longest texts there may be, what a topic holds at once is within
// what it is planned for on its shard.
TEST(CapacityTest, WhatATopicHoldsIsPlanned) {
    held_group group;
    const auto body = group.topic_of(
      group.name(std::string(230, 'n')), policy_of(day, day));
    ASSERT_TRUE(group.run(body));
    group.objects.topics.change(body.topic, group.at, [&](topic& of) {
        while (of.answers.size() != topic_answers_max)
            of.answers.push_back(
              {.command = identity<model::command_id>(group.ids),
               .change = topic_change::sealed,
               .epoch = of.epoch,
               .version = {}});
    });
    group.objects.ranges.change(body.first_range, group.at, [&](range& of) {
        of.state = model::range_state::sealed;
        while (of.records.size() != retention_records_max) {
            retention_record one{};
            one.reason = std::string(reason_bytes_max, 'r');
            one.by = std::string(operator_bytes_max, 'b');
            of.records.push_back(std::move(one));
        }
    });
    EXPECT_LE(group.objects.held(), group.objects.planned(1).own);
}

// A load is one shard's, and its shared part falls on all of them: the shard
// that has the least for it decides.
TEST(CapacityTest, TheLedgerBoundsEachShard) {
    using shard = capacity_ledger::shard;
    const std::array<shard, 4> shards{
      shard{byte_count{1'000}, {.own = 100, .shared = 40}},
      shard{byte_count{1'000}, {.own = 500, .shared = 0}},
      shard{byte_count{1'000}, {}},
      shard{byte_count{300}, {.own = 200, .shared = 40}}};
    capacity_ledger ledger{shards};
    const auto refused = [&](
                           std::uint32_t of,
                           planned_load load,
                           std::uint64_t needed,
                           std::uint64_t left) {
        const auto before = ledger.planned();
        const auto told = ledger.take(of, load);
        return !told && told.error().needed == byte_count{needed}
               && told.error().left == byte_count{left}
               && ledger.planned() == before;
    };
    EXPECT_EQ(ledger.planned(), (planned_load{.own = 800, .shared = 80}));
    EXPECT_EQ(ledger.left(0), byte_count{880});
    EXPECT_EQ(ledger.left(3), byte_count{80});
    // Three quarters of a shard are for the topics that lie there.
    EXPECT_EQ(ledger.left_of_own(0), byte_count{650});
    EXPECT_TRUE(refused(0, {.own = 651, .shared = 0}, 651, 650));
    // Asked for alone, nothing is taken.
    EXPECT_TRUE(ledger.check(0, {.own = 650, .shared = 0}));
    EXPECT_EQ(ledger.left_of_own(0), byte_count{650});
    // Where two have not enough, the one that lacks the most is told of.
    EXPECT_TRUE(refused(0, {.own = 660, .shared = 400}, 100, 80));
    EXPECT_TRUE(refused(0, {.own = 680, .shared = 400}, 680, 650));
    // This one has room, and one that has only its part of it has not. A part
    // of a byte is a byte of each.
    EXPECT_TRUE(refused(2, {.own = 10, .shared = 321}, 81, 80));
    EXPECT_TRUE(ledger.take(2, {.own = 10, .shared = 317}));
    EXPECT_EQ(ledger.left(3), byte_count{});
    EXPECT_EQ(ledger.left(2), byte_count{890});
    EXPECT_TRUE(ledger.take(2, {.own = 1, .shared = 3}));
    EXPECT_TRUE(refused(2, {.own = 1, .shared = 1}, 1, 0));
    // What a shard came to hold is counted whether or not it fits, and nothing
    // that falls on it is let in until it does again.
    ledger.change(3, {.own = 50, .shared = 0});
    EXPECT_EQ(ledger.left(3), byte_count{});
    EXPECT_TRUE(refused(0, {.own = 0, .shared = 4}, 1, 0));
    EXPECT_TRUE(ledger.take(0, {.own = 1, .shared = 0}));
    ledger.change(3, {.own = -90, .shared = -40});
    EXPECT_EQ(ledger.left(3), byte_count{50});
    EXPECT_TRUE(ledger.take(0, {.own = 0, .shared = 200}));
}

// Topics that all lie on one shard leave room on it for those of the others;
// one shard alone has all of it for its own.
TEST(CapacityTest, AShardIsNotFilledByItsOwn) {
    constexpr capacity_ledger::shard empty{byte_count{4'000}, {}};
    constexpr planned_load topic{.own = 100, .shared = 40};
    capacity_ledger two{std::array{empty, empty}};
    unsigned first = 0, second = 0;
    while (two.take(0, topic))
        ++first;
    while (two.take(1, topic))
        ++second;
    EXPECT_EQ(first, 30U);
    EXPECT_EQ(second, 20U);
    capacity_ledger one{std::array{empty}};
    unsigned all = 0;
    while (one.take(0, {.own = 100, .shared = 10}))
        ++all;
    EXPECT_EQ(all, 36U);
}

struct hand_clock final {
    static runtime::monotonic_time now() noexcept { return at; }
    static inline runtime::monotonic_time at{1};
};
// The ledger of a shard's creations as a case answers for it: the first of two
// shards, of which the other has as much.
struct answering final {
    static constexpr capacity_ledger::shard one{
      byte_count{1'000}, {.own = 100, .shared = 0}};
    runtime::basic_deadlines<runtime::testing::hand_alarm, hand_clock>
      deadlines{16};
    capacity_ledger ledger{std::array{one, one}};
    unsigned told{0}, refuses{0};
    reservations of{
      {.ask =
         [this](
           const planned_load& load,
           bool take,
           const proposal_terms&) noexcept {
             return seastar::make_ready_future<reservations::providers::answer>(
               take ? ledger.take(0, load) : ledger.check(0, load));
         },
       .tell =
         [this](const plan_change& by) noexcept {
             ++told;
             if (refuses != 0) {
                 --refuses;
                 return seastar::make_ready_future<runtime::result<void>>(
                   runtime::failure(
                     runtime::operation_error{
                       errc::closed, runtime::operation_kind::runtime}));
             }
             ledger.change(0, by);
             return seastar::make_ready_future<runtime::result<void>>();
         },
       .deadlines = runtime::deadlines_handle{deadlines}},
      one.planned};
    draws ids{1};
    model::tenant_id tenant = identity<model::tenant_id>(ids);
    model::topic_name name = named("orders");

    void settle() { runtime::testing::drain_reactor_tasks().get(); }
    void pass(std::uint64_t nanoseconds) {
        runtime::testing::pass_until(
          deadlines,
          hand_clock::at,
          hand_clock::at.nanoseconds() + nanoseconds);
        settle();
    }
    auto begin(proposal_terms terms = {}) {
        return of.begin({tenant, name}, terms);
    }
    // Beside what the shards had.
    [[nodiscard]] planned_load more() const {
        auto all = ledger.planned();
        all.own -= 200;
        return all;
    }
};

// What a creation took goes back unless the state has it, by whichever way it
// ends; nothing is told of one that the state has.
TEST(CapacityTest, ATicketGoesWithItsCommand) {
    answering on;
    on.of.start();
    constexpr planned_load load{.own = 400, .shared = 60};
    auto first = on.begin().get().value();
    ASSERT_TRUE(on.of.take(*first, load, {}).get().value());
    EXPECT_EQ(on.more(), load);
    // Another name does not wait.
    const auto others = named("others");
    auto beside = on.of.begin({on.tenant, others}, {}).get().value();
    EXPECT_FALSE(on.of.take(*beside, {.own = 501}, {}).get().value());
    beside.reset();
    // Nor does the name of another tenant.
    on.of.begin({identity<model::tenant_id>(on.ids), on.name}, {})
      .get()
      .value()
      .reset();
    // The same name does, each after the one before it.
    auto second = on.begin(), third = on.begin();
    on.settle();
    EXPECT_FALSE(second.available());
    // Applied: the state has it, and then the ticket goes.
    on.of.plan({.own = 500, .shared = 60});
    first.reset();
    on.settle();
    EXPECT_EQ(on.told, 0U);
    EXPECT_EQ(on.more(), load);
    ASSERT_TRUE(second.available());
    EXPECT_FALSE(third.available());
    // Refused: what it took goes back.
    auto held = second.get().value();
    ASSERT_TRUE(on.of.take(*held, {.own = 200, .shared = 8}, {}).get().value());
    EXPECT_EQ(on.more(), (planned_load{.own = 600, .shared = 68}));
    held.reset();
    on.settle();
    EXPECT_EQ(on.more(), load);
    ASSERT_TRUE(third.available());
    third.get().value().reset();
    on.of.stop().get();
}

// A ledger that was not found is told again after a second, of all that there
// is by then.
TEST(CapacityTest, ALedgerThatWasNotFoundIsToldAgain) {
    answering on;
    on.of.start();
    on.refuses = 2;
    on.of.plan({.own = 150});
    on.settle();
    EXPECT_EQ(on.told, 1U);
    EXPECT_FALSE(on.of.told());
    on.pass(second - short_while);
    EXPECT_EQ(on.told, 1U);
    on.pass(2 * short_while);
    EXPECT_EQ(on.told, 2U);
    EXPECT_FALSE(on.of.told());
    // Or with the next change.
    on.of.plan({.own = 130, .shared = 4});
    on.settle();
    EXPECT_EQ(on.told, 3U);
    EXPECT_TRUE(on.of.told());
    EXPECT_EQ(on.more(), (planned_load{.own = 30, .shared = 4}));
    on.pass(10 * second);
    EXPECT_EQ(on.told, 3U);
    // A stop does not wait for it.
    on.refuses = 1;
    on.of.plan({.own = 100});
    on.settle();
    EXPECT_EQ(on.told, 4U);
    on.of.stop().get();
}

// One that waits for a name may leave, by its abort or its deadline, and is not
// in the way of those behind it.
TEST(CapacityTest, WhoeverWaitsForANameMayLeave) {
    answering on;
    auto first = on.begin().get().value();
    seastar::abort_source leaves;
    auto second = on.begin({.abort = &leaves});
    auto third = on.begin(
      {.deadline = hand_clock::at.checked_add(
         runtime::monotonic_duration{5 * kwaque::metadata::second})});
    auto fourth = on.begin();
    leaves.request_abort();
    on.settle();
    const auto left = second.get();
    ASSERT_FALSE(left);
    EXPECT_EQ(left.error().code(), errc::aborted);
    on.pass(5 * kwaque::metadata::second - short_while);
    EXPECT_FALSE(third.available());
    on.pass(2 * short_while);
    ASSERT_TRUE(third.available());
    const auto late = third.get();
    ASSERT_FALSE(late);
    EXPECT_EQ(late.error().code(), errc::timed_out);
    EXPECT_FALSE(fourth.available());
    first.reset();
    on.settle();
    ASSERT_TRUE(fourth.available());
    fourth.get().value().reset();
    on.of.stop().get();
}

// Every kind of command is in the table once, by the key that places it, and
// what the machine holds back for want of memory is what grows.
TEST(CapacityTest, EveryCommandIsInTheTable) {
    std::set<command_kind> kinds;
    for (const auto& one : command_table)
        EXPECT_TRUE(kinds.insert(one.kind).second);
    EXPECT_EQ(kinds.size(), std::variant_size_v<command_body>);
    held_group group;
    const auto create = group.topic_of(group.name("orders"));
    ASSERT_TRUE(group.run(create));
    const auto topic = create.topic;
    for (const auto& body : std::vector<command_body>{
           vnode_bootstrap{},
           catalog_bootstrap{},
           tick{},
           create,
           seal_topic{topic, testing::epoch(1), {}},
           topic_sealed{topic},
           delete_topic{topic, testing::epoch(1), {}},
           purge_topic{topic},
           alter_topic_policy{
             topic,
             model::policy_version::make(1).value(),
             testing::standard_policy(),
             {}},
           update_range_policy{
             create.first_range,
             model::policy_version::make(2).value(),
             testing::standard_policy()}}) {
        const auto& traits = traits_of(kind_of(body));
        SCOPED_TRACE(static_cast<int>(traits.kind));
        EXPECT_EQ(growth(group.objects, group.made(body)).grows, traits.grows);
        const auto hash = key_hash_of(body);
        ASSERT_EQ(hash.has_value(), traits.key != command_key::group);
        if (traits.key == command_key::topic)
            EXPECT_EQ(*hash, model::key_hash(topic));
        if (traits.key == command_key::range)
            EXPECT_EQ(*hash, model::key_hash(create.first_range));
        if (traits.key == command_key::name)
            EXPECT_EQ(
              *hash,
              model::key_hash(model::name_key{create.tenant, create.name}));
    }
}

TEST(CapacityTest, RoutesHoldEachVnodeOnce) {
    using held = std::vector<std::vector<std::uint32_t>>;
    const auto routes = vnode_routes::make(4, held{{0, 2}, {1, 3}});
    ASSERT_TRUE(routes);
    EXPECT_EQ(routes->ring_size(), 4U);
    for (std::uint32_t vnode = 0; vnode != 4; ++vnode)
        EXPECT_EQ(
          routes->shard_of({model::group_kind::vnode, vnode}), vnode % 2);
    EXPECT_FALSE(vnode_routes::make(4, held{{0, 2}, {1}}));
    // As many as the ring has, one of them twice.
    EXPECT_FALSE(vnode_routes::make(4, held{{0, 1}, {1, 3}}));
    EXPECT_FALSE(vnode_routes::make(4, held{{0, 2, 1}, {1, 3}}));
    EXPECT_FALSE(vnode_routes::make(4, held{{0, 2}, {1, 3, 4}}));
    EXPECT_FALSE(vnode_routes::make(4, held{}));
    // As a group is divided between a shard's peers.
    EXPECT_EQ(units_a_pair(512, 64), 8U);
    EXPECT_EQ(units_a_pair(512, 2), 512U);
    EXPECT_EQ(units_a_pair(512, 1), 512U);
    EXPECT_EQ(units_a_pair(4, 128), 1U);
}

} // namespace
} // namespace kwaque::metadata
