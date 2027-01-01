#include "src/metadata/commands_next.h"
#include "src/metadata/objects_examine.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_manifest.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/metadata/tests/range_fixture.h"
#include "src/metadata/tests/state_fixture.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/keyspace.h"
#include "src/model/metadata_group.h"
#include "src/model/position.h"
#include "src/model/served_time.h"
#include "src/model/topic_state.h"
#include "src/model/vnode.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace kwaque::metadata::testing {
namespace {
using model::range_state;
using model::topic_state;
constexpr std::uint32_t ring = 2;

struct made_topic final {
    model::topic_id topic;
    model::range_id first_range;
};

void end(range& of, range_state as) {
    of.state = as;
    of.sealed_at = of.created_at;
}

// The two vnodes of a broker, with topics of every state in the first.
class broker_state final {
public:
    broker_state() {
        const auto cluster = identity<model::cluster_id>(ids);
        tenant = identity<model::tenant_id>(ids);
        for (std::uint32_t i = 0; i != ring; ++i) {
            vnodes.push_back(
              std::make_unique<bare_group>(
                model::group_id{model::group_kind::vnode, i}));
            run(
              i,
              vnode_bootstrap{
                i,
                {cluster,
                 ring,
                 i == 0 ? std::optional{tenant} : std::nullopt}});
        }
        for (auto* one : {&active, &sealing, &deleting}) {
            const auto body = made(0, "t" + std::to_string(topics++) + "-");
            *one = {body.topic, body.first_range};
            run(0, body);
        }
        run(0, seal_topic{sealing.topic, epoch(1), {}});
        run(0, delete_topic{deleting.topic, epoch(1), {}});
    }

    template<typename Id>
    Id id(std::uint32_t vnode) {
        for (;;) {
            const auto drawn = identity<Id>(ids);
            if (model::vnode_of(ring, model::key_hash(drawn)) == vnode)
                return drawn;
        }
    }
    create_topic made(std::uint32_t vnode, const std::string& begins) {
        for (int i = 0;; ++i) {
            auto name = named(begins + std::to_string(i));
            if (
              model::vnode_of(
                ring, model::key_hash(model::name_key{tenant, name}))
              == vnode)
                return {
                  id<model::topic_id>(vnode),
                  tenant,
                  std::move(name),
                  id<model::range_id>(vnode),
                  standard_policy(),
                  {}};
        }
    }
    void run(std::uint32_t vnode, command_body body) {
        ASSERT_TRUE(
          vnodes[vnode]->apply(
            {.id = identity<model::command_id>(ids),
             .proposed_at = model::served_time{++time * 1'000},
             .wall_at = {},
             .body = std::move(body)}));
    }
    group_objects& in(std::uint32_t vnode) { return vnodes[vnode]->objects; }
    // Of a change that no command makes.
    model::log_index later() {
        auto& at = vnodes[0]->at;
        return at = model::log_index{at.value() + 1};
    }
    template<typename Change>
    void to_topic(const made_topic& of, Change change) {
        ASSERT_TRUE(in(0).topics.change(of.topic, later(), change));
    }
    template<typename Change>
    void to_range(const made_topic& of, Change change) {
        ASSERT_TRUE(in(0).ranges.change(of.first_range, later(), change));
    }
    // Its range has one closed segment, which ended so long after the newest
    // command.
    void close_one(const made_topic& of, std::uint64_t late = 0) {
        to_range(of, [&](range& one) {
            one.segments.close(
              {.segment = identity<model::segment_id>(ids),
               .generation = generation(1),
               .begin = offset(0),
               .end = offset(5),
               .ended_at = model::served_time{time * 1'000 + late},
               .facts = facts_of(0, 5),
               .reasons = end_reasons{end_reason::size},
               .state = closed_state::sealed});
            one.closed_segments = 1;
            one.end = offset(5);
            one.next_generation = generation(2);
        });
    }
    // Puts one into the first vnode that was used so long after the newest
    // command. Answers what is to be found of it.
    examined_fault begins(
      relation what,
      const model::producer_id& producer,
      std::uint64_t late = 0) {
        EXPECT_TRUE(in(0).producers.insert(
          producer,
          {.id = producer,
           .tenant = tenant,
           .epoch = model::producer_epoch::make(1).value(),
           .last_epoch = {},
           .active_at = model::
             served_time{in(0).self->last_proposed_at.nanoseconds() + late}},
          later()));
        return {what, {model::group_kind::vnode, 0}, {}, {}, producer};
    }
    void lose_row(const made_topic& of) {
        ASSERT_TRUE(in(0).topic_ranges.erase({of.topic, of.first_range}));
    }

    // The active topic's range split in two, one half in each vnode.
    std::array<model::range_id, 2> split() {
        std::array halves{id<model::range_id>(0), id<model::range_id>(1)};
        const auto now = model::served_time{time * 1'000};
        const auto second = model::range_generation::make(2).value();
        const std::array intervals{
          model::keyspace_interval::make(0, 1).value(),
          model::keyspace_interval::make(std::uint64_t{1} << 63U, 1).value()};
        auto parent = *in(0).topic_ranges.find(
          {active.topic, active.first_range});
        parent.place.retired = true;
        parent.retired_at = now;
        const auto routing = parent.routing_epoch;
        in(0).topic_ranges.change(
          parent.key(), later(), [&](topic_range& row) { row = parent; });
        to_range(active, [&](range& of) {
            of.state = range_state::sealed;
            of.sealed_at = now;
            of.children = halves;
        });
        const auto first = *in(0).ranges.find(active.first_range);
        for (std::uint32_t i = 0; i != 2; ++i) {
            topic_range row{
              .place
              = {.range = halves.at(i),
                 .topic = active.topic,
                 .interval = intervals.at(i),
                 .generation = second,
                 .parents = {active.first_range, {}}},
              .routing_epoch = routing,
              .created_at = now,
              .retired_at = {}};
            in(0).topic_ranges.insert(row.key(), row, later());
            auto half = first;
            half.id = halves.at(i);
            half.state = range_state::active;
            half.interval = row.place.interval;
            half.generation = second;
            half.parents = row.place.parents;
            half.children = {};
            half.sealed_at = {};
            half.created_at = in(i).self->last_proposed_at;
            in(i).ranges.insert(half.id, half, later());
        }
        return halves;
    }

    examination examined() {
        std::vector<const group_objects*> all;
        for (const auto& one : vnodes)
            all.push_back(&one->objects);
        examination of{all};
        while (of.next())
            ++steps;
        return of;
    }

    draws ids{41};
    model::tenant_id tenant;
    std::vector<std::unique_ptr<bare_group>> vnodes;
    made_topic active, sealing, deleting;
    std::uint64_t time{0};
    int topics{0};
    std::size_t steps{0};
    // One that no table has.
    std::unique_ptr<topic> stray;
};

using faults = std::vector<examined_fault>;
::testing::AssertionResult finds(broker_state& of, const faults& expected) {
    const auto told = of.examined();
    std::string all;
    for (const auto& one : told.faults())
        all += "\n  " + std::string{to_string(one.what)};
    if (
      told.faults().size() == expected.size()
      && std::ranges::is_permutation(told.faults(), expected))
        return ::testing::AssertionSuccess();
    return ::testing::AssertionFailure()
           << told.faults().size() << " faults, not " << expected.size() << ":"
           << all;
}
examined_fault in_first(
  relation what,
  const model::topic_id& topic = {},
  const model::range_id& range = {}) {
    return {what, {model::group_kind::vnode, 0}, topic, range};
}

// Between any two steps of a workflow there is no fault, and what is still to
// be done is told.
TEST(ExamineTest, WhatIsUnderWayIsOwedAndNoFault) {
    broker_state on;
    const auto told = on.examined();
    EXPECT_TRUE(told.faults().empty());
    EXPECT_EQ(told.owed().size(), 2U);
    const examined_step seal{
      workflow_step::seal_range, on.sealing.topic, on.sealing.first_range};
    const examined_step remove{
      workflow_step::delete_range, on.deleting.topic, on.deleting.first_range};
    EXPECT_TRUE(std::ranges::contains(told.owed(), seal));
    EXPECT_TRUE(std::ranges::contains(told.owed(), remove));
    // Three topics, three rows and three ranges, and each vnode twice.
    EXPECT_EQ(on.steps, 9U + 2 * ring);
    // Once its ranges are done, the topic's own step is owed.
    on.to_range(on.sealing, [](range& of) { end(of, range_state::sealed); });
    on.close_one(on.deleting);
    on.to_range(on.deleting, [](range& of) {
        end(of, range_state::deleting);
        of.begin = of.end;
    });
    const auto later = on.examined();
    EXPECT_TRUE(later.faults().empty());
    ASSERT_EQ(later.owed().size(), 1U);
    EXPECT_EQ(
      later.owed().front(),
      (examined_step{workflow_step::topic_sealed, on.sealing.topic, {}}));
    ASSERT_TRUE(on.in(0).ranges.erase(on.deleting.first_range));
    const auto last = on.examined();
    EXPECT_TRUE(last.faults().empty());
    EXPECT_TRUE(
      std::ranges::contains(
        last.owed(),
        examined_step{workflow_step::purge_topic, on.deleting.topic, {}}));
}

// A topic whose ranges lie in two vnodes is one history.
TEST(ExamineTest, RangesOfATopicLieInAnyVnode) {
    broker_state on;
    const auto halves = on.split();
    EXPECT_TRUE(finds(on, {}));
    // One that is gone there is told of here.
    ASSERT_TRUE(on.in(1).ranges.erase(halves[1]));
    EXPECT_TRUE(
      finds(on, {in_first(relation::listed, on.active.topic, halves[1])}));
}
TEST(ExamineTest, AParentMayBeGoneAndAnActiveOneIsAFault) {
    broker_state on;
    static_cast<void>(on.split());
    on.to_range(on.active, [](range& of) { of.state = range_state::active; });
    EXPECT_TRUE(finds(
      on,
      {in_first(relation::object, on.active.topic, on.active.first_range),
       in_first(relation::state, on.active.topic, on.active.first_range)}));
    ASSERT_TRUE(on.in(0).ranges.erase(on.active.first_range));
    EXPECT_TRUE(finds(on, {}));
}

// Each relation, broken by itself, is found with the objects that it is of.
TEST(ExamineTest, EachBreakIsFoundAndNamed) {
    struct broken final {
        std::string_view what;
        std::function<faults(broker_state&)> make;
    };
    const std::vector<broken> all{
      {"a name that is not there",
       [](broker_state& on) -> faults {
           on.in(0).names.release(*on.in(0).topics.find(on.active.topic));
           return {in_first(relation::name, on.active.topic)};
       }},
      {"a name of a topic that is being deleted",
       [](broker_state& on) -> faults {
           on.in(0).names.claim(*on.in(0).topics.find(on.deleting.topic));
           return {in_first(relation::named, on.deleting.topic)};
       }},
      {"a name of a topic that is not there",
       [](broker_state& on) -> faults {
           on.stray = std::make_unique<topic>(
             *on.in(0).topics.find(on.active.topic));
           on.stray->id = on.id<model::topic_id>(0);
           on.stray->name = named("stray");
           on.in(0).names.claim(*on.stray);
           return {in_first(relation::named)};
       }},
      {"two topics of one name",
       [](broker_state& on) -> faults {
           auto other = *on.in(0).topics.find(on.active.topic);
           other.id = on.id<model::topic_id>(0);
           on.in(0).topics.insert(other.id, other, on.later());
           return {
             in_first(relation::name, other.id),
             in_first(relation::history, other.id)};
       }},
      {"a topic in another vnode",
       [](broker_state& on) -> faults {
           auto other = *on.in(0).topics.find(on.deleting.topic);
           other.id = on.id<model::topic_id>(1);
           on.in(0).topics.insert(other.id, other, on.later());
           return {in_first(relation::place, other.id)};
       }},
      {"a row that is not there",
       [](broker_state& on) -> faults {
           on.lose_row(on.active);
           return {
             in_first(relation::history, on.active.topic),
             in_first(relation::range, on.active.topic, on.active.first_range)};
       }},
      {"a row of no topic",
       [](broker_state& on) -> faults {
           auto row = *on.in(0).topic_ranges.find(
             {on.active.topic, on.active.first_range});
           row.place.topic = on.id<model::topic_id>(0);
           on.in(0).topic_ranges.insert(row.key(), row, on.later());
           return {
             in_first(relation::row, row.place.topic, on.active.first_range)};
       }},
      {"a range that is not there",
       [](broker_state& on) -> faults {
           on.in(0).ranges.erase(on.sealing.first_range);
           return {in_first(
             relation::listed, on.sealing.topic, on.sealing.first_range)};
       }},
      {"a range of no topic",
       [](broker_state& on) -> faults {
           auto other = *on.in(0).ranges.find(on.active.first_range);
           other.id = on.id<model::range_id>(1);
           on.in(1).ranges.insert(other.id, other, on.later());
           return {
             {relation::time,
              {model::group_kind::vnode, 1},
              on.active.topic,
              other.id},
             {relation::range,
              {model::group_kind::vnode, 1},
              on.active.topic,
              other.id}};
       }},
      {"a range of another generation",
       [](broker_state& on) -> faults {
           on.to_range(on.active, [](range& of) {
               of.generation = model::range_generation::make(2).value();
           });
           return {
             // No range but a child is of the second one.
             in_first(relation::object, on.active.topic, on.active.first_range),
             in_first(
               relation::description, on.active.topic, on.active.first_range)};
       }},
      {"a range under another's key",
       [](broker_state& on) -> faults {
           auto other = *on.in(0).ranges.find(on.active.first_range);
           const auto key = on.id<model::range_id>(0);
           on.in(0).ranges.insert(key, other, on.later());
           return {in_first(
             relation::object, on.active.topic, on.active.first_range)};
       }},
      {"a range of another topic",
       [](broker_state& on) -> faults {
           on.to_range(
             on.active, [&](range& of) { of.topic = on.sealing.topic; });
           return {
             in_first(
               relation::description, on.active.topic, on.active.first_range),
             in_first(
               relation::range, on.sealing.topic, on.active.first_range)};
       }},
      {"a range that was sealed under a topic that was not",
       [](broker_state& on) -> faults {
           on.to_range(
             on.active, [](range& of) { end(of, range_state::sealed); });
           return {
             in_first(relation::state, on.active.topic, on.active.first_range)};
       }},
      {"a range that is to be deleted under a topic that is not",
       [](broker_state& on) -> faults {
           on.to_range(on.active, [](range& of) { of.deletion_asked = true; });
           return {
             in_first(relation::object, on.active.topic, on.active.first_range),
             in_first(relation::state, on.active.topic, on.active.first_range)};
       }},
      {"a topic that is sealed before its range",
       [](broker_state& on) -> faults {
           on.to_topic(on.sealing, [](topic& of) {
               of.state = topic_state::sealed;
               of.epoch = epoch(3);
           });
           return {in_first(
             relation::state, on.sealing.topic, on.sealing.first_range)};
       }},
      {"a policy that is to come",
       [](broker_state& on) -> faults {
           on.to_range(on.active, [](range& of) {
               of.policy_version = model::policy_version::make(2).value();
           });
           return {in_first(
             relation::policy, on.active.topic, on.active.first_range)};
       }},
      {"another policy of the same version",
       [](broker_state& on) -> faults {
           auto values = model::standard_topic_policy;
           values.assign(
             model::policy_field::retention_time, 86'400'000'000'000);
           on.to_range(on.active, [&](range& of) {
               of.policy = model::topic_policy::make(values).value();
           });
           return {in_first(
             relation::policy, on.active.topic, on.active.first_range)};
       }},
      {"a topic of later than now",
       [](broker_state& on) -> faults {
           on.to_topic(on.active, [&](topic& of) {
               of.changed_at = model::served_time{(on.time + 1) * 1'000};
           });
           return {in_first(relation::time, on.active.topic)};
       }},
      {"a plan that is not that of its ranges' policies",
       [](broker_state& on) -> faults {
           on.in(0).ahead += {.own = 1, .shared = 0};
           return {in_first(relation::sum)};
       }},
      {"a sum that is not that of its objects",
       [](broker_state& on) -> faults {
           // As no change of a table's could.
           const_cast<topic*>(on.in(0).topics.find(on.active.topic))
             ->answers.push_back(
               {.command = identity<model::command_id>(on.ids),
                .change = topic_change::sealed,
                .epoch = epoch(1),
                .version = {}});
           return {in_first(relation::sum)};
       }},
      {"a vnode of another cluster",
       [](broker_state& on) -> faults {
           std::get<vnode_identity>(on.in(1).self->identity).cluster
             = identity<model::cluster_id>(on.ids);
           return {{relation::vnode, {model::group_kind::vnode, 1}, {}, {}}};
       }},
      {"a closed segment that is missing",
       [](broker_state& on) -> faults {
           on.close_one(on.active);
           on.to_range(on.active, [](range& of) { of.closed_segments = 2; });
           return {in_first(
             relation::object, on.active.topic, on.active.first_range)};
       }},
      {"a closed segment that ends elsewhere than the range",
       [](broker_state& on) -> faults {
           on.close_one(on.active);
           on.to_range(on.active, [](range& of) { of.end = offset(6); });
           return {in_first(
             relation::object, on.active.topic, on.active.first_range)};
       }},
      {"a closed segment that ended after the newest command",
       [](broker_state& on) -> faults {
           on.close_one(on.active, 1);
           return {
             in_first(relation::time, on.active.topic, on.active.first_range)};
       }},
      {"a loss after the newest command",
       [](broker_state& on) -> faults {
           on.to_range(on.active, [&](range& of) {
               keep_record(
                 of,
                 {.action = retention_action::lost,
                  .segments = 1,
                  .first = model::log_index{1},
                  .last = model::log_index{1},
                  .since = model::served_time{1},
                  .until = model::
                    served_time{on.in(0).self->last_proposed_at.nanoseconds() + 1},
                  .version = of.policy_version,
                  .command
                  = on.in(0).topics.find(on.active.topic)->creating_command});
           });
           return {
             in_first(relation::time, on.active.topic, on.active.first_range)};
       }},
      {"a producer in another vnode",
       [](broker_state& on) -> faults {
           return {on.begins(relation::place, on.id<model::producer_id>(1))};
       }},
      {"a producer that was used after the newest command",
       [](broker_state& on) -> faults {
           return {on.begins(relation::time, on.id<model::producer_id>(0), 1)};
       }},
      {"a producer of no epoch",
       [](broker_state& on) -> faults {
           const auto id = on.id<model::producer_id>(0);
           const auto fault = on.begins(relation::object, id);
           on.in(0).producers.change(
             id, on.later(), [](producer& of) { of.epoch = {}; });
           return {fault};
       }},
      {"a vnode of another ring",
       [](broker_state& on) -> faults {
           std::get<vnode_identity>(on.in(1).self->identity).ring_size = 4;
           return {{relation::vnode, {model::group_kind::vnode, 1}, {}, {}}};
       }},
    };
    std::vector<relation> met;
    for (const auto& one : all) {
        SCOPED_TRACE(one.what);
        broker_state on;
        ASSERT_TRUE(finds(on, {}));
        const auto expected = one.make(on);
        EXPECT_TRUE(finds(on, expected));
        for (const auto& fault : expected)
            met.push_back(fault.what);
    }
    for (auto what = relation::vnode; what <= relation::sum;
         what = static_cast<relation>(static_cast<int>(what) + 1)) {
        EXPECT_TRUE(std::ranges::contains(met, what)) << to_string(what);
        EXPECT_NE(to_string(what), "unknown");
    }
}

// Whichever vnode is left out, it is missed, and what lies in the others is not
// taken for out of place.
TEST(ExamineTest, AVnodeThatIsNotGivenIsMissed) {
    broker_state on;
    const auto halves = on.split();
    for (std::uint32_t missing = 0; missing != ring; ++missing) {
        const std::array<const group_objects*, 1> given{&on.in(1 - missing)};
        examination of{given};
        while (of.next()) {
        }
        faults expected{
          {relation::vnode, {model::group_kind::vnode, missing}, {}, {}}};
        if (missing == 1)
            expected.push_back(
              in_first(relation::listed, on.active.topic, halves[1]));
        else
            expected.push_back(
              {relation::range,
               {model::group_kind::vnode, 1},
               on.active.topic,
               halves[1]});
        EXPECT_TRUE(std::ranges::is_permutation(of.faults(), expected))
          << missing << ": " << of.faults().size();
    }
}

TEST(ExamineTest, AVnodeThatIsGivenTwiceIsAFault) {
    broker_state on;
    const std::array<const group_objects*, 3> given{
      &on.in(0), &on.in(1), &on.in(1)};
    examination of{given};
    while (of.next()) {
    }
    const faults expected{
      {relation::vnode, {model::group_kind::vnode, 1}, {}, {}}};
    EXPECT_TRUE(std::ranges::equal(of.faults(), expected));
}

// What is owed, by every state of a topic and of one of its ranges.
TEST(ExamineTest, TheNextStepIsToldFromTheStateAlone) {
    using step = std::optional<workflow_step>;
    constexpr auto seal = workflow_step::seal_range,
                   remove = workflow_step::delete_range;
    constexpr step none;
    const std::array<std::array<step, 4>, 4> expected{{
      {none, none, none, none},
      {seal, none, none, none},
      {seal, none, none, none},
      {remove, remove, remove, none},
    }};
    const std::array<std::array<bool, 4>, 4> unfinished{{
      {false, false, false, false},
      {true, true, false, false},
      {true, true, false, false},
      {true, true, true, true},
    }};
    for (std::size_t t = 0; t != 4; ++t)
        for (std::size_t r = 0; r != 4; ++r) {
            const auto of = static_cast<topic_state>(t + 1);
            range one{.policy = standard_policy()};
            one.state = static_cast<range_state>(r + 1);
            const auto same = model::policy_version::make(3).value();
            const auto later = model::policy_version::make(4).value();
            one.policy_version = same;
            EXPECT_EQ(next_step(of, same, one), expected[t][r])
              << t << " " << r;
            // One that is to go takes no other policy, and any other does
            // before all else.
            const bool goes = of == topic_state::deleting
                              || one.state == range_state::deleting;
            EXPECT_EQ(
              next_step(of, later, one),
              goes ? expected[t][r] : step{workflow_step::update_range_policy});
            EXPECT_EQ(is_unfinished(of, one), unfinished[t][r]);
            one.deletion_asked = true;
            if (of == topic_state::deleting)
                EXPECT_EQ(next_step(of, later, one), none);
        }
    EXPECT_EQ(
      next_step(topic_state::sealing, std::size_t{0}),
      workflow_step::topic_sealed);
    EXPECT_EQ(
      next_step(topic_state::deleting, std::size_t{0}),
      workflow_step::purge_topic);
    for (const auto of : {topic_state::active, topic_state::sealed})
        EXPECT_EQ(next_step(of, std::size_t{0}), none);
    for (const auto of : {topic_state::sealing, topic_state::deleting})
        EXPECT_EQ(next_step(of, std::size_t{1}), none);
}

} // namespace
} // namespace kwaque::metadata::testing
