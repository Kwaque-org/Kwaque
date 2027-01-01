#include "src/base/error.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/metadata/apply.h"
#include "src/metadata/capacity.h"
#include "src/metadata/commands.h"
#include "src/metadata/group_machine.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_manifest.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/state_account.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/metadata/tests/range_fixture.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/outcome.h"
#include "src/model/served_time.h"
#include "src/model/topic_policy.h"
#include "src/raft/journal_types.h"
#include "src/raft/single_voter.h"
#include "src/raft/snapshot_format.h"
#include "src/raft/snapshot_source.h"
#include "src/runtime/time.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::metadata {
namespace {
runtime::monotonic_time clock_now;

template<typename Id>
Id numbered(std::uint8_t value) {
    std::array<std::uint8_t, Id::width> bytes{};
    bytes.fill(value);
    return Id::make(bytes).value();
}
constexpr raft::group_id vnode(std::uint32_t number) {
    return {raft::group_kind::vnode, number};
}
constexpr auto answered = command_verdict{command_answer{}};

class GroupMachineTest : public ::testing::Test {
protected:
    GroupMachineTest() { clock_now = runtime::monotonic_time{5'000}; }

    // Moves the monotonic clock, and nothing else moves.
    static void pass(std::uint64_t nanoseconds) {
        clock_now = runtime::monotonic_time{
          clock_now.nanoseconds() + nanoseconds};
    }
    static bytes::fragmented_buffer
    first_of(std::uint32_t number, std::uint64_t at) {
        return encode_command(
                 {.id = numbered<model::command_id>(1),
                  .proposed_at = model::served_time{at},
                  .wall_at = {},
                  .body
                  = vnode_bootstrap{number, {numbered<model::cluster_id>(2), 1'024, number == 0 ? std::optional{numbered<model::tenant_id>(3)} : std::nullopt}}})
          .value();
    }
    static bytes::fragmented_buffer tick_at(std::uint64_t at) {
        return encode_command({.id = numbered<model::command_id>(4),
                               .proposed_at = model::served_time{at},
                               .wall_at = runtime::wall_time{-1},
                               .body = tick{}})
          .value();
    }
    static raft::log_command
    placed(raft::group_id group, bytes::fragmented_buffer& data, unsigned at) {
        return {group, {raft::log_term{1}, raft::log_index{at}}, data};
    }
    // As the start reads it.
    command_verdict
    read(raft::group_id group, bytes::fragmented_buffer data, unsigned index) {
        return machine.apply(placed(group, data, index));
    }
    // The stamp that a command of the group is given as it is accepted; applied
    // then, or not yet.
    std::uint64_t accept(raft::group_id group, bool applied = true) {
        auto data = tick_at(1);
        const auto what = placed(group, data, 9);
        machine.stamp(what);
        if (applied) EXPECT_EQ(machine.apply(what), answered);
        return decode_command(data).value().proposed_at.nanoseconds();
    }

    static constexpr byte_count bound{1_MiB};
    static runtime::monotonic_time stands_at() noexcept { return clock_now; }
    group_machine machine{&stands_at, bound};
};
using GroupMachineDeathTest = GroupMachineTest;

// A shard's time goes on from the newest stamp of all its groups, by the
// monotonic clock from when it began to serve.
TEST_F(GroupMachineTest, TimeGoesOnFromTheNewestStamp) {
    ASSERT_TRUE(read(vnode(1), first_of(1, 400), 2));
    ASSERT_TRUE(read(vnode(2), first_of(2, 1'000), 2));
    ASSERT_TRUE(read(vnode(3), first_of(3, 30), 2));
    pass(77);
    machine.serving();
    EXPECT_EQ(machine.served(), model::served_time{1'000});
    EXPECT_EQ(machine.newest(), model::served_time{1'000});
    pass(10);
    EXPECT_EQ(machine.served(), model::served_time{1'010});
    EXPECT_EQ(machine.newest(), model::served_time{1'000});
    pass(10);
    EXPECT_EQ(accept(vnode(1)), 1'020U);
    EXPECT_EQ(machine.newest(), model::served_time{1'020});
    EXPECT_EQ(
      machine.find(vnode(1))->last_proposed_at, model::served_time{1'020});
}

// Where the clock stands still a group's stamps rise all the same, those of
// commands that are not applied yet counted.
TEST_F(GroupMachineTest, AStampIsAboveTheGroupsLast) {
    ASSERT_TRUE(read(vnode(1), first_of(1, 1), 2));
    ASSERT_TRUE(read(vnode(2), first_of(2, 100), 2));
    machine.serving();
    EXPECT_EQ(accept(vnode(1)), 100U);
    EXPECT_EQ(accept(vnode(1), false), 101U);
    EXPECT_EQ(accept(vnode(1), false), 102U);
    EXPECT_EQ(accept(vnode(2)), 101U);
    EXPECT_EQ(machine.newest(), model::served_time{102});
    EXPECT_EQ(machine.served(), model::served_time{100});
    pass(1'000);
    EXPECT_EQ(accept(vnode(1), false), 1'100U);
    EXPECT_EQ(accept(vnode(2)), 1'100U);
}

// Time that cannot be counted on stands still.
TEST_F(GroupMachineTest, TimeEndsWhereItsCountDoes) {
    constexpr auto end = std::numeric_limits<std::uint64_t>::max();
    ASSERT_TRUE(read(vnode(1), first_of(1, end - 5), 2));
    machine.serving();
    pass(5);
    EXPECT_EQ(machine.served(), model::served_time{end});
    pass(1);
    EXPECT_EQ(machine.served(), model::served_time{end - 5});
    EXPECT_EQ(accept(vnode(1)), end - 4);
}

TEST_F(GroupMachineTest, AProposalIsJudgedAsItWouldBeStamped) {
    ASSERT_TRUE(read(vnode(1), first_of(1, 700), 2));
    machine.serving();
    command what{
      .id = numbered<model::command_id>(4),
      .proposed_at = {},
      .wall_at = {},
      .body = tick{}};
    EXPECT_EQ(machine.judge(vnode(1), what), answered);
    EXPECT_EQ(
      machine.judge(vnode(2), what),
      command_verdict{std::unexpected(command_defect::out_of_place)});
    EXPECT_EQ(
      machine.find(vnode(1))->last_proposed_at, model::served_time{700});
    EXPECT_EQ(machine.find(vnode(2)), nullptr);
}

TEST_F(GroupMachineTest, AnswersAreCounted) {
    using enum model::metadata_result;
    ASSERT_TRUE(read(vnode(1), first_of(1, 1), 2));
    EXPECT_EQ(machine.answered(applied), 1U);
    ASSERT_FALSE(read(vnode(1), first_of(1, 2), 3));
    machine.serving();
    accept(vnode(1));
    EXPECT_EQ(machine.answered(applied), 2U);
    EXPECT_EQ(machine.answered(same_request), 0U);
}

// What a command decided is told as it is applied while the shard serves, and
// not as a start reads it back; and so is that producers have to go.
TEST_F(GroupMachineTest, WhatIsDecidedIsToldOnce) {
    struct heard final {
        std::vector<std::pair<raft::log_index, decision>> decided;
        int crowded{0};
    } all;
    testing::held_group group{0, 1};
    // An eighth of it is for 128 producers.
    group_machine small{
      &stands_at, byte_count{1'024 * producer_charge().value()}};
    small.tell_decisions(
      [](
        void* self,
        const raft::group_id& of,
        raft::log_index at,
        const decision& what) noexcept {
          EXPECT_EQ(of, vnode(0));
          static_cast<heard*>(self)->decided.emplace_back(at, what);
      },
      &all);
    small.tell_crowded(
      [](void* self) noexcept { ++static_cast<heard*>(self)->crowded; }, &all);
    unsigned index = 1;
    bool serves = false;
    const auto run = [&](command_body body) {
        group.passed = runtime::monotonic_duration{1'000 * index};
        auto data = encode_command(group.made(std::move(body))).value();
        const auto at = placed(vnode(0), data, ++index);
        if (serves) small.stamp(at);
        ASSERT_TRUE(small.apply(at));
    };
    const auto begin = [&] {
        const auto id = group.here<model::producer_id>();
        run(init_producer{id, group.tenant, {}, true});
        return id;
    };
    run(vnode_bootstrap{0, {numbered<model::cluster_id>(2), 1, group.tenant}});
    const auto topic = group.topic_of(group.name("t"));
    run(topic);
    const auto id = topic.first_range;
    run(
      testing::opening(
        *small.objects(vnode(0))->ranges.find(id),
        testing::identity<model::segment_id>(group.ids)));
    run(trim_range{id, testing::offset(3), {}});
    EXPECT_TRUE(all.decided.empty());
    small.serving();
    serves = true;
    run(trim_range{id, testing::offset(5), {}});
    ASSERT_EQ(all.decided.size(), 1U);
    EXPECT_EQ(all.decided[0].first, raft::log_index{index});
    EXPECT_EQ(all.decided[0].second.reason, decision_reason::operator_request);
    // Its work is done, and nothing is told again.
    run(trim_range{id, testing::offset(5), {}});
    EXPECT_EQ(all.decided.size(), 1U);
    ASSERT_EQ(small.state().producers_max(), 128U);
    for (int i = 0; i != 96; ++i)
        begin();
    EXPECT_EQ(all.crowded, 0);
    EXPECT_EQ(small.producers_over(), 0U);
    begin();
    EXPECT_EQ(all.crowded, 1);
    EXPECT_EQ(small.producers_over(), 1U);
    // The rest of the state fills up. While a walk keeps what would go, none
    // goes for that: it would make no room.
    auto& state = small.state();
    const auto full = state.bound().value() / 16 * 14;
    const auto beside = full + 10 * producer_charge().value()
                        - state.held().value();
    state.settle(0, beside);
    EXPECT_EQ(small.producers_over(), 10U);
    {
        const auto walk = small.walk(vnode(0));
        EXPECT_EQ(small.producers_over(), 1U);
    }
    EXPECT_EQ(small.producers_over(), 10U);
    state.settle(beside, 0);
}
// New producers are refused at their own bound, those on their way among them,
// and an epoch is raised past it.
// Of the commands that change a topic those are told of that changed something
// where they stand in the log, and those that were refused there, with the name
// of what they were about, though it is gone by then; and no other.
TEST_F(GroupMachineTest, WhatChangesATopicIsToldOf) {
    struct one final {
        raft::log_index at;
        command_kind kind;
        command_answer answer;
        model::topic_id topic;
        std::string name;
        bool operator==(const one&) const = default;
    };
    std::vector<one> told, expected;
    group_machine small{&stands_at, bound};
    small.tell_commands(
      [](void* into, const applied_command& of) noexcept {
          EXPECT_EQ(of.group, vnode(0));
          static_cast<std::vector<one>*>(into)->push_back(
            {of.at,
             kind_of(of.what.body),
             of.answer,
             of.topic,
             std::string{of.name}});
      },
      &told);
    testing::held_group group{0, 1};
    unsigned index = 1;
    bool serves = false;
    const auto run = [&](
                       const command_body& body,
                       bool tells,
                       std::optional<model::command_id> id = std::nullopt) {
        group.passed = runtime::monotonic_duration{1'000 * index};
        const auto what = group.made(body, id);
        auto data = encode_command(what).value();
        const auto at = placed(vnode(0), data, ++index);
        if (serves) small.stamp(at);
        const auto answer = small.apply(at);
        ASSERT_TRUE(answer);
        if (tells)
            expected.push_back(
              {at.at.index, kind_of(body), *answer, {}, "orders"});
    };
    run(
      vnode_bootstrap{0, {numbered<model::cluster_id>(2), 1, group.tenant}},
      false);
    // While the logs are read nobody is told.
    const auto before = group.topic_of(testing::named("before"));
    run(before, false);
    small.serving();
    serves = true;
    EXPECT_EQ(small.counts(), (object_counts{1, 1, 0}));
    const auto topic = group.topic_of(testing::named("orders"));
    const auto request = testing::identity<model::command_id>(group.ids);
    run(topic, true, request);
    // The same entry again, and another topic of its name.
    run(topic, false, request);
    auto other = group.topic_of(testing::named("orders"));
    run(other, true);
    expected.back().topic = other.topic;
    const auto id = topic.topic;
    const auto range = topic.first_range;
    const auto epoch = [](std::uint64_t value) {
        return testing::epoch(value);
    };
    run(seal_topic{id, epoch(2), {}}, true);
    run(seal_topic{id, epoch(1), {}}, true);
    run(seal_topic{id, epoch(2), {}}, false);
    run(tick{}, false);
    run(seal_range{range}, true);
    run(seal_range{range}, false);
    EXPECT_EQ(small.counts(), (object_counts{2, 1, 0}));
    run(topic_sealed{id}, true);
    run(delete_topic{id, epoch(3), {}}, true);
    run(delete_range{range}, true);
    run(delete_range{range}, true);
    // No range of it is there to say whose it was.
    expected.back().name = "";
    run(purge_topic{id}, true);
    for (std::size_t i = 0; i != expected.size(); ++i)
        if (expected[i].topic.is_nil() && !expected[i].name.empty())
            expected[i].topic = id;
    ASSERT_EQ(told.size(), expected.size());
    for (std::size_t i = 0; i != told.size(); ++i)
        EXPECT_EQ(told[i], expected[i]) << i;
    EXPECT_EQ(told[1].answer.result, model::metadata_result::name_taken);
    EXPECT_EQ(told[2].answer.result, model::metadata_result::stale_epoch);
    EXPECT_EQ(small.counts(), (object_counts{1, 1, 0}));
}

TEST_F(GroupMachineTest, ProducersHaveTheirBound) {
    testing::held_group group{0, 1};
    group_machine small{
      &stands_at, byte_count{512 * producer_charge().value()}};
    auto first = encode_command(
                   group.made(
                     vnode_bootstrap{
                       0, {numbered<model::cluster_id>(2), 1, group.tenant}}))
                   .value();
    ASSERT_TRUE(small.apply(placed(vnode(0), first, 2)));
    small.serving();
    const auto fresh = [&] {
        return group.made(
          init_producer{
            group.here<model::producer_id>(), group.tenant, {}, true});
    };
    std::vector<command> asked{fresh()};
    auto apply = [&, index = 3U](const command& what) mutable {
        auto data = encode_command(what).value();
        const auto at = placed(vnode(0), data, index++);
        small.stamp(at);
        EXPECT_TRUE(small.apply(at));
    };
    apply(asked[0]);
    std::vector<group_machine::grant_type> given;
    for (int i = 1; i != 64; ++i) {
        asked.push_back(fresh());
        auto room = small.allow(vnode(0), asked.back());
        ASSERT_TRUE(room);
        given.push_back(std::move(*room));
    }
    const auto another = fresh();
    EXPECT_FALSE(small.allow(vnode(0), another));
    given.pop_back();
    EXPECT_TRUE(small.allow(vnode(0), another));
    asked.pop_back();
    for (std::size_t i = 1; i != asked.size(); ++i) {
        apply(asked[i]);
        given[i - 1] = {};
    }
    EXPECT_EQ(small.state().promised(), byte_count{});
    const auto last = small.allow(vnode(0), another);
    EXPECT_TRUE(last);
    EXPECT_FALSE(small.allow(vnode(0), another));
    auto raised = std::get<init_producer>(asked[0].body);
    raised.fresh = false;
    EXPECT_TRUE(small.allow(vnode(0), group.made(raised)));
}

// While the log is read a defect is kept for the start, the first of them.
TEST_F(GroupMachineTest, TheFirstRefusalIsKept) {
    ASSERT_TRUE(read(vnode(0), first_of(0, 1), 2));
    ASSERT_TRUE(read(vnode(1), first_of(1, 5), 2));
    EXPECT_FALSE(machine.refused());
    EXPECT_EQ(
      read(vnode(1), tick_at(5), 3),
      command_verdict{std::unexpected(command_defect::stale_stamp)});
    EXPECT_FALSE(read(vnode(0), first_of(0, 9), 3));
    ASSERT_TRUE(machine.refused());
    EXPECT_EQ(machine.refused()->group, vnode(1));
    EXPECT_EQ(machine.refused()->at, raft::log_index{3});
    EXPECT_EQ(
      std::get<command_defect>(machine.refused()->why),
      command_defect::stale_stamp);
}
TEST_F(GroupMachineTest, WhatIsNoCommandIsADefect) {
    ASSERT_TRUE(read(vnode(1), first_of(1, 1), 2));
    const auto other = [](std::size_t at, char value) {
        auto data = tick_at(7);
        EXPECT_TRUE(data.overwrite(byte_count{at}, std::array{value}));
        return data;
    };
    EXPECT_EQ(
      read(vnode(1), other(0, 99), 3),
      command_verdict{std::unexpected(command_defect::unknown)});
    EXPECT_EQ(
      read(vnode(1), other(2, 2), 3),
      command_verdict{std::unexpected(command_defect::unknown)});
    EXPECT_EQ(
      read(vnode(1), other(6, 1), 3),
      command_verdict{std::unexpected(command_defect::malformed)});
}

// Once commands are proposed there is nobody to refuse one to: the process
// ends, and says where.
TEST_F(GroupMachineDeathTest, ADefectEndsAProcessThatServes) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    ASSERT_TRUE(read(vnode(1), first_of(1, 50), 2));
    machine.serving();
    EXPECT_DEATH(
      static_cast<void>(read(vnode(1), tick_at(50), 17)),
      "KQ-METADATA-APPLY.*vnode 1 has at index 17 a command that is stamped no "
      "later than the one before it");
    auto unknown = tick_at(60);
    ASSERT_TRUE(unknown.overwrite(byte_count{0}, std::array{'\x63'}));
    EXPECT_DEATH(
      static_cast<void>(read(vnode(1), std::move(unknown), 18)),
      "vnode 1 has at index 18 a command that this build does not know");
    EXPECT_DEATH(
      static_cast<void>(read(vnode(1), first_of(2, 60), 19)),
      "index 19 a command that is another group's");
}

// What a snapshot is told of a group goes on being what it was when the walk
// began; one with no command has nothing to tell.
TEST_F(GroupMachineTest, AWalkIsOverTheStateItBeganWith) {
    ASSERT_TRUE(read(vnode(1), first_of(1, 3), 2));
    const auto walk = machine.walk(vnode(1));
    const auto state = *machine.find(vnode(1));
    machine.serving();
    accept(vnode(1));
    EXPECT_NE(*machine.find(vnode(1)), state);
    const auto page = walk->next();
    ASSERT_TRUE(page);
    EXPECT_EQ(page->objects, raft::snapshot_class::group_state);
    EXPECT_EQ(page->count, 1U);
    EXPECT_EQ(decode_group_state(vnode(1), page->encoded).value(), state);
    EXPECT_FALSE(walk->next());
    EXPECT_FALSE(machine.walk(vnode(2))->next());
}

// A group made beside others moves none of them, and each is held against the
// bound from then on.
TEST_F(GroupMachineTest, GroupsStandStillAndAreCharged) {
    EXPECT_EQ(machine.state().held(), byte_count{});
    ASSERT_TRUE(read(vnode(500), first_of(500, 1), 2));
    const auto* const first = machine.find(vnode(500));
    for (std::uint32_t number = 1'000; number != 1; --number)
        ASSERT_TRUE(
          number == 500 || read(vnode(number), first_of(number, 1), 2));
    EXPECT_EQ(machine.find(vnode(500)), first);
    EXPECT_EQ(machine.state().held(), group_machine::at_rest(999));
    EXPECT_EQ(machine.state().bound(), bound);
    // A look at one that is not there makes none.
    EXPECT_EQ(machine.find(vnode(1'001)), nullptr);
    machine.serving();
    const command what{
      .id = numbered<model::command_id>(4),
      .proposed_at = {},
      .wall_at = {},
      .body = tick{}};
    for (const auto group : {vnode(500), vnode(1'001)}) {
        const auto allowed = machine.allow(group, what);
        ASSERT_TRUE(allowed);
        EXPECT_EQ(machine.state().promised(), byte_count{});
    }
    EXPECT_EQ(machine.state().held(), group_machine::at_rest(999));
}

// What makes topics is refused once the state is at its bound, and what ends
// them is not, though a walk keeps all that it frees until it passes.
TEST_F(GroupMachineTest, ADeletionNeedsNoRoomThatItGives) {
    testing::held_group client{1, 2};
    auto bootstrap
      = encode_command(
          client.made(
            vnode_bootstrap{
              1, std::get<vnode_identity>(client.objects.self->identity)}))
          .value();
    group_machine small{&stands_at, byte_count{64_KiB}};
    unsigned index = 1;
    const auto run = [&](testing::held_group::body body)
      -> std::expected<command_verdict, state_account::shortage> {
        const auto what = client.made(std::move(body));
        auto promise = small.allow(vnode(1), what);
        if (!promise) return std::unexpected(promise.error());
        auto data = encode_command(what).value();
        const auto at = placed(vnode(1), data, ++index);
        small.stamp(at);
        return small.apply(at);
    };
    ASSERT_TRUE(small.apply(placed(vnode(1), bootstrap, ++index)));
    small.serving();
    std::vector<create_topic> made;
    for (;;) {
        const auto body = client.topic_of(
          client.name("t" + std::to_string(made.size()) + "-"));
        const auto told = run(body);
        if (!told) {
            EXPECT_LT(told.error().left, told.error().needed);
            break;
        }
        ASSERT_EQ((*told)->result, model::metadata_result::applied);
        made.push_back(body);
    }
    ASSERT_GT(made.size(), 5U);
    const auto full = small.state().held();
    auto walk = small.walk(vnode(1));
    for (const auto& body : made) {
        const auto epoch = testing::epoch(1);
        for (const auto& step :
             std::initializer_list<testing::held_group::body>{
               delete_topic{body.topic, epoch, {}},
               delete_range{body.first_range},
               purge_topic{body.topic}}) {
            const auto told = run(step);
            ASSERT_TRUE(told);
            EXPECT_EQ((*told)->result, model::metadata_result::applied);
        }
    }
    // Only the names, which no walk is over, are given back at once.
    EXPECT_GE(
      small.state().held().value() + topic_names::nodes().value()
        + made.size() * topic_names::charge().value(),
      full.value());
    std::uint64_t given = 0;
    while (const auto page = walk->next())
        if (page->objects == raft::snapshot_class::topics) given += page->count;
    walk.reset();
    EXPECT_EQ(given, made.size());
    EXPECT_EQ(small.state().held(), group_machine::at_rest(1));
    EXPECT_EQ(small.state().promised(), byte_count{});
    EXPECT_TRUE(run(client.topic_of(client.name("again"))));
}

// The shards of a broker, filled with topics until the ledger takes no more.
// Each range then closes a segment every lifetime, the shortest that is drawn,
// for a day longer than it keeps them, and all of them at once. No roll is
// refused for memory: what a topic comes to hold was counted before it was
// made.
class filled_broker final {
public:
    filled_broker(
      std::uint32_t shards, std::uint32_t ring, bool by_what_is_held) {
        std::vector<capacity_ledger::shard> held;
        for (std::uint32_t i = 0; i != shards; ++i)
            shards_.push_back(std::make_unique<shard>(shards));
        for (std::uint32_t i = 0; i != ring; ++i) {
            clients_.push_back(
              std::make_unique<testing::held_group>(i, ring, i + 1));
            auto& client = *clients_.back();
            client.tenant = clients_.front()->tenant;
            run(
              i,
              vnode_bootstrap{
                i, std::get<vnode_identity>(client.objects.self->identity)});
        }
        for (auto& one : shards_) {
            one->machine.serving();
            held.push_back(
              {one->machine.state().most_planned(), one->machine.planned()});
        }
        if (!by_what_is_held) fill_with_producers();
        capacity_ledger ledger{held};
        auto values = model::standard_topic_policy;
        values.assign(model::policy_field::segment_lifetime, lifetime);
        const auto policy = model::topic_policy::make(values).value();
        // Names of every vnode in turn, until each shard had one refused.
        std::vector<bool> full(shards);
        for (std::uint32_t i = 0; std::ranges::contains(full, false); ++i) {
            const auto vnode = i % ring;
            const auto of = vnode % shards;
            // A ring that is smaller leaves some without any.
            if (i == ring)
                for (std::uint32_t j = 0; j != shards; ++j)
                    if (shards_[j]->ranges.empty()) full[j] = true;
            if (full[of]) continue;
            const auto body = clients_[vnode]->topic_of(
              clients_[vnode]->name("t" + std::to_string(i) + "-"), policy);
            const auto load = shards_[of]->machine.planned_with(
              {raft::group_kind::vnode, vnode}, policy);
            const bool fits = by_what_is_held
                                ? shards_[of]->ranges.size() < 2'000
                                : ledger.take(of, load).has_value();
            if (!fits) {
                full[of] = true;
                continue;
            }
            if (!run(vnode, body)) {
                full[of] = true;
                continue;
            }
            shards_[of]->ranges.push_back({vnode, body.first_range});
            ++topics_;
        }
    }

    // Whether all went well for that long.
    bool goes_on_for(std::uint64_t days) {
        const auto rounds = days * 86'400'000'000'000 / shortest;
        for (std::uint64_t round = 0; round != rounds; ++round) {
            clock_now = runtime::monotonic_time{
              clock_now.nanoseconds() + shortest};
            if (!all_roll()) return false;
            for (auto& one : shards_)
                for (const auto& [vnode, id] : one->ranges)
                    seal_and_expire(*one, vnode, id);
        }
        return true;
    }
    [[nodiscard]] std::size_t topics() const { return topics_; }

private:
    static constexpr std::uint64_t lifetime = 3'600'000'000'000;
    static constexpr std::uint64_t shortest = lifetime / 20 * 19;
    struct shard final {
        explicit shard(std::uint32_t shards)
          : machine{
              []() noexcept { return clock_now; },
              byte_count{6_MiB},
              []() noexcept { return false; },
              shards} {}
        group_machine machine;
        std::vector<std::pair<std::uint32_t, model::range_id>> ranges;
        unsigned index{0};
        // What the shard keeps for the topics and segments of all of them.
        std::uint64_t beside{0};
    };

    // A command that has its room, and is not applied yet.
    struct promised final {
        std::uint32_t vnode;
        command what;
        group_machine::grant_type room;
    };
    std::optional<promised> ask(std::uint32_t vnode, command_body body) {
        auto what = clients_[vnode]->made(std::move(body));
        auto room = shards_[vnode % shards_.size()]->machine.allow(
          {raft::group_kind::vnode, vnode}, what);
        if (!room) return std::nullopt;
        return promised{vnode, std::move(what), std::move(*room)};
    }
    void apply(promised one) {
        auto& of = *shards_[one.vnode % shards_.size()];
        const raft::group_id group{raft::group_kind::vnode, one.vnode};
        auto data = encode_command(one.what).value();
        const raft::log_command at{
          group, {raft::log_term{1}, raft::log_index{++of.index}}, data};
        if (of.machine.objects(group)) of.machine.stamp(at);
        const auto told = of.machine.apply(at);
        ASSERT_TRUE(told);
        EXPECT_EQ(told->result, model::metadata_result::applied);
        spread();
    }
    bool run(std::uint32_t vnode, command_body body) {
        auto one = ask(vnode, std::move(body));
        if (one) apply(std::move(*one));
        return one.has_value();
    }
    // As many as clients may make, and all of them stay in use.
    void fill_with_producers() {
        const auto ring = static_cast<std::uint32_t>(clients_.size());
        std::set<std::size_t> open;
        for (std::uint32_t vnode = 0; vnode != ring; ++vnode)
            open.insert(vnode % shards_.size());
        while (!open.empty()) {
            const auto id = testing::identity<model::producer_id>(
              clients_.front()->ids);
            const auto vnode = model::vnode_of(ring, model::key_hash(id));
            const auto of = vnode % shards_.size();
            if (!open.contains(of)) continue;
            if (
              run(vnode, init_producer{id, clients_.front()->tenant, {}, true}))
                continue;
            open.erase(of);
            const auto& state = shards_[of]->machine.state();
            EXPECT_EQ(state.producers(), state.producers_max());
        }
    }
    // The part of the shards that no command of a vnode brings yet.
    void spread() {
        const auto each = (closed_ * segments_charge(1).shared
                           + topics_ * shards_.size()
                               * topic_copy_charge().value())
                          / shards_.size();
        for (auto& one : shards_) {
            one->machine.state().settle(one->beside, each);
            one->beside = each;
        }
    }
    [[nodiscard]] const range&
    now(std::uint32_t vnode, const model::range_id& id) const {
        return *shards_[vnode % shards_.size()]
                  ->machine.objects({raft::group_kind::vnode, vnode})
                  ->ranges.find(id);
    }
    // Every range opens or rolls at once: none is applied before all have their
    // room.
    bool all_roll() {
        std::vector<promised> asked;
        for (const auto& one : shards_)
            for (const auto& [vnode, id] : one->ranges) {
                const auto& of = now(vnode, id);
                const auto fresh = testing::identity<model::segment_id>(
                  clients_[vnode]->ids);
                if (of.active) ++closed_;
                auto what = ask(
                  vnode,
                  of.active ? command_body{testing::rolling(of, 5, fresh)}
                            : command_body{testing::opening(of, fresh)});
                if (!what) return false;
                asked.push_back(std::move(*what));
            }
        for (auto& one : asked)
            apply(std::move(one));
        return true;
    }
    void
    seal_and_expire(shard& of, std::uint32_t vnode, const model::range_id& id) {
        const auto now = [&]() -> const range& { return this->now(vnode, id); };
        if (now().segments.empty()) return;
        EXPECT_TRUE(run(vnode, testing::sealing(now(), now().segments.back())));
        const auto gone = allowed_by(
                            now().policy,
                            now().segments,
                            fixed_segments(now()),
                            of.machine.served())
                            .segments();
        if (gone == 0) return;
        const auto to = now().segments[gone - 1].end;
        EXPECT_TRUE(run(vnode, expire_segments{id, to}));
        EXPECT_TRUE(run(vnode, segments_deleted{id, to}));
        closed_ -= gone;
        spread();
    }

    std::vector<std::unique_ptr<shard>> shards_;
    std::vector<std::unique_ptr<testing::held_group>> clients_;
    std::size_t topics_{0};
    std::uint64_t closed_{0};
};

TEST_F(GroupMachineTest, WhatIsReservedIsEnough) {
    for (const std::uint32_t shards : {1U, 2U, 4U})
        for (const std::uint32_t ring : {1U, 256U}) {
            SCOPED_TRACE(
              std::to_string(shards) + " of " + std::to_string(ring));
            clock_now = runtime::monotonic_time{5'000};
            filled_broker of{shards, ring, false};
            EXPECT_GT(of.topics(), 5U);
            EXPECT_TRUE(of.goes_on_for(8));
        }
    // Counted by what they hold at first there are many times as many, and none
    // of them goes on for long.
    clock_now = runtime::monotonic_time{5'000};
    filled_broker crowded{1, 1, true};
    filled_broker planned{1, 1, false};
    EXPECT_GT(crowded.topics(), 5 * planned.topics());
    EXPECT_FALSE(crowded.goes_on_for(2));
}
} // namespace
} // namespace kwaque::metadata
