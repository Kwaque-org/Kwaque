#include "src/base/units.h"
#include "src/metadata/alteration.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_manifest.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/state_account.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/metadata/tests/range_fixture.h"
#include "src/metadata/tests/state_fixture.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/outcome.h"
#include "src/model/served_time.h"
#include "src/model/topic_policy.h"
#include "src/model/topic_state.h"
#include "src/runtime/time.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace kwaque::metadata {
namespace {
using namespace testing;
using enum model::metadata_result;
using enum model::policy_field;
using model::policy_field;
using model::range_state;
using model::topic_state;

constexpr std::uint64_t second = 1'000'000'000;
constexpr std::uint64_t hour = 3'600 * second;
constexpr std::uint64_t day = 24 * hour;

command_answer said(model::metadata_result with, std::uint64_t number) {
    return command_answer::with(with, number);
}
model::policy_version version(std::uint64_t value) {
    return model::policy_version::make(value).value();
}
using named_fields = std::vector<std::pair<policy_field, std::uint64_t>>;
model::topic_policy_values naming(const named_fields& fields) {
    model::topic_policy_values of;
    for (const auto& [field, number] : fields)
        of.name(field, number);
    return of;
}

// A topic with its range, whose policy a client alters.
struct altered_topic final {
    explicit altered_topic(
      const named_fields& made_with = {},
      const model::topic_policy& with = standard_policy())
      : defaults(with)
      , body(group.topic_of(
          group.name("t"),
          model::resolve_policy(
            nullptr, naming(made_with), {}, defaults, limits())
            .value())) {
        EXPECT_TRUE(group.run(body));
    }
    [[nodiscard]] static byte_count takes(byte_count segment) {
        return segment;
    }
    [[nodiscard]] static model::policy_limits limits() {
        return {byte_count{8'388'808}, takes};
    }
    [[nodiscard]] const topic& it() const {
        return *group.objects.topics.find(body.topic);
    }
    [[nodiscard]] const range& its() const {
        return *group.objects.ranges.find(body.first_range);
    }
    [[nodiscard]] topic_alteration
    asks(const named_fields& fields, model::policy_field_set reset = {}) {
        return {
          .request = identity<model::command_id>(group.ids),
          .topic = body.topic,
          .expected = it().policy_version,
          .policy = naming(fields),
          .reset = reset};
    }
    [[nodiscard]] judged_alteration judge(const topic_alteration& what) const {
        return judge_alteration(
          group.objects, what, defaults, limits(), served());
    }
    [[nodiscard]] model::served_time served() const {
        return model::served_time{
          (group.at.value() + 1) * 1'000 + group.passed.nanoseconds()};
    }
    // As the proposer of the request does.
    command_answer alter(const topic_alteration& what) {
        const auto judged = judge(what);
        if (!judged.goes) return judged.would.answer;
        const auto before = group.objects.planned(1);
        const auto told = group.run(
          alter_topic_policy{
            what.topic, what.expected, *judged.would.policy, what.note},
          what.request);
        holds();
        // What was reserved for it is enough.
        const auto after = group.objects.planned(1);
        EXPECT_LE(after.own, before.own + judged.more.own);
        EXPECT_LE(after.shared, before.shared + judged.more.shared);
        return told.value();
    }
    command_answer carry() {
        const auto told = group.run(
          update_range_policy{
            body.first_range, it().policy_version, it().policy});
        holds();
        return told.value();
    }
    void holds() const {
        EXPECT_TRUE(is_valid(it()));
        EXPECT_EQ(group.objects.ahead, group.objects.ahead_of_all());
        EXPECT_EQ(group.account.held().value(), group.objects.held());
    }
    void passes(std::uint64_t nanoseconds) {
        group.passed = runtime::monotonic_duration{
          group.passed.nanoseconds() + nanoseconds};
    }
    // Closed segments of so many bytes, each as long after the one before it.
    void segments(int count, std::uint64_t bytes, std::uint64_t apart) {
        if (!its().active)
            EXPECT_TRUE(group.run(
              opening(its(), identity<model::segment_id>(group.ids))));
        for (int i = 0; i != count; ++i) {
            passes(apart);
            EXPECT_TRUE(group.run(
              rolling(its(), 5, identity<model::segment_id>(group.ids))));
            auto seal = sealing(its(), its().segments.back());
            seal.facts.data = byte_count{bytes};
            EXPECT_TRUE(group.run(seal));
        }
    }

    held_group group;
    model::topic_policy defaults;
    create_topic body;
};

// A field that is not named keeps its value, whoever changed it since another
// client looked.
TEST(AlterationTest, IsIncremental) {
    altered_topic of{{{retention_time, 2 * day}}};
    ASSERT_EQ(
      of.alter(of.asks({{maximum_batch_bytes, 2'000'000}})), said(applied, 2));
    ASSERT_EQ(
      of.alter(of.asks({{segment_lifetime, 2 * hour}})), said(applied, 3));
    const auto& now = of.it().policy.values();
    EXPECT_EQ(now.number(retention_time), 2 * day);
    EXPECT_EQ(now.number(maximum_batch_bytes), 2'000'000U);
    EXPECT_EQ(now.number(segment_lifetime), 2 * hour);
    EXPECT_EQ(
      now.set,
      (model::policy_field_set{
        retention_time, maximum_batch_bytes, segment_lifetime}));
    // Its epoch is of its state, which is as it was.
    EXPECT_EQ(of.it().epoch, epoch(1));
    EXPECT_EQ(of.it().changed_at, of.it().created_at);
    EXPECT_EQ(of.it().largest_batch, byte_count{2'000'000});
    ASSERT_EQ(of.alter(of.asks({}, {maximum_batch_bytes})), said(applied, 4));
    EXPECT_EQ(
      of.it().policy.values().maximum_batch_bytes,
      model::standard_topic_policy.maximum_batch_bytes);
    EXPECT_FALSE(of.it().policy.values().set.contains(maximum_batch_bytes));
    // Its segments may hold one still.
    EXPECT_EQ(of.it().largest_batch, byte_count{2'000'000});
}

// Of two that saw one version the second changes nothing, whichever was judged
// first.
TEST(AlterationTest, IsMadeOverWhatItsClientSaw) {
    altered_topic of;
    const auto one = of.asks({{retry_depth, 4}});
    const auto other = of.asks({{retry_depth, 16}});
    const auto judged = of.judge(other);
    ASSERT_TRUE(judged.goes);
    ASSERT_EQ(of.alter(one), said(applied, 2));
    // It was on its way by then.
    EXPECT_EQ(
      of.group.run(
        alter_topic_policy{
          other.topic, other.expected, *judged.would.policy, {}},
        other.request),
      said(stale_epoch, 2));
    EXPECT_EQ(of.alter(other), said(stale_epoch, 2));
    EXPECT_EQ(of.it().policy.values().retry_depth, 4U);
    auto early = other;
    early.expected = version(9);
    EXPECT_EQ(of.alter(early), said(stale_epoch, 2));
    early.topic = of.group.here<model::topic_id>();
    EXPECT_EQ(of.alter(early), said(not_found, 0));
}

TEST(AlterationTest, IsTakenInEveryStateButOne) {
    for (const auto to :
         {topic_state::active,
          topic_state::sealing,
          topic_state::sealed,
          topic_state::deleting}) {
        SCOPED_TRACE(static_cast<int>(to));
        altered_topic of;
        auto& group = of.group;
        const auto id = of.body.topic;
        const auto range = of.body.first_range;
        if (to == topic_state::sealing || to == topic_state::sealed)
            ASSERT_TRUE(group.run(seal_topic{id, epoch(1), {}}));
        if (to == topic_state::sealed) {
            ASSERT_TRUE(group.run(seal_range{range}));
            ASSERT_TRUE(group.run(topic_sealed{id}));
        }
        if (to == topic_state::deleting)
            ASSERT_TRUE(group.run(delete_topic{id, epoch(1), {}}));
        ASSERT_EQ(of.it().state, to);
        const auto what = of.asks({{retention_time, 30 * day}});
        if (to == topic_state::deleting) {
            EXPECT_EQ(
              of.alter(what), said(illegal_transition, std::uint64_t{4}));
            continue;
        }
        EXPECT_EQ(of.alter(what), said(applied, 2));
        EXPECT_EQ(of.it().state, to);
        EXPECT_EQ(of.carry(), said(applied, 2));
        EXPECT_EQ(of.its().policy, of.it().policy);
        // A copy of it is answered though the topic goes by then.
        ASSERT_TRUE(group.run(delete_topic{id, of.it().epoch, {}}));
        EXPECT_EQ(of.alter(what), said(applied, 2));
    }
}

TEST(AlterationTest, ThatChangesNothingIsNoCommand) {
    altered_topic of{{{retention_time, 2 * day}}};
    const auto same = of.judge(of.asks({{retention_time, 2 * day}}));
    EXPECT_FALSE(same.goes);
    EXPECT_EQ(same.would.answer, said(applied, 1));
    EXPECT_EQ(same.would.policy, of.it().policy);
    // To name a field that has the value already is to keep it.
    const auto names = of.judge(of.asks({{retry_depth, 8}}));
    EXPECT_TRUE(names.goes);
    EXPECT_EQ(names.more, planned_load{});
}

// What shortens how long or how much is kept has to say so, whoever named the
// field.
TEST(AlterationTest, ShortensOnlyWhenTold) {
    constexpr std::uint64_t gib = 1'073'741'824;
    struct tried final {
        named_fields made_with, asked;
        model::policy_field_set reset;
        std::optional<policy_field> refused;
    };
    const std::vector<tried> all{
      {{}, {{retention_time, 6 * day}}, {}, retention_time},
      {{}, {{retention_time, 8 * day}}, {}, std::nullopt},
      {{}, {{retention_bytes, 500 * gib}}, {}, retention_bytes},
      {{{retention_bytes, 5 * gib}},
       {{retention_bytes, 4 * gib}},
       {},
       retention_bytes},
      {{{retention_bytes, 5 * gib}},
       {{retention_bytes, model::unlimited_bytes.value()}},
       {},
       std::nullopt},
      {{{retention_time, model::unlimited_time.nanoseconds()}},
       {{retention_time, 36'500 * day}},
       {},
       retention_time},
      // Back to the default, which is less, and which is more.
      {{{retention_time, 9 * day}}, {}, {retention_time}, retention_time},
      {{{retention_time, day}}, {}, {retention_time}, std::nullopt},
      // Both: the first field of them is told.
      {{},
       {{retention_bytes, 500 * gib}, {retention_time, 6 * day}},
       {},
       retention_time},
      // What goes by its size waits for its retries: with a size to go by, to
      // forget them sooner is to keep less.
      {{{retention_bytes, 5 * gib}}, {{retry_window, hour}}, {}, retry_window},
      {{{retention_bytes, 5 * gib}, {retry_window, 2 * day}},
       {},
       {retry_window},
       retry_window},
      {{{retention_bytes, 5 * gib}},
       {{retry_window, 2 * day}},
       {},
       std::nullopt},
      {{{retention_bytes, 5 * gib}, {retry_window, 2 * day}},
       {{retry_window, hour},
        {retention_bytes, model::unlimited_bytes.value()}},
       {},
       std::nullopt},
      {{}, {{retry_window, hour}}, {}, std::nullopt},
      // What a segment holds or how long one is written to loses nothing.
      {{},
       {{segment_bytes, 2 * 1'048'576},
        {maximum_batch_bytes, 1'000'000},
        {maximum_record_bytes, 900'000},
        {segment_lifetime, 60 * second}},
       {},
       std::nullopt},
    };
    for (std::size_t i = 0; i != all.size(); ++i) {
        SCOPED_TRACE(i);
        const auto& one = all[i];
        altered_topic of{one.made_with};
        auto what = of.asks(one.asked, one.reset);
        const auto judged = of.judge(what);
        EXPECT_EQ(judged.goes, !one.refused);
        if (one.refused)
            EXPECT_EQ(
              judged.would.answer,
              said(
                would_expire_data, static_cast<std::uint64_t>(*one.refused)));
        what.may_expire_data = true;
        EXPECT_EQ(of.alter(what), said(applied, 2));
    }
}

// It is what comes of the request that is held to that, and not what it names:
// smaller segments take with them how much can be kept.
TEST(AlterationTest, WhatMakesWayMayShortenToo) {
    auto values = model::standard_topic_policy;
    values.assign(segment_bytes, 100'000'000);
    values.assign(
      retention_bytes, model::policy_retained_segments_max * 100'000'000);
    altered_topic of{{}, model::topic_policy::make(values).value()};
    auto what = of.asks({{segment_bytes, 50'000'000}});
    EXPECT_EQ(
      of.alter(what),
      said(would_expire_data, static_cast<std::uint64_t>(retention_bytes)));
    what.may_expire_data = true;
    EXPECT_EQ(of.alter(what), said(applied, 2));
    EXPECT_EQ(
      of.it().policy.values().number(retention_bytes),
      model::policy_retained_segments_max * 50'000'000);
}

// All that a client was told of a policy, asked for again, names every field
// and changes none, though the broker takes less by now; and of a request with
// one field that cannot be, nothing is taken.
TEST(AlterationTest, IsTakenWholeOrNotAtAll) {
    altered_topic of{{{maximum_batch_bytes, 4'000'000}}};
    named_fields all;
    for (std::size_t i = 0; i != model::policy_field_count; ++i) {
        const auto field = static_cast<policy_field>(i);
        all.emplace_back(field, of.it().policy.values().number(field));
    }
    const auto before = of.it().policy;
    const auto what = of.asks(all);
    const auto judged = judge_alteration(
      of.group.objects,
      what,
      of.defaults,
      {byte_count{1'052'672}, altered_topic::takes},
      of.served());
    ASSERT_TRUE(judged.goes);
    EXPECT_EQ(judged.would.answer, said(applied, 2));
    EXPECT_EQ(judged.more, planned_load{});
    ASSERT_TRUE(judged.would.policy);
    for (std::size_t i = 0; i != model::policy_field_count; ++i) {
        const auto field = static_cast<policy_field>(i);
        EXPECT_TRUE(judged.would.policy->values().set.contains(field));
        EXPECT_EQ(
          judged.would.policy->values().number(field),
          before.values().number(field));
    }
    const auto bad = of.asks({{retry_depth, 3}, {segment_lifetime, 1}});
    EXPECT_EQ(
      of.alter(bad),
      command_answer::invalid(
        segment_lifetime, model::bounds_of(segment_lifetime).most));
    EXPECT_EQ(of.it().policy, before);
}

// One that nobody ever named makes way for a retention that is set below it,
// and one that somebody named is refused by its name.
TEST(AlterationTest, WhatNobodyNamedMakesWay) {
    altered_topic of;
    auto what = of.asks({{retention_time, 60 * second}});
    what.may_expire_data = true;
    ASSERT_EQ(of.alter(what), said(applied, 2));
    EXPECT_EQ(of.it().policy.values().retry_window.nanoseconds(), 60 * second);
    EXPECT_EQ(
      of.it().policy.values().segment_lifetime.nanoseconds(), 60 * second);
    // And rises with it again.
    ASSERT_EQ(of.alter(of.asks({{retention_time, 7 * day}})), said(applied, 3));
    EXPECT_EQ(of.it().policy.values().retry_window.nanoseconds(), day);
    EXPECT_EQ(of.it().policy.values().segment_lifetime.nanoseconds(), hour);
    for (const auto field : {retry_window, segment_lifetime}) {
        altered_topic other{{{field, hour}}};
        what = other.asks({{retention_time, 60 * second}});
        what.may_expire_data = true;
        EXPECT_EQ(
          other.alter(what), command_answer::invalid(field, 60 * second));
        EXPECT_EQ(other.it().policy_version, version(1));
    }
}

// Whoever asks again is told what was answered for as long as the topic keeps
// it, and after that whether it may have been.
TEST(AlterationTest, ARetryAfterOtherChanges) {
    altered_topic of;
    const auto first = of.asks({{retry_depth, 2}});
    ASSERT_EQ(of.alter(first), said(applied, 2));
    // With all that the first one was told.
    const auto same = of.judge(first);
    EXPECT_FALSE(same.goes);
    EXPECT_EQ(same.would.policy, of.it().policy);
    const auto stranger = [&] {
        auto late = first;
        late.request = identity<model::command_id>(of.group.ids);
        return late;
    }();
    for (std::uint8_t i = 0; i != 3; ++i) {
        ASSERT_EQ(
          of.alter(of.asks({{retry_depth, 10U + i}})), said(applied, 3U + i));
        // Its own first answer; the policy of that version is gone.
        const auto again = of.judge(first);
        EXPECT_EQ(again.would.answer, said(applied, 2));
        EXPECT_FALSE(again.goes);
        EXPECT_FALSE(again.would.policy);
        // Of another client's it is known that the change was not its own.
        EXPECT_EQ(of.alter(stranger), said(stale_epoch, 3U + i));
    }
    const auto before = of.it();
    ASSERT_EQ(of.alter(of.asks({{retry_depth, 20}})), said(applied, 6));
    for (const auto& late : {first, stranger}) {
        EXPECT_EQ(of.alter(late), said(outcome_unknown, 6));
        EXPECT_EQ(of.it().policy_version, version(6));
    }
    // One that was made over a version whose change is still known is stale.
    auto second_one = stranger;
    second_one.expected = version(2);
    EXPECT_EQ(of.alter(second_one), said(stale_epoch, 6));
    // The same once the topic is being deleted.
    ASSERT_TRUE(of.group.run(delete_topic{of.body.topic, epoch(1), {}}));
    EXPECT_EQ(of.alter(first), said(outcome_unknown, 6));
    second_one.expected = version(4);
    EXPECT_EQ(of.alter(second_one), said(illegal_transition, std::uint64_t{4}));
    EXPECT_NE(before, of.it());
}

// A range takes the policy that its topic has, if it has not, and none that the
// topic has left behind, in whatever order they come.
TEST(AlterationTest, ARangeTakesItsTopicsPolicyAlone) {
    for (std::uint64_t seed = 0; seed != 50; ++seed) {
        altered_topic of;
        const auto id = of.body.first_range;
        std::vector<update_range_policy> all{{id, version(1), of.it().policy}};
        draws from{seed};
        std::uint64_t has = 1;
        for (int i = 0; i != 40; ++i) {
            if (from.below(4) == 0) {
                const auto depth = 1 + all.size() % 32;
                ASSERT_EQ(
                  of.alter(of.asks({{retry_depth, depth}})),
                  said(applied, all.size() + 1));
                all.push_back({id, of.it().policy_version, of.it().policy});
            }
            const auto& one = all[from.below(all.size())];
            const auto comes = one.version.value();
            const bool goes = comes == all.size() && comes != has;
            const auto what = of.group.made(one);
            EXPECT_EQ(changes(of.group.objects, what), goes);
            if (goes) has = comes;
            EXPECT_EQ(of.group.apply(what), said(applied, has));
            EXPECT_EQ(of.its().policy_version.value(), has);
            EXPECT_EQ(of.its().policy, all[has - 1].policy);
            of.holds();
        }
        EXPECT_GT(has, 1U);
    }
    // One that is being deleted has no more use for one.
    altered_topic of;
    of.segments(1, 100, hour);
    ASSERT_EQ(of.alter(of.asks({{retry_depth, 1}})), said(applied, 2));
    ASSERT_TRUE(of.group.run(delete_topic{of.body.topic, epoch(1), {}}));
    ASSERT_TRUE(of.group.run(delete_range{of.body.first_range}));
    ASSERT_TRUE(of.group.run(sealing_active(of.its(), 0)));
    ASSERT_EQ(of.its().state, range_state::deleting);
    EXPECT_EQ(of.carry(), said(applied, 1));
    EXPECT_EQ(of.its().policy_version, version(1));
}

// What the answer says that a policy lets go at once is what an expiry under it
// then takes.
TEST(AlterationTest, SaysWhatItLetsGo) {
    altered_topic of;
    of.segments(10, 100'000'000, hour);
    of.passes(2 * day);
    ASSERT_TRUE(of.group.run(trim_range{of.body.first_range, offset(10), {}}));
    auto what = of.asks({{retention_time, 2 * day + 5 * hour + 1}});
    what.validate_only = true;
    const auto judged = of.judge(what);
    EXPECT_EQ(judged.would.answer.result, would_expire_data);
    // Seven are that old, of which two had left already.
    const auto may_go = [&](const model::topic_policy& policy) {
        const auto& rows = of.its().segments;
        return allowed_by(policy, rows, fixed_segments(of.its()), of.served())
          .segments();
    };
    what.may_expire_data = true;
    const auto would = of.judge(what).would;
    const auto gone = may_go(*would.policy);
    ASSERT_GT(gone, 2U);
    EXPECT_EQ(would.segments, gone - 2);
    EXPECT_EQ(would.bytes, byte_count{(gone - 2) * 100'000'000ULL});
    EXPECT_EQ(judged.would.segments, would.segments);
    // By size.
    what = of.asks({{retention_bytes, 1'000'000'000}, {retry_window, hour}});
    what.may_expire_data = true;
    EXPECT_EQ(of.judge(what).would.segments, 0U);
    what = of.asks(
      {{segment_bytes, 100'000'000}, {retention_bytes, 300'000'000}});
    what.may_expire_data = true;
    const auto by_size = of.judge(what);
    ASSERT_TRUE(by_size.goes);
    EXPECT_EQ(by_size.would.segments, 5U);
    ASSERT_EQ(of.alter(what), said(applied, 2));
    EXPECT_EQ(of.judge(what).would.segments, 5U);
    // The range goes by the policy that it has until it is given the other.
    const expire_segments expiry{of.body.first_range, offset(35)};
    EXPECT_EQ(of.group.run(expiry)->result, stale_epoch);
    ASSERT_EQ(of.carry(), said(applied, 2));
    EXPECT_EQ(of.group.run(expiry), said(applied, 35));
}

// While a range is still to take its topic's policy it is planned for by the
// larger of the two, however the state was come to.
TEST(AlterationTest, ARangeThatIsBehindIsPlannedForByTheLarger) {
    altered_topic of{{{retention_time, 2 * day}}};
    auto& group = of.group;
    const auto planned = [&] { return group.objects.planned(4); };
    const auto of_policy = [&](const model::topic_policy& policy) {
        return creation_plan(policy, 4);
    };
    const auto first = planned();
    const auto small = of.it().policy;
    auto raise = of.asks({{retention_time, 6 * day}});
    const auto judged = of.judge(raise);
    auto more = of_policy(*judged.would.policy);
    more -= of_policy(small);
    EXPECT_EQ(judged.more, more);
    ASSERT_EQ(of.alter(raise), said(applied, 2));
    auto expected = first;
    expected += more;
    EXPECT_EQ(planned(), expected);
    // A start finds the same.
    const auto again = loaded(group.objects.group, group.snapshot(), group.at);
    ASSERT_TRUE(again);
    EXPECT_EQ(again->objects.planned(4), expected);
    EXPECT_EQ(again->objects.ahead, group.objects.ahead);
    ASSERT_EQ(of.carry(), said(applied, 2));
    EXPECT_EQ(planned(), expected);
    EXPECT_EQ(group.objects.ahead, planned_load{});
    // One that is lowered is planned for as before until the range has it, and
    // needs nothing.
    auto lower = of.asks({{retention_time, day}});
    lower.may_expire_data = true;
    EXPECT_EQ(of.judge(lower).more, planned_load{});
    ASSERT_EQ(of.alter(lower), said(applied, 3));
    EXPECT_EQ(planned(), expected);
    ASSERT_EQ(of.carry(), said(applied, 3));
    EXPECT_LT(planned().own, first.own);
    // Up and down again before the range had either.
    const auto low = planned();
    ASSERT_EQ(of.alter(of.asks({{retention_time, 7 * day}})), said(applied, 4));
    EXPECT_GT(planned().own, low.own);
    lower = of.asks({{retention_time, day}});
    lower.may_expire_data = true;
    ASSERT_EQ(of.alter(lower), said(applied, 5));
    EXPECT_EQ(planned(), low);
    // A larger one that was overtaken on its way to the range comes to nothing:
    // nobody holds what it would need any more.
    ASSERT_EQ(of.carry(), said(applied, 5));
    ASSERT_EQ(of.alter(of.asks({{retention_time, 7 * day}})), said(applied, 6));
    const update_range_policy late{
      of.body.first_range, of.it().policy_version, of.it().policy};
    lower = of.asks({{retention_time, day}});
    lower.may_expire_data = true;
    ASSERT_EQ(of.alter(lower), said(applied, 7));
    EXPECT_EQ(planned(), low);
    ASSERT_EQ(group.run(late), said(applied, 5));
    of.holds();
    EXPECT_EQ(planned(), low);
    ASSERT_EQ(of.carry(), said(applied, 7));
    ASSERT_EQ(of.alter(of.asks({{retention_time, 6 * day}})), said(applied, 8));
    ASSERT_EQ(of.alter(of.asks({{retention_time, 7 * day}})), said(applied, 9));
    EXPECT_NE(group.objects.ahead, planned_load{});
    // One that takes no more appends has what it has.
    ASSERT_TRUE(group.run(seal_range{of.body.first_range}));
    EXPECT_EQ(group.objects.ahead, planned_load{});
    EXPECT_EQ(
      of.judge(of.asks({{retention_time, 9 * day}})).more, planned_load{});
    of.holds();
}

} // namespace
} // namespace kwaque::metadata
