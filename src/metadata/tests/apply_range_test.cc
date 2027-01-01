#include "src/base/units.h"
#include "src/codec/digest.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_manifest.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/state_walk.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/metadata/tests/range_fixture.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/outcome.h"
#include "src/model/position.h"
#include "src/model/served_time.h"
#include "src/model/topic_policy.h"
#include "src/model/topic_state.h"
#include "src/runtime/time.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::metadata {
namespace {
using namespace testing;
using enum model::metadata_result;
using state = model::range_state;

command_answer said(model::metadata_result with, std::uint64_t number) {
    return command_answer::with(with, number);
}
command_answer in(state now) {
    return said(illegal_transition, static_cast<std::uint64_t>(now));
}

// A topic with its range, and what is done to the range.
struct one_range final {
    explicit one_range(std::uint64_t seed = 7)
      : group(0, 1, seed)
      , topic(group.topic_of(group.name("t"))) {
        EXPECT_TRUE(group.run(topic));
    }
    [[nodiscard]] const range* find() const {
        return group.objects.ranges.find(topic.first_range);
    }
    [[nodiscard]] const range& now() const { return *find(); }
    [[nodiscard]] model::segment_id segment() {
        return identity<model::segment_id>(group.ids);
    }
    // One that does something, and that a group which counts for it took.
    command_answer run(command_body what) {
        if (std::holds_alternative<delete_range>(what)) topic_goes();
        const auto made = group.made(std::move(what));
        EXPECT_TRUE(changes(group.objects, made));
        decided.reset();
        const auto told = group.apply(made, &decided);
        EXPECT_TRUE(told);
        EXPECT_EQ(told->result, applied);
        holds();
        return told.value_or(command_answer{});
    }
    // One that changes nothing: what it is answered.
    command_answer still(command_body what) {
        const auto made = group.made(std::move(what));
        const auto before = find() ? std::optional{now()} : std::nullopt;
        decided.reset();
        const auto told = group.apply(made, &decided);
        EXPECT_FALSE(decided);
        EXPECT_TRUE(told);
        const auto after = find() ? std::optional{now()} : std::nullopt;
        EXPECT_EQ(before, after);
        if (told && told->result == applied)
            EXPECT_FALSE(changes(group.objects, made));
        holds();
        return told.value_or(command_answer{});
    }
    // A range is deleted for its topic's deletion.
    void topic_goes() {
        const auto* there = group.objects.topics.find(topic.topic);
        if (there && there->state != model::topic_state::deleting)
            EXPECT_TRUE(group.run(delete_topic{topic.topic, there->epoch, {}}));
    }
    void holds() const {
        if (const auto* there = find()) EXPECT_TRUE(is_valid(*there));
        EXPECT_EQ(group.account.held().value(), group.objects.held());
    }

    void passes(std::uint64_t seconds) {
        group.passed = runtime::monotonic_duration{
          group.passed.nanoseconds() + seconds * 1'000'000'000};
    }

    // What no command does, or none that is there yet.
    template<typename Change>
    void by_hand(const Change& change) {
        const auto before = group.objects.held();
        group.objects.ranges.change(
          topic.first_range, group.at, [&](range& one) {
              change(one);
              one.closed_segments = one.segments.size();
          });
        group.account.settle(before, group.objects.held());
        holds();
    }

    void open() { run(opening(now(), segment())); }
    void roll(std::uint64_t offsets) {
        run(rolling(now(), offsets, segment()));
    }
    void seal(std::uint32_t at) { run(sealing(now(), now().segments[at])); }

    // Rows from `end` on that are sealed, each of so many offsets.
    void sealed_rows(int rows, std::uint64_t offsets) {
        if (!now().active) open();
        for (int i = 0; i != rows; ++i) {
            roll(offsets);
            seal(now().segments.size() - 1);
        }
    }

    held_group group;
    create_topic topic;
    // Of the last command.
    std::optional<decision> decided;
};
constexpr std::uint64_t a_day = 86'400;

TEST(RangeApplyTest, ASegmentIsOpenedRolledAndSealed) {
    one_range of;
    const auto first = of.segment(), second = of.segment();
    EXPECT_EQ(of.run(opening(of.now(), first)), said(applied, 0));
    const auto opened = of.group.at;
    ASSERT_TRUE(of.now().active);
    EXPECT_EQ(
      *of.now().active,
      (range_segment{
        .segment = first,
        .generation = generation(1),
        .origin = offset(0),
        .opened = opened,
        .maximum_data = limits().maximum_data,
        .maximum_lifetime = limits().maximum_lifetime,
        .retry_depth = 8}));
    EXPECT_EQ(of.now().next_generation, generation(2));
    EXPECT_EQ(of.run(rolling(of.now(), 50, second)), said(applied, 50));
    const auto rolled = of.group.objects.self->last_proposed_at;
    EXPECT_EQ(of.now().active->segment, second);
    EXPECT_EQ(of.now().active->opened, of.group.at);
    EXPECT_EQ(of.now().active->origin, offset(50));
    EXPECT_EQ(of.now().end, offset(50));
    ASSERT_EQ(of.now().segments.size(), 1U);
    EXPECT_EQ(
      of.now().segments[0],
      (closed_segment{
        .segment = first,
        .generation = generation(1),
        .begin = offset(0),
        .end = offset(50),
        .ended_at = rolled,
        .facts = {},
        .reasons = end_reasons{end_reason::size}}));
    EXPECT_EQ(of.now().last_append, runtime::wall_time{});
    of.seal(0);
    const auto& sealed = of.now().segments[0];
    EXPECT_EQ(sealed.state, closed_state::sealed);
    EXPECT_EQ(sealed.facts, facts_of(0, 50));
    EXPECT_EQ(sealed.ended_at, rolled);
    EXPECT_EQ(of.now().last_append, facts_of(0, 50).max_append);
    // None of this is a state of the range's own.
    EXPECT_EQ(of.now().epoch.value(), 1U);
    EXPECT_EQ(of.now().state, state::active);
}

// Every command in every state of a range, each as its sender would have it.
TEST(RangeApplyTest, EveryStepIsTheTables) {
    // Active with a segment and one closed, the same with no segment, sealing,
    // marked for its deletion, sealed, and being deleted.
    const auto in_state = [](std::size_t which) {
        auto of = std::make_unique<one_range>();
        of->open();
        of->roll(10);
        if (which == 1) of->run(failing_active(of->now(), 5));
        if (which == 2 || which == 3)
            of->run(seal_range{of->topic.first_range});
        if (which == 3) of->run(delete_range{of->topic.first_range});
        if (which >= 4) {
            of->run(seal_range{of->topic.first_range});
            of->run(sealing_active(of->now(), 5));
        }
        if (which == 5) of->run(delete_range{of->topic.first_range});
        return of;
    };
    constexpr std::array states{
      state::active,
      state::active,
      state::sealing,
      state::sealing,
      state::sealed,
      state::deleting};
    enum expected : std::uint8_t { changes_it, stands, refused };
    struct tried final {
        const char* name;
        std::function<command_body(one_range&)> make;
        std::array<expected, 6> then;
    };
    // The range's second segment, active or not any more.
    const auto second = [](const range& of) {
        return of.active ? of.active->segment : of.segments.back().segment;
    };
    const std::vector<tried> all{
      {"seal_range",
       [](one_range& of) { return seal_range{of.topic.first_range}; },
       {changes_it, changes_it, stands, stands, stands, stands}},
      {"delete_range",
       [](one_range& of) { return delete_range{of.topic.first_range}; },
       {changes_it, changes_it, changes_it, stands, changes_it, stands}},
      {"update_range_policy",
       [](one_range& of) {
           return update_range_policy{
             of.topic.first_range,
             model::policy_version::make(2).value(),
             of.now().policy};
       },
       {changes_it, changes_it, changes_it, changes_it, changes_it, stands}},
      {"open_segment",
       [](one_range& of) { return opening(of.now(), of.segment()); },
       {refused, changes_it, refused, refused, refused, refused}},
      {"begin_roll",
       [&](one_range& of) {
           const auto& now = of.now();
           return begin_roll{
             .range = now.id,
             .active = second(now),
             .active_generation = generation(2),
             .cut = offset(15),
             .successor = of.segment(),
             .successor_generation = generation(3),
             .limits = limits(),
             .reasons = end_reasons{end_reason::topic}};
       },
       {changes_it, refused, refused, refused, refused, refused}},
      {"fail_roll of the active one",
       [&](one_range& of) {
           return fail_roll{
             .range = of.now().id,
             .segment = second(of.now()),
             .successor = {},
             .end = offset(15),
             .failure = segment_failure::space};
       },
       {changes_it, stands, changes_it, changes_it, stands, stands}},
      {"fail_roll of the one before it",
       [&](one_range& of) {
           return fail_roll{
             .range = of.now().id,
             .segment = of.now().segments[0].segment,
             .successor = second(of.now()),
             .end = offset(9),
             .failure = segment_failure::space};
       },
       {changes_it, stands, changes_it, changes_it, stands, stands}},
      {"seal_segment of the active one",
       [&](one_range& of) {
           return seal_segment{
             .range = of.now().id,
             .segment = second(of.now()),
             .generation = generation(2),
             .begin = offset(10),
             .end = offset(15),
             .facts = facts_of(10, 15),
             .reasons = end_reasons{end_reason::idle_age}};
       },
       {changes_it, changes_it, changes_it, changes_it, stands, stands}},
      {"seal_segment of the one before it",
       [](one_range& of) { return sealing(of.now(), of.now().segments[0]); },
       {changes_it, changes_it, changes_it, changes_it, changes_it, stands}},
    };
    for (const auto& one : all)
        for (std::size_t which = 0; which != 6; ++which) {
            SCOPED_TRACE(
              std::string{one.name} + " in " + std::to_string(which));
            auto of = in_state(which);
            ASSERT_EQ(of->now().state, states.at(which));
            ASSERT_EQ(of->now().deletion_asked, which == 3);
            auto what = one.make(*of);
            if (std::holds_alternative<delete_range>(what)) of->topic_goes();
            switch (one.then.at(which)) {
            case changes_it:
                of->run(what);
                // It comes again, and finds its work done.
                if (of->find()) EXPECT_EQ(of->still(what).result, applied);
                break;
            case stands:
                EXPECT_EQ(of->still(what).result, applied);
                break;
            case refused:
                EXPECT_EQ(
                  of->still(what),
                  which < 2 ? said(stale_epoch, 3) : in(states.at(which)));
                break;
            }
        }
}

// What a range's commands answer to one that has another place, or no range.
TEST(RangeApplyTest, ARangeIsFoundInItsOwnGroup) {
    held_group group{0, 2, 11};
    const auto topic = group.topic_of(group.name("t"));
    ASSERT_TRUE(group.run(topic));
    const auto elsewhere = [&] {
        for (;;) {
            const auto drawn = identity<model::range_id>(group.ids);
            if (model::vnode_of(2, model::key_hash(drawn)) == 1) return drawn;
        }
    }();
    auto far = *group.objects.ranges.find(topic.first_range);
    far.id = elsewhere;
    range missing = far;
    missing.id = group.here<model::range_id>();
    const auto segment = identity<model::segment_id>(group.ids);
    const auto each = [&](const range& of) {
        auto written = of;
        written.active = range_segment{
          .segment = segment,
          .generation = generation(1),
          .opened = model::log_index{1},
          .retry_depth = 1};
        written.next_generation = generation(2);
        return std::vector<command_body>{
          seal_range{of.id},
          delete_range{of.id},
          opening(of, segment),
          rolling(written, 5, identity<model::segment_id>(group.ids)),
          failing_active(written, 5),
          sealing_active(written, 5),
          expire_segments{of.id, offset(5)},
          segments_deleted{of.id, offset(5)},
          trim_range{of.id, offset(5), {}},
          declare_lost{of.id, {}, {{offset(0), segment}}}};
    };
    for (const auto& what : each(far))
        EXPECT_EQ(group.run(what).error(), command_defect::foreign_group);
    for (const auto& what : each(missing))
        EXPECT_EQ(*group.run(what), said(not_found, 0));
}

// Of the right state and not of the segment, the generation or the offset that
// the range has.
TEST(RangeApplyTest, OnlyWhatItsWriterSawIsChanged) {
    one_range of;
    const auto first = of.segment();
    auto open = opening(of.now(), first);
    open.generation = generation(2);
    EXPECT_EQ(of.still(open), said(stale_epoch, 1));
    open = opening(of.now(), first);
    open.origin = offset(1);
    EXPECT_EQ(of.still(open), said(out_of_range, 0));
    of.run(opening(of.now(), first));
    // Another, of the generation that it has.
    open = opening(of.now(), of.segment());
    open.generation = generation(1);
    EXPECT_EQ(of.still(open), said(stale_epoch, 2));

    of.roll(10);
    auto roll = rolling(of.now(), 5, of.segment());
    roll.active = first;
    EXPECT_EQ(of.still(roll), said(stale_epoch, 3));
    roll = rolling(of.now(), 5, of.segment());
    roll.active_generation = generation(1);
    EXPECT_EQ(of.still(roll), said(stale_epoch, 3));
    roll = rolling(of.now(), 5, of.segment());
    roll.cut = offset(9);
    EXPECT_EQ(of.still(roll), said(out_of_range, 10));

    // Its successor is another, or none is said to be there.
    auto fail = failing_rolled(of.now(), offset(9));
    fail.successor = of.segment();
    EXPECT_EQ(of.still(fail), said(stale_epoch, 3));
    fail.successor = {};
    EXPECT_EQ(of.still(fail), said(stale_epoch, 3));
    EXPECT_EQ(
      of.still(failing_rolled(of.now(), offset(11))), said(out_of_range, 10));
    // One whose segment does not begin the range.
    {
        one_range other;
        other.open();
        other.roll(10);
        other.roll(10);
        EXPECT_EQ(
          other.still(failing_rolled(other.now(), offset(9))),
          said(out_of_range, 10));
    }
    auto before = failing_active(of.now(), 0);
    before.end = offset(9);
    EXPECT_EQ(of.still(before), said(out_of_range, 10));
    // One that the range does not know was ended long ago.
    fail = failing_active(of.now(), 0);
    fail.segment = of.segment();
    EXPECT_EQ(of.still(fail), said(applied, 10));

    const auto row = of.now().segments[0];
    auto seal = sealing(of.now(), row);
    seal.end = offset(9);
    seal.facts = facts_of(0, 9);
    EXPECT_EQ(of.still(seal), said(out_of_range, 10));
    seal = sealing(of.now(), row);
    seal.begin = offset(1);
    seal.facts = facts_of(1, 10);
    EXPECT_EQ(of.still(seal), said(out_of_range, 0));
    seal = sealing(of.now(), row);
    seal.segment = of.segment();
    EXPECT_EQ(of.still(seal), said(stale_epoch, 3));
    seal = sealing(of.now(), row);
    seal.generation = generation(3);
    EXPECT_EQ(of.still(seal), said(stale_epoch, 3));
    // One that says nothing of why takes the segment for one that was ended.
    auto active = sealing_active(of.now(), 5);
    active.reasons = {};
    EXPECT_EQ(of.still(active), said(stale_epoch, 3));
    active = sealing_active(of.now(), 5);
    active.begin = offset(11);
    active.facts = facts_of(11, 15);
    EXPECT_EQ(of.still(active), said(out_of_range, 10));
}

// A segment that ends where it began, by each of the commands that end one: it
// leaves no row, and its generation is no other's.
TEST(RangeApplyTest, AnEmptySegmentLeavesNoRow) {
    for (const bool after_one : {false, true})
        for (int by = 0; by != 4; ++by) {
            SCOPED_TRACE(by);
            one_range of;
            of.open();
            if (after_one) of.roll(10);
            const std::uint64_t rows = after_one ? 1 : 0;
            const auto gone = of.now().active->generation;
            const auto origin = of.now().active->origin;
            if (by == 0) of.roll(0);
            if (by == 1) of.run(failing_active(of.now(), 0));
            if (by == 2) of.run(sealing_active(of.now(), 0));
            if (by == 3) {
                // Of one that a roll had ended higher.
                of.roll(7);
                of.run(failing_rolled(of.now(), origin));
            }
            EXPECT_EQ(of.now().segments.size(), rows);
            EXPECT_EQ(of.now().end, origin);
            EXPECT_EQ(of.now().active.has_value(), by == 0);
            EXPECT_EQ(state_of(of.now(), gone), generation_state::discarded);
            if (by == 3)
                EXPECT_EQ(
                  state_of(of.now(), generation(gone.value() + 1)),
                  generation_state::discarded);
            // Its seal may still come.
            auto as_it_was = of.now();
            as_it_was.active = range_segment{
              .segment = of.segment(), .generation = gone, .origin = origin};
            EXPECT_EQ(of.still(sealing_active(as_it_was, 0)).result, applied);
        }
}

// The command that fixes the last end seals the range, or has it go.
TEST(RangeApplyTest, AnEndSealsTheRange) {
    for (const bool marked : {false, true})
        for (const bool empty : {false, true})
            for (int by = 0; by != 3; ++by) {
                SCOPED_TRACE(
                  std::to_string(by) + (marked ? " marked" : "")
                  + (empty ? " empty" : ""));
                one_range of;
                const auto id = of.topic.first_range;
                of.open();
                if (by == 2) of.roll(empty ? 5 : 10);
                EXPECT_EQ(of.run(seal_range{id}), said(applied, 2));
                if (marked)
                    EXPECT_EQ(of.run(delete_range{id}), said(applied, 2));
                EXPECT_EQ(of.now().state, state::sealing);
                EXPECT_FALSE(of.now().sealed_at.is_valid());
                const std::uint64_t end = empty ? 0 : 5;
                if (by == 0) of.run(sealing_active(of.now(), end));
                if (by == 1) of.run(failing_active(of.now(), end));
                if (by == 2) of.run(failing_rolled(of.now(), offset(end)));
                const auto at = of.group.objects.self->last_proposed_at;
                if (marked && empty) {
                    EXPECT_FALSE(of.find());
                    continue;
                }
                EXPECT_EQ(
                  of.now().state, marked ? state::deleting : state::sealed);
                EXPECT_FALSE(of.now().deletion_asked);
                EXPECT_EQ(of.now().epoch.value(), 3U);
                EXPECT_EQ(of.now().sealed_at, at);
                EXPECT_EQ(of.now().end, offset(end));
                EXPECT_EQ(of.now().begin, offset(marked ? end : 0));
                EXPECT_EQ(of.now().segments.size(), empty ? 0U : 1U);
            }
}

// One with nothing to wait for is sealed, deleted and gone at once.
TEST(RangeApplyTest, ARangeWithNoSegmentWaitsForNothing) {
    for (const bool sealed_first : {false, true}) {
        one_range of;
        const auto id = of.topic.first_range;
        if (sealed_first) {
            EXPECT_EQ(of.run(seal_range{id}), said(applied, 2));
            EXPECT_EQ(of.now().state, state::sealed);
            EXPECT_TRUE(of.now().sealed_at.is_valid());
        }
        EXPECT_EQ(
          of.run(delete_range{id}), said(applied, sealed_first ? 3 : 2));
        EXPECT_FALSE(of.find());
        EXPECT_EQ(of.still(delete_range{id}), said(not_found, 0));
    }
}

// A range that its topic sends keys to is not deleted, in whichever state, nor
// is it marked for that. One whose keys others took is, whatever its topic is.
TEST(RangeApplyTest, ARangeIsNotDeletedUnderItsTopic) {
    for (const int how : {0, 1, 2}) {
        one_range of;
        const auto id = of.topic.first_range;
        of.open();
        if (how != 0) of.run(seal_range{id});
        if (how == 2) of.run(sealing_active(of.now(), 5));
        EXPECT_EQ(of.still(delete_range{id}), in(of.now().state));
        ASSERT_TRUE(of.group.objects.topic_ranges.change(
          {of.topic.topic, id}, of.group.at, [](topic_range& row) {
              row.place.retired = true;
              row.retired_at = row.created_at;
          }));
        const auto made = of.group.made(delete_range{id});
        EXPECT_TRUE(changes(of.group.objects, made));
        EXPECT_EQ(of.group.apply(made)->result, applied);
    }
}

// A start that a trim put within a segment holds the segment's end above it,
// whoever finds or decides that: else the next one would open below the start.
TEST(RangeApplyTest, NoSegmentEndsBelowTheStart) {
    const auto trimmed = [](one_range& of, std::uint64_t to) {
        of.run(trim_range{of.now().id, offset(to), {}});
    };
    one_range of;
    of.open();
    trimmed(of, 5);
    const auto below = said(out_of_range, 5);
    EXPECT_EQ(of.still(rolling(of.now(), 4, of.segment())), below);
    EXPECT_EQ(of.still(failing_active(of.now(), 0)), below);
    EXPECT_EQ(of.still(failing_active(of.now(), 4)), below);
    EXPECT_EQ(of.still(sealing_active(of.now(), 0)), below);
    EXPECT_EQ(of.still(sealing_active(of.now(), 4)), below);
    of.roll(10);
    EXPECT_EQ(of.still(failing_rolled(of.now(), offset(4))), below);
    EXPECT_EQ(of.run(failing_rolled(of.now(), offset(5))), said(applied, 5));
    of.open();
    EXPECT_EQ(of.now().active->origin, offset(5));
}

// A copy of a command that says something else than what stands is told so.
TEST(RangeApplyTest, ARepeatWithOtherWordsIsRefused) {
    one_range of;
    of.open();
    const auto next = of.segment();
    auto roll = rolling(of.now(), 10, next);
    of.run(roll);
    EXPECT_EQ(of.still(roll), said(applied, 10));
    roll.cut = offset(9);
    EXPECT_EQ(of.still(roll), said(out_of_range, 10));
    auto seal = sealing(of.now(), of.now().segments[0]);
    of.run(seal);
    EXPECT_EQ(of.still(seal), said(applied, 10));
    const auto sealed = seal.facts;
    for (int which = 0; which != 4; ++which) {
        seal.facts = sealed;
        if (which == 0) --seal.facts.records;
        if (which == 1) seal.facts.data = byte_count{1};
        if (which == 2) seal.facts.content = codec::segment_content_digest{{7}};
        if (which == 3) seal.facts.max_append = runtime::wall_time{99};
        EXPECT_EQ(of.still(seal), in(state::active)) << which;
    }
}

// The start finds the file of a segment that ended long ago gone, or shorter
// than its end: nothing falls that something was built on.
TEST(RangeApplyTest, AnEndFallsOnce) {
    one_range of;
    of.open();
    of.roll(10);
    // A failure found it at 8, and its successor held nothing.
    const auto fallen = failing_rolled(of.now(), offset(8));
    of.run(fallen);
    const auto first = of.now().segments[0];
    EXPECT_EQ(first.end, offset(8));
    EXPECT_TRUE(first.reasons.has(end_reason::failed));
    EXPECT_TRUE(first.reasons.has(end_reason::size));
    EXPECT_FALSE(of.now().active);
    // The next one is opened where it ended, and takes acknowledged records.
    of.open();
    EXPECT_EQ(of.now().active->generation, generation(3));
    EXPECT_EQ(of.now().active->origin, offset(8));
    EXPECT_EQ(fixed_segments(of.now()), 1U);
    EXPECT_EQ(of.still(fallen), said(applied, 8));
    // Whoever takes that one for the successor would throw it away.
    auto again = failing_rolled(of.now(), offset(0));
    EXPECT_EQ(of.still(again), in(state::active));
    // Nor one that ended by a failure with the next opened right after it.
    of.run(failing_active(of.now(), 4));
    of.open();
    again = failing_rolled(of.now(), offset(9));
    EXPECT_EQ(of.still(again), in(state::active));
    // Nor one that is sealed, whose roll's successor takes appends.
    of.roll(5);
    EXPECT_EQ(fixed_segments(of.now()), 2U);
    of.seal(2);
    EXPECT_EQ(fixed_segments(of.now()), 3U);
    again = failing_rolled(of.now(), offset(13));
    EXPECT_EQ(of.still(again), in(state::active));
    EXPECT_EQ(of.still(fallen), said(applied, 17));
}

// All of it was found up to the cut: that is its end for good, and what its
// successor took stays.
TEST(RangeApplyTest, AnEndIsFoundAtTheCut) {
    one_range of;
    of.open();
    of.roll(10);
    const auto next = of.now().active->segment;
    auto found = failing_rolled(of.now(), offset(9));
    found.successor = {};
    EXPECT_EQ(of.still(found), said(stale_epoch, 3));
    found.end = offset(10);
    EXPECT_EQ(of.run(found), said(applied, 10));
    EXPECT_EQ(of.now().active->segment, next);
    EXPECT_EQ(fixed_segments(of.now()), 1U);
    EXPECT_TRUE(of.now().segments[0].reasons.found());
    EXPECT_EQ(of.still(found), said(applied, 10));
    EXPECT_EQ(of.still(failing_rolled(of.now(), offset(9))), in(state::active));
    of.seal(0);
}

// It ends for good at the cut itself too, where all of it was durable.
TEST(RangeApplyTest, AFailureAtTheCutTakesTheSuccessor) {
    one_range of;
    of.open();
    of.roll(10);
    of.run(failing_rolled(of.now(), offset(10)));
    EXPECT_FALSE(of.now().active);
    EXPECT_EQ(of.now().segments[0].end, offset(10));
    EXPECT_EQ(fixed_segments(of.now()), 1U);
    EXPECT_EQ(state_of(of.now(), generation(2)), generation_state::discarded);
}

TEST(RangeApplyTest, ASealOvertakesARoll) {
    one_range of;
    of.open();
    const auto cut = rolling(of.now(), 10, of.segment());
    of.run(seal_range{of.topic.first_range});
    EXPECT_EQ(of.still(cut), in(state::sealing));
    // The segment ends there all the same, with no successor.
    EXPECT_EQ(of.run(sealing_active(of.now(), 10)), said(applied, 10));
    EXPECT_EQ(of.now().state, state::sealed);
    EXPECT_EQ(of.still(cut), in(state::sealed));
}

// Whoever asks again after the range was sealed is told that its segment is
// there: taken for refused, it would be thrown away under the range.
TEST(RangeApplyTest, ACopyOfWhatWasAppliedIsNotRefused) {
    one_range of;
    const auto open = opening(of.now(), of.segment());
    of.run(open);
    of.run(seal_range{of.topic.first_range});
    EXPECT_EQ(of.still(open), said(applied, 0));
    EXPECT_EQ(of.still(opening(of.now(), of.segment())), in(state::sealing));
    one_range other;
    other.open();
    const auto roll = rolling(other.now(), 10, other.segment());
    other.run(roll);
    other.run(delete_range{other.topic.first_range});
    ASSERT_TRUE(other.now().deletion_asked);
    EXPECT_EQ(other.still(roll), said(applied, 10));
    // Its segment ended since, and the range with it.
    other.run(sealing_active(other.now(), 5));
    EXPECT_EQ(other.still(roll), in(state::deleting));
}

// Of a range whose first segment was discarded and that has no row, and of one
// that let some go.
TEST(RangeApplyTest, AGenerationIsToldFromTheRangeAlone) {
    one_range of;
    using enum generation_state;
    EXPECT_EQ(state_of(of.now(), generation(1)), unknown);
    EXPECT_EQ(state_of(of.now(), {}), unknown);
    of.open();
    EXPECT_EQ(state_of(of.now(), generation(1)), active);
    of.run(failing_active(of.now(), 0));
    EXPECT_EQ(state_of(of.now(), generation(1)), discarded);
    of.open();
    of.roll(5);
    of.roll(0);
    of.roll(5);
    const std::array now{discarded, closed, discarded, closed, active, unknown};
    for (std::uint64_t i = 0; i != now.size(); ++i)
        EXPECT_EQ(state_of(of.now(), generation(i + 1)), now.at(i)) << i;
    // The first closed one is let go of, with what lies below it.
    of.run(trim_range{of.now().id, of.now().segments[0].end, {}});
    of.run(segments_deleted{of.now().id, of.now().segments[0].end});
    const std::array then{
      collected, collected, discarded, closed, active, unknown};
    for (std::uint64_t i = 0; i != then.size(); ++i)
        EXPECT_EQ(state_of(of.now(), generation(i + 1)), then.at(i)) << i;
}

// A segment whose device is gone is never sealed. Those after it roll, seal and
// are read on.
TEST(RangeApplyTest, LaterRollsPassOneThatIsNotSealed) {
    one_range of;
    of.open();
    for (int i = 0; i != 11; ++i)
        of.roll(10);
    for (std::uint32_t i = 11; i-- != 1;)
        of.seal(i);
    const auto& rows = of.now().segments;
    EXPECT_EQ(rows.size(), 11U);
    EXPECT_EQ(rows[0].state, closed_state::closing);
    EXPECT_EQ(rows.readable_from(0), 1'000U);
    EXPECT_EQ(fixed_segments(of.now()), 11U);
    // It ends for the range as it ended for its writer, much later.
    of.seal(0);
    EXPECT_EQ(rows.readable_from(0), 1'100U);
}

TEST(RangeApplyTest, AFullManifestTakesNoMore) {
    one_range of;
    of.open();
    of.by_hand([&](range& one) {
        auto row = closed_segment{
          .segment = of.segment(),
          .generation = generation(1),
          .begin = offset(0),
          .end = offset(1),
          .ended_at = model::served_time{1},
          .facts = facts_of(0, 1),
          .reasons = end_reasons{end_reason::size},
          .state = closed_state::sealed};
        for (std::uint64_t i = 1; i != range_segments_max - 1; ++i) {
            row.generation = generation(i);
            row.begin = offset(i - 1);
            row.end = offset(i);
            row.ended_at = model::served_time{i};
            one.segments.close(row);
        }
        one.end = one.active->origin = offset(range_segments_max - 2);
        one.active->generation = generation(range_segments_max - 1);
        one.next_generation = generation(range_segments_max);
    });
    // As late as those rows are.
    of.group.at = model::log_index{range_segments_max};
    ASSERT_TRUE(is_valid(of.now()));
    of.roll(5);
    EXPECT_EQ(of.now().segments.size(), range_segments_max - 1);
    EXPECT_EQ(
      of.still(rolling(of.now(), 5, of.segment())), said(manifest_full, 0));
    // One that holds nothing may be replaced: that adds no row.
    of.roll(0);
    // Nor is the end of the last one held back.
    of.run(sealing_active(of.now(), 5));
    EXPECT_EQ(of.now().segments.size(), range_segments_max);
    EXPECT_EQ(
      of.still(opening(of.now(), of.segment())), said(manifest_full, 0));
    of.run(trim_range{of.now().id, of.now().segments[0].end, {}});
    of.run(segments_deleted{of.now().id, of.now().segments[0].end});
    of.open();
    EXPECT_EQ(
      of.still(rolling(of.now(), 5, of.segment())), said(manifest_full, 0));
}

// What ends a topic's workflow is refused while a range of it that lies here is
// not done with it.
TEST(RangeApplyTest, ATopicWaitsForItsRanges) {
    one_range of;
    const auto topic = of.topic.topic;
    const auto id = of.topic.first_range;
    of.open();
    const auto refused = [&](command_body what, model::topic_state now) {
        EXPECT_EQ(
          *of.group.run(std::move(what)),
          said(illegal_transition, static_cast<std::uint64_t>(now)));
    };
    ASSERT_TRUE(of.group.run(seal_topic{topic, epoch(1), {}}));
    refused(topic_sealed{topic}, model::topic_state::sealing);
    of.run(seal_range{id});
    refused(topic_sealed{topic}, model::topic_state::sealing);
    of.run(sealing_active(of.now(), 5));
    EXPECT_EQ(*of.group.run(topic_sealed{topic}), said(applied, 3));
    ASSERT_TRUE(of.group.run(delete_topic{topic, epoch(3), {}}));
    refused(purge_topic{topic}, model::topic_state::deleting);
    of.run(delete_range{id});
    // Its segment is still there.
    refused(purge_topic{topic}, model::topic_state::deleting);
    ASSERT_TRUE(of.group.objects.ranges.erase(id));
    EXPECT_EQ(*of.group.run(purge_topic{topic}), said(applied, 0));
    EXPECT_EQ(of.group.objects.topics.size(), 0U);
}

// Whoever has a copy of a range has it for itself: it stays as it was, and
// nothing that the group counts turns on it.
TEST(RangeApplyTest, ACopyIsItsHoldersOwn) {
    std::vector<std::uint64_t> held;
    for (const bool copied : {false, true}) {
        one_range of;
        of.open();
        for (int i = 0; i != 70; ++i)
            of.roll(5);
        std::vector<range> copies;
        std::uint64_t most = 0;
        {
            state_walk walk{of.group.objects, of.group.account, of.group.at};
            for (std::uint32_t i = 0; i != 70; ++i) {
                if (copied) copies.push_back(of.now());
                of.seal(i);
                of.roll(5);
                most += of.group.objects.held();
            }
        }
        for (std::uint32_t i = 0; i != copies.size(); ++i) {
            EXPECT_TRUE(is_valid(copies[i]));
            EXPECT_EQ(copies[i].segments.size(), 70 + i);
            EXPECT_EQ(copies[i].segments[i].state, closed_state::closing);
        }
        held.push_back(most);
        held.push_back(of.group.objects.held());
    }
    EXPECT_EQ(held[0], held[2]);
    EXPECT_EQ(held[1], held[3]);
}

// No command adds more than what was asked for it, but for what a walk keeps of
// what it changes, which has a bound too.
TEST(RangeApplyTest, APriceCoversItsCommand) {
    const bool full = std::getenv("KWAQUE_FULL_SWEEPS") != nullptr;
    std::uint64_t most_of_what_is_kept = 0, walks = 0, grew = 0, explained = 0;
    for (std::uint64_t seed = 1; seed != (full ? 300U : 30U); ++seed) {
        one_range of{seed};
        draws from{seed};
        std::unique_ptr<state_walk> walk;
        const auto kept = std::uint32_t{1} << from.below(9);
        for (int step = 0; step != 1'500; ++step) {
            const auto* now = of.find();
            std::optional<command_body> what;
            const auto drawn = from.below(16);
            if (!now) break;
            if (drawn == 0) {
                walk.reset();
                if (from.below(2) == 0) {
                    walk = std::make_unique<state_walk>(
                      of.group.objects, of.group.account, of.group.at);
                    ++walks;
                }
            } else if (drawn == 1) {
                if (walk && !walk->next()) walk.reset();
            } else if (!now->active) {
                what = opening(*now, of.segment());
            } else if (drawn < 8) {
                what = rolling(*now, from.below(6), of.segment());
            } else if (drawn < 13 && !now->segments.empty()) {
                const auto at = static_cast<std::uint32_t>(
                  now->segments.size() - 1
                  - from.below(std::min(now->segments.size(), 4U)));
                what = sealing(*now, now->segments[at]);
            } else if (drawn == 13) {
                what = failing_active(*now, from.below(3));
            } else if (
              drawn == 14 && fixed_segments(*now) != now->segments.size()) {
                const auto& last = now->segments.back();
                what = failing_rolled(
                  *now, from.below(2) == 0 ? last.begin : last.end);
            } else if (from.below(3) == 0) {
                // The time of a record's text is that of the draws.
                if (from.below(4) == 0) of.passes(2 * a_day);
                what = kept_to(*now, from);
            } else if (
              now->segments.size() > kept && fixed_segments(*now) != 0) {
                const auto last = static_cast<std::uint32_t>(
                  from.below(fixed_segments(*now)));
                const auto to = now->segments[last].end;
                if (now->begin < to)
                    what = trim_range{now->id, to, {}};
                else
                    what = segments_deleted{now->id, to};
            }
            if (!what) continue;
            const auto made = of.group.made(*what);
            const auto priced = growth(of.group.objects, made);
            const auto kept = walk ? most_kept(of.group.objects, made.body) : 0;
            const auto before = of.group.objects.held();
            const auto told = of.group.apply(made);
            ASSERT_TRUE(told);
            const auto after = of.group.objects.held();
            of.holds();
            // The room for what a segment leaves behind it was taken as it was
            // opened, so that nothing that ends one can lack any.
            const bool keeps_why
              = kind_of(made.body) == command_kind::expire_segments
                || kind_of(made.body) == command_kind::trim_range
                || kind_of(made.body) == command_kind::declare_lost;
            if (!priced.grows && !keeps_why)
                ASSERT_EQ(priced.most, byte_count{});
            ASSERT_LE(after, before + priced.most.value() + kept)
              << "seed " << seed << ", step " << step << ", kind "
              << static_cast<int>(kind_of(made.body));
            if (!walk && after > before && keeps_why) ++explained;
            if (!walk && after > before && !keeps_why) {
                ASSERT_EQ(after, before + priced.most.value());
                ++grew;
            }
            if (walk && after > before + priced.most.value())
                most_of_what_is_kept = std::max(
                  most_of_what_is_kept,
                  100 * (after - before - priced.most.value()) / kept);
        }
        walk.reset();
        of.holds();
    }
    EXPECT_GT(walks, 500U);
    EXPECT_GT(grew, 200U);
    EXPECT_GT(explained, 50U);
    // Some command has a walk keep most of what it may.
    EXPECT_GT(most_of_what_is_kept, 40U);
}

// The commands that raise a range's start, let its rows go or lose them, in
// every state of a range.
TEST(RangeApplyTest, EveryStepOfRetentionIsTheTables) {
    // As in EveryStepIsTheTables: a segment of ten offsets, and one from there
    // on that is active or has five.
    constexpr auto far = 10 + segment_offsets_max;
    const auto first = [](one_range& of) {
        return lost_segment{offset(0), of.now().segments[0].segment};
    };
    const auto second = [](one_range& of) {
        const auto& now = of.now();
        return lost_segment{
          offset(10),
          now.active ? now.active->segment : now.segments[1].segment};
    };
    struct tried final {
        const char* name;
        std::function<command_body(one_range&)> make;
        std::array<command_answer, 6> then;
        // In those it stands.
        std::array<bool, 6> goes;
    };
    const auto at = [](std::uint64_t number) { return said(applied, number); };
    using enum state;
    const std::vector<tried> all{
      {"expire_segments",
       [](one_range& of) { return expire_segments{of.now().id, offset(10)}; },
       {in(active), at(10), in(sealing), in(sealing), at(10), at(15)},
       {false, true, false, false, true, false}},
      {"expire_segments to no row's end",
       [](one_range& of) { return expire_segments{of.now().id, offset(12)}; },
       {said(out_of_range, 10),
        said(out_of_range, 10),
        said(out_of_range, 10),
        said(out_of_range, 10),
        said(out_of_range, 10),
        at(15)},
       {}},
      {"trim_range",
       [](one_range& of) { return trim_range{of.now().id, offset(12), {}}; },
       {at(12), at(12), at(12), at(12), at(12), at(15)},
       {true, true, true, true, true, false}},
      {"trim_range past the last end",
       [](one_range& of) { return trim_range{of.now().id, offset(16), {}}; },
       {at(16),
        said(out_of_range, 15),
        at(16),
        at(16),
        said(out_of_range, 15),
        in(deleting)},
       {true, false, true, true, false, false}},
      {"segments_deleted",
       [](one_range& of) { return segments_deleted{of.now().id, offset(10)}; },
       {in(active), in(active), in(sealing), in(sealing), in(sealed), at(10)},
       {false, false, false, false, false, true}},
      {"declare_lost of the first",
       [&](one_range& of) {
           return declare_lost{of.now().id, {}, {first(of)}};
       },
       {at(10), at(15), at(10), at(10), at(15), at(15)},
       {true, true, true, true, true, false}},
      {"declare_lost of the last",
       [&](one_range& of) {
           return declare_lost{of.now().id, {}, {second(of)}};
       },
       {in(active), at(15), in(sealing), in(sealing), at(15), at(15)},
       {false, true, false, false, true, false}},
      {"declare_lost of both",
       [&](one_range& of) {
           return declare_lost{of.now().id, {}, {first(of), second(of)}};
       },
       {at(far), at(15), at(far), at(far), at(15), at(15)},
       {true, true, true, true, true, false}},
      {"declare_lost of one that it never had",
       [&](one_range& of) {
           return declare_lost{
             of.now().id, {}, {first(of), {offset(10), of.segment()}}};
       },
       {said(not_found, 0),
        said(not_found, 0),
        said(not_found, 0),
        said(not_found, 0),
        said(not_found, 0),
        at(15)},
       {}},
    };
    constexpr std::array after{sealed, active, sealed, deleting, sealed};
    for (const auto& one : all)
        for (std::size_t which = 0; which != 6; ++which) {
            SCOPED_TRACE(
              std::string{one.name} + " in " + std::to_string(which));
            one_range of;
            of.open();
            of.roll(10);
            const auto id = of.now().id;
            if (which == 1) of.run(failing_active(of.now(), 5));
            if (which == 2 || which == 3) of.run(seal_range{id});
            if (which == 3) of.run(delete_range{id});
            if (which >= 4) {
                of.run(seal_range{id});
                of.run(sealing_active(of.now(), 5));
            }
            if (which == 5) of.run(delete_range{id});
            of.passes(8 * a_day);
            const auto before = of.now().state;
            const auto what = one.make(of);
            if (!one.goes.at(which)) {
                EXPECT_EQ(of.still(what), one.then.at(which));
                continue;
            }
            EXPECT_EQ(of.run(what), one.then.at(which));
            // One whose last end that gave is as good as sealed.
            const bool ended = !of.now().active;
            EXPECT_EQ(
              of.now().state,
              before == sealing && ended ? after.at(which) : before);
            // It comes again, and finds its work done.
            EXPECT_EQ(of.still(what).result, applied);
        }
}

// The cases of a log's retention by size and by time, of three segments of
// five records each and one that takes appends.
TEST(RangeApplyTest, RetentionLetsGoOfWhatIsNotToBeKept) {
    // As much as one record has here is a tenth of the least that is kept.
    constexpr std::uint64_t record = 104'858;
    const auto by = [](std::uint64_t kept, std::uint64_t seconds) {
        auto values = model::standard_topic_policy;
        values.assign(model::policy_field::retention_bytes, kept);
        if (kept == 0) values.retention_bytes = model::unlimited_bytes;
        const auto time = seconds == 0 ? model::unlimited_time
                                       : runtime::monotonic_duration{
                                           seconds * 1'000'000'000};
        values.retention_time = time;
        values.retry_window = runtime::monotonic_duration{60'000'000'000};
        values.segment_lifetime = values.retry_window;
        values.segment_bytes = byte_count{1'048'576};
        values.maximum_batch_bytes = byte_count{100'000};
        values.maximum_record_bytes = byte_count{10'000};
        return model::topic_policy::make(values).value();
    };
    const auto three = [](one_range& of, const model::topic_policy& policy) {
        of.by_hand([&](range& one) { one.policy = policy; });
        of.open();
        for (int i = 0; i != 3; ++i) {
            of.roll(5);
            auto what = sealing(of.now(), of.now().segments.back());
            what.facts.data = byte_count{5 * record};
            of.run(what);
        }
    };
    const auto furthest = [](one_range& of) {
        std::uint64_t start = of.now().begin.value();
        for (std::uint32_t i = 0; i != of.now().segments.size(); ++i) {
            const auto made = of.group.made(
              expire_segments{of.now().id, of.now().segments[i].end});
            const auto told = judge(of.group.objects, made);
            if (told->result != applied) break;
            start = told->number();
        }
        return start;
    };
    {
        // As much as ten is kept, and there are fifteen.
        one_range of;
        three(of, by(10 * record, 0));
        EXPECT_EQ(furthest(of), 0U) << "a retry of the first may still come";
        of.passes(60);
        EXPECT_EQ(furthest(of), 5U);
        of.run(expire_segments{of.now().id, offset(5)});
        EXPECT_TRUE(of.now().records.back().by_bytes);
        EXPECT_FALSE(of.now().records.back().by_time);
        EXPECT_EQ(
          of.still(expire_segments{of.now().id, offset(10)}),
          said(stale_epoch, 1));
    }
    {
        // No more than is kept.
        one_range of;
        three(of, by(15 * record, 0));
        of.passes(30 * a_day);
        EXPECT_EQ(furthest(of), 0U);
    }
    {
        one_range of;
        three(of, by(0, 100));
        of.passes(99);
        EXPECT_EQ(furthest(of), 0U);
        of.passes(2);
        EXPECT_EQ(furthest(of), 15U);
        of.run(expire_segments{of.now().id, offset(15)});
        EXPECT_TRUE(of.now().records.back().by_time);
        EXPECT_FALSE(of.now().records.back().by_bytes);
        EXPECT_EQ(of.now().records.back().segments, 3U);
        EXPECT_EQ(of.now().records.back().bytes.value(), 15 * record);
        EXPECT_EQ(
          of.still(expire_segments{of.now().id, offset(10)}),
          said(applied, 15));
    }
    {
        // Both rules let the first go, and the event says so.
        one_range of;
        three(of, by(10 * record, 100));
        of.passes(101);
        of.run(expire_segments{of.now().id, offset(5)});
        EXPECT_TRUE(of.now().records.back().by_time);
        EXPECT_TRUE(of.now().records.back().by_bytes);
        EXPECT_EQ(
          of.decided->reason, decision_reason::retention_time_and_bytes);
        of.run(expire_segments{of.now().id, offset(10)});
        EXPECT_EQ(of.decided->reason, decision_reason::retention_time);
        EXPECT_EQ(of.now().records.size(), 1U);
    }
    {
        // A trim into the first does not keep the time from the others.
        one_range of;
        three(of, by(0, 100));
        of.passes(101);
        of.run(trim_range{of.now().id, offset(1), {}});
        EXPECT_EQ(furthest(of), 15U);
        of.run(expire_segments{of.now().id, offset(15)});
        EXPECT_EQ(of.now().records.back().segments, 3U);
        EXPECT_EQ(furthest(of), 15U);
    }
    {
        // Rows go once the start is at their end, and not before.
        one_range of;
        three(of, by(0, 0));
        const auto deleted = [&](std::uint64_t through) {
            return segments_deleted{of.now().id, offset(through)};
        };
        of.run(trim_range{of.now().id, offset(1), {}});
        EXPECT_EQ(of.still(deleted(5)), in(state::active));
        of.run(trim_range{of.now().id, offset(6), {}});
        EXPECT_EQ(of.run(deleted(5)), said(applied, 5));
        EXPECT_EQ(of.still(deleted(10)), in(state::active));
        EXPECT_EQ(of.now().segments.size(), 2U);
        of.run(trim_range{of.now().id, offset(15), {}});
        EXPECT_EQ(of.run(deleted(15)), said(applied, 15));
        EXPECT_EQ(of.still(deleted(15)), said(applied, 15));
        EXPECT_EQ(of.still(deleted(5)), said(applied, 15));
        EXPECT_TRUE(of.now().segments.empty());
        EXPECT_EQ(of.now().released_generation, generation(3));
    }
}

// The furthest start that is let is that of a walk over the segments by the
// policy's two rules, whatever they hold, and none further is.
TEST(RangeApplyTest, NoExpiryGoesFurtherThanThePolicy) {
    draws from{11};
    std::uint64_t some = 0, all = 0, none = 0;
    for (int i = 0; i != 10'000; ++i) {
        const auto policy = [&] {
            auto values = model::standard_topic_policy;
            constexpr std::uint64_t minute = 60'000'000'000;
            const auto time = (1 + from.below(20)) * minute;
            values.retention_time = runtime::monotonic_duration{time};
            values.retry_window = values.segment_lifetime
              = runtime::monotonic_duration{
                minute + from.below(time - minute + 1)};
            values.segment_bytes = byte_count{1'048'576};
            values.retention_bytes = byte_count{
              1'048'576 * (1 + from.below(12))};
            if (from.below(3) == 0)
                values.retention_time = model::unlimited_time;
            if (from.below(3) == 0)
                values.retention_bytes = model::unlimited_bytes;
            return model::topic_policy::make(values).value();
        }();
        held_group group{0, 1, from.next()};
        const auto topic = group.topic_of(group.name("t"), policy);
        ASSERT_TRUE(group.run(topic));
        std::uint64_t clock = 1'000'000;
        std::vector<std::uint64_t> ended, bytes;
        const auto rows = from.below(14);
        group.objects.ranges.change(
          topic.first_range, group.at, [&](range& one) {
              for (std::uint64_t row = 1; row <= rows; ++row) {
                  clock += 1 + from.below(180'000'000'000);
                  ended.push_back(clock);
                  auto facts = facts_of(row - 1, row);
                  facts.data = byte_count{1 + from.below(2'097'152)};
                  const auto how = from.below(8);
                  closed_segment made{
                    .segment = identity<model::segment_id>(from),
                    .generation = generation(row),
                    .begin = offset(row - 1),
                    .end = offset(row),
                    .ended_at = model::served_time{clock},
                    .facts = how == 0 ? segment_facts{} : facts,
                    .reasons = end_reasons{end_reason::size},
                    .state = how == 0   ? closed_state::closing
                             : how == 1 ? closed_state::lost
                                        : closed_state::sealed};
                  bytes.push_back(how > 1 ? facts.data.value() : 0);
                  one.segments.close(made);
              }
              one.closed_segments = one.segments.size();
              one.end = offset(rows);
              one.next_generation = generation(rows + 1);
              if (from.below(4) != 0 && rows != 0) {
                  one.active = range_segment{
                    .segment = identity<model::segment_id>(from),
                    .generation = generation(rows + 1),
                    .origin = offset(rows),
                    .opened = model::log_index{1},
                    .maximum_data = byte_count{1},
                    .maximum_lifetime = runtime::monotonic_duration{1},
                    .retry_depth = 1};
                  one.next_generation = generation(rows + 2);
              }
          });
        const auto& now = *group.objects.ranges.find(topic.first_range);
        ASSERT_TRUE(is_valid(now));
        const auto at = clock + from.below(1'500'000'000'000);
        const auto& kept = topic.policy.values();
        std::uint64_t start = 0;
        for (std::uint64_t row = 0; row != rows; ++row) {
            const bool falls = row + 1 == rows && now.active
                               && now.segments.back().state
                                    == closed_state::closing;
            const auto age = at - ended[row];
            std::uint64_t after = 0;
            for (auto later = row + 1; later < rows; ++later)
                after += bytes[later];
            const bool old = age > kept.retention_time.nanoseconds();
            const bool much = after >= kept.retention_bytes.value();
            if (falls || age < kept.retry_window.nanoseconds()) break;
            if (!old && !much) break;
            start = row + 1;
        }
        for (std::uint64_t row = 1; row <= rows; ++row) {
            const auto told = judge(
              group.objects,
              {.id = identity<model::command_id>(from),
               .proposed_at = model::served_time{at},
               .wall_at = {},
               .body = expire_segments{topic.first_range, offset(row)}});
            ASSERT_TRUE(told);
            ASSERT_EQ(told->result == applied, row <= start)
              << i << ", to " << row << " of " << rows;
        }
        ++(start == 0 ? none : start == rows ? all : some);
    }
    for (const auto met : {some, all, none})
        EXPECT_GT(met, 500U);
}

// What was allowed as it was proposed still is once it is applied, however long
// that took; unless the policy was raised meanwhile, which then holds.
TEST(RangeApplyTest, AnExpiryIsJudgedAsItIsApplied) {
    one_range of;
    of.sealed_rows(2, 5);
    of.passes(7 * a_day + 1);
    const expire_segments what{of.now().id, offset(5)};
    const auto proposed = of.group.made(what);
    ASSERT_EQ(judge(of.group.objects, proposed)->result, applied);
    {
        one_range raised;
        raised.sealed_rows(2, 5);
        raised.passes(7 * a_day + 1);
        auto longer = raised.now().policy.values();
        longer.retention_time = runtime::monotonic_duration{
          8 * a_day * 1'000'000'000};
        EXPECT_EQ(
          raised.run(
            update_range_policy{
              raised.now().id,
              model::policy_version::make(2).value(),
              model::topic_policy::make(longer).value()}),
          said(applied, 2));
        EXPECT_EQ(
          raised.still(expire_segments{raised.now().id, offset(5)}),
          said(stale_epoch, 2));
    }
    of.passes(10);
    of.run(what);
    const auto& record = of.now().records.at(0);
    EXPECT_EQ(record.first, of.group.at);
    EXPECT_EQ(record.last, of.group.at);
    EXPECT_EQ(record.since, of.group.objects.self->last_proposed_at);
    EXPECT_EQ(record.until, record.since);
    EXPECT_EQ(record.version.value(), 1U);
    EXPECT_EQ(record.retention_time.nanoseconds(), 7 * a_day * 1'000'000'000);
    EXPECT_EQ(record.retry_window.nanoseconds(), a_day * 1'000'000'000);
}

// Segments that nobody can read again take no good ones with them.
TEST(RangeApplyTest, LostBytesAreNotAmongThoseKept) {
    const auto start = [](bool lose) {
        one_range of;
        of.by_hand([](range& one) {
            auto values = one.policy.values();
            values.retention_bytes = byte_count{1'000'000'000};
            values.retention_time = model::unlimited_time;
            one.policy = model::topic_policy::make(values).value();
        });
        of.open();
        for (int i = 0; i != 4; ++i) {
            of.roll(5);
            auto what = sealing(of.now(), of.now().segments.back());
            what.facts.data = byte_count{500'000'000};
            of.run(what);
        }
        of.passes(a_day);
        if (lose)
            of.run(
              declare_lost{
                of.now().id,
                {},
                {{offset(10), of.now().segments[2].segment},
                 {offset(15), of.now().segments[3].segment}}});
        return allowed_by(
                 of.now().policy,
                 of.now().segments,
                 4,
                 of.group.made(tick{}).proposed_at)
          .segments();
    };
    EXPECT_EQ(start(false), 2U);
    EXPECT_EQ(start(true), 0U);
}

// Whatever was acknowledged of a segment that is lost as it takes appends lies
// below what is opened after it. A compressed batch gives far more offsets than
// it has bytes, so the size of a segment is no bound.
TEST(RangeApplyTest, WhatFollowsALostSegmentIsAboveIt) {
    one_range of;
    of.open();
    of.roll(1'000);
    constexpr std::uint64_t batch = 200, offsets = 4'096;
    const auto given = 1'000
                       + of.now().policy.values().segment_bytes.value() / batch
                           * offsets;
    ASSERT_GT(
      given, 1'000 + 2 * of.now().policy.values().segment_bytes.value());
    const auto lost = of.now().active->segment;
    of.seal(0);
    of.run(
      declare_lost{
        of.now().id,
        {.reason = "the disk is gone", .by = "me"},
        {{offset(1'000), lost}}});
    EXPECT_FALSE(of.now().active);
    EXPECT_EQ(of.now().segments.back().state, closed_state::lost);
    EXPECT_EQ(
      of.now().segments.back().reasons, end_reasons{end_reason::failed});
    of.open();
    EXPECT_GE(of.now().active->origin.value(), given);
    // Its seal, should it come after all, changes nothing, wherever its file
    // ends.
    auto late = sealing(of.now(), of.now().segments.back());
    late.end = offset(given);
    late.facts = facts_of(1'000, given);
    EXPECT_EQ(of.still(late).result, applied);
    // And a loss at the end of all offsets leaves the range one.
    of.by_hand([](range& one) {
        one.end = offset(~std::uint64_t{0} - 9);
        one.begin = one.end;
        one.segments = {};
        one.active->origin = one.end;
    });
    of.run(
      declare_lost{
        of.now().id, {}, {{of.now().end, of.now().active->segment}}});
    EXPECT_EQ(of.now().end, offset(~std::uint64_t{0}));
    // At that end itself it leaves no row, and one that is to be deleted goes.
    of.by_hand([](range& one) {
        one.begin = one.end;
        one.segments = {};
        one.closed_segments = 0;
        one.records.clear();
    });
    of.open();
    of.run(seal_range{of.now().id});
    of.topic_goes();
    of.run(delete_range{of.now().id});
    const auto id = of.now().id;
    const auto last = of.now().active->segment;
    EXPECT_EQ(
      of.run(declare_lost{id, {}, {{offset(~std::uint64_t{0}), last}}}).result,
      applied);
    EXPECT_FALSE(of.find());
}

// A start is never above every end that the range may still get.
TEST(RangeApplyTest, ATrimLeavesTheRangeAnEnd) {
    one_range of;
    of.open();
    of.roll(10);
    constexpr auto most = 10 + segment_offsets_max;
    EXPECT_EQ(
      of.still(trim_range{of.now().id, offset(most + 1), {}}),
      said(out_of_range, most));
    of.seal(0);
    of.run(trim_range{of.now().id, offset(most), {}});
    EXPECT_EQ(
      of.still(sealing_active(of.now(), 1'000)), said(out_of_range, most));
    of.run(
      declare_lost{of.now().id, {}, {{offset(10), of.now().active->segment}}});
    EXPECT_EQ(of.now().end, of.now().begin);
    of.open();
}

// While the roll that ended a segment may still fail, no expiry passes its end
// and its row does not go: what is opened after a failure begins at the end
// that was found, and the row is what the failure finds the successor by.
TEST(RangeApplyTest, NothingRestsOnAnEndThatMayFall) {
    one_range of;
    of.open();
    of.roll(10);
    of.passes(8 * a_day);
    const auto rolled = of.now().segments[0];
    const auto next = of.now().active->segment;
    EXPECT_EQ(
      of.still(expire_segments{of.now().id, offset(10)}), in(state::active));
    // All of it is committed, so a trim may pass it.
    of.run(trim_range{of.now().id, offset(10), {}});
    EXPECT_EQ(
      of.still(segments_deleted{of.now().id, offset(10)}), in(state::active));
    of.run(failing_rolled(of.now(), offset(10)));
    EXPECT_FALSE(of.now().active);
    of.run(segments_deleted{of.now().id, offset(10)});
    of.open();
    EXPECT_NE(of.now().active->segment, next);
    EXPECT_GE(of.now().active->origin, of.now().begin);
    // Once it is sealed, both go on.
    one_range other;
    other.open();
    other.roll(10);
    other.passes(8 * a_day);
    other.seal(0);
    other.run(expire_segments{other.now().id, rolled.end});
    other.run(segments_deleted{other.now().id, rolled.end});
}

// What goes at a range's start between a writer's look at it and its roll is
// nothing to the roll.
TEST(RangeApplyTest, ARollStandsBesideAnExpiry) {
    one_range of;
    of.sealed_rows(2, 5);
    of.passes(8 * a_day);
    const auto roll = rolling(of.now(), 5, of.segment());
    of.run(expire_segments{of.now().id, offset(10)});
    of.run(segments_deleted{of.now().id, offset(10)});
    EXPECT_TRUE(of.now().segments.empty());
    EXPECT_EQ(of.run(roll), said(applied, 15));
    EXPECT_EQ(of.now().segments[0].begin, offset(10));
    EXPECT_EQ(of.now().active->segment, roll.successor);
}

// Whatever a segment that is lost held was acknowledged only if the one before
// it is whole up to the cut. So that is settled first, and by nothing else: a
// loss that fixed it would leave the file of that one short of its end for
// good, and what is above it unread.
TEST(RangeApplyTest, ALossWaitsForTheEndBeforeIt) {
    const auto rolled = [] {
        auto of = std::make_unique<one_range>();
        of->open();
        of->roll(10);
        return of;
    };
    const auto loss = [](const one_range& of) {
        return declare_lost{
          of.now().id, {}, {{offset(10), of.now().active->segment}}};
    };
    constexpr auto far = 10 + segment_offsets_max;
    {
        // It falls: nothing of the successor counted, and nothing is lost.
        auto of = rolled();
        EXPECT_EQ(of->still(loss(*of)), in(state::active));
        of->run(failing_rolled(of->now(), offset(6)));
        EXPECT_EQ(of->now().end, offset(6));
        EXPECT_FALSE(of->now().active);
        EXPECT_TRUE(of->now().records.empty());
        of->seal(0);
        of->open();
        EXPECT_EQ(of->now().active->origin, offset(6));
    }
    // It is found at the cut, or sealed there.
    for (const bool sealed : {false, true}) {
        auto of = rolled();
        auto found = failing_rolled(of->now(), offset(10));
        found.successor = {};
        if (sealed)
            of->seal(0);
        else
            of->run(found);
        EXPECT_EQ(of->run(loss(*of)), said(applied, far));
        if (!sealed) of->seal(0);
        EXPECT_EQ(of->now().segments[0].state, closed_state::sealed);
        EXPECT_EQ(of->now().segments[0].end, offset(10));
        EXPECT_EQ(of->now().records.back().from, offset(10));
    }
    {
        // It is lost itself, and its owner does not know.
        auto of = rolled();
        const auto next = of->now().active->segment;
        const auto fails = failing_rolled(of->now(), offset(6));
        of->run(
          declare_lost{
            of->now().id, {}, {{offset(0), of->now().segments[0].segment}}});
        EXPECT_EQ(of->still(fails), in(state::active));
        EXPECT_EQ(of->now().active->segment, next);
    }
}

// A loss is of what a reader would still have found: rows below the start are
// lost with no word of it, and those that were let go of are by now.
TEST(RangeApplyTest, ALossCountsWhatWasThere) {
    one_range of;
    of.sealed_rows(4, 5);
    const auto id = of.now().id;
    declare_lost all{id, {.reason = "gone", .by = {}}, {}};
    for (std::uint32_t i = 0; i != 4; ++i)
        all.segments.push_back(
          {of.now().segments[i].begin, of.now().segments[i].segment});
    of.run(trim_range{id, offset(12), {}});
    of.run(segments_deleted{id, offset(5)});
    of.run(all);
    ASSERT_TRUE(of.decided);
    EXPECT_EQ(of.decided->items, 2U);
    EXPECT_EQ(of.decided->bytes, byte_count{100});
    EXPECT_EQ(of.decided->from, offset(10));
    EXPECT_EQ(of.decided->to, offset(20));
    EXPECT_EQ(of.now().segments[0].state, closed_state::lost);
    EXPECT_EQ(of.still(all), said(applied, 20));
    of.run(trim_range{id, offset(20), {}});
    of.run(segments_deleted{id, offset(20)});
    EXPECT_EQ(of.still(all), said(applied, 20));
    // One below the start alone is lost, and no reason is kept of it.
    one_range other;
    other.sealed_rows(1, 5);
    other.run(trim_range{other.now().id, offset(5), {}});
    other.run(
      declare_lost{
        other.now().id, {}, {{offset(0), other.now().segments[0].segment}}});
    EXPECT_FALSE(other.decided);
    EXPECT_EQ(other.now().records.size(), 1U);
}

// A range that is being deleted is gone with the last of its rows.
TEST(RangeApplyTest, ADeletedRangeGoesWithItsRows) {
    one_range of;
    of.sealed_rows(3, 5);
    const auto id = of.now().id;
    of.run(seal_range{id});
    of.run(sealing_active(of.now(), 5));
    of.run(delete_range{id});
    EXPECT_EQ(of.now().begin, of.now().end);
    of.run(segments_deleted{id, offset(10)});
    EXPECT_EQ(of.now().segments.size(), 2U);
    EXPECT_EQ(of.run(segments_deleted{id, offset(20)}), said(applied, 20));
    EXPECT_FALSE(of.find());
    EXPECT_EQ(of.still(segments_deleted{id, offset(20)}), said(not_found, 0));
    EXPECT_TRUE(of.group.run(purge_topic{of.topic.topic}));
    EXPECT_EQ(of.group.objects.topics.size(), 0U);
}

// Its reasons are paid for as they are asked, the longest that there are.
TEST(RangeApplyTest, AReasonIsPricedWithItsWords) {
    one_range of;
    of.sealed_rows(6, 5);
    for (std::uint64_t i = 1; i != 7; ++i) {
        const auto made = of.group.made(
          trim_range{
            of.now().id,
            offset(i),
            {.reason = std::string(reason_bytes_max - i, 'r'),
             .by = std::string(operator_bytes_max, 'b')}});
        const auto asked = growth(of.group.objects, made);
        EXPECT_FALSE(asked.grows);
        const auto before = of.group.objects.held();
        ASSERT_TRUE(of.group.apply(made));
        EXPECT_LE(of.group.objects.held(), before + asked.most.value()) << i;
        if (i <= retention_records_max)
            EXPECT_GT(of.group.objects.held(), before + reason_bytes_max);
        of.holds();
    }
    EXPECT_EQ(of.now().records.size(), retention_records_max);
}

// An event has what the range's record has of the one command.
TEST(RangeApplyTest, ADecisionIsToldOnce) {
    one_range of;
    of.sealed_rows(4, 5);
    const auto id = of.now().id;
    EXPECT_FALSE(of.decided);
    of.passes(8 * a_day);
    of.run(expire_segments{id, offset(5)});
    EXPECT_EQ(
      of.decided,
      (decision{
        .kind = command_kind::expire_segments,
        .reason = decision_reason::retention_time,
        .range = id,
        .items = 1,
        .bytes = byte_count{50},
        .from = offset(0),
        .to = offset(5)}));
    of.still(expire_segments{id, offset(5)});
    of.run(trim_range{id, offset(12), {.reason = "a", .by = "b"}});
    EXPECT_EQ(
      of.decided,
      (decision{
        .kind = command_kind::trim_range,
        .reason = decision_reason::operator_request,
        .range = id,
        .items = 1,
        .bytes = byte_count{50},
        .from = offset(5),
        .to = offset(12)}));
    of.run(segments_deleted{id, offset(5)});
    EXPECT_FALSE(of.decided);
    of.run(
      declare_lost{
        id,
        {},
        {{offset(10), of.now().segments[1].segment},
         {offset(15), of.now().segments[2].segment}}});
    EXPECT_EQ(
      of.decided,
      (decision{
        .kind = command_kind::declare_lost,
        .reason = decision_reason::operator_request,
        .range = id,
        .items = 2,
        .bytes = byte_count{100},
        .from = offset(10),
        .to = offset(20)}));
    // Of the rolls, those that somebody chose and nothing forced.
    for (std::uint16_t bits = 1; bits != 0x4000; ++bits) {
        const end_reasons reasons{bits};
        // Each alone, and each two of them.
        if (reasons.found() || std::popcount(bits) > 2) continue;
        one_range other;
        other.open();
        auto what = rolling(other.now(), 5, other.segment());
        what.reasons = reasons;
        other.run(what);
        const bool chosen = (bits & 0x1f00U) != 0 && (bits & 0x20ffU) == 0;
        ASSERT_EQ(other.decided.has_value(), chosen) << bits;
        if (chosen) {
            EXPECT_EQ(other.decided->kind, command_kind::begin_roll);
            EXPECT_EQ(other.decided->to, offset(5));
            EXPECT_EQ(
              static_cast<int>(other.decided->reason)
                - static_cast<int>(decision_reason::idle_age),
              std::countr_zero(bits) - 8);
        }
    }
}

// Hourly expiries under one policy are one record with what they came to, and
// neither they nor trims in other words push each other out. While a range has
// had no more than four kinds, one of its records says of every offset that is
// gone why it went.
TEST(RangeApplyTest, EveryOffsetThatWentIsExplained) {
    one_range of;
    const auto id = of.now().id;
    std::map<std::uint64_t, std::pair<retention_action, std::string>> why;
    std::uint64_t expired = 0, first = 0;
    of.passes(8 * a_day);
    for (int hour = 0; hour != 1'000; ++hour) {
        of.sealed_rows(1, 5);
        const auto before = of.now().begin.value();
        const auto end = of.now().segments.back().end;
        if (hour % 10 == 3) {
            const std::string words = hour % 20 == 3 ? "a" : "b";
            of.run(
              trim_range{
                id, offset(end.value() - 2), {.reason = words, .by = {}}});
            for (auto at = before; at != end.value() - 2; ++at)
                why[at] = {retention_action::trimmed, words};
        } else {
            of.passes(8 * a_day);
            of.run(expire_segments{id, end});
            for (auto at = before; at != end.value(); ++at)
                why[at] = {retention_action::expired, ""};
            if (expired++ == 0) first = of.group.at.value();
        }
        if (const auto rows = of.now().segments.ended_by(of.now().begin))
            of.run(segments_deleted{id, of.now().segments[rows - 1].end});
    }
    ASSERT_EQ(of.now().records.size(), 3U);
    for (const auto& [at, reason] : why)
        EXPECT_TRUE(
          std::ranges::any_of(
            of.now().records,
            [&](const retention_record& one) {
                return one.action == reason.first && one.reason == reason.second
                       && one.from.value() <= at && at < one.to.value();
            }))
          << at;
    const auto& record = *std::ranges::find(
      of.now().records, retention_action::expired, &retention_record::action);
    // A trim that ends within a segment passes none whole: the next expiry
    // does.
    EXPECT_EQ(expired, 900U);
    EXPECT_EQ(record.segments, 1'000U);
    EXPECT_EQ(record.bytes.value(), 50'000U);
    EXPECT_EQ(record.first.value(), first);
    // Under another version it is another.
    of.run(
      update_range_policy{
        id, model::policy_version::make(2).value(), of.now().policy});
    of.sealed_rows(1, 5);
    of.passes(8 * a_day);
    of.run(expire_segments{id, of.now().segments.back().end});
    EXPECT_EQ(of.now().records.size(), 4U);
}

} // namespace
} // namespace kwaque::metadata
