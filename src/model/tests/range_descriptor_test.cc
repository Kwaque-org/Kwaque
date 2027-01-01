#include "src/base/error.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/keyspace.h"
#include "src/model/position.h"
#include "src/model/producer_record.h"
#include "src/model/range_descriptor.h"
#include "src/model/served_time.h"
#include "src/model/topic_state.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <optional>
#include <tuple>
#include <utility>
#include <vector>

namespace {

using namespace kwaque::model;

template<typename Id>
Id id(std::uint8_t marker) {
    std::array<std::uint8_t, 16> octets{};
    octets.back() = marker;
    return Id::make(octets).value();
}
range_id range(std::uint8_t marker) { return id<range_id>(marker); }

constexpr std::uint64_t quarter = std::uint64_t{1} << 62U;
keyspace_interval interval(std::uint64_t quarters, std::uint64_t depth) {
    return keyspace_interval::make(quarters * quarter, depth).value();
}
range_generation generation(std::uint64_t value) {
    return range_generation::make(value).value();
}

range_place place(
  std::uint8_t marker, keyspace_interval over, std::uint64_t of_generation) {
    return {
      .range = range(marker),
      .topic = id<topic_id>(1),
      .interval = over,
      .generation = generation(of_generation),
      .parents = {range(200), {}}};
}

// One split or one merge, both sides in the order of their intervals.
struct transition final {
    std::vector<range_place> parents;
    std::vector<range_place> children;
    std::optional<lineage_fault> check() const {
        return check_lineage(parents, children);
    }
};
// Marks out of the intervals' order: no identity's order is a place.
transition split() {
    transition made{
      .parents = {place(9, interval(0, 1), 5)},
      .children = {place(8, interval(0, 2), 6), place(3, interval(1, 2), 6)}};
    made.parents[0].retired = true;
    for (auto& child : made.children)
        child.parents = {range(9), {}};
    return made;
}
transition merge() {
    transition made{
      .parents = {place(8, interval(0, 2), 6), place(3, interval(1, 2), 17)},
      .children = {place(4, interval(0, 1), 18)}};
    for (auto& parent : made.parents)
        parent.retired = true;
    made.children[0].parents = {range(8), range(3)};
    return made;
}

TEST(RangeLineageTest, ASplitHalvesItsParentAndAMergeJoinsTwoHalves) {
    EXPECT_EQ(split().check(), std::nullopt);
    EXPECT_EQ(merge().check(), std::nullopt);
    // The first split of a topic, whose range came from none.
    auto first = split();
    first.parents[0].generation = generation(1);
    first.parents[0].parents = {};
    for (auto& child : first.children)
        child.generation = generation(2);
    EXPECT_EQ(first.check(), std::nullopt);
    // Children that were split or merged in turn.
    for (auto made : {split(), merge()}) {
        for (auto& child : made.children)
            child.retired = true;
        EXPECT_EQ(made.check(), std::nullopt);
    }
}

TEST(RangeLineageTest, ARangeThatHasItsKeysHasNoChildren) {
    for (auto made : {split(), merge()}) {
        made.parents.back().retired = false;
        EXPECT_EQ(made.check(), lineage_fault::live_parent);
    }
}

TEST(RangeLineageTest, NoOtherPairOfIntervalsIsASplitOrAMerge) {
    // Neither apart, nor side by side without being halves of one.
    for (const auto& [left, right, whole] : std::array{
           std::array{interval(0, 2), interval(2, 2), interval(0, 1)},
           std::array{interval(1, 2), interval(2, 2), interval(0, 1)},
           std::array{interval(1, 2), interval(0, 2), interval(0, 1)},
           std::array{interval(0, 2), interval(1, 2), interval(2, 1)},
           std::array{interval(0, 2), interval(0, 2), interval(0, 1)},
           std::array{interval(0, 1), interval(1, 2), interval(0, 1)}}) {
        auto one = split();
        one.children[0].interval = left;
        one.children[1].interval = right;
        one.parents[0].interval = whole;
        EXPECT_EQ(one.check(), lineage_fault::interval);
        auto two = merge();
        two.parents[0].interval = left;
        two.parents[1].interval = right;
        two.children[0].interval = whole;
        EXPECT_EQ(two.check(), lineage_fault::interval);
    }
    // Two quarters of a range are not its split.
    auto merged = merge();
    merged.children[0].interval = keyspace_interval::root();
    EXPECT_EQ(merged.check(), lineage_fault::interval);
}

// A merge whose other parent is not there is no lineage, so what depends on
// both is never answered from one.
TEST(RangeLineageTest, AMissingRangeIsAFault) {
    for (std::size_t lost = 0; lost != 2; ++lost) {
        auto two = merge();
        two.parents.erase(two.parents.begin() + static_cast<long>(lost));
        EXPECT_EQ(two.check(), lineage_fault::shape);
        auto one = split();
        one.children.erase(one.children.begin() + static_cast<long>(lost));
        EXPECT_EQ(one.check(), lineage_fault::shape);
    }
    EXPECT_EQ(check_lineage({}, split().children), lineage_fault::shape);
    EXPECT_EQ(check_lineage(merge().parents, {}), lineage_fault::shape);
    EXPECT_EQ(
      check_lineage(merge().parents, split().children), lineage_fault::shape);
}

TEST(RangeLineageTest, EachChildNamesItsParentsInOrder) {
    using change = std::function<void(transition&)>;
    for (const auto& [name, of, change, fault] : std::vector<
           std::tuple<const char*, transition, change, lineage_fault>>{
           {"a child of another parent",
            split(),
            [](auto& made) { made.children[1].parents[0] = range(77); },
            lineage_fault::links},
           {"a child of a split that names two",
            split(),
            [](auto& made) { made.children[0].parents[1] = range(77); },
            lineage_fault::links},
           {"a merged range that names one",
            merge(),
            [](auto& made) { made.children[0].parents[1] = {}; },
            lineage_fault::links},
           {"a merged range that names them out of order",
            merge(),
            [](auto& made) {
                std::ranges::swap(
                  made.children[0].parents[0], made.children[0].parents[1]);
            },
            lineage_fault::links},
           {"a child of another topic",
            split(),
            [](auto& made) { made.children[1].topic = id<topic_id>(2); },
            lineage_fault::topic},
           {"a parent without a generation",
            merge(),
            [](auto& made) { made.parents[0].generation = {}; },
            lineage_fault::place},
         }) {
        auto made = of;
        change(made);
        EXPECT_EQ(made.check(), fault) << name;
    }
}

TEST(RangeLineageTest, AChildIsOneGenerationAfterItsLatestParent) {
    for (const std::uint64_t wrong : {4U, 5U, 7U}) {
        auto one = split();
        one.children[1].generation = generation(wrong);
        EXPECT_EQ(one.check(), lineage_fault::generation) << wrong;
    }
    for (const std::uint64_t wrong : {7U, 17U, 19U}) {
        auto two = merge();
        two.children[0].generation = generation(wrong);
        EXPECT_EQ(two.check(), lineage_fault::generation) << wrong;
    }
    // The last generation has no child.
    auto one = split();
    one.parents[0].generation = generation(
      std::numeric_limits<std::uint64_t>::max());
    EXPECT_EQ(one.check(), lineage_fault::generation);
}

TEST(RangeLineageTest, APlaceHoldsByItself) {
    const auto first = [] {
        auto of = place(9, keyspace_interval::root(), 1);
        of.parents = {};
        return of;
    }();
    EXPECT_TRUE(is_valid(first));
    const auto narrowest = keyspace_interval::make(5, 64).value();
    using change = std::function<void(range_place&)>;
    for (const auto& [name, valid, change] :
         std::vector<std::tuple<const char*, bool, change>>{
           {"no identity", false, [](auto& of) { of.range = {}; }},
           {"no topic", false, [](auto& of) { of.topic = {}; }},
           {"no generation", false, [](auto& of) { of.generation = {}; }},
           {"a later generation of none",
            false,
            [](auto& of) { of.generation = generation(2); }},
           {"a first generation of one",
            false,
            [](auto& of) {
                of.interval = interval(0, 1);
                of.parents = {range(4), {}};
            }},
           {"a second parent alone",
            false,
            [](auto& of) {
                of.generation = generation(2);
                of.parents = {range_id{}, range(4)};
            }},
           {"one parent twice",
            false,
            [](auto& of) {
                of.generation = generation(2);
                of.parents = {range(4), range(4)};
            }},
           {"its own parent",
            false,
            [](auto& of) {
                of.generation = generation(2);
                of.interval = interval(0, 1);
                of.parents = {range(9), {}};
            }},
           {"a half of nothing wider",
            false,
            [](auto& of) {
                of.generation = generation(2);
                of.parents = {range(4), {}};
            }},
           {"two halves of one key",
            false,
            [&](auto& of) {
                of.generation = generation(2);
                of.interval = narrowest;
                of.parents = {range(4), range(5)};
            }},
           {"one key of two",
            true,
            [&](auto& of) {
                of.generation = generation(2);
                of.interval = narrowest;
                of.parents = {range(4), {}};
            }},
           // A topic may begin with more ranges than one.
           {"a first range of a quarter",
            true,
            [](auto& of) { of.interval = interval(3, 2); }},
         }) {
        auto of = first;
        change(of);
        EXPECT_EQ(is_valid(of), valid) << name;
    }
}

TEST(RangeDescriptorTest, ADescriptorHoldsByItself) {
    const range_descriptor active{
      .range = range(9),
      .topic = id<topic_id>(1),
      .state = range_state::active,
      .routing_epoch = range_routing_epoch::make(1).value(),
      .generation = generation(1),
      .created_at = served_time{10}};
    EXPECT_TRUE(is_valid(active));
    EXPECT_FALSE(active.place().retired);
    auto sealed = active;
    sealed.state = range_state::sealed;
    sealed.sealed_at = served_time{20};
    sealed.sealed_end = range_logical_end{7};
    EXPECT_TRUE(is_valid(sealed));
    EXPECT_FALSE(sealed.place().retired);
    auto parted = sealed;
    parted.children = {range(8), range(3)};
    EXPECT_TRUE(is_valid(parted));
    const range_place expected{
      .range = range(9),
      .topic = id<topic_id>(1),
      .generation = generation(1),
      .retired = true};
    EXPECT_EQ(parted.place(), expected);
    parted.state = range_state::deleting;
    EXPECT_TRUE(is_valid(parted));

    using change = std::function<void(range_descriptor&)>;
    for (const auto& [name, change] :
         std::vector<std::pair<const char*, change>>{
           {"no place", [](auto& of) { of.generation = {}; }},
           {"no state",
            [&](auto& of) {
                of = active;
                of.state = range_state{0};
            }},
           {"no such state",
            [&](auto& of) {
                of = active;
                of.state = range_state{5};
            }},
           {"no routing epoch", [](auto& of) { of.routing_epoch = {}; }},
           {"made at no time", [](auto& of) { of.created_at = {}; }},
           {"its own child",
            [](auto& of) { of.children = {range(8), range(9)}; }},
           {"a second child alone",
            [](auto& of) { of.children = {range_id{}, range(8)}; }},
           {"two children of one key",
            [](auto& of) {
                of.interval = keyspace_interval::make(5, 64).value();
            }},
           {"the whole keyspace merged",
            [](auto& of) { of.children = {range(8), {}}; }},
           {"sealed without an end", [](auto& of) { of.sealed_end.reset(); }},
           {"sealed at no time", [](auto& of) { of.sealed_at.reset(); }},
           {"sealed before it was made",
            [](auto& of) { of.sealed_at = served_time{9}; }},
           {"children while it takes appends",
            [](auto& of) {
                of.state = range_state::active;
                of.sealed_at.reset();
                of.sealed_end.reset();
            }},
           {"an end while it takes appends",
            [&](auto& of) {
                of = active;
                of.sealed_end = range_logical_end{7};
            }},
           {"sealed at a time while it takes appends",
            [&](auto& of) {
                of = active;
                of.sealed_at = served_time{20};
            }},
         }) {
        auto one = parted;
        change(one);
        EXPECT_FALSE(is_valid(one)) << name;
    }
}

// Generations through a split, a merge of its halves, and another split.
TEST(RangeGenerationTest, SplitMergeSplitHistory) {
    const auto first = generation(1);
    const auto left = split_child(first).value();
    const auto right = split_child(first).value();
    const auto merged = merge_child(left, right).value();
    const auto again = split_child(merged).value();
    EXPECT_EQ(left.value(), 2U);
    EXPECT_EQ(right.value(), 2U);
    EXPECT_EQ(merged.value(), 3U);
    EXPECT_EQ(again.value(), 4U);
    EXPECT_EQ(merge_child(generation(12), generation(17))->value(), 18U);
    EXPECT_EQ(merge_child(generation(17), generation(12))->value(), 18U);
    EXPECT_FALSE(range_generation::make(0));
    EXPECT_FALSE(split_child({}));
    EXPECT_FALSE(merge_child({}, first));
    EXPECT_FALSE(merge_child(first, {}));
    const auto last = generation(std::numeric_limits<std::uint64_t>::max());
    EXPECT_EQ(split_child(last), std::unexpected(kwaque::errc::out_of_range));
    EXPECT_EQ(
      merge_child(first, last), std::unexpected(kwaque::errc::out_of_range));
}

range_version
version(std::uint8_t marker, keyspace_interval over, std::uint64_t of) {
    return {range(marker), over, generation(of)};
}

TEST(RangeGenerationTest, TheLaterGenerationOfTwoThatOverlapIsNewer) {
    const auto whole = keyspace_interval::root();
    struct row final {
        range_version left, right;
        overlap_order order;
    };
    for (const auto& [left, right, order] : std::array{
           row{
             version(1, whole, 5), version(2, whole, 6), overlap_order::older},
           row{
             version(1, whole, 7),
             version(2, interval(3, 2), 6),
             overlap_order::newer},
           row{version(1, whole, 5), version(1, whole, 5), overlap_order::same},
           // Of one generation, two ranges cannot both have the keys.
           row{
             version(1, whole, 5),
             version(2, whole, 5),
             overlap_order::corrupt},
           row{
             version(1, interval(0, 1), 5),
             version(2, interval(1, 2), 5),
             overlap_order::corrupt},
           // Nor is one range ever another than it was.
           row{
             version(1, interval(0, 1), 5),
             version(1, interval(0, 2), 5),
             overlap_order::corrupt},
           row{
             version(1, whole, 5),
             version(1, whole, 6),
             overlap_order::corrupt},
           row{
             version(1, interval(0, 1), 5),
             version(1, interval(2, 1), 6),
             overlap_order::corrupt},
           row{
             version(1, interval(0, 1), 5),
             version(2, interval(2, 1), 5),
             overlap_order::not_overlapping},
           row{
             version(1, interval(0, 2), 5),
             version(2, interval(1, 2), 9),
             overlap_order::not_overlapping},
         }) {
        EXPECT_EQ(compare_overlapping(left, right), order);
        const auto turned = order == overlap_order::older ? overlap_order::newer
                            : order == overlap_order::newer
                              ? overlap_order::older
                              : order;
        EXPECT_EQ(compare_overlapping(right, left), turned);
    }
}

// A holder that takes a range only if none it holds there is newer, and lets
// go of the older ones it covers.
void take(std::vector<range_version>& held, const range_version& one) {
    bool newest = true;
    std::erase_if(held, [&](const range_version& other) {
        const auto order = compare_overlapping(other, one);
        EXPECT_NE(order, overlap_order::corrupt);
        newest = newest && order != overlap_order::newer
                 && order != overlap_order::same;
        return order == overlap_order::older;
    });
    if (newest) held.push_back(one);
}

TEST(RangeGenerationTest, AnOldRangeNeverTakesTheKeysOfANewerOne) {
    const auto left = version(1, interval(0, 1), 2);
    const auto right = version(2, interval(2, 1), 4);
    const auto whole = [](std::uint64_t of) {
        return version(
          static_cast<std::uint8_t>(10 + of), keyspace_interval::root(), of);
    };
    struct row final {
        const char* name;
        range_version taken;
        std::vector<range_version> left;
    };
    for (const auto& [name, taken, after] : std::vector<row>{
           {"insert old", whole(1), {left, right}},
           {"evict some", whole(3), {right}},
           {"evict all", whole(5), {whole(5)}},
           {"take it again", right, {left, right}}}) {
        std::vector<range_version> held{left, right};
        take(held, taken);
        EXPECT_EQ(held, after) << name;
    }
}

// Any history of splits and merges, told in any order, ends with its leaves.
TEST(RangeGenerationTest, AHistoryToldInAnyOrderEndsWithItsLeaves) {
    const auto whole = version(1, keyspace_interval::root(), 1);
    const auto low = version(2, interval(0, 1), 2);
    const auto high = version(3, interval(2, 1), 2);
    const auto joined = version(4, keyspace_interval::root(), 3);
    const auto lower = version(5, interval(0, 1), 4);
    const auto upper = version(6, interval(2, 1), 4);
    std::array order{0, 1, 2, 3, 4, 5};
    const std::array told{whole, low, high, joined, lower, upper};
    do {
        std::vector<range_version> held;
        for (const auto at : order)
            take(held, told[static_cast<std::size_t>(at)]);
        std::ranges::sort(held, {}, [](const range_version& of) {
            return of.interval.prefix();
        });
        ASSERT_EQ(held, (std::vector{lower, upper}));
    } while (std::ranges::next_permutation(order).found);
}

TEST(MetadataValuesTest, StatesProducersAndTimesKnowTheirOwn) {
    for (int value = 0; value != 8; ++value) {
        const bool known = value >= 1 && value <= 4;
        EXPECT_EQ(is_valid(static_cast<topic_state>(value)), known);
        EXPECT_EQ(is_valid(static_cast<range_state>(value)), known);
    }
    const producer_record fresh{
      .tenant = id<tenant_id>(1),
      .epoch = producer_epoch::make(1).value(),
      .last_epoch = {},
      .active_at = served_time{1}};
    EXPECT_TRUE(is_valid(fresh));
    auto bumped = fresh;
    bumped.last_epoch = bumped.epoch;
    EXPECT_FALSE(is_valid(bumped));
    bumped.epoch = producer_epoch::make(2).value();
    EXPECT_TRUE(is_valid(bumped));
    for (auto one : {fresh, bumped}) {
        auto changed = one;
        changed.tenant = {};
        EXPECT_FALSE(is_valid(changed));
        changed = one;
        changed.epoch = {};
        EXPECT_FALSE(is_valid(changed));
        changed = one;
        changed.active_at = {};
        EXPECT_FALSE(is_valid(changed));
    }
    EXPECT_FALSE(served_time{}.is_valid());
    EXPECT_LT(served_time{1}, served_time{2});
}

} // namespace
