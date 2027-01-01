#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/wire.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_examine.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_manifest.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/state_account.h"
#include "src/metadata/state_load.h"
#include "src/metadata/state_walk.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/metadata/tests/range_fixture.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/position.h"
#include "src/model/served_time.h"
#include "src/model/topic_policy.h"
#include "src/model/topic_state.h"
#include "src/raft/snapshot_format.h"
#include "src/raft/snapshot_source.h"

#include <seastar/util/alloc_failure_injector.hh>

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace kwaque::metadata {
namespace {
using raft::snapshot_class;
using testing::draws;
using testing::epoch;
using testing::held_group;
using testing::identity;
using testing::page;
using pages = std::vector<page>;

constexpr byte_count unbounded{std::uint64_t{1} << 40U};

bytes::fragmented_buffer buffer(const std::string& data) {
    return bytes::fragmented_buffer::copy_of(std::span<const char>{data})
      .value();
}
// What its files take: each page in whole units, and the root's.
std::uint64_t files_of(const pages& all) {
    constexpr auto unit = raft::snapshot_page_unit.value();
    std::uint64_t total = unit;
    for (const auto& one : all)
        total += (raft::snapshot_page_overhead.value() + one.objects.size()
                  + unit - 1)
                 / unit * unit;
    return total;
}

// Commands at random over a group's topics, each proposed as a client that saw
// the state would, or one that saw an older one.
class commands_at_random final {
public:
    commands_at_random(held_group& of, std::uint64_t seed)
      : of_(of)
      , from_(seed) {}

    command next() {
        // A few times as long as records are kept, in all.
        if (from_.below(50) == 0)
            of_.passed = runtime::monotonic_duration{
              of_.passed.nanoseconds() + 86'400'000'000'000};
        const auto kind = from_.below(26);
        // Some of a number that was used before, for whatever it was.
        std::optional<model::command_id> id;
        if (!used_.empty() && from_.below(5) == 0)
            id = used_[from_.below(used_.size())];
        auto what = drawn(kind);
        if (id) what.id = *id;
        used_.push_back(what.id);
        return what;
    }
    draws& from() { return from_; }

private:
    command drawn(std::uint64_t kind) {
        if (made_.empty() || kind < 4) {
            auto body = from_.below(6) == 0 && !made_.empty()
                          ? of_.topic_of(any().name)
                          : of_.topic_of(of_.name(
                              std::string(1 + from_.below(120), 't')
                              + std::to_string(made_.size())));
            made_.push_back(body);
            return of_.made(body);
        }
        if (kind >= 20) return of_.made(of_producers(kind));
        const auto& one = any();
        if (
          const auto* range = of_.objects.ranges.find(one.first_range);
          range && kind >= 10)
            return of_.made(
              testing::said_to(
                *range, from_, identity<model::segment_id>(of_.ids)));
        const auto id = one.topic;
        const auto* there = of_.objects.topics.find(id);
        const auto seen = there && from_.below(8) != 0 ? there->epoch
                                                       : epoch(1);
        switch (kind) {
        case 4:
        case 5:
            return of_.made(seal_topic{id, seen, {}});
        case 6:
            return of_.made(topic_sealed{id});
        case 7:
            return of_.made(delete_topic{id, seen, {}});
        case 8:
            return of_.made(purge_topic{id});
        case 9:
            return of_.made(seal_range{one.first_range});
        default:
            return of_.made(tick{});
        }
    }
    command_body of_producers(std::uint64_t kind) {
        if (kind < 22 || producers_.empty()) {
            producers_.push_back(of_.here<model::producer_id>());
            return init_producer{producers_.back(), of_.tenant, {}, true};
        }
        const auto seen = [&](const model::producer_id& id) {
            const auto* there = of_.objects.producers.find(id);
            return there && from_.below(8) != 0
                     ? there->epoch
                     : model::producer_epoch::make(1).value();
        };
        const auto one = producers_[from_.below(producers_.size())];
        if (kind == 22) return init_producer{one, of_.tenant, seen(one)};
        if (kind == 23)
            return expire_producers{
              expiry_reason::closed, {}, {{one, seen(one)}}};
        std::vector<model::producer_id> some;
        for (const auto& id : producers_)
            if (from_.below(8) == 0) some.push_back(id);
        std::ranges::sort(some, canonical_order{});
        if (some.empty() || some.size() > command_producers_max) return tick{};
        if (kind == 24) return producers_active{some};
        expire_producers idle{expiry_reason::idle, least_idle_time, {}};
        for (const auto& id : some)
            idle.producers.push_back({id, seen(id)});
        return idle;
    }
    const create_topic& any() { return made_[from_.below(made_.size())]; }

    held_group& of_;
    draws from_;
    std::vector<create_topic> made_;
    std::vector<model::producer_id> producers_;
    std::vector<model::command_id> used_;
};

// The same log into a group of its own, walked over only while it stands still.
class follower final {
public:
    pages at(const std::vector<command>& log, std::size_t count) {
        for (; applied_ != count; ++applied_)
            static_cast<void>(group.apply(log[applied_]));
        return group.snapshot();
    }
    held_group group;

private:
    std::size_t applied_{0};
};

TEST(StateWalkTest, AGroupWithNothingButItself) {
    held_group group;
    const auto all = group.snapshot();
    ASSERT_EQ(all.size(), 1U);
    EXPECT_EQ(all[0].head.objects, snapshot_class::group_state);
    EXPECT_GE(snapshot_bytes(group.objects).value(), files_of(all));
    group_objects none{{model::group_kind::vnode, 3}};
    state_walk walk{none, group.account, {}};
    EXPECT_FALSE(walk.next());
}

// Pages are of one class, in the order of the classes and of their keys, their
// ordinals without a gap, and as full as the next object lets them be.
TEST(StateWalkTest, AClassBeginsAPageAndFillsIt) {
    held_group group;
    std::vector<model::topic_id> topics;
    for (int i = 0; i != 1'500; ++i) {
        const auto body = group.topic_of(group.name("t" + std::to_string(i)));
        ASSERT_TRUE(group.run(body));
        topics.push_back(body.topic);
    }
    std::ranges::sort(topics, canonical_order{});
    const auto all = group.snapshot();
    auto of = snapshot_class::group_state;
    std::uint64_t ordinal = 0;
    std::vector<model::topic_id> found;
    for (std::size_t i = 0; i != all.size(); ++i) {
        const auto& one = all[i];
        EXPECT_EQ(one.head.place.page, i);
        ASSERT_GE(one.head.objects, of);
        if (one.head.objects != of) ordinal = 0;
        of = one.head.objects;
        EXPECT_EQ(one.head.first, ordinal);
        ordinal += one.head.count;
        ASSERT_LE(one.objects.size(), raft::snapshot_page_entries_max.value());
        const bool goes_on = i + 1 != all.size()
                             && all[i + 1].head.objects == of;
        // The first object of the next page did not fit.
        if (goes_on && of == snapshot_class::topic_ranges)
            EXPECT_GT(
              one.objects.size() + topic_range_bytes.value(),
              raft::snapshot_page_entries_max.value());
        if (goes_on && of != snapshot_class::topic_ranges)
            EXPECT_GT(
              one.objects.size() + 8
                + static_cast<std::uint8_t>(all[i + 1].objects[0])
                + 256U * static_cast<std::uint8_t>(all[i + 1].objects[1]),
              raft::snapshot_page_entries_max.value());
        if (of == snapshot_class::topics) {
            std::span<const char> left{one.objects};
            for (std::uint32_t j = 0; j != one.head.count; ++j) {
                const std::size_t size
                  = static_cast<std::uint8_t>(left[0])
                    + 256U * static_cast<std::uint8_t>(left[1]);
                found.push_back(read_topic(left.subspan(8, size)).value().id);
                left = left.subspan(8 + size);
            }
            EXPECT_TRUE(left.empty());
        }
    }
    EXPECT_EQ(of, snapshot_class::ranges);
    EXPECT_EQ(found, topics);
}

// Whatever is applied between any two of its pages, and however much of it is
// ahead of the walk, a walk gives the state that it began with; and it gives
// back all that was kept for it.
TEST(StateWalkTest, AWalkIsTheStateAtItsIndex) {
    std::size_t behind = 0, kept = 0;
    for (std::uint64_t seed = 0; seed != 20; ++seed) {
        held_group group;
        follower clean;
        commands_at_random random{group, seed};
        std::vector<command> log;
        const auto run = [&](std::uint64_t count) {
            for (std::uint64_t i = 0; i != count; ++i) {
                log.push_back(random.next());
                static_cast<void>(group.apply(log.back()));
            }
        };
        run(random.from().below(900));
        for (int walks = 0; walks != 4; ++walks) {
            const auto began = log.size();
            state_walk walk{group.objects, group.account, group.at};
            pages found;
            const auto held = group.objects.held();
            while (auto next = walk.next()) {
                found.push_back(
                  {{.objects = next->objects,
                    .place = {0, static_cast<std::uint32_t>(found.size())},
                    .count = next->count,
                    .width = next->width,
                    .first = next->first},
                   testing::flat(next->encoded)});
                run(random.from().below(200));
                EXPECT_EQ(group.account.held().value(), group.objects.held());
            }
            if (group.objects.held() != held) ++kept;
            if (log.size() != began) ++behind;
            ASSERT_EQ(found, clean.at(log, began)) << seed;
        }
        // Nothing of the walks is left, given up or finished.
        {
            state_walk given_up{group.objects, group.account, group.at};
            static_cast<void>(given_up.next());
            static_cast<void>(given_up.next());
            run(100);
        }
        ASSERT_EQ(group.snapshot(), clean.at(log, log.size()));
        ASSERT_EQ(group.objects.held(), clean.group.objects.held());
        ASSERT_EQ(group.account.held(), clean.group.account.held());
    }
    EXPECT_GT(behind, 60U);
    EXPECT_GT(kept, 60U);
}

// Of classes that had nothing as the walk began, it gives nothing.
TEST(StateWalkTest, AWalkOverNothingStaysOverNothing) {
    held_group group;
    const auto before = group.snapshot();
    state_walk walk{group.objects, group.account, group.at};
    for (int i = 0; i != 40; ++i)
        ASSERT_TRUE(group.run(
          group.topic_of(group.name("topic" + std::to_string(i) + "-"))));
    EXPECT_EQ(testing::pages_of(walk), before);
}

// A page that an object fills to its last byte holds it, and one of eight more
// begins the next.
TEST(StateWalkTest, APageIsFilledToItsEnd) {
    // Beside its length and its name, each topic takes 160 bytes.
    constexpr std::size_t whole = raft::snapshot_page_entries_max.value();
    constexpr std::size_t each = 8 + 160 + 56;
    constexpr std::size_t before = whole / each - 1;
    constexpr std::size_t left = whole - before * each;
    static_assert(left > 8 + 160 + 8 && left < 8 + 160 + 248);
    for (const std::size_t more : {0U, 8U}) {
        held_group group;
        std::vector<model::topic_id> topics;
        for (std::size_t i = 0; i != before + 1; ++i)
            topics.push_back(group.here<model::topic_id>());
        std::ranges::sort(topics, canonical_order{});
        for (std::size_t i = 0; i != topics.size(); ++i) {
            const auto digits = std::to_string(100'000 + i);
            const auto length = i == before ? left + more - 8 - 160 - 2 : 54;
            auto body = group.topic_of(
              testing::named(
                std::string(length - digits.size(), 'n') + digits));
            body.topic = topics[i];
            ASSERT_TRUE(group.run(body));
        }
        std::vector<std::uint32_t> counts;
        for (const auto& one : group.snapshot())
            if (one.head.objects == snapshot_class::topics)
                counts.push_back(one.head.count);
        const auto last = static_cast<std::uint32_t>(before);
        EXPECT_EQ(
          counts,
          (more == 0 ? std::vector<std::uint32_t>{last + 1}
                     : std::vector<std::uint32_t>{last, 1}));
    }
}

// Gives a range so many closed segments, all but the last sealed.
void close_segments(held_group& group, const model::range_id& id, int count) {
    const auto now = [&]() -> const range& {
        return *group.objects.ranges.find(id);
    };
    ASSERT_TRUE(group.run(
      testing::opening(now(), identity<model::segment_id>(group.ids))));
    for (int i = 0; i != count; ++i) {
        ASSERT_TRUE(group.run(
          testing::rolling(now(), 5, identity<model::segment_id>(group.ids))));
        if (i != 0)
            ASSERT_TRUE(group.run(
              testing::sealing(
                now(), now().segments[now().segments.size() - 2])));
    }
}

// The closed segments of a range go on in the next page where one ends, and a
// page takes as many ranges as fit. What is changed meanwhile, on either side
// of the cut, shows in none of it.
TEST(StateWalkTest, SegmentsGoOnInTheNextPage) {
    constexpr std::size_t whole = raft::snapshot_page_entries_max.value();
    constexpr int most = (whole - 32) / 128;
    held_group group;
    std::vector<std::pair<model::range_id, int>> ranges;
    for (const int count : {0, 1, most - 1, most, most + 1, 3 * most, 0, 7}) {
        const auto body = group.topic_of(
          group.name("t" + std::to_string(ranges.size()) + "-"));
        ASSERT_TRUE(group.run(body));
        if (count != 0) close_segments(group, body.first_range, count);
        ranges.emplace_back(body.first_range, count);
    }
    std::ranges::sort(ranges, [](const auto& one, const auto& other) {
        return canonical_order{}(one.first, other.first);
    });
    const auto all = group.snapshot();
    std::vector<std::pair<model::range_id, int>> found;
    std::uint64_t runs = 0;
    for (const auto& one : all) {
        if (one.head.objects != snapshot_class::manifest) continue;
        EXPECT_EQ(one.head.first, runs);
        runs += one.head.count;
        std::span<const char> left{one.objects};
        for (std::uint32_t i = 0; i != one.head.count; ++i) {
            const auto run = read_manifest_run(left.first<32>()).value();
            left = left.subspan(32);
            if (found.empty() || found.back().first != run.range) {
                EXPECT_EQ(run.first, 0U);
                found.emplace_back(run.range, 0);
            } else {
                EXPECT_EQ(i, 0U);
                EXPECT_EQ(
                  run.first, static_cast<unsigned>(found.back().second));
            }
            const auto& of = *group.objects.ranges.find(run.range);
            for (std::uint32_t row = 0; row != run.count; ++row) {
                EXPECT_EQ(
                  read_closed_segment(left.first<128>()).value(),
                  of.segments[static_cast<std::uint32_t>(run.first) + row]);
                left = left.subspan(128);
            }
            found.back().second += static_cast<int>(run.count);
        }
        EXPECT_TRUE(left.empty());
        if (&one != &all.back()) EXPECT_GT(one.objects.size() + 160, whole);
    }
    std::erase_if(ranges, [](const auto& one) { return one.second == 0; });
    EXPECT_EQ(found, ranges);
    EXPECT_GE(snapshot_bytes(group.objects).value(), files_of(all));

    const auto held = group.objects.held();
    state_walk walk{group.objects, group.account, group.at};
    pages shown;
    draws from{4};
    while (auto next = walk.next()) {
        shown.push_back(
          {{.objects = next->objects,
            .place = {0, static_cast<std::uint32_t>(shown.size())},
            .count = next->count,
            .width = next->width,
            .first = next->first},
           testing::flat(next->encoded)});
        for (const auto& [id, count] : ranges)
            for (int i = 0; i != 3; ++i) {
                const auto* there = group.objects.ranges.find(id);
                if (!there || there->state != model::range_state::active) break;
                ASSERT_TRUE(group.run(
                  testing::said_to(
                    *there, from, identity<model::segment_id>(group.ids))));
            }
        ASSERT_EQ(group.account.held().value(), group.objects.held());
    }
    EXPECT_EQ(shown, all);
    EXPECT_NE(group.objects.held(), held);
}

// Refused memory anywhere in a page leaves the walk where it was: asked again
// it gives the page that it would have.
TEST(StateWalkTest, AWalkGoesOnAfterRefusedMemory) {
    held_group group;
    commands_at_random random{group, 5};
    for (int i = 0; i != 2'000; ++i)
        static_cast<void>(group.apply(random.next()));
    const auto expected = group.snapshot();
    ASSERT_GT(expected.size(), 4U);
    state_walk walk{group.objects, group.account, group.at};
    // Ahead of it all, so that every page has kept values to give up.
    for (int i = 0; i != 500; ++i)
        static_cast<void>(group.apply(random.next()));
    auto& injector = seastar::memory::local_failure_injector();
    pages found;
    [[maybe_unused]] std::size_t refusals = 0;
    for (;;) {
        std::optional<raft::snapshot_objects> next;
        const auto held = group.objects.held();
        for (std::uint64_t allowed = 0;; ++allowed) {
            injector.fail_after(allowed);
            try {
                next = walk.next();
                injector.cancel();
                break;
            } catch (const std::bad_alloc&) {
                injector.cancel();
                ++refusals;
                ASSERT_EQ(group.objects.held(), held);
            }
        }
        if (!next) break;
        found.push_back(
          {{.objects = next->objects,
            .place = {0, static_cast<std::uint32_t>(found.size())},
            .count = next->count,
            .width = next->width,
            .first = next->first},
           testing::flat(next->encoded)});
    }
    EXPECT_EQ(found, expected);
#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
    EXPECT_GT(refusals, expected.size());
#endif
}

// What a snapshot is said to take is no less than its files, and little more.
TEST(StateWalkTest, TheStatedSizeCoversTheFiles) {
    for (std::uint64_t seed = 0; seed != 40; ++seed) {
        held_group group;
        draws from{seed};
        const auto count = seed < 20 ? from.below(60) : from.below(3'000);
        const auto length = 1 + from.below(240);
        for (std::uint64_t i = 0; i != count; ++i) {
            const auto body = group.topic_of(
              group.name(std::string(length, 'n') + std::to_string(i)));
            ASSERT_TRUE(group.run(body));
            if (seed % 2 == 1 && i % 16 == 0)
                close_segments(
                  group,
                  body.first_range,
                  1 + static_cast<int>(from.below(90)));
        }
        for (std::uint64_t i = seed % 4 == 3 ? from.below(9'000) : 0; i-- != 0;)
            ASSERT_TRUE(group.run(
              init_producer{
                group.here<model::producer_id>(), group.tenant, {}, true}));
        const auto files = files_of(group.snapshot());
        const auto said = snapshot_bytes(group.objects).value();
        ASSERT_GE(said, files) << seed;
        ASSERT_LE(said, files + files / 3 + 65'536) << seed;
    }
}

// One history has one snapshot, whoever makes it and on whichever processor.
TEST(StateWalkTest, OneHistoryHasOneEncoding) {
    held_group group;
    commands_at_random random{group, 42};
    for (int i = 0; i != 3'000; ++i)
        static_cast<void>(group.apply(random.next()));
    // FNV-1a over the pages' heads and objects.
    std::uint64_t digest = 14'695'981'039'346'656'037U;
    const auto fold = [&](std::uint64_t octet) {
        digest = (digest ^ octet) * 1'099'511'628'211U;
    };
    for (const auto& one : group.snapshot()) {
        for (const std::uint64_t part :
             {static_cast<std::uint64_t>(one.head.objects),
              std::uint64_t{one.head.count},
              std::uint64_t{one.head.width},
              one.head.first})
            for (int i = 0; i != 8; ++i)
                fold(part >> (8 * i) & 0xffU);
        for (const char octet : one.objects)
            fold(static_cast<unsigned char>(octet));
    }
    EXPECT_EQ(digest, 1'490'754'873'198'376'086U);
}

// A group's objects made of the pages of another's snapshot.
struct loaded final {
    explicit loaded(
      const pages& from,
      model::group_id group = {model::group_kind::vnode, 0},
      model::log_index at = model::log_index{100})
      : account(unbounded)
      , objects(group) {
        state_load load{objects, account, at};
        for (const auto& one : from)
            if (!why) why = load.take(one.head, buffer(one.objects));
        if (!why) why = load.finish().get();
        if (!why) load.keep();
    }
    state_account account;
    group_objects objects;
    std::optional<snapshot_defect> why;
};

TEST(StateLoadTest, WhatIsLoadedIsWhatWasWritten) {
    for (std::uint64_t seed = 0; seed != 30; ++seed) {
        held_group group;
        commands_at_random random{group, seed};
        for (std::uint64_t i = random.from().below(2'500); i-- != 0;)
            static_cast<void>(group.apply(random.next()));
        const auto written = group.snapshot();
        loaded of{written, group.objects.group, group.at};
        ASSERT_FALSE(of.why) << to_string(*of.why);
        EXPECT_EQ(of.objects.self, group.objects.self);
        EXPECT_EQ(of.account.held().value(), of.objects.held());
        EXPECT_EQ(of.account.held(), group.account.held());
        EXPECT_EQ(of.objects.names.size(), group.objects.names.size());
        {
            state_walk walk{of.objects, of.account, group.at};
            ASSERT_EQ(testing::pages_of(walk), written) << seed;
        }
        // The entries above it make of both the same.
        for (int i = 0; i != 300; ++i) {
            const auto what = random.next();
            const auto told = group.apply(what);
            const auto before = of.objects.held();
            ASSERT_EQ(apply(of.objects, group.at, what, nullptr), told);
            of.account.settle(before, of.objects.held());
        }
        state_walk walk{of.objects, of.account, group.at};
        ASSERT_EQ(testing::pages_of(walk), group.snapshot()) << seed;
    }
}

// All that commands may leave is taken: one number that sealed a topic and
// deleted it is kept twice.
TEST(StateLoadTest, OneNumberOfTwoChangesIsTaken) {
    held_group group;
    const auto body = group.topic_of(group.name("orders"));
    ASSERT_TRUE(group.run(body));
    const auto both = identity<model::command_id>(group.ids);
    ASSERT_TRUE(group.run(seal_topic{body.topic, epoch(1), {}}, both));
    ASSERT_TRUE(group.run(delete_topic{body.topic, epoch(2), {}}, both));
    const loaded next{group.snapshot()};
    ASSERT_FALSE(next.why);
    EXPECT_EQ(next.objects.topics.find(body.topic)->answers.size(), 2U);
}

// A topic whose rows go in pieces goes on wherever it was left: in the group
// that took the first piece with a walk open, and in one that is read from a
// snapshot between two of them.
TEST(StateLoadTest, APurgeGoesOnFromASnapshot) {
    held_group group;
    const auto body = group.topic_of(group.name("orders"));
    ASSERT_TRUE(group.run(body));
    for (int i = 1; i != 2'500; ++i) {
        topic_range row{
          .place
          = {.range = identity<model::range_id>(group.ids),
             .topic = body.topic,
             .generation = model::range_generation::make(1).value()},
          .routing_epoch = model::range_routing_epoch::make(1).value(),
          .created_at = model::served_time{1},
          .retired_at = {}};
        group.objects.topic_ranges.insert(row.key(), row, group.at);
    }
    ASSERT_TRUE(group.run(delete_topic{body.topic, epoch(1), {}}));
    ASSERT_TRUE(group.run(delete_range{body.first_range}));
    const auto whole = group.snapshot();
    state_walk walk{group.objects, group.account, group.at};
    ASSERT_EQ(
      group.run(purge_topic{body.topic}),
      command_verdict{command_answer::with(
        model::metadata_result::applied, std::uint64_t{1})});
    EXPECT_EQ(testing::pages_of(walk), whole);
}
TEST(StateLoadTest, APurgeIsEndedByAnotherLife) {
    held_group group;
    const auto body = group.topic_of(group.name("orders"));
    ASSERT_TRUE(group.run(body));
    for (int i = 1; i != 2'500; ++i) {
        topic_range row{
          .place
          = {.range = identity<model::range_id>(group.ids),
             .topic = body.topic,
             .generation = model::range_generation::make(1).value()},
          .routing_epoch = model::range_routing_epoch::make(1).value(),
          .created_at = model::served_time{1},
          .retired_at = {}};
        group.objects.topic_ranges.insert(row.key(), row, group.at);
    }
    ASSERT_TRUE(group.run(delete_topic{body.topic, epoch(1), {}}));
    ASSERT_TRUE(group.run(delete_range{body.first_range}));
    ASSERT_TRUE(group.run(purge_topic{body.topic}));
    loaded next{group.snapshot(), group.objects.group, group.at};
    ASSERT_FALSE(next.why);
    EXPECT_EQ(next.objects.topic_ranges.size(), 2'500 - purged_rows_max);
    for (int piece = 0; piece != 3; ++piece) {
        const auto what = group.made(purge_topic{body.topic});
        const auto told = group.apply(what);
        const auto before = next.objects.held();
        EXPECT_EQ(apply(next.objects, group.at, what, nullptr), told);
        next.account.settle(before, next.objects.held());
        state_walk walk{next.objects, next.account, group.at};
        EXPECT_EQ(testing::pages_of(walk), group.snapshot());
    }
    EXPECT_EQ(next.objects.topics.size(), 0U);
}

// What a snapshot of one shape says wrong of another is refused, each rule by
// one change.
class altered_snapshot : public ::testing::Test {
protected:
    altered_snapshot() {
        for (int i = 0; i != 3; ++i) {
            made.push_back(
              group.topic_of(group.name("topic" + std::to_string(i))));
            EXPECT_TRUE(group.run(made.back()));
        }
    }
    static std::optional<snapshot_defect> refusal(const pages& of) {
        loaded read{of};
        // What was refused holds nothing.
        if (read.why) EXPECT_EQ(read.account.held(), byte_count{});
        return read.why;
    }
    // The refusal of what the group holds now.
    std::optional<snapshot_defect> refusal() {
        return refusal(group.snapshot());
    }
    static page& of_class(pages& all, snapshot_class of) {
        return *std::ranges::find(
          all, of, [](const page& one) { return one.head.objects; });
    }

    held_group group;
    std::vector<create_topic> made;
};
using enum snapshot_defect;

TEST_F(altered_snapshot, TheOneThatWasWrittenIsTaken) {
    EXPECT_EQ(refusal(), std::nullopt);
}
TEST_F(altered_snapshot, ObjectsAreInTheirOrder) {
    const auto whole = group.snapshot();
    ASSERT_EQ(whole.size(), 4U);
    // Rows swapped, and one given twice.
    auto rows = whole;
    auto& text = of_class(rows, snapshot_class::topic_ranges).objects;
    constexpr auto width = topic_range_bytes.value();
    std::swap_ranges(text.begin(), text.begin() + width, text.begin() + width);
    EXPECT_EQ(refusal(rows), out_of_order);
    rows = whole;
    auto& twice = of_class(rows, snapshot_class::topic_ranges).objects;
    twice.replace(width, width, twice.substr(0, width));
    EXPECT_EQ(refusal(rows), out_of_order);
    // Objects that state their lengths, all of one length here.
    for (const auto of : {snapshot_class::topics, snapshot_class::ranges}) {
        auto turned = whole;
        auto& one = of_class(turned, of);
        const auto size = one.objects.size() / one.head.count;
        ASSERT_EQ(one.objects.size() % one.head.count, 0U);
        std::swap_ranges(
          one.objects.begin(),
          one.objects.begin() + static_cast<std::ptrdiff_t>(size),
          one.objects.begin() + static_cast<std::ptrdiff_t>(size));
        EXPECT_EQ(refusal(turned), out_of_order);
    }
    // Classes swapped, and one that comes again.
    auto swapped = whole;
    std::swap(swapped[1], swapped[3]);
    EXPECT_EQ(refusal(swapped), out_of_order);
    for (std::size_t at = 0; at != whole.size(); ++at) {
        auto again = whole;
        again.push_back(whole[at]);
        EXPECT_EQ(refusal(again), out_of_order) << at;
    }
    // Ordinals with a gap, or that do not begin at the first.
    auto gap = whole;
    of_class(gap, snapshot_class::topics).head.first = 1;
    EXPECT_EQ(refusal(gap), out_of_order);
    // No state of the group before its objects, and none at all.
    EXPECT_EQ(refusal({whole[1], whole[2], whole[3]}), out_of_order);
    EXPECT_EQ(refusal(pages{}), malformed);
}
TEST_F(altered_snapshot, PagesAreOfTheirClass) {
    const auto whole = group.snapshot();
    auto unknown = whole;
    unknown.push_back(whole.back());
    unknown.back().head.objects = snapshot_class::catalog_rows;
    unknown.back().head.first = 0;
    EXPECT_EQ(refusal(unknown), unknown_class);
    for (const auto of :
         {snapshot_class::group_state,
          snapshot_class::topics,
          snapshot_class::topic_ranges,
          snapshot_class::ranges}) {
        auto wide = whole;
        of_class(wide, of).head.width += 8;
        EXPECT_EQ(refusal(wide), malformed);
    }
    // An object cut short, one with more behind it, and a length past the page.
    for (const auto of : {snapshot_class::topics, snapshot_class::ranges}) {
        auto cut = whole;
        of_class(cut, of).objects.resize(of_class(cut, of).objects.size() - 8);
        EXPECT_EQ(refusal(cut), malformed);
        auto longer = whole;
        of_class(longer, of).objects.append(8, '\0');
        EXPECT_EQ(refusal(longer), malformed);
        auto past = whole;
        of_class(past, of).objects[2] = 1;
        EXPECT_EQ(refusal(past), malformed);
        auto stated = whole;
        of_class(stated, of).objects[4] = 1;
        EXPECT_EQ(refusal(stated), malformed);
    }
}
TEST_F(altered_snapshot, ObjectsAreTheGroups) {
    held_group other{1, 2};
    held_group small{0, 2};
    const auto topic = small.topic_of(small.name("t"));
    ASSERT_TRUE(small.run(topic));
    ASSERT_EQ(refusal(small.snapshot()), std::nullopt);
    const auto with = [&](auto change) {
        held_group of{0, 2, 8};
        of.tenant = small.tenant;
        EXPECT_TRUE(of.run(topic));
        EXPECT_TRUE(change(of));
        return refusal(of.snapshot());
    };
    // A topic, a name and a range of the other half of the ring.
    EXPECT_EQ(
      with([&](held_group& of) {
          auto stray = *of.objects.topics.find(topic.topic);
          stray.id = other.here<model::topic_id>();
          stray.name = of.name("u");
          return of.objects.topics.insert(stray.id, stray, of.at);
      }),
      foreign_group);
    EXPECT_EQ(
      with([&](held_group& of) {
          auto stray = *of.objects.topics.find(topic.topic);
          stray.id = of.here<model::topic_id>();
          // Drawn among the names of the other vnode.
          held_group theirs{1, 2};
          theirs.tenant = of.tenant;
          stray.name = theirs.name("u");
          return of.objects.topics.insert(stray.id, stray, of.at);
      }),
      foreign_group);
    EXPECT_EQ(
      with([&](held_group& of) {
          auto stray = *of.objects.ranges.find(topic.first_range);
          stray.id = other.here<model::range_id>();
          return of.objects.ranges.insert(stray.id, stray, of.at);
      }),
      foreign_group);
}
TEST_F(altered_snapshot, ObjectsAgreeWithEachOther) {
    const auto with = [&](auto change) {
        held_group of{0, 1, 8};
        for (const auto& body : made)
            EXPECT_TRUE(of.run(body));
        EXPECT_TRUE(change(of.objects, of));
        return refusal(of.snapshot());
    };
    const auto& first = made.front();
    // A name that two have.
    EXPECT_EQ(
      with([&](group_objects& in, held_group& of) {
          auto twin = *in.topics.find(first.topic);
          twin.id = of.here<model::topic_id>();
          auto row = *in.topic_ranges.find({first.topic, first.first_range});
          auto own = *in.ranges.find(first.first_range);
          own.topic = row.place.topic = twin.id;
          own.id = row.place.range = of.here<model::range_id>();
          return in.topics.insert(twin.id, twin, of.at)
                 && in.topic_ranges.insert(row.key(), row, of.at)
                 && in.ranges.insert(own.id, own, of.at);
      }),
      unrelated);
    // Rows of a topic that is not there, and a topic with none.
    EXPECT_EQ(
      with([&](group_objects& in, held_group&) {
          in.names.release(*in.topics.find(first.topic));
          return in.topics.erase(first.topic);
      }),
      unrelated);
    EXPECT_EQ(
      with([&](group_objects& in, held_group&) {
          return in.topic_ranges.erase({first.topic, first.first_range});
      }),
      unrelated);
    // A first range that a split retired, with no range that came of it.
    EXPECT_EQ(
      with([&](group_objects& in, held_group& of) {
          return in.topic_ranges.change(
            {first.topic, first.first_range}, of.at, [&](topic_range& row) {
                row.place.retired = true;
                row.retired_at = row.created_at;
            });
      }),
      unrelated);
    // A range that has its topic's keys and is not there, or is another.
    EXPECT_EQ(
      with([&](group_objects& in, held_group&) {
          return in.ranges.erase(first.first_range);
      }),
      unrelated);
    EXPECT_EQ(
      with([&](group_objects& in, held_group& of) {
          return in.ranges.change(first.first_range, of.at, [&](range& one) {
              one.topic = made.back().topic;
          });
      }),
      unrelated);
    // Objects of a later time than the group's.
    const auto later = [](const held_group& of) {
        return model::served_time{
          of.objects.self->last_proposed_at.nanoseconds() + 1};
    };
    EXPECT_EQ(
      with([&](group_objects& in, held_group& of) {
          return in.topics.change(first.topic, of.at, [&](topic& one) {
              one.changed_at = later(of);
          });
      }),
      unrelated);
    EXPECT_EQ(
      with([&](group_objects& in, held_group& of) {
          return in.topic_ranges.change(
            {first.topic, first.first_range}, of.at, [&](topic_range& one) {
                one.created_at = later(of);
            });
      }),
      unrelated);
    EXPECT_EQ(
      with([&](group_objects& in, held_group& of) {
          return in.ranges.change(first.first_range, of.at, [&](range& one) {
              one.created_at = later(of);
          });
      }),
      unrelated);
    // Closed segments that no class of the snapshot has.
    EXPECT_EQ(
      with([&](group_objects& in, held_group& of) {
          return in.ranges.change(first.first_range, of.at, [](range& one) {
              one.closed_segments = 1;
              one.end = model::range_logical_end{1};
              one.next_generation = model::segment_generation::make(2).value();
          });
      }),
      unrelated);
}
// The closed segments that a range counts are there, each after the one before
// it, and nothing else is.
TEST_F(altered_snapshot, ARangeHasItsSegments) {
    std::vector<range> ranges;
    for (const auto& body : made) {
        const auto now = [&]() -> const range& {
            return *group.objects.ranges.find(body.first_range);
        };
        const auto fresh = [&] {
            return identity<model::segment_id>(group.ids);
        };
        ASSERT_TRUE(group.run(testing::opening(now(), fresh())));
        for (int i = 0; i != 3; ++i)
            ASSERT_TRUE(group.run(testing::rolling(now(), 5, fresh())));
        ASSERT_TRUE(group.run(testing::sealing(now(), now().segments[1])));
    }
    group.objects.ranges.each(std::nullopt, [&](const auto&, const range& of) {
        ranges.push_back(of);
        return true;
    });
    const auto whole = group.snapshot();
    ASSERT_EQ(refusal(whole), std::nullopt);
    // A page of these runs instead.
    const auto with =
      [&](
        const std::vector<std::pair<manifest_run, std::vector<closed_segment>>>&
          runs,
        std::uint64_t first = 0) {
          auto other = whole;
          auto& page = of_class(other, snapshot_class::manifest);
          std::string raw(32'768, '\0');
          codec::wire_writer out{std::span<char>{raw}};
          for (const auto& [run, rows] : runs) {
              write(out, run);
              for (const auto& row : rows)
                  write(out, row);
          }
          raw.resize(out.size());
          page.objects = raw;
          page.head.count = static_cast<std::uint32_t>(runs.size());
          page.head.first = first;
          return refusal(other);
      };
    std::vector<std::pair<manifest_run, std::vector<closed_segment>>> sound;
    for (const auto& of : ranges)
        sound.push_back(
          {{of.id, 0, 3}, {of.segments[0], of.segments[1], of.segments[2]}});
    ASSERT_EQ(with(sound), std::nullopt);
    const auto altered = [&](auto change) {
        auto other = sound;
        change(other);
        return with(other);
    };
    // One that has none, one with fewer or more than it counts, or in two runs
    // of a page.
    EXPECT_EQ(altered([](auto& all) { all.pop_back(); }), unrelated);
    EXPECT_EQ(
      altered([](auto& all) {
          all[1].first.count = 2;
          all[1].second.pop_back();
      }),
      unrelated);
    EXPECT_EQ(
      altered([](auto& all) {
          all[1].first.count = 4;
          all[1].second.push_back(all[1].second.back());
      }),
      unrelated);
    EXPECT_EQ(
      altered([](auto& all) {
          auto rest = all[1];
          all[1].first.count = 2;
          all[1].second.pop_back();
          rest.first.first = 2;
          rest.first.count = 1;
          rest.second.erase(rest.second.begin(), rest.second.begin() + 2);
          all.insert(all.begin() + 2, rest);
      }),
      out_of_order);
    // Out of the order of the ranges, of one that is not there, from another
    // place on, or of the wrong ordinal.
    EXPECT_EQ(
      altered([](auto& all) { std::swap(all[0], all[1]); }), out_of_order);
    EXPECT_EQ(
      altered([&](auto& all) {
          all.push_back(
            {{model::range_id::make([] {
                  std::array<std::uint8_t, 16> last{};
                  last.fill(0xff);
                  last[6] = 0x4f;
                  last[8] = 0xbf;
                  return last;
              }())
                .value(),
              0,
              1},
             {all[0].second[0]}});
      }),
      unrelated);
    EXPECT_EQ(altered([](auto& all) { all[1].first.first = 1; }), out_of_order);
    EXPECT_EQ(with(sound, 1), out_of_order);
    // Rows that do not follow each other, or do not fit the range.
    EXPECT_EQ(
      altered([](auto& all) { std::swap(all[1].second[0], all[1].second[1]); }),
      unrelated);
    EXPECT_EQ(
      altered([](auto& all) {
          auto& row = all[1].second[1];
          row.begin = testing::offset(row.begin.value() - 1);
      }),
      unrelated);
    EXPECT_EQ(
      altered([](auto& all) {
          auto& row = all[1].second[2];
          row.end = testing::offset(row.end.value() + 1);
      }),
      unrelated);
    EXPECT_EQ(
      altered([](auto& all) {
          all[1].second[1].generation = all[1].second[0].generation;
      }),
      unrelated);
    EXPECT_EQ(
      altered([](auto& all) {
          // That of the active one.
          all[1].second[2].generation = testing::generation(4);
      }),
      unrelated);
    EXPECT_EQ(
      altered([](auto& all) {
          all[1].second[1].ended_at = all[1].second[0].ended_at;
      }),
      unrelated);
    EXPECT_EQ(
      altered([&](auto& all) {
          all[1].second[2].ended_at = model::served_time{
            group.objects.self->last_proposed_at.nanoseconds() + 1};
      }),
      unrelated);
    // A row or a run that is none, and a page that ends in one or goes on.
    EXPECT_EQ(
      altered([](auto& all) { all[1].second[1].reasons = {}; }), malformed);
    EXPECT_EQ(altered([](auto& all) { all[1].first.count = 0; }), malformed);
    EXPECT_EQ(
      altered([](auto& all) { all[2].first.count = 60'000; }), malformed);
    for (const int by : {-1, -128, -400, 1}) {
        auto cut = whole;
        auto& text = of_class(cut, snapshot_class::manifest).objects;
        text.resize(
          static_cast<std::size_t>(
            static_cast<std::ptrdiff_t>(text.size()) + by));
        EXPECT_EQ(refusal(cut), malformed) << by;
    }
    auto wide = whole;
    of_class(wide, snapshot_class::manifest).head.width = 128;
    EXPECT_EQ(refusal(wide), malformed);
    auto without = whole;
    std::erase_if(without, [](const page& one) {
        return one.head.objects == snapshot_class::manifest;
    });
    EXPECT_EQ(refusal(without), unrelated);
}
TEST_F(altered_snapshot, ProducersAreLikeTheOthers) {
    std::vector<model::producer_id> ids;
    for (int i = 0; i != 3; ++i) {
        ids.push_back(group.here<model::producer_id>());
        ASSERT_TRUE(
          group.run(init_producer{ids.back(), group.tenant, {}, true}));
    }
    const auto whole = group.snapshot();
    ASSERT_EQ(whole.back().head.objects, snapshot_class::producers);
    ASSERT_EQ(refusal(whole), std::nullopt);
    constexpr auto width = producer_bytes.value();
    const auto altered = [&](auto change) {
        auto other = whole;
        change(other.back());
        return refusal(other);
    };
    EXPECT_EQ(
      altered([](page& of) {
          const auto at = of.objects.begin();
          std::swap_ranges(at, at + width, at + width);
      }),
      out_of_order);
    EXPECT_EQ(
      altered([](page& of) {
          of.objects.replace(width, width, of.objects.substr(0, width));
      }),
      out_of_order);
    EXPECT_EQ(altered([](page& of) { of.head.width = 64; }), malformed);
    // Its epoch, the one before it, and when it was in use.
    for (const std::size_t field : {32U, 40U, 48U})
        EXPECT_EQ(
          altered([field](page& of) {
              of.objects.replace(field, 8, field == 40 ? 8 : 0, '\x01');
              if (field != 40) of.objects.insert(field, 8, '\0');
          }),
          malformed)
          << field;
    group.objects.producers.change(ids[0], group.at, [&](producer& of) {
        of.active_at = model::served_time{
          group.objects.self->last_proposed_at.nanoseconds() + 1};
    });
    EXPECT_EQ(refusal(), unrelated);
    held_group half{0, 2};
    held_group other{1, 2};
    const auto stray = other.here<model::producer_id>();
    half.objects.producers.insert(
      stray,
      {stray,
       half.tenant,
       model::producer_epoch::make(1).value(),
       {},
       model::served_time{1}},
      half.at);
    EXPECT_EQ(refusal(half.snapshot()), foreign_group);
}
// Nothing in it is of a later command than the one that the snapshot is of.
TEST_F(altered_snapshot, NoCommandIsAfterTheSnapshots) {
    const auto& first = made.front();
    const auto now = [&]() -> const range& {
        return *group.objects.ranges.find(first.first_range);
    };
    ASSERT_TRUE(group.run(
      testing::opening(now(), identity<model::segment_id>(group.ids))));
    EXPECT_EQ(refusal(), std::nullopt);
    for (const std::uint64_t opened : {100U, 101U}) {
        group.objects.ranges.change(
          first.first_range, group.at, [opened](range& of) {
              of.active->opened = model::log_index{opened};
          });
        EXPECT_EQ(refusal().has_value(), opened == 101);
    }
    group.objects.ranges.change(first.first_range, group.at, [](range& of) {
        of.active->opened = model::log_index{1};
        retention_record one{
          .action = retention_action::trimmed,
          .first = model::log_index{2},
          .last = model::log_index{101},
          .since = model::served_time{1},
          .until = model::served_time{1},
          .version = model::policy_version::make(1).value(),
          .command = model::command_id::make([] {
                         std::array<std::uint8_t, 16> same{};
                         same.fill(0x44);
                         same[8] = 0x84;
                         return same;
                     }())
                       .value()};
        of.records.push_back(std::move(one));
    });
    EXPECT_EQ(refusal(), unrelated);
}
// A range is one that its topic lists, if that lies here.
TEST_F(altered_snapshot, ARangeIsListedByItsTopic) {
    const auto& first = made.front();
    ASSERT_TRUE(group.run(delete_topic{first.topic, epoch(1), {}}));
    group.objects.topic_ranges.erase({first.topic, first.first_range});
    EXPECT_EQ(refusal(), unrelated);
    group.objects.topics.erase(first.topic);
    EXPECT_EQ(refusal(), unrelated);
}
// The rows of a topic that is being deleted go in pieces, so its snapshot is
// taken with any of them, or with none.
TEST_F(altered_snapshot, ADeletedTopicNeedsNoHistory) {
    const auto& first = made.front();
    ASSERT_TRUE(group.run(delete_topic{first.topic, epoch(1), {}}));
    // Its name is another's by now.
    ASSERT_TRUE(group.run(group.topic_of(first.name)));
    EXPECT_EQ(refusal(), std::nullopt);
    ASSERT_TRUE(group.run(delete_range{first.first_range}));
    group.objects.topic_ranges.erase({first.topic, first.first_range});
    EXPECT_EQ(refusal(), std::nullopt);
}

// A load that is refused memory gives back all that it had charged, and one
// that is tried again is whole.
TEST(StateLoadTest, RefusedMemoryLeavesNothingCharged) {
    held_group group;
    for (int i = 0; i != 12; ++i) {
        const auto body = group.topic_of(
          group.name(std::string(60, 'l') + std::to_string(i)));
        ASSERT_TRUE(group.run(body));
        if (i % 4 == 0) close_segments(group, body.first_range, 1 + 20 * i);
    }
    const auto written = group.snapshot();
    std::vector<bytes::fragmented_buffer> texts;
    for (const auto& one : written)
        texts.push_back(buffer(one.objects));
    auto& injector = seastar::memory::local_failure_injector();
    state_account account{unbounded};
    [[maybe_unused]] std::size_t refusals = 0;
    for (std::uint64_t allowed = 0;; ++allowed) {
        auto into = std::make_unique<group_objects>(group.objects.group);
        bool whole = false;
        {
            state_load load{*into, account, group.at};
            injector.fail_after(allowed);
            try {
                std::optional<snapshot_defect> why;
                for (std::size_t i = 0; i != written.size() && !why; ++i)
                    why = load.take(written[i].head, texts[i]);
                if (!why) why = load.finish().get();
                injector.cancel();
                ASSERT_FALSE(why);
                load.keep();
                whole = true;
            } catch (const std::bad_alloc&) {
                injector.cancel();
                ++refusals;
            }
        }
        if (whole) {
            EXPECT_EQ(account.held().value(), into->held());
            break;
        }
        ASSERT_EQ(account.held(), byte_count{}) << allowed;
    }
#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
    EXPECT_GT(refusals, 40U);
#endif
}

// What a broker of 160,000 segments has, on one shard, is written, read back
// and looked over whole.
TEST(StateLoadTest, ManySegments) {
    held_group group;
    constexpr int ranges = 1'000, each = 160;
    for (int i = 0; i != ranges; ++i) {
        const auto body = group.topic_of(group.name("t" + std::to_string(i)));
        ASSERT_TRUE(group.run(body));
        close_segments(group, body.first_range, each);
    }
    const auto read = std::make_unique<loaded>(
      group.snapshot(), group.objects.group, group.at);
    ASSERT_FALSE(read->why);
    EXPECT_EQ(read->objects.ranges.bytes(), group.objects.ranges.bytes());
    const std::array<const group_objects*, 1> all{&read->objects};
    examination of{all};
    while (of.next()) {
    }
    EXPECT_TRUE(of.faults().empty());
    EXPECT_TRUE(of.owed().empty());
}

TEST(StateLoadTest, EveryDefectHasItsWords) {
    std::vector<std::string_view> words;
    for (const auto why :
         {unknown_class, malformed, out_of_order, foreign_group, unrelated})
        words.push_back(to_string(why));
    std::ranges::sort(words);
    EXPECT_EQ(std::ranges::adjacent_find(words), words.end());
}

} // namespace
} // namespace kwaque::metadata
