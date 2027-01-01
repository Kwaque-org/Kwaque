#include "src/base/units.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_producer.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/outcome.h"
#include "src/runtime/time.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::metadata {
namespace {
using namespace testing;
using enum model::metadata_result;

model::producer_epoch at(std::uint64_t value) {
    return model::producer_epoch::make(value).value_or(model::producer_epoch{});
}
command_answer said(model::metadata_result with, std::uint64_t number) {
    return command_answer::with(with, number);
}

class ProducerApplyTest : public ::testing::Test {
protected:
    ProducerApplyTest()
      : id(group.here<model::producer_id>()) {}

    // What a client that has this epoch is answered, or none.
    command_answer init(std::uint64_t expected, bool fresh = false) {
        return *group.run(init_producer{id, group.tenant, at(expected), fresh});
    }
    [[nodiscard]] const producer* find(const model::producer_id& of) const {
        return group.objects.producers.find(of);
    }
    void has(std::uint64_t epoch, std::uint64_t last) {
        ASSERT_TRUE(find(id));
        const producer expected{
          id,
          group.tenant,
          at(epoch),
          at(last),
          group.objects.self->last_proposed_at};
        EXPECT_EQ(*find(id), expected);
        EXPECT_TRUE(is_valid(*find(id)));
    }
    // With its producer at that epoch, as one raised from the last one.
    void raised_to(std::uint64_t epoch) {
        ASSERT_EQ(init(0, true).init(), producer_init::made);
        group.objects.producers.change(id, group.at, [&](producer& of) {
            of.epoch = at(epoch);
            of.last_epoch = at(epoch - 1);
        });
    }
    command_answer expire(
      expiry_reason why,
      std::uint64_t seconds,
      std::vector<producer_at> producers) {
        std::ranges::sort(producers, canonical_order{}, &producer_at::producer);
        std::optional<decision> decided;
        const auto told = *group.apply(
          group.made(
            expire_producers{
              why,
              runtime::monotonic_duration{seconds * 1'000'000'000},
              std::move(producers)}),
          &decided);
        // Whoever removes them tells of all at once.
        EXPECT_FALSE(decided);
        return told;
    }
    void passes(std::uint64_t seconds) {
        group.passed = runtime::monotonic_duration{
          group.passed.nanoseconds() + seconds * 1'000'000'000};
    }

    held_group group;
    model::producer_id id;
};

TEST_F(ProducerApplyTest, OneIsMadeOnceAndRaisedFromThere) {
    // Whoever names one that was not just minted takes it for one that is
    // there.
    EXPECT_EQ(init(0), said(unknown_producer, 0));
    EXPECT_EQ(init(3), said(unknown_producer, 0));
    EXPECT_FALSE(find(id));
    EXPECT_EQ(
      init(0, true), command_answer::with(producer_init::made, at(1), {}));
    has(1, 0);
    EXPECT_EQ(init(0, true), said(illegal_transition, 0));
    const auto next = init(1);
    EXPECT_EQ(next, command_answer::with(producer_init::bumped, at(2), at(1)));
    EXPECT_EQ(next.number(), 2U);
    EXPECT_EQ(next.last_epoch(), at(1));
    has(2, 1);
    // It is another tenant's to nobody's knowledge.
    const auto stranger = identity<model::tenant_id>(group.ids);
    const auto before = *find(id);
    for (const std::uint64_t seen : {0U, 1U, 2U})
        EXPECT_EQ(
          *group.run(init_producer{id, stranger, at(seen), false}),
          said(unknown_producer, 0));
    EXPECT_EQ(*find(id), before);
}

TEST_F(ProducerApplyTest, TheCurrentEpochIsRaised) {
    raised_to(735);
    EXPECT_EQ(
      init(735), command_answer::with(producer_init::bumped, at(736), at(735)));
    has(736, 735);
}
// Its first copy was applied, so it is told what that made and no more.
TEST_F(ProducerApplyTest, TheLastEpochIsAnsweredAgain) {
    raised_to(735);
    EXPECT_EQ(
      init(734),
      command_answer::with(producer_init::repeated, at(735), at(734)));
    has(735, 734);
}
TEST_F(ProducerApplyTest, AnOlderEpochIsFenced) {
    raised_to(735);
    const auto before = *find(id);
    EXPECT_EQ(init(733), said(producer_fenced, 735));
    EXPECT_EQ(init(736), said(producer_fenced, 735));
    EXPECT_EQ(*find(id), before);
}
// One that says no epoch takes the producer from whoever has it, and nobody
// that had it before is taken for the one that comes again.
TEST_F(ProducerApplyTest, WhoeverNamesNoEpochEndsTheOthers) {
    raised_to(5);
    EXPECT_EQ(init(0), command_answer::with(producer_init::bumped, at(6), {}));
    has(6, 0);
    EXPECT_EQ(init(5), said(producer_fenced, 6));
    EXPECT_EQ(init(4), said(producer_fenced, 6));
    EXPECT_EQ(find(id)->epoch, at(6));
}
TEST_F(ProducerApplyTest, EpochsEnd) {
    constexpr auto last = std::numeric_limits<std::uint64_t>::max();
    raised_to(last);
    EXPECT_EQ(init(last), said(epoch_exhausted, 0));
    EXPECT_EQ(init(0), said(epoch_exhausted, 0));
    EXPECT_EQ(
      init(last - 1),
      command_answer::with(producer_init::repeated, at(last), at(last - 1)));
}

// Those that were not in use for as long as that go, and no others.
TEST_F(ProducerApplyTest, TheIdleGo) {
    std::vector<producer_at> all;
    for (int i = 0; i != 5; ++i) {
        const auto one = group.here<model::producer_id>();
        ASSERT_TRUE(group.run(init_producer{one, group.tenant, {}, true}));
        all.push_back({one, at(1)});
        passes(100);
    }
    // They are idle for 500 s down to 100, and one is in use again.
    ASSERT_TRUE(group.run(producers_active{{all[1].producer}}));
    EXPECT_EQ(expire(expiry_reason::idle, 300, all), said(applied, 2));
    for (const std::size_t gone : {0U, 2U})
        EXPECT_FALSE(find(all[gone].producer));
    for (const std::size_t kept : {1U, 3U, 4U})
        EXPECT_TRUE(find(all[kept].producer));
    EXPECT_EQ(expire(expiry_reason::idle, 300, all), said(applied, 0));
    // One that is gone is never the same again.
    EXPECT_EQ(
      *group.run(init_producer{all[0].producer, group.tenant, {}, false}),
      said(unknown_producer, 0));
}

// Whoever wants one gone names what it saw: an epoch raised since then, or a
// use of it, keeps it.
TEST_F(ProducerApplyTest, OneThatWasRaisedStays) {
    raised_to(7);
    passes(1'000);
    const auto gone = [&](std::uint64_t epoch) {
        return expire(expiry_reason::memory, 60, {{id, at(epoch)}}).number();
    };
    EXPECT_EQ(gone(6), 0U);
    ASSERT_EQ(init(7).number(), 8U);
    EXPECT_EQ(gone(7), 0U);
    EXPECT_EQ(gone(8), 0U);
    passes(60);
    EXPECT_EQ(gone(8), 1U);
    EXPECT_FALSE(find(id));
}
// Its client has nothing more to say, whenever it was last heard of.
TEST_F(ProducerApplyTest, AClosedOneGoesAtOnce) {
    raised_to(3);
    EXPECT_EQ(
      expire(expiry_reason::closed, 0, {{id, at(2)}}), said(applied, 0));
    EXPECT_EQ(
      expire(expiry_reason::closed, 0, {{id, at(3)}}), said(applied, 1));
}

// What each takes is what was asked for it, and all of it comes back.
TEST_F(ProducerApplyTest, EachTakesWhatItIsCharged) {
    const auto empty = group.objects.held();
    std::vector<producer_at> all;
    for (int i = 0; i != 600; ++i) {
        const auto made = group.made(
          init_producer{
            group.here<model::producer_id>(), group.tenant, {}, true});
        const auto asked = growth(group.objects, made);
        EXPECT_TRUE(asked.grows);
        EXPECT_TRUE(asked.makes_producer);
        const auto before = group.objects.held();
        ASSERT_TRUE(group.apply(made));
        EXPECT_LE(group.objects.held(), before + asked.most.value());
        all.push_back({std::get<init_producer>(made.body).producer, at(1)});
        const auto again = growth(group.objects, made);
        EXPECT_EQ(again.most, byte_count{});
        EXPECT_FALSE(again.makes_producer);
    }
    EXPECT_EQ(
      group.objects.held(),
      empty + 600 * producer_charge().value()
        + producer_table::nodes().value());
    EXPECT_EQ(group.account.producers(), 600U);
    passes(60);
    const std::vector<producer_at> rest{all.begin() + 500, all.end()};
    all.resize(500);
    EXPECT_EQ(expire(expiry_reason::idle, 60, all).number(), 500U);
    EXPECT_EQ(expire(expiry_reason::idle, 60, rest).number(), 100U);
    EXPECT_EQ(group.objects.held(), empty);
    EXPECT_EQ(group.account.producers(), 0U);
}

} // namespace
} // namespace kwaque::metadata
