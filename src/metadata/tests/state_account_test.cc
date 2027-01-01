#include "src/base/units.h"
#include "src/metadata/state_account.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <optional>
#include <utility>
#include <vector>

namespace kwaque::metadata {
namespace {
constexpr byte_count bound{1'600};
constexpr byte_count mark{1'500};

TEST(StateAccountTest, OnlyWhatGrowsIsRefused) {
    state_account of{bound};
    of.settle(0, 1'000);
    auto first = of.grow(byte_count{400});
    ASSERT_TRUE(first);
    const auto refused = of.grow(byte_count{101});
    ASSERT_FALSE(refused);
    EXPECT_EQ(refused.error().needed, byte_count{101});
    EXPECT_EQ(refused.error().left, byte_count{100});
    const auto fits = of.grow(byte_count{100});
    ASSERT_TRUE(fits);
    EXPECT_EQ(of.held().value() + of.promised().value(), mark.value());
    // Past the mark, and past the bound.
    const auto frees = of.go_on(byte_count{5'000});
    EXPECT_EQ(of.promised(), byte_count{5'500});
    const auto none = of.grow(byte_count{1});
    ASSERT_FALSE(none);
    EXPECT_EQ(none.error().left, byte_count{});
    EXPECT_TRUE(of.grow(byte_count{}));
}

TEST(StateAccountTest, APromiseIsGivenBackOnce) {
    state_account of{bound};
    {
        auto one = std::move(*of.grow(byte_count{300}));
        EXPECT_EQ(of.promised(), byte_count{300});
        auto other = std::move(one);
        EXPECT_EQ(of.promised(), byte_count{300});
        one = of.go_on(byte_count{20});
        EXPECT_EQ(of.promised(), byte_count{320});
        one = std::move(other);
        EXPECT_EQ(of.promised(), byte_count{300});
        // What it did is held from now on.
        of.settle(0, 250);
    }
    EXPECT_EQ(of.promised(), byte_count{});
    EXPECT_EQ(of.held(), byte_count{250});
    of.settle(250, 90);
    EXPECT_EQ(of.held(), byte_count{90});
}

TEST(StateAccountTest, IsNearItsBoundUntilItLeftIt) {
    state_account of{bound};
    std::vector<bool> told;
    const auto telling = [](void* to, bool near) noexcept {
        static_cast<std::vector<bool>*>(to)->push_back(near);
    };
    std::uint64_t held = 0;
    const auto hold = [&](std::uint64_t now) {
        of.settle(std::exchange(held, now), now);
    };
    of.tell(telling, &told);
    hold(1'400);
    EXPECT_TRUE(told.empty());
    hold(1'401);
    EXPECT_EQ(told, (std::vector{true}));
    // It comes and goes at the mark.
    hold(1'301);
    hold(1'500);
    EXPECT_EQ(told, (std::vector{true}));
    hold(1'300);
    EXPECT_EQ(told, (std::vector{true, false}));
    hold(1'400);
    EXPECT_EQ(told.size(), 2U);

    // What it was before somebody came to listen is there to be asked for.
    state_account full{bound};
    full.settle(0, 9'000);
    told.clear();
    full.tell(telling, &told);
    EXPECT_TRUE(full.near() && told.empty());
    full.settle(9'000, 0);
    EXPECT_FALSE(full.near());
    EXPECT_EQ(told, (std::vector{false}));
}

// Producers stop growing at an eighth of the bound, which ranges are not
// planned for, and sooner than the rest where that is full: half way from where
// they begin to go.
TEST(StateAccountTest, ProducersHaveABoundWithinIt) {
    constexpr byte_count each{100};
    state_account of{byte_count{64'000}, each};
    EXPECT_EQ(of.producers_max(), 80U);
    EXPECT_EQ(of.most_grown(), byte_count{60'000});
    EXPECT_EQ(of.most_planned(), byte_count{52'000});
    std::vector<state_account::promise> promised;
    for (int i = 0; i != 80; ++i)
        promised.push_back(std::move(of.grow_producer(each).value()));
    const auto refused = of.grow_producer(each);
    ASSERT_FALSE(refused);
    EXPECT_EQ(refused.error().needed, each);
    EXPECT_EQ(refused.error().left, byte_count{});
    EXPECT_TRUE(of.grow(each));
    // One that is never made gives its place back, and one that is keeps it.
    promised.pop_back();
    EXPECT_TRUE(of.grow_producer(each));
    promised.clear();
    of.settle(0, 8'000);
    of.settle_producers(0, 80);
    EXPECT_FALSE(of.grow_producer(each));
    EXPECT_EQ(of.producers(), 80U);
    EXPECT_EQ(of.producers_over(), 20U);
    of.settle(8'000, 6'000);
    of.settle_producers(80, 60);
    EXPECT_EQ(of.producers_over(), 0U);
    // The rest of the state fills up beside them.
    of.settle(0, 50'000);
    EXPECT_EQ(of.held(), byte_count{56'000});
    EXPECT_EQ(of.producers_before_others(), 0U);
    of.settle(0, 1'850);
    EXPECT_EQ(of.producers_before_others(), 19U);
    EXPECT_EQ(of.producers_over(), 0U);
    EXPECT_TRUE(of.grow_producer(each));
    of.settle(0, 100);
    EXPECT_FALSE(of.grow_producer(each));
    EXPECT_TRUE(of.grow(byte_count{2'000}));
    of.settle(0, 40'000);
    EXPECT_EQ(of.producers_before_others(), 60U);
    // An account that was told no price has no such bound.
    state_account plain{byte_count{32'000}};
    plain.settle_producers(0, 1'000'000);
    EXPECT_TRUE(plain.grow_producer(each));
    EXPECT_EQ(plain.producers_over(), 0U);
    EXPECT_EQ(plain.producers_before_others(), 0U);
    EXPECT_EQ(plain.most_planned(), plain.most_grown());
}

TEST(StateAccountDeathTest, PromisesEndBeforeIt) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    const auto outlived = [] {
        std::optional<state_account> of{std::in_place, bound};
        const auto promised = of->go_on(byte_count{1});
        of.reset();
    };
    EXPECT_DEATH(outlived(), "KQ-METADATA-STATE-PROMISED");
}
} // namespace
} // namespace kwaque::metadata
