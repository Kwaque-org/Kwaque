#include "src/runtime/production/stall_judge.h"
#include "src/runtime/stall_watch.h"

#include <gtest/gtest.h>

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <optional>
#include <thread>

namespace {
using namespace kwaque::runtime;
using production::stall_judge;

struct verdict final {
    std::mutex mutex;
    std::condition_variable told;
    std::optional<stalled_operation> found;
    int calls{0};
    static void told_of(void* context, const stalled_operation& what) noexcept {
        auto& self = *static_cast<verdict*>(context);
        {
            const std::scoped_lock lock{self.mutex};
            self.found = what;
            ++self.calls;
        }
        self.told.notify_all();
    }
};

// What it found is told again at each reading, since who hears of it may
// leave the end to another, until the operation ends.
TEST(StallJudgeTest, AnOperationPastTheThresholdIsToldUntilItEnds) {
    stall_stamps stamps{2};
    verdict seen;
    stall_judge judge{
      stamps,
      {std::chrono::milliseconds{1}, std::chrono::milliseconds{5}},
      verdict::told_of,
      &seen};
    ASSERT_TRUE(judge.start().has_value());
    EXPECT_FALSE(judge.start().has_value());
    {
        std::unique_lock lock{seen.mutex};
        EXPECT_FALSE(
          seen.told.wait_for(lock, std::chrono::milliseconds{50}, [&] {
              return seen.calls != 0;
          }));
    }
    // Started at the host clock's first nanosecond: older than any threshold.
    stamps.at(1, 3)->start.store(1);
    {
        std::unique_lock lock{seen.mutex};
        ASSERT_TRUE(seen.told.wait_for(
          lock, std::chrono::seconds{30}, [&] { return seen.calls >= 3; }));
        ASSERT_TRUE(seen.found.has_value());
        EXPECT_EQ(seen.found->shard, 1U);
        EXPECT_EQ(seen.found->device, 3U);
        EXPECT_GT(seen.found->age_nanoseconds, 1'000'000U);
    }
    stamps.at(1, 3)->start.store(no_file_operation_in_flight);
    judge.stop();
    judge.stop();
    const auto calls = seen.calls;
    ASSERT_TRUE(judge.start().has_value());
    std::this_thread::sleep_for(std::chrono::milliseconds{50});
    judge.stop();
    EXPECT_EQ(seen.calls, calls);
}

// A threshold that is not positive is refused.
TEST(StallJudgeTest, AStoppedJudgeFindsNothing) {
    stall_stamps stamps{1};
    verdict seen;
    {
        stall_judge judge{
          stamps,
          {std::chrono::milliseconds{1}, std::chrono::milliseconds{5}},
          verdict::told_of,
          &seen};
        ASSERT_TRUE(judge.start().has_value());
        judge.stop();
        stamps.at(0, 0)->start.store(1);
    }
    EXPECT_EQ(seen.calls, 0);
    stall_judge unset{
      stamps, {std::chrono::nanoseconds{0}, {}}, verdict::told_of, &seen};
    EXPECT_FALSE(unset.start().has_value());
    stall_judge mute{stamps, {}, nullptr, nullptr};
    EXPECT_FALSE(mute.start().has_value());
}
// The judge runs on a thread of its own, never on the one that started it (a
// reactor's in the broker), and judges an operation by the time it watched
// it: one whose stamp is the host clock's first nanosecond is found once
// watched past the threshold, its age that watched time, not its uptime.
TEST(StallJudgeTest, TheJudgeRunsOnItsOwnThreadAndCreditsWhatItWatched) {
    stall_stamps stamps{1};
    struct seen final {
        std::mutex mutex;
        std::condition_variable told;
        std::optional<stalled_operation> found;
        std::thread::id thread;
        static void
        told_of(void* context, const stalled_operation& what) noexcept {
            auto& self = *static_cast<seen*>(context);
            {
                const std::scoped_lock lock{self.mutex};
                self.found = what;
                self.thread = std::this_thread::get_id();
            }
            self.told.notify_all();
        }
    } verdict;
    constexpr std::chrono::milliseconds threshold{60};
    constexpr std::chrono::milliseconds period{5};
    stall_judge judge{stamps, {threshold, period}, seen::told_of, &verdict};
    stamps.at(0, 0)->start.store(1);
    const auto began = std::chrono::steady_clock::now();
    ASSERT_TRUE(judge.start().has_value());
    {
        std::unique_lock lock{verdict.mutex};
        ASSERT_TRUE(verdict.told.wait_for(lock, std::chrono::seconds{30}, [&] {
            return verdict.found.has_value();
        }));
    }
    const auto waited = std::chrono::steady_clock::now() - began;
    judge.stop();
    EXPECT_NE(verdict.thread, std::this_thread::get_id());
    EXPECT_GE(waited, threshold);
    EXPECT_GT(
      verdict.found->age_nanoseconds,
      static_cast<std::uint64_t>(std::chrono::nanoseconds{threshold}.count()));
    // At most two periods' credit past the threshold, whatever its stall.
    EXPECT_LE(
      verdict.found->age_nanoseconds,
      static_cast<std::uint64_t>(
        std::chrono::nanoseconds{threshold + 2 * period}.count()));
}
} // namespace
