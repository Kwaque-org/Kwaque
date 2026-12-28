#include "src/base/readiness.h"
#include "src/broker/journal_pressure.h"
#include "src/broker/log_capture_test_support.h"
#include "src/broker/pressure_episodes.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/testing/contracts/hand_alarm.h"
#include "src/runtime/time.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <vector>

namespace {

using kwaque::readiness_devices;
using kwaque::readiness_reason;
using kwaque::broker::journal_pressure;
using kwaque::broker::readiness_hook;
using kwaque::runtime::monotonic_time;

constexpr std::uint64_t second = 1'000'000'000;
constexpr std::uint64_t tick = 1'000'000;

// The time the shard's deadlines read, and an alarm the test rings as that
// time passes.
monotonic_time pressure_now{second};
struct pressure_clock final {
    [[nodiscard]] static monotonic_time now() noexcept { return pressure_now; }
};
using test_deadlines = kwaque::runtime::
  basic_deadlines<kwaque::runtime::testing::hand_alarm, pressure_clock>;

struct told final {
    readiness_reason reason;
    bool held;
    readiness_devices devices;
};

// Before the deadlines read it.
struct first_second {
    first_second() { pressure_now = monotonic_time{second}; }
};
class JournalPressureTest
  : first_second
  , public testing::Test {
protected:
    void until(std::uint64_t at) {
        kwaque::runtime::testing::pass_until(deadlines, pressure_now, at);
    }
    test_deadlines deadlines{256};
    std::vector<told> heard;
    readiness_hook readiness = [this](
                                 readiness_reason reason,
                                 bool held,
                                 readiness_devices devices) noexcept {
        heard.push_back({reason, held, devices});
    };
    const kwaque::broker::testing::log_capture logged;
    std::string holding = " oldest_file_held_by=\"vnode 7\"";
    journal_pressure pressure{
      &readiness,
      kwaque::runtime::deadlines_handle{deadlines},
      3,
      0b10,
      [this] { return holding; }};
};

// A wait for a file that is just being zeroed is nobody's business, however
// often there is one.
TEST_F(JournalPressureTest, AWaitShorterThanASecondIsNotTold) {
    for (std::uint64_t i = 1; i != 20; ++i) {
        pressure.held_back(true);
        until((i + 1) * second - tick);
        pressure.held_back(false);
        until((i + 1) * second);
    }
    EXPECT_TRUE(heard.empty());
    EXPECT_FALSE(pressure.open());
    EXPECT_EQ(logged.count("metadata journal ceiling"), 0U);
    EXPECT_EQ(deadlines.size(), 0U);
}

// One that lasts withdraws readiness for the control device until nothing
// waits, with a line for its start and one for its end, ten seconds later.
TEST_F(JournalPressureTest, AWaitThatLastsIsOneEpisode) {
    pressure.held_back(true);
    until(2 * second - tick);
    EXPECT_TRUE(heard.empty());
    until(2 * second + tick);
    ASSERT_EQ(heard.size(), 1U);
    EXPECT_EQ(heard[0].reason, readiness_reason::journal_ceiling);
    EXPECT_TRUE(heard[0].held);
    EXPECT_EQ(heard[0].devices, 0b10);
    EXPECT_EQ(
      logged.count(
        "metadata journal ceiling shard=3 oldest_file_held_by=\"vnode 7\": "),
      1U);
    until(5 * second);
    pressure.held_back(false);
    ASSERT_EQ(heard.size(), 2U);
    EXPECT_FALSE(heard[1].held);
    // It comes again inside the quiet: the same episode.
    pressure.held_back(true);
    until(8 * second);
    pressure.held_back(false);
    ASSERT_EQ(heard.size(), 4U);
    EXPECT_EQ(logged.count("metadata journal ceiling shard=3 "), 1U);
    until(18 * second - tick);
    EXPECT_TRUE(pressure.open());
    until(18 * second + tick);
    EXPECT_FALSE(pressure.open());
    EXPECT_EQ(logged.count("metadata journal ceiling ended shard=3"), 1U);
    EXPECT_EQ(logged.count("waits=2 clears=2 by=quiet"), 1U);
    EXPECT_EQ(deadlines.size(), 0U);
}

// The stop ends whatever is open and leaves nothing on the wheel.
TEST_F(JournalPressureTest, TheStopEndsIt) {
    pressure.held_back(true);
    until(3 * second);
    EXPECT_TRUE(pressure.open());
    pressure.held_back(false);
    pressure.held_back(true);
    pressure.stop();
    EXPECT_FALSE(pressure.open());
    EXPECT_EQ(logged.count("by=stop"), 1U);
    EXPECT_EQ(deadlines.size(), 0U);
    const auto before = heard.size();
    pressure.held_back(true);
    until(30 * second);
    EXPECT_EQ(heard.size(), before);
}

} // namespace
