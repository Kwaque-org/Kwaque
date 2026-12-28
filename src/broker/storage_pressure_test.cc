#include "src/admin/admin_server.h"
#include "src/admin/admin_server_test_support.h"
#include "src/base/readiness.h"
#include "src/broker/log_capture_test_support.h"
#include "src/broker/storage_pressure.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/testing/contracts/hand_alarm.h"
#include "src/runtime/time.h"
#include "src/storage/local_append.h"
#include "src/storage/segment_lifecycle.h"

#include <seastar/core/smp.hh>
#include <seastar/core/thread.hh>

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <exception>
#include <utility>
#include <vector>

namespace {

using kwaque::readiness_bit;
using kwaque::readiness_devices;
using kwaque::readiness_reason;
using kwaque::readiness_reasons;
using kwaque::broker::readiness_hook;
using kwaque::broker::storage_pressure;
using kwaque::runtime::monotonic_duration;
using kwaque::runtime::monotonic_time;
using kwaque::storage::local_retention_pressure;
using kwaque::storage::sealed_places_pressure;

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

local_retention_pressure refusal() {
    return local_retention_pressure{.retained = 4, .limit = 4};
}
local_retention_pressure cleared() {
    return local_retention_pressure{.cleared = true};
}

// A refusal holds the WAL ceiling for the shard's WAL device once, however
// many follow; the end of the pressure releases it, and the episode ends
// 10 s later with no refusal since, never sooner.
TEST(StoragePressureTest, AnEpisodeEndsTenSecondsAfterThePressureClears) {
    pressure_now = monotonic_time{second};
    test_deadlines deadlines{256};
    std::vector<told> heard;
    readiness_hook readiness = [&heard](
                                 readiness_reason reason,
                                 bool held,
                                 readiness_devices devices) noexcept {
        heard.push_back({reason, held, devices});
    };
    const kwaque::broker::testing::log_capture logged;
    storage_pressure pressure{
      &readiness, kwaque::runtime::deadlines_handle{deadlines}, 3, 0b100};
    pressure.ceiling(refusal(), std::nullopt);
    pressure.ceiling(refusal(), std::nullopt);
    ASSERT_EQ(heard.size(), 1U);
    EXPECT_EQ(heard[0].reason, readiness_reason::wal_ceiling);
    EXPECT_TRUE(heard[0].held);
    EXPECT_EQ(heard[0].devices, 0b100);
    EXPECT_EQ(logged.count("storage wal ceiling shard=3 "), 1U);

    kwaque::runtime::testing::pass_until(deadlines, pressure_now, 2 * second);
    pressure.ceiling(cleared(), std::nullopt);
    ASSERT_EQ(heard.size(), 2U);
    EXPECT_FALSE(heard[1].held);
    // A second end of the same pressure tells nothing.
    pressure.ceiling(cleared(), std::nullopt);
    EXPECT_EQ(heard.size(), 2U);
    kwaque::runtime::testing::pass_until(
      deadlines, pressure_now, 12 * second - 1);
    ASSERT_TRUE(pressure.open());
    // A refusal inside the quiet continues the episode with no new line.
    pressure.ceiling(refusal(), std::nullopt);
    EXPECT_EQ(logged.count("storage wal ceiling shard=3 "), 1U);
    EXPECT_EQ(heard.size(), 3U);
    kwaque::runtime::testing::pass_until(deadlines, pressure_now, 13 * second);
    pressure.ceiling(cleared(), std::nullopt);
    kwaque::runtime::testing::pass_until(
      deadlines, pressure_now, 23 * second - 1);
    EXPECT_TRUE(pressure.open());
    kwaque::runtime::testing::pass_until(
      deadlines, pressure_now, 23 * second + tick);
    ASSERT_FALSE(pressure.open());
    // From the first refusal at 1 s to the last clear at 13 s.
    EXPECT_EQ(
      logged.count(
        "storage wal ceiling ended shard=3 length_ms=12000 refusals=3 "
        "clears=2 by=quiet"),
      1U);
    // The next refusal is a new episode.
    pressure.ceiling(refusal(), std::nullopt);
    EXPECT_EQ(logged.count("storage wal ceiling shard=3 "), 2U);
    pressure.stop();
    EXPECT_FALSE(pressure.open());
    EXPECT_EQ(deadlines.size(), 0U);
}

// A refusal after a clear holds the ceiling again: an episode the stop ends
// then lasts until the stop, not until the earlier clear.
TEST(StoragePressureTest, ARefusalAfterAClearKeepsTheEpisodeOpenToItsEnd) {
    pressure_now = monotonic_time{second};
    test_deadlines deadlines{256};
    readiness_hook readiness =
      [](readiness_reason, bool, readiness_devices) noexcept {};
    const kwaque::broker::testing::log_capture logged;
    storage_pressure pressure{
      &readiness, kwaque::runtime::deadlines_handle{deadlines}, 0, 0b1};
    pressure.ceiling(refusal(), std::nullopt);
    kwaque::runtime::testing::pass_until(deadlines, pressure_now, 2 * second);
    pressure.ceiling(cleared(), std::nullopt);
    ASSERT_TRUE(pressure.open());
    EXPECT_EQ(pressure.open()->cleared, monotonic_time{2 * second});
    kwaque::runtime::testing::pass_until(deadlines, pressure_now, 3 * second);
    pressure.ceiling(refusal(), std::nullopt);
    EXPECT_FALSE(pressure.open()->cleared);
    kwaque::runtime::testing::pass_until(deadlines, pressure_now, 20 * second);
    EXPECT_TRUE(pressure.open());
    pressure.stop();
    // From the first refusal at 1 s to the stop at 20 s.
    EXPECT_EQ(
      logged.count(
        "storage wal ceiling ended shard=0 length_ms=19000 refusals=2 "
        "clears=1 by=stop"),
      1U);
}

// Seals waiting for places are logged once raised and once ended, and hold
// no readiness reason.
TEST(StoragePressureTest, PlacesAreToldOnceRaisedAndOnceEnded) {
    pressure_now = monotonic_time{second};
    test_deadlines deadlines{256};
    std::vector<told> heard;
    readiness_hook readiness = [&heard](
                                 readiness_reason reason,
                                 bool held,
                                 readiness_devices devices) noexcept {
        heard.push_back({reason, held, devices});
    };
    const kwaque::broker::testing::log_capture logged;
    storage_pressure pressure{
      &readiness, kwaque::runtime::deadlines_handle{deadlines}, 0, 0b1};
    pressure.places(sealed_places_pressure{.waiting = 3, .places = 8});
    pressure.places(sealed_places_pressure{.waiting = 4, .places = 8});
    pressure.places(sealed_places_pressure{.waiting = 0, .places = 8});
    pressure.places(sealed_places_pressure{.waiting = 0, .places = 8});
    pressure.places(sealed_places_pressure{.waiting = 1, .places = 8});
    EXPECT_EQ(logged.count("storage seals wait for places shard=0 "), 2U);
    EXPECT_EQ(logged.count("no longer wait for places shard=0"), 1U);
    EXPECT_TRUE(heard.empty());
}

// The ceiling held and cleared 100 times a second for 60 s, as one shard's
// sink, through the readiness owner with its 10 s restore delay: readiness
// is withdrawn once and restored once, 10 s after the last clear, and one
// episode is logged with every refusal and clear in it.
TEST(StoragePressureTest, AFlappingCeilingWithdrawsReadinessOnce) {
    using access = kwaque::admin::detail::admin_server_test_access;
    pressure_now = monotonic_time{second};
    test_deadlines deadlines{256};
    const auto endpoint = kwaque::admin::detail::lease_loopback_endpoint();
    kwaque::admin::admin_server server;
    const auto wal = readiness_bit(readiness_reason::wal_ceiling);
    const auto settle = [&server](bool ready, readiness_reasons reasons) {
        for (int attempt = 0; attempt < 1'000; ++attempt) {
            const auto shards = access::readiness_by_shard(server).get();
            if (std::ranges::all_of(shards, [&](const auto& shard) {
                    return shard.first == ready && shard.second == reasons;
                }))
                return true;
            seastar::thread::yield();
        }
        return false;
    };
    std::vector<std::pair<bool, readiness_reasons>> seen;
    std::exception_ptr failure;
    try {
        server
          .start(
            endpoint.address,
            endpoint.port,
            seastar::this_smp_shard_count(),
            kwaque::admin::readiness_restores{
              .deadlines = kwaque::runtime::deadlines_handle{deadlines},
              .delay = monotonic_duration{10 * second}})
          .get();
        server.observe_readiness(
          [&seen](bool ready, readiness_reasons reasons) {
              seen.emplace_back(ready, reasons);
          });
        server.mark_started(std::chrono::seconds{1}).get();
        readiness_hook readiness = [reporter = server.reporter()](
                                     readiness_reason reason,
                                     bool held,
                                     readiness_devices devices) noexcept {
            reporter(reason, held, devices);
        };
        storage_pressure pressure{
          &readiness, kwaque::runtime::deadlines_handle{deadlines}, 0, 0b1};
        // What was told reaches the owner: a statement in flight sends the
        // newest once it is answered.
        const auto heard = [] {
            for (int round = 0; round != 100; ++round)
                seastar::thread::yield();
        };
        constexpr int flaps = 6'000;
        std::uint64_t time = second;
        for (int flap = 0; flap != flaps; ++flap) {
            if (flap != 0) {
                time += 5 * tick;
                kwaque::runtime::testing::pass_until(
                  deadlines, pressure_now, time);
            }
            pressure.ceiling(refusal(), std::nullopt);
            seastar::thread::yield();
            // The delay counts from the last release of a hold that was heard:
            // one that its release overtook was never seen.
            if (flap + 1 == flaps) heard();
            time += 5 * tick;
            kwaque::runtime::testing::pass_until(deadlines, pressure_now, time);
            pressure.ceiling(cleared(), std::nullopt);
            seastar::thread::yield();
        }
        heard();
        const auto last_clear = time;
        EXPECT_TRUE(settle(false, wal));
        ASSERT_TRUE(pressure.open());
        // The one the first refusal began.
        EXPECT_EQ(pressure.open()->began, monotonic_time{second});
        EXPECT_EQ(pressure.open()->refusals, 6'000U);
        EXPECT_EQ(pressure.open()->clears, 6'000U);
        kwaque::runtime::testing::pass_until(
          deadlines, pressure_now, last_clear + 10 * second - 1);
        EXPECT_TRUE(settle(false, wal));
        // The restore and the episode's end are each one deadline, ended
        // within one tick of their time.
        kwaque::runtime::testing::pass_until(
          deadlines, pressure_now, last_clear + 10 * second + tick);
        EXPECT_TRUE(settle(true, 0));
        EXPECT_FALSE(pressure.open());
        const std::vector<std::pair<bool, readiness_reasons>> expected{
          {true, 0},
          {false, wal},
          {true, 0},
        };
        EXPECT_EQ(seen, expected);
        pressure.stop();
    } catch (...) {
        failure = std::current_exception();
    }
    server.stop().get();
    if (failure) std::rethrow_exception(failure);
}

} // namespace
