#include "src/base/error.h"
#include "src/runtime/file_flight.h"
#include "src/runtime/operation_statistics.h"
#include "src/runtime/stall_watch.h"
#include "src/runtime/time.h"

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <optional>
#include <string>
#include <utility>

namespace {
using namespace kwaque::runtime;

// The clock the flights read, set by each case.
std::uint64_t ticks = 0;
monotonic_time tick() noexcept { return monotonic_time{ticks}; }

// Operations are kept in the order they started: the stamp holds the oldest
// one's start, written only when the oldest changes.
TEST(FileFlightTest, TheOldestOperationInFlightIsTold) {
    file_flight_stamp stamp;
    stamp.start.store(7);
    file_flight flight{{tick, &stamp}};
    EXPECT_EQ(stamp.start.load(), no_file_operation_in_flight);
    ticks = 100;
    std::optional<file_flight::entry> first{std::in_place, &flight};
    EXPECT_EQ(stamp.start.load(), 100U);
    ticks = 200;
    std::optional<file_flight::entry> second{std::in_place, &flight};
    ticks = 300;
    std::optional<file_flight::entry> third{std::in_place, &flight};
    EXPECT_EQ(stamp.start.load(), 100U);
    stamp.start.store(1);
    second.reset();
    EXPECT_EQ(stamp.start.load(), 1U);
    first.reset();
    EXPECT_EQ(stamp.start.load(), 300U);
    third.reset();
    EXPECT_EQ(stamp.start.load(), no_file_operation_in_flight);
}

TEST(FileFlightTest, AMovedTokenKeepsItsPlace) {
    file_flight_stamp stamp;
    file_flight flight{{tick, &stamp}};
    operation_statistics statistics;
    ticks = 10;
    std::optional<file_operation> first{std::in_place, statistics, &flight};
    ticks = 20;
    std::optional<file_operation> second{std::in_place, statistics, &flight};
    {
        file_operation moved{std::move(*first)};
        first.reset();
        EXPECT_EQ(stamp.start.load(), 10U);
        EXPECT_EQ(statistics.snapshot().active, 2U);
        file_operation again{std::move(moved)};
        EXPECT_EQ(stamp.start.load(), 10U);
    }
    EXPECT_EQ(stamp.start.load(), 20U);
    {
        file_operation last{std::move(*second)};
        second.reset();
        EXPECT_EQ(stamp.start.load(), 20U);
    }
    EXPECT_EQ(stamp.start.load(), no_file_operation_in_flight);
    EXPECT_EQ(statistics.snapshot().active, 0U);
    EXPECT_EQ(statistics.snapshot().completed, 2U);
    // With no order to be in, an operation is only counted.
    {
        const file_operation plain{statistics, nullptr};
    }
    EXPECT_EQ(statistics.snapshot().completed, 3U);
}

// Only what the device completed moves its progress: an operation that is
// refused or fails leaves it.
TEST(FileFlightTest, ACompletedRequestIsItsDevicesProgress) {
    file_flight_stamp stamp;
    operation_statistics statistics;
    {
        file_flight flight{{tick, &stamp}};
        {
            file_operation written{statistics, &flight};
            written.progressed();
            file_operation moved{std::move(written)};
            moved.progressed();
            EXPECT_EQ(stamp.progress.load(), 2U);
        }
        {
            const file_operation refused{statistics, &flight};
        }
        EXPECT_EQ(stamp.progress.load(), 2U);
    }
    // With no stamp, or no flight, it is told to nobody.
    file_flight unwatched{{tick, nullptr}};
    file_operation alone{statistics, &unwatched};
    alone.progressed();
    file_operation read{statistics, nullptr};
    read.progressed();
    EXPECT_EQ(stamp.progress.load(), 2U);
}

TEST(FileFlightTest, DevicesAreKeptApartByTheirRoots) {
    // The stamps outlive the flights, which store to them as they end.
    file_flight_stamp a;
    file_flight_stamp ab;
    file_flights flights;
    ASSERT_TRUE(flights.watch("/data/a", {tick, &a}).has_value());
    ASSERT_TRUE(flights.watch("/data/ab", {tick, &ab}).has_value());
    const auto twice = flights.watch("/data/a", {tick, nullptr});
    ASSERT_FALSE(twice.has_value());
    EXPECT_EQ(twice.error().code(), kwaque::errc::already_exists);
    EXPECT_FALSE(flights.watch("/data/a/inner", {tick, nullptr}).has_value());
    EXPECT_FALSE(flights.watch("/data", {tick, nullptr}).has_value());
    EXPECT_FALSE(flights.watch("/data/c", {nullptr, nullptr}).has_value());
    EXPECT_FALSE(flights.watch("/data/c/", {tick, nullptr}).has_value());
    EXPECT_NE(flights.under("/data/a/shards/0/x").get(), nullptr);
    EXPECT_NE(flights.under("/data/a").get(), nullptr);
    EXPECT_NE(
      flights.under("/data/a/x").get(), flights.under("/data/ab/x").get());
    EXPECT_EQ(flights.under("/data/abc/x").get(), nullptr);
    EXPECT_EQ(flights.under("/other").get(), nullptr);
    ticks = 5;
    {
        const file_flight::entry on_a{flights.under("/data/a/x").get()};
        EXPECT_EQ(a.start.load(), 5U);
        EXPECT_EQ(ab.start.load(), no_file_operation_in_flight);
    }
    EXPECT_EQ(a.start.load(), no_file_operation_in_flight);
    // No more devices than the runtime schedules apart.
    file_flights full;
    for (char name = 'a'; name != 'a' + 8; ++name)
        ASSERT_TRUE(
          full.watch(std::string{"/d/"} + name, {tick, nullptr}).has_value());
    const auto ninth = full.watch("/d/z", {tick, nullptr});
    ASSERT_FALSE(ninth.has_value());
    EXPECT_EQ(ninth.error().code(), kwaque::errc::resource_exhausted);
}

constexpr std::uint64_t second = 1'000'000'000;

// The reading of stamps watched a second at a time that finds an operation.
std::optional<stalled_operation>
watched(stall_reading& reading, std::uint64_t from, std::uint64_t to) {
    for (auto at = from; at <= to; ++at)
        if (const auto found = reading.read(at * second)) return found;
    return std::nullopt;
}

// Every shard's stamps are read, and the one held longest is told.
TEST(StallReadingTest, TheOperationHeldLongestIsFound) {
    stall_stamps stamps{3};
    EXPECT_EQ(stamps.shards(), 3U);
    EXPECT_EQ(stamps.at(3, 0), nullptr);
    EXPECT_EQ(stamps.at(0, stall_stamps::devices), nullptr);
    stall_reading reading{stamps, 20 * second, second, 0};
    stamps.at(1, 2)->start.store(second);
    EXPECT_FALSE(watched(reading, 1, 10).has_value());
    stamps.at(2, 7)->start.store(second / 2);
    EXPECT_FALSE(watched(reading, 11, 21).has_value());
    EXPECT_EQ(
      reading.read(22 * second), (stalled_operation{1, 2, 21 * second}));
    EXPECT_FALSE((stamps.at(1, 2)->start.store(no_file_operation_in_flight),
                  reading.read(23 * second))
                   .has_value());
    // A flight writes its stamp, and clears it when it has none left.
    {
        file_flight flight{{tick, stamps.at(0, 0)}};
        ticks = 100;
        const file_flight::entry held{&flight};
        EXPECT_EQ(stamps.at(0, 0)->start.load(), 100U);
    }
    EXPECT_EQ(stamps.at(0, 0)->start.load(), no_file_operation_in_flight);
}

// Each reading publishes each device's longest watched time across the
// shards, which every shard's placement reads by its own threshold: a
// completion on the device starts its shard's count again, and a device set
// aside is published as watched for nothing.
TEST(StallReadingTest, EachDevicesLongestWatchedTimeIsPublished) {
    stall_stamps stamps{3};
    stall_reading reading{stamps, 20 * second, second, 0};
    stamps.at(1, 2)->start.store(0);
    stamps.at(2, 2)->start.store(second / 2);
    stamps.at(0, 5)->start.store(0);
    for (std::uint64_t at = 1; at <= 4; ++at)
        EXPECT_FALSE(reading.read(at * second).has_value());
    EXPECT_EQ(stamps.watched(2), 4 * second);
    EXPECT_EQ(stamps.watched(5), 4 * second);
    EXPECT_EQ(stamps.watched(0), 0U);
    EXPECT_EQ(stamps.watched(stall_stamps::devices), 0U);
    stamps.at(1, 2)->progress.store(1);
    stamps.set_aside(5);
    EXPECT_FALSE(reading.read(5 * second).has_value());
    EXPECT_EQ(stamps.watched(2), 4 * second + second / 2);
    EXPECT_EQ(stamps.watched(5), 0U);
}

// An operation watched on schedule past the threshold ends the judging.
TEST(StallReadingTest, AnOperationWatchedOnSchedulePastTheThresholdIsFound) {
    stall_stamps stamps{2};
    stall_reading reading{stamps, 20 * second, second, 0};
    stamps.at(1, 3)->start.store(second / 2);
    for (std::uint64_t at = 1; at <= 20; ++at)
        EXPECT_FALSE(reading.read(at * second).has_value()) << at;
    const auto found = reading.read(21 * second);
    ASSERT_TRUE(found.has_value());
    EXPECT_EQ(*found, (stalled_operation{1, 3, 20 * second + second / 2}));
}

// An operation found 20.5 s old after a 35 s gap in the readings was not
// watched for it: it is credited two periods, and ended once watched past the
// threshold. A judge that reads ages once ends it at once.
TEST(StallReadingTest, AGapInTheReadingsIsCreditedTwoPeriodsAtMost) {
    stall_stamps stamps{1};
    stall_reading reading{stamps, 20 * second, second, 0};
    stamps.at(0, 0)->start.store(14 * second + second / 2);
    EXPECT_FALSE(reading.read(35 * second).has_value());
    for (std::uint64_t at = 36; at <= 53; ++at)
        EXPECT_FALSE(reading.read(at * second).has_value()) << at;
    EXPECT_EQ(
      reading.read(54 * second), (stalled_operation{0, 0, 21 * second}));
}

// A process stopped past the threshold with an operation in flight is not
// ended as it resumes.
TEST(StallReadingTest, AStoppedProcessIsNotEndedAsItResumes) {
    stall_stamps stamps{1};
    stall_reading reading{stamps, 20 * second, second, 0};
    stamps.at(0, 2)->start.store(0);
    for (std::uint64_t at = 1; at <= 5; ++at)
        EXPECT_FALSE(reading.read(at * second).has_value());
    EXPECT_FALSE(reading.read(65 * second).has_value());
    for (std::uint64_t at = 66; at <= 78; ++at)
        EXPECT_FALSE(reading.read(at * second).has_value()) << at;
    EXPECT_EQ(
      reading.read(79 * second), (stalled_operation{0, 2, 21 * second}));
}

// The next oldest operation of a slot started after the one before it: it is
// credited no more than that one was, nor more than its own age.
TEST(StallReadingTest, ANewOldestOperationIsCreditedNoMoreThanItsOwnAge) {
    stall_stamps stamps{1};
    stall_reading reading{stamps, 20 * second, second, 0};
    stamps.at(0, 1)->start.store(0);
    for (std::uint64_t at = 1; at <= 15; ++at)
        EXPECT_FALSE(reading.read(at * second).has_value());
    // The first completes; one started at 12 s is now the oldest, 4 s old.
    stamps.at(0, 1)->start.store(12 * second);
    EXPECT_FALSE(reading.read(16 * second).has_value());
    for (std::uint64_t at = 17; at <= 32; ++at)
        EXPECT_FALSE(reading.read(at * second).has_value()) << at;
    EXPECT_EQ(
      reading.read(33 * second), (stalled_operation{0, 1, 21 * second}));
    // Nothing in flight clears the slot.
    stamps.at(0, 1)->start.store(no_file_operation_in_flight);
    EXPECT_FALSE(reading.read(34 * second).has_value());
    stamps.at(0, 1)->start.store(0);
    EXPECT_FALSE(reading.read(35 * second).has_value());
}

// An operation that becomes its slot's oldest across a pause is credited no
// more than its age at the previous reading plus two periods, though the one
// before it was watched for nearly the threshold.
TEST(StallReadingTest, ANewOldestOperationAfterAPauseIsCreditedWhatWasWatched) {
    stall_stamps stamps{1};
    stall_reading reading{stamps, 20 * second, second, 0};
    stamps.at(0, 0)->start.store(0);
    for (std::uint64_t at = 1; at <= 19; ++at)
        EXPECT_FALSE(reading.read(at * second).has_value());
    // The first completes; one that began at 18.6 s is the oldest when the
    // process resumes from a pause, read at 60 s.
    stamps.at(0, 0)->start.store(18 * second + 6 * second / 10);
    EXPECT_FALSE(reading.read(60 * second).has_value());
    // 0.4 s at the previous reading and two periods' credit, then watched.
    for (std::uint64_t at = 61; at <= 77; ++at)
        EXPECT_FALSE(reading.read(at * second).has_value()) << at;
    EXPECT_EQ(
      reading.read(78 * second),
      (stalled_operation{0, 0, 20 * second + 4 * second / 10}));
}

// The process's own end, held in its write, is read with the shards' stamps.
TEST(StallReadingTest, AnEndHeldInItsWriteIsFound) {
    stall_stamps stamps{1};
    stall_reading reading{stamps, 20 * second, second, 0};
    EXPECT_EQ(stamps.ending().load(), no_file_operation_in_flight);
    stamps.ending().store(0);
    for (std::uint64_t at = 1; at <= 20; ++at)
        EXPECT_FALSE(reading.read(at * second).has_value()) << at;
    EXPECT_EQ(
      reading.read(21 * second),
      (stalled_operation{0, 0, 21 * second, std::uint64_t{0}}));
}

// The end is told before any operation, however much longer that was held:
// nothing but the end it holds up would end the process for either.
TEST(StallReadingTest, AnEndHeldIsToldBeforeAnOperation) {
    stall_stamps stamps{1};
    stall_reading reading{stamps, 20 * second, second, 0};
    stamps.at(0, 0)->start.store(0);
    EXPECT_TRUE(watched(reading, 1, 21).has_value());
    stamps.ending().store(21 * second);
    for (std::uint64_t at = 22; at <= 41; ++at) {
        const auto found = reading.read(at * second);
        ASSERT_TRUE(found.has_value());
        EXPECT_FALSE(found->ending.has_value()) << at;
    }
    EXPECT_EQ(
      reading.read(42 * second),
      (stalled_operation{0, 0, 21 * second, 21 * second}));
    // Another that takes the stamp is watched from its own time on.
    stamps.ending().store(42 * second);
    EXPECT_FALSE(reading.read(43 * second)->ending.has_value());
}

// A saturated device completes something for each shard that waits on it, so
// an operation that waits its turn for a minute ends nothing; a stuck command
// stops what waits on it, and once nothing more completes the operation is
// ended, watched for the threshold from the last completion on.
TEST(StallReadingTest, OnlyADeviceThatCompletesNothingHoldsAnOperation) {
    stall_stamps stamps{2};
    stall_reading reading{stamps, 20 * second, second, 0};
    auto& busy = *stamps.at(0, 0);
    busy.start.store(0);
    for (std::uint64_t at = 1; at <= 60; ++at) {
        // A request each 19 s, less often than it is read.
        if (at % 19 == 0) busy.progress.store(busy.progress.load() + 1);
        EXPECT_FALSE(reading.read(at * second).has_value()) << at;
    }
    // The last completion was at 57 s.
    EXPECT_FALSE(watched(reading, 61, 77).has_value());
    EXPECT_EQ(
      reading.read(78 * second), (stalled_operation{0, 0, 21 * second}));
}

// The progress is the shard's own on that device: what another shard, or
// another device of the same shard, completes says nothing of it.
TEST(StallReadingTest, AnothersProgressHidesNothing) {
    stall_stamps stamps{2};
    stall_reading reading{stamps, 20 * second, second, 0};
    stamps.at(0, 0)->start.store(0);
    for (std::uint64_t at = 1; at <= 20; ++at) {
        stamps.at(1, 0)->progress.store(at);
        stamps.at(0, 1)->progress.store(at);
        EXPECT_FALSE(reading.read(at * second).has_value()) << at;
    }
    EXPECT_EQ(
      reading.read(21 * second), (stalled_operation{0, 0, 21 * second}));
}

// The process goes on without a device set aside, whatever it still holds.
TEST(StallReadingTest, ADeviceSetAsideIsNotRead) {
    stall_stamps stamps{2};
    stall_reading reading{stamps, 20 * second, second, 0};
    stamps.at(0, 1)->start.store(0);
    stamps.at(1, 1)->start.store(0);
    stamps.at(1, 2)->start.store(5 * second);
    EXPECT_FALSE(watched(reading, 1, 19).has_value());
    EXPECT_FALSE(stamps.aside(1));
    stamps.set_aside(1);
    EXPECT_TRUE(stamps.aside(1));
    EXPECT_FALSE(watched(reading, 20, 25).has_value());
    EXPECT_EQ(
      reading.read(26 * second), (stalled_operation{1, 2, 21 * second}));
}
} // namespace
