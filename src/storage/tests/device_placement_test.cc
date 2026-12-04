#include "src/base/error.h"
#include "src/base/units.h"
#include "src/runtime/alarm.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/file.h"
#include "src/runtime/file_error.h"
#include "src/runtime/testing/contracts/hand_alarm.h"
#include "src/runtime/time.h"
#include "src/storage/device_placement.h"
#include "src/storage/local_metadata.h"
#include "src/storage/local_store_config.h"
#include "src/storage/local_types.h"
#include "src/storage/space_sampler.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

namespace kwaque::storage {
namespace {
using runtime::file_failure_detail;
using runtime::monotonic_time;

template<typename Id>
Id id(std::uint8_t value) {
    std::array<std::uint8_t, 16> bytes{};
    bytes.fill(value);
    return Id::make(bytes).value();
}
device_store_id device(std::uint8_t value) {
    return id<device_store_id>(value);
}
// A file failure with `detail`, of the code a backend gives it.
runtime::operation_error failed_with(file_failure_detail detail) {
    return runtime::make_file_error(runtime::file_failure_code(detail), detail);
}
local_device_spec spec(
  const char* path,
  std::uint8_t named,
  local_device_role role,
  std::uint64_t filesystem) {
    return {
      runtime::file_path::make(path).value(),
      local_store_context::make(
        id<model::cluster_id>(1),
        id<model::broker_id>(2),
        device(named),
        local_store_shard)
        .value(),
      {1, storage_alignment::make(byte_count{4096}).value(), 2, role},
      {filesystem, named}};
}
// A control device and three data devices, each on a filesystem of its own.
std::vector<local_device_spec> three() {
    return {
      spec("/c", 9, local_device_role::wal_control, 90),
      spec("/b", 2, local_device_role::data, 20),
      spec("/a", 1, local_device_role::data, 10),
      spec("/d", 3, local_device_role::data, 30)};
}
// Late enough that a threshold can be taken off it. Every time below is
// made with checked arithmetic: one that wrapped would read as a start far
// after the reading, which is no age at all.
constexpr monotonic_time at{10'000'000'000};
monotonic_time after(monotonic_time from, std::uint64_t nanoseconds) {
    return from.checked_add(runtime::monotonic_duration{nanoseconds}).value();
}
monotonic_time before(monotonic_time from, std::uint64_t nanoseconds) {
    return from.checked_sub(runtime::monotonic_duration{nanoseconds}).value();
}
// A sample as the sampler takes it: the shard is asked what it owes, then
// handed its shares.
void hand(
  device_table& table,
  byte_count share,
  monotonic_time now = at,
  bool inodes_short = false) {
    std::array<device_pool_share, device_table::maximum_devices> shares{};
    for (auto& pool : shares)
        pool = {true, false, share, inodes_short};
    table.await_shares();
    table.sampled(shares, now);
}

// The device with the fewest of the shard's writable segments is chosen,
// and after any run of creations the counts differ by at most one.
TEST(DevicePlacementTest, FewestWritableFirstKeepsCountsWithinOne) {
    const auto devices = three();
    auto table = device_table::make(devices, {}).value();
    ASSERT_EQ(table->size(), 3U);
    ASSERT_EQ(table->pools(), 3U);
    hand(*table, byte_count{1_GiB});
    for (unsigned placed = 0; placed != 20; ++placed) {
        const auto chosen = table->choose(byte_count{1_MiB}, at);
        ASSERT_TRUE(chosen.has_value());
        table->placed(*chosen, byte_count{1_MiB});
        std::array<std::uint32_t, 3> counts{
          table->writable(device(1)),
          table->writable(device(2)),
          table->writable(device(3))};
        const auto [least, most] = std::minmax_element(
          counts.begin(), counts.end());
        EXPECT_LE(*most, *least + 1);
        EXPECT_EQ(counts[0] + counts[1] + counts[2], placed + 1U);
    }
}

// The count comes before the share: a device with more room and one writable
// segment is not chosen over one with less room and none.
TEST(DevicePlacementTest, FewerWritableComesBeforeTheLargerShare) {
    const auto devices = three();
    auto table = device_table::make(devices, {}).value();
    std::array<device_pool_share, device_table::maximum_devices> shares{};
    shares[0] = {true, false, byte_count{8_GiB}};
    shares[1] = {true, false, byte_count{2_GiB}};
    shares[2] = {true, false, byte_count{1_GiB}};
    table->sampled(shares, at);
    // While the counts are equal the device with the most room is chosen.
    const auto roomiest = table->choose(byte_count{1_MiB}, at);
    ASSERT_TRUE(roomiest.has_value());
    for (const auto other : {std::uint8_t{1}, std::uint8_t{2}, std::uint8_t{3}})
        EXPECT_GE(
          table->share(*roomiest).value(), table->share(device(other)).value());
    table->placed(*roomiest, byte_count{1_MiB});
    // It still has the most room, and one writable segment more.
    const auto next = table->choose(byte_count{1_MiB}, at);
    ASSERT_TRUE(next.has_value());
    EXPECT_NE(*next, *roomiest);
    EXPECT_EQ(table->writable(*next), 0U);
    EXPECT_GT(table->share(*roomiest).value(), table->share(*next).value());
}

// Equal counts: the larger share, then the lower identity. The same table
// chooses the same device.
TEST(DevicePlacementTest, TiesGoToTheLargerShareThenTheLowerIdentity) {
    const auto devices = three();
    auto table = device_table::make(devices, {}).value();
    hand(*table, byte_count{1_GiB});
    EXPECT_EQ(table->choose(byte_count{1_MiB}, at).value(), device(1));
    EXPECT_EQ(table->choose(byte_count{1_MiB}, at).value(), device(1));
    // The first device's pool has less left: the next of equals is taken.
    table->placed(device(1), byte_count{1_MiB});
    table->unplaced(device(1));
    EXPECT_EQ(table->writable(device(1)), 0U);
    EXPECT_EQ(table->choose(byte_count{1_MiB}, at).value(), device(2));
    // A named device is taken when it is eligible, whatever the order.
    EXPECT_EQ(
      table->choose(byte_count{1_MiB}, at, device(3)).value(), device(3));
    const auto unknown = table->choose(byte_count{1_MiB}, at, device(7));
    ASSERT_FALSE(unknown.has_value());
    EXPECT_EQ(unknown.error().code(), errc::wrong_context);
    // The control device holds no data.
    EXPECT_FALSE(table->choose(byte_count{1_MiB}, at, device(9)).has_value());
}

// A device is eligible only while its share covers the segment's whole
// bound, and a placed segment's bound is taken from the share at once.
TEST(DevicePlacementTest, TheShareCoversTheWholeBoundAndIsTakenAtOnce) {
    const auto devices = three();
    auto table = device_table::make(devices, {}).value();
    hand(*table, byte_count{10_MiB});
    table->placed(device(1), byte_count{8_MiB});
    EXPECT_EQ(table->share(device(1)).value(), 2_MiB);
    // Fewest first would be the second device; a bound only the others
    // hold excludes the first.
    EXPECT_EQ(table->choose(byte_count{4_MiB}, at).value(), device(2));
    const auto named = table->choose(byte_count{4_MiB}, at, device(1));
    ASSERT_FALSE(named.has_value());
    EXPECT_EQ(named.error().code(), errc::resource_exhausted);
    const auto none = table->choose(byte_count{11_MiB}, at);
    ASSERT_FALSE(none.has_value());
    EXPECT_EQ(none.error().code(), errc::resource_exhausted);
    // A creation that made nothing gives its bound back.
    table->unplaced(device(1), byte_count{8_MiB});
    EXPECT_EQ(table->share(device(1)).value(), 10_MiB);
    EXPECT_EQ(table->writable(device(1)), 0U);
}

// Devices on one filesystem are one pool: one share, taken from by each.
TEST(DevicePlacementTest, DevicesOnOneFilesystemShareOnePool) {
    const std::vector<local_device_spec> devices{
      spec("/c", 9, local_device_role::all, 10),
      spec("/a", 1, local_device_role::data, 10),
      spec("/b", 2, local_device_role::data, 20)};
    auto table = device_table::make(devices, {}).value();
    ASSERT_EQ(table->size(), 3U);
    ASSERT_EQ(table->pools(), 2U);
    EXPECT_EQ(table->pool(device(1)), table->pool(device(9)));
    EXPECT_NE(table->pool(device(1)), table->pool(device(2)));
    hand(*table, byte_count{10_MiB});
    table->placed(device(1), byte_count{6_MiB});
    EXPECT_EQ(table->share(device(9)).value(), 4_MiB);
    EXPECT_EQ(table->share(device(2)).value(), 10_MiB);
}

// With no room a pool is low and takes no new segment; it returns once its
// share covers the smallest bound it refused since it last had room: a large
// bound refused does not keep it low for a small one. Its going low and its
// return are each told once.
TEST(DevicePlacementTest, ALowPoolReturnsWhenItsSmallestRefusalFits) {
    const std::vector<local_device_spec> devices{
      spec("/c", 9, local_device_role::all, 10)};
    std::vector<device_report> told;
    told.reserve(8);
    auto table
      = device_table::make(devices, {}, [&](const auto& report) noexcept {
            if (told.size() != told.capacity()) told.push_back(report);
        }).value();
    hand(*table, byte_count{2_MiB});
    EXPECT_EQ(table->state(device(9), at), device_state::healthy);
    const auto refused = table->choose(byte_count{8_MiB}, at);
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(refused.error().code(), errc::resource_exhausted);
    // The next sample still has no room for it: the pool is low, and its
    // segments' owner is told once.
    hand(*table, byte_count{4_MiB});
    hand(*table, byte_count{4_MiB});
    EXPECT_EQ(table->state(device(9), at), device_state::low);
    ASSERT_EQ(told.size(), 1U);
    EXPECT_EQ(told[0].state, device_state::low);
    EXPECT_FALSE(told[0].cleared);
    // A small bound is refused while it is low; room for it, though not for
    // the large one, returns the pool.
    EXPECT_FALSE(table->choose(byte_count{1_MiB}, at).has_value());
    hand(*table, byte_count{4_MiB});
    EXPECT_EQ(table->state(device(9), at), device_state::healthy);
    EXPECT_TRUE(table->choose(byte_count{1_MiB}, at).has_value());
    ASSERT_EQ(told.size(), 2U);
    EXPECT_EQ(told[1].state, device_state::low);
    EXPECT_TRUE(told[1].cleared);
    // No room at all is low too, with nothing asked.
    hand(*table, byte_count{});
    EXPECT_EQ(table->state(device(9), at), device_state::low);
    hand(*table, byte_count{1});
    EXPECT_EQ(table->state(device(9), at), device_state::healthy);
    // Free inodes below their floor make a pool low whatever its bytes.
    hand(*table, byte_count{1_GiB}, at, true);
    EXPECT_EQ(table->state(device(9), at), device_state::low);
    EXPECT_FALSE(table->choose(byte_count{1}, at).has_value());
    hand(*table, byte_count{1_GiB});
    EXPECT_EQ(table->state(device(9), at), device_state::healthy);
    EXPECT_EQ(told.size(), 6U);
    // The other order: a small bound refused, then a large one. Room for
    // the small one returns the pool, though the latest refused was large.
    hand(*table, byte_count{512_KiB});
    EXPECT_FALSE(table->choose(byte_count{1_MiB}, at).has_value());
    EXPECT_FALSE(table->choose(byte_count{8_MiB}, at).has_value());
    hand(*table, byte_count{512_KiB});
    EXPECT_EQ(table->state(device(9), at), device_state::low);
    hand(*table, byte_count{4_MiB});
    EXPECT_EQ(table->state(device(9), at), device_state::healthy);
    EXPECT_TRUE(table->choose(byte_count{1_MiB}, at).has_value());
    EXPECT_EQ(told.size(), 8U);
}

// A sample that failed, or is too old, gives no share: the last good
// number is not used.
TEST(DevicePlacementTest, AFailedOrOldSampleGivesNoShare) {
    const std::vector<local_device_spec> devices{
      spec("/c", 9, local_device_role::all, 10)};
    auto table = device_table::make(devices, {}).value();
    // Never sampled.
    EXPECT_EQ(table->state(device(9), at), device_state::stale);
    const auto unsampled = table->choose(byte_count{1}, at);
    ASSERT_FALSE(unsampled.has_value());
    EXPECT_EQ(unsampled.error().code(), errc::unavailable);
    hand(*table, byte_count{1_GiB});
    EXPECT_TRUE(table->choose(byte_count{1_MiB}, at).has_value());
    // Three seconds old is trusted; older is not.
    const auto edge = after(at, 3'000'000'000);
    const auto late = after(edge, 1);
    EXPECT_EQ(table->state(device(9), edge), device_state::healthy);
    EXPECT_EQ(table->state(device(9), late), device_state::stale);
    EXPECT_FALSE(table->choose(byte_count{1_MiB}, late).has_value());
    // A sample that could not be taken.
    hand(*table, byte_count{1_GiB}, late);
    std::array<device_pool_share, device_table::maximum_devices> failed{};
    table->sampled(failed, late);
    EXPECT_EQ(table->state(device(9), late), device_state::stale);
    EXPECT_EQ(table->share(device(9)).value(), 0U);
    hand(*table, byte_count{1_GiB}, late);
    EXPECT_TRUE(table->choose(byte_count{1}, late).has_value());
}

// Between the sampler's question and the shares it hands, a shard keeps
// promising from its last good shares: a creation that fits them is placed,
// not refused, and what it placed is taken from the new shares when they
// arrive, since the answer that sample took off did not count it. What was
// given back meanwhile goes back on them.
TEST(DevicePlacementTest, TheWindowServesTheLastShareAndTakesItsPlacements) {
    const auto devices = three();
    auto table = device_table::make(devices, {}).value();
    hand(*table, byte_count{10_MiB});
    table->await_shares();
    EXPECT_EQ(table->share(device(1)).value(), 10_MiB);
    const auto inside = table->choose(byte_count{6_MiB}, at, device(1));
    ASSERT_TRUE(inside.has_value());
    table->placed(device(1), byte_count{6_MiB});
    table->taken(device(2), byte_count{1_MiB});
    table->given(device(2), byte_count{256_KiB});
    std::array<device_pool_share, device_table::maximum_devices> shares{};
    for (auto& pool : shares)
        pool = {true, false, byte_count{20_MiB}};
    table->sampled(shares, at);
    EXPECT_EQ(table->share(device(1)).value(), 14_MiB);
    EXPECT_EQ(table->share(device(2)).value(), 20_MiB - 768_KiB);
    EXPECT_EQ(table->share(device(3)).value(), 20_MiB);
    // Outside a window nothing is carried to the next sample: one handed
    // with no question asked before it.
    table->placed(device(3), byte_count{2_MiB});
    table->sampled(shares, at);
    EXPECT_EQ(table->share(device(3)).value(), 20_MiB);
    // Placed beyond what a new share holds leaves nothing, not a wrap.
    table->await_shares();
    table->placed(device(1), byte_count{30_MiB});
    table->sampled(shares, at);
    EXPECT_EQ(table->share(device(1)).value(), 0U);
}

// A full device returns only on a sample asked after its refusal, which can
// have been read only after it, showing room and inodes above their floor:
// one asked before the refusal does not return it, whatever it shows. Its
// return is told, as its going full was.
TEST(DevicePlacementTest, AFullDeviceReturnsOnASampleAskedAfterItsRefusal) {
    const auto devices = three();
    std::vector<device_report> told;
    told.reserve(8);
    auto table
      = device_table::make(devices, {}, [&](const auto& report) noexcept {
            if (told.size() != told.capacity()) told.push_back(report);
        }).value();
    hand(*table, byte_count{1_GiB});
    std::array<device_pool_share, device_table::maximum_devices> shares{};
    for (auto& pool : shares)
        pool = {true, false, byte_count{1_GiB}};
    // Asked, then refused for space with bytes free: the sample handed
    // after may have been read before the refusal.
    table->await_shares();
    table->failed(device(1), failed_with(file_failure_detail::no_space));
    table->sampled(shares, at);
    EXPECT_EQ(table->state(device(1), at), device_state::full);
    // A sample asked after the refusal, short of inodes, does not return it.
    for (auto& pool : shares)
        pool.inodes_short = true;
    table->await_shares();
    table->sampled(shares, at);
    EXPECT_EQ(table->state(device(1), at), device_state::full);
    // One with inodes above the floor does, and its return is told.
    for (auto& pool : shares)
        pool.inodes_short = false;
    const auto earlier = told.size();
    table->await_shares();
    table->sampled(shares, at);
    EXPECT_EQ(table->state(device(1), at), device_state::healthy);
    const auto returned = [&](std::size_t from, std::size_t to) {
        return std::count_if(
          told.begin() + static_cast<std::ptrdiff_t>(from),
          told.begin() + static_cast<std::ptrdiff_t>(to),
          [](const device_report& report) {
              return report.device == device(1)
                     && report.state == device_state::full && report.cleared;
          });
    };
    ASSERT_FALSE(told.empty());
    EXPECT_EQ(told.front().state, device_state::full);
    EXPECT_FALSE(told.front().cleared);
    EXPECT_EQ(returned(0, earlier), 0);
    EXPECT_EQ(returned(earlier, told.size()), 1);
}

// The time the shard's deadlines below read, and an alarm a test rings as
// that time passes.
monotonic_time deadlines_now{at};
struct test_clock final {
    [[nodiscard]] static monotonic_time now() noexcept { return deadlines_now; }
};
using test_deadlines
  = runtime::basic_deadlines<runtime::testing::hand_alarm, test_clock>;
// Moves the time to `until`, ringing the alarm at each time it was armed for.
void pass_until(test_deadlines& deadlines, monotonic_time until) {
    for (;;) {
        const auto armed = deadlines.alarm().armed();
        if (!armed || *armed > until) {
            deadlines_now = until;
            return;
        }
        deadlines_now = std::max(deadlines_now, *armed);
        deadlines.alarm().ring();
    }
}

// Given the shard's deadlines, a pool's sample is trusted until it grows too
// old and its devices are told stale when it does, not at the next call into
// the table; a sample that could not be read makes them stale at once. Each
// is told fresh again by the next good sample, once a transition.
TEST(DevicePlacementTest, ThePoolsSinkHearsThemGoStaleAndFresh) {
    deadlines_now = at;
    test_deadlines deadlines{256};
    const std::vector<local_device_spec> devices{
      spec("/c", 9, local_device_role::all, 10),
      spec("/a", 1, local_device_role::data, 10)};
    std::vector<device_report> told;
    told.reserve(16);
    auto table = device_table::make(
                   devices,
                   {},
                   [&](const auto& report) noexcept {
                       if (told.size() != told.capacity())
                           told.push_back(report);
                   },
                   runtime::deadlines_handle{deadlines})
                   .value();
    hand(*table, byte_count{1_GiB}, at);
    EXPECT_EQ(deadlines.size(), 1U);
    // Three seconds old is trusted; the next tick after, it is stale.
    pass_until(deadlines, after(at, 3'000'000'000));
    EXPECT_TRUE(told.empty());
    pass_until(deadlines, after(at, 3'001'000'000));
    EXPECT_EQ(table->state(device(9), deadlines_now), device_state::stale);
    ASSERT_EQ(told.size(), 2U);
    for (const auto& report : told) {
        EXPECT_EQ(report.state, device_state::stale);
        EXPECT_FALSE(report.cleared);
    }
    EXPECT_EQ(deadlines.size(), 0U);
    // Fresh again with the next sample, told once.
    hand(*table, byte_count{1_GiB}, deadlines_now);
    ASSERT_EQ(told.size(), 4U);
    EXPECT_EQ(told[2].state, device_state::stale);
    EXPECT_TRUE(told[2].cleared);
    EXPECT_EQ(table->state(device(1), deadlines_now), device_state::healthy);
    // A sample that could not be read: stale at once, and its entry gone.
    std::array<device_pool_share, device_table::maximum_devices> unread{};
    table->await_shares();
    table->sampled(unread, deadlines_now);
    ASSERT_EQ(told.size(), 6U);
    EXPECT_FALSE(told[4].cleared);
    EXPECT_EQ(deadlines.size(), 0U);
    hand(*table, byte_count{1_GiB}, deadlines_now);
    ASSERT_EQ(told.size(), 8U);
    EXPECT_TRUE(told[6].cleared);
    // A table that goes while its pools' entries wait leaves none behind.
    table.reset();
    EXPECT_EQ(deadlines.size(), 0U);
}

// What a failure does to its device, judged over the whole error: space
// returns; an I/O error, a read-only filesystem, a device that is gone,
// permission refused and an I/O failure of no named cause do not; what is no
// fault of the device (descriptors, a refusal before dispatch, a named
// answer such as not found, or no file failure at all) changes nothing.
TEST(DevicePlacementTest, FailuresAreClassifiedAndToldOnce) {
    const auto verdict = [](const runtime::operation_error& why) {
        return device_verdict_of(why);
    };
    EXPECT_EQ(
      verdict(failed_with(file_failure_detail::no_space)).state,
      device_state::full);
    EXPECT_EQ(
      verdict(failed_with(file_failure_detail::quota)).state,
      device_state::full);
    EXPECT_EQ(
      verdict(failed_with(file_failure_detail::device_io)).cause,
      device_failure::io_error);
    EXPECT_EQ(
      verdict(failed_with(file_failure_detail::read_only)).cause,
      device_failure::read_only);
    EXPECT_EQ(
      verdict(failed_with(file_failure_detail::device_gone)).cause,
      device_failure::gone);
    EXPECT_EQ(
      verdict(failed_with(file_failure_detail::permission)).cause,
      device_failure::permission);
    // No named cause: the code decides.
    EXPECT_EQ(
      verdict(failed_with(file_failure_detail::unknown)).cause,
      device_failure::io_error);
    for (const auto code :
         {errc::not_found,
          errc::already_exists,
          errc::invalid_argument,
          errc::invariant_violation,
          errc::timed_out,
          errc::aborted,
          errc::closed,
          errc::resource_exhausted})
        EXPECT_EQ(
          verdict(runtime::operation_error{code, runtime::operation_kind::file})
            .state,
          device_state::healthy);
    for (const auto detail :
         {file_failure_detail::descriptor_limit,
          file_failure_detail::admission_not_dispatched})
        EXPECT_EQ(verdict(failed_with(detail)).state, device_state::healthy);
    // An I/O failure of no file operation is no file failure.
    EXPECT_EQ(
      verdict(runtime::operation_error{errc::io_failure}).state,
      device_state::healthy);
    // The two questions every owner asks read the same verdict.
    for (std::uint8_t detail = 0;
         detail <= static_cast<std::uint8_t>(file_failure_detail::device_gone);
         ++detail) {
        const auto why = failed_with(static_cast<file_failure_detail>(detail));
        EXPECT_EQ(
          fails_device(why), verdict(why).state == device_state::failed);
        EXPECT_EQ(refuses_space(why), verdict(why).state == device_state::full);
        EXPECT_FALSE(fails_device(why) && refuses_space(why));
    }
    const auto devices = three();
    std::vector<device_report> told;
    told.reserve(16);
    auto table
      = device_table::make(devices, {}, [&](const auto& report) noexcept {
            if (told.size() != told.capacity()) told.push_back(report);
        }).value();
    hand(*table, byte_count{1_GiB});
    // Full: no new segment until a sample shows room.
    table->failed(device(1), failed_with(file_failure_detail::no_space));
    table->failed(device(1), failed_with(file_failure_detail::no_space));
    EXPECT_EQ(table->state(device(1), at), device_state::full);
    EXPECT_EQ(table->choose(byte_count{1_MiB}, at).value(), device(2));
    hand(*table, byte_count{1_GiB});
    EXPECT_EQ(table->state(device(1), at), device_state::healthy);
    // No fault of the device.
    table->failed(
      device(2), failed_with(file_failure_detail::descriptor_limit));
    table->failed(
      device(2),
      runtime::operation_error{errc::not_found, runtime::operation_kind::file});
    EXPECT_EQ(table->state(device(2), at), device_state::healthy);
    // Failed lasts, with its first cause: permission refused, then an I/O
    // error and a device gone change nothing more.
    table->failed(device(2), failed_with(file_failure_detail::permission));
    table->failed(device(2), failed_with(file_failure_detail::device_io));
    table->failed(device(2), failed_with(file_failure_detail::device_gone));
    hand(*table, byte_count{1_GiB});
    EXPECT_EQ(table->state(device(2), at), device_state::failed);
    EXPECT_EQ(table->cause(device(2)), device_failure::permission);
    const auto named = table->choose(byte_count{1_MiB}, at, device(2));
    ASSERT_FALSE(named.has_value());
    EXPECT_EQ(named.error().code(), errc::unavailable);
    // A filesystem that turned read-only fails its devices.
    std::array<device_pool_share, device_table::maximum_devices> shares{};
    for (auto& pool : shares)
        pool = {true, false, byte_count{1_GiB}};
    shares[*table->pool(device(3))].read_only = true;
    table->sampled(shares, at);
    EXPECT_EQ(table->state(device(3), at), device_state::failed);
    EXPECT_EQ(table->cause(device(3)), device_failure::read_only);
    EXPECT_EQ(table->choose(byte_count{1_MiB}, at).value(), device(1));
    ASSERT_EQ(told.size(), 4U);
    EXPECT_EQ(told[0].device, device(1));
    EXPECT_EQ(told[0].state, device_state::full);
    EXPECT_FALSE(told[0].cleared);
    EXPECT_EQ(told[1].device, device(1));
    EXPECT_EQ(told[1].state, device_state::full);
    EXPECT_TRUE(told[1].cleared);
    EXPECT_EQ(told[2].device, device(2));
    EXPECT_EQ(told[2].cause, device_failure::permission);
    EXPECT_EQ(told[3].device, device(3));
    EXPECT_EQ(told[3].cause, device_failure::read_only);
}

// A device whose oldest operation has been in flight past the first
// threshold is stalled, reported with the age, and returns when that
// operation has ended.
TEST(DevicePlacementTest, AnOldOperationStallsItsDeviceUntilItEnds) {
    const auto devices = three();
    std::vector<device_report> told;
    told.reserve(8);
    auto table
      = device_table::make(devices, {}, [&](const auto& report) noexcept {
            if (told.size() != told.capacity()) told.push_back(report);
        }).value();
    hand(*table, byte_count{1_GiB});
    // In flight for exactly the threshold is not past it.
    const auto began = before(at, 5'000'000'000);
    table->aged(device(1), began, at);
    EXPECT_EQ(table->state(device(1), at), device_state::healthy);
    EXPECT_TRUE(told.empty());
    const auto later = after(at, 1);
    table->aged(device(1), began, later);
    table->aged(device(1), began, later);
    EXPECT_EQ(table->state(device(1), later), device_state::stalled);
    ASSERT_EQ(told.size(), 1U);
    EXPECT_EQ(told[0].device, device(1));
    EXPECT_EQ(told[0].state, device_state::stalled);
    EXPECT_EQ(told[0].age_nanoseconds, 5'000'000'001U);
    EXPECT_EQ(table->choose(byte_count{1_MiB}, later).value(), device(2));
    table->aged(device(1), std::nullopt, later);
    EXPECT_EQ(table->state(device(1), later), device_state::healthy);
    ASSERT_EQ(told.size(), 2U);
    EXPECT_EQ(told[1].state, device_state::stalled);
    EXPECT_TRUE(told[1].cleared);
    // A start that is not before the reading is no age: nothing stalls.
    table->aged(device(1), after(later, 1), later);
    table->aged(device(2), later, later);
    EXPECT_EQ(table->state(device(1), later), device_state::healthy);
    EXPECT_EQ(table->state(device(2), later), device_state::healthy);
    EXPECT_EQ(told.size(), 2U);
}

// What is left after the floor and what is owed is divided evenly, and
// nothing is handed out when that is nothing.
TEST(SpaceSamplerTest, HeadroomIsWhatIsLeftAfterTheFloorAndWhatIsOwed) {
    const space_sampler_config config;
    // One per cent of 1 TiB is more than the least floor.
    const auto wide = divide_space(
      byte_count{1024_GiB},
      byte_count{500_GiB},
      byte_count{100_GiB},
      4,
      config);
    EXPECT_EQ(wide.floor.value(), 1024_GiB / 100);
    EXPECT_EQ(wide.headroom.value(), 400_GiB - 1024_GiB / 100);
    EXPECT_EQ(wide.share.value(), wide.headroom.value() / 4);
    // A small filesystem keeps the least floor.
    const auto small = divide_space(
      byte_count{10_GiB}, byte_count{5_GiB}, byte_count{1_GiB}, 2, config);
    EXPECT_EQ(small.floor.value(), 1_GiB);
    EXPECT_EQ(small.headroom.value(), 3_GiB);
    EXPECT_EQ(small.share.value(), 3_GiB / 2);
    // What is owed and the floor leave nothing: no share, never a negative.
    const auto none = divide_space(
      byte_count{10_GiB}, byte_count{2_GiB}, byte_count{1_GiB}, 2, config);
    EXPECT_EQ(none, (space_division{byte_count{1_GiB}, {}, {}}));
    const auto over = divide_space(
      byte_count{10_GiB}, byte_count{1_GiB}, byte_count{64_GiB}, 2, config);
    EXPECT_EQ(over.share.value(), 0U);
}

} // namespace
} // namespace kwaque::storage
