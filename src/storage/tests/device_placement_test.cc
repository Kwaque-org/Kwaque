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
#include "src/storage/tests/uniform_shares.h"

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
using testing::uniform_shares;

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
      {filesystem, named},
      storage_alignment::make(byte_count{4096}).value()};
}
// A control device and three data devices, each on a filesystem of its own.
std::vector<local_device_spec> three() {
    return {
      spec("/c", 9, local_device_role::wal_control, 90),
      spec("/b", 2, local_device_role::data, 20),
      spec("/a", 1, local_device_role::data, 10),
      spec("/d", 3, local_device_role::data, 30)};
}
// A time well after the clock began.
constexpr monotonic_time at{10'000'000'000};
monotonic_time after(monotonic_time from, std::uint64_t nanoseconds) {
    return from.checked_add(runtime::monotonic_duration{nanoseconds}).value();
}
// A sample as the sampler takes it: the shard is asked what it owes, then
// handed its shares.
void hand(
  device_table& table,
  byte_count share,
  monotonic_time now = at,
  bool inodes_short = false) {
    const auto shares = uniform_shares(table, share, inodes_short);
    table.await_shares();
    table.sampled(shares, now);
}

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

TEST(DevicePlacementTest, FewerWritableComesBeforeTheLargerShare) {
    const auto devices = three();
    auto table = device_table::make(devices, {}).value();
    auto shares = uniform_shares(*table, byte_count{});
    shares[0].share = byte_count{8_GiB};
    shares[1].share = byte_count{2_GiB};
    shares[2].share = byte_count{1_GiB};
    table->sampled(shares, at);
    const auto roomiest = table->choose(byte_count{1_MiB}, at);
    ASSERT_TRUE(roomiest.has_value());
    for (const auto other : {std::uint8_t{1}, std::uint8_t{2}, std::uint8_t{3}})
        EXPECT_GE(
          table->share(*roomiest).value(), table->share(device(other)).value());
    table->placed(*roomiest, byte_count{1_MiB});
    const auto next = table->choose(byte_count{1_MiB}, at);
    ASSERT_TRUE(next.has_value());
    EXPECT_NE(*next, *roomiest);
    EXPECT_EQ(table->writable(*next), 0U);
    EXPECT_GT(table->share(*roomiest).value(), table->share(*next).value());
}

// The same table chooses the same device.
TEST(DevicePlacementTest, TiesGoToTheLargerShareThenTheLowerIdentity) {
    const auto devices = three();
    auto table = device_table::make(devices, {}).value();
    hand(*table, byte_count{1_GiB});
    EXPECT_EQ(table->choose(byte_count{1_MiB}, at).value(), device(1));
    EXPECT_EQ(table->choose(byte_count{1_MiB}, at).value(), device(1));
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

TEST(DevicePlacementTest, TheShareCoversTheWholeBoundAndIsTakenAtOnce) {
    const auto devices = three();
    auto table = device_table::make(devices, {}).value();
    hand(*table, byte_count{10_MiB});
    table->placed(device(1), byte_count{8_MiB});
    EXPECT_EQ(table->share(device(1)).value(), 2_MiB);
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
// share covers the smallest bound it refused since it last had room.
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
    hand(*table, byte_count{4_MiB});
    hand(*table, byte_count{4_MiB});
    EXPECT_EQ(table->state(device(9), at), device_state::low);
    ASSERT_EQ(told.size(), 1U);
    EXPECT_EQ(told[0].state, device_state::low);
    EXPECT_FALSE(told[0].cleared);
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

TEST(DevicePlacementTest, AFailedOrOldSampleGivesNoShare) {
    const std::vector<local_device_spec> devices{
      spec("/c", 9, local_device_role::all, 10)};
    auto table = device_table::make(devices, {}).value();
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
    hand(*table, byte_count{1_GiB}, late);
    std::array<device_pool_share, device_table::maximum_devices> failed{};
    table->sampled(failed, late);
    EXPECT_EQ(table->state(device(9), late), device_state::stale);
    EXPECT_EQ(table->share(device(9)).value(), 0U);
    hand(*table, byte_count{1_GiB}, late);
    EXPECT_TRUE(table->choose(byte_count{1}, late).has_value());
}

// Between the sampler's question and the shares it hands, a shard keeps
// promising from its last good shares.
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
    const auto shares = uniform_shares(*table, byte_count{20_MiB});
    table->sampled(shares, at);
    EXPECT_EQ(table->share(device(1)).value(), 14_MiB);
    EXPECT_EQ(table->share(device(2)).value(), 20_MiB - 768_KiB);
    EXPECT_EQ(table->share(device(3)).value(), 20_MiB);
    // Outside a window nothing is carried to the next sample.
    table->placed(device(3), byte_count{2_MiB});
    table->sampled(shares, at);
    EXPECT_EQ(table->share(device(3)).value(), 20_MiB);
    // Placed beyond what a new share holds leaves nothing, not a wrap.
    table->await_shares();
    table->placed(device(1), byte_count{30_MiB});
    table->sampled(shares, at);
    EXPECT_EQ(table->share(device(1)).value(), 0U);
}

TEST(DevicePlacementTest, AFullDeviceReturnsOnASampleAskedAfterItsRefusal) {
    const auto devices = three();
    std::vector<device_report> told;
    told.reserve(8);
    auto table
      = device_table::make(devices, {}, [&](const auto& report) noexcept {
            if (told.size() != told.capacity()) told.push_back(report);
        }).value();
    hand(*table, byte_count{1_GiB});
    auto shares = uniform_shares(*table, byte_count{1_GiB});
    // Asked, then refused for space with bytes free: the sample handed
    // after may have been read before the refusal.
    table->await_shares();
    table->failed(device(1), failed_with(file_failure_detail::no_space));
    table->sampled(shares, at);
    EXPECT_EQ(table->state(device(1), at), device_state::full);
    for (auto& pool : shares)
        pool.inodes_short = true;
    table->await_shares();
    table->sampled(shares, at);
    EXPECT_EQ(table->state(device(1), at), device_state::full);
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

// A pool's devices are told stale when its sample grows too old, not at the
// next call into the table.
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
    hand(*table, byte_count{1_GiB}, deadlines_now);
    ASSERT_EQ(told.size(), 4U);
    EXPECT_EQ(told[2].state, device_state::stale);
    EXPECT_TRUE(told[2].cleared);
    EXPECT_EQ(table->state(device(1), deadlines_now), device_state::healthy);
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

// A pass that outlasts its samples' trust: who waits for its shares is told as
// the pool goes stale, and finds it so; the shares that come late are less
// what was placed, and more what was given back, since the answer they follow.
TEST(DevicePlacementTest, LateSharesKeepWhatTheWindowPlaced) {
    deadlines_now = at;
    test_deadlines deadlines{256};
    const std::vector<local_device_spec> devices{
      spec("/c", 9, local_device_role::all, 10)};
    auto table = device_table::make(
                   devices, {}, {}, runtime::deadlines_handle{deadlines})
                   .value();
    auto shares = uniform_shares(*table, byte_count{1_GiB});
    shares[0].window = byte_count{64_MiB};
    table->sampled(shares, at);
    table->await_shares();
    table->placed(device(9), byte_count{48_MiB});
    table->given(device(9), byte_count{8_MiB});
    EXPECT_FALSE(table->fits_window(device(9), byte_count{32_MiB}));
    runtime::waiter<void> waiting;
    auto told = table->await_window(waiting, nullptr);
    EXPECT_FALSE(told.available());
    pass_until(deadlines, after(at, 3'001'000'000));
    ASSERT_TRUE(told.available());
    EXPECT_TRUE(told.get().has_value());
    EXPECT_EQ(table->state(device(9), deadlines_now), device_state::stale);
    EXPECT_FALSE(
      table->choose(byte_count{1_MiB}, deadlines_now, device(9)).has_value());
    EXPECT_FALSE(table->extend(device(9), byte_count{1_MiB}));
    table->sampled(shares, deadlines_now);
    EXPECT_EQ(table->state(device(9), deadlines_now), device_state::healthy);
    EXPECT_EQ(table->share(device(9)).value(), 1_GiB - 48_MiB + 8_MiB);
    EXPECT_TRUE(table->fits_window(device(9), byte_count{1_GiB}));
}

// What a failure does to its device, judged over the whole error.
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
    table->failed(device(1), failed_with(file_failure_detail::no_space));
    table->failed(device(1), failed_with(file_failure_detail::no_space));
    EXPECT_EQ(table->state(device(1), at), device_state::full);
    EXPECT_EQ(table->choose(byte_count{1_MiB}, at).value(), device(2));
    hand(*table, byte_count{1_GiB});
    EXPECT_EQ(table->state(device(1), at), device_state::healthy);
    table->failed(
      device(2), failed_with(file_failure_detail::descriptor_limit));
    table->failed(
      device(2),
      runtime::operation_error{errc::not_found, runtime::operation_kind::file});
    EXPECT_EQ(table->state(device(2), at), device_state::healthy);
    // Failed lasts, with its first cause.
    table->failed(device(2), failed_with(file_failure_detail::permission));
    table->failed(device(2), failed_with(file_failure_detail::device_io));
    table->failed(device(2), failed_with(file_failure_detail::device_gone));
    hand(*table, byte_count{1_GiB});
    EXPECT_EQ(table->state(device(2), at), device_state::failed);
    EXPECT_EQ(table->cause(device(2)), device_failure::permission);
    const auto named = table->choose(byte_count{1_MiB}, at, device(2));
    ASSERT_FALSE(named.has_value());
    EXPECT_EQ(named.error().code(), errc::unavailable);
    auto shares = uniform_shares(*table, byte_count{1_GiB});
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

TEST(DevicePlacementTest, AnOldOperationStallsItsDeviceUntilItEnds) {
    const auto devices = three();
    std::vector<device_report> told;
    told.reserve(8);
    auto table
      = device_table::make(devices, {}, [&](const auto& report) noexcept {
            if (told.size() != told.capacity()) told.push_back(report);
        }).value();
    hand(*table, byte_count{1_GiB});
    // Watched for exactly the threshold is not past it.
    table->aged(device(1), 5'000'000'000);
    EXPECT_EQ(table->state(device(1), at), device_state::healthy);
    EXPECT_TRUE(told.empty());
    table->aged(device(1), 5'000'000'001);
    table->aged(device(1), 5'000'000'001);
    EXPECT_EQ(table->state(device(1), at), device_state::stalled);
    ASSERT_EQ(told.size(), 1U);
    EXPECT_EQ(told[0].device, device(1));
    EXPECT_EQ(told[0].state, device_state::stalled);
    EXPECT_EQ(told[0].age_nanoseconds, 5'000'000'001U);
    EXPECT_EQ(table->choose(byte_count{1_MiB}, at).value(), device(2));
    table->aged(device(1), 0);
    EXPECT_EQ(table->state(device(1), at), device_state::healthy);
    ASSERT_EQ(told.size(), 2U);
    EXPECT_EQ(told[1].state, device_state::stalled);
    EXPECT_TRUE(told[1].cleared);
    table->aged(device(2), 0);
    EXPECT_EQ(table->state(device(2), at), device_state::healthy);
    EXPECT_EQ(told.size(), 2U);
}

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
    const auto small = divide_space(
      byte_count{10_GiB}, byte_count{5_GiB}, byte_count{1_GiB}, 2, config);
    EXPECT_EQ(small.floor.value(), 1_GiB);
    EXPECT_EQ(small.headroom.value(), 3_GiB);
    EXPECT_EQ(small.share.value(), 3_GiB / 2);
    const auto none = divide_space(
      byte_count{10_GiB}, byte_count{2_GiB}, byte_count{1_GiB}, 2, config);
    EXPECT_EQ(none, (space_division{byte_count{1_GiB}, {}, {}}));
    const auto over = divide_space(
      byte_count{10_GiB}, byte_count{1_GiB}, byte_count{64_GiB}, 2, config);
    EXPECT_EQ(over.share.value(), 0U);
}

// A share goes to the pool on its filesystem, whatever its place in the
// sample, and one of a filesystem the table has no pool on is ignored.
TEST(DevicePlacementTest, SharesMatchTheirPoolByFilesystem) {
    const auto devices = three();
    auto table = device_table::make(devices, {}).value();
    ASSERT_EQ(table->filesystem(0), 10U);
    ASSERT_EQ(table->filesystem(1), 20U);
    ASSERT_EQ(table->filesystem(2), 30U);
    std::array<device_pool_share, device_table::maximum_devices> shares{};
    shares[0] = {.sampled = true, .share = byte_count{3_GiB}, .filesystem = 30};
    shares[1] = {.sampled = true, .share = byte_count{1_GiB}, .filesystem = 10};
    shares[2] = {.sampled = true, .share = byte_count{2_GiB}, .filesystem = 20};
    // The control device's filesystem, which this table holds no pool of.
    shares[3] = {
      .sampled = true, .share = byte_count{50_GiB}, .filesystem = 90};
    table->await_shares();
    table->sampled(shares, at);
    EXPECT_EQ(table->share(device(1)).value(), 1_GiB);
    EXPECT_EQ(table->share(device(2)).value(), 2_GiB);
    EXPECT_EQ(table->share(device(3)).value(), 3_GiB);
    // A pool no share names is unsampled: stale.
    std::array<device_pool_share, device_table::maximum_devices> partial{};
    partial[0] = shares[1];
    partial[1] = shares[3];
    table->sampled(partial, at);
    EXPECT_EQ(table->state(device(1), at), device_state::healthy);
    EXPECT_EQ(table->state(device(2), at), device_state::stale);
    EXPECT_EQ(table->state(device(3), at), device_state::stale);
}

// A step is the configured one, cut to the pool's share over twice its
// writable segments when that is smaller, and never below the least.
TEST(DevicePlacementTest, StepsAreCutByTheShareNeverBelowTheLeast) {
    const auto devices = three();
    auto table = device_table::make(devices, {}).value();
    hand(*table, byte_count{1_GiB});
    const byte_count configured{8_MiB}, least{1_MiB + 4_KiB};
    EXPECT_EQ(table->step(device(1), configured, least), configured);
    for (unsigned placed = 0; placed != 100; ++placed)
        table->placed(device(1), byte_count{});
    EXPECT_EQ(table->step(device(1), configured, least).value(), 1_GiB / 200);
    for (unsigned placed = 0; placed != 900; ++placed)
        table->placed(device(1), byte_count{});
    EXPECT_EQ(table->step(device(1), configured, least), least);
    // Another pool's segments cut nothing here.
    EXPECT_EQ(table->step(device(2), configured, least), configured);
}

// A step is taken from the share, or refused, taking nothing, when the share
// does not cover it, the device has failed, stalled, filled or gone stale, or
// the shard's window would pass its part of the floor. A refused step makes
// the pool low until a share covers it; a low pool still promises steps its
// share covers.
TEST(DevicePlacementTest, ExtendTakesFromTheShareOrRefuses) {
    const auto devices = three();
    auto table = device_table::make(devices, {}).value();
    // Never sampled: stale, no step.
    EXPECT_FALSE(table->extend(device(1), byte_count{1_MiB}));
    hand(*table, byte_count{10_MiB});
    EXPECT_TRUE(table->extend(device(1), byte_count{8_MiB}));
    EXPECT_EQ(table->share(device(1)).value(), 2_MiB);
    EXPECT_FALSE(table->extend(device(1), byte_count{8_MiB}));
    EXPECT_EQ(table->share(device(1)).value(), 2_MiB);
    hand(*table, byte_count{4_MiB});
    EXPECT_EQ(table->state(device(1), at), device_state::low);
    // Low takes no new segment, but what the share covers is promised.
    EXPECT_FALSE(table->choose(byte_count{1_MiB}, at, device(1)).has_value());
    EXPECT_FALSE(table->extend(device(1), byte_count{8_MiB}));
    EXPECT_TRUE(table->extend(device(1), byte_count{1_MiB}));
    hand(*table, byte_count{8_MiB});
    EXPECT_EQ(table->state(device(1), at), device_state::healthy);
    EXPECT_TRUE(table->extend(device(1), byte_count{1_MiB}));
    table->failed(device(2), failed_with(file_failure_detail::device_io));
    EXPECT_FALSE(table->extend(device(2), byte_count{1}));
    // Inside a window, at most its part of the floor.
    auto shares = uniform_shares(*table, byte_count{1_GiB});
    for (std::size_t pool = 0; pool != table->pools(); ++pool)
        shares[pool].window = byte_count{16_MiB};
    table->await_shares();
    table->sampled(shares, at);
    table->await_shares();
    EXPECT_TRUE(table->fits_window(device(1), byte_count{16_MiB}));
    EXPECT_TRUE(table->extend(device(1), byte_count{10_MiB}));
    EXPECT_FALSE(table->fits_window(device(1), byte_count{8_MiB}));
    EXPECT_FALSE(table->extend(device(1), byte_count{8_MiB}));
    EXPECT_TRUE(table->extend(device(1), byte_count{6_MiB}));
    EXPECT_TRUE(table->fits_window(device(3), byte_count{16_MiB}));
    table->sampled(shares, at);
    EXPECT_TRUE(table->fits_window(device(1), byte_count{1_TiB}));
    // What the window took came off the shares that followed it.
    EXPECT_EQ(table->share(device(1)).value(), 1_GiB - 16_MiB);
}

} // namespace
} // namespace kwaque::storage
