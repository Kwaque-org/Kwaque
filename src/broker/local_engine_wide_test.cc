#include "src/base/units.h"
#include "src/broker/native_store_test_support.h"
#include "src/runtime/testing/test_directory.h"
#include "src/storage/tests/engine_budgets.h"
#include "src/storage/tests/local_engine_contract.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/later.hh>
#include <seastar/util/tmp_file.hh>

#include <boost/test/unit_test.hpp>

#include <cstdint>

// 1,024 writable segments need more than a 1 GiB reactor's foreground lease,
// and the system allocator always reports 1 GiB: native allocator only.
#ifndef SEASTAR_DEFAULT_ALLOCATOR
namespace {
using namespace kwaque;
using clock_type = broker::testing::native_clock;

// Each writable segment takes twelve tasks and 16 handles. What the appends'
// bytes are is each case's: the rest is the same.
constexpr std::uint32_t width = 1024;
constexpr storage::testing::engine_budget_limits limits_of(byte_count appends) {
    return {
      .appends
      = {.tasks = 1024 + 12 * width, .bytes = appends, .handles = 32 + 16 * width},
      .readers = {.tasks = 1024, .bytes = byte_count{64_MiB}, .handles = 64},
      .metadata = {.tasks = 256, .bytes = byte_count{64_MiB}, .handles = 64},
      .maintenance = {
        .tasks = 1024, .bytes = byte_count{64_MiB}, .handles = 64}};
}
// Within the foreground class of the 4 GiB the cases run on, and past what
// every writable segment needs.
constexpr auto wide = limits_of(byte_count{1_GiB});
// The appends' budget at its floor: its bytes bound the writable segments.
constexpr auto at_floor = limits_of(byte_count{128_MiB});
} // namespace
#endif

SEASTAR_TEST_CASE(local_engine_native_wide_shard) {
#if defined(SEASTAR_DEFAULT_ALLOCATOR)
    BOOST_TEST_MESSAGE(
      "a shard's width needs the native allocator's memory statistics");
    co_return;
#else
    co_await seastar::tmp_dir::do_with(
      runtime::testing::test_directory_template(),
      seastar::coroutine::lambda(
        [](seastar::tmp_dir& directory) -> seastar::future<> {
            co_await broker::testing::with_native_engine_store(
              directory.get_path() / "store",
              [](auto&&... shared) {
                  return storage::testing::local_engine_contract::wide_shard<
                    clock_type>(shared...);
              },
              wide);
        }));
#endif
}

// What a restart has yet to finish falls from its catalog's size to 0.
SEASTAR_TEST_CASE(local_engine_native_start_remaining_falls) {
#if defined(SEASTAR_DEFAULT_ALLOCATOR)
    BOOST_TEST_MESSAGE(
      "a shard's width needs the native allocator's memory statistics");
    co_return;
#else
    co_await seastar::tmp_dir::do_with(
      runtime::testing::test_directory_template(),
      seastar::coroutine::lambda(
        [](seastar::tmp_dir& directory) -> seastar::future<> {
            co_await broker::testing::with_native_engine_store(
              directory.get_path() / "store",
              [](auto&&... shared) {
                  return storage::testing::local_engine_contract::
                    start_remaining_falls<clock_type>(
                      shared...,
                      256,
                      [](auto& pending) -> seastar::future<bool> {
                          co_await seastar::yield();
                          co_return !pending.available();
                      });
              },
              wide);
        }));
#endif
}

SEASTAR_TEST_CASE(local_engine_native_wide_device_failure) {
#if defined(SEASTAR_DEFAULT_ALLOCATOR)
    BOOST_TEST_MESSAGE(
      "a shard's width needs the native allocator's memory statistics");
    co_return;
#else
    co_await seastar::tmp_dir::do_with(
      runtime::testing::test_directory_template(),
      seastar::coroutine::lambda(
        [](seastar::tmp_dir& directory) -> seastar::future<> {
            co_await broker::testing::with_native_engine_store(
              directory.get_path() / "store",
              [](auto&&... shared) {
                  return storage::testing::local_engine_contract::
                    wide_device_failure<clock_type>(shared...);
              },
              wide);
        }));
#endif
}

SEASTAR_TEST_CASE(local_engine_native_floor_shard) {
#if defined(SEASTAR_DEFAULT_ALLOCATOR)
    BOOST_TEST_MESSAGE(
      "a shard's width needs the native allocator's memory statistics");
    co_return;
#else
    co_await seastar::tmp_dir::do_with(
      runtime::testing::test_directory_template(),
      seastar::coroutine::lambda(
        [](seastar::tmp_dir& directory) -> seastar::future<> {
            co_await broker::testing::with_native_engine_store(
              directory.get_path() / "store",
              [](auto&&... shared) {
                  return storage::testing::local_engine_contract::floor_shard<
                    clock_type>(shared...);
              },
              at_floor);
        }));
#endif
}
