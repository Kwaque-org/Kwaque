#include "src/base/error.h"
#include "src/runtime/error.h"
#include "src/runtime/file_error.h"
#include "src/storage/device_latch.h"
#include "src/storage/local_store_config.h"
#include "src/storage/local_types.h"

#include <seastar/core/memory.hh>
#include <seastar/util/alloc_failure_injector.hh>

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <optional>

namespace kwaque::storage {
namespace {
using runtime::file_failure_detail;

device_store_id device(std::uint8_t value) {
    std::array<std::uint8_t, 16> bytes{};
    bytes.fill(value);
    return device_store_id::make(bytes).value();
}
// A file failure with `detail`, of the code a backend gives it.
runtime::operation_error failed_with(file_failure_detail detail) {
    return runtime::make_file_error(runtime::file_failure_code(detail), detail);
}

// Each device has one latch, made the first time it is asked for and the
// same one after; a store's devices fill the registry, and one more is
// refused.
TEST(DeviceLatchTest, OneLatchForEachDevice) {
    device_latches latches;
    const auto first = latches.of(device(1)).value();
    ASSERT_TRUE(first);
    EXPECT_EQ(latches.of(device(1)).value().get(), first.get());
    const auto second = latches.of(device(2)).value();
    EXPECT_NE(second.get(), first.get());
    for (std::uint8_t made = 3; made <= maximum_local_devices; ++made)
        EXPECT_TRUE(latches.of(device(made)).has_value());
    const auto refused = latches.of(device(maximum_local_devices + 1));
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(refused.error().code(), errc::resource_exhausted);
    // A latch adopted for a device that has one already changes nothing.
    latches.adopt(device(1), seastar::make_lw_shared<device_latch>());
    EXPECT_EQ(latches.of(device(1)).value().get(), first.get());
}

// Only a failure that fails the device (fails_device()) is kept, and only
// the first: space, quota, descriptors, a refusal before dispatch and a
// named answer that is no I/O failure leave it clear; permission refused,
// an I/O failure of no named cause and the device's own are kept.
TEST(DeviceLatchTest, KeepsTheFirstFailureOfTheDevice) {
    for (const auto kept :
         {file_failure_detail::read_only,
          file_failure_detail::device_io,
          file_failure_detail::device_gone,
          file_failure_detail::permission,
          file_failure_detail::unknown}) {
        device_latch latch;
        for (const auto passing :
             {file_failure_detail::no_space,
              file_failure_detail::quota,
              file_failure_detail::descriptor_limit,
              file_failure_detail::admission_not_dispatched}) {
            latch.observe(failed_with(passing));
            EXPECT_FALSE(latch.failure().has_value());
        }
        latch.observe(
          runtime::operation_error{
            errc::not_found, runtime::operation_kind::file});
        EXPECT_FALSE(latch.failure().has_value());
        latch.observe(failed_with(kept));
        latch.observe(failed_with(file_failure_detail::device_io));
        ASSERT_TRUE(latch.failure().has_value());
        EXPECT_TRUE(runtime::file_detail(*latch.failure()) == kept);
    }
}

// latched(): a step's outcome passes through unchanged, and its failure is
// kept when it fails the device; with no latch nothing is kept.
TEST(DeviceLatchTest, LatchedKeepsWhatFailsTheDevice) {
    const auto latch = seastar::make_lw_shared<device_latch>();
    const runtime::result<int> passed = latched(latch, runtime::result<int>{7});
    EXPECT_TRUE(passed.has_value() && *passed == 7);
    const auto space = latched(
      latch,
      runtime::result<int>{
        runtime::failure(failed_with(file_failure_detail::no_space))});
    EXPECT_FALSE(space.has_value());
    EXPECT_FALSE(latch->failure().has_value());
    const auto none = latched(
      device_latch_ptr{},
      runtime::result<int>{
        runtime::failure(failed_with(file_failure_detail::device_io))});
    EXPECT_FALSE(none.has_value());
    const auto failed = latched(
      latch,
      runtime::result<void>{
        runtime::failure(failed_with(file_failure_detail::permission))});
    EXPECT_FALSE(failed.has_value());
    ASSERT_TRUE(latch->failure().has_value());
    EXPECT_TRUE(
      runtime::file_detail(*latch->failure())
      == file_failure_detail::permission);
}

// What a receipt checks, what a failed write or flush keeps and what an
// owner that is handed a latch made already finds allocate nothing: the
// allocator's injector is armed to fail the first allocation throughout.
TEST(DeviceLatchTest, CheckAndKeepAllocateNothing) {
    device_latches latches;
    const auto made = latches.of(device(1)).value();
    auto& injector = seastar::memory::local_failure_injector();
    const auto mallocs = seastar::memory::stats().mallocs();
    injector.fail_after(0);
    const bool clear = !made->failure().has_value();
    const auto found = latches.of(device(1));
    made->observe(failed_with(file_failure_detail::no_space));
    made->observe(failed_with(file_failure_detail::device_gone));
    const bool kept = made->failure().has_value();
    const bool injected = injector.failed();
    injector.cancel();
    const auto allocated = seastar::memory::stats().mallocs() - mallocs;
    EXPECT_TRUE(clear);
    EXPECT_TRUE(found.has_value() && found->get() == made.get());
    EXPECT_TRUE(kept);
    EXPECT_FALSE(injected);
#if !defined(SEASTAR_DEFAULT_ALLOCATOR)
    // The system allocator keeps no count.
    EXPECT_EQ(allocated, 0U);
#else
    static_cast<void>(allocated);
#endif
}

// The check every proof given from a device takes, latch_proof(): the
// checkpoint's exposure, the control record's update, a decision's record
// and a removal's answer. It reads the latch, clear or holding a failure,
// and on a failure answers with a copy of it; an owner with no latch
// passes. An owner that shares the latch copies its pointer, and a step's
// failure, an unlink's among them, is kept through latched(). None of it
// allocates: the allocator's injector is armed to fail the first allocation
// throughout.
TEST(DeviceLatchTest, ProofChecksAllocateNothing) {
    device_latches latches;
    const auto clear = latches.of(device(1)).value();
    const auto failed = latches.of(device(2)).value();
    failed->observe(failed_with(file_failure_detail::device_io));
    auto& injector = seastar::memory::local_failure_injector();
    const auto mallocs = seastar::memory::stats().mallocs();
    injector.fail_after(0);
    const auto passed = latch_proof(clear);
    const auto refused = latch_proof(failed);
    const auto none = latch_proof(device_latch_ptr{});
    const device_latch_ptr shared = clear;
    const auto unlinked = latched(
      shared,
      runtime::result<void>{
        runtime::failure(failed_with(file_failure_detail::device_gone))});
    const bool injected = injector.failed();
    injector.cancel();
    const auto allocated = seastar::memory::stats().mallocs() - mallocs;
    EXPECT_TRUE(passed.has_value());
    ASSERT_FALSE(refused.has_value());
    EXPECT_TRUE(
      runtime::file_detail(refused.error()) == file_failure_detail::device_io);
    EXPECT_TRUE(none.has_value());
    EXPECT_FALSE(unlinked.has_value());
    EXPECT_TRUE(clear->failure().has_value());
    EXPECT_FALSE(injected);
#if !defined(SEASTAR_DEFAULT_ALLOCATOR)
    // The system allocator keeps no count.
    EXPECT_EQ(allocated, 0U);
#else
    static_cast<void>(allocated);
#endif
}

} // namespace
} // namespace kwaque::storage
