#include "src/base/units.h"
#include "src/broker/native_store_test_support.h"
#include "src/storage/tests/local_append_contract.h"

#include <seastar/core/coroutine.hh>
#include <seastar/testing/test_case.hh>

#include <boost/test/unit_test.hpp>

#include <cstddef>
#include <cstdint>

namespace {
using namespace kwaque;
namespace contract = storage::testing::local_append_contract;
using clock_type = broker::testing::native_clock;
using broker::testing::with_append_store;
} // namespace

#if !defined(SEASTAR_DEFAULT_ALLOCATOR)
namespace {
// The allocations one acceptance of a submission holding units makes, the
// same at every group size.
constexpr std::uint64_t pinned_first_allocations = 15;
constexpr std::uint64_t pinned_join_allocations = 11;
} // namespace

SEASTAR_TEST_CASE(local_append_native_acceptance_allocations) {
    for (const std::uint32_t segments : {1U, 2U})
        for (const std::uint32_t members : {1U, 8U, 64U})
            co_await with_append_store(
              [members, segments](auto&&... shared) {
                  return contract::acceptance_allocations<clock_type>(
                    shared...,
                    members,
                    segments,
                    byte_count{24_MiB},
                    pinned_first_allocations,
                    pinned_join_allocations);
              },
              32,
              1024,
              byte_count{96_MiB});
}
#else
SEASTAR_TEST_CASE(local_append_native_acceptance_allocations) {
    BOOST_TEST_MESSAGE(
      "allocations are counted only by Seastar's allocator; skipped");
    co_return;
}
#endif
