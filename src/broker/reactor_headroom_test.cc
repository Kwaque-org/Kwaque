#include "src/base/units.h"
#include "src/broker/reactor_headroom.h"
#include "src/storage/shard_objects.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/memory.hh>
#include <seastar/testing/test_case.hh>

#include <boost/test/unit_test.hpp>

#include <cinttypes>
#include <cstdint>
#include <cstdio>

// What Seastar holds of a shard at a reactor's first instant, before any
// workload class is used: at least its page array, and no more than the
// headroom leaves once the storage objects a shard holds outside its budgets
// are counted.
SEASTAR_TEST_CASE(reactor_headroom_holds_seastar_at_its_first_instant) {
#if defined(SEASTAR_DEFAULT_ALLOCATOR)
    BOOST_TEST_MESSAGE(
      "the system allocator keeps no page array and reports no free memory");
#else
    const auto stats = seastar::memory::stats();
    const std::uint64_t total = stats.total_memory();
    const std::uint64_t own = total - stats.free_memory();
    const auto array = kwaque::broker::page_array_bytes(total);
    const auto headroom
      = kwaque::broker::reactor_headroom(kwaque::byte_count{total}).value();
    const auto objects = kwaque::storage::storage_shard_object_bytes();
    std::printf(
      "shard %" PRIu64 " B: Seastar holds %" PRIu64 " B, page array %" PRIu64
      " B, headroom %" PRIu64 " B, storage objects %" PRIu64 " B\n",
      total,
      own,
      array,
      headroom,
      objects);
    BOOST_CHECK_GE(own, array);
    BOOST_CHECK_LE(own, headroom - objects);
#endif
    co_return;
}
