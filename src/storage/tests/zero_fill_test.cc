#include "src/base/error.h"
#include "src/base/units.h"
#include "src/bytes/allocation_profile.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/codec/tests/allocation_observer.h"
#include "src/resource/resource_config.h"
#include "src/resource/resource_manager.h"
#include "src/resource/resource_registry.h"
#include "src/resource/workload_class.h"
#include "src/runtime/file.h"
#include "src/runtime/production/file.h"
#include "src/runtime/testing/test_directory.h"
#include "src/storage/tests/completion_contract.h"
#include "src/storage/workload_budget.h"
#include "src/storage/zero_fill.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/memory.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/tmp_file.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <cinttypes>
#include <cstdint>
#include <cstdio>
#include <exception>
#include <optional>
#include <string>
#include <system_error>
#include <utility>

namespace {
using namespace kwaque;
using namespace kwaque::storage;
using kwaque::storage::testing::take;

// Runs `body` over a budget's zero chunk and a new file of the host's.
template<typename Func>
seastar::future<> with_zeros(Func body) {
    const auto config = resource::resource_config::from_total_memory(
      byte_count{seastar::memory::stats().total_memory()});
    if (!config) throw std::system_error(config.error());
    resource::resource_registry registry;
    co_await registry.start(*config);
    resource::resource_manager manager{registry.handles()};
    std::exception_ptr first;
    try {
        co_await manager.start();
        workload_budget budget{
          manager.acquire_workload(resource::workload_class::metadata),
          {.tasks = 2, .bytes = byte_count{256_KiB}, .handles = 1},
          bytes::charge};
        co_await seastar::tmp_dir::do_with(
          runtime::testing::test_directory_template(),
          [&](this auto, seastar::tmp_dir& directory) -> seastar::future<> {
              runtime::production::file_system files;
              auto file = take(
                co_await files.open(
                  take(
                    runtime::file_path::make(
                      (directory.get_path() / "zeros").string())),
                  {.access = runtime::file_access::read_write,
                   .create = true,
                   .exclusive = true}));
              std::exception_ptr failure;
              try {
                  co_await body(budget, file);
              } catch (...) {
                  failure = std::current_exception();
              }
              try {
                  take(co_await file.close());
              } catch (...) {
                  if (!failure) failure = std::current_exception();
              }
              if (failure) std::rethrow_exception(failure);
          });
    } catch (...) {
        first = std::current_exception();
    }
    co_await manager.stop();
    co_await registry.stop();
    if (first) std::rethrow_exception(first);
}

// Whether [begin, end) of `file` is `value` alone.
seastar::future<bool>
holds(runtime::file& file, std::uint64_t begin, std::uint64_t end, char value) {
    while (begin != end) {
        const auto length = std::min(end - begin, std::uint64_t{64_KiB});
        auto read = take(
          co_await file.read(
            runtime::file_position{begin}, byte_count{length}));
        if (!read.data().content_equals(
              std::string(static_cast<std::size_t>(length), value)))
            co_return false;
        begin += length;
    }
    co_return true;
}
} // namespace

// A chunk is one reservation of what it says it costs, given back with its
// last holder.
SEASTAR_TEST_CASE(zero_chunk_holds_what_it_charges) {
    co_await with_zeros(
      [](this auto, workload_budget& budget, runtime::file&)
        -> seastar::future<> {
          const auto charge = take(zero_chunk::charge(budget));
          auto made = take(zero_chunk::make(budget));
          const auto held = budget.snapshot();
          const auto shared = made->share(byte_count{4_KiB});
          BOOST_CHECK_EQUAL(held.bytes, charge.value());
          BOOST_CHECK_EQUAL(held.tasks, 1U);
          BOOST_CHECK(
            made->size()
            == take(largest_chargeable(budget, byte_count{64_KiB})));
          BOOST_CHECK(shared.content_equals(std::string(4_KiB, '\0')));
          BOOST_CHECK_EQUAL(
            reinterpret_cast<std::uintptr_t>((*shared.begin()).data())
              % made->size().value(),
            0U);
          made = {};
          BOOST_CHECK_EQUAL(budget.snapshot().bytes, 0U);
          co_return;
      });
}

// Zeros are written from the one chunk: whatever the request's length, the
// native writes in flight and the file's append chunk, nothing is allocated to
// stage them. Ranges inside the file, so that they are written and not zeroed
// in place. Only the native allocator counts the allocations: elsewhere the
// zeros alone are checked.
SEASTAR_TEST_CASE(zero_writes_stage_nothing) {
    if (!bytes::native_charge_profile)
        BOOST_TEST_MESSAGE(
          "the default allocator counts no allocation: staging is unchecked");
    co_await with_zeros(
      [](this auto, workload_budget& budget, runtime::file& file)
        -> seastar::future<> {
          seastar::abort_source abort;
          codec::cooperative_work work{codec::limits::defaults(), abort};
          auto zeros = take(zero_chunk::make(budget));
          const auto chunk = zeros->size();
          constexpr std::uint64_t whole = 10_MiB + 12_KiB;
          const std::string filled(64_KiB, 'x');
          struct setting final {
              byte_count append;
              std::uint32_t concurrency;
          };
          // Each only lowers what the one before it set.
          for (const auto& [append, concurrency] :
               {setting{chunk, 4},
                setting{byte_count{chunk.value() / 2}, 4},
                setting{byte_count{chunk.value() / 2}, 1}}) {
              take(file.limit_write_allocation(append));
              take(file.limit_write_concurrency(concurrency));
              for (const std::uint64_t length :
                   {whole, chunk.value(), std::uint64_t{4_KiB}}) {
                  for (std::uint64_t at = 0; at < whole + 64_KiB;
                       at += filled.size())
                      take(
                        co_await file.write(
                          runtime::file_position{at},
                          take(bytes::fragmented_buffer::copy_of(filled))));
                  std::uint64_t staged = 0;
                  {
                      // A native write's copy is at least the append chunk.
                      // The lists of a request's shares and the frames that
                      // wait for it come of pools that grow by less.
                      const seastar::memory::
                        scoped_large_allocation_warning_threshold copies{
                          32_KiB};
                      const auto before
                        = seastar::memory::stats().large_allocations();
                      take(
                        co_await storage::detail::zero_fill(
                          file, *zeros, 4_KiB, 4_KiB + length, work));
                      staged = seastar::memory::stats().large_allocations()
                               - before;
                  }
                  BOOST_TEST_INFO(
                    "append chunk " << append.value() << ", " << concurrency
                                    << " writes at once, " << length
                                    << " bytes");
                  // The default allocator counts no large allocation.
                  if (bytes::native_charge_profile)
                      BOOST_CHECK_EQUAL(staged, 0U);
                  BOOST_CHECK(co_await holds(file, 0, 4_KiB, 'x'));
                  BOOST_CHECK(
                    co_await holds(file, 4_KiB, 4_KiB + length, '\0'));
                  BOOST_CHECK(
                    co_await holds(file, 4_KiB + length, 8_KiB + length, 'x'));
              }
          }
          // A range off the write alignment would be read, changed and written
          // back from a copy: it is refused.
          const auto refused = co_await storage::detail::zero_fill(
            file, *zeros, 4_KiB, 4_KiB + 100, work);
          BOOST_CHECK(
            !refused && refused.error().code() == errc::invalid_argument);
      });
}

// What one zero write holds while in flight beyond its list of shares is
// within its execution allowance: written over a range inside the file, and
// allocated, written and flushed past its end, at the shipped step and at the
// fixtures', four native writes at once. Only the native allocator's
// allocations are observed.
SEASTAR_TEST_CASE(zero_writes_execute_within_their_allowance) {
    co_await with_zeros(
      [](this auto, workload_budget& budget, runtime::file& file)
        -> seastar::future<> {
          seastar::abort_source abort;
          codec::cooperative_work work{codec::limits::defaults(), abort};
          auto zeros = take(zero_chunk::make(budget));
          const auto priced
            = take(storage::detail::zero_request_charge(budget)).value()
              - storage::detail::zero_write_execution_bytes.value();
          const std::string filled(64_KiB, 'x');
          BOOST_REQUIRE_EQUAL(file.geometry().value().write_concurrency(), 4U);
          for (const std::uint64_t length :
               {std::uint64_t{8_MiB}, std::uint64_t{1_MiB + 64_KiB}}) {
              for (std::uint64_t at = 0; at < length + 64_KiB;
                   at += filled.size())
                  take(
                    co_await file.write(
                      runtime::file_position{at},
                      take(bytes::fragmented_buffer::copy_of(filled))));
              for (const bool whole : {false, true}) {
                  const auto size = take(co_await file.size());
                  const auto begin = whole ? (size + 4_KiB - 1) / 4_KiB * 4_KiB
                                           : std::uint64_t{4_KiB};
                  std::optional<runtime::file::metadata_reservation> metadata;
                  if (whole)
                      metadata.emplace(take(file.try_reserve_metadata()));
                  codec::testing::begin_allocation_observation();
                  if (whole)
                      take(
                        co_await storage::detail::zero_range(
                          file,
                          *zeros,
                          begin,
                          begin + length,
                          *metadata,
                          work));
                  else
                      take(
                        co_await storage::detail::zero_fill(
                          file, *zeros, begin, begin + length, work));
                  const auto seen
                    = codec::testing::end_allocation_observation();
                  metadata.reset();
                  std::printf(
                    "%s %" PRIu64 " bytes: observed=%d complete=%d "
                    "allocations=%" PRIu64 " native=%" PRIu64 " peak=%" PRIu64
                    ", the list %" PRIu64 "\n",
                    whole ? "allocated, written and flushed" : "written",
                    length,
                    seen.observed,
                    seen.complete,
                    seen.allocations,
                    seen.native_allocations,
                    seen.peak_upper_bound,
                    priced);
                  if (!seen.observed) continue;
                  BOOST_CHECK_LE(
                    seen.peak_upper_bound,
                    priced
                      + storage::detail::zero_write_execution_bytes.value());
              }
          }
      });
}
