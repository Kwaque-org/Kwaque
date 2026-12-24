#include "src/base/units.h"
#include "src/runtime/file.h"
#include "src/runtime/fragmented_buffer_internal.h"
#include "src/runtime/testing/contracts/cleanup.h"
#include "src/runtime/testing/test_directory.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/file-types.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/temporary_buffer.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/tmp_file.hh>

#include <boost/test/unit_test.hpp>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

namespace {

kwaque::bytes::fragmented_buffer aligned_data(std::size_t size, char value) {
    auto storage = seastar::temporary_buffer<char>::aligned(4096, size);
    std::memset(storage.get_write(), value, storage.size());
    return kwaque::runtime::detail::fragmented_buffer_io_access::adopt(
      std::move(storage), kwaque::byte_count{size});
}

#if !defined(SEASTAR_DEFAULT_ALLOCATOR)
// `size` bytes in fragments of `width`, none of them a whole native request.
kwaque::bytes::fragmented_buffer
fragmented_data(std::size_t size, std::size_t width) {
    kwaque::bytes::fragmented_buffer data;
    for (std::size_t left = size; left != 0; left -= width) {
        auto storage = seastar::temporary_buffer<char>::aligned(4096, width);
        std::memset(storage.get_write(), 'f', storage.size());
        const auto appended = kwaque::runtime::detail::
          fragmented_buffer_io_access::append_adopted(
            data, std::move(storage), kwaque::byte_count{width});
        BOOST_REQUIRE(appended.has_value());
    }
    return data;
}
#endif

} // namespace

// A write stages one buffer for each native request in flight, which is what
// its geometry counts on a device whose memory alignment divides those it
// writes by.
SEASTAR_TEST_CASE(production_file_stages_what_its_layout_counts) {
#if defined(SEASTAR_DEFAULT_ALLOCATOR)
    BOOST_TEST_MESSAGE(
      "what is staged needs the native allocator's statistics");
    co_return;
#else
    using namespace kwaque::literals;
    co_await seastar::tmp_dir::do_with(
      kwaque::runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          constexpr std::size_t chunk = 64_KiB, bytes = 8 * chunk;
          for (const std::uint32_t concurrency : {4U, 1U}) {
              kwaque::runtime::file owner{co_await seastar::open_file_dma(
                (directory.get_path() / "staged.data").string(),
                seastar::open_flags::rw | seastar::open_flags::create)};
              const auto bounded = owner.limit_write_allocation(
                kwaque::byte_count{chunk});
              const auto window = owner.limit_write_concurrency(concurrency);
              const auto geometry = owner.geometry().value();
              const auto layout = geometry.write_buffers(
                {}, kwaque::byte_count{bytes});
              auto data = fragmented_data(bytes, 4096);
              // Kept, so that what the write has consumed frees nothing.
              const auto kept = data.share();
              const auto before = seastar::memory::stats().free_memory();
              auto writing = owner.write({}, std::move(data));
              const auto staged
                = (before - seastar::memory::stats().free_memory()) / chunk;
              const auto written = co_await std::move(writing);
              const auto closed = co_await owner.close();
              BOOST_REQUIRE(bounded.has_value() && window.has_value());
              BOOST_REQUIRE(written.has_value() && closed.has_value());
              BOOST_TEST_MESSAGE(
                "memory " << geometry.memory_alignment().value() << ", write "
                          << geometry.write_alignment().value() << ", "
                          << staged << " staged, " << layout.allocations
                          << " counted");
              BOOST_CHECK_EQUAL(staged, concurrency);
              BOOST_CHECK_EQUAL(layout.allocation_bytes.value(), chunk);
              BOOST_CHECK_EQUAL(
                layout.allocations,
                geometry.write_alignment().value()
                      % geometry.memory_alignment().value()
                    == 0
                  ? concurrency
                  : 2 * concurrency);
          }
      });
#endif
}

SEASTAR_TEST_CASE(production_file_owner_writes_flushes_truncates_and_reopens) {
    return seastar::tmp_dir::do_with(
      kwaque::runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          const auto path = (directory.get_path() / "owner.data").string();
          auto native = co_await seastar::open_file_dma(
            path,
            seastar::open_flags::rw | seastar::open_flags::create
              | seastar::open_flags::exclusive);
          const auto memory_alignment = native.memory_dma_alignment();
          const auto read_max = native.disk_read_max_length();
          const auto write_max = native.disk_write_max_length();
          kwaque::runtime::file owner{std::move(native)};

          const auto exercise = [&owner,
                                 memory_alignment,
                                 read_max,
                                 write_max] -> seastar::future<> {
              const auto geometry = owner.geometry();
              BOOST_REQUIRE(geometry.has_value());
              BOOST_CHECK_EQUAL(
                geometry->memory_alignment().value(), memory_alignment);
              BOOST_CHECK_EQUAL(
                geometry->native_read_max_length().value(), read_max);
              BOOST_CHECK_EQUAL(
                geometry->native_write_max_length().value(), write_max);
              const auto written = co_await owner.write(
                kwaque::runtime::file_position{0}, aligned_data(4096, 'k'));
              const auto flushed = co_await owner.flush();
              const auto truncated = co_await owner.truncate(2048);
              const auto truncate_flushed = co_await owner.flush();
              const auto observed_size = co_await owner.size();
              owner.request_abort();
              const auto rejected_flush = co_await owner.flush();
              const auto first_close = co_await owner.close();
              const auto second_close = co_await owner.close();

              BOOST_REQUIRE(written.has_value());
              BOOST_CHECK_EQUAL(written->value(), 4096U);
              BOOST_REQUIRE(flushed.has_value());
              BOOST_REQUIRE(truncated.has_value());
              BOOST_REQUIRE(truncate_flushed.has_value());
              BOOST_REQUIRE(observed_size.has_value());
              BOOST_CHECK_EQUAL(*observed_size, 2048U);
              BOOST_REQUIRE(!rejected_flush.has_value());
              BOOST_CHECK(
                rejected_flush.error().code() == kwaque::errc::aborted);
              BOOST_REQUIRE(first_close.has_value());
              BOOST_REQUIRE(second_close.has_value());
          };
          co_await exercise().finally([&owner] {
              return owner.close().then(
                kwaque::runtime::testing::require_cleanup);
          });

          auto reopened = co_await seastar::open_file_dma(
            path, seastar::open_flags::ro);
          auto contents = co_await reopened.dma_read_bulk<char>(0, 4096)
                            .finally([&reopened] { return reopened.close(); });

          BOOST_CHECK_EQUAL(contents.size(), 2048U);
          BOOST_CHECK(
            std::string_view(contents.get(), contents.size())
            == std::string(2048, 'k'));
          co_return;
      });
}
