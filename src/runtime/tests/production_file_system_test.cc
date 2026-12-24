#include "src/base/units.h"
#include "src/runtime/file.h"
#include "src/runtime/file_error.h"
#include "src/runtime/production/file.h"
#include "src/runtime/testing/contracts/cleanup.h"
#include "src/runtime/testing/contracts/file_system_contract.h"
#include "src/runtime/testing/test_directory.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/seastar.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/alloc_failure_injector.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/tmp_file.hh>

#include <boost/test/unit_test.hpp>
#include <sys/resource.h>
#include <sys/statvfs.h>

#include <algorithm>
#include <exception>
#include <filesystem>
#include <fstream>
#include <new>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <unistd.h>
#include <utility>
#include <vector>

namespace {
using kwaque::literals::operator""_KiB;

struct native_file_driver {
    template<typename T>
    seastar::future<T> operator()(seastar::future<T> operation) const {
        return operation;
    }
};

kwaque::runtime::file_path path_of(const std::filesystem::path& path) {
    auto made = kwaque::runtime::file_path::make(path.string());
    if (!made) {
        std::terminate();
    }
    return std::move(*made);
}

} // namespace

SEASTAR_TEST_CASE(production_file_system_runs_shared_capability_contract) {
    return seastar::tmp_dir::do_with(
      kwaque::runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          kwaque::runtime::production::file_system files;
          co_await kwaque::runtime::testing::run_file_system_contract(
            files,
            path_of(directory.get_path() / "capabilities"),
            native_file_driver{});
      });
}

// The host's file system and device decide the answer; the contract holds
// for either.
SEASTAR_TEST_CASE(production_file_system_runs_shared_write_zeroes_contract) {
    return seastar::tmp_dir::do_with(
      kwaque::runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          kwaque::runtime::production::file_system files;
          static_cast<void>(
            co_await kwaque::runtime::testing::run_write_zeroes_contract(
              files,
              path_of(directory.get_path() / "zeroes"),
              native_file_driver{}));
      });
}

SEASTAR_TEST_CASE(production_file_system_creates_opens_stats_and_reopens) {
    return seastar::tmp_dir::do_with(
      kwaque::runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          kwaque::runtime::production::file_system file_system;
          const auto nested = (directory.get_path() / "nested/data");
          const auto file_path = nested / "owner.data";

          const auto created = co_await file_system.create_directories(
            path_of(nested));
          const auto directory_exists = co_await file_system.exists(
            path_of(nested));
          const auto directory_status = co_await file_system.stat(
            path_of(nested));
          auto opened = co_await file_system.open(
            path_of(file_path),
            {.access = kwaque::runtime::file_access::read_write,
             .create = true,
             .exclusive = true,
             .truncate = false,
             .permissions = 0600U});

          const auto exercise = [&] -> seastar::future<> {
              BOOST_REQUIRE(created.has_value());
              BOOST_REQUIRE(directory_exists.has_value());
              BOOST_CHECK(*directory_exists);
              BOOST_REQUIRE(directory_status.has_value());
              BOOST_CHECK(
                directory_status->kind
                == kwaque::runtime::file_kind::directory);
              BOOST_REQUIRE(opened.has_value());

              const auto second_open = co_await file_system.open(
                path_of(file_path),
                {.access = kwaque::runtime::file_access::read_write,
                 .create = true,
                 .exclusive = true,
                 .truncate = false,
                 .permissions = 0600U});
              BOOST_REQUIRE(!second_open.has_value());
              BOOST_CHECK(
                second_open.error().code() == kwaque::errc::already_exists);

              const auto flushed = co_await opened->flush();
              const auto closed = co_await opened->close();
              BOOST_REQUIRE(flushed.has_value());
              BOOST_REQUIRE(closed.has_value());

              auto reopened = co_await file_system.open(
                path_of(file_path),
                {.access = kwaque::runtime::file_access::read_only});
              BOOST_REQUIRE(reopened.has_value());
              const auto reopened_closed = co_await reopened->close();
              BOOST_REQUIRE(reopened_closed.has_value());
              BOOST_CHECK(
                file_system.statistics()
                == (kwaque::runtime::operation_statistics_snapshot{
                  .active = 0,
                  .accepted = 9,
                  .completed = 9,
                }));
          };
          co_await exercise().finally([&opened] {
              if (opened) {
                  return opened->close().then(
                    kwaque::runtime::testing::require_cleanup);
              }
              return seastar::make_ready_future<>();
          });
          co_return;
      });
}

SEASTAR_TEST_CASE(
  production_file_retains_statistics_after_factory_destruction) {
    return seastar::tmp_dir::do_with(
      kwaque::runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          std::optional<kwaque::runtime::file> opened;
          {
              kwaque::runtime::production::file_system file_system;
              auto result = co_await file_system.open(
                path_of((directory.get_path() / "retained.data")),
                {.access = kwaque::runtime::file_access::read_write,
                 .create = true,
                 .permissions = 0600U});
              BOOST_REQUIRE(result.has_value());
              opened.emplace(std::move(*result));
          }

          const auto exercise = [&opened] -> seastar::future<> {
              const auto size = co_await opened->size();
              BOOST_REQUIRE(size.has_value());
              BOOST_CHECK_EQUAL(*size, 0U);
              const auto closed = co_await opened->close();
              BOOST_REQUIRE(closed.has_value());
              BOOST_CHECK(
                opened->statistics()
                == (kwaque::runtime::operation_statistics_snapshot{
                  .active = 0,
                  .accepted = 3,
                  .completed = 3,
                }));
          };
          co_await exercise().finally([&opened] {
              return opened->close().then(
                kwaque::runtime::testing::require_cleanup);
          });
          opened.reset();
          co_return;
      });
}

SEASTAR_TEST_CASE(
  production_file_system_lists_incrementally_and_bounds_results) {
    return seastar::tmp_dir::do_with(
      kwaque::runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          kwaque::runtime::production::file_system file_system;
          std::filesystem::create_directories(
            (directory.get_path() / "tree/subdir"));
          std::ofstream((directory.get_path() / "tree/a")) << "a";
          std::ofstream((directory.get_path() / "tree/bb")) << "b";
          std::filesystem::create_symlink(
            "a", (directory.get_path() / "tree/link"));

          auto listing = co_await file_system.list(
            path_of((directory.get_path() / "tree")),
            {.maximum_entries = kwaque::item_count{4},
             .maximum_name_bytes = kwaque::byte_count{64}});
          BOOST_REQUIRE(listing.has_value());
          BOOST_CHECK_EQUAL(listing->entries().size(), 4U);
          const auto link = std::find_if(
            listing->entries().begin(),
            listing->entries().end(),
            [](const kwaque::runtime::directory_entry& entry) {
                return entry.name.value() == "link";
            });
          BOOST_REQUIRE(link != listing->entries().end());
          BOOST_CHECK(link->kind == kwaque::runtime::file_kind::other);

          const auto count_limited = co_await file_system.list(
            path_of((directory.get_path() / "tree")),
            {.maximum_entries = kwaque::item_count{2},
             .maximum_name_bytes = kwaque::byte_count{64}});
          BOOST_REQUIRE(!count_limited.has_value());
          BOOST_CHECK(
            count_limited.error().code() == kwaque::errc::resource_exhausted);

          const auto bytes_limited = co_await file_system.list(
            path_of((directory.get_path() / "tree")),
            {.maximum_entries = kwaque::item_count{4},
             .maximum_name_bytes = kwaque::byte_count{3}});
          BOOST_REQUIRE(!bytes_limited.has_value());
          BOOST_CHECK(
            bytes_limited.error().code() == kwaque::errc::resource_exhausted);
          co_return;
      });
}

SEASTAR_TEST_CASE(production_file_system_maps_missing_nonempty_and_rename) {
    return seastar::tmp_dir::do_with(
      kwaque::runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          kwaque::runtime::production::file_system file_system;
          const auto source = (directory.get_path() / "source");
          const auto destination = (directory.get_path() / "destination");
          const auto nonempty = (directory.get_path() / "nonempty");
          std::ofstream(source) << "source";
          std::ofstream(destination) << "destination";
          std::filesystem::create_directories(nonempty);
          std::ofstream(nonempty / "child") << "child";

          const auto missing = co_await file_system.stat(
            path_of((directory.get_path() / "missing")));
          BOOST_REQUIRE(!missing.has_value());
          BOOST_CHECK(missing.error().code() == kwaque::errc::not_found);

          const auto nonempty_remove = co_await file_system.remove_directory(
            path_of(nonempty));
          BOOST_REQUIRE(!nonempty_remove.has_value());
          BOOST_CHECK(
            nonempty_remove.error().code()
            == kwaque::errc::directory_not_empty);

          const auto renamed = co_await file_system.rename(
            path_of(source), path_of(destination));
          BOOST_REQUIRE(renamed.has_value());
          const auto source_exists = co_await file_system.exists(
            path_of(source));
          const auto destination_exists = co_await file_system.exists(
            path_of(destination));
          BOOST_REQUIRE(source_exists.has_value());
          BOOST_REQUIRE(destination_exists.has_value());
          BOOST_CHECK(!*source_exists);
          BOOST_CHECK(*destination_exists);

          const auto synced = co_await file_system.sync_directory(
            path_of((directory.get_path() / ".")));
          BOOST_REQUIRE(synced.has_value());

          const auto missing_sync = co_await file_system.sync_directory(
            path_of((directory.get_path() / "missing-directory")));
          BOOST_REQUIRE(!missing_sync.has_value());
          BOOST_CHECK(missing_sync.error().code() == kwaque::errc::not_found);

          const auto child_removed = co_await file_system.remove_file(
            path_of(nonempty / "child"));
          const auto directory_removed = co_await file_system.remove_directory(
            path_of(nonempty));
          BOOST_REQUIRE(child_removed.has_value());
          BOOST_REQUIRE(directory_removed.has_value());
          co_return;
      });
}

SEASTAR_TEST_CASE(production_file_system_maps_object_kind_mismatches) {
    return seastar::tmp_dir::do_with(
      kwaque::runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          kwaque::runtime::production::file_system file_system;
          const auto directory_path = (directory.get_path() / "directory");
          const auto regular_path = (directory.get_path() / "regular");
          std::filesystem::create_directories(directory_path);
          std::ofstream(regular_path) << "data";

          auto opened_directory = co_await file_system.open(
            path_of(directory_path),
            {.access = kwaque::runtime::file_access::write_only});
          if (opened_directory) {
              const auto closed = co_await opened_directory->close();
              BOOST_REQUIRE(closed.has_value());
          }
          BOOST_REQUIRE(!opened_directory.has_value());
          BOOST_CHECK(
            opened_directory.error().code() == kwaque::errc::is_a_directory);

          const auto wrong_directory = co_await file_system.remove_directory(
            path_of(regular_path));
          BOOST_REQUIRE(!wrong_directory.has_value());
          BOOST_CHECK(
            wrong_directory.error().code() == kwaque::errc::not_a_directory);
          BOOST_CHECK(std::filesystem::exists(regular_path));
          const auto wrong_file = co_await file_system.remove_file(
            path_of(directory_path));
          BOOST_REQUIRE(!wrong_file.has_value());
          BOOST_CHECK(
            wrong_file.error().code() == kwaque::errc::is_a_directory);
          BOOST_CHECK(std::filesystem::exists(directory_path));
          const auto absent = directory.get_path() / "missing";
          const auto same_missing = co_await file_system.rename(
            path_of(absent), path_of(absent));
          BOOST_REQUIRE(!same_missing.has_value());
          BOOST_CHECK(same_missing.error().code() == kwaque::errc::not_found);
          const auto symlink = directory.get_path() / "link";
          std::filesystem::create_symlink(regular_path, symlink);
          const auto unlinked = co_await file_system.remove_file(
            path_of(symlink));
          BOOST_REQUIRE(unlinked.has_value());
          BOOST_CHECK(std::filesystem::exists(regular_path));

          const auto listed_file = co_await file_system.list(
            path_of(regular_path), {});
          BOOST_REQUIRE(!listed_file.has_value());
          BOOST_CHECK(
            listed_file.error().code() == kwaque::errc::not_a_directory);
          co_return;
      });
}

SEASTAR_TEST_CASE(production_file_system_maps_permission_denied) {
    return seastar::tmp_dir::do_with(
      kwaque::runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          kwaque::runtime::production::file_system file_system;
          const auto restricted = (directory.get_path() / "restricted");
          std::filesystem::create_directories(restricted);
          std::ofstream(restricted / "entry") << "data";
          std::filesystem::permissions(
            restricted, std::filesystem::perms::none);

          const auto exercise = [&] -> seastar::future<> {
              const auto denied = co_await file_system.list(
                path_of(restricted), {});
              if (::geteuid() == 0) {
                  BOOST_REQUIRE(denied.has_value());
              } else {
                  BOOST_REQUIRE(!denied.has_value());
                  BOOST_CHECK(
                    denied.error().code() == kwaque::errc::permission_denied);
              }
          };
          co_await exercise().finally([&restricted] {
              return seastar::chmod(
                restricted.string(),
                seastar::file_permissions::user_permissions);
          });
          co_return;
      });
}

SEASTAR_TEST_CASE(
  production_space_samples_native_statvfs_and_reports_missing_path) {
    return seastar::tmp_dir::do_with(
      kwaque::runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          kwaque::runtime::production::file_system files;
          const auto native = co_await seastar::engine().statvfs(
            directory.get_path().string());
          const auto sample = co_await files.space(
            path_of(directory.get_path()));
          BOOST_REQUIRE(sample.has_value());
          BOOST_CHECK_EQUAL(
            sample->capacity().value(), native.f_frsize * native.f_blocks);
          BOOST_CHECK(sample->available() <= sample->free());
          BOOST_CHECK(sample->free() <= sample->capacity());
          BOOST_CHECK_EQUAL(
            sample->read_only(), (native.f_flag & ST_RDONLY) != 0);
          // Free/available may change between calls on a shared filesystem.
          const auto missing = co_await files.space(
            path_of(directory.get_path() / "missing/child"));
          BOOST_REQUIRE(!missing);
          BOOST_CHECK(missing.error().code() == kwaque::errc::not_found);
          BOOST_CHECK_EQUAL(files.statistics().active, 0U);
          BOOST_CHECK_EQUAL(files.statistics().completed, 2U);
      });
}

SEASTAR_TEST_CASE(production_space_preserves_permission_failure) {
    if (::geteuid() == 0) co_return; // Root may bypass directory permissions.
    co_await seastar::tmp_dir::do_with(
      kwaque::runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          const auto denied = directory.get_path() / "denied";
          std::filesystem::create_directories(denied / "child");
          auto restore = seastar::defer([&denied] noexcept {
              std::error_code ignored;
              std::filesystem::permissions(
                denied, std::filesystem::perms::owner_all, ignored);
          });
          std::filesystem::permissions(denied, std::filesystem::perms::none);
          kwaque::runtime::production::file_system files;
          const auto failed = co_await files.space(path_of(denied / "child"));
          BOOST_REQUIRE(!failed);
          BOOST_CHECK(failed.error().code() == kwaque::errc::permission_denied);
          BOOST_CHECK_EQUAL(files.statistics().active, 0U);
      });
}

SEASTAR_TEST_CASE(
  production_directory_cursor_joins_pending_read_and_classifies_links) {
    return seastar::tmp_dir::do_with(
      kwaque::runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          std::filesystem::create_symlink(
            "missing", directory.get_path() / "link");
          kwaque::runtime::production::file_system files;
          auto opened = co_await files.open_directory(
            path_of(directory.get_path()));
          BOOST_REQUIRE(opened.has_value());
          auto pending = opened->next({});
          auto moved = std::move(*opened);
          auto closing = moved.close();
          auto closed = co_await std::move(closing);
          auto page = co_await std::move(pending);
          BOOST_REQUIRE(closed.has_value());
          BOOST_REQUIRE(page.has_value());
          BOOST_REQUIRE_EQUAL(page->entries().size(), 1U);
          BOOST_CHECK_EQUAL(page->entries().front().name.value(), "link");
          BOOST_CHECK(
            page->entries().front().kind == kwaque::runtime::file_kind::other);
      });
}

SEASTAR_TEST_CASE(production_directory_cursor_can_close_before_first_next) {
    return seastar::tmp_dir::do_with(
      kwaque::runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          kwaque::runtime::production::file_system files;
          for (std::size_t count = 0; count < 80; ++count) {
              auto opened = co_await files.open_directory(
                path_of(directory.get_path()));
              BOOST_REQUIRE(opened.has_value());
              auto closed = co_await opened->close();
              BOOST_REQUIRE(closed.has_value());
          }
      });
}

// A directory kept open to be synced takes no listing slot.
SEASTAR_TEST_CASE(
  production_directory_cursor_takes_its_slot_with_the_first_page) {
    return seastar::tmp_dir::do_with(
      kwaque::runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          constexpr std::size_t listing = 64;
          kwaque::runtime::production::file_system files;
          std::vector<kwaque::runtime::production::directory_cursor> held;
          std::vector<std::optional<kwaque::runtime::directory_page>> pages(
            listing);
          held.reserve(listing + 2);
          std::exception_ptr failure;
          try {
              for (std::size_t count = 0; count != listing + 2; ++count) {
                  auto opened = co_await files.open_directory(
                    path_of(directory.get_path()));
                  BOOST_REQUIRE(opened.has_value());
                  held.push_back(std::move(*opened));
                  BOOST_REQUIRE((co_await held.back().sync()).has_value());
              }
              for (std::size_t count = 0; count != listing; ++count) {
                  auto page = co_await held[count].next({});
                  BOOST_REQUIRE(page.has_value());
                  pages[count].emplace(std::move(*page));
              }
              auto refused = co_await held[listing].next({});
              BOOST_REQUIRE(!refused.has_value());
              BOOST_CHECK(refused.error().code() == kwaque::errc::queue_full);
              BOOST_CHECK((co_await held[listing].sync()).has_value());
              BOOST_REQUIRE((co_await held[0].close()).has_value());
              BOOST_CHECK(!(co_await held[listing].next({})).has_value());
              pages[0].reset();
              BOOST_CHECK((co_await held[listing].next({})).has_value());
          } catch (...) {
              failure = std::current_exception();
          }
          pages.clear();
          for (auto& cursor : held) {
              auto closed = co_await cursor.close();
              if (!failure && !closed.has_value())
                  failure = std::make_exception_ptr(
                    std::runtime_error("a directory cursor did not close"));
          }
          if (failure) std::rethrow_exception(failure);
      });
}

SEASTAR_TEST_CASE(
  production_directory_cursor_crosses_native_buffers_with_small_pages) {
    return seastar::tmp_dir::do_with(
      kwaque::runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          for (std::size_t index = 0; index < 600; ++index)
              std::ofstream(
                directory.get_path()
                / (std::string(64, 'n') + std::to_string(index)))
                << "";
          kwaque::runtime::production::file_system files;
          auto opened = co_await files.open_directory(
            path_of(directory.get_path()));
          BOOST_REQUIRE(opened.has_value());
          std::set<std::string> names;
          std::exception_ptr failure;
          try {
              bool end = false;
              for (std::size_t pages = 0; !end; ++pages) {
                  BOOST_REQUIRE_LT(pages, 100U);
                  auto page = co_await opened->next(
                    {.maximum_entries = kwaque::item_count{17},
                     .maximum_name_bytes = kwaque::byte_count{1_KiB}});
                  BOOST_REQUIRE(page.has_value());
                  BOOST_CHECK_LE(page->entries().size(), 17U);
                  std::size_t bytes = 0;
                  for (const auto& entry : page->entries()) {
                      bytes += entry.name.value().size();
                      BOOST_CHECK(names.insert(entry.name.value()).second);
                  }
                  BOOST_CHECK_LE(bytes, 1024U);
                  end = page->end();
              }
          } catch (...) {
              failure = std::current_exception();
          }
          const auto closed = co_await opened->close();
          if (failure) std::rethrow_exception(failure);
          BOOST_REQUIRE(closed.has_value());
          BOOST_CHECK_EQUAL(names.size(), 600U);
      });
}

SEASTAR_TEST_CASE(
  production_directory_cursor_open_allocation_failure_releases_admission) {
    return seastar::tmp_dir::do_with(
      kwaque::runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          kwaque::runtime::production::file_system files;
#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
          auto directory_path = path_of(directory.get_path());
          auto& injector = seastar::memory::local_failure_injector();
          injector.fail_after(0);
          auto opening = files.open_directory(std::move(directory_path));
          const bool injected = injector.failed();
          injector.cancel();
          bool allocation_failure = false;
          try {
              auto opened = co_await std::move(opening);
              if (opened) static_cast<void>(co_await opened->close());
          } catch (const std::bad_alloc&) {
              allocation_failure = true;
          }
          BOOST_CHECK(injected && allocation_failure);
#endif
          std::optional<kwaque::runtime::production::directory_cursor> retained;
          {
              kwaque::runtime::production::file_system temporary;
              auto opened = co_await temporary.open_directory(
                path_of(directory.get_path()));
              BOOST_REQUIRE(opened.has_value());
              retained.emplace(std::move(*opened));
          }
          auto page = co_await retained->next({});
          auto closed = co_await retained->close();
          BOOST_REQUIRE(page.has_value());
          BOOST_CHECK(page->end());
          BOOST_REQUIRE(closed.has_value());
          auto reopened = co_await files.open_directory(
            path_of(directory.get_path()));
          BOOST_REQUIRE(reopened.has_value());
          BOOST_REQUIRE((co_await reopened->close()).has_value());
      });
}

SEASTAR_TEST_CASE(
  production_file_system_forgets_removed_and_renamed_directories) {
    return seastar::tmp_dir::do_with(
      kwaque::runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          kwaque::runtime::production::file_system files;
          const auto root = directory.get_path() / "verified";
          std::filesystem::create_directories(root / "a" / "b");
          std::filesystem::create_directories(root / "ab");
          std::filesystem::create_directories(root / "empty");
          const auto name = [](const std::filesystem::path& path) {
              return path.string();
          };
          BOOST_CHECK(!files.verified_directory(name(root / "a")));
          for (const auto& path : {root / "a", root / "a" / "b", root / "ab"})
              files.remember_directory(name(path));
          BOOST_CHECK(files.verified_directory(name(root / "a")));
          BOOST_CHECK(files.verified_directory(name(root / "a" / "b")));

          // A rename forgets its source and everything below it, never a
          // sibling that only shares a name prefix.
          BOOST_REQUIRE(
            (co_await files.rename(path_of(root / "a"), path_of(root / "c")))
              .has_value());
          BOOST_CHECK(!files.verified_directory(name(root / "a")));
          BOOST_CHECK(!files.verified_directory(name(root / "a" / "b")));
          BOOST_CHECK(files.verified_directory(name(root / "ab")));

          // So does a rename's destination, and a removed directory.
          BOOST_REQUIRE((co_await files.rename(
                           path_of(root / "empty"), path_of(root / "ab")))
                          .has_value());
          BOOST_CHECK(!files.verified_directory(name(root / "ab")));
          files.remember_directory(name(root / "c"));
          files.remember_directory(name(root / "c" / "b"));
          BOOST_REQUIRE(
            (co_await files.remove_directory(path_of(root / "c" / "b")))
              .has_value());
          BOOST_CHECK(!files.verified_directory(name(root / "c" / "b")));
          BOOST_CHECK(files.verified_directory(name(root / "c")));

          // Bounded: an overlong path is never remembered.
          const auto overlong = "/" + std::string(300, 'x');
          files.remember_directory(overlong);
          BOOST_CHECK(!files.verified_directory(overlong));
          for (int i = 0; i < 1000; ++i) {
              const auto path = name(root / ("d" + std::to_string(i)));
              files.remember_directory(path);
              BOOST_CHECK(files.verified_directory(path));
          }
          co_return;
      });
}

#if !__has_feature(address_sanitizer)                                          \
  && !__has_feature(undefined_behavior_sanitizer)
namespace {
// Makes a call with no descriptor to be had: the soft open-file limit is
// lowered to the lowest free one until the call ends.
struct without_descriptors final {
    template<typename Call>
    auto operator()(Call call) const {
        struct ::rlimit kept{};
        BOOST_REQUIRE_EQUAL(::getrlimit(RLIMIT_NOFILE, &kept), 0);
        const int lowest = ::dup(0);
        BOOST_REQUIRE_GE(lowest, 0);
        ::close(lowest);
        struct ::rlimit lowered = kept;
        lowered.rlim_cur = static_cast<rlim_t>(lowest);
        BOOST_REQUIRE_EQUAL(::setrlimit(RLIMIT_NOFILE, &lowered), 0);
        return call().finally([kept] { ::setrlimit(RLIMIT_NOFILE, &kept); });
    }
};
} // namespace
#endif

SEASTAR_TEST_CASE(production_file_system_runs_shared_descriptor_clock) {
#if __has_feature(address_sanitizer)                                           \
  || __has_feature(undefined_behavior_sanitizer)
    // The sanitizer's type checks open a pipe to probe memory and abort
    // without a descriptor. The simulated file system runs the contract in
    // this build.
    BOOST_TEST_MESSAGE("a sanitizer needs the descriptors this case takes");
    return seastar::make_ready_future<>();
#else
    return seastar::tmp_dir::do_with(
      kwaque::runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          kwaque::runtime::production::file_system files;
          co_await kwaque::runtime::testing::run_descriptor_clock_contract(
            files,
            path_of(directory.get_path() / "descriptors"),
            native_file_driver{},
            without_descriptors{});
      });
#endif
}

namespace {
// A watch's clock, which is read once as each operation enters a flight.
thread_local std::uint64_t flights_entered = 0;
kwaque::runtime::monotonic_time counting_clock() noexcept {
    return kwaque::runtime::monotonic_time{++flights_entered};
}
} // namespace

// Making directories looks for the parts that are there first, and looking is
// in no device's flight: a root that is there already enters none.
SEASTAR_TEST_CASE(production_file_system_flies_only_the_directories_it_makes) {
    return seastar::tmp_dir::do_with(
      kwaque::runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          kwaque::runtime::file_flight_stamp stamp;
          kwaque::runtime::production::file_system files;
          const auto root = path_of(directory.get_path());
          BOOST_REQUIRE(files.watch_device(root, {&counting_clock, &stamp}));
          const auto nested = path_of(directory.get_path() / "a" / "b");
          flights_entered = 0;
          BOOST_REQUIRE(co_await files.create_directories(root));
          BOOST_CHECK_EQUAL(flights_entered, 0U);
          BOOST_REQUIRE(co_await files.create_directories(nested));
          BOOST_CHECK_EQUAL(flights_entered, 1U);
          BOOST_CHECK(
            std::filesystem::is_directory(directory.get_path() / "a" / "b"));
          BOOST_REQUIRE(co_await files.create_directories(nested));
          BOOST_CHECK_EQUAL(flights_entered, 1U);
          BOOST_CHECK_EQUAL(
            stamp.start.load(), kwaque::runtime::no_file_operation_in_flight);
      });
}

// A synced directory, by its path or through a cursor, is its device's
// progress; what makes, renames or removes a name is answered before the
// device is asked.
SEASTAR_TEST_CASE(production_file_system_tells_progress_by_its_syncs) {
    return seastar::tmp_dir::do_with(
      kwaque::runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          kwaque::runtime::file_flight_stamp stamp;
          kwaque::runtime::production::file_system files;
          const auto root = path_of(directory.get_path());
          BOOST_REQUIRE(files.watch_device(root, {&counting_clock, &stamp}));
          const auto made = path_of(directory.get_path() / "a");
          const auto renamed = path_of(directory.get_path() / "b");
          BOOST_REQUIRE(co_await files.create_directories(made));
          BOOST_REQUIRE(co_await files.rename(made, renamed));
          BOOST_CHECK(!co_await files.sync_directory(made));
          BOOST_CHECK_EQUAL(stamp.progress.load(), 0U);
          BOOST_REQUIRE(co_await files.sync_directory(root));
          BOOST_CHECK_EQUAL(stamp.progress.load(), 1U);
          auto cursor = co_await files.open_directory(root);
          BOOST_REQUIRE(cursor.has_value());
          BOOST_CHECK(co_await cursor->sync());
          BOOST_CHECK(co_await cursor->close());
          BOOST_CHECK_EQUAL(stamp.progress.load(), 2U);
          BOOST_REQUIRE(co_await files.remove_directory(renamed));
          BOOST_CHECK_EQUAL(stamp.progress.load(), 2U);
          BOOST_CHECK_EQUAL(
            stamp.start.load(), kwaque::runtime::no_file_operation_in_flight);
      });
}
