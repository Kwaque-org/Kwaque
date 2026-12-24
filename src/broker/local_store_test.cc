#include "src/base/units.h"
#include "src/broker/device_lock_test_support.h"
#include "src/broker/pid_file.h"
#include "src/broker/start_verdict.h"
#include "src/broker/storage_directories.h"
#include "src/bytes/allocation_profile.h"
#include "src/resource/resource_registry.h"
#include "src/runtime/file_error.h"
#include "src/runtime/production/file.h"
#include "src/runtime/testing/test_directory.h"
#include "src/storage/tests/local_store_contract.h"

#include <seastar/core/memory.hh>
#include <seastar/core/seastar.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/tmp_file.hh>

#include <boost/test/unit_test.hpp>

#include <array>
#include <cstddef>
#include <filesystem>
#include <fstream>
#include <span>
#include <unistd.h>
#include <utility>
#include <vector>

namespace {
using namespace kwaque;
using storage::testing::store_contract::take;
struct native_driver final {
    template<typename T>
    seastar::future<T> lifecycle(seastar::future<T> operation) const {
        return operation;
    }
};
} // namespace
SEASTAR_TEST_CASE(local_store_native_bootstrap_and_control) {
    auto config = resource::resource_config::from_total_memory(
                    byte_count{seastar::memory::stats().total_memory()})
                    .value();
    resource::resource_registry registry;
    co_await registry.start(config);
    resource::resource_manager manager{registry.handles()};
    std::exception_ptr first;
    try {
        co_await manager.start();
        co_await seastar::tmp_dir::do_with(
          runtime::testing::test_directory_template(),
          seastar::coroutine::lambda(
            [&manager](seastar::tmp_dir& directory) -> seastar::future<> {
                const auto root = directory.get_path() / "store";
                co_await seastar::recursive_touch_directory(root.string());
                const auto status = co_await seastar::file_stat(
                  root.string(), seastar::follow_symlink::no);
                const auto spec
                  = storage::testing::store_contract::specification(
                    take(runtime::file_path::make(root.string())),
                    {status.device_id, status.inode_number});
                const std::array specs{spec};
                broker::pid_file primary{root / "kwaque.pid"};
                const std::array<const broker::pid_file*, 1> borrowed{&primary};
                const auto locks = broker::testing::lock_specs(specs);
                auto locked = co_await broker::storage_directories::lock(
                  locks, borrowed, nullptr);
                BOOST_REQUIRE(!locked.failed[0]);
                auto ownership = std::move(locked.held);
                bool contended = false;
                try {
                    static_cast<void>(
                      co_await broker::storage_directories::lock(
                        locks, {}, nullptr));
                } catch (const broker::pid_file_locked&) {
                    contended = true;
                }
                BOOST_REQUIRE(contended);
                runtime::production::file_system files;
                storage::workload_budget budget{
                  manager.acquire_workload(resource::workload_class::metadata),
                  {.tasks = 16, .bytes = byte_count{8_MiB}, .handles = 32},
                  bytes::charge};
                co_await storage::testing::store_contract::exercise(
                  files, *ownership, spec, budget, native_driver{});
                BOOST_CHECK_EQUAL(budget.snapshot().tasks, 0U);
                BOOST_CHECK_EQUAL(budget.snapshot().bytes, 0U);
                BOOST_CHECK_EQUAL(budget.snapshot().handles, 0U);
                // Another directory at the root, as another mount puts there,
                // and none at all: the device that was locked is gone, with
                // the one code every report of it has. It says nothing of the
                // store it held.
                std::filesystem::rename(root, directory.get_path() / "moved");
                for (const bool replaced : {true, false}) {
                    if (replaced)
                        std::filesystem::create_directory(root);
                    else
                        std::filesystem::remove(root);
                    const auto gone = co_await ownership->validate(spec);
                    BOOST_REQUIRE(!gone);
                    BOOST_CHECK(gone.error().code() == errc::io_failure);
                    BOOST_CHECK(
                      runtime::file_detail(gone.error())
                      == runtime::file_failure_detail::device_gone);
                }
                // A spec of no root it locked is its caller's fault.
                auto other = spec;
                other.root = take(
                  runtime::file_path::make(
                    (directory.get_path() / "moved").string()));
                const auto unknown = co_await ownership->validate(other);
                BOOST_REQUIRE(!unknown);
                BOOST_CHECK(unknown.error().code() == errc::wrong_context);
            }));
    } catch (...) {
        first = std::current_exception();
    }
    co_await manager.stop();
    co_await registry.stop();
    if (first) std::rethrow_exception(first);
}

SEASTAR_TEST_CASE(local_store_native_found_identity) {
    auto config = resource::resource_config::from_total_memory(
                    byte_count{seastar::memory::stats().total_memory()})
                    .value();
    resource::resource_registry registry;
    co_await registry.start(config);
    resource::resource_manager manager{registry.handles()};
    std::exception_ptr first;
    try {
        co_await manager.start();
        co_await seastar::tmp_dir::do_with(
          runtime::testing::test_directory_template(),
          seastar::coroutine::lambda(
            [&manager](seastar::tmp_dir& directory) -> seastar::future<> {
                const auto root = directory.get_path() / "store";
                const auto spare = directory.get_path() / "spare";
                co_await seastar::recursive_touch_directory(root.string());
                co_await seastar::recursive_touch_directory(spare.string());
                const auto status = co_await seastar::file_stat(
                  root.string(), seastar::follow_symlink::no);
                auto spec = storage::testing::store_contract::specification(
                  take(runtime::file_path::make(root.string())),
                  {status.device_id, status.inode_number});
                spec.broker_entries = {
                  take(runtime::file_name::make("crash_reports")),
                  take(runtime::file_name::make(".kwaque-crash-loop"))};
                auto ownership = co_await broker::testing::locked_devices(
                  std::span{&spec, 1});
                runtime::production::file_system files;
                storage::workload_budget budget{
                  manager.acquire_workload(resource::workload_class::metadata),
                  {.tasks = 16, .bytes = byte_count{8_MiB}, .handles = 32},
                  bytes::charge};
                co_await storage::testing::store_contract::found_identity(
                  files,
                  *ownership,
                  spec,
                  take(runtime::file_path::make(spare.string())),
                  budget,
                  native_driver{});
                BOOST_CHECK_EQUAL(budget.snapshot().tasks, 0U);
                BOOST_CHECK_EQUAL(budget.snapshot().bytes, 0U);
                BOOST_CHECK_EQUAL(budget.snapshot().handles, 0U);
            }));
    } catch (...) {
        first = std::current_exception();
    }
    co_await manager.stop();
    co_await registry.stop();
    if (first) std::rethrow_exception(first);
}

SEASTAR_TEST_CASE(
  local_store_native_rejects_aliased_and_wrong_devices_before_locking) {
    co_await seastar::tmp_dir::do_with(
      runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          const auto a = directory.get_path() / "a";
          const auto b = directory.get_path() / "b";
          co_await seastar::recursive_touch_directory(a.string());
          std::filesystem::create_directory_symlink(a, b);
          auto status = co_await seastar::file_stat(a.string());
          auto primary = storage::testing::store_contract::specification(
            take(runtime::file_path::make(a.string())),
            {status.device_id, status.inode_number});
          auto alias = storage::testing::store_contract::specification(
            take(runtime::file_path::make(b.string())),
            {status.device_id, status.inode_number},
            0x44,
            storage::local_device_role::data);
          const auto refused = [&a](
                                 std::vector<storage::local_device_spec> specs,
                                 std::size_t failing) -> seastar::future<> {
              const auto wanted = broker::testing::lock_specs(specs);
              const auto locks = co_await broker::storage_directories::lock(
                wanted, {}, nullptr);
              BOOST_CHECK(locks.held == nullptr);
              BOOST_REQUIRE(locks.failed[failing].has_value());
              BOOST_CHECK(
                locks.failed[failing]->at == broker::start_call::root);
              BOOST_CHECK(
                locks.failed[failing]->error.code() == errc::wrong_context);
              BOOST_CHECK(!std::filesystem::exists(a / "kwaque.pid"));
          };
          co_await refused({primary, alias}, 1);
          primary.directory.inode ^= 1;
          co_await refused({primary}, 0);
      });
}

namespace {
// A device root made under `directory`, with a marker configured.
seastar::future<broker::device_lock_spec>
lock_spec(const std::filesystem::path& root) {
    std::filesystem::create_directories(root);
    const auto status = co_await seastar::file_stat(
      root.string(), seastar::follow_symlink::no);
    co_return broker::device_lock_spec{
      take(runtime::file_path::make(root.string())),
      {status.device_id, status.inode_number},
      take(runtime::file_name::make("mounted"))};
}
bool pid_file_at(const broker::device_lock_spec& spec) {
    return std::filesystem::exists(
      std::filesystem::path{spec.root.value()} / "kwaque.pid");
}
} // namespace

// One device that is not what the configuration names leaves every device
// without a PID file; one that failed leaves the others locked, and is told
// with the call that failed.
SEASTAR_TEST_CASE(storage_directories_tell_each_device_they_could_not_lock) {
    co_await seastar::tmp_dir::do_with(
      runtime::testing::test_directory_template(),
      [](seastar::tmp_dir& directory) -> seastar::future<> {
          const auto a = directory.get_path() / "a";
          const auto b = directory.get_path() / "b";
          const std::array specs{co_await lock_spec(a), co_await lock_spec(b)};
          std::ofstream{a / "mounted"}.close();
          const auto lock = [&specs] {
              return broker::storage_directories::lock(specs, {}, nullptr);
          };
          const auto told = [](
                              const broker::device_locks& locks,
                              broker::start_call at,
                              errc code) {
              BOOST_CHECK(!locks.failed[0]);
              BOOST_REQUIRE(locks.failed[1].has_value());
              BOOST_CHECK(locks.failed[1]->at == at);
              BOOST_CHECK(locks.failed[1]->error.code() == code);
          };
          {
              const auto locks = co_await lock();
              told(locks, broker::start_call::mount_marker, errc::not_found);
              BOOST_CHECK(locks.held == nullptr);
              BOOST_CHECK(!pid_file_at(specs[0]) && !pid_file_at(specs[1]));
          }
          std::filesystem::create_directory(b / "mounted");
          {
              const auto locks = co_await lock();
              told(
                locks, broker::start_call::mount_marker, errc::wrong_context);
              BOOST_CHECK(locks.held == nullptr);
          }
          std::filesystem::remove(b / "mounted");
          std::ofstream{b / "mounted"}.close();
          // What is at its PID file's path is no file of its own.
          std::filesystem::create_symlink(a / "mounted", b / "kwaque.pid");
          {
              const auto locks = co_await lock();
              told(locks, broker::start_call::lock, errc::wrong_context);
              BOOST_CHECK(locks.held != nullptr && pid_file_at(specs[0]));
          }
          BOOST_CHECK(!pid_file_at(specs[0]));
          std::filesystem::remove(b / "kwaque.pid");
          if (::geteuid() != 0) {
              std::filesystem::permissions(b, std::filesystem::perms{0600});
              const auto locks = co_await lock();
              std::filesystem::permissions(b, std::filesystem::perms{0700});
              told(
                locks,
                broker::start_call::mount_marker,
                errc::permission_denied);
              BOOST_REQUIRE(locks.held != nullptr);
              BOOST_CHECK(pid_file_at(specs[0]) && !pid_file_at(specs[1]));
          }
          // A lock another process holds is no device's failure.
          {
              const broker::pid_file other{b / "kwaque.pid"};
              BOOST_CHECK_THROW(
                static_cast<void>(co_await lock()), broker::pid_file_locked);
              BOOST_CHECK(!pid_file_at(specs[0]));
          }
          // Both, and their files stay for the next start once a store was
          // opened there.
          for (const bool kept : {false, true}) {
              {
                  const auto locks = co_await lock();
                  BOOST_REQUIRE(!locks.failed[0] && !locks.failed[1]);
                  if (kept) locks.held->keep_files();
              }
              BOOST_CHECK_EQUAL(pid_file_at(specs[0]), kept);
              BOOST_CHECK_EQUAL(pid_file_at(specs[1]), kept);
          }
          // A file an earlier start left stays whatever this start's end,
          // here one that opened no store.
          {
              const auto locks = co_await lock();
              BOOST_REQUIRE(!locks.failed[0] && !locks.failed[1]);
          }
          BOOST_CHECK(pid_file_at(specs[0]) && pid_file_at(specs[1]));
      });
}
