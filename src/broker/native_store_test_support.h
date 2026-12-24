#pragma once

#include "src/base/units.h"
#include "src/broker/device_lock_test_support.h"
#include "src/broker/storage_directories.h"
#include "src/resource/resource_config.h"
#include "src/resource/resource_manager.h"
#include "src/resource/resource_registry.h"
#include "src/resource/workload_class.h"
#include "src/runtime/file.h"
#include "src/runtime/production/clocks.h"
#include "src/runtime/production/file.h"
#include "src/runtime/testing/contracts/native_shard_timer.h"
#include "src/runtime/testing/reactor_tasks.h"
#include "src/runtime/testing/test_directory.h"
#include "src/storage/local_store_config.h"
#include "src/storage/tests/engine_budgets.h"
#include "src/storage/tests/local_store_contract.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/file.hh>
#include <seastar/core/future.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/seastar.hh>
#include <seastar/util/later.hh>
#include <seastar/util/tmp_file.hh>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <memory>
#include <type_traits>
#include <utility>
#include <vector>

// One shard's storage on production-file-system directories, locked as a
// broker locks them, with an appends budget, a reserve and a timer.
namespace kwaque::broker::testing {

using native_clock = runtime::production::monotonic_clock;

// Native preemption is timed, so an acceptance may complete inside the call
// that asked for it, before the group formation it started.
struct draining_driver final {
    template<typename T>
    seastar::future<T> lifecycle(seastar::future<T> operation) const {
        co_await runtime::testing::drain_reactor_tasks();
        if constexpr (std::is_void_v<T>) {
            co_await std::move(operation);
            co_return;
        } else {
            co_return co_await std::move(operation);
        }
    }
};

// One reactor turn for a pending operation; false once it is done.
struct one_turn final {
    template<typename T>
    seastar::future<bool> operator()(seastar::future<T>& pending) const {
        if (pending.available()) co_return false;
        co_await runtime::testing::drain_reactor_tasks();
        co_return true;
    }
};

// Beside a task that never sleeps the reactor is never idle, so a drain would
// not return.
struct waiting_driver final {
    template<typename T>
    seastar::future<T> lifecycle(seastar::future<T> operation) const {
        return operation;
    }
};
// One yield for a pending operation. False once the operation is done.
struct one_yield final {
    template<typename T>
    seastar::future<bool> operator()(seastar::future<T>& pending) const {
        if (pending.available()) co_return false;
        co_await seastar::yield();
        co_return true;
    }
};

// A task that only yields, and the longest wait between its turns.
struct foreground final {
    bool stop{false};
    std::uint64_t turns{0}, longest_nanoseconds{0};
};
inline seastar::future<> foreground_loop(foreground& probe) {
    auto last = native_clock::now().nanoseconds();
    while (!probe.stop) {
        co_await seastar::yield();
        const auto now = native_clock::now().nanoseconds();
        if (!probe.stop) {
            ++probe.turns;
            probe.longest_nanoseconds = std::max(
              probe.longest_nanoseconds, now - last);
        }
        last = now;
    }
}

namespace detail {
template<std::size_t N, std::size_t... I>
std::array<runtime::file_path, N> paths_of(
  const std::array<std::filesystem::path, N>& roots,
  std::index_sequence<I...>) {
    return {storage::testing::store_contract::take(
      runtime::file_path::make(roots[I].string()))...};
}
// One root, made if missing, and the host's identity of its directory now.
inline seastar::future<storage::local_directory_identity>
made(std::filesystem::path root) {
    co_await seastar::recursive_touch_directory(root.string());
    const auto status = co_await seastar::file_stat(
      root.string(), seastar::follow_symlink::no);
    co_return storage::local_directory_identity{
      status.device_id, status.inode_number};
}
template<std::size_t N, std::size_t... I>
std::array<storage::local_directory_identity, N> identities_of(
  const std::vector<storage::local_directory_identity>& found,
  std::index_sequence<I...>) {
    return {found[I]...};
}
} // namespace detail

// Each in bytes, at most its lease.
struct native_budgets final {
    storage::workload_budget_limits appends{
      .tasks = 128, .bytes = byte_count{48_MiB}, .handles = 48};
    storage::workload_budget_limits reserve{
      .tasks = 64, .bytes = byte_count{8_MiB}, .handles = 16};
};

// One shard's resource owners, sized from the reactor's memory, and their
// manager, from which `function(manager)` cuts its budgets.
template<typename Func>
seastar::future<> with_native_resources(Func function) {
    const auto config = resource::resource_config::from_total_memory(
                          byte_count{seastar::memory::stats().total_memory()})
                          .value();
    resource::resource_registry registry;
    co_await registry.start(config);
    resource::resource_manager manager{registry.handles()};
    std::exception_ptr first;
    try {
        co_await manager.start();
        co_await function(manager);
    } catch (...) {
        first = std::current_exception();
    }
    co_await manager.stop();
    co_await registry.stop();
    if (first) std::rethrow_exception(first);
}
// `function(timer)` beside a shard timer of its own, stopped after it.
template<typename Func>
seastar::future<> with_native_timer(Func function) {
    runtime::testing::native_shard_timer owned;
    auto& timer = owned.timer();
    std::exception_ptr failure;
    try {
        co_await function(timer);
    } catch (...) {
        failure = std::current_exception();
    }
    storage::testing::store_contract::take(co_await timer.stop());
    if (failure) std::rethrow_exception(failure);
}
// A store over the devices `specify` makes of `roots`, locked, and the
// manager its body cuts budgets from. Whoever cuts one requires it released.
template<std::size_t N, typename Specify, typename Func>
seastar::future<> with_native_classes(
  std::array<std::filesystem::path, N> roots, Specify specify, Func function) {
    return with_native_resources(
      [roots = std::move(roots),
       specify = std::move(specify),
       function = std::move(function)](
        resource::resource_manager& manager) mutable -> seastar::future<> {
          // An optimized build does not keep an array filled across waits: it
          // lies on the stack the wait gives up.
          std::vector<storage::local_directory_identity> directories;
          directories.reserve(N);
          for (const auto& root : roots)
              directories.push_back(co_await detail::made(root));
          const std::array<storage::local_device_spec, N> devices = specify(
            detail::paths_of(roots, std::make_index_sequence<N>{}),
            detail::identities_of<N>(
              directories, std::make_index_sequence<N>{}));
          auto ownership = co_await broker::testing::locked_devices(devices);
          runtime::production::file_system files;
          co_await with_native_timer([&](auto& timer) {
              return function(
                files, *ownership, devices, manager, draining_driver{}, timer);
          });
      });
}

// The same with one budget for each role an engine gives one.
template<std::size_t N, typename Specify, typename Func>
seastar::future<> with_native_engine_devices(
  std::array<std::filesystem::path, N> roots,
  Specify specify,
  Func function,
  storage::testing::engine_budget_limits limits = {}) {
    return with_native_classes(
      std::move(roots),
      std::move(specify),
      [function = std::move(function), limits](
        auto& files,
        auto& owner,
        const auto& devices,
        resource::resource_manager& manager,
        auto drive,
        auto& timer) mutable -> seastar::future<> {
          const storage::testing::engine_budgets budgets{manager, limits};
          co_await function(files, owner, devices, budgets, drive, timer);
          budgets.require_released();
      });
}

// The one device of `roots`, which holds everything.
inline std::array<storage::local_device_spec, 1> one_device(
  std::array<runtime::file_path, 1> roots,
  const std::array<storage::local_directory_identity, 1>& directories) {
    return {storage::testing::store_contract::specification(
      std::move(roots[0]), directories[0], 68)};
}
// One device that holds everything, in `root`, with the appends' budget and the
// reserve.
template<typename Func>
seastar::future<> with_native_store(
  std::filesystem::path root, Func function, native_budgets limits = {}) {
    return with_native_classes(
      std::array{std::move(root)},
      one_device,
      [function = std::move(function), limits](
        auto& files,
        auto& owner,
        const auto& devices,
        resource::resource_manager& manager,
        auto drive,
        auto& timer) mutable -> seastar::future<> {
          const auto budget = storage::testing::manager_cut(manager)(
            resource::workload_class::foreground_protocol, limits.appends);
          const auto reserve = storage::testing::manager_cut(manager)(
            resource::workload_class::metadata, limits.reserve);
          co_await function(
            files, owner, devices[0], *budget, *reserve, drive, timer);
          storage::testing::require_released("appends", *budget);
          storage::testing::require_released("reserve", *reserve);
      });
}
// The same for an engine.
template<typename Func>
seastar::future<> with_native_engine_store(
  std::filesystem::path root,
  Func function,
  storage::testing::engine_budget_limits limits = {}) {
    return with_native_engine_devices(
      std::array{std::move(root)},
      one_device,
      [function = std::move(function)](
        auto& files,
        auto& owner,
        const auto& devices,
        const storage::testing::engine_budgets& budgets,
        auto drive,
        auto& timer) mutable {
          return function(files, owner, devices[0], budgets, drive, timer);
      },
      limits);
}

// Each operation passed through, with nothing drained before it.
struct passing_driver final {
    template<typename T>
    seastar::future<T> lifecycle(seastar::future<T> operation) const {
        return operation;
    }
};

// One device of a directory of its own holding its whole store and one appends
// budget; the budget holds nothing once it returns.
template<typename Func>
seastar::future<> with_append_store(
  Func function,
  std::uint32_t handles = 48,
  std::uint32_t tasks = 128,
  byte_count bytes = byte_count{48_MiB}) {
    co_await seastar::tmp_dir::do_with(
      runtime::testing::test_directory_template(),
      seastar::coroutine::lambda(
        [&function, handles, tasks, bytes](
          seastar::tmp_dir& directory) -> seastar::future<> {
            co_await with_native_classes(
              std::array{directory.get_path() / "store"},
              one_device,
              [&function, handles, tasks, bytes](
                auto& files,
                auto& owner,
                const auto& devices,
                resource::resource_manager& manager,
                auto,
                auto& timer) -> seastar::future<> {
                  const auto budget = storage::testing::manager_cut(manager)(
                    resource::workload_class::foreground_protocol,
                    {.tasks = tasks, .bytes = bytes, .handles = handles});
                  co_await function(
                    files, owner, devices[0], *budget, passing_driver{}, timer);
                  storage::testing::require_released("appends", *budget);
              });
        }));
}

} // namespace kwaque::broker::testing
