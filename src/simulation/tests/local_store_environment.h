#pragma once

#include "src/base/units.h"
#include "src/bytes/test_allocation_profile.h"
#include "src/resource/workload_class.h"
#include "src/runtime/fault.h"
#include "src/runtime/file.h"
#include "src/runtime/testing/reactor_tasks.h"
#include "src/simulation/environment.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/fake_file_test_support.h"
#include "src/simulation/fault_schedule.h"
#include "src/simulation/scheduler.h"
#include "src/simulation/scheduler_driver.h"
#include "src/simulation/tests/local_store_fixture.h"
#include "src/storage/tests/local_store_contract.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/future.hh>

#include <boost/test/unit_test.hpp>

#include <array>
#include <cstdint>
#include <exception>
#include <optional>
#include <utility>

// One shard's environment on the simulated file system for the storage
// contracts that check one component at a time: the environment's limits
// with the test's fault rules, a budget the body must leave as it found it,
// and the store on one device that most contracts run on.
namespace kwaque::simulation::testing::local_store_environment {
using namespace kwaque::storage;
using namespace kwaque::storage::testing::store_contract;

// The component contracts' device: eight operations in flight at most, on
// the environment's own resource memory.
inline constexpr local_store_fixture::environment_profile component_profile{
  .resource_total_memory = byte_count{128_MiB},
  .total_events = 100000,
  .trace_entries = 32768,
  .trace_bytes = 8_MiB,
  .maximum_objects = 256,
  .maximum_open_handles = 16,
  .maximum_pending_operations = 8,
  .maximum_pending_writes = 8};

using local_store_fixture::environment_options;
using local_store_fixture::fault_at;

inline environment_config config(environment_options options = {}) {
    return take(
      environment_config::make(
        local_store_fixture::config_values(
          std::move(options), component_profile)));
}

inline void stabilize(fake_file_system& files, const runtime::file_path& path) {
    take(
      fake_file_test_access::sync_directory(
        files, take(fake_file_test_access::resolve(files, path.value()))));
}

template<typename Func>
seastar::future<> with_store_environment(
  environment_config configuration,
  Func function,
  byte_count budget_bytes = byte_count{8_MiB},
  resource::workload_class classification = resource::workload_class::metadata,
  std::uint32_t budget_tasks = 16) {
    auto target = take(environment::make(std::move(configuration)));
    simulation::testing::scheduler_driver drive{target->event_scheduler()};
    co_await target->start();
    std::exception_ptr first;
    try {
        workload_budget budget{
          target->resource_manager().acquire_workload(classification),
          {.tasks = budget_tasks, .bytes = budget_bytes, .handles = 32},
          bytes::testing::charge};
        co_await function(*target, budget, drive);
        BOOST_CHECK_EQUAL(
          fake_file_test_access::open_handles(target->file_system()), 0U);
        BOOST_CHECK_EQUAL(target->file_system().pending_operations(), 0U);
        BOOST_CHECK_EQUAL(budget.snapshot().tasks, 0U);
        BOOST_CHECK_EQUAL(budget.snapshot().bytes, 0U);
    } catch (...) {
        first = std::current_exception();
    }
    co_await drive.lifecycle(target->stop());
    if (first) std::rethrow_exception(first);
}

// Drain runnable work in every scheduling group before advancing one backend
// event. Only reactor quiescence without an event is a parked completion.
enum class history_boundary { stepped, completed, parked };
template<typename T>
seastar::future<history_boundary>
history_step(scheduler& events, seastar::future<T>& operation) {
    if (operation.available()) co_return history_boundary::completed;
    co_await runtime::testing::drain_reactor_tasks();
    if (operation.available()) co_return history_boundary::completed;
    if (events.pending_events()) {
        if (!events.has_ready_events()) take(events.advance_to_next());
        require(take(events.step()), "history failed to advance its event");
        co_return history_boundary::stepped;
    }
    co_return history_boundary::parked;
}

// The body that makes the store root /kwaque/store durable on one device
// and runs a contract there, given the files, the ownership, the device,
// the budget and the driver.
template<typename Contract>
auto on_one_device(std::uint8_t device, Contract contract) {
    return
      [device, contract = std::move(contract)](
        this auto, auto& env, auto& budget, auto drive) -> seastar::future<> {
          auto& files = env.file_system();
          const auto root = take(runtime::file_path::make("/kwaque/store"));
          take(co_await drive.lifecycle(files.create_directories(root)));
          stabilize(files, take(runtime::file_path::make("/kwaque")));
          const auto spec = specification(root, {1, 1}, device);
          const std::array specs{spec};
          ownership_input owner{specs};
          co_await contract(files, owner, spec, budget, drive);
      };
}

} // namespace kwaque::simulation::testing::local_store_environment
