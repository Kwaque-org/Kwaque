#pragma once

#include "src/base/allocation.h"
#include "src/base/units.h"
#include "src/resource/resource_manager.h"
#include "src/resource/workload_class.h"
#include "src/runtime/fault.h"
#include "src/runtime/file.h"
#include "src/runtime/file_error.h"
#include "src/runtime/testing/contracts/shard_timer.h"
#include "src/runtime/testing/reactor_tasks.h"
#include "src/simulation/environment.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/fake_file_test_support.h"
#include "src/simulation/fault_schedule.h"
#include "src/simulation/scheduler.h"
#include "src/simulation/scheduler_driver.h"
#include "src/storage/tests/engine_budgets.h"
#include "src/storage/tests/local_store_contract.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/future.hh>

#include <algorithm>
#include <array>
#include <cstdint>
#include <exception>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

// One shard's store on the simulated file system for the storage contracts. A
// store that leaves a file open, an operation pending or a budget charged fails
// its body; a fuzz input runs the same store.
namespace kwaque::simulation::testing::local_store_fixture {
using namespace kwaque::storage;
using namespace kwaque::storage::testing::store_contract;

// Where the contracts' stores differ: resource memory, scheduler events, trace
// room, and the device's objects, handles and operations in flight.
struct environment_profile final {
    byte_count resource_total_memory;
    std::uint32_t total_events;
    std::uint32_t trace_entries;
    std::uint64_t trace_bytes;
    std::uint32_t maximum_objects;
    std::uint32_t maximum_open_handles;
    std::uint32_t maximum_pending_operations;
    std::uint32_t maximum_pending_writes;
};

// A shard's store, whose WAL and segment writers run their physical windows
// together.
inline constexpr environment_profile store_profile{
  .resource_total_memory = byte_count{256_MiB},
  .total_events = 100000,
  .trace_entries = 32768,
  .trace_bytes = 8_MiB,
  .maximum_objects = 256,
  .maximum_open_handles = 32,
  .maximum_pending_operations = 32,
  .maximum_pending_writes = 16};

// What one test sets of its store's environment. With `long_run`, a run ends on
// the scheduler's or the store's own budget, not the fixture's: the trace has
// room for every event the scheduler may run. `failed_flush` is what a flush
// the faults fail does to the writes it would have made durable.
struct environment_options final {
    std::vector<fault_rule> faults{};
    std::optional<fake_crash_policy> crash{};
    bool long_run{false};
    fake_failed_flush failed_flush{fake_failed_flush::retain};
    std::optional<std::uint32_t> maximum_objects{};
    // Unset, 64 for a long run and the profile's otherwise.
    std::optional<std::uint32_t> maximum_open_handles{};
    // Unset, the profile's, and 8 reads: the operations, reads and writes the
    // device holds in flight, past which it refuses one undispatched.
    std::optional<std::uint32_t> maximum_pending_operations{};
    std::optional<std::uint32_t> maximum_pending_reads{};
    std::optional<std::uint32_t> maximum_pending_writes{};
    // Unset, the profile's: the memory the shard's classes divide.
    std::optional<byte_count> resource_total_memory{};
    // Unset, the profile's: the events the scheduler runs, and with a long run
    // the trace's room for them.
    std::optional<std::uint32_t> total_events{};
    // Unset, 128 MiB for a long run and the profile's otherwise: the bytes the
    // trace keeps of them.
    std::optional<std::uint64_t> trace_bytes{};
    // Unset, the fake's: the bytes the device holds.
    std::optional<byte_count> capacity{};
    // Unset, none beyond the fake's step: how long the device takes for a
    // write, at least and on average. Alike, every write takes as long.
    struct latency final {
        runtime::monotonic_duration least, mean;
    };
    std::optional<latency> write_latency{};
    // What the device draws by: which parts of a write a crash keeps, and how
    // long each takes.
    std::uint64_t seed{0};
    std::uint32_t native_max_length{
      static_cast<std::uint32_t>(maximum_contiguous_allocation_bytes)};
    // The DMA memory alignment every file the device opens reports.
    std::uint32_t memory_dma_alignment{4096};
};

// A store of a few hundred segments and a start over all of them: room for
// their objects, files open at once, events and the trace of those events.
inline environment_options catalog_scale_options() {
    return {
      .long_run = true,
      .maximum_objects = 16384,
      .maximum_open_handles = 1024,
      // A stop closes every writable segment's files at once, and a cache's
      // loads read together.
      .maximum_pending_operations = 256,
      .maximum_pending_reads = 64,
      .resource_total_memory = byte_count{16_GiB},
      .total_events = 1'000'000,
      .trace_bytes = 768_MiB};
}

inline environment_config_values
config_values(environment_options options, const environment_profile& profile) {
    environment_config_values values;
    values.master_seed = options.seed;
    values.file.crash_policy = options.crash;
    values.file.failed_flush = options.failed_flush;
    values.resource_total_memory = options.resource_total_memory.value_or(
      profile.resource_total_memory);
    const auto operations = options.maximum_pending_operations.value_or(
      profile.maximum_pending_operations);
    // Each operation in flight may hold three events, beside what the
    // profile's operations leave the rest.
    values.scheduler.pending_events
      = 256
        + 3U
            * (std::max(operations, profile.maximum_pending_operations)
               - profile.maximum_pending_operations);
    values.scheduler.events_per_pump = 64;
    const auto events = options.total_events.value_or(profile.total_events);
    values.scheduler.total_events = events;
    values.trace.entries = options.long_run ? 3U * events
                                            : profile.trace_entries;
    values.trace.encoded_bytes = options.trace_bytes.value_or(
      options.long_run ? 128_MiB : profile.trace_bytes);
    values.event_log.entries = 32;
    values.event_log.encoded_bytes = 32_KiB;
    values.file.maximum_objects = options.maximum_objects.value_or(
      profile.maximum_objects);
    values.file.maximum_open_handles = options.maximum_open_handles.value_or(
      options.long_run ? 64U : profile.maximum_open_handles);
    if (options.capacity) values.file.logical_capacity = *options.capacity;
    if (options.write_latency) {
        values.file.write_latency_min = options.write_latency->least;
        values.file.write_latency_mean = options.write_latency->mean;
    }
    values.file.native_max_length = options.native_max_length;
    values.file.maximum_pending_operations = operations;
    values.file.maximum_pending_reads = options.maximum_pending_reads.value_or(
      8);
    values.file.maximum_pending_writes
      = options.maximum_pending_writes.value_or(profile.maximum_pending_writes);
    values.file.memory_dma_alignment = options.memory_dma_alignment;
    values.network.maximum_listeners = 2;
    values.network.maximum_connection_pairs = 2;
    values.network.maximum_pending_connects = 2;
    values.network.maximum_backlog_entries = 4;
    values.network.maximum_operations = 8;
    values.network.maximum_parked_operations = 4;
    values.network.maximum_packets = 16;
    values.network.maximum_direction_packets = 8;
    values.network.maximum_links = 8;
    values.network.maximum_address_entries = 8;
    values.network.maximum_active_flows = 4;
    values.network.maximum_controls = 8;
    values.network.stop_batch = 8;
    values.dns.maximum_records = 16;
    values.dns.maximum_answers = 32;
    values.dns.maximum_name_bytes = byte_count{8_KiB};
    values.dns.stop_batch = 8;
    values.dns.query_limits.maximum_waiters = 8;
    values.maximum_fault_rules = 16;
    for (auto& fault : options.faults)
        values.fault_rules.push_back(std::move(fault));
    return values;
}
inline environment_config config(environment_options options = {}) {
    return take(
      environment_config::make(
        config_values(std::move(options), store_profile)));
}

// The `nth` operation at `point`, on fake object `object` or any, under rule
// `id`: its completion dropped, an injected error, or a file failure with
// `detail`.
inline fault_rule fault_at(
  std::uint64_t id,
  runtime::builtin_fault_point point,
  std::optional<runtime::fault_object_key> object,
  std::uint64_t nth,
  runtime::fault_action action,
  runtime::file_failure_detail detail
  = runtime::file_failure_detail::device_io) {
    const auto decision
      = action == runtime::fault_action::drop_completion
          ? runtime::fault_decision::make_drop_completion()
        : action == runtime::fault_action::error
          ? runtime::fault_decision::make_error()
          : take(
              runtime::fault_decision::make_file_failure(
                action,
                detail,
                byte_count{
                  action == runtime::fault_action::file_failure_after_prefix
                    ? 512U
                    : 0U}));
    const auto at = take(runtime::fault_occurrence::make(nth));
    return take(
      fault_rule::make(
        take(fault_rule_id::make(id)),
        point,
        object,
        at,
        at,
        fault_selector::once(),
        decision));
}

// Drain native continuations before returning or advancing virtual time, even
// for a future ready on entry, so acceptance work never loses a race against
// simulated I/O completion.
struct ordered_driver final {
    scheduler& events;
    // More events than one operation takes: a start over a catalog of a
    // thousand segments runs over a hundred thousand.
    static constexpr unsigned most_steps = 1'000'000;
    template<typename T>
    seastar::future<T> lifecycle(seastar::future<T> waiting) const {
        for (unsigned steps = 0;; ++steps) {
            co_await runtime::testing::drain_reactor_tasks();
            if (waiting.available()) break;
            if (steps == most_steps || events.pending_events() == 0)
                throw simulation::testing::scheduler_liveness_error{};
            simulation::testing::scheduler_driver_detail::run_next_batch(
              events, 1);
        }
        if constexpr (std::is_void_v<T>) {
            co_await std::move(waiting);
            co_return;
        } else {
            co_return co_await std::move(waiting);
        }
    }
};

// Advances a pending operation by one scheduler event; false once it has
// completed or nothing is left to run.
struct one_event final {
    scheduler* events;
    template<typename T>
    seastar::future<bool> operator()(seastar::future<T>& pending) const {
        co_await runtime::testing::drain_reactor_tasks();
        if (pending.available() || events->pending_events() == 0)
            co_return false;
        simulation::testing::scheduler_driver_detail::run_next_batch(
          *events, 1);
        co_return true;
    }
};

// The body's budget for appends.
struct store_budget final {
    std::uint32_t handles{48};
    std::uint32_t tasks{128};
    byte_count bytes{32_MiB};
};

// A store of one device on a shard whose classes divide `options`' memory, and
// the manager its body cuts budgets from. Whoever cuts one requires it
// released.
template<typename Func>
seastar::future<>
with_store_classes(Func function, environment_options options = {}) {
    auto target = take(environment::make(config(std::move(options))));
    ordered_driver drive{target->event_scheduler()};
    co_await target->start();
    // The body's timer gives the shard's deadlines too.
    runtime::testing::shard_timer timer{target->timer(), target->deadlines()};
    std::exception_ptr first;
    try {
        auto& files = target->file_system();
        const auto root = take(runtime::file_path::make("/kwaque/store"));
        take(co_await drive.lifecycle(files.create_directories(root)));
        take(
          fake_file_test_access::sync_directory(
            files, take(fake_file_test_access::resolve(files, "/kwaque"))));
        const auto spec = specification(root, {1, 1}, 68);
        const std::array specs{spec};
        ownership_input owner{specs};
        co_await function(
          files, owner, spec, target->resource_manager(), drive, timer);
        require(
          fake_file_test_access::open_handles(target->file_system()) == 0
            && target->file_system().pending_operations() == 0,
          "a store left a file open or an operation pending");
    } catch (...) {
        first = std::current_exception();
    }
    co_await drive.lifecycle(target->stop());
    if (first) std::rethrow_exception(first);
}

// Reserved: the body also takes a second budget, which funds what the
// appends must not be able to starve: the control owner and whoever reclaims
// the WAL.
template<bool Reserved, typename Func>
seastar::future<> with_store(
  Func function, environment_options options = {}, store_budget limits = {}) {
    return with_store_classes(
      [function = std::move(function), limits](
        auto& files,
        auto& owner,
        const auto& spec,
        resource::resource_manager& manager,
        auto drive,
        auto& timer) mutable -> seastar::future<> {
          const auto budget = storage::testing::manager_cut(manager)(
            resource::workload_class::foreground_protocol,
            {.tasks = limits.tasks,
             .bytes = limits.bytes,
             .handles = limits.handles});
          if constexpr (Reserved) {
              const auto reserve = storage::testing::manager_cut(manager)(
                resource::workload_class::metadata,
                {.tasks = 64, .bytes = byte_count{8_MiB}, .handles = 16});
              co_await function(
                files, owner, spec, *budget, *reserve, drive, timer);
              storage::testing::require_released("reserve", *reserve);
          } else {
              co_await function(files, owner, spec, *budget, drive, timer);
          }
          storage::testing::require_released("appends", *budget);
      },
      std::move(options));
}
// A store for an engine: one budget for each role an engine gives one.
template<typename Func>
seastar::future<> with_engine_store(
  Func function,
  environment_options options = {},
  storage::testing::engine_budget_limits limits = {}) {
    return with_store_classes(
      [function = std::move(function), limits](
        auto& files,
        auto& owner,
        const auto& spec,
        resource::resource_manager& manager,
        auto drive,
        auto& timer) mutable -> seastar::future<> {
          const storage::testing::engine_budgets budgets{manager, limits};
          co_await function(files, owner, spec, budgets, drive, timer);
          budgets.require_released();
      },
      std::move(options));
}

// The fake object a path names now; creation order is deterministic, so a later
// environment makes the same file the same object.
inline std::uint64_t
object_at(fake_file_system& files, const runtime::file_path& path) {
    return take(
             fake_file_test_access::lookup(
               files,
               take(fake_file_test_access::resolve(files, path.value()))))
      .value();
}
// The `nth` operation at `point` on fake object `object` fails before its
// effect, with `detail`, under rule `id`.
inline fault_rule fails_at(
  std::uint64_t id,
  runtime::builtin_fault_point point,
  std::uint64_t object,
  std::uint64_t nth,
  runtime::file_failure_detail detail) {
    return fault_at(
      id,
      point,
      runtime::fault_object_key::from_u64(object),
      nth,
      runtime::fault_action::file_failure_before_effect,
      detail);
}
// Crashes the device and stops the shard while the device is down: the stop
// joins what the shard ran, so nothing of it changes the device after the
// crash.
template<typename Driver>
auto crash_and_stop(fake_file_system& files, Driver drive) {
    return [&files, drive](this auto, auto& engine) -> seastar::future<> {
        take(co_await drive.lifecycle(files.crash()));
        static_cast<void>(co_await drive.lifecycle(engine.stop()));
        require(
          fake_file_test_access::open_handles(files) == 0
            && files.pending_operations() == 0,
          "what a crashed shard ran still held a file or an operation once "
          "its stop returned");
        files.power_on();
    };
}

template<typename Func>
seastar::future<> with_local_store(
  Func function, environment_options options = {}, store_budget limits = {}) {
    return with_store<false, Func>(
      std::move(function), std::move(options), limits);
}
template<typename Func>
seastar::future<> with_reserved_store(
  Func function, environment_options options = {}, store_budget limits = {}) {
    return with_store<true, Func>(
      std::move(function), std::move(options), limits);
}

} // namespace kwaque::simulation::testing::local_store_fixture
