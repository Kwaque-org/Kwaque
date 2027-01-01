#pragma once

#include "src/base/logging.h"
#include "src/base/units.h"
#include "src/broker/fatal_action.h"
#include "src/broker/native_store_test_support.h"
#include "src/broker/storage_actions.h"
#include "src/broker/storage_plan.h"
#include "src/broker/storage_stage.h"
#include "src/broker/storage_stage_plan_test_support.h"
#include "src/observability/event_identity.h"
#include "src/resource/resource_config.h"
#include "src/resource/resource_registry.h"
#include "src/resource/workload_class.h"
#include "src/runtime/cross_shard.h"
#include "src/runtime/production/environment.h"
#include "src/runtime/sharded_service.h"
#include "src/runtime/stall_watch.h"
#include "src/runtime/testing/test_directory.h"
#include "src/storage/local_store_bootstrap.h"
#include "src/storage/tests/engine_budgets.h"
#include "src/storage/tests/local_store_contract.h"
#include "src/storage/tests/local_store_walks.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/smp.hh>
#include <seastar/util/tmp_file.hh>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <memory>
#include <optional>
#include <type_traits>
#include <vector>

namespace kwaque::broker::testing::stage {
using namespace kwaque;
using storage::testing::store_contract::require;
using storage::testing::store_contract::take;

// Every shard's parked first store access, counted across shards.
inline std::atomic<unsigned> parked_shards{0};

// A shard's directory owner for these cases: every spec is its own. Armed, it
// holds the shard's first store access until released, as a slow first read
// would; failing, it refuses every access to one device with permission, as a
// device that cannot be read.
struct parking_owner final {
    bool armed{false};
    bool parked{false};
    std::optional<storage::device_store_id> failing;
    std::optional<seastar::promise<>> held;

    seastar::future<runtime::result<void>>
    validate(const storage::local_device_spec& spec) {
        if (failing && spec.owner.device() == *failing)
            co_return runtime::failure(
              runtime::make_file_error(
                errc::permission_denied,
                runtime::file_failure_detail::permission));
        if (armed && !parked) {
            parked = true;
            held.emplace();
            parked_shards.fetch_add(1);
            co_await held->get_future();
        }
        co_return runtime::result<void>{};
    }
    void release() {
        armed = false;
        if (held) {
            held->set_value();
            held.reset();
        }
    }
};
static_assert(storage::local_directory_owner<parking_owner>);

// A shard's context over its production environment and its own owner.
struct test_context final {
    using file_system_type = runtime::production::environment::file_system_type;
    using owner_type = parking_owner;
    using clock_type = runtime::production::environment::monotonic_clock;
    using timer_type = runtime::production::environment::timer_type;
    using deadlines_type = runtime::production::environment::deadlines_type;
    using shard_set_type = runtime::production::environment::shard_set_type;
    using wall_clock_type = runtime::production::environment::wall_clock;
    using identity_entropy_type
      = runtime::production::environment::identity_entropy_type;

    runtime::production::environment* environment{nullptr};
    std::unique_ptr<parking_owner> owner;

    file_system_type& file_system() { return environment->file_system(); }
    owner_type& ownership() { return *owner; }
    timer_type& timer() { return environment->timer(); }
    deadlines_type& deadlines() { return environment->deadlines(); }
    shard_set_type& shards() { return environment->shards(); }
    identity_entropy_type& identity_entropy() {
        return environment->identity_entropy();
    }
    resource::workload_handle workload(resource::workload_class of) {
        return environment->resource_manager().acquire_workload(of);
    }
    seastar::smp_service_group service_group(resource::service_lane of) {
        return environment->resource_manager().service_group(of);
    }
    broker::shard_budgets
    cut_budgets(const broker::shard_budget_limits& limits) {
        return broker::cut_shard_budgets(
          storage::testing::manager_cut(environment->resource_manager()),
          limits);
    }
};
static_assert(broker::storage_shard_context<test_context>);
using stage_type = broker::storage_shard<test_context>;
using stage_fitting = typename stage_type::engine_type::fitting;
using setup_type = broker::storage_stage_setup<test_context>;

// The table of contexts, each slot written and read by its own shard.
struct stage_test_shared final {
    std::vector<test_context>* contexts{nullptr};

    // This shard's owner.
    [[nodiscard]] parking_owner& owner() const {
        return *(*contexts)[seastar::this_shard_id()].owner;
    }
};

// What each shard's file system watches: the store's roots, by their order,
// and the stamps, both made on the owner shard for every shard.
struct stage_test_watches final {
    const std::array<std::filesystem::path, 3>* roots{nullptr};
    runtime::stall_stamps* stamps{nullptr};
};

} // namespace kwaque::broker::testing::stage

template<>
struct kwaque::runtime::enable_cross_shard_value<
  kwaque::broker::testing::stage::stage_test_shared> : std::true_type {};
template<>
struct kwaque::runtime::enable_cross_shard_value<
  kwaque::broker::testing::stage::stage_test_watches> : std::true_type {};

namespace kwaque::broker::testing::stage {

// Shard 0's view of the devices `setup` names: its events told to `events`,
// a better state after `delay`.
inline std::unique_ptr<broker::broker_device_view> view_of(
  const broker::storage_stage_setup<test_context>& setup,
  broker::device_event_sink events = {},
  std::chrono::nanoseconds delay = readiness_restore_delay) {
    return broker::device_view_of(
      setup, std::move(events), runtime::duration_of(delay));
}

// Runs `body(setup, contexts)` over a store of three devices (the store's
// device and two data devices) on every shard, the environments started and
// each shard's context made; everything stopped after.
template<typename Body>
seastar::future<> with_stage_in(
  std::filesystem::path base,
  Body body,
  storage::local_device_role control_role = storage::local_device_role::all) {
    std::exception_ptr failure;
    resource::resource_registry registry;
    auto config = resource::resource_config::from_total_memory(
                    byte_count{seastar::memory::stats().total_memory()})
                    .value();
    co_await registry.start(config);
    // Every shard's file system writes its stamps until it is destroyed.
    runtime::stall_stamps stamps{seastar::this_smp_shard_count()};
    runtime::production::environment_owner environments{
      seastar::default_smp_service_group()};
    bool started = false;
    std::vector<test_context> contexts(seastar::this_smp_shard_count());
    try {
        const auto shards = static_cast<std::uint32_t>(
          seastar::this_smp_shard_count());
        const std::array roots{base / "store", base / "data", base / "spare"};
        std::vector<storage::local_directory_identity> identities;
        for (const auto& root : roots)
            identities.push_back(co_await broker::testing::detail::made(root));
        using storage::local_device_role;
        using storage::testing::store_contract::specification;
        std::vector<storage::local_device_spec> specs{
          specification(
            take(runtime::file_path::make(roots[0].string())),
            identities[0],
            store_device,
            control_role,
            shards),
          specification(
            take(runtime::file_path::make(roots[1].string())),
            identities[1],
            data_device,
            local_device_role::data,
            shards),
          specification(
            take(runtime::file_path::make(roots[2].string())),
            identities[2],
            spare_device,
            local_device_role::data,
            shards)};
        co_await environments.start(
          runtime::production::environment_dependencies{
            registry.handles(),
            log::broker(),
            observability::event_sink_identity{
              .epoch = observability::event_sink_epoch::make(1).value(),
              .configuration_digest = {}}});
        started = true;
        co_await environments.invoke_on_all(
          [](
            runtime::production::environment& environment,
            stage_test_shared shared) {
              auto& context = (*shared.contexts)[seastar::this_shard_id()];
              context.environment = &environment;
              context.owner = std::make_unique<parking_owner>();
          },
          stage_test_shared{&contexts});
        // The store, made on this shard.
        {
            auto& environment = environments.local();
            storage::testing::store_contract::ownership_input owner{specs};
            const auto budget = storage::testing::manager_cut(
              environment.resource_manager())(
              resource::workload_class::metadata,
              {.tasks = 64, .bytes = byte_count{8_MiB}, .handles = 16});
            seastar::abort_source abort;
            codec::cooperative_work work{codec::limits::defaults(), abort};
            auto made = co_await storage::initialize_local_stores(
              environment.file_system(),
              owner,
              std::span<const storage::local_device_spec>{specs},
              {storage::local_store_intent::create_or_resume},
              *budget,
              storage::testing::store_contract::limits(),
              work,
              storage::testing::local_walks_here{});
            take(made.failure.outcome());
        }
        // What the broker composes beside the stage: each shard's file
        // system watches each device by its stall stamps, and the fatal
        // action ends the process for a case that ends it.
        co_await environments.invoke_on_all(
          [](
            runtime::production::environment& environment,
            stage_test_watches watches) {
              const auto shard = seastar::this_shard_id();
              for (std::size_t i = 0; i != watches.roots->size(); ++i)
                  take(environment.file_system().watch_device(
                    take(
                      runtime::file_path::make((*watches.roots)[i].string())),
                    {&runtime::production::monotonic_clock::now,
                     watches.stamps->at(shard, i)}));
          },
          stage_test_watches{.roots = &roots, .stamps = &stamps});
        broker::fatal_action fatal{
          {.data_directory = base,
           .devices = {roots.begin(), roots.end()},
           .ending = stamps.ending()}};
        setup_type setup{specs, fatal, stamps};
        for (auto& context : contexts)
            setup.contexts.push_back(&context);
        setup.stages.assign(shards, nullptr);
        setup.owners.assign(shards, runtime::owner_shard{});
        // The plan the broker makes of one shard's classes.
        planned<stage_fitting>(
          setup,
          storage::testing::manager_cut(
            environments.local().resource_manager()),
          config);
        setup.view = view_of(setup);
        co_await body(setup, contexts);
    } catch (...) {
        failure = std::current_exception();
    }
    if (started) {
        try {
            co_await environments.invoke_on_all(
              [](runtime::production::environment&, stage_test_shared shared) {
                  (*shared.contexts)[seastar::this_shard_id()].owner.reset();
              },
              stage_test_shared{&contexts});
        } catch (...) {
            if (!failure) failure = std::current_exception();
        }
    }
    try {
        co_await environments.stop();
    } catch (...) {
        if (!failure) failure = std::current_exception();
    }
    co_await registry.stop();
    if (failure) std::rethrow_exception(failure);
}
// The same in a directory of its own, removed after.
template<typename Body>
seastar::future<> with_stage(Body body) {
    seastar::tmp_dir directory;
    co_await directory.create(runtime::testing::test_directory_template());
    std::exception_ptr failure;
    try {
        co_await with_stage_in(directory.get_path(), std::move(body));
    } catch (...) {
        failure = std::current_exception();
    }
    co_await directory.remove();
    if (failure) std::rethrow_exception(failure);
}

using storage_owner = runtime::sharded_service<stage_type>;

// Waits, a millisecond at a time and for at most ten seconds, until every
// shard's first store access is parked.
inline seastar::future<bool> every_shard_parked() {
    for (int waited = 0; waited != 10'000; ++waited) {
        if (parked_shards.load() == seastar::this_smp_shard_count())
            co_return true;
        co_await seastar::sleep(std::chrono::milliseconds{1});
    }
    co_return false;
}

// Arms (or releases) every shard's owner.
inline seastar::future<>
on_every_owner(std::vector<test_context>& contexts, bool arm, bool release) {
    const stage_test_shared table{&contexts};
    if (arm) {
        co_await runtime::invoke_on_all(
          seastar::default_smp_service_group(),
          [](stage_test_shared owners) {
              auto& owner = owners.owner();
              owner.armed = true;
              owner.parked = false;
          },
          table);
    }
    if (release) {
        co_await runtime::invoke_on_all(
          seastar::default_smp_service_group(),
          [](stage_test_shared owners) { owners.owner().release(); },
          table);
    }
}

// Starts every shard's metadata, if the stage runs with any, and then every
// shard's engine at once while `before` runs beside the start, then stops the
// stage; what the start ended with is returned.
template<typename Before, typename After = std::nullptr_t>
inline seastar::future<std::exception_ptr> run_stage(
  setup_type& setup,
  std::vector<test_context>& contexts,
  Before before,
  bool parking,
  After after = nullptr) {
    storage_owner owners{seastar::default_smp_service_group()};
    const setup_type* shared = &setup;
    co_await owners.start(shared);
    parked_shards.store(0);
    if (parking) co_await on_every_owner(contexts, true, false);
    std::exception_ptr ended;
    std::exception_ptr failure;
    if (setup.journal) try {
            co_await broker::make_every_metadata(
              owners, setup, [](const broker::unmade_journals&) {
                  return seastar::make_ready_future<>();
              });
            co_await broker::start_every_metadata(owners, setup);
        } catch (...) {
            ended = std::current_exception();
        }
    if (!ended) try {
            auto starting = broker::start_every_engine(owners, setup);
            try {
                co_await before(owners);
            } catch (...) {
                failure = std::current_exception();
            }
            if (parking) co_await on_every_owner(contexts, false, true);
            try {
                co_await std::move(starting);
                // As the broker does once every start returned.
                co_await owners.invoke_on_all(
                  [](stage_type& shard) { shard.watch_devices(); });
            } catch (...) {
                ended = std::current_exception();
            }
            if constexpr (!std::is_same_v<After, std::nullptr_t>)
                co_await after(owners);
        } catch (...) {
            if (!failure) failure = std::current_exception();
        }
    try {
        co_await owners.stop();
    } catch (...) {
        if (!failure) failure = std::current_exception();
    }
    if (failure) std::rethrow_exception(failure);
    co_return ended;
}

} // namespace kwaque::broker::testing::stage
