#include "src/base/readiness.h"
#include "src/base/units.h"
#include "src/broker/fatal_action.h"
#include "src/broker/start_verdict.h"
#include "src/broker/storage_plan.h"
#include "src/broker/storage_stage.h"
#include "src/broker/storage_stage_plan_test_support.h"
#include "src/codec/cooperative.h"
#include "src/resource/workload_class.h"
#include "src/runtime/fault.h"
#include "src/runtime/file.h"
#include "src/runtime/sharded_service.h"
#include "src/runtime/stall_watch.h"
#include "src/runtime/testing/test_directory.h"
#include "src/simulation/environment.h"
#include "src/simulation/fake_file.h"
#include "src/simulation/fake_file_test_support.h"
#include "src/simulation/fault_schedule.h"
#include "src/simulation/tests/local_store_fixture.h"
#include "src/storage/idle_probe.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_store_bootstrap.h"
#include "src/storage/tests/engine_budgets.h"
#include "src/storage/tests/local_append_contract.h"
#include "src/storage/tests/local_engine_test_access.h"
#include "src/storage/tests/local_store_contract.h"
#include "src/storage/tests/local_store_walks.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/smp.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/tmp_file.hh>

#include <boost/test/unit_test.hpp>

#include <array>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

// The broker's storage stage composed over the simulated file system on one
// shard, so that a fault rule fails or holds what one owner does.
namespace {
using namespace kwaque;
using namespace kwaque::simulation;
using namespace kwaque::simulation::testing::local_store_fixture;
using namespace kwaque::storage::testing::store_contract;

// A shard's context over a simulated environment and the store's owner.
struct fake_context final {
    using file_system_type = fake_file_system;
    using owner_type = ownership_input;
    using clock_type = simulation::monotonic_clock;
    using timer_type = simulation::environment::timer_type;
    using deadlines_type = simulation::environment::deadlines_type;
    using shard_set_type = simulation::environment::shard_set_type;
    using wall_clock_type = simulation::environment::wall_clock;
    using identity_entropy_type
      = simulation::environment::identity_entropy_type;

    simulation::environment* simulated{nullptr};
    ownership_input* owner{nullptr};

    file_system_type& file_system() { return simulated->file_system(); }
    owner_type& ownership() { return *owner; }
    timer_type& timer() { return simulated->timer(); }
    deadlines_type& deadlines() { return simulated->deadlines(); }
    shard_set_type& shards() { return simulated->shards(); }
    identity_entropy_type& identity_entropy() {
        return simulated->identity_entropy();
    }
    resource::workload_handle workload(resource::workload_class of) {
        return simulated->resource_manager().acquire_workload(of);
    }
    seastar::smp_service_group service_group(resource::service_lane of) {
        return simulated->resource_manager().service_group(of);
    }
    broker::shard_budgets
    cut_budgets(const broker::shard_budget_limits& limits) {
        return broker::cut_shard_budgets(
          storage::testing::manager_cut(simulated->resource_manager()), limits);
    }
};
static_assert(broker::storage_shard_context<fake_context>);
using stage_type = broker::storage_shard<fake_context>;
using setup_type = broker::storage_stage_setup<fake_context>;
using owners_type = runtime::sharded_service<stage_type>;

// The store's devices: the one that holds the control record and data, and
// two data devices.
constexpr std::array<std::string_view, 3> roots{
  "/kwaque/store", "/kwaque/data", "/kwaque/spare"};
namespace stage = broker::testing::stage;
constexpr std::array<std::uint8_t, 3> device_bytes{
  stage::store_device, stage::data_device, stage::spare_device};

runtime::file_path probe_path(std::size_t device) {
    return take(
      runtime::file_path::make(
        std::string{roots[device]} + "/"
        + std::string{storage::local_deployment_probe_name}));
}

// What a body is given: the environment, its driver, and the stage's setup.
struct fake_stage final {
    simulation::environment& simulated;
    ordered_driver drive;
    setup_type& setup;
};

// Runs `body(stage)` on a store of three devices made on the simulated file
// system of an environment with `faults`; each data device has its probe
// file made before the body, so that a first environment can name it to a
// later one's rule. The body starts and stops the stage; the store is left
// with no file open and no operation pending.
template<typename Body>
seastar::future<> with_fake_stage(std::vector<fault_rule> faults, Body body) {
    auto configured = simulation::testing::local_store_fixture::config(
      {.faults = std::move(faults),
       .long_run = true,
       .resource_total_memory = byte_count{1_GiB}});
    const auto classes = configured.resources();
    auto simulated = take(simulation::environment::make(std::move(configured)));
    ordered_driver drive{simulated->event_scheduler()};
    co_await simulated->start();
    seastar::tmp_dir directory;
    co_await directory.create(runtime::testing::test_directory_template());
    std::exception_ptr failure;
    try {
        auto& files = simulated->file_system();
        std::vector<storage::local_device_spec> specs;
        for (std::size_t i = 0; i != roots.size(); ++i) {
            const auto root = take(runtime::file_path::make(roots[i]));
            take(co_await drive.lifecycle(files.create_directories(root)));
            specs.push_back(specification(
              root,
              {1, static_cast<std::uint64_t>(i + 1)},
              device_bytes[i],
              i == 0 ? storage::local_device_role::all
                     : storage::local_device_role::data,
              seastar::this_smp_shard_count()));
        }
        take(
          fake_file_test_access::sync_directory(
            files, take(fake_file_test_access::resolve(files, "/kwaque"))));
        ownership_input owner{specs};
        {
            const auto budget = storage::testing::manager_cut(
              simulated->resource_manager())(
              resource::workload_class::metadata,
              {.tasks = 64, .bytes = byte_count{8_MiB}, .handles = 16});
            seastar::abort_source abort;
            codec::cooperative_work work{codec::limits::defaults(), abort};
            auto made = co_await drive.lifecycle(
              storage::initialize_local_stores(
                files,
                owner,
                std::span<const storage::local_device_spec>{specs},
                {storage::local_store_intent::create_or_resume},
                *budget,
                limits(),
                work,
                storage::testing::local_walks_here{}));
            take(made.failure.outcome());
        }
        for (std::size_t i = 1; i != roots.size(); ++i) {
            auto made = take(
              co_await drive.lifecycle(files.open(
                probe_path(i),
                {.access = runtime::file_access::read_write, .create = true})));
            take(co_await drive.lifecycle(made.close()));
        }
        runtime::stall_stamps stamps{seastar::this_smp_shard_count()};
        std::vector<std::filesystem::path> devices;
        for (const auto root : roots)
            devices.emplace_back(root);
        broker::fatal_action fatal{
          {.data_directory = directory.get_path(),
           .devices = devices,
           .ending = stamps.ending()}};
        setup_type setup{specs, fatal, stamps};
        fake_context context{simulated.get(), &owner};
        setup.contexts.push_back(&context);
        setup.stages.assign(1, nullptr);
        setup.owners.assign(1, runtime::owner_shard{});
        stage::planned<stage_type::engine_type::fitting>(
          setup,
          storage::testing::manager_cut(simulated->resource_manager()),
          classes);
        setup.view = broker::device_view_of(
          setup, {}, runtime::duration_of(readiness_restore_delay));
        fake_stage stage{*simulated, drive, setup};
        co_await body(stage);
        require(
          fake_file_test_access::open_handles(files) == 0
            && files.pending_operations() == 0,
          "the stage left a file open or an operation pending");
    } catch (...) {
        failure = std::current_exception();
    }
    co_await directory.remove();
    co_await drive.lifecycle(simulated->stop());
    if (failure) std::rethrow_exception(failure);
}

// Starts every shard's engine and begins the storage entries, as the broker
// does once the space step's first sample is taken.
seastar::future<> started(fake_stage& stage, owners_type& owners) {
    const setup_type* shared = &stage.setup;
    co_await owners.start(shared);
    co_await stage.drive.lifecycle(
      broker::start_every_engine(owners, stage.setup));
    co_await owners.invoke_on_all(
      [](stage_type& shard) { shard.watch_devices(); });
}

// Runs the environment until `wait` of virtual time has passed.
seastar::future<> waited(fake_stage& stage, runtime::monotonic_duration wait) {
    seastar::abort_source abort;
    const auto until
      = simulation::monotonic_clock::now().checked_add(wait).value();
    take(
      co_await stage.drive.lifecycle(
        stage.simulated.timer().sleep_until(until, abort)));
}

// The writes the fake file at `path` has had.
std::uint64_t
writes_of(fake_file_system& files, const runtime::file_path& path) {
    return take(
      fake_file_test_access::occurrences(
        files,
        take(
          fake_file_test_access::lookup(
            files, take(fake_file_test_access::resolve(files, path.value())))),
        runtime::builtin_fault_point::file_write));
}

// Shard 0's idle probes of the data devices, a period a second.
void probe_data_devices(setup_type& setup) {
    setup.period = std::chrono::seconds{1};
    setup.probes.assign(roots.size(), std::nullopt);
    for (std::size_t i = 1; i != roots.size(); ++i)
        setup.probes[i] = storage::idle_probe_spec{
          .path = probe_path(i), .block = byte_count{4096}};
}

constexpr runtime::monotonic_duration held_for{30'000'000'000};
constexpr runtime::monotonic_duration one_second{1'000'000'000};
} // namespace

// A probe whose write its device holds holds its own step alone: the storage
// entry's period runs on beside it, writing the other data device's probe
// each period, and the held probe's result is taken once its write ends, by
// the period after: the next step writes it again.
SEASTAR_TEST_CASE(storage_stage_fake_period_runs_while_a_probe_is_held) {
    // The data device's probe file, as a first environment makes it.
    std::uint64_t probe = 0;
    co_await with_fake_stage({}, [&probe](fake_stage& stage) {
        probe = object_at(stage.simulated.file_system(), probe_path(1));
        return seastar::make_ready_future<>();
    });
    BOOST_REQUIRE_NE(probe, 0U);
    const auto held = take(
      fault_rule::make(
        take(fault_rule_id::make(1)),
        runtime::builtin_fault_point::file_write,
        runtime::fault_object_key::from_u64(probe),
        take(runtime::fault_occurrence::make(1)),
        take(runtime::fault_occurrence::make(1)),
        fault_selector::once(),
        runtime::fault_decision::make_delay(held_for)));
    co_await with_fake_stage(
      {held}, [](fake_stage& stage) -> seastar::future<> {
          auto& files = stage.simulated.file_system();
          probe_data_devices(stage.setup);
          owners_type owners{seastar::default_smp_service_group()};
          std::exception_ptr failure;
          try {
              co_await started(stage, owners);
              // Past the first period, which makes both probes.
              co_await waited(
                stage,
                runtime::monotonic_duration{2 * one_second.nanoseconds()});
              const auto first = writes_of(files, probe_path(2));
              require(
                writes_of(files, probe_path(1)) == 1,
                "the held probe's write was not issued");
              co_await waited(
                stage,
                runtime::monotonic_duration{10 * one_second.nanoseconds()});
              require(
                writes_of(files, probe_path(1)) == 1,
                "a held probe was written again before its write ended");
              require(
                writes_of(files, probe_path(2)) >= first + 8,
                "the storage entry's period did not run while a probe was "
                "held");
              const auto during = writes_of(files, probe_path(2));
              co_await waited(stage, held_for);
              const auto after = writes_of(files, probe_path(1));
              BOOST_TEST_MESSAGE(
                "the other probe's writes: " << first << " then " << during
                                             << "; the held probe's after its "
                                                "write ended: "
                                             << after);
              require(
                after >= 2,
                "a held probe's result was not taken once its write ended");
          } catch (...) {
              failure = std::current_exception();
          }
          co_await stage.drive.lifecycle(owners.stop());
          if (failure) std::rethrow_exception(failure);
      });
}

// A shard's engine whose stop fails, here because its WAL file's close is
// refused by the device, is kept by the stage: the stop goes on through every
// later step, closing the probes, and then raises it, naming the shard.
SEASTAR_TEST_CASE(storage_stage_fake_failing_engine_stop_is_kept) {
    using access = storage::local_engine_test_access;
    // The WAL file, and how many closes it had once the shard was ready, as a
    // first environment finds them.
    std::uint64_t wal = 0, closes = 0;
    co_await with_fake_stage(
      {}, [&wal, &closes](fake_stage& stage) -> seastar::future<> {
          auto& files = stage.simulated.file_system();
          probe_data_devices(stage.setup);
          owners_type owners{seastar::default_smp_service_group()};
          std::exception_ptr failure;
          try {
              co_await started(stage, owners);
              auto* engine = stage.setup.stages.at(0)->engine();
              const auto head = access::wal(*engine)->prepared_head();
              require(head.has_value(), "the WAL has no head");
              const auto found = take(
                fake_file_test_access::lookup(
                  files,
                  take(
                    fake_file_test_access::resolve(
                      files,
                      storage::testing::local_append_contract::wal_path(
                        stage.setup.specs[0], head->incarnation)
                        .value()))));
              wal = found.value();
              closes = take(
                fake_file_test_access::occurrences(
                  files, found, runtime::builtin_fault_point::file_close));
          } catch (...) {
              failure = std::current_exception();
          }
          co_await stage.drive.lifecycle(owners.stop());
          if (failure) std::rethrow_exception(failure);
      });
    BOOST_REQUIRE_NE(wal, 0U);
    co_await with_fake_stage(
      {fails_at(
        1,
        runtime::builtin_fault_point::file_close,
        wal,
        closes + 1,
        runtime::file_failure_detail::device_io)},
      [](fake_stage& stage) -> seastar::future<> {
          probe_data_devices(stage.setup);
          owners_type owners{seastar::default_smp_service_group()};
          co_await started(stage, owners);
          co_await waited(
            stage, runtime::monotonic_duration{3 * one_second.nanoseconds()});
          std::exception_ptr stopped;
          try {
              co_await stage.drive.lifecycle(owners.stop());
          } catch (...) {
              stopped = std::current_exception();
          }
          BOOST_REQUIRE_MESSAGE(
            stopped, "a stop whose engine failed raised nothing");
          try {
              std::rethrow_exception(stopped);
          } catch (const std::system_error& error) {
              BOOST_TEST_MESSAGE("the stop raised: " << error.what());
              BOOST_CHECK_MESSAGE(
                std::string_view{error.what()}.find(
                  "shard 0's storage engine did not stop cleanly")
                  != std::string_view::npos,
                error.what());
          } catch (...) {
              BOOST_FAIL(
                "the stop raised something else than its engine's failure");
          }
      });
}

// What an initialization made is read back from the device before it is
// answered for: a journal whose first records the device did not keep is not a
// store.
SEASTAR_TEST_CASE(storage_stage_fake_reads_back_the_journals_it_made) {
    const auto journal = take(
      runtime::file_path::make(
        std::string{roots[0]} + "/shards/00000000/metadata/journal-00"));
    // The journal's file, and its last writes but the footer and the header.
    std::uint64_t object = 0, body = 0;
    const auto making = [](fake_stage& stage) -> seastar::future<> {
        stage.setup.journal = stage::small_journal(1);
        owners_type owners{seastar::default_smp_service_group()};
        const setup_type* shared = &stage.setup;
        std::exception_ptr failure;
        try {
            co_await owners.start(shared);
            const auto made = co_await stage.drive.lifecycle(
              broker::make_every_metadata(
                owners,
                stage.setup,
                [](const broker::unmade_journals& missing) {
                    require(missing.shards == 1, "no journal was missing");
                    return seastar::make_ready_future<>();
                }));
            require(made == 1, "no journal was made");
        } catch (...) {
            failure = std::current_exception();
        }
        co_await stage.drive.lifecycle(owners.stop());
        if (failure) std::rethrow_exception(failure);
    };
    co_await with_fake_stage({}, [&](fake_stage& stage) -> seastar::future<> {
        co_await making(stage);
        auto& files = stage.simulated.file_system();
        object = object_at(files, journal);
        body = writes_of(files, journal) - 2;
    });
    const auto flipped = take(
      fault_rule::make(
        take(fault_rule_id::make(1)),
        runtime::builtin_fault_point::file_write,
        runtime::fault_object_key::from_u64(object),
        take(runtime::fault_occurrence::make(body)),
        take(runtime::fault_occurrence::make(body)),
        fault_selector::once(),
        runtime::fault_decision::make_corrupt()));
    bool refused = false;
    co_await with_fake_stage(
      {flipped}, [&](fake_stage& stage) -> seastar::future<> {
          try {
              co_await making(stage);
          } catch (const broker::storage_start_refused& why) {
              BOOST_TEST_MESSAGE("refused: " << why.what());
              refused = why.verdict().action == broker::start_action::damage;
          }
      });
    BOOST_CHECK(refused);
}
