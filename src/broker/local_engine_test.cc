#include "src/broker/native_store_test_support.h"
#include "src/config/bootstrap_config.h"
#include "src/runtime/testing/test_directory.h"
#include "src/storage/tests/engine_fixture_contract.h"
#include "src/storage/tests/engine_history.h"
#include "src/storage/tests/engine_history_contract.h"
#include "src/storage/tests/engine_ledger.h"
#include "src/storage/tests/local_append_contract.h"
#include "src/storage/tests/local_engine_contract.h"
#include "src/storage/tests/recovery_successor_contract.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/tmp_file.hh>

#include <boost/test/unit_test.hpp>

#include <array>
#include <cstdint>
#include <exception>
#include <string>
#include <utility>

// Cases that crash, fault or step a device stay on the simulated file system.
namespace {
using namespace kwaque;
namespace contract = storage::testing::local_append_contract;
namespace histories = storage::testing::engine_history_contract;
namespace image = storage::testing::engine_fixture_contract;
namespace successor = storage::testing::recovery_successor_contract;
using clock_type = broker::testing::native_clock;
using verdict = storage::testing::engine_ledger::verdict;

// Segments appended to at once, and how often the oldest gives way.
constexpr std::uint8_t churn_writable = 4;
constexpr unsigned churn_cycles = 16;

// One device in its own directory, with the appends' budget and the reserve.
template<typename Func>
seastar::future<> with_reserved_store(Func function) {
    co_await seastar::tmp_dir::do_with(
      runtime::testing::test_directory_template(),
      seastar::coroutine::lambda(
        [&function](seastar::tmp_dir& directory) -> seastar::future<> {
            co_await broker::testing::with_native_store(
              directory.get_path() / "store", std::move(function));
        }));
}
// The same with a budget for each role of an engine.
template<typename Func>
seastar::future<> with_engine_store(Func function) {
    co_await seastar::tmp_dir::do_with(
      runtime::testing::test_directory_template(),
      seastar::coroutine::lambda(
        [&function](seastar::tmp_dir& directory) -> seastar::future<> {
            co_await broker::testing::with_native_engine_store(
              directory.get_path() / "store", std::move(function));
        }));
}
// The same for a body that takes the appends' budget alone.
template<typename Func>
seastar::future<> with_local_store(Func function) {
    return with_reserved_store([function = std::move(function)](
                                 auto& files,
                                 auto& owner,
                                 const auto& spec,
                                 auto& budget,
                                 auto&,
                                 auto drive,
                                 auto& timer) mutable {
        return function(files, owner, spec, budget, drive, timer);
    });
}

// The checked-in store image on three directories, with the engine started.
seastar::future<> on_the_image(bool sealed) {
    co_await seastar::tmp_dir::do_with(
      runtime::testing::test_directory_template(),
      seastar::coroutine::lambda(
        [sealed](seastar::tmp_dir& directory) -> seastar::future<> {
            const auto& base = directory.get_path();
            co_await broker::testing::with_native_engine_devices(
              std::array{base / "w", base / "a", base / "b"},
              image::devices,
              [sealed](
                auto& files,
                auto& owner,
                const auto& devices,
                auto& budgets,
                auto drive,
                auto& timer) {
                  return image::started_on_the_image<clock_type>(
                    files, owner, devices, budgets, drive, timer, sealed);
              });
        }));
}
// The image after a crash lost segment A's blocks, started twice.
seastar::future<> materialized_on_the_image() {
    co_await seastar::tmp_dir::do_with(
      runtime::testing::test_directory_template(),
      seastar::coroutine::lambda(
        [](seastar::tmp_dir& directory) -> seastar::future<> {
            const auto& base = directory.get_path();
            co_await broker::testing::with_native_engine_devices(
              std::array{base / "w", base / "a", base / "b"},
              image::devices,
              [](
                auto& files,
                auto& owner,
                const auto& devices,
                auto& budgets,
                auto drive,
                auto& timer) {
                  return image::materialized_on_the_image<clock_type>(
                    files, owner, devices, budgets, drive, timer);
              });
        }));
}
template<typename Body>
seastar::future<> on_three_directories(Body body) {
    co_await seastar::tmp_dir::do_with(
      runtime::testing::test_directory_template(),
      seastar::coroutine::lambda(
        [&body](seastar::tmp_dir& directory) -> seastar::future<> {
            const auto& base = directory.get_path();
            co_await broker::testing::with_native_engine_devices(
              std::array{base / "w", base / "a", base / "b"},
              image::devices,
              std::move(body));
        }));
}
// The same image's three devices, and `body` run on them.
template<typename Body>
seastar::future<> on_the_image_devices(Body body) {
    co_await seastar::tmp_dir::do_with(
      runtime::testing::test_directory_template(),
      seastar::coroutine::lambda(
        [&body](seastar::tmp_dir& directory) -> seastar::future<> {
            const auto& base = directory.get_path();
            co_await broker::testing::with_native_engine_devices(
              std::array{base / "w", base / "a", base / "b"},
              image::devices,
              [&body](auto&... shared) { return body(shared...); });
        }));
}
} // namespace

SEASTAR_TEST_CASE(local_engine_native_start_within_charge) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::start_within_charge<
          clock_type>(shared...);
    });
}

// A restart reads back the largest batch the shard admits, compressed, with
// its read-back sets at the largest object the store holds.
SEASTAR_TEST_CASE(local_engine_native_maximal_prepare_at_floors) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          maximal_prepare_at_floors<clock_type>(shared...);
    });
}

// A restart over a catalog of 64 sealed segments and two with tails.
SEASTAR_TEST_CASE(local_engine_native_restart_within_lease_charge) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          restart_within_lease_charge<clock_type>(shared..., 64);
    });
}

// A metadata budget of exactly its owners' charge starts; a byte less is
// refused.
SEASTAR_TEST_CASE(local_engine_native_metadata_at_charge) {
    co_await seastar::tmp_dir::do_with(
      runtime::testing::test_directory_template(),
      seastar::coroutine::lambda(
        [](seastar::tmp_dir& directory) -> seastar::future<> {
            co_await broker::testing::with_native_classes(
              std::array{directory.get_path() / "store"},
              broker::testing::one_device,
              [](
                auto& files,
                auto& owner,
                const auto& devices,
                auto& manager,
                auto drive,
                auto& timer) {
                  return storage::testing::local_engine_contract::
                    metadata_at_charge<clock_type>(
                      files, owner, devices[0], manager, drive, timer);
              });
        }));
}

SEASTAR_TEST_CASE(local_engine_native_seal_past_catalog) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::seal_past_catalog<
          clock_type>(shared...);
    });
}

// The WAL's files are allocated and zeroed to the size a start is configured
// with, on a real file system.
SEASTAR_TEST_CASE(local_engine_native_wal_file_size_shrinks_at_start) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          wal_file_size_taken_at_start<clock_type>(
            shared..., byte_count{128_KiB}, byte_count{64_KiB});
    });
}

SEASTAR_TEST_CASE(local_engine_native_wal_file_size_grows_at_start) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          wal_file_size_taken_at_start<clock_type>(
            shared..., byte_count{64_KiB}, byte_count{128_KiB});
    });
}

// Two segments each below the restart roll floor.
SEASTAR_TEST_CASE(local_engine_native_small_unsealed_share) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::small_unsealed_share<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_recovered_sealed_while_running) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          recovered_sealed_while_running<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_recovered_seals_take_sealed_places) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          recovered_seals_take_sealed_places<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(engine_fixture_native_removal_beside_lost_device) {
    co_await on_three_directories([](auto&&... shared) {
        return image::removal_beside_lost_device<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(engine_fixture_native_pressure_names_lost_device) {
    co_await on_three_directories([](auto&&... shared) {
        return image::pressure_names_lost_device<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_failure_seal_holds_cutoff) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          failure_seal_holds_cutoff<clock_type>(shared...);
    });
}

// The stop's early notice fails nothing accepted.
SEASTAR_TEST_CASE(local_engine_native_stop_admission_keeps_accepted) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          stop_admission_keeps_accepted<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_started_and_restarted) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::started_and_restarted<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_checkpoint_withheld_on_latched_device) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          checkpoint_withheld_on_latched_device<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_discard_retired_by_checkpoint) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          discard_retired_by_checkpoint<clock_type>(shared...);
    });
}

// The stop comes as soon as the start has begun.
SEASTAR_TEST_CASE(local_engine_native_stopped_while_starting) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::stopped_while_starting<
          clock_type>(
          shared..., storage::testing::local_engine_contract::unstepped{});
    });
}

SEASTAR_TEST_CASE(local_engine_native_prepared_restarted) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::prepared_restarted<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_derived_segments) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::derived_segments<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_restart_marks_told) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::restart_marks_told<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_restart_mark_cadence) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::restart_mark_cadence<
          clock_type>(shared..., 10, false);
    });
}

SEASTAR_TEST_CASE(local_engine_native_release_syncs_holders) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::release_syncs_holders<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_release_held_back) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::release_held_back<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_placed_by_default) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::placed_by_default<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_stale_control_record_refused) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          stale_control_record_refused<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_record_before_rotation_refused) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          record_before_rotation_refused<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_stale_control_check_passes_spares) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          stale_control_check_passes_spares<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_temporaries_removed_at_start) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          temporaries_removed_at_start<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_temporaries_beyond_one_start) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          temporaries_beyond_one_start<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_temporaries_kept_before_bootstrap) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          temporaries_kept_before_bootstrap<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_wal_files_held_across_starts) {
    co_await with_engine_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          wal_files_held_across_starts<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_checkpoint_native_detached_boundary_pinned) {
    co_await with_local_store([](auto&&... shared) {
        return successor::detached_boundary_pinned<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_checkpoint_native_reclaims_within_the_retained_limit) {
    co_await with_reserved_store([](auto&&... shared) {
        return successor::retained_wal_reclaimed<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_checkpoint_native_retained_wal_synced) {
    for (const auto hold : {byte_count{}, byte_count{64_KiB}})
        co_await with_reserved_store([hold](auto&&... shared) {
            return successor::retained_wal_synced<clock_type>(shared..., hold);
        });
}

SEASTAR_TEST_CASE(local_checkpoint_native_after_sync) {
    co_await with_reserved_store([](auto&&... shared) {
        return successor::checkpoint_after_sync<clock_type>(
          shared...,
          [](const runtime::file_path&) -> std::optional<std::uint64_t> {
              return std::nullopt;
          });
    });
}

SEASTAR_TEST_CASE(local_checkpoint_native_retained_limit_pressure) {
    co_await with_reserved_store([](auto&&... shared) {
        return successor::retained_wal_pressure<clock_type>(shared...);
    });
}

// Defaults stated in two places agree.
SEASTAR_TEST_CASE(local_engine_defaults_agree) {
    BOOST_REQUIRE_EQUAL(
      storage::default_recovery_decisions,
      2 * storage::segment_table_config{}.maximum_writable
        + storage::checkpoint_pin_limits{}.decisions);
    const config::storage_config configured;
    BOOST_REQUIRE_EQUAL(
      configured.wal_file_bytes, storage::default_wal_file_bytes.value());
    BOOST_REQUIRE_EQUAL(
      configured.wal_retained_files, storage::default_retained_wal_files);
    const auto read = [](std::uint64_t files) {
        return config::parse_bootstrap_config(
                 "kwaque:\n  schema_version: 1\n  data_directory: "
                 "/var/lib/kwaque\n  storage:\n    devices: [{path: "
                 "/var/lib/kwaque, role: all}]\n    wal_retained_files: "
                 + std::to_string(files) + "\n")
          .has_value();
    };
    BOOST_REQUIRE(read(storage::minimum_retained_wal_files));
    BOOST_REQUIRE(read(storage::maximum_retained_wal_files));
    BOOST_REQUIRE(!read(storage::minimum_retained_wal_files - 1));
    BOOST_REQUIRE(!read(storage::maximum_retained_wal_files + 1));
    co_return;
}

SEASTAR_TEST_CASE(local_append_native_relief_refused_for_space) {
    co_await with_reserved_store([](auto&&... shared) {
        return contract::relief_refused_for_space<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_multi_segment_group) {
    co_await with_local_store([](auto&&... shared) {
        return contract::multi_segment_group<clock_type>(shared..., false);
    });
}

SEASTAR_TEST_CASE(local_append_native_segment_handle_budget) {
    co_await with_local_store([](auto&&... shared) {
        return contract::segment_handle_budget<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_obligations_track_segments) {
    co_await with_local_store([](auto&&... shared) {
        return contract::obligations_track_segments<clock_type>(
          shared..., false);
    });
}

// A life, a clean restart and a second life: every segment reads back.
SEASTAR_TEST_CASE(engine_history_native_a_life_is_read_back) {
    co_await with_engine_store(
      [](
        auto& files,
        auto& owner,
        const auto& spec,
        auto& budgets,
        auto drive,
        auto& timer) -> seastar::future<> {
          const auto report = co_await histories::run_history<clock_type>(
            files,
            owner,
            spec,
            budgets,
            drive,
            timer,
            broker::testing::one_turn{},
            storage::testing::whole_life_history(),
            {});
          BOOST_REQUIRE_MESSAGE(
            report.verdict == verdict::holds,
            "verdict " << storage::testing::verdict_name(report.verdict)
                       << " about " << report.about);
          BOOST_CHECK_EQUAL(report.lives, 2U);
      });
}

// Segment churn beside a task that only yields; its longest wait is reported
// and held to no bound until a measured run sets one.
SEASTAR_TEST_CASE(
  engine_history_native_segments_churn_beside_a_foreground_task) {
    co_await with_engine_store(
      [](
        auto& files,
        auto& owner,
        const auto& spec,
        auto& budgets,
        auto,
        auto& timer) -> seastar::future<> {
          histories::history_settings settings;
          settings.engine.table.maximum_writable = churn_writable;
          settings.segments = churn_writable + churn_cycles;
          broker::testing::foreground probe;
          auto probing = seastar::with_scheduling_group(
            budgets.appends.scheduling_group(),
            [&probe] { return broker::testing::foreground_loop(probe); });
          histories::history_report report;
          std::exception_ptr failed;
          try {
              report = co_await histories::run_history<clock_type>(
                files,
                owner,
                spec,
                budgets,
                broker::testing::waiting_driver{},
                timer,
                broker::testing::one_yield{},
                storage::testing::churned_history(churn_writable, churn_cycles),
                {},
                {},
                std::move(settings));
          } catch (...) {
              failed = std::current_exception();
          }
          probe.stop = true;
          co_await std::move(probing);
          if (failed) std::rethrow_exception(failed);
          BOOST_REQUIRE_MESSAGE(
            report.verdict == verdict::holds,
            "verdict " << storage::testing::verdict_name(report.verdict)
                       << " about " << report.about);
          BOOST_CHECK_EQUAL(report.lives, 2U);
          BOOST_CHECK_EQUAL(report.writable, std::uint32_t{churn_writable});
          BOOST_CHECK_GT(probe.turns, 0U);
          BOOST_TEST_MESSAGE(
            "a foreground task took "
            << probe.turns << " turns and waited at most "
            << probe.longest_nanoseconds << " ns for one");
      });
}

SEASTAR_TEST_CASE(engine_fixture_native_started_on_the_image) {
    co_await on_the_image(false);
}

// A reader is given the image's two requests, byte for byte.
SEASTAR_TEST_CASE(engine_fixture_native_sealed_segment_read_from_the_image) {
    co_await on_the_image(true);
}

// The start writes back from the WAL's PREPAREs before it publishes A.
SEASTAR_TEST_CASE(engine_fixture_native_lost_blocks_written_from_the_wal) {
    co_await materialized_on_the_image();
}

// The lost device's segment answers unavailable; the rest is served.
SEASTAR_TEST_CASE(engine_fixture_native_lost_device_set_aside) {
    co_await on_the_image_devices([](auto&... shared) {
        return image::lost_device_set_aside<clock_type>(shared...);
    });
}

// The image opened without one of its data devices, which the start is told of.
SEASTAR_TEST_CASE(engine_fixture_native_opened_without_a_device) {
    co_await on_the_image_devices([](auto&... shared) {
        return image::opened_without_a_device<clock_type>(shared...);
    });
}

// A device another shard failed, on the production file system: the store's
// device and two data devices, each in its own directory.
SEASTAR_TEST_CASE(local_engine_native_device_failed_from_another_shard) {
    co_await seastar::tmp_dir::do_with(
      runtime::testing::test_directory_template(),
      seastar::coroutine::lambda(
        [](seastar::tmp_dir& directory) -> seastar::future<> {
            const auto& base = directory.get_path();
            co_await broker::testing::with_native_engine_devices(
              std::array{base / "store", base / "data", base / "spare"},
              [](
                std::array<runtime::file_path, 3> roots,
                const std::array<storage::local_directory_identity, 3>&
                  directories) {
                  using storage::local_device_role;
                  using storage::testing::store_contract::specification;
                  return std::array{
                    specification(std::move(roots[0]), directories[0], 0x33),
                    specification(
                      std::move(roots[1]),
                      directories[1],
                      0x55,
                      local_device_role::data),
                    specification(
                      std::move(roots[2]),
                      directories[2],
                      0x66,
                      local_device_role::data)};
              },
              [](
                auto& files,
                auto& owner,
                const auto& devices,
                auto& budgets,
                auto drive,
                auto& timer) {
                  return storage::testing::local_engine_contract::
                    device_failed_from_another_shard<clock_type>(
                      files,
                      owner,
                      devices[0],
                      devices[1],
                      devices[2],
                      budgets,
                      drive,
                      timer);
              });
        }));
}
