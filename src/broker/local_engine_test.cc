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

// The storage contracts that need the shard's second budget, the engine
// itself, or more than one device, on the production file system.
//
// What still runs on the simulated file system only, and why:
//  - the engine's removal cut after every scheduler event, every crash
//    sweep, and every history with a crash in it: a native device cannot be
//    crashed or stepped one event at a time;
//  - the checkpoint runs cut at every event, and the checkpoint
//    regressions: the same;
//  - a segment refused for the streams it holds: the limit is reached
//    before any I/O, so the backend changes nothing;
//  - the append cases that fail or delay a chosen flush (pressure before a
//    freeze, coalesced barriers, independent segment outcomes, a detached
//    deadline, barrier order, reordered completions, a WAL failure after a
//    segment, a close during a slow flush, a WAL that stops before
//    acceptance): a native file system fails and delays nothing on request;
//  - what is open while a group is in flight, and two requests of a segment
//    under one footer: natively an I/O may overtake an acceptance, so the
//    cases below look only at what holds once the requests are durable;
//  - adding a device to a store, and the check of every device before any
//    is changed: both crash the device, and one holds two owners of a
//    directory at once, which a host lock refuses;
//  - the engine cases that set a fault on a chosen operation, fill the
//    device, crash it, or step a start or a seal one scheduler event at a
//    time: the device-failure, full-device, failed-flush mode, restart
//    budget and restart job pool cases, for the reasons above.
namespace {
using namespace kwaque;
namespace contract = storage::testing::local_append_contract;
namespace histories = storage::testing::engine_history_contract;
namespace image = storage::testing::engine_fixture_contract;
namespace successor = storage::testing::recovery_successor_contract;
using clock_type = broker::testing::native_clock;
using verdict = storage::testing::engine_ledger::verdict;

// The churn below: this many segments take appends at one time, and this
// many times the oldest of them gives way to a new one.
constexpr std::uint8_t churn_writable = 4;
constexpr unsigned churn_cycles = 16;

// One device in a directory of its own: the body takes the appends' budget
// and the reserve.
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

// The checked-in store image on three directories, and the engine started
// on it.
seastar::future<> on_the_image(bool sealed) {
    co_await seastar::tmp_dir::do_with(
      runtime::testing::test_directory_template(),
      seastar::coroutine::lambda(
        [sealed](seastar::tmp_dir& directory) -> seastar::future<> {
            const auto& base = directory.get_path();
            co_await broker::testing::with_native_devices(
              std::array{base / "w", base / "a", base / "b"},
              image::devices,
              [sealed](
                auto& files,
                auto& owner,
                const auto& devices,
                auto& budget,
                auto& reserve,
                auto drive,
                auto& timer) {
                  return image::started_on_the_image<clock_type>(
                    files,
                    owner,
                    devices,
                    budget,
                    reserve,
                    drive,
                    timer,
                    sealed);
              });
        }));
}
// The same image after a crash lost segment A's blocks, and the engine
// started on it twice.
seastar::future<> materialized_on_the_image() {
    co_await seastar::tmp_dir::do_with(
      runtime::testing::test_directory_template(),
      seastar::coroutine::lambda(
        [](seastar::tmp_dir& directory) -> seastar::future<> {
            const auto& base = directory.get_path();
            co_await broker::testing::with_native_devices(
              std::array{base / "w", base / "a", base / "b"},
              image::devices,
              [](
                auto& files,
                auto& owner,
                const auto& devices,
                auto& budget,
                auto& reserve,
                auto drive,
                auto& timer) {
                  return image::materialized_on_the_image<clock_type>(
                    files, owner, devices, budget, reserve, drive, timer);
              });
        }));
}
// Three directories of their own, as the image is laid out on, and `body`
// run on them.
template<typename Body>
seastar::future<> on_three_directories(Body body) {
    co_await seastar::tmp_dir::do_with(
      runtime::testing::test_directory_template(),
      seastar::coroutine::lambda(
        [&body](seastar::tmp_dir& directory) -> seastar::future<> {
            const auto& base = directory.get_path();
            co_await broker::testing::with_native_devices(
              std::array{base / "w", base / "a", base / "b"},
              image::devices,
              std::move(body));
        }));
}
// The same image with one data device lost, then back.
seastar::future<> lost_device_on_the_image() {
    co_await seastar::tmp_dir::do_with(
      runtime::testing::test_directory_template(),
      seastar::coroutine::lambda(
        [](seastar::tmp_dir& directory) -> seastar::future<> {
            const auto& base = directory.get_path();
            co_await broker::testing::with_native_devices(
              std::array{base / "w", base / "a", base / "b"},
              image::devices,
              [](
                auto& files,
                auto& owner,
                const auto& devices,
                auto& budget,
                auto& reserve,
                auto drive,
                auto& timer) {
                  return image::lost_device_set_aside<clock_type>(
                    files, owner, devices, budget, reserve, drive, timer);
              });
        }));
}
} // namespace

SEASTAR_TEST_CASE(local_engine_native_recovered_sealed_while_running) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          recovered_sealed_while_running<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_recovered_seals_take_sealed_places) {
    co_await with_reserved_store([](auto&&... shared) {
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
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          failure_seal_holds_cutoff<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_started_and_restarted) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::started_and_restarted<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_checkpoint_withheld_on_latched_device) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          checkpoint_withheld_on_latched_device<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_discard_retired_by_checkpoint) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          discard_retired_by_checkpoint<clock_type>(shared...);
    });
}

// The stop comes as soon as the start has begun.
SEASTAR_TEST_CASE(local_engine_native_stopped_while_starting) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::stopped_while_starting<
          clock_type>(
          shared..., storage::testing::local_engine_contract::unstepped{});
    });
}

SEASTAR_TEST_CASE(local_engine_native_prepared_restarted) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::prepared_restarted<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_derived_segments) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::derived_segments<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_restart_marks_told) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::restart_marks_told<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_restart_mark_cadence) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::restart_mark_cadence<
          clock_type>(shared..., 10, false);
    });
}

SEASTAR_TEST_CASE(local_engine_native_release_syncs_holders) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::release_syncs_holders<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_release_held_back) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::release_held_back<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_placed_by_default) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::placed_by_default<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_stale_control_record_refused) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          stale_control_record_refused<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_stale_control_check_passes_spares) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          stale_control_check_passes_spares<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_temporaries_removed_at_start) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          temporaries_removed_at_start<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_temporaries_beyond_one_start) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          temporaries_beyond_one_start<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_temporaries_kept_before_bootstrap) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::local_engine_contract::
          temporaries_kept_before_bootstrap<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_engine_native_wal_files_held_across_starts) {
    co_await with_reserved_store([](auto&&... shared) {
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

// Defaults written in two places are one fact. The decision log's default
// is twice the table's default writable segments and the checkpoint's
// default discards. The bootstrap configuration's WAL keys default to the
// WAL writer's defaults, and its retained files are read within the WAL
// writer's own bounds.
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

// A relief at the retained limit refused for want of space, with requests
// holding units forming.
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

// One life with everything a history can ask, a clean restart and a second
// life, with a ledger of what the driver did and was told: after the
// restart every segment is found under one of its names and read back.
SEASTAR_TEST_CASE(engine_history_native_a_life_is_read_back) {
    co_await with_reserved_store(
      [](
        auto& files,
        auto& owner,
        const auto& spec,
        auto& budget,
        auto& reserve,
        auto drive,
        auto& timer) -> seastar::future<> {
          const auto report = co_await histories::run_history<clock_type>(
            files,
            owner,
            spec,
            budget,
            reserve,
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

// Segments are created, sealed and removed in a cycle with as many taking
// appends as the engine is set to let: each time the oldest is sealed,
// another takes its place and its requests, a checkpoint is taken and the
// sealed one is removed. Beside the shard a task of the appends' own group
// does nothing but yield, and how long it waited for a turn is how long the
// shard's work kept the reactor from a request. Nothing is drained for it:
// the reactor is never idle. Its longest wait is told, and is held to no
// bound until a measured run has set one.
SEASTAR_TEST_CASE(
  engine_history_native_segments_churn_beside_a_foreground_task) {
    co_await with_reserved_store(
      [](
        auto& files,
        auto& owner,
        const auto& spec,
        auto& budget,
        auto& reserve,
        auto,
        auto& timer) -> seastar::future<> {
          histories::history_settings settings;
          settings.engine.table.maximum_writable = churn_writable;
          settings.segments = churn_writable + churn_cycles;
          broker::testing::foreground probe;
          auto probing = seastar::with_scheduling_group(
            budget.scheduling_group(),
            [&probe] { return broker::testing::foreground_loop(probe); });
          histories::history_report report;
          std::exception_ptr failed;
          try {
              report = co_await histories::run_history<clock_type>(
                files,
                owner,
                spec,
                budget,
                reserve,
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

// The engine starts on a store image it never wrote: every record, the WAL
// and both segments are the checked-in files, in three directories.
SEASTAR_TEST_CASE(engine_fixture_native_started_on_the_image) {
    co_await on_the_image(false);
}

// The same image with its first segment sealed: a reader is given the two
// requests the image holds, byte for byte.
SEASTAR_TEST_CASE(engine_fixture_native_sealed_segment_read_from_the_image) {
    co_await on_the_image(true);
}

// The same image after a crash lost segment A's blocks while the WAL kept
// their PREPAREs: the start writes them back before it publishes A.
SEASTAR_TEST_CASE(engine_fixture_native_lost_blocks_written_from_the_wal) {
    co_await materialized_on_the_image();
}

// The same image with one data device lost, then back: the shard serves the
// rest and the lost device's segment answers unavailable.
SEASTAR_TEST_CASE(engine_fixture_native_lost_device_set_aside) {
    co_await lost_device_on_the_image();
}
