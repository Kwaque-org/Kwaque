#include "src/base/units.h"
#include "src/simulation/fake_file_test_support.h"
#include "src/simulation/tests/local_store_fixture.h"
#include "src/simulation/virtual_time.h"
#include "src/storage/tests/local_append_contract.h"
#include "src/storage/tests/local_store_contract.h"
#include "src/storage/tests/recovery_successor_contract.h"

#include <seastar/testing/test_case.hh>

#include <boost/test/unit_test.hpp>

#include <array>
#include <cstddef>
#include <optional>
#include <utility>

namespace {
using namespace kwaque;
using namespace kwaque::simulation;
using namespace kwaque::storage;
using namespace kwaque::storage::testing::store_contract;
using namespace kwaque::simulation::testing::local_store_fixture;
namespace contract = kwaque::storage::testing::local_append_contract;

// A file of the fixture and the flushes it has had once the fixture is
// attached. Creation order is deterministic, so a second environment with
// the same segments reproduces both.
struct flush_target final {
    std::uint64_t object{0};
    std::uint64_t flushes{0};
};
struct flush_targets final {
    flush_target wal;
    std::array<flush_target, 2> segments;
};
// The fixture's store, which holds the WAL and the control record, and a
// data device of its own beside it, which holds the segments: `body` runs
// on them as (files, owner, spec, data, budget, drive, timer).
template<typename Body>
seastar::future<>
on_data_device(Body body, std::vector<fault_rule> faults = {}) {
    co_await with_local_store(
      [&body](
        auto& files,
        auto&,
        const auto& spec,
        auto& budget,
        auto drive,
        auto& timer) -> seastar::future<> {
          const auto root = take(runtime::file_path::make("/kwaque/data"));
          take(co_await drive.lifecycle(files.create_directories(root)));
          // Its name survives a crash, as the fixture's store's does.
          take(
            fake_file_test_access::sync_directory(
              files, take(fake_file_test_access::resolve(files, "/kwaque"))));
          const std::array devices{
            spec, specification(root, {1, 2}, 0x55, local_device_role::data)};
          ownership_input owner{devices};
          co_await body(
            files, owner, devices[0], devices[1], budget, drive, timer);
      },
      {.faults = std::move(faults)});
}
// The same with two data devices beside the fixture's store, each holding
// one segment: `body` runs on them as (files, owner, spec, data, second,
// budget, drive, timer).
template<typename Body>
seastar::future<>
on_data_devices(Body body, std::vector<fault_rule> faults = {}) {
    co_await with_local_store(
      [&body](
        auto& files,
        auto&,
        const auto& spec,
        auto& budget,
        auto drive,
        auto& timer) -> seastar::future<> {
          const auto root = take(runtime::file_path::make("/kwaque/data"));
          const auto other = take(runtime::file_path::make("/kwaque/second"));
          for (const auto& made : {root, other})
              take(co_await drive.lifecycle(files.create_directories(made)));
          take(
            fake_file_test_access::sync_directory(
              files, take(fake_file_test_access::resolve(files, "/kwaque"))));
          const std::array devices{
            spec,
            specification(root, {1, 2}, 0x55, local_device_role::data),
            specification(other, {1, 3}, 0x66, local_device_role::data)};
          ownership_input owner{devices};
          co_await body(
            files,
            owner,
            devices[0],
            devices[1],
            devices[2],
            budget,
            drive,
            timer);
      },
      {.faults = std::move(faults)});
}

// A file's fake object and how often `point` met it so far.
flush_target occurred(
  fake_file_system& files,
  const runtime::file_path& path,
  runtime::builtin_fault_point point) {
    const auto object = take(
      fake_file_test_access::lookup(
        files, take(fake_file_test_access::resolve(files, path.value()))));
    return {
      object.value(),
      take(fake_file_test_access::occurrences(files, object, point))};
}
// The same, of its flushes and of its writes.
flush_target flushed(fake_file_system& files, const runtime::file_path& path) {
    return occurred(files, path, runtime::builtin_fault_point::file_flush);
}
flush_target written(fake_file_system& files, const runtime::file_path& path) {
    return occurred(files, path, runtime::builtin_fault_point::file_write);
}

// Where the fixture's segments are: on the device that holds the WAL; both
// on a data device of their own, as on_data_device() lays them out; the
// first with the WAL and the second on that data device; or each on a data
// device of its own, as on_data_devices() lays them out.
enum class layout : std::uint8_t { shared, separate, split, apart };

seastar::future<flush_targets>
calibrate(std::uint32_t segments, layout where = layout::shared) {
    flush_targets found;
    const auto run = [&found, segments, where](
                       auto& files,
                       auto& owner,
                       const local_device_spec& spec,
                       const local_device_spec* data,
                       const local_device_spec* second,
                       auto& budget,
                       auto drive,
                       auto& timer) -> seastar::future<> {
        // The device of each segment, as the cases lay them out.
        using devices = std::array<const local_device_spec*, 2>;
        const auto on = where == layout::shared     ? devices{}
                        : where == layout::separate ? devices{data, data}
                        : where == layout::split    ? devices{nullptr, data}
                                                    : devices{data, second};
        co_await contract::with_local_append<simulation::monotonic_clock>(
          files,
          owner,
          spec,
          budget,
          drive,
          timer,
          {.outstanding = 1, .segments = segments, .on = on},
          [&](auto&, auto& writer, auto&, auto&, auto&) -> seastar::future<> {
              const auto target = [&](const runtime::file_path& file) {
                  return flushed(files, file);
              };
              found.wal = target(
                contract::wal_path(spec, writer.prepared_head()->incarnation));
              for (std::uint32_t i = 0; i != segments; ++i)
                  found.segments[i] = target(
                    contract::segment_path(on[i] ? *on[i] : spec, i + 1U));
              co_return;
          });
    };
    switch (where) {
    case layout::shared:
        co_await with_local_store([&run](
                                    auto& files,
                                    auto& owner,
                                    const auto& spec,
                                    auto& budget,
                                    auto drive,
                                    auto& timer) {
            return run(
              files, owner, spec, nullptr, nullptr, budget, drive, timer);
        });
        break;
    case layout::separate:
    case layout::split:
        co_await on_data_device([&run](
                                  auto& files,
                                  auto& owner,
                                  const auto& spec,
                                  const auto& data,
                                  auto& budget,
                                  auto drive,
                                  auto& timer) {
            return run(
              files, owner, spec, &data, nullptr, budget, drive, timer);
        });
        break;
    case layout::apart:
        co_await on_data_devices([&run](
                                   auto& files,
                                   auto& owner,
                                   const auto& spec,
                                   const auto& data,
                                   const auto& second,
                                   auto& budget,
                                   auto drive,
                                   auto& timer) {
            return run(
              files, owner, spec, &data, &second, budget, drive, timer);
        });
        break;
    }
    co_return found;
}

// The nth next operation at `point` of a calibrated file, counted from
// `target` (as many as its calibration counted there), with one decision.
fault_rule operation_fault(
  std::uint64_t id,
  runtime::builtin_fault_point point,
  flush_target target,
  std::uint64_t nth,
  runtime::fault_decision decision) {
    const auto occurrence = take(
      runtime::fault_occurrence::make(target.flushes + nth));
    return take(
      fault_rule::make(
        take(fault_rule_id::make(id)),
        point,
        runtime::fault_object_key::from_u64(target.object),
        occurrence,
        occurrence,
        fault_selector::once(),
        decision));
}
// The flush'th next flush of a calibrated file, with one decision.
fault_rule flush_fault(
  std::uint64_t id,
  flush_target target,
  std::uint64_t flush,
  runtime::fault_decision decision) {
    return operation_fault(
      id, runtime::builtin_fault_point::file_flush, target, flush, decision);
}
runtime::fault_decision failed_flush(runtime::fault_action when) {
    return take(
      runtime::fault_decision::make_file_failure(
        when, runtime::file_failure_detail::device_io));
}
runtime::fault_decision slow_flush() {
    return runtime::fault_decision::make_delay(
      runtime::monotonic_duration{1'000'000'000});
}
// A write held for longer than any case waits on it unasked.
runtime::fault_decision held_write() {
    return runtime::fault_decision::make_delay(
      runtime::monotonic_duration{30'000'000'000});
}

// The flushes the fake counted for one file.
struct flush_count final {
    fake_file_system* files;
    std::optional<std::uint64_t>
    operator()(const runtime::file_path& path) const {
        return flushed(*files, path).flushes;
    }
};

} // namespace

SEASTAR_TEST_CASE(local_append_fake_durable_append) {
    co_await with_local_store([](auto&&... shared) {
        return contract::durable_append<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_independent_alignments) {
    co_await with_local_store([](auto&&... shared) {
        return contract::durable_append<simulation::monotonic_clock>(
          shared..., 4096);
    });
}

SEASTAR_TEST_CASE(local_append_fake_occupancy_batching) {
    co_await with_local_store([](auto&&... shared) {
        return contract::occupancy_batching<simulation::monotonic_clock>(
          shared..., true);
    });
}

SEASTAR_TEST_CASE(local_append_fake_segment_orders_independent) {
    co_await with_local_store([](auto&&... shared) {
        return contract::segment_orders_independent<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_detached_order_holder) {
    co_await with_local_store([](auto&&... shared) {
        return contract::detached_order_holder<simulation::monotonic_clock>(
          shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_admission_units_in_order) {
    co_await with_local_store([](auto&&... shared) {
        return contract::admission_units_in_order<simulation::monotonic_clock>(
          shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_admission_units_follow_backing) {
    co_await with_local_store([](auto&&... shared) {
        return contract::admission_units_follow_backing<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_admission_start_checked) {
    co_await with_local_store([](auto&&... shared) {
        return contract::admission_start_checked<simulation::monotonic_clock>(
          shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_full_group_starts_next) {
    co_await with_local_store([](auto&&... shared) {
        return contract::full_group_starts_next<simulation::monotonic_clock>(
          shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_multi_segment_group) {
    co_await with_local_store([](auto&&... shared) {
        return contract::multi_segment_group<simulation::monotonic_clock>(
          shared..., true);
    });
}

SEASTAR_TEST_CASE(local_append_fake_placement_by_size) {
    co_await with_local_store([](auto&&... shared) {
        return contract::placement_by_size<simulation::monotonic_clock>(
          shared..., true);
    });
}

// The same requests at three thresholds, each in a store of its own, with
// nothing held and with a hold, and the segments' flushes counted.
SEASTAR_TEST_CASE(local_append_fake_placement_ends) {
    for (const auto hold : {byte_count{}, byte_count{64_KiB}})
        co_await contract::placement_ends(
          [hold](byte_count placement)
            -> seastar::future<contract::placement_trace> {
              contract::placement_trace trace;
              co_await with_local_store(
                [&trace, placement, hold](auto& files, auto&&... shared) {
                    return contract::placement_run<simulation::monotonic_clock>(
                             files,
                             shared...,
                             placement,
                             hold,
                             flush_count{&files})
                      .then([&trace](contract::placement_trace run) {
                          trace = std::move(run);
                      });
                });
              co_return trace;
          },
          hold.value() != 0);
}

SEASTAR_TEST_CASE(local_append_fake_attach_takes_its_devices_latch) {
    co_await with_local_store([](auto&&... shared) {
        return contract::attach_takes_its_devices_latch<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_rejections_have_no_effect) {
    co_await with_local_store([](auto&&... shared) {
        return contract::rejections_have_no_effect<simulation::monotonic_clock>(
          shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_pressure_before_freeze) {
    co_await with_local_store([](auto&&... shared) {
        return contract::pressure_before_freeze<simulation::monotonic_clock>(
          shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_decode_allowance_only_for_decodes) {
    co_await with_local_store([](auto&&... shared) {
        return contract::decode_allowance_only_for_decodes<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_rotation_before_freeze) {
    co_await with_local_store([](auto&&... shared) {
        return contract::rotation_before_freeze<simulation::monotonic_clock>(
          shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_segment_handle_budget) {
    co_await with_local_store([](auto&&... shared) {
        return contract::segment_handle_budget<simulation::monotonic_clock>(
          shared...);
    });
}

SEASTAR_TEST_CASE(local_recovered_successor_fake) {
    co_await with_local_store([](auto& files, auto&&... shared) {
        return storage::testing::recovery_successor_contract::
          recovered_successor<simulation::monotonic_clock>(
            files, shared..., flush_count{&files});
    });
}

SEASTAR_TEST_CASE(local_checkpoint_fake_regressions) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::recovery_successor_contract::
          checkpoint_regressions<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(local_checkpoint_fake_detached_boundary_pinned) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::recovery_successor_contract::
          detached_boundary_pinned<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(local_checkpoint_fake_reclaims_within_the_retained_limit) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::recovery_successor_contract::
          retained_wal_reclaimed<simulation::monotonic_clock>(shared...);
    });
}

// Rotations sync what the closed files hold, held or not, so a shard that
// never asks for a sync stays within its retained limit.
SEASTAR_TEST_CASE(local_checkpoint_fake_retained_wal_synced) {
    for (const auto hold : {byte_count{}, byte_count{64_KiB}})
        co_await with_reserved_store([hold](auto&&... shared) {
            return storage::testing::recovery_successor_contract::
              retained_wal_synced<simulation::monotonic_clock>(shared..., hold);
        });
}

// The segment's first two syncs are slow: a rotation at the retained limit
// waits for them and goes on, and nothing deadlocks.
SEASTAR_TEST_CASE(local_checkpoint_fake_slow_sync_at_limit) {
    const auto targets = co_await calibrate(1);
    co_await with_store<true>(
      [](auto&&... shared) {
          return storage::testing::recovery_successor_contract::
            retained_wal_synced<simulation::monotonic_clock>(
              shared..., byte_count{64_KiB});
      },
      {.faults = {
         flush_fault(1, targets.segments[0], 1, slow_flush()),
         flush_fault(2, targets.segments[0], 2, slow_flush())}});
}

SEASTAR_TEST_CASE(local_checkpoint_fake_after_sync) {
    co_await with_reserved_store([](auto& files, auto&&... shared) {
        return storage::testing::recovery_successor_contract::
          checkpoint_after_sync<simulation::monotonic_clock>(
            files, shared..., flush_count{&files});
    });
}

SEASTAR_TEST_CASE(local_checkpoint_fake_retained_limit_pressure) {
    co_await with_reserved_store([](auto&&... shared) {
        return storage::testing::recovery_successor_contract::
          retained_wal_pressure<simulation::monotonic_clock>(shared...);
    });
}

// A checkpoint run cut after every number of scheduler events, once with
// unsynced names reverting at the crash and once with all of them surviving.
// Each cut is its own store, so no history depends on the one before it.
SEASTAR_TEST_CASE(local_checkpoint_fake_crash_at_every_cut) {
    for (const auto survive : {false, true}) {
        const auto crash = survive ? std::optional{fake_crash_policy{
                                       .namespace_percent = 100}}
                                   : std::nullopt;
        // Every cut where names revert, the ordinary crash; every second
        // one where they all survive.
        const std::uint32_t stride = survive ? 2 : 1;
        bool finished = false;
        std::uint32_t cut = 0;
        for (; !finished && cut < 2048; cut += stride)
            co_await with_local_store(
              [cut, &finished](
                auto& files,
                auto& owner,
                auto& spec,
                auto& budget,
                auto drive,
                auto& timer) -> seastar::future<> {
                  finished
                    = co_await storage::testing::recovery_successor_contract::
                      checkpoint_crash<simulation::monotonic_clock>(
                        files,
                        owner,
                        spec,
                        budget,
                        drive,
                        timer,
                        cut,
                        one_event{&drive.events});
              },
              {.crash = crash});
        BOOST_REQUIRE(finished);
        // Several operations lie between the first and the last effect.
        BOOST_CHECK(cut > 8);
    }
}

SEASTAR_TEST_CASE(local_recovery_repeated_restarts_fake) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::recovery_successor_contract::repeated_restarts<
          simulation::monotonic_clock>(shared...);
    });
}

// At every placement and hold.
SEASTAR_TEST_CASE(local_append_fake_close_drains_accepted) {
    for (const auto profile : contract::placement_profiles)
        co_await with_local_store([profile](auto&&... shared) {
            return contract::close_drains_accepted<simulation::monotonic_clock>(
              shared..., profile);
        });
}

// At every placement and hold.
SEASTAR_TEST_CASE(local_append_fake_quiesce_drains_one_attachment) {
    for (const auto profile : contract::placement_profiles)
        co_await with_local_store([profile](auto&&... shared) {
            return contract::quiesce_drains_one_attachment<
              simulation::monotonic_clock>(shared..., profile);
        });
}

SEASTAR_TEST_CASE(local_append_fake_barrier_coalescing) {
    co_await with_local_store([](auto&&... shared) {
        return contract::barrier_coalescing<simulation::monotonic_clock>(
          shared...);
    });
}

// The second segment is on a data device of its own.
SEASTAR_TEST_CASE(local_append_fake_independent_segment_outcomes) {
    const auto targets = co_await calibrate(2, layout::split);
    BOOST_REQUIRE_NE(targets.segments[1].object, 0U);
    co_await on_data_device(
      [](
        auto& files,
        auto& owner,
        const auto& spec,
        const auto& data,
        auto& budget,
        auto drive,
        auto& timer) {
          return contract::independent_segment_outcomes<
            simulation::monotonic_clock>(
            files, owner, spec, budget, drive, timer, data);
      },
      {flush_fault(
        1,
        targets.segments[1],
        1,
        failed_flush(runtime::fault_action::file_failure_before_effect))});
}

SEASTAR_TEST_CASE(local_append_fake_interest_ends_without_cancelling) {
    co_await with_local_store([](auto&&... shared) {
        return contract::interest_ends_without_cancelling<
          simulation::monotonic_clock>(shared..., true);
    });
}

SEASTAR_TEST_CASE(local_append_fake_deadline_detaches_waiter) {
    co_await with_local_store([](auto&&... shared) {
        return contract::deadline_detaches_waiter<simulation::monotonic_clock>(
          shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_abort_ends_freeze_and_room_waits) {
    co_await with_local_store([](auto&&... shared) {
        return contract::abort_ends_freeze_and_room_waits<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_observed_wait_allocates_nothing) {
    co_await with_local_store([](auto&&... shared) {
        return contract::observed_wait_allocates_nothing<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_completed_retry_facts) {
    co_await with_local_store([](auto&&... shared) {
        return contract::completed_retry_facts<simulation::monotonic_clock>(
          shared...);
    });
}

// The limit is reached before any I/O, so the fake backend alone runs it.
SEASTAR_TEST_CASE(local_append_fake_stream_limit_rolls) {
    co_await with_local_store([](auto&&... shared) {
        return contract::stream_limit_rolls<simulation::monotonic_clock>(
          shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_obligations_track_segments) {
    co_await with_local_store([](auto&&... shared) {
        return contract::obligations_track_segments<
          simulation::monotonic_clock>(shared..., true);
    });
}

SEASTAR_TEST_CASE(local_append_fake_shutdown_stops_admission) {
    co_await with_local_store([](auto&&... shared) {
        return contract::shutdown_stops_admission<simulation::monotonic_clock>(
          shared...);
    });
}

// The flush the placement does not wait for is the slow one.
SEASTAR_TEST_CASE(local_append_fake_barrier_order) {
    const auto targets = co_await calibrate(1);
    for (const bool segment_placed : {true, false})
        co_await with_local_store(
          [segment_placed](auto&&... shared) {
              return contract::barrier_order<simulation::monotonic_clock>(
                shared..., segment_placed);
          },
          {.faults = {flush_fault(
             1,
             segment_placed ? targets.wal : targets.segments[0],
             1,
             slow_flush())}});
}

// Results publish in file order whichever barrier finishes first, with the
// small groups written at once and held.
SEASTAR_TEST_CASE(local_append_fake_file_order_publication) {
    const auto targets = co_await calibrate(1);
    for (const auto hold : {byte_count{}, byte_count{64_KiB}})
        for (const bool wal_slow : {true, false})
            co_await with_local_store(
              [wal_slow, hold](auto&&... shared) {
                  return contract::file_order_publication<
                    simulation::monotonic_clock>(shared..., wal_slow, hold);
              },
              {.faults = {flush_fault(
                 1,
                 wal_slow ? targets.wal : targets.segments[0],
                 1,
                 slow_flush())}});
}

SEASTAR_TEST_CASE(local_append_fake_reordered_completions) {
    const auto targets = co_await calibrate(2);
    co_await with_local_store(
      [](auto&&... shared) {
          return contract::reordered_completions<simulation::monotonic_clock>(
            shared...);
      },
      {.faults = {flush_fault(1, targets.segments[0], 1, slow_flush())}});
}

// On the device that holds the WAL, and with the segment on one of its own.
SEASTAR_TEST_CASE(local_append_fake_wal_failure_after_segment) {
    for (const bool separate : {true, false}) {
        const auto targets = co_await calibrate(
          1, separate ? layout::separate : layout::shared);
        for (const auto hold : {byte_count{}, byte_count{64_KiB}}) {
            std::vector<fault_rule> faults{flush_fault(
              1,
              targets.wal,
              1,
              failed_flush(runtime::fault_action::file_failure_after_effect))};
            if (separate)
                co_await on_data_device(
                  [hold](
                    auto& files,
                    auto& owner,
                    const auto& spec,
                    const auto& data,
                    auto& budget,
                    auto drive,
                    auto& timer) {
                      return contract::wal_failure_after_segment<
                        simulation::monotonic_clock>(
                        files, owner, spec, budget, drive, timer, hold, &data);
                  },
                  std::move(faults));
            else
                co_await with_local_store(
                  [hold](auto&&... shared) {
                      return contract::wal_failure_after_segment<
                        simulation::monotonic_clock>(shared..., hold);
                  },
                  {.faults = std::move(faults)});
        }
    }
}

// The second segment's request is in flight, its write delayed, when the
// WAL's extension of its window fails for its device while no group waits
// on the WAL. A run with nothing failing finds the second segment's writes
// first, and then the WAL's head and the extension's flush, its latest.
SEASTAR_TEST_CASE(local_append_fake_segment_receipt_after_wal_failure) {
    std::vector<flush_target> found;
    co_await with_local_store([&found](auto& files, auto&&... shared) {
        return contract::segment_receipt_after_wal_failure<
          simulation::monotonic_clock>(
          files, shared..., [&found, &files](const runtime::file_path& path) {
              found.push_back(
                found.empty() ? written(files, path) : flushed(files, path));
              return false;
          });
    });
    BOOST_REQUIRE_EQUAL(found.size(), 2U);
    BOOST_REQUIRE_NE(found[1].flushes, 0U);
    co_await with_local_store(
      [](auto&&... shared) {
          return contract::segment_receipt_after_wal_failure<
            simulation::monotonic_clock>(
            shared..., [](const runtime::file_path&) { return true; });
      },
      {.faults = {
         flush_fault(
           1,
           {found[1].object, found[1].flushes - 1},
           1,
           failed_flush(runtime::fault_action::file_failure_before_effect)),
         operation_fault(
           2,
           runtime::builtin_fault_point::file_write,
           found[0],
           1,
           held_write())}});
}

// The same with the extension's truncate of the WAL file failing for its
// device instead of its flush; a run with nothing failing finds that
// truncate, the head's latest, first.
SEASTAR_TEST_CASE(local_append_fake_segment_receipt_after_wal_truncate) {
    std::vector<flush_target> found;
    co_await with_local_store([&found](auto& files, auto&&... shared) {
        return contract::segment_receipt_after_wal_failure<
          simulation::monotonic_clock>(
          files, shared..., [&found, &files](const runtime::file_path& path) {
              found.push_back(
                found.empty() ? written(files, path)
                              : occurred(
                                  files,
                                  path,
                                  runtime::builtin_fault_point::file_truncate));
              return false;
          });
    });
    BOOST_REQUIRE_EQUAL(found.size(), 2U);
    BOOST_REQUIRE_NE(found[1].flushes, 0U);
    const auto truncate = take(
      runtime::fault_occurrence::make(found[1].flushes));
    co_await with_local_store(
      [](auto&&... shared) {
          return contract::segment_receipt_after_wal_failure<
            simulation::monotonic_clock>(
            shared..., [](const runtime::file_path&) { return true; });
      },
      {.faults = {
         take(
           fault_rule::make(
             take(fault_rule_id::make(1)),
             runtime::builtin_fault_point::file_truncate,
             runtime::fault_object_key::from_u64(found[1].object),
             truncate,
             truncate,
             fault_selector::once(),
             failed_flush(runtime::fault_action::file_failure_before_effect))),
         operation_fault(
           2,
           runtime::builtin_fault_point::file_write,
           found[0],
           1,
           held_write())}});
}

// The first segment's sealed publication meets the sync of its directory
// failing for the device that holds the WAL and both segments; a run with
// nothing failing finds that directory and its syncs first.
SEASTAR_TEST_CASE(local_append_fake_segment_receipt_after_publication_failure) {
    flush_target found;
    co_await with_local_store([&found](auto& files, auto&&... shared) {
        return contract::segment_receipt_after_publication_failure<
          simulation::monotonic_clock>(
          files, shared..., [&found, &files](const runtime::file_path& path) {
              found = occurred(
                files, path, runtime::builtin_fault_point::directory_sync);
              return false;
          });
    });
    BOOST_REQUIRE_NE(found.object, 0U);
    const auto next = take(runtime::fault_occurrence::make(found.flushes + 1));
    co_await with_local_store(
      [](auto&&... shared) {
          return contract::segment_receipt_after_publication_failure<
            simulation::monotonic_clock>(
            shared..., [](const runtime::file_path&) { return true; });
      },
      {.faults = {take(
         fault_rule::make(
           take(fault_rule_id::make(1)),
           runtime::builtin_fault_point::directory_sync,
           runtime::fault_object_key::from_u64(found.object),
           next,
           next,
           fault_selector::once(),
           failed_flush(runtime::fault_action::file_failure_before_effect)))}});
}

// A seal on a latched device, latched before its retry bundle.
SEASTAR_TEST_CASE(local_append_fake_seal_withheld_before_bundle) {
    co_await with_local_store([](auto&&... shared) {
        return contract::seal_withheld_on_latched_device<
          simulation::monotonic_clock>(
          shared...,
          contract::latched_seal_step::bundle,
          [](const runtime::file_path&) { return true; });
    });
}

// The same latched while the sealed publication's temporary is written: a
// run with nothing failing finds that temporary, the seal's last write,
// first, and the next run delays its write.
SEASTAR_TEST_CASE(local_append_fake_seal_withheld_before_publication) {
    // Each new object's first write, at its start, in submission order.
    std::vector<std::uint64_t> objects;
    objects.reserve(256);
    co_await with_local_store([&objects](auto& files, auto&&... shared) {
        return contract::seal_withheld_on_latched_device<
          simulation::monotonic_clock>(
          files,
          shared...,
          contract::latched_seal_step::publication,
          [&objects, &files](const runtime::file_path&) {
              fake_file_test_access::observe_writes(
                files,
                [&objects](
                  fake_object_id object,
                  std::uint64_t position,
                  std::size_t) noexcept {
                    if (position == 0 && objects.size() != objects.capacity())
                        objects.push_back(object.value());
                });
              return false;
          });
    });
    BOOST_REQUIRE(!objects.empty());
    BOOST_TEST_MESSAGE(
      "writes at the start of an object: "
      << objects.size() << ", the last of object " << objects.back());
    co_await with_local_store(
      [](auto&&... shared) {
          return contract::seal_withheld_on_latched_device<
            simulation::monotonic_clock>(
            shared...,
            contract::latched_seal_step::publication,
            [](const runtime::file_path&) { return true; });
      },
      {.faults = {operation_fault(
         1,
         runtime::builtin_fault_point::file_write,
         {objects.back(), 0},
         1,
         held_write())}});
}

// The first segment's barrier flush fails for the device that holds the WAL;
// the second segment is on a data device of its own. A run with nothing
// failing finds the first segment's file and its flushes first.
SEASTAR_TEST_CASE(local_append_fake_wal_receipt_after_segment_failure) {
    flush_target found;
    co_await on_data_device([&found](
                              auto& files,
                              auto& owner,
                              const auto& spec,
                              const auto& data,
                              auto& budget,
                              auto drive,
                              auto& timer) {
        return contract::wal_receipt_after_segment_failure<
          simulation::monotonic_clock>(
          files,
          owner,
          spec,
          budget,
          drive,
          timer,
          data,
          [&found, &files](const runtime::file_path& path) {
              found = flushed(files, path);
              return false;
          });
    });
    BOOST_REQUIRE_NE(found.object, 0U);
    co_await on_data_device(
      [](
        auto& files,
        auto& owner,
        const auto& spec,
        const auto& data,
        auto& budget,
        auto drive,
        auto& timer) {
          return contract::wal_receipt_after_segment_failure<
            simulation::monotonic_clock>(
            files,
            owner,
            spec,
            budget,
            drive,
            timer,
            data,
            [](const runtime::file_path&) { return true; });
      },
      {flush_fault(
        1,
        found,
        1,
        failed_flush(runtime::fault_action::file_failure_before_effect))});
}

// The second segment's barrier flush fails for its data device, apart from
// the device that holds the WAL and the first segment. A run with nothing
// failing finds the second segment's file and its flushes first.
SEASTAR_TEST_CASE(local_append_fake_device_failure_kept_to_its_device) {
    flush_target found;
    co_await on_data_device([&found](
                              auto& files,
                              auto& owner,
                              const auto& spec,
                              const auto& data,
                              auto& budget,
                              auto drive,
                              auto& timer) {
        return contract::device_failure_kept_to_its_device<
          simulation::monotonic_clock>(
          files,
          owner,
          spec,
          budget,
          drive,
          timer,
          data,
          [&found, &files](const runtime::file_path& path) {
              found = flushed(files, path);
              return false;
          });
    });
    BOOST_REQUIRE_NE(found.object, 0U);
    co_await on_data_device(
      [](
        auto& files,
        auto& owner,
        const auto& spec,
        const auto& data,
        auto& budget,
        auto drive,
        auto& timer) {
          return contract::device_failure_kept_to_its_device<
            simulation::monotonic_clock>(
            files,
            owner,
            spec,
            budget,
            drive,
            timer,
            data,
            [](const runtime::file_path&) { return true; });
      },
      {flush_fault(
        1,
        found,
        1,
        failed_flush(runtime::fault_action::file_failure_before_effect))});
}

SEASTAR_TEST_CASE(local_append_fake_held_until_synced) {
    co_await with_local_store([](auto& files, auto&&... shared) {
        return contract::held_until_synced<simulation::monotonic_clock>(
          files, shared..., flush_count{&files});
    });
}

SEASTAR_TEST_CASE(local_append_fake_rotation_syncs) {
    co_await with_local_store([](auto& files, auto&&... shared) {
        return contract::rotation_syncs<simulation::monotonic_clock>(
          files, shared..., flush_count{&files});
    });
}

// Each segment's first sync is slow.
SEASTAR_TEST_CASE(local_append_fake_sync_limit) {
    const auto targets = co_await calibrate(2);
    for (const std::uint32_t syncs : {1U, 2U})
        co_await with_local_store(
          [syncs](auto& files, auto&&... shared) {
              return contract::sync_limit<simulation::monotonic_clock>(
                files, shared..., syncs, flush_count{&files});
          },
          {.faults = {
             flush_fault(1, targets.segments[0], 1, slow_flush()),
             flush_fault(2, targets.segments[1], 1, slow_flush())}});
}

SEASTAR_TEST_CASE(local_append_fake_pressure_releases_holds) {
    co_await with_local_store([](auto&&... shared) {
        return contract::pressure_releases_holds<simulation::monotonic_clock>(
          shared...);
    });
}

// Each segment is on a data device of its own.
SEASTAR_TEST_CASE(local_append_fake_every_failure_reported) {
    const auto targets = co_await calibrate(2, layout::apart);
    BOOST_REQUIRE_NE(targets.segments[1].object, 0U);
    co_await on_data_devices(
      [](
        auto& files,
        auto& owner,
        const auto& spec,
        const auto& data,
        const auto& second,
        auto& budget,
        auto drive,
        auto& timer) {
          return contract::every_failure_reported<simulation::monotonic_clock>(
            files, owner, spec, budget, drive, timer, data, second);
      },
      {flush_fault(
         1,
         targets.segments[1],
         1,
         failed_flush(runtime::fault_action::file_failure_before_effect)),
       flush_fault(
         2,
         targets.wal,
         2,
         failed_flush(runtime::fault_action::file_failure_after_effect))});
}

// Each history at each placement: written at once, held, and placed in the
// segment alone, which no WAL flush decides.
SEASTAR_TEST_CASE(local_append_fake_crash_histories) {
    using history = contract::survival_history;
    using placement = contract::survival_placement;
    const auto targets = co_await calibrate(1);
    for (const auto placed :
         {placement::wal, placement::held, placement::segment})
        for (const auto chosen :
             {history::both,
              history::wal_only,
              history::footer_only,
              history::neither,
              history::lost_wal_completion}) {
            std::vector<fault_rule> faults;
            if (chosen == history::wal_only || chosen == history::neither)
                faults.push_back(
                  flush_fault(1, targets.segments[0], 1, slow_flush()));
            if (chosen == history::footer_only || chosen == history::neither)
                faults.push_back(flush_fault(2, targets.wal, 1, slow_flush()));
            if (chosen == history::lost_wal_completion)
                faults.push_back(flush_fault(
                  2,
                  targets.wal,
                  1,
                  runtime::fault_decision::make_drop_completion()));
            co_await with_local_store(
              [chosen, placed](auto&&... shared) {
                  return contract::crash_history<simulation::monotonic_clock>(
                    shared..., chosen, placed);
              },
              {.faults = std::move(faults)});
        }
}

// At every placement and hold.
SEASTAR_TEST_CASE(local_append_fake_concurrent_pipeline) {
    for (const auto profile : contract::placement_profiles)
        co_await with_local_store([profile](auto&&... shared) {
            return contract::concurrent_pipeline<simulation::monotonic_clock>(
              shared..., profile);
        });
}

SEASTAR_TEST_CASE(local_append_fake_close_during_slow_flush) {
    const auto targets = co_await calibrate(1);
    co_await with_local_store(
      [](auto&&... shared) {
          return contract::close_during_slow_flush<simulation::monotonic_clock>(
            shared...);
      },
      {.faults = {flush_fault(1, targets.wal, 1, slow_flush())}});
}

#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION) && !defined(SEASTAR_DEBUG)
SEASTAR_TEST_CASE(local_append_fake_acceptance_allocation_cuts) {
    std::size_t reached = 0;
    for (std::size_t at = 0; at != 256; ++at) {
        bool injected = false;
        co_await with_local_store(
          [at, &injected](auto&&... shared) -> seastar::future<> {
              injected = co_await contract::acceptance_allocation_cut<
                simulation::monotonic_clock>(shared..., at);
          });
        if (!injected) break;
        ++reached;
    }
    BOOST_REQUIRE_GT(reached, 0U);
    BOOST_REQUIRE_LT(reached, 256U);
}
#endif

// Storage assigns submissions holding units where their segment's records
// end, in call order; one given up in its order takes no place.
SEASTAR_TEST_CASE(local_append_fake_submissions_assigned_in_order) {
    co_await with_local_store([](auto&&... shared) {
        return contract::submissions_assigned_in_order<
          simulation::monotonic_clock>(shared..., 4, 1, byte_count{4_MiB});
    });
}

SEASTAR_TEST_CASE(local_append_fake_submission_stored_as_its_child) {
    co_await with_local_store([](auto&&... shared) {
        return contract::submission_stored_as_its_child<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_unfrozen_failure_latches) {
    co_await with_local_store([](auto&&... shared) {
        return contract::unfrozen_failure_latches<simulation::monotonic_clock>(
          shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_pressure_keeps_holders_forming) {
    co_await with_local_store([](auto&&... shared) {
        return contract::pressure_keeps_holders_forming<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_aged_at_the_head) {
    co_await with_local_store([](auto&&... shared) {
        return contract::aged_at_the_head<simulation::monotonic_clock>(
          shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_quiesce_refuses_waiting_holders) {
    co_await with_local_store([](auto&&... shared) {
        return contract::quiesce_refuses_waiting_holders<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_room_wait_burns_nothing) {
    co_await with_local_store([](auto&&... shared) {
        return contract::room_wait_burns_nothing<simulation::monotonic_clock>(
          shared...);
    });
}

SEASTAR_TEST_CASE(local_append_fake_freeze_moves_the_assigned_end) {
    co_await with_local_store([](auto&&... shared) {
        return contract::freeze_moves_the_assigned_end<
          simulation::monotonic_clock>(shared...);
    });
}

// Seeded rounds of requests holding units overlapping in acceptance across
// two segments.
SEASTAR_TEST_CASE(local_append_fake_overlapping_submissions) {
    for (std::uint64_t seed = 1; seed != 33; ++seed)
        co_await with_local_store([seed](auto&&... shared) {
            return contract::overlapping_submissions<
              simulation::monotonic_clock>(shared..., seed, 12);
        });
}

#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION) && !defined(SEASTAR_DEBUG)
SEASTAR_TEST_CASE(local_append_fake_submission_allocation_cuts) {
    std::size_t reached = 0;
    for (std::size_t at = 0; at != 256; ++at) {
        bool injected = false;
        co_await with_local_store(
          [at, &injected](auto&&... shared) -> seastar::future<> {
              injected = co_await contract::submission_allocation_cut<
                simulation::monotonic_clock>(shared..., at);
          });
        if (!injected) break;
        ++reached;
    }
    BOOST_TEST_MESSAGE("allocations cut: " << reached);
    BOOST_REQUIRE_GT(reached, 0U);
    BOOST_REQUIRE_LT(reached, 256U);
}
#endif

SEASTAR_TEST_CASE(local_append_fake_wal_stops_before_acceptance) {
    co_await with_local_store([](auto&&... shared) {
        return contract::wal_stops_before_acceptance<
          simulation::monotonic_clock>(shared...);
    });
}

#if !defined(SEASTAR_DEBUG)
SEASTAR_TEST_CASE(local_append_fake_close_before_group_runs) {
    co_await with_local_store([](auto&&... shared) {
        return contract::close_before_group_runs<simulation::monotonic_clock>(
          shared...);
    });
}
#endif

SEASTAR_TEST_CASE(local_append_fake_identity_and_rejections) {
    co_await with_local_store([](auto&&... shared) {
        return contract::identity_and_rejections<simulation::monotonic_clock>(
          shared...);
    });
}

// A relief at the retained limit refused for want of space, with requests
// holding units forming.
SEASTAR_TEST_CASE(local_append_fake_relief_refused_for_space) {
    co_await with_reserved_store([](auto&&... shared) {
        return contract::relief_refused_for_space<simulation::monotonic_clock>(
          shared...);
    });
}

// The owner's stop, its close and a detach while requests wait for a place,
// for their order and for their units.
SEASTAR_TEST_CASE(local_append_fake_waiters_refused_at_stop) {
    for (const auto end :
         {contract::waiters_ended_by::shutdown,
          contract::waiters_ended_by::close,
          contract::waiters_ended_by::detach})
        co_await with_local_store([end](auto&&... shared) {
            return contract::waiters_refused_at_stop<
              simulation::monotonic_clock>(shared..., end);
        });
}

// The first request's WAL write is delayed and its WAL flush fails for the
// device. A run with nothing failing finds the WAL's head and its writes and
// flushes so far, first.
SEASTAR_TEST_CASE(local_append_fake_wal_failure_while_holders_form) {
    std::optional<std::pair<flush_target, flush_target>> found;
    co_await on_data_device([&found](
                              auto& files,
                              auto& owner,
                              const auto& spec,
                              const auto& data,
                              auto& budget,
                              auto drive,
                              auto& timer) {
        return contract::wal_failure_while_holders_form<
          simulation::monotonic_clock>(
          files,
          owner,
          spec,
          data,
          budget,
          drive,
          timer,
          [&found, &files](const runtime::file_path& path) {
              found.emplace(written(files, path), flushed(files, path));
              return false;
          });
    });
    BOOST_REQUIRE(found);
    co_await on_data_device(
      [](
        auto& files,
        auto& owner,
        const auto& spec,
        const auto& data,
        auto& budget,
        auto drive,
        auto& timer) {
          return contract::wal_failure_while_holders_form<
            simulation::monotonic_clock>(
            files,
            owner,
            spec,
            data,
            budget,
            drive,
            timer,
            [](const runtime::file_path&) { return true; });
      },
      {flush_fault(
         1,
         found->second,
         1,
         failed_flush(runtime::fault_action::file_failure_after_effect)),
       operation_fault(
         2,
         runtime::builtin_fault_point::file_write,
         found->first,
         1,
         held_write())});
}

// The WAL's flush of a group with a member on each device fails.
SEASTAR_TEST_CASE(local_append_fake_wal_group_failure_across_devices) {
    const auto targets = co_await calibrate(2, layout::split);
    co_await on_data_device(
      [](
        auto& files,
        auto& owner,
        const auto& spec,
        const auto& data,
        auto& budget,
        auto drive,
        auto& timer) {
          return contract::wal_group_failure_across_devices<
            simulation::monotonic_clock>(
            files, owner, spec, data, budget, drive, timer);
      },
      {flush_fault(
        1,
        targets.wal,
        1,
        failed_flush(runtime::fault_action::file_failure_after_effect))});
}

// The group commit's stop while requests holding units form.
SEASTAR_TEST_CASE(local_append_fake_wal_stopped_while_holders_form) {
    co_await with_local_store([](auto&&... shared) {
        return contract::wal_stopped_while_holders_form<
          simulation::monotonic_clock>(shared...);
    });
}
