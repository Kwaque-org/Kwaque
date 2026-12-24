#include "src/runtime/first_failure.h"
#include "src/runtime/stall_watch.h"
#include "src/simulation/fake_file_test_support.h"
#include "src/simulation/tests/local_store_fixture.h"
#include "src/simulation/virtual_time.h"
#include "src/storage/footer_format.h"
#include "src/storage/idle_probe.h"
#include "src/storage/local_segment.h"
#include "src/storage/tests/local_store_contract.h"
#include "src/storage/tests/segment_lifecycle_contract.h"

#include <seastar/testing/test_case.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <cstdint>
#include <exception>
#include <memory>
#include <optional>
#include <utility>

namespace {
using namespace kwaque;
using namespace kwaque::simulation;
using namespace kwaque::storage;
using namespace kwaque::storage::testing::store_contract;
using namespace kwaque::simulation::testing::local_store_fixture;

// What the fake has applied that may change the device, and the objects it
// holds and has made.
struct counted_mutations final {
    fake_file_system* files;
    std::optional<std::uint64_t> operator()() const {
        const auto [held, made] = fake_file_test_access::object_counts(*files);
        std::uint64_t total = held + made;
        for (const auto point :
             {runtime::builtin_fault_point::file_write,
              runtime::builtin_fault_point::file_flush,
              runtime::builtin_fault_point::file_truncate,
              runtime::builtin_fault_point::file_rename,
              runtime::builtin_fault_point::file_remove,
              runtime::builtin_fault_point::directory_create,
              runtime::builtin_fault_point::directory_remove,
              runtime::builtin_fault_point::directory_sync})
            total += fake_file_test_access::total_occurrences(*files, point);
        return total;
    }
};
// The writes the fake is asked for to one file that reach past a size,
// from when it is watched until they are asked for.
class watched_writes final {
public:
    explicit watched_writes(fake_file_system& files)
      : files_(&files)
      , beyond_(std::make_shared<std::uint64_t>(0)) {}
    void watch(const runtime::file_path& path, std::uint64_t size) const {
        const auto object = take(
          fake_file_test_access::lookup(
            *files_,
            take(fake_file_test_access::resolve(*files_, path.value()))));
        *beyond_ = 0;
        fake_file_test_access::observe_writes(
          *files_,
          [object, size, beyond = beyond_](
            fake_object_id id,
            std::uint64_t position,
            std::size_t length) noexcept {
              if (id == object && position + length > size) ++*beyond;
          });
    }
    std::optional<std::uint64_t> beyond() const {
        fake_file_test_access::observe_writes(*files_, {});
        return *beyond_;
    }

private:
    fake_file_system* files_;
    std::shared_ptr<std::uint64_t> beyond_;
};

// Found by a run with nothing set to fail: creation order is deterministic, so
// a later environment makes the file the same object. With `point` another
// operation is counted.
struct write_target final {
    std::uint64_t object{0}, writes{0};
    runtime::builtin_fault_point point{
      runtime::builtin_fault_point::file_write};
    auto finder(fake_file_system& files) {
        return [this, &files](const runtime::file_path& path) {
            const auto found = take(
              fake_file_test_access::lookup(
                files,
                take(fake_file_test_access::resolve(files, path.value()))));
            object = found.value();
            writes = take(
              fake_file_test_access::occurrences(files, found, point));
            return false;
        };
    }
};

} // namespace

SEASTAR_TEST_CASE(segment_lifecycle_fake_sealed_under_readers) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          sealed_under_readers<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_sealed_on_demand) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::sealed_on_demand<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_one_transition_at_a_time) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          one_transition_at_a_time<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_roll_reported) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::roll_reported<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_restart_bound_reported) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          restart_bound_reported<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_age_reported) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::age_reported<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_lifetimes_told_without_sleeps) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          lifetimes_told_without_sleeps<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_lifetimes_beyond_the_top_level) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          lifetimes_beyond_the_top_level<simulation::monotonic_clock>(
            shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_created_ahead) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::created_ahead<
          simulation::monotonic_clock>(shared...);
    });
}

// A prepared segment's activation has the open of its data file refused for
// want of permission.
SEASTAR_TEST_CASE(segment_lifecycle_fake_activation_fails_device) {
    const auto detail = runtime::file_failure_detail::permission;
    write_target found{.point = runtime::builtin_fault_point::file_open};
    co_await with_local_store([&found, detail](auto& files, auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          activation_fails_device<simulation::monotonic_clock>(
            files, shared..., found.finder(files), detail);
    });
    BOOST_REQUIRE_NE(found.object, 0U);
    co_await with_local_store(
      [detail](auto&&... shared) {
          return storage::testing::segment_lifecycle_contract::
            activation_fails_device<simulation::monotonic_clock>(
              shared...,
              [](const runtime::file_path&) { return true; },
              detail);
      },
      {.faults = {fails_at(
         1,
         runtime::builtin_fault_point::file_open,
         found.object,
         found.writes + 1,
         detail)}});
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_prepared_ahead) {
    co_await with_local_store([](auto& files, auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::prepared_ahead<
          simulation::monotonic_clock>(
          files, shared..., counted_mutations{&files});
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_recycled_on_removal) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          recycled_on_removal<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_spare_beyond_its_first_step) {
    for (const bool ahead : {false, true})
        co_await with_local_store(
          [ahead](auto& files, auto&&... shared) {
              return storage::testing::segment_lifecycle_contract::
                spare_beyond_its_first_step<simulation::monotonic_clock>(
                  files, shared..., ahead, watched_writes{files});
          },
          {.long_run = true});
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_prepared_is_owed_until_made) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          prepared_is_owed_until_made<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_creations_on_one_short_share) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          creations_on_one_short_share<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_aligned_to_its_device) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          aligned_to_its_device<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_group_beyond_a_step) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          group_beyond_a_step<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_recycled_hundred_times) {
    co_await with_local_store(
      [](auto&&... shared) {
          return storage::testing::segment_lifecycle_contract::
            recycled_hundred_times<simulation::monotonic_clock>(shared...);
      },
      {.long_run = true});
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_failure_kinds) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::failure_kinds<
          simulation::monotonic_clock>(shared...);
    });
}

// Five seals over four slots hold more than the other cases: the long
// run's device handles, and more handle credits.
SEASTAR_TEST_CASE(segment_lifecycle_fake_sealed_in_slots) {
    co_await with_local_store(
      [](auto&&... shared) {
          return storage::testing::segment_lifecycle_contract::sealed_in_slots<
            simulation::monotonic_clock>(shared...);
      },
      {.long_run = true},
      {.handles = 48});
}

// The run's write as its segment is let go fails for want of space, and the
// seal writes it from the WAL.
SEASTAR_TEST_CASE(segment_lifecycle_fake_running_seal_of_held) {
    write_target found;
    co_await with_local_store([&found](auto& files, auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          running_seal_of_held<simulation::monotonic_clock>(
            files, shared..., found.finder(files));
    });
    BOOST_REQUIRE_NE(found.object, 0U);
    const auto next = take(runtime::fault_occurrence::make(found.writes + 1));
    co_await with_local_store(
      [](auto&&... shared) {
          return storage::testing::segment_lifecycle_contract::
            running_seal_of_held<simulation::monotonic_clock>(
              shared..., [](const runtime::file_path&) { return true; });
      },
      {.faults = {take(
         fault_rule::make(
           take(fault_rule_id::make(1)),
           runtime::builtin_fault_point::file_write,
           runtime::fault_object_key::from_u64(found.object),
           next,
           next,
           fault_selector::once(),
           take(
             runtime::fault_decision::make_file_failure(
               runtime::fault_action::file_failure_before_effect,
               runtime::file_failure_detail::no_space))))}});
}

// The segment's second group's write meets no space, and so does the seal's
// first write after it.
SEASTAR_TEST_CASE(segment_lifecycle_fake_running_seal_without_room) {
    write_target found;
    co_await with_local_store([&found](auto& files, auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          running_seal_without_room<simulation::monotonic_clock>(
            files, shared..., found.finder(files));
    });
    BOOST_REQUIRE_NE(found.object, 0U);
    co_await with_local_store(
      [](auto&&... shared) {
          return storage::testing::segment_lifecycle_contract::
            running_seal_without_room<simulation::monotonic_clock>(
              shared..., [](const runtime::file_path&) { return true; });
      },
      {.faults = {take(
         fault_rule::make(
           take(fault_rule_id::make(1)),
           runtime::builtin_fault_point::file_write,
           runtime::fault_object_key::from_u64(found.object),
           take(runtime::fault_occurrence::make(found.writes + 1)),
           take(runtime::fault_occurrence::make(found.writes + 2)),
           fault_selector::bounded_range(),
           take(
             runtime::fault_decision::make_file_failure(
               runtime::fault_action::file_failure_before_effect,
               runtime::file_failure_detail::no_space))))}});
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_failure_seals_collected) {
    co_await with_local_store(
      [](auto&&... shared) {
          return storage::testing::segment_lifecycle_contract::
            failure_seals_collected<simulation::monotonic_clock>(shared..., 64);
      },
      {.long_run = true});
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_concurrent_seals_decide) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          concurrent_seals_decide<simulation::monotonic_clock>(shared...);
    });
}

// The first failure seal's decision file fails its first unlink.
SEASTAR_TEST_CASE(segment_lifecycle_fake_failure_seal_unlink_failed) {
    write_target found{.point = runtime::builtin_fault_point::file_remove};
    co_await with_local_store([&found](auto& files, auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          failure_seal_unlink_failed<simulation::monotonic_clock>(
            files, shared..., found.finder(files), false);
    });
    BOOST_REQUIRE_NE(found.object, 0U);
    const auto first = take(runtime::fault_occurrence::make(found.writes + 1));
    co_await with_local_store(
      [](auto&&... shared) {
          return storage::testing::segment_lifecycle_contract::
            failure_seal_unlink_failed<simulation::monotonic_clock>(
              shared..., [](const runtime::file_path&) { return true; }, true);
      },
      {.faults = {take(
         fault_rule::make(
           take(fault_rule_id::make(1)),
           runtime::builtin_fault_point::file_remove,
           runtime::fault_object_key::from_u64(found.object),
           first,
           first,
           fault_selector::once(),
           take(
             runtime::fault_decision::make_file_failure(
               runtime::fault_action::file_failure_before_effect,
               runtime::file_failure_detail::device_io))))}});
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_running_seal) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::running_seal<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_idle_cost) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::idle_cost<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_idle_probe_watched) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::idle_probe_watched<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_device_watched) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::device_watched<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_promised_a_step_at_a_time) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          promised_a_step_at_a_time<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_steps_cut_by_the_share) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          steps_cut_by_the_share<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_placed_by_share) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::placed_by_share<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_kept_until_authorized) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          kept_until_authorized<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_removed_when_authorized) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          removed_when_authorized<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_failed_segment_discarded) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          failed_segment_discarded<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_rolls_wait_for_seals) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          rolls_wait_for_seals<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_creations_in_arrival_order) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          creations_in_arrival_order<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_recovering_bound) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::recovering_bound<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_closed_while_adoptable_waits_kept) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          closed_while_adoptable_waits<simulation::monotonic_clock>(
            shared..., false);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_closed_while_adoptable_waits_lent) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          closed_while_adoptable_waits<simulation::monotonic_clock>(
            shared..., true);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_removals_wait_for_places) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          removals_wait_for_places<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_transient_states_waited) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          transient_states_waited<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_given_up_waits) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::given_up_waits<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_sealed_room_shared) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::sealed_room_shared<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_sealed_room_close_unbegun) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          sealed_room_close_unbegun<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_sealed_surplus_keeps_its_place) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          sealed_surplus_keeps_its_place<simulation::monotonic_clock>(
            shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_sealed_room_evicts_longest_unused) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          sealed_room_evicts_longest_unused<simulation::monotonic_clock>(
            shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_sealed_room_wait_given_up) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          sealed_room_wait_given_up<simulation::monotonic_clock>(shared...);
    });
}

// As many streams as the fixture's budget holds reads for.
SEASTAR_TEST_CASE(segment_lifecycle_fake_read_fan_out) {
    co_await with_local_store(
      [](auto&&... shared) {
          return storage::testing::segment_lifecycle_contract::read_fan_out<
            simulation::monotonic_clock>(shared..., 96);
      },
      {},
      {.tasks = 4096, .bytes = byte_count{40_MiB}});
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_sealed_retry_lookups) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          sealed_retry_lookups<simulation::monotonic_clock>(shared...);
    });
}

// Looked at between every two of the environment's events.
SEASTAR_TEST_CASE(segment_lifecycle_fake_retry_lookups_through_seal) {
    co_await with_local_store([](
                                auto& files,
                                auto& owner,
                                const auto& spec,
                                auto& budget,
                                auto drive,
                                auto& timer) {
        return storage::testing::segment_lifecycle_contract::
          retry_lookups_through_seal<simulation::monotonic_clock>(
            files, owner, spec, budget, drive, timer, one_event{&drive.events});
    });
}

// The seal's last flush of the segment's data file fails, after its detach.
SEASTAR_TEST_CASE(segment_lifecycle_fake_seal_failed_after_detach) {
    write_target found{.point = runtime::builtin_fault_point::file_flush};
    co_await with_local_store([&found](auto& files, auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          seal_failed_after_detach<simulation::monotonic_clock>(
            files, shared..., found.finder(files));
    });
    BOOST_REQUIRE_NE(found.object, 0U);
    BOOST_REQUIRE_NE(found.writes, 0U);
    const auto last = take(runtime::fault_occurrence::make(found.writes));
    co_await with_local_store(
      [](auto&&... shared) {
          return storage::testing::segment_lifecycle_contract::
            seal_failed_after_detach<simulation::monotonic_clock>(
              shared..., [](const runtime::file_path&) { return true; });
      },
      {.faults = {take(
         fault_rule::make(
           take(fault_rule_id::make(1)),
           runtime::builtin_fault_point::file_flush,
           runtime::fault_object_key::from_u64(found.object),
           last,
           last,
           fault_selector::once(),
           take(
             runtime::fault_decision::make_file_failure(
               runtime::fault_action::file_failure_before_effect,
               runtime::file_failure_detail::no_space))))}});
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_seal_outcome_facts) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::seal_outcome_facts<
          simulation::monotonic_clock>(shared...);
    });
}

// A failure seal's index bundle, and the one after it, fail for want of space
// at the sync of the bundles' directory.
SEASTAR_TEST_CASE(segment_lifecycle_fake_failure_seal_index_published) {
    write_target found{.point = runtime::builtin_fault_point::directory_sync};
    // What the budget holds once the sealed owner is closed, in the run
    // with nothing failing; each later run must hold the same then.
    std::optional<workload_budget_snapshot> baseline;
    const auto settled = [&baseline](const workload_budget_snapshot& now) {
        if (!baseline) {
            baseline = now;
            return true;
        }
        return now.tasks == baseline->tasks && now.bytes == baseline->bytes
               && now.handles == baseline->handles;
    };
    co_await with_local_store(
      [&found, &settled](auto& files, auto&&... shared) {
          return storage::testing::segment_lifecycle_contract::
            failure_seal_index_published<simulation::monotonic_clock>(
              files,
              shared...,
              [finder = found.finder(files)](const runtime::file_path& path) {
                  static_cast<void>(finder(path));
                  return 0U;
              },
              settled);
      });
    BOOST_REQUIRE_NE(found.object, 0U);
    for (const unsigned failing : {1U, 2U}) {
        const auto from = take(
          runtime::fault_occurrence::make(found.writes + 2));
        const auto to = take(
          runtime::fault_occurrence::make(found.writes + 1 + failing));
        co_await with_local_store(
          [failing, &settled](auto&&... shared) {
              return storage::testing::segment_lifecycle_contract::
                failure_seal_index_published<simulation::monotonic_clock>(
                  shared...,
                  [failing](const runtime::file_path&) { return failing; },
                  settled);
          },
          {.faults = {take(
             fault_rule::make(
               take(fault_rule_id::make(1)),
               runtime::builtin_fault_point::directory_sync,
               runtime::fault_object_key::from_u64(found.object),
               from,
               to,
               fault_selector::bounded_range(),
               take(
                 runtime::fault_decision::make_file_failure(
                   runtime::fault_action::file_failure_before_effect,
                   runtime::file_failure_detail::no_space))))}});
    }
}

// A live seal's index bundle fails at the sync of the bundles' directory, once
// for want of space and once for its device.
SEASTAR_TEST_CASE(segment_lifecycle_fake_live_seal_index_told) {
    using storage::testing::segment_lifecycle_contract::index_fault;
    write_target found{.point = runtime::builtin_fault_point::directory_sync};
    co_await with_local_store([&found](auto& files, auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          live_seal_index_told<simulation::monotonic_clock>(
            files,
            shared...,
            [finder = found.finder(files)](const runtime::file_path& path) {
                static_cast<void>(finder(path));
                return index_fault::none;
            });
    });
    BOOST_REQUIRE_NE(found.object, 0U);
    const auto at = take(runtime::fault_occurrence::make(found.writes + 2));
    for (const auto fault : {index_fault::space, index_fault::device}) {
        const bool device = fault == index_fault::device;
        co_await with_local_store(
          [fault, device](auto&&... shared) {
              return storage::testing::segment_lifecycle_contract::
                live_seal_index_told<simulation::monotonic_clock>(
                  shared...,
                  [fault](const runtime::file_path&) { return fault; },
                  device);
          },
          {.faults = {take(
             fault_rule::make(
               take(fault_rule_id::make(1)),
               runtime::builtin_fault_point::directory_sync,
               runtime::fault_object_key::from_u64(found.object),
               at,
               at,
               fault_selector::once(),
               take(
                 runtime::fault_decision::make_file_failure(
                   runtime::fault_action::file_failure_before_effect,
                   device ? runtime::file_failure_detail::device_io
                          : runtime::file_failure_detail::no_space))))}});
    }
}

// The seal's index bundle fails as above, and a close follows the seal at
// once: the owner's, then the table's.
SEASTAR_TEST_CASE(segment_lifecycle_fake_index_publication_closed) {
    for (const bool owner_closes : {true, false}) {
        write_target found{
          .point = runtime::builtin_fault_point::directory_sync};
        co_await with_local_store([&found, owner_closes](
                                    auto& files, auto&&... shared) {
            return storage::testing::segment_lifecycle_contract::
              index_publication_closed<simulation::monotonic_clock>(
                files,
                shared...,
                owner_closes,
                [finder = found.finder(files)](const runtime::file_path& path) {
                    static_cast<void>(finder(path));
                    return 0U;
                });
        });
        BOOST_REQUIRE_NE(found.object, 0U);
        const auto at = take(runtime::fault_occurrence::make(found.writes + 2));
        co_await with_local_store(
          [owner_closes](auto&&... shared) {
              return storage::testing::segment_lifecycle_contract::
                index_publication_closed<simulation::monotonic_clock>(
                  shared..., owner_closes, [](const runtime::file_path&) {
                      return 1U;
                  });
          },
          {.faults = {take(
             fault_rule::make(
               take(fault_rule_id::make(1)),
               runtime::builtin_fault_point::directory_sync,
               runtime::fault_object_key::from_u64(found.object),
               at,
               at,
               fault_selector::once(),
               take(
                 runtime::fault_decision::make_file_failure(
                   runtime::fault_action::file_failure_before_effect,
                   runtime::file_failure_detail::no_space))))}});
    }
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_reads_carry_append_times) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          reads_carry_append_times<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_named_places_wait) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::named_places_wait<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_restart_rows_marked) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          restart_rows_marked<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_restart_rows_owed) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::restart_rows_owed<
          simulation::monotonic_clock>(shared...);
    });
}

// With one seal slot, a roll's seal and its segment's failure seal over a
// thousand seeds of order and steps between.
SEASTAR_TEST_CASE(segment_lifecycle_fake_seal_slot_before_turn) {
    for (std::uint64_t seed = 1; seed <= 1000; ++seed)
        co_await with_local_store([seed](auto&&... shared) {
            return storage::testing::segment_lifecycle_contract::
              seal_slot_before_turn<simulation::monotonic_clock>(
                shared..., seed);
        });
}

// The requests in flight behind a failed write end above the prefix the failed
// segment reports.
SEASTAR_TEST_CASE(segment_lifecycle_fake_failed_write_above_prefix) {
    write_target found;
    co_await with_local_store([&found](auto& files, auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          failed_write_above_prefix<simulation::monotonic_clock>(
            files, shared..., found.finder(files));
    });
    BOOST_REQUIRE_NE(found.object, 0U);
    const auto next = take(runtime::fault_occurrence::make(found.writes + 1));
    co_await with_local_store(
      [](auto&&... shared) {
          return storage::testing::segment_lifecycle_contract::
            failed_write_above_prefix<simulation::monotonic_clock>(
              shared..., [](const runtime::file_path&) { return true; }, true);
      },
      {.faults = {take(
         fault_rule::make(
           take(fault_rule_id::make(1)),
           runtime::builtin_fault_point::file_write,
           runtime::fault_object_key::from_u64(found.object),
           next,
           next,
           fault_selector::once(),
           take(
             runtime::fault_decision::make_file_failure(
               runtime::fault_action::file_failure_before_effect,
               runtime::file_failure_detail::device_io))))}});
}

// The failed segment's request write is held for 10 ms, far past the
// creation's own operations.
SEASTAR_TEST_CASE(segment_lifecycle_fake_failed_slot_keeps_its_place) {
    write_target found;
    co_await with_local_store([&found](auto& files, auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          failed_slot_keeps_its_place<simulation::monotonic_clock>(
            files, shared..., found.finder(files));
    });
    BOOST_REQUIRE_NE(found.object, 0U);
    const auto next = take(runtime::fault_occurrence::make(found.writes + 1));
    co_await with_local_store(
      [](auto&&... shared) {
          return storage::testing::segment_lifecycle_contract::
            failed_slot_keeps_its_place<simulation::monotonic_clock>(
              shared..., [](const runtime::file_path&) { return true; });
      },
      {.faults = {take(
         fault_rule::make(
           take(fault_rule_id::make(1)),
           runtime::builtin_fault_point::file_write,
           runtime::fault_object_key::from_u64(found.object),
           next,
           next,
           fault_selector::once(),
           runtime::fault_decision::make_delay(
             runtime::monotonic_duration{10'000'000})))}});
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_creation_waits_for_its_slot) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          creation_waits_for_its_slot<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_removal_resumed) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::removal_resumed<
          simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_removal_against_transitions) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          removal_against_transitions<simulation::monotonic_clock>(shared...);
    });
}

// The failure seal's sealed publication is refused for space at its rename,
// with both names unchanged.
SEASTAR_TEST_CASE(segment_lifecycle_fake_failure_seal_pointer_uncertain) {
    write_target found{.point = runtime::builtin_fault_point::file_rename};
    co_await with_local_store([&found](auto& files, auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          failure_seal_pointer_uncertain<simulation::monotonic_clock>(
            files, shared..., found.finder(files));
    });
    BOOST_REQUIRE_NE(found.object, 0U);
    BOOST_REQUIRE_NE(found.writes, 0U);
    const auto last = take(runtime::fault_occurrence::make(found.writes));
    co_await with_local_store(
      [](auto&&... shared) {
          return storage::testing::segment_lifecycle_contract::
            failure_seal_pointer_uncertain<simulation::monotonic_clock>(
              shared..., [](const runtime::file_path&) { return true; });
      },
      {.faults = {take(
         fault_rule::make(
           take(fault_rule_id::make(1)),
           runtime::builtin_fault_point::file_rename,
           runtime::fault_object_key::from_u64(found.object),
           last,
           last,
           fault_selector::once(),
           take(
             runtime::fault_decision::make_file_failure(
               runtime::fault_action::file_failure_before_effect,
               runtime::file_failure_detail::no_space))))}});
}

// The failure seal's sealed publication renames its pointer, then answers
// that space ran out.
SEASTAR_TEST_CASE(
  segment_lifecycle_fake_failure_seal_pointer_renamed_uncertain) {
    write_target found{.point = runtime::builtin_fault_point::file_rename};
    co_await with_local_store([&found](auto& files, auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          failure_seal_pointer_uncertain<simulation::monotonic_clock>(
            files, shared..., found.finder(files));
    });
    BOOST_REQUIRE_NE(found.object, 0U);
    BOOST_REQUIRE_NE(found.writes, 0U);
    const auto last = take(runtime::fault_occurrence::make(found.writes));
    co_await with_local_store(
      [](auto&&... shared) {
          return storage::testing::segment_lifecycle_contract::
            failure_seal_pointer_uncertain<simulation::monotonic_clock>(
              shared..., [](const runtime::file_path&) { return true; }, true);
      },
      {.faults = {take(
         fault_rule::make(
           take(fault_rule_id::make(1)),
           runtime::builtin_fault_point::file_rename,
           runtime::fault_object_key::from_u64(found.object),
           last,
           last,
           fault_selector::once(),
           take(
             runtime::fault_decision::make_file_failure(
               runtime::fault_action::file_failure_after_effect,
               runtime::file_failure_detail::no_space))))}});
}

// The simulated device keeps the failure seal waiting while the removal is
// asked.
SEASTAR_TEST_CASE(segment_lifecycle_fake_removal_against_failure_seal) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          removal_against_failure_seal<simulation::monotonic_clock>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_fake_revoked_in_flight) {
    co_await with_local_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::revoked_in_flight<
          simulation::monotonic_clock>(shared...);
    });
}

// The unlink of the segment's data file fails once, for a segment the table had
// let go and for one it still held.
SEASTAR_TEST_CASE(segment_lifecycle_fake_removal_retried) {
    std::uint64_t object = 0;
    co_await with_local_store(
      [&object](
        auto& files,
        auto& owner,
        const auto& spec,
        auto& budget,
        auto drive,
        auto& timer) -> seastar::future<> {
          co_await storage::testing::segment_lifecycle_contract::
            removal_retried<simulation::monotonic_clock>(
              files,
              owner,
              spec,
              budget,
              drive,
              timer,
              false,
              false,
              [&](const runtime::file_path& data) {
                  object = take(
                             fake_file_test_access::lookup(
                               files,
                               take(
                                 fake_file_test_access::resolve(
                                   files, data.value()))))
                             .value();
              });
      });
    BOOST_REQUIRE(object != 0);
    const auto first = take(runtime::fault_occurrence::make(1));
    for (const bool held : {false, true}) {
        std::vector<fault_rule> faults;
        faults.push_back(take(
          fault_rule::make(
            take(fault_rule_id::make(1)),
            runtime::builtin_fault_point::file_remove,
            runtime::fault_object_key::from_u64(object),
            first,
            first,
            fault_selector::once(),
            runtime::fault_decision::make_error())));
        co_await with_local_store(
          [held](auto&&... shared) {
              return storage::testing::segment_lifecycle_contract::
                removal_retried<simulation::monotonic_clock>(
                  shared..., true, held, [](const runtime::file_path&) {});
          },
          {.faults = std::move(faults)});
    }
}

// A device's segment alignment is what its files need, from 4 KiB to 32 KiB;
// one that needs 64 KiB is refused before any segment is made on it.
SEASTAR_TEST_CASE(local_segment_lifecycle_fake_device_alignment) {
    for (const std::uint32_t reported : {512U, 4096U, 32'768U, 65'536U}) {
        auto values = config_values({}, store_profile);
        values.file.disk_read_dma_alignment = reported;
        values.file.disk_write_dma_alignment = reported;
        values.file.disk_overwrite_dma_alignment = reported;
        auto target = take(
          environment::make(take(environment_config::make(std::move(values)))));
        ordered_driver drive{target->event_scheduler()};
        co_await target->start();
        std::exception_ptr failed;
        try {
            auto& files = target->file_system();
            take(
              co_await drive.lifecycle(files.create_directories(
                take(runtime::file_path::make("/kwaque/store")))));
            auto file = take(
              co_await drive.lifecycle(files.open(
                take(runtime::file_path::make("/kwaque/store/probe")),
                {.access = runtime::file_access::read_write, .create = true})));
            const auto geometry = take(file.geometry());
            const auto aligned = [&geometry](std::uint64_t direct_io_offset) {
                return device_segment_alignment(
                  {.read = geometry.read_alignment(),
                   .write = geometry.write_alignment(),
                   .overwrite = geometry.overwrite_alignment(),
                   .direct_io_offset = byte_count{direct_io_offset}});
            };
            const auto chosen = aligned(0);
            // A direct I/O offset alignment above the native ones is the
            // segment alignment, up to what every footer pads to.
            const auto offset = aligned(16_KiB);
            if (reported <= 16_KiB) {
                BOOST_REQUIRE(offset.has_value());
                BOOST_CHECK_EQUAL(offset->bytes().value(), 16_KiB);
            }
            BOOST_CHECK(!aligned(64_KiB).has_value());
            take(co_await drive.lifecycle(file.close()));
            if (reported <= maximum_segment_alignment_bytes.value()) {
                BOOST_REQUIRE(chosen.has_value());
                BOOST_CHECK_EQUAL(
                  chosen->bytes().value(),
                  std::max<std::uint64_t>(
                    reported, minimum_device_segment_alignment_bytes.value()));
                BOOST_CHECK(geometry.supports_disk_alignment(chosen->bytes()));
            } else {
                BOOST_REQUIRE(!chosen.has_value());
                BOOST_CHECK(chosen.error().code() == errc::unsupported_format);
                const auto field = [&chosen](runtime::operation_context_key key)
                  -> std::optional<std::uint64_t> {
                    for (std::size_t i = 0; i != chosen.error().context_size();
                         ++i)
                        if (
                          const auto at = chosen.error().context_at(i);
                          at && at->key == key)
                            return at->value;
                    return std::nullopt;
                };
                BOOST_CHECK(
                  field(runtime::operation_context_key::limit)
                  == maximum_segment_alignment_bytes.value());
                BOOST_CHECK(
                  field(runtime::operation_context_key::actual) == reported);
            }
        } catch (...) {
            failed = std::current_exception();
        }
        co_await drive.lifecycle(target->stop());
        if (failed) std::rethrow_exception(failed);
    }
}

// The idle probe needs no space: on a device filled until it refuses every
// allocation, where a probe that creates and truncates its file would fail,
// the probe's overwrite succeeds. Held, the overwrite is watched as
// any write-side operation is, and ends the judging once watched past the
// threshold.
SEASTAR_TEST_CASE(local_segment_lifecycle_fake_idle_probe_needs_no_space) {
    // The file system writes through these until it is destroyed.
    static runtime::stall_stamps stamps{1};
    auto values = config_values({}, store_profile);
    values.file.logical_capacity = byte_count{64_KiB};
    auto target = take(
      environment::make(take(environment_config::make(std::move(values)))));
    ordered_driver drive{target->event_scheduler()};
    co_await target->start();
    std::exception_ptr failed;
    try {
        auto& files = target->file_system();
        const auto root = take(runtime::file_path::make("/kwaque/store"));
        take(co_await drive.lifecycle(files.create_directories(root)));
        take(files.watch_device(
          root,
          runtime::file_flight_watch{
            []() noexcept { return simulation::monotonic_clock::now(); },
            stamps.at(0, 0)}));
        auto made = co_await drive.lifecycle(
          idle_probe::make(
            files,
            take(
              runtime::file_path::make(
                "/kwaque/store/" + std::string{local_deployment_probe_name})),
            byte_count{4_KiB}));
        BOOST_REQUIRE_MESSAGE(
          made.has_value(),
          "the probe was not made: "
            << static_cast<int>(made ? errc::success : made.error().code()));
        auto& probe = *made;
        runtime::first_failure closing;
        try {
            auto other = take(
              co_await drive.lifecycle(files.open(
                take(runtime::file_path::make("/kwaque/store/other")),
                {.access = runtime::file_access::read_write, .create = true})));
            // Filled until it refuses to allocate.
            bool refused = false;
            for (std::uint64_t at = 0; at < 64_KiB && !refused; at += 4_KiB) {
                const auto grown = co_await drive.lifecycle(other.write(
                  runtime::file_position{at},
                  take(
                    kwaque::bytes::fragmented_buffer::copy_of(
                      std::span<const char>{std::string(4_KiB, 'x')}))));
                refused = !grown;
            }
            // Its close reports the refused write again.
            static_cast<void>(co_await drive.lifecycle(other.close()));
            BOOST_CHECK(refused);
            BOOST_CHECK(co_await drive.lifecycle(probe.touch()));
            auto held = probe.touch();
            const auto started = stamps.at(0, 0)->start.load();
            constexpr std::uint64_t second = 1'000'000'000;
            runtime::stall_reading reading{
              stamps, 20 * second, second, started};
            bool early = false;
            for (std::uint64_t at = 1; at <= 20; ++at)
                early = early
                        || reading.read(started + at * second).has_value();
            const auto found = reading.read(started + 21 * second);
            const bool held_ended
              = (co_await drive.lifecycle(std::move(held))).has_value();
            BOOST_CHECK(held_ended);
            BOOST_CHECK(started != runtime::no_file_operation_in_flight);
            BOOST_CHECK(!early);
            BOOST_CHECK(
              found == (runtime::stalled_operation{0, 0, 21 * second}));
        } catch (...) {
            closing.observe(std::current_exception());
        }
        closing.observe(co_await drive.lifecycle(probe.close()));
        take(closing.outcome());
    } catch (...) {
        failed = std::current_exception();
    }
    co_await drive.lifecycle(target->stop());
    if (failed) std::rethrow_exception(failed);
}
