#include "src/base/units.h"
#include "src/broker/native_store_test_support.h"
#include "src/storage/tests/local_append_contract.h"
#include "src/storage/tests/recovery_successor_contract.h"
#include "src/storage/tests/segment_lifecycle_contract.h"

#include <seastar/core/coroutine.hh>
#include <seastar/testing/test_case.hh>

#include <boost/test/unit_test.hpp>

#include <cstddef>
#include <cstdint>

namespace {
using namespace kwaque;
namespace contract = storage::testing::local_append_contract;
using clock_type = broker::testing::native_clock;
using broker::testing::with_append_store;
} // namespace

SEASTAR_TEST_CASE(local_append_native_durable_append) {
    co_await with_append_store([](auto&&... shared) {
        return contract::durable_append<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_independent_alignments) {
    co_await with_append_store([](auto&&... shared) {
        return contract::durable_append<clock_type>(shared..., 4096);
    });
}

SEASTAR_TEST_CASE(local_append_native_placement_by_size) {
    co_await with_append_store([](auto&&... shared) {
        return contract::placement_by_size<clock_type>(shared..., false);
    });
}

// The same requests at three thresholds, each in a store of its own, with
// nothing held and with a hold.
SEASTAR_TEST_CASE(local_append_native_placement_ends) {
    for (const auto hold : {byte_count{}, byte_count{64_KiB}})
        co_await contract::placement_ends(
          [hold](byte_count placement)
            -> seastar::future<contract::placement_trace> {
              contract::placement_trace trace;
              co_await with_append_store(
                [&trace, placement, hold](auto&&... shared) {
                    return contract::placement_run<clock_type>(
                             shared..., placement, hold)
                      .then([&trace](contract::placement_trace run) {
                          trace = std::move(run);
                      });
                });
              co_return trace;
          },
          hold.value() != 0);
}

SEASTAR_TEST_CASE(local_append_native_occupancy_batching) {
    co_await with_append_store([](auto&&... shared) {
        return contract::occupancy_batching<clock_type>(shared..., false);
    });
}

SEASTAR_TEST_CASE(local_append_native_segment_orders_independent) {
    co_await with_append_store([](auto&&... shared) {
        return contract::segment_orders_independent<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_detached_order_holder) {
    co_await with_append_store([](auto&&... shared) {
        return contract::detached_order_holder<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_admission_units_in_order) {
    co_await with_append_store([](auto&&... shared) {
        return contract::admission_units_in_order<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_admission_units_follow_backing) {
    co_await with_append_store([](auto&&... shared) {
        return contract::admission_units_follow_backing<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_admission_start_checked) {
    co_await with_append_store([](auto&&... shared) {
        return contract::admission_start_checked<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_full_group_starts_next) {
    co_await with_append_store([](auto&&... shared) {
        return contract::full_group_starts_next<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_attach_takes_its_devices_latch) {
    co_await with_append_store([](auto&&... shared) {
        return contract::attach_takes_its_devices_latch<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_rejections_have_no_effect) {
    co_await with_append_store([](auto&&... shared) {
        return contract::rejections_have_no_effect<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_decode_allowance_only_for_decodes) {
    co_await with_append_store([](auto&&... shared) {
        return contract::decode_allowance_only_for_decodes<clock_type>(
          shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_rotation_before_freeze) {
    co_await with_append_store([](auto&&... shared) {
        return contract::rotation_before_freeze<clock_type>(shared...);
    });
}

// Native file systems give no flush count; the fake case checks it.
struct no_flush_count final {
    std::optional<std::uint64_t> operator()(const runtime::file_path&) const {
        return std::nullopt;
    }
};
SEASTAR_TEST_CASE(local_append_native_held_until_synced) {
    co_await with_append_store([](auto&&... shared) {
        return contract::held_until_synced<clock_type>(
          shared..., no_flush_count{});
    });
}

SEASTAR_TEST_CASE(local_append_native_rotation_syncs) {
    co_await with_append_store([](auto&&... shared) {
        return contract::rotation_syncs<clock_type>(
          shared..., no_flush_count{});
    });
}

SEASTAR_TEST_CASE(local_append_native_pressure_releases_holds) {
    co_await with_append_store([](auto&&... shared) {
        return contract::pressure_releases_holds<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_recovered_successor_native) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::recovery_successor_contract::
          recovered_successor<clock_type>(shared..., no_flush_count{});
    });
}

SEASTAR_TEST_CASE(local_recovery_repeated_restarts_native) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::recovery_successor_contract::repeated_restarts<
          clock_type>(shared...);
    });
}

// At every placement and hold.
SEASTAR_TEST_CASE(local_append_native_close_drains_accepted) {
    for (const auto profile : contract::placement_profiles)
        co_await with_append_store([profile](auto&&... shared) {
            return contract::close_drains_accepted<clock_type>(
              shared..., profile);
        });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_sealed_under_readers) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          sealed_under_readers<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_sealed_on_demand) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::sealed_on_demand<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_one_transition_at_a_time) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          one_transition_at_a_time<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_roll_reported) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::roll_reported<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_restart_bound_reported) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          restart_bound_reported<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_age_reported) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::age_reported<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_lifetimes_told_without_sleeps) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          lifetimes_told_without_sleeps<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_created_ahead) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::created_ahead<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_prepared_ahead) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::prepared_ahead<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_recycled_on_removal) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          recycled_on_removal<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_failure_kinds) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::failure_kinds<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_sealed_in_slots) {
    co_await with_append_store(
      [](auto&&... shared) {
          return storage::testing::segment_lifecycle_contract::sealed_in_slots<
            clock_type>(shared...);
      },
      48);
}

SEASTAR_TEST_CASE(segment_lifecycle_native_running_seal_of_held) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          running_seal_of_held<clock_type>(
            shared..., [](const runtime::file_path&) { return false; });
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_running_seal_without_room) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          running_seal_without_room<clock_type>(
            shared..., [](const runtime::file_path&) { return false; });
    });
}

// Sixty-four writable segments, each with the tasks and handle credits a
// writable segment takes.
SEASTAR_TEST_CASE(segment_lifecycle_native_writable_footprint) {
    co_await with_append_store(
      [](auto&&... shared) {
          return storage::testing::segment_lifecycle_contract::
            writable_footprint<clock_type>(shared...);
      },
      32 + 4 * 64,
      128 + 12 * 64);
}

SEASTAR_TEST_CASE(segment_lifecycle_native_failure_seals_collected) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          failure_seals_collected<clock_type>(shared..., 64);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_concurrent_seals_decide) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          concurrent_seals_decide<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_running_seal) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::running_seal<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_seal_outcome_facts) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::seal_outcome_facts<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_failure_seal_index_published) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          failure_seal_index_published<clock_type>(
            shared...,
            [](const runtime::file_path&) { return 0U; },
            [](const storage::workload_budget_snapshot&) { return true; });
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_idle_cost) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::idle_cost<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_device_watched) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::device_watched<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_placed_by_share) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::placed_by_share<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_kept_until_authorized) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          kept_until_authorized<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_removed_when_authorized) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          removed_when_authorized<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_failed_segment_discarded) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          failed_segment_discarded<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_rolls_wait_for_seals) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          rolls_wait_for_seals<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_creations_in_arrival_order) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          creations_in_arrival_order<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_recovering_bound) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::recovering_bound<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_closed_while_adoptable_waits_kept) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          closed_while_adoptable_waits<clock_type>(shared..., false);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_closed_while_adoptable_waits_lent) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          closed_while_adoptable_waits<clock_type>(shared..., true);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_removals_wait_for_places) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          removals_wait_for_places<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_transient_states_waited) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          transient_states_waited<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_given_up_waits) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::given_up_waits<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_sealed_room_shared) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::sealed_room_shared<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_sealed_room_close_unbegun) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          sealed_room_close_unbegun<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_sealed_surplus_keeps_its_place) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          sealed_surplus_keeps_its_place<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_sealed_room_evicts_longest_unused) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          sealed_room_evicts_longest_unused<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_sealed_room_wait_given_up) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          sealed_room_wait_given_up<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_read_fan_out) {
    co_await with_append_store(
      [](auto&&... shared) {
          return storage::testing::segment_lifecycle_contract::read_fan_out<
            clock_type>(shared..., 200);
      },
      32,
      4096);
}

SEASTAR_TEST_CASE(segment_lifecycle_native_sealed_retry_lookups) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          sealed_retry_lookups<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_retry_lookups_through_seal) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          retry_lookups_through_seal<clock_type>(
            shared...,
            storage::testing::segment_lifecycle_contract::reactor_step{});
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_reads_carry_append_times) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          reads_carry_append_times<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_named_places_wait) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::named_places_wait<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_restart_rows_marked) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          restart_rows_marked<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_restart_rows_owed) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::restart_rows_owed<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_seal_slot_before_turn) {
    for (std::uint64_t seed = 1; seed <= 8; ++seed)
        co_await with_append_store([seed](auto&&... shared) {
            return storage::testing::segment_lifecycle_contract::
              seal_slot_before_turn<clock_type>(shared..., seed);
        });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_removal_resumed) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::removal_resumed<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_removal_against_transitions) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          removal_against_transitions<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_revoked_in_flight) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::revoked_in_flight<
          clock_type>(shared...);
    });
}

// At every placement and hold.
SEASTAR_TEST_CASE(local_append_native_quiesce_drains_one_attachment) {
    for (const auto profile : contract::placement_profiles)
        co_await with_append_store([profile](auto&&... shared) {
            return contract::quiesce_drains_one_attachment<clock_type>(
              shared..., profile);
        });
}

SEASTAR_TEST_CASE(local_append_native_interest_ends_without_cancelling) {
    co_await with_append_store([](auto&&... shared) {
        return contract::interest_ends_without_cancelling<clock_type>(
          shared..., false);
    });
}

SEASTAR_TEST_CASE(local_append_native_deadline_detaches_waiter) {
    co_await with_append_store([](auto&&... shared) {
        return contract::deadline_detaches_waiter<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_abort_ends_freeze_and_room_waits) {
    co_await with_append_store([](auto&&... shared) {
        return contract::abort_ends_freeze_and_room_waits<clock_type>(
          shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_observed_wait_allocates_nothing) {
    co_await with_append_store([](auto&&... shared) {
        return contract::observed_wait_allocates_nothing<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_completed_retry_facts) {
    co_await with_append_store([](auto&&... shared) {
        return contract::completed_retry_facts<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_shutdown_stops_admission) {
    co_await with_append_store([](auto&&... shared) {
        return contract::shutdown_stops_admission<clock_type>(shared...);
    });
}

// At every placement and hold.
SEASTAR_TEST_CASE(local_append_native_concurrent_pipeline) {
    for (const auto profile : contract::placement_profiles)
        co_await with_append_store([profile](auto&&... shared) {
            return contract::concurrent_pipeline<clock_type>(
              shared..., profile);
        });
}

#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION) && !defined(SEASTAR_DEBUG)
SEASTAR_TEST_CASE(local_append_native_acceptance_allocation_cuts) {
    std::size_t reached = 0;
    for (std::size_t at = 0; at != 256; ++at) {
        bool injected = false;
        co_await with_append_store(
          [at, &injected](auto&&... shared) -> seastar::future<> {
              injected
                = co_await contract::acceptance_allocation_cut<clock_type>(
                  shared..., at);
          });
        if (!injected) break;
        ++reached;
    }
    BOOST_REQUIRE_GT(reached, 0U);
    BOOST_REQUIRE_LT(reached, 256U);
}
#endif

// Storage assigns 64 submissions holding units, queued at once in their
// segment's order, where its records end in call order; the tenth, given up
// while it waits, takes no place. The family's 64 requests need the task
// units and bytes of as many groups.
SEASTAR_TEST_CASE(local_append_native_submissions_assigned_in_order) {
    co_await with_append_store(
      [](auto&&... shared) {
          return contract::submissions_assigned_in_order<clock_type>(
            shared..., 64, 9, byte_count{24_MiB});
      },
      32,
      1024,
      byte_count{96_MiB});
}

// Requests holding units wait for the shard's forming places in arrival
// order, which takes more of them than the family's of the other cases.
SEASTAR_TEST_CASE(local_append_native_holders_wait_for_places) {
    co_await with_append_store(
      [](auto&&... shared) {
          return contract::holders_wait_for_places<clock_type>(
            shared..., byte_count{24_MiB});
      },
      32,
      1024,
      byte_count{96_MiB});
}

SEASTAR_TEST_CASE(local_append_native_submission_stored_as_its_child) {
    co_await with_append_store([](auto&&... shared) {
        return contract::submission_stored_as_its_child<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_unfrozen_failure_latches) {
    co_await with_append_store([](auto&&... shared) {
        return contract::unfrozen_failure_latches<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_pressure_keeps_holders_forming) {
    co_await with_append_store([](auto&&... shared) {
        return contract::pressure_keeps_holders_forming<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_aged_at_the_head) {
    co_await with_append_store([](auto&&... shared) {
        return contract::aged_at_the_head<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_quiesce_refuses_waiting_holders) {
    co_await with_append_store([](auto&&... shared) {
        return contract::quiesce_refuses_waiting_holders<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_room_wait_burns_nothing) {
    co_await with_append_store([](auto&&... shared) {
        return contract::room_wait_burns_nothing<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_freeze_moves_the_assigned_end) {
    co_await with_append_store([](auto&&... shared) {
        return contract::freeze_moves_the_assigned_end<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(local_append_native_overlapping_submissions) {
    for (std::uint64_t seed = 1; seed != 5; ++seed)
        co_await with_append_store([seed](auto&&... shared) {
            return contract::overlapping_submissions<clock_type>(
              shared..., seed, 8);
        });
}

#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION) && !defined(SEASTAR_DEBUG)
SEASTAR_TEST_CASE(local_append_native_submission_allocation_cuts) {
    std::size_t reached = 0;
    for (std::size_t at = 0; at != 256; ++at) {
        bool injected = false;
        co_await with_append_store(
          [at, &injected](auto&&... shared) -> seastar::future<> {
              injected
                = co_await contract::submission_allocation_cut<clock_type>(
                  shared..., at);
          });
        if (!injected) break;
        ++reached;
    }
    BOOST_TEST_MESSAGE("allocations cut: " << reached);
    BOOST_REQUIRE_GT(reached, 0U);
    BOOST_REQUIRE_LT(reached, 256U);
}
#endif

#if !defined(SEASTAR_DEBUG)
SEASTAR_TEST_CASE(local_append_native_close_before_group_runs) {
    co_await with_append_store([](auto&&... shared) {
        return contract::close_before_group_runs<clock_type>(shared...);
    });
}
#endif

SEASTAR_TEST_CASE(local_append_native_identity_and_rejections) {
    co_await with_append_store([](auto&&... shared) {
        return contract::identity_and_rejections<clock_type>(shared...);
    });
}

// The owner's stop, its close and a detach while requests wait for a place,
// for their order and for their units.
SEASTAR_TEST_CASE(local_append_native_waiters_refused_at_stop) {
    for (const auto end :
         {contract::waiters_ended_by::shutdown,
          contract::waiters_ended_by::close,
          contract::waiters_ended_by::detach})
        co_await with_append_store([end](auto&&... shared) {
            return contract::waiters_refused_at_stop<clock_type>(
              shared..., end);
        });
}

SEASTAR_TEST_CASE(local_append_native_wal_stopped_while_holders_form) {
    co_await with_append_store([](auto&&... shared) {
        return contract::wal_stopped_while_holders_form<clock_type>(shared...);
    });
}
