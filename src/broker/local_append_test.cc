#include "src/base/units.h"
#include "src/broker/native_store_test_support.h"
#include "src/storage/tests/local_append_contract.h"
#include "src/storage/tests/recovery_successor_contract.h"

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

// The same requests at three thresholds, with and without a hold.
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

// Submissions are assigned in call order; one given up while it waits takes
// no place.
SEASTAR_TEST_CASE(local_append_native_submissions_assigned_in_order) {
    co_await with_append_store(
      [](auto&&... shared) {
          return contract::submissions_assigned_in_order<clock_type>(
            shared..., 64, 9, byte_count{32_MiB});
      },
      32,
      1024,
      byte_count{96_MiB});
}

// Requests holding units wait for forming places in arrival order.
SEASTAR_TEST_CASE(local_append_native_holders_wait_for_places) {
    co_await with_append_store(
      [](auto&&... shared) {
          return contract::holders_wait_for_places<clock_type>(
            shared..., byte_count{32_MiB});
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

// Stop, close and detach while requests wait for a place, order or units.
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
