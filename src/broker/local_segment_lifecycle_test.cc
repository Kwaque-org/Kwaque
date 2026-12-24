#include "src/broker/native_store_test_support.h"
#include "src/storage/tests/segment_lifecycle_contract.h"

#include <seastar/core/coroutine.hh>
#include <seastar/testing/test_case.hh>

#include <cstdint>

namespace {
using namespace kwaque;
using clock_type = broker::testing::native_clock;
using broker::testing::with_append_store;
} // namespace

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

SEASTAR_TEST_CASE(segment_lifecycle_native_spare_beyond_its_first_step) {
    for (const bool ahead : {false, true})
        co_await with_append_store([ahead](auto&&... shared) {
            return storage::testing::segment_lifecycle_contract::
              spare_beyond_its_first_step<clock_type>(shared..., ahead);
        });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_prepared_is_owed_until_made) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          prepared_is_owed_until_made<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_creations_on_one_short_share) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          creations_on_one_short_share<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_aligned_to_its_device) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          aligned_to_its_device<clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_group_beyond_a_step) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          group_beyond_a_step<clock_type>(shared...);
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

SEASTAR_TEST_CASE(segment_lifecycle_native_idle_probe_watched) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::idle_probe_watched<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_device_watched) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::device_watched<
          clock_type>(shared...);
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_promised_a_step_at_a_time) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          promised_a_step_at_a_time<clock_type>(shared...);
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

// As many streams as the fixture's budget holds reads for. Below 52 MiB a
// shuffled task order runs out of cache room: a load then funded by its own
// reader is not waited for, and the streams that ask for its page are refused.
SEASTAR_TEST_CASE(segment_lifecycle_native_read_fan_out) {
    co_await with_append_store(
      [](auto&&... shared) {
          return storage::testing::segment_lifecycle_contract::read_fan_out<
            clock_type>(shared..., 200);
      },
      32,
      4096,
      byte_count{56_MiB});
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

// A native device's write cannot be held: the failed segment's request runs as
// the device takes it.
SEASTAR_TEST_CASE(segment_lifecycle_native_failed_slot_keeps_its_place) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          failed_slot_keeps_its_place<clock_type>(
            shared..., [](const runtime::file_path&) { return false; });
    });
}

SEASTAR_TEST_CASE(segment_lifecycle_native_creation_waits_for_its_slot) {
    co_await with_append_store([](auto&&... shared) {
        return storage::testing::segment_lifecycle_contract::
          creation_waits_for_its_slot<clock_type>(shared...);
    });
}
