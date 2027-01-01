#include "src/base/units.h"
#include "src/broker/fatal_action.h"
#include "src/broker/reactor_headroom.h"
#include "src/broker/startup_policy.h"
#include "src/broker/storage_directories.h"
#include "src/broker/storage_plan.h"
#include "src/bytes/allocation_profile.h"
#include "src/config/bootstrap_config.h"
#include "src/metadata/group_machine.h"
#include "src/raft/group_log.h"
#include "src/raft/journal.h"
#include "src/raft/journal_charge.h"
#include "src/resource/resource_config.h"
#include "src/resource/resource_manager.h"
#include "src/resource/resource_registry.h"
#include "src/resource/workload_class.h"
#include "src/runtime/production/clocks.h"
#include "src/runtime/production/file.h"
#include "src/runtime/stall_watch.h"
#include "src/storage/local_engine_fitting.h"
#include "src/storage/local_store_bootstrap.h"
#include "src/storage/tests/engine_budgets.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/app-template.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/testing/test_case.hh>

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <cinttypes>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace {
using namespace kwaque;
// The fitting of the engine a production shard runs.
using production_fitting = storage::local_engine_fitting<
  runtime::production::file_system,
  broker::storage_directories,
  runtime::production::monotonic_clock>;
using broker::budget_cut;
using resource::workload_class;
using storage::workload_budget_limits;

constexpr auto shard_descriptors = storage::testing::shipped_shard_descriptors;

// A registry and manager whose classes are larger than any shard a case
// tries, so the plan's budgets of any memory up to `memory` can be cut.
template<typename Body>
seastar::future<> with_cut(Body body, std::uint64_t memory = 16_GiB) {
    auto config = resource::resource_config::from_total_memory(
                    byte_count{memory})
                    .value();
    resource::resource_registry registry;
    co_await registry.start(config);
    std::exception_ptr first;
    {
        resource::resource_manager manager{registry.handles()};
        try {
            co_await manager.start();
            const budget_cut cut = storage::testing::manager_cut(manager);
            co_await body(cut);
        } catch (...) {
            first = std::current_exception();
        }
        co_await manager.stop();
    }
    co_await registry.stop();
    if (first) std::rethrow_exception(first);
}

storage::local_engine_config defaults() {
    return broker::engine_configuration(config::bootstrap_config{}, 1).value();
}
raft::journal_config journal() {
    return broker::journal_configuration(config::bootstrap_config{}, 1).value();
}

resource::resource_config classes_at(std::uint64_t memory) {
    auto classes = broker::shard_classes(byte_count{memory});
    BOOST_REQUIRE(classes.has_value());
    return std::move(*classes);
}

std::uint64_t foreground(const resource::resource_config& classes) {
    return classes.budget(workload_class::foreground_protocol).value();
}

// The least memory whose plan holds from the registry's least to `through`,
// with the shipped unit's descriptors.
seastar::future<std::uint64_t> floor_of(
  const budget_cut& cut,
  const storage::local_engine_config& configured,
  std::uint64_t through = 1_GiB) {
    const auto least
      = co_await broker::least_planned_memory<production_fitting>(
        cut,
        configured,
        journal(),
        shard_descriptors,
        resource::resource_config::minimum_total_memory(),
        byte_count{through});
    BOOST_REQUIRE(least.has_value() && least->has_value());
    co_return (*least)->value();
}

#if !defined(SEASTAR_DEFAULT_ALLOCATOR)
// What a scan of every MiB from `from` to `to` found: the first memory whose
// plan holds, and those above it refused.
struct scanned final {
    std::optional<std::uint64_t> first;
    std::vector<std::uint64_t> refused;
};
scanned scan(
  const budget_cut& cut,
  const storage::local_engine_config& configured,
  std::uint64_t from,
  std::uint64_t to) {
    scanned found;
    const auto began = std::chrono::steady_clock::now();
    for (auto memory = from; memory <= to; memory += 1_MiB) {
        const auto plan = broker::plan_shard<production_fitting>(
          cut, classes_at(memory), configured, journal(), shard_descriptors);
        if (plan) {
            if (!found.first) found.first = memory;
        } else {
            BOOST_REQUIRE_MESSAGE(
              std::holds_alternative<broker::plan_shortfall>(plan.error()),
              broker::describe_refusal(plan.error()));
            if (found.first) found.refused.push_back(memory);
        }
    }
    const auto took = std::chrono::steady_clock::now() - began;
    std::printf(
      "%" PRIu64 " to %" PRIu64 " MiB: first holding %" PRIu64
      " MiB, %zu refused above it (%.1f s)\n",
      from / 1_MiB,
      to / 1_MiB,
      found.first.value_or(0) / 1_MiB,
      found.refused.size(),
      std::chrono::duration<double>(took).count());
    for (const auto memory : found.refused)
        std::printf("  refused at %" PRIu64 " MiB\n", memory / 1_MiB);
    std::fflush(stdout);
    return found;
}

bool full_sweeps() { return std::getenv("KWAQUE_FULL_SWEEPS") != nullptr; }
#endif

const broker::plan_shortfall& shortfall_of(const broker::plan_result& plan) {
    BOOST_REQUIRE(!plan.has_value());
    const auto* short_of = std::get_if<broker::plan_shortfall>(&plan.error());
    BOOST_REQUIRE_MESSAGE(
      short_of != nullptr, broker::describe_refusal(plan.error()));
    return *short_of;
}

bool within(
  const storage::workload_charge& held, const workload_budget_limits& limits) {
    return held.bytes <= limits.bytes && held.tasks <= limits.tasks
           && held.handles <= limits.handles;
}

void print_plan(std::uint64_t memory, const broker::storage_plan& plan) {
    const auto& fitted = plan.configuration;
    std::printf(
      "plan %" PRIu64 " MiB: F %" PRIu64 ", A %" PRIu64 "/%" PRIu32 "/%" PRIu32
      ", R %" PRIu64 "/%" PRIu32 "/%" PRIu32 ", cache %" PRIu64
      ", later %" PRIu64 ", M %" PRIu64 "/%" PRIu32 "/%" PRIu32 ", X %" PRIu64
      "/%" PRIu32 "/%" PRIu32 ", lease %" PRIu64 "/%" PRIu32 "/%" PRIu32
      " (%.0f %%), W %" PRIu32 " (first %" PRIu32 ", ceiling %" PRIu32
      "), C %" PRIu32 " > %" PRIu64 " places, U %" PRIu64 " = %" PRIu64
      " + %" PRIu64 ", start at C %" PRIu64 "/%" PRIu64 "/%" PRIu64
      ", metadata %" PRIu64 "/%" PRIu64 "/%" PRIu64 ", seals %" PRIu32
      ", observers %" PRIu32 ", reads %" PRIu64 "/%" PRIu64 "/%" PRIu64
      ": %" PRIu32 " sealed, %" PRIu32 " slots, %" PRIu32 " streams\n",
      memory / 1_MiB,
      plan.shared.value(),
      plan.limits.appends.bytes.value(),
      plan.limits.appends.tasks,
      plan.limits.appends.handles,
      plan.limits.readers.bytes.value(),
      plan.limits.readers.tasks,
      plan.limits.readers.handles,
      fitted.cache.capacity.value(),
      plan.later_users.value(),
      plan.limits.metadata.bytes.value(),
      plan.limits.metadata.tasks,
      plan.limits.metadata.handles,
      plan.limits.maintenance.bytes.value(),
      plan.limits.maintenance.tasks,
      plan.limits.maintenance.handles,
      plan.limits.lease.bytes.value(),
      plan.limits.lease.tasks,
      plan.limits.lease.handles,
      100.0 * static_cast<double>(plan.limits.lease.bytes.value())
        / static_cast<double>(plan.shared.value()),
      fitted.table.maximum_writable,
      plan.first_writable,
      plan.writable_ceiling,
      fitted.table.maximum_restart_catalog,
      fitted.table.listed_unsealed(),
      plan.owners_appends.value() + plan.owners_readers.value(),
      plan.owners_appends.value(),
      plan.owners_readers.value(),
      plan.start.bytes.value(),
      plan.start.tasks,
      plan.start.handles,
      plan.metadata_held.bytes.value(),
      plan.metadata_held.tasks,
      plan.metadata_held.handles,
      fitted.table.maximum_seals,
      fitted.commit.maximum_observers,
      plan.reads.bytes.value(),
      plan.reads.tasks,
      plan.reads.handles,
      fitted.table.maximum_open_sealed,
      fitted.cache.load_slots,
      *fitted.consume_streams);
    std::fflush(stdout);
}

// Every check a plan's figures must pass.
void check_plan(
  const budget_cut& cut,
  const resource::resource_config& classes,
  std::uint64_t descriptors,
  const broker::storage_plan& plan) {
    const auto shared = foreground(classes);
    const std::array budgets{
      &plan.limits.appends,
      &plan.limits.readers,
      &plan.limits.metadata,
      &plan.limits.journal,
      &plan.limits.state,
      &plan.limits.maintenance,
      &plan.limits.lease};
    std::uint64_t handles = 0;
    for (const auto* budget : budgets) {
        BOOST_CHECK_MESSAGE(
          budget->bytes.value() != 0 && budget->tasks != 0
            && budget->handles != 0,
          "a budget of the plan holds nothing of a unit");
        BOOST_CHECK_MESSAGE(
          budget->tasks <= 65536 && budget->handles <= 65536,
          "a budget of the plan holds more than a budget may");
        // The test default of 64 tasks, 64 MiB and 64 handles is no
        // production budget's.
        const workload_budget_limits test_default{};
        BOOST_CHECK_MESSAGE(
          budget->tasks != test_default.tasks
            || budget->bytes != test_default.bytes
            || budget->handles != test_default.handles,
          "a budget of the plan took the test default");
        handles += budget->handles;
    }
    // Each class's budgets within the class: the foreground class's running
    // budgets and what is held back for later users; the owners at the
    // fitted W and the start's lease beside them; the metadata and the
    // maintenance their classes; the descriptors the shard's.
    BOOST_CHECK_EQUAL(
      plan.limits.appends.bytes.value() + plan.limits.readers.bytes.value()
        + plan.later_users.value(),
      shared);
    // The appends at most half the class, a quarter held back for later
    // users, the readers the rest.
    BOOST_CHECK_LE(plan.limits.appends.bytes.value(), shared / 2);
    BOOST_CHECK_EQUAL(plan.later_users.value(), shared / 4);
    BOOST_CHECK_EQUAL(
      plan.owners_appends.value() + plan.owners_readers.value()
        + plan.limits.lease.bytes.value(),
      shared);
    BOOST_CHECK_LE(
      plan.owners_appends.value(), plan.limits.appends.bytes.value());
    // The readers' budget holds what reads hold beside its owners, whose page
    // cache keeps its capacity: the cache is given what the rest leaves at the
    // first stage's writable segments, half the budget at least.
    const auto reading = plan.owners_readers.value() + plan.reads.bytes.value();
    BOOST_CHECK_LE(reading, plan.limits.readers.bytes.value());
    if (plan.configuration.table.maximum_writable == plan.first_writable)
        BOOST_CHECK_EQUAL(reading, plan.limits.readers.bytes.value());
    BOOST_CHECK_LE(plan.reads.tasks, plan.limits.readers.tasks);
    BOOST_CHECK_LE(plan.reads.handles, plan.limits.readers.handles);
    BOOST_CHECK_GE(
      plan.configuration.cache.capacity.value(),
      plan.limits.readers.bytes.value() / 2);
    // The metadata class is the engine's need of it, the journal's budget and
    // that of the state in memory. Above their least the journal's histories
    // have a quarter of what is left to both, and never more than its files can
    // fill or than the groups' need leaves.
    BOOST_CHECK_EQUAL(
      plan.limits.metadata.bytes.value() + plan.limits.journal.bytes.value()
        + plan.limits.state.bytes.value(),
      classes.budget(workload_class::metadata).value());
    const auto least = raft::journal::least_history(plan.journal).value();
    const auto most = raft::journal::most_history(plan.journal).value();
    const auto history = plan.journal.history_bytes.value();
    const auto both = history + plan.limits.state.bytes.value();
    // Whatever the histories have, the groups have what they hold with
    // nothing in them and as much again.
    const auto need
      = broker::plan_detail::state_need(
          *cut(workload_class::metadata, plan.limits.state),
          byte_count{
            2 * metadata::group_machine::at_rest(plan.journal.groups).value()})
          .value()
          .value();
    BOOST_CHECK_GE(plan.limits.state.bytes.value(), need);
    BOOST_CHECK_EQUAL(
      history, std::max(least, std::min({both / 4, both - need, most})));
    BOOST_CHECK_LE(
      most,
      plan.journal.files * plan.journal.file_bytes.value() / 192
        * raft::record_place_charge.value());
    std::printf(
      "metadata at %" PRIu64 " MiB: %" PRIu64 " KiB of histories, of %" PRIu64
      " that the files can use, %" PRIu64 " KiB of state\n",
      plan.memory.value() / 1_MiB,
      history / 1_KiB,
      most / 1_KiB,
      plan.limits.state.bytes.value() / 1_KiB);
    {
        const auto budget = cut(workload_class::metadata, plan.limits.journal);
        const auto held = raft::journal_charge(*budget, plan.journal);
        BOOST_REQUIRE(held.has_value());
        BOOST_CHECK_EQUAL(
          held->bytes.value(), plan.limits.journal.bytes.value());
        BOOST_CHECK_EQUAL(held->tasks, plan.limits.journal.tasks);
        BOOST_CHECK_EQUAL(held->handles, plan.limits.journal.handles);
    }
    BOOST_CHECK_EQUAL(
      plan.limits.maintenance.bytes.value(),
      classes.budget(workload_class::maintenance).value());
    BOOST_CHECK_LE(handles, descriptors);
    // Before any engine is made, the store is opened on the metadata's budget.
    {
        const auto metadata = cut(
          workload_class::metadata, plan.limits.metadata);
        const auto opening = storage::local_bootstrap_charge(
          *metadata, plan.configuration.metadata);
        BOOST_REQUIRE(opening.has_value());
        BOOST_CHECK_LE(
          opening->bytes.value(), plan.limits.metadata.bytes.value());
        BOOST_CHECK_LE(opening->tasks, plan.limits.metadata.tasks);
        BOOST_CHECK_LE(opening->handles, plan.limits.metadata.handles);
    }

    // An engine made with what the plan gives its shard fits as the plan did:
    // W, C, the working sets and the slots are those the plan records.
    const auto budgets_made = broker::cut_shard_budgets(cut, plan.limits);
    const auto fitted = production_fitting::fit_start(
      *budgets_made.appends,
      *budgets_made.readers,
      *budgets_made.metadata,
      *budgets_made.maintenance,
      {plan.shared, plan.limits.lease.tasks, plan.limits.lease.handles},
      plan.asked);
    BOOST_REQUIRE(fitted.has_value());
    const auto& recorded = plan.configuration;
    BOOST_CHECK_EQUAL(
      fitted->table.maximum_writable, recorded.table.maximum_writable);
    BOOST_CHECK_EQUAL(
      fitted->table.maximum_restart_catalog,
      recorded.table.maximum_restart_catalog);
    BOOST_CHECK_EQUAL(
      fitted->table.maximum_seals, recorded.table.maximum_seals);
    BOOST_CHECK_EQUAL(
      fitted->commit.maximum_observers, recorded.commit.maximum_observers);
    BOOST_CHECK(production_fitting::same_start_sets(*fitted, recorded));
    BOOST_CHECK(
      fitted->table.wal_scan == recorded.table.wal_scan
      && fitted->table.scan == recorded.table.scan
      && fitted->table.seal_write_bytes == recorded.table.seal_write_bytes);
    const auto owners = production_fitting::fitted_charge(
      *budgets_made.appends, *budgets_made.readers, *fitted);
    BOOST_REQUIRE(owners.has_value());
    BOOST_CHECK_EQUAL(
      shared - owners->appends.value() - owners->readers.value(),
      plan.limits.lease.bytes.value());
    const auto catalog = fitted->table.maximum_restart_catalog;
    const auto start = production_fitting::lease_charge(
      *budgets_made.lease,
      *fitted,
      catalog,
      std::min(catalog, 2 * fitted->table.maximum_writable));
    BOOST_REQUIRE(start.has_value());
    BOOST_CHECK_MESSAGE(
      within(*start, plan.limits.lease),
      "the lease does not hold a start over its catalog");
    const auto metadata = production_fitting::metadata_charge(
      *budgets_made.metadata, *fitted);
    BOOST_REQUIRE(metadata.has_value());
    BOOST_CHECK_MESSAGE(
      within(*metadata, plan.limits.metadata),
      "the metadata budget does not hold what the engine holds of it");
    BOOST_CHECK(broker::release_start_lease(*budgets_made.lease).has_value());
}

} // namespace

// What the plan gives a shard of `memory` under the defaults.
struct planned_point final {
    std::uint64_t memory;
    std::uint32_t writable, catalog, seals, observers, sealed, loads, streams;
    bool operator==(const planned_point&) const = default;
};
planned_point point_of(std::uint64_t memory, const broker::storage_plan& plan) {
    const auto& fitted = plan.configuration;
    return {
      memory,
      fitted.table.maximum_writable,
      fitted.table.maximum_restart_catalog,
      fitted.table.maximum_seals,
      fitted.commit.maximum_observers,
      fitted.table.maximum_open_sealed,
      fitted.cache.load_slots,
      *fitted.consume_streams};
}
// Taken from a run; a charge that grows or shrinks by mistake moves them.
constexpr std::array planned_points{
  planned_point{180_MiB, 4, 2432, 1, 8, 8, 2, 349},
  planned_point{512_MiB, 185, 8192, 2, 64, 32, 8, 1079},
  planned_point{1_GiB, 379, 8192, 4, 64, 64, 16, 2048},
  planned_point{2_GiB, 768, 8192, 4, 64, 64, 16, 2048},
  planned_point{4_GiB, 1024, 8192, 4, 64, 64, 16, 2048}};

// The plan at the derived floor and at 512 MiB, 1, 2 and 4 GiB a shard: its
// figures those of the table, every budget positive, each class's budgets
// within the class, the plan's budgets fitting an engine as the plan records,
// and the lease holding a start at C.
SEASTAR_TEST_CASE(storage_plan_at_the_scale_points) {
    co_await with_cut([](const budget_cut& cut) -> seastar::future<> {
        const auto configured = defaults();
        const auto derived = co_await floor_of(cut, configured);
        std::printf("derived floor %" PRIu64 " MiB\n", derived / 1_MiB);
        if constexpr (storage::testing::measured_layout)
            BOOST_CHECK_EQUAL(derived, planned_points.front().memory);
        for (const auto& expected : planned_points) {
            const auto memory = &expected == &planned_points.front()
                                  ? derived
                                  : expected.memory;
            const auto classes = classes_at(memory);
            const auto plan = broker::plan_shard<production_fitting>(
              cut, classes, configured, journal(), shard_descriptors);
            if (!plan) BOOST_FAIL(broker::describe_refusal(plan.error()));
            print_plan(memory, *plan);
            const auto found = point_of(memory, *plan);
            std::printf(
              "point %" PRIu64 " MiB: W %u, C %u, seals %u, observers %u, "
              "sealed %u, loads %u, streams %u\n",
              memory / 1_MiB,
              found.writable,
              found.catalog,
              found.seals,
              found.observers,
              found.sealed,
              found.loads,
              found.streams);
            if constexpr (storage::testing::measured_layout)
                BOOST_CHECK_MESSAGE(
                  found == expected,
                  "the plan at " << memory / 1_MiB
                                 << " MiB is not the table's");
            check_plan(cut, classes, shard_descriptors, *plan);
            std::printf(
              "record %" PRIu64 " MiB: %s\n",
              memory / 1_MiB,
              broker::render_storage_plan(*plan).c_str());
        }
        // From 4 GiB the appends are what keeps the defaults, below half.
        const auto plan = broker::plan_shard<production_fitting>(
          cut, classes_at(4_GiB), configured, journal(), shard_descriptors);
        BOOST_REQUIRE(plan.has_value());
        BOOST_CHECK(plan->appends_need.has_value());
        BOOST_CHECK_EQUAL(
          plan->configuration.table.maximum_writable, plan->writable_ceiling);
    });
}

// The least memory of a shard whose topics may be given the largest batch there
// is.
SEASTAR_TEST_CASE(storage_plan_floor_of_the_largest_batch) {
    co_await with_cut([](const budget_cut& cut) -> seastar::future<> {
        config::bootstrap_config loaded;
        loaded.storage.maximum_batch_bytes = config::batch_bytes_max;
        const auto configured = broker::engine_configuration(loaded, 1).value();
        const auto floor = co_await floor_of(cut, configured, 4_GiB);
        std::printf(
          "largest batch %" PRIu64 ": floor %" PRIu64 " MiB\n",
          configured.maximum_batch_bytes.value(),
          floor / 1_MiB);
        if constexpr (storage::testing::measured_layout)
            BOOST_CHECK_EQUAL(floor, 460_MiB);
        BOOST_CHECK_GT(floor, co_await floor_of(cut, defaults()));
    });
}

// The derived floor is the least memory, in the 2 MiB Seastar gives a shard,
// whose plan holds. Halving finds it only if every memory above it holds
// too, which is at risk near the floor and at the powers of two, where the
// page array doubles and the classes shrink: on every change the floor's
// band, from 2 MiB below it to 64 MiB above, and each power of two from
// 512 MiB to 4 GiB ±2 MiB are scanned a MiB at a time; with KWAQUE_FULL_SWEEPS
// every MiB from the registry's least to 1 GiB is.
SEASTAR_TEST_CASE(storage_plan_floor_is_the_least_memory_that_holds) {
#if defined(SEASTAR_DEFAULT_ALLOCATOR)
    // A broker runs with the native allocator only: the scans are the native
    // charge's, and under the debug and sanitizer builds' charge they would
    // outlast the test's time.
    BOOST_TEST_MESSAGE("the scan runs under the native allocator's charge");
    co_return;
#else
    co_await with_cut([](const budget_cut& cut) -> seastar::future<> {
        const auto configured = defaults();
        const auto derived = co_await floor_of(cut, configured);
        BOOST_CHECK_EQUAL(derived % broker::shard_memory_granule, 0U);
        const auto band = scan(
          cut, configured, derived - 2_MiB, derived + 64_MiB);
        BOOST_REQUIRE(band.first.has_value());
        // The first memory that holds is the floor or the MiB below it.
        BOOST_CHECK_GT(*band.first, derived - 2_MiB);
        BOOST_CHECK_LE(*band.first, derived);
        BOOST_CHECK(band.refused.empty());
        for (const auto power : {512_MiB, 1_GiB, 2_GiB, 4_GiB}) {
            const auto near = scan(
              cut, configured, power - 2_MiB, power + 2_MiB);
            BOOST_CHECK_EQUAL(near.first.value_or(0), power - 2_MiB);
            BOOST_CHECK(near.refused.empty());
        }
        if (!full_sweeps()) co_return;
        const auto all = scan(cut, configured, 64_MiB, 1_GiB);
        BOOST_REQUIRE(all.first.has_value());
        BOOST_CHECK(all.refused.empty());
        BOOST_CHECK_EQUAL(
          (*all.first + broker::shard_memory_granule - 1)
            / broker::shard_memory_granule * broker::shard_memory_granule,
          derived);
    });
#endif
}

// At 512 MiB the page array doubles and the classes are smaller than at 510:
// for a batch whose seal fits the one and not the other, a refused start is
// not told the 510 it would be refused above, but a memory every larger one's
// plan holds at.
SEASTAR_TEST_CASE(storage_plan_names_no_memory_below_a_refused_one) {
#if defined(SEASTAR_DEFAULT_ALLOCATOR)
    BOOST_TEST_MESSAGE("the system allocator has no page array");
    co_return;
#else
    co_await with_cut([](const budget_cut& cut) -> seastar::future<> {
        auto asked = defaults();
        const auto holds = [&](std::uint64_t memory) {
            return broker::plan_shard<production_fitting>(
                     cut,
                     classes_at(memory),
                     asked,
                     journal(),
                     shard_descriptors)
              .has_value();
        };
        // The least batch whose plan 512 MiB refuses.
        std::uint64_t low = 1, high = 16_MiB;
        while (low < high) {
            const auto middle = low + (high - low) / 2;
            asked.maximum_batch_bytes = byte_count{middle};
            if (holds(512_MiB))
                low = middle + 1;
            else
                high = middle;
            co_await seastar::coroutine::maybe_yield();
        }
        asked.maximum_batch_bytes = byte_count{high};
        BOOST_REQUIRE(holds(510_MiB));
        BOOST_REQUIRE(!holds(512_MiB));
        const auto named = co_await floor_of(cut, asked, 4_GiB);
        std::printf(
          "a batch of %" PRIu64
          " bytes: 510 MiB holds, 512 is refused, %" PRIu64 " MiB is named\n",
          high,
          named / 1_MiB);
        BOOST_CHECK_GT(named, 512_MiB);
        BOOST_CHECK(!holds(named - broker::shard_memory_granule));
        for (auto memory = named; memory <= named + 16_MiB;
             memory += broker::shard_memory_granule)
            BOOST_CHECK(holds(memory));
    });
#endif
}

// A plan that cannot give one writable segment, one seal or a start over its
// derived catalog names its class, its need and its shortfall: at 132 MiB,
// 2 MiB below the derived floor, and with fewer descriptors than one
// writable segment takes beside the metadata's and the start's. A start's
// refusal names the shard's memory below the least whose plan holds or, short
// of handles, the open-file soft limit below the least at which it holds.
SEASTAR_TEST_CASE(storage_plan_refusals_name_the_shortfall) {
    co_await with_cut([](const budget_cut& cut) -> seastar::future<> {
        const auto configured = defaults();
        const auto derived = co_await floor_of(cut, configured);
        for (const auto memory : {std::uint64_t{132_MiB}, derived - 2_MiB}) {
            const auto plan = broker::plan_shard<production_fitting>(
              cut,
              classes_at(memory),
              configured,
              journal(),
              shard_descriptors);
            const auto& short_of = shortfall_of(plan);
            std::printf(
              "%" PRIu64 " MiB refused: %s\n",
              memory / 1_MiB,
              broker::describe_refusal(plan.error()).c_str());
            BOOST_CHECK(short_of.needed > short_of.held);
            BOOST_CHECK(short_of.unit == storage::engine_unit::bytes);
            const auto text = broker::describe_refusal(plan.error());
            // Which need sets the floor depends on what allocations cost.
            const bool appends = short_of.budget
                                 == storage::engine_budget::appends;
            BOOST_CHECK(appends || memory != 132_MiB);
            BOOST_CHECK(
              text.find(
                appends ? "workload class foreground_protocol"
                        : "workload class metadata")
              != std::string::npos);
            BOOST_CHECK(
              text.find(std::to_string(short_of.needed)) != std::string::npos);
            BOOST_CHECK(
              text.find(std::to_string(short_of.needed - short_of.held))
              != std::string::npos);
        }
        // The search a refused start makes, from above its memory, names the
        // floor.
        const auto small = classes_at(132_MiB);
        const auto named
          = co_await broker::least_planned_memory<production_fitting>(
            cut,
            configured,
            journal(),
            shard_descriptors,
            byte_count{132_MiB + 1},
            byte_count{4_GiB});
        BOOST_REQUIRE(named.has_value() && named->has_value());
        BOOST_CHECK_EQUAL((*named)->value(), derived);
        const auto refused = broker::plan_shard<production_fitting>(
          cut, small, configured, journal(), shard_descriptors);
        BOOST_REQUIRE(!refused.has_value());
        const auto line = broker::describe_start_refusal(
          refused.error(),
          byte_count{132_MiB},
          800'000,
          broker::least_holding{
            .least = derived, .bound = 4_GiB, .failure = {}});
        std::printf("a start at 132 MiB is refused: %s\n", line.c_str());
        BOOST_CHECK(
          line.find(
            "; shard memory " + std::to_string(132_MiB)
            + " bytes below required " + std::to_string(derived) + " bytes ("
            + std::to_string(derived / 1_MiB)
            + " MiB); open-file soft limit 800000")
          != std::string::npos);
        BOOST_CHECK(
          broker::describe_start_refusal(
            refused.error(),
            byte_count{132_MiB},
            800'000,
            broker::least_holding{
              .least = std::nullopt, .bound = 256_MiB, .failure = {}})
            .find(
              "; shard memory " + std::to_string(132_MiB)
              + " bytes, and no shard memory up to " + std::to_string(256_MiB)
              + " bytes holds the plan;")
          != std::string::npos);

        // The fewest descriptors whose plan holds at 1 GiB, found by halving;
        // one fewer is refused naming the appends' handles, and the least
        // soft open-file limit named for it gives each shard that fewest.
        const auto classes = classes_at(1_GiB);
        const auto holds = [&](std::uint64_t descriptors) {
            return broker::plan_shard<production_fitting>(
                     cut, classes, configured, journal(), descriptors)
              .has_value();
        };
        std::uint64_t low = 1, high = shard_descriptors;
        BOOST_REQUIRE(holds(high));
        while (low < high) {
            const auto middle = low + (high - low) / 2;
            if (holds(middle))
                high = middle;
            else
                low = middle + 1;
        }
        const auto plan = broker::plan_shard<production_fitting>(
          cut, classes, configured, journal(), high - 1);
        const auto& short_of = shortfall_of(plan);
        std::printf(
          "%" PRIu64 " descriptors hold a plan; %" PRIu64 " refused: %s\n",
          high,
          high - 1,
          broker::describe_refusal(plan.error()).c_str());
        BOOST_CHECK(short_of.budget == storage::engine_budget::appends);
        BOOST_CHECK(short_of.need == storage::engine_need::writable_segment);
        BOOST_CHECK(short_of.unit == storage::engine_unit::handles);
        BOOST_CHECK_EQUAL(short_of.held, high - 1);
        const auto fewest = broker::plan_shard<production_fitting>(
          cut, classes, configured, journal(), high);
        BOOST_REQUIRE(fewest.has_value());
        BOOST_CHECK_EQUAL(fewest->configuration.table.maximum_writable, 1U);
        // The appends take every descriptor but the fewest the readers read
        // with and the maintenance's one, and the plan's handles are the
        // shard's.
        BOOST_CHECK_EQUAL(
          fewest->limits.readers.handles, fewest->reads.handles);
        BOOST_CHECK_EQUAL(fewest->configuration.table.maximum_open_sealed, 1U);
        BOOST_CHECK_EQUAL(fewest->configuration.cache.load_slots, 1U);
        BOOST_CHECK_EQUAL(fewest->limits.maintenance.handles, 1U);
        BOOST_CHECK_LE(
          std::uint64_t{fewest->limits.appends.handles}
            + fewest->limits.readers.handles + fewest->limits.metadata.handles
            + fewest->limits.journal.handles
            + fewest->limits.maintenance.handles + fewest->limits.lease.handles,
          high);
        const auto least
          = co_await broker::least_planned_descriptors<production_fitting>(
            cut, classes, configured, journal(), high - 1, short_of);
        BOOST_REQUIRE(least.has_value() && least->has_value());
        BOOST_CHECK_EQUAL(**least, high);
        constexpr unsigned shards = 64;
        constexpr std::uint64_t reserved = 1'234;
        const auto limit = broker::open_file_limit(**least, reserved, shards);
        BOOST_CHECK_EQUAL(
          broker::shard_descriptors(limit, reserved, shards), high);
        BOOST_CHECK_EQUAL(
          broker::shard_descriptors(limit - 1, reserved, shards), high - 1);
        BOOST_CHECK(
          broker::plan_shard<production_fitting>(
            cut,
            classes,
            configured,
            journal(),
            broker::shard_descriptors(limit, reserved, shards))
            .has_value());
        const auto soft = broker::open_file_limit(high - 1, reserved, shards);
        const auto named_limit = broker::describe_start_refusal(
          plan.error(),
          byte_count{1_GiB},
          soft,
          broker::least_holding{
            .least = limit,
            .bound = broker::open_file_limit(
              broker::most_plan_descriptors, reserved, shards),
            .failure = {}});
        std::printf(
          "a start short of handles is refused: %s\n", named_limit.c_str());
        BOOST_CHECK(
          named_limit.find(
            "; open-file soft limit " + std::to_string(soft)
            + " below required " + std::to_string(limit) + "; shard memory "
            + std::to_string(1_GiB) + " bytes")
          != std::string::npos);
    });
}

// The metadata class holds the journal beside the engine to the byte: one more
// is refused, names the journal and says what is short.
SEASTAR_TEST_CASE(storage_plan_refuses_a_class_short_of_the_journal) {
    co_await with_cut([](const budget_cut& cut) -> seastar::future<> {
        const auto classes = classes_at(1_GiB);
        const auto planned = [&](const raft::journal_config& asked) {
            return broker::plan_shard<production_fitting>(
              cut, classes, defaults(), asked, shard_descriptors);
        };
        auto asked = journal();
        asked.pending_proposal_bytes = classes.budget(workload_class::metadata);
        const auto too_large = planned(asked);
        const auto& large = shortfall_of(too_large);
        BOOST_CHECK(large.budget == storage::engine_budget::metadata);
        BOOST_CHECK(large.need == storage::engine_need::journal);
        BOOST_CHECK(large.unit == storage::engine_unit::bytes);
        BOOST_CHECK_EQUAL(
          large.held, classes.budget(workload_class::metadata).value());
        // Its units are held as they are, so what is short of them is short.
        asked.pending_proposal_bytes = byte_count{
          asked.pending_proposal_bytes.value() - (large.needed - large.held)};
        const auto whole = planned(asked);
        if (!whole) BOOST_FAIL(broker::describe_refusal(whole.error()));
        {
            const auto state = cut(
              workload_class::metadata, whole->limits.state);
            BOOST_CHECK_EQUAL(
              whole->limits.state.bytes.value(),
              broker::plan_detail::state_need(
                *state,
                byte_count{
                  2
                  * metadata::group_machine::at_rest(whole->journal.groups)
                      .value()})
                .value()
                .value());
        }
        BOOST_CHECK(
          whole->journal.history_bytes
          == raft::journal::least_history(whole->journal));
        asked.pending_proposal_bytes = byte_count{
          asked.pending_proposal_bytes.value() + 1};
        const auto refused = planned(asked);
        const auto& short_of = shortfall_of(refused);
        BOOST_CHECK(short_of.need == storage::engine_need::journal);
        BOOST_CHECK_EQUAL(short_of.needed, short_of.held + 1);
        const auto text = broker::describe_refusal(refused.error());
        std::printf("a journal one byte too large: %s\n", text.c_str());
        BOOST_CHECK(text.find("the metadata journal") != std::string::npos);
        BOOST_CHECK(text.find("class metadata") != std::string::npos);
        co_return;
    });
}

// The most groups there are and the fewest proposals leave the histories the
// least beside what the groups hold with nothing in them: from the least memory
// with a plan on the state still has as much.
SEASTAR_TEST_CASE(storage_plan_leaves_every_group_its_state) {
    co_await with_cut([](const budget_cut& cut) -> seastar::future<> {
        config::bootstrap_config loaded;
        loaded.metadata.ring_size = 4096;
        loaded.metadata.pending_proposals = 64;
        loaded.metadata.journal_file_bytes = 128_MiB;
        const auto crowded = broker::journal_configuration(loaded, 1).value();
        const auto least
          = co_await broker::least_planned_memory<production_fitting>(
            cut,
            defaults(),
            crowded,
            shard_descriptors,
            resource::resource_config::minimum_total_memory(),
            byte_count{4_GiB});
        BOOST_REQUIRE(least.has_value() && least->has_value());
        std::printf(
          "%" PRIu32 " groups: floor %" PRIu64 " MiB\n",
          crowded.groups,
          (*least)->value() / 1_MiB);
        for (std::uint64_t more = 0; more != 48_MiB; more += 4_MiB) {
            const auto classes = classes_at((*least)->value() + more);
            const auto plan = broker::plan_shard<production_fitting>(
              cut, classes, defaults(), crowded, shard_descriptors);
            if (!plan) BOOST_FAIL(broker::describe_refusal(plan.error()));
            check_plan(cut, classes, shard_descriptors, *plan);
        }
    });
}

// A store whose metadata holds much in memory needs a plan that has room for it
// beside histories at their least, and the least shard memory with such a plan
// is found. One that a plan holds is one that a start goes on with.
SEASTAR_TEST_CASE(storage_plan_for_a_state) {
    co_await with_cut([](const budget_cut& cut) -> seastar::future<> {
        const auto planned = [&](std::uint64_t memory, byte_count held) {
            return broker::plan_shard<production_fitting>(
              cut,
              classes_at(memory),
              defaults(),
              journal(),
              shard_descriptors,
              held);
        };
        const auto usual = planned(1_GiB, {});
        BOOST_REQUIRE(usual.has_value());
        const auto class_bytes
          = usual->classes[resource::workload_index(workload_class::metadata)];
        const auto overhead
          = storage::reservation_cost(
              *cut(workload_class::metadata, usual->limits.state), {})
              .value();
        const byte_count most{
          usual->limits.state.bytes.value()
          + usual->journal.history_bytes.value()
          - raft::journal::least_history(usual->journal).value()
          - 2 * overhead.value()};
        const auto whole = planned(1_GiB, most);
        BOOST_REQUIRE(whole.has_value());
        // The plan is the same whatever is asked, or there is none.
        BOOST_CHECK(
          whole->limits.state.bytes == usual->limits.state.bytes
          && whole->journal.history_bytes == usual->journal.history_bytes);
        const byte_count more{most.value() + 1};
        const auto refused = planned(1_GiB, more);
        const auto& short_of = shortfall_of(refused);
        BOOST_CHECK(short_of.budget == storage::engine_budget::metadata);
        BOOST_CHECK(short_of.need == storage::engine_need::state);
        BOOST_CHECK_EQUAL(short_of.needed, class_bytes.value() + 1);
        BOOST_CHECK_EQUAL(short_of.held, class_bytes.value());
        const auto same = broker::state_refusal(*usual, more, most);
        BOOST_CHECK_EQUAL(
          broker::describe_refusal(same),
          broker::describe_refusal(refused.error()));

        for (const auto held : {more, byte_count{256_MiB}, byte_count{1_GiB}}) {
            const auto least
              = co_await broker::least_planned_memory<production_fitting>(
                cut,
                defaults(),
                journal(),
                shard_descriptors,
                byte_count{1_GiB + 1},
                byte_count{16_GiB},
                held);
            BOOST_REQUIRE(least.has_value() && least->has_value());
            BOOST_CHECK(planned((*least)->value(), held).has_value());
            BOOST_CHECK(!planned((*least)->value() - 2_MiB, held).has_value());
            const auto line = broker::describe_start_refusal(
              refused.error(),
              byte_count{1_GiB},
              800'000,
              broker::least_holding{
                .least = (*least)->value(), .bound = 16_GiB, .failure = {}});
            std::printf(
              "%" PRIu64 " bytes of state: %s\n", held.value(), line.c_str());
            BOOST_CHECK(
              line.find("the store's metadata in memory") != std::string::npos);
        }
    });
}

// The journal's configuration takes its keys at their defaults and bounds, and
// each shard an even share of the ring beside its own catalog.
SEASTAR_TEST_CASE(journal_configuration_maps_its_keys) {
    const auto mapped = journal();
    const raft::journal_config standard{.alignment = mapped.alignment};
    BOOST_CHECK_EQUAL(mapped.alignment.bytes().value(), 4096U);
    BOOST_CHECK_EQUAL(mapped.ring_size, standard.ring_size);
    BOOST_CHECK_EQUAL(mapped.files, standard.files);
    BOOST_CHECK(mapped.file_bytes == standard.file_bytes);
    BOOST_CHECK(mapped.cohort_bytes == standard.cohort_bytes);
    BOOST_CHECK_EQUAL(mapped.pending_proposals, standard.pending_proposals);
    BOOST_CHECK(
      mapped.pending_proposal_bytes == standard.pending_proposal_bytes);
    BOOST_CHECK_EQUAL(mapped.groups, 257U);
    config::bootstrap_config loaded;
    loaded.storage.metadata_alignment_bytes = 65536;
    loaded.metadata.ring_size = 4096;
    loaded.metadata.journal_file_bytes = 95_MiB;
    loaded.metadata.journal_retained_files = 64;
    loaded.metadata.cohort_bytes = 256_KiB;
    loaded.metadata.pending_proposals = 65'536;
    loaded.metadata.pending_proposal_bytes = 64_MiB;
    const auto other = broker::journal_configuration(loaded, 3).value();
    BOOST_CHECK_EQUAL(other.alignment.bytes().value(), 65536U);
    BOOST_CHECK_EQUAL(other.ring_size, 4096U);
    BOOST_CHECK_EQUAL(other.files, 64U);
    BOOST_CHECK_EQUAL(other.file_bytes.value(), 95_MiB);
    BOOST_CHECK_EQUAL(other.cohort_bytes.value(), 256_KiB);
    BOOST_CHECK_EQUAL(other.pending_proposals, 65'536U);
    BOOST_CHECK_EQUAL(other.pending_proposal_bytes.value(), 64_MiB);
    BOOST_CHECK_EQUAL(other.groups, 1366U + 1U);
    BOOST_CHECK(!broker::journal_file_refusal(mapped));
    BOOST_CHECK(!broker::journal_file_refusal(other));
    // Smaller files are refused with the key and the value that would do.
    auto small = other;
    small.file_bytes = byte_count{94_MiB};
    const auto refusal = broker::journal_file_refusal(small);
    BOOST_REQUIRE(refusal.has_value());
    BOOST_CHECK(refusal->starts_with(
      "metadata.journal_file_bytes is 98566144 and has to be at least "
      "99614720: "));
    // No size of file does for as many groups in blocks as large.
    auto crowded = other;
    crowded.groups = 4097;
    const auto never = broker::journal_file_refusal(crowded);
    BOOST_REQUIRE(never.has_value());
    BOOST_CHECK(never->find("has to be at least") == std::string::npos);
    BOOST_CHECK(
      never->find("storage.metadata_alignment_bytes 65536")
      != std::string::npos);
    // Every bound of the keys makes a journal.
    co_await with_cut([&](const budget_cut& cut) -> seastar::future<> {
        const auto budget = cut(
          workload_class::metadata, {64, byte_count{256_MiB}, 256});
        for (const auto& bound : {mapped, other})
            BOOST_CHECK(raft::journal_charge(*budget, bound).has_value());
        co_return;
    });
}

// Where the host's physical memory is not observed, a refused start searches
// up to the most memory a shard can hold, and finds the same floor.
SEASTAR_TEST_CASE(storage_plan_floor_searched_to_the_most_shard_memory) {
    co_await with_cut(
      [](const budget_cut& cut) -> seastar::future<> {
          const auto configured = defaults();
          const auto derived = co_await floor_of(cut, configured);
          const auto began = std::chrono::steady_clock::now();
          const auto named
            = co_await broker::least_planned_memory<production_fitting>(
              cut,
              configured,
              journal(),
              shard_descriptors,
              byte_count{132_MiB + 1},
              byte_count{broker::most_shard_memory});
          std::printf(
            "searched to %" PRIu64 " bytes in %.1f s\n",
            broker::most_shard_memory,
            std::chrono::duration<double>(
              std::chrono::steady_clock::now() - began)
              .count());
          BOOST_REQUIRE(named.has_value() && named->has_value());
          BOOST_CHECK_EQUAL((*named)->value(), derived);
      },
      broker::most_shard_memory);
}

// The headroom is 16 MiB and the allocator's page array: 18, 32, 48 and 80
// MiB at 132 MiB, 1, 2 and 4 GiB.
SEASTAR_TEST_CASE(reactor_headroom_counts_the_page_array) {
    BOOST_CHECK_EQUAL(broker::page_array_bytes(132_MiB), 2_MiB);
    BOOST_CHECK_EQUAL(broker::page_array_bytes(1_GiB), 16_MiB);
    BOOST_CHECK_EQUAL(broker::page_array_bytes(1_GiB - 4_KiB), 8_MiB);
    BOOST_CHECK_EQUAL(broker::page_array_bytes(2_GiB), 32_MiB);
    BOOST_CHECK_EQUAL(broker::page_array_bytes(4_GiB), 64_MiB);
#if !defined(SEASTAR_DEFAULT_ALLOCATOR)
    for (const auto& [memory, headroom] : std::array{
           std::pair{132_MiB, 18_MiB},
           std::pair{1_GiB, 32_MiB},
           std::pair{2_GiB, 48_MiB},
           std::pair{4_GiB, 80_MiB}})
        BOOST_CHECK_EQUAL(
          broker::reactor_headroom(byte_count{memory}).value(), headroom);
#endif
    co_return;
}

// Every key the engine's configuration takes maps to its field at its
// default and at both bounds.
SEASTAR_TEST_CASE(engine_configuration_maps_every_key) {
    struct row final {
        const char* key;
        std::uint64_t low, standard, high;
    };
    const auto mapped =
      [](const config::bootstrap_config& loaded, unsigned shards) {
          auto configured = broker::engine_configuration(loaded, shards);
          BOOST_REQUIRE(configured.has_value());
          return std::move(*configured);
      };
    const config::bootstrap_config standard;
    for (const auto& [key, low, standard_value, high] : std::array{
           row{"storage.wal_file_bytes", 16_MiB, 128_MiB, 1_GiB},
           row{"storage.wal_retained_files", 2, 8, 64},
           row{"storage.metadata_alignment_bytes", 4096, 4096, 65536},
           row{"range.unsealed_bytes", 128_MiB, 10_GiB, 1024_GiB},
           row{"range.maximum_consume_streams", 1, 0, 1'000'000},
           row{"storage.maximum_batch_bytes", 4_KiB, 1'052'672, 8'388'808},
         }) {
        const std::string name{key};
        for (const auto value : {low, standard_value, high}) {
            auto loaded = standard;
            if (name == "storage.wal_file_bytes")
                loaded.storage.wal_file_bytes = value;
            else if (name == "storage.wal_retained_files")
                loaded.storage.wal_retained_files = value;
            else if (name == "storage.metadata_alignment_bytes")
                loaded.storage.metadata_alignment_bytes = value;
            else if (name == "range.unsealed_bytes")
                loaded.range.unsealed_bytes = value;
            else if (name == "range.maximum_consume_streams")
                loaded.range.maximum_consume_streams
                  = value == 0 ? std::optional<std::uint64_t>{} : value;
            else
                loaded.storage.maximum_batch_bytes = value;
            for (const unsigned shards : {1U, 3U, 64U}) {
                const auto configured = mapped(loaded, shards);
                std::uint64_t field = 0;
                if (name == "storage.wal_file_bytes")
                    field = configured.wal.capacity_bytes.value();
                else if (name == "storage.wal_retained_files")
                    field = configured.wal.retained_files;
                else if (name == "storage.metadata_alignment_bytes")
                    field = configured.wal.alignment.bytes().value();
                else if (name == "range.unsealed_bytes")
                    field = configured.table.unsealed_target.value() * shards
                            + value % shards;
                else if (name == "range.maximum_consume_streams")
                    field = configured.consume_streams.value_or(0);
                else
                    field = configured.maximum_batch_bytes.value();
                BOOST_CHECK_MESSAGE(
                  field == value,
                  name << " = " << value << " at " << shards
                       << " shards mapped to " << field);
                // The codec policy stays its default and the charge is what
                // the allocator serves, which the fitting gives every owner.
                BOOST_CHECK(
                  configured.policy == codec::limits::defaults()
                  && configured.metadata.charge == bytes::charge);
                const auto shared = production_fitting::shared_limits(
                  configured);
                for (const auto* metadata :
                     {&shared.table.metadata,
                      &shared.table.scan.metadata,
                      &shared.table.wal_scan.metadata,
                      &shared.merge.wal.metadata,
                      &shared.merge.segment.metadata,
                      &shared.decisions.metadata,
                      &shared.checkpoint.metadata,
                      &shared.writer.metadata})
                    BOOST_CHECK(*metadata == configured.metadata);
                BOOST_CHECK(
                  shared.wal.children.charge == bytes::charge
                  && shared.table.runs.charge == bytes::charge
                  && shared.table.policy == configured.policy
                  && shared.writer.policy == configured.policy
                  && shared.append.policy == configured.policy);
            }
        }
    }
    // A share of the unsealed bytes below the restart roll floor (128 MiB ÷
    // 64 shards) is mapped as it is, and the plan holds with it.
    auto small = standard;
    small.range.unsealed_bytes = 128_MiB;
    BOOST_CHECK_EQUAL(mapped(small, 64).table.unsealed_target.value(), 2_MiB);
    co_await with_cut([small](const budget_cut& cut) -> seastar::future<> {
        auto configured = broker::engine_configuration(small, 64).value();
        const auto plan = broker::plan_shard<production_fitting>(
          cut, classes_at(1_GiB), configured, journal(), shard_descriptors);
        BOOST_CHECK(plan.has_value());
        co_return;
    });
}

// The startup policy record renders every value the engine's configuration
// takes from the loaded one.
SEASTAR_TEST_CASE(startup_policy_renders_every_mapped_value) {
    config::bootstrap_config loaded;
    loaded.storage.wal_file_bytes = 64_MiB;
    loaded.storage.wal_retained_files = 5;
    loaded.storage.metadata_alignment_bytes = 8192;
    loaded.range.unsealed_bytes = 3_GiB;
    loaded.range.maximum_consume_streams = 777;
    loaded.storage.maximum_batch_bytes = 2_MiB;
    const auto configured = broker::engine_configuration(loaded, 3).value();
    const auto mapped = broker::mapped_values(loaded, configured);
    std::vector<config::config_value> storage;
    for (const auto& [name, value] : mapped)
        storage.push_back(
          config::config_value{name, value, config::config_visibility::safe});
    const seastar::app_template::seastar_options options;
    const auto policy = broker::detail::render_startup_policy(
      options,
      loaded,
      broker::detail::identify_configuration("kwaque: {}"),
      classes_at(1_GiB),
      3,
      "epoll",
      storage);
    std::printf("startup policy %s\n", policy.c_str());
    for (const auto& [key, value] : std::array{
           std::pair{"storage_wal_file_bytes", std::to_string(64_MiB)},
           std::pair{"storage_wal_retained_files", std::string{"5"}},
           std::pair{"storage_wal_alignment_bytes", std::string{"8192"}},
           std::pair{"storage_metadata_alignment_bytes", std::string{"8192"}},
           std::pair{"storage_unsealed_target_bytes", std::to_string(1_GiB)},
           std::pair{"storage_consume_streams", std::string{"777"}},
           std::pair{"storage_maximum_batch_bytes", std::to_string(2_MiB)},
           std::pair{"storage_codec_policy", std::string{"default"}},
           std::pair{"storage_stall_threshold_ms", std::string{"20000"}},
           std::pair{"storage_stall_period_ms", std::string{"1000"}},
           std::pair{"storage_placement_stall_ms", std::string{"5000"}},
         })
        BOOST_CHECK_MESSAGE(
          policy.find(std::string{" "} + key + "=" + value + " ")
              != std::string::npos
            || policy.ends_with(std::string{" "} + key + "=" + value),
          "the startup policy does not render " << key << "=" << value);
    loaded.range.maximum_consume_streams.reset();
    const auto derived = broker::mapped_values(
      loaded, broker::engine_configuration(loaded, 3).value());
    BOOST_CHECK(
      std::ranges::find(
        derived,
        std::pair<std::string, std::string>{
          "storage_consume_streams", "derived"})
      != derived.end());
    co_return;
}

// A first start needs, on a control device, every shard's retained WAL files
// and control reserve with no WAL head yet above the space kept free, less
// what files of those shards already hold; nothing for shards past their
// first start, or for a WAL that writes its files as it goes.
SEASTAR_TEST_CASE(storage_plan_first_start_ceiling) {
    storage::wal_writer_config wal{
      storage::storage_alignment::make(byte_count{4_KiB}).value()};
    wal.capacity_bytes = byte_count{128_MiB};
    wal.retained_files = 8;
    wal.preallocation_bytes = wal.capacity_bytes;
    wal.preallocation_extension_bytes = byte_count{};
    const byte_count reserve{1_MiB + 256_KiB};
    const auto each = 8 * 128_MiB + reserve.value();
    // 1 % of 64 GiB is below the 1 GiB the floor keeps at least.
    const auto at = broker::first_start_ceiling(
      4,
      wal,
      reserve,
      byte_count{64_GiB},
      byte_count{10_GiB},
      byte_count{},
      {});
    BOOST_CHECK_EQUAL(at.needed.value(), 4 * each + 1_GiB);
    BOOST_CHECK(at.fits);
    const auto tight = broker::first_start_ceiling(
      4,
      wal,
      reserve,
      byte_count{64_GiB},
      byte_count{4 * each + 1_GiB - 1},
      byte_count{},
      {});
    BOOST_CHECK(!tight.fits);
    // What an interrupted first start already made counts toward it.
    const auto resumed = broker::first_start_ceiling(
      4,
      wal,
      reserve,
      byte_count{64_GiB},
      byte_count{4 * each + 1_GiB - 128_MiB},
      byte_count{128_MiB},
      {});
    BOOST_CHECK(resumed.fits);
    // 1 % of a 1 TiB filesystem is the floor there.
    const auto wide = broker::first_start_ceiling(
      1,
      wal,
      reserve,
      byte_count{1024_GiB},
      byte_count{20_GiB},
      byte_count{},
      {});
    BOOST_CHECK_EQUAL(wide.needed.value(), each + 1024_GiB / 100);
    // Every shard past its first start: nothing needed.
    BOOST_CHECK(
      broker::first_start_ceiling(
        0, wal, reserve, byte_count{1_GiB}, byte_count{}, {}, {})
        .fits);
    // A WAL that does not hold its files fills none.
    auto growing = wal;
    growing.preallocation_bytes = byte_count{8_MiB};
    BOOST_CHECK(
      broker::first_start_ceiling(
        4, growing, reserve, byte_count{1_GiB}, byte_count{}, {}, {})
        .fits);
    // The journals an initialization has yet to make are filled whatever the
    // WAL does, and beside it.
    const byte_count journals{4 * 128_MiB};
    for (const auto& [shards, with, needs] :
         {std::tuple{4U, wal, 4 * each + journals.value()},
          std::tuple{0U, wal, journals.value()},
          std::tuple{4U, growing, journals.value()}})
        for (const std::uint64_t less : {0U, 1U}) {
            const auto found = broker::first_start_ceiling(
              shards,
              with,
              reserve,
              byte_count{64_GiB},
              byte_count{needs + 1_GiB - 1_MiB - less},
              byte_count{1_MiB},
              journals);
            BOOST_CHECK_EQUAL(found.fits, less == 0);
            BOOST_CHECK_EQUAL(
              found.needed.value(), shards * each + journals.value() + 1_GiB);
        }
    co_return;
}

namespace {

// The descriptors the process has open now.
std::uint64_t open_descriptors() {
    std::uint64_t open = 0;
    for ([[maybe_unused]] const auto& entry :
         std::filesystem::directory_iterator{"/proc/self/fd"})
        ++open;
    return open;
}

} // namespace

// What later steps hold until the stop is reserved before the plan divides the
// rest among the shards: the fatal action's descriptors, as many as it holds,
// and each storage device's lock and idle probe.
SEASTAR_TEST_CASE(reserved_descriptors_hold_what_later_steps_open) {
    const auto none = kwaque::broker::reserved_descriptors(1, 0);
    const auto eight = kwaque::broker::reserved_descriptors(1, 8);
    BOOST_REQUIRE(none && eight);
    BOOST_CHECK_EQUAL(*eight - *none, 16U);
    const auto* directory = std::getenv("TEST_TMPDIR");
    BOOST_REQUIRE(directory != nullptr);
    kwaque::runtime::stall_stamps stamps{1};
    const auto before = open_descriptors();
    {
        kwaque::broker::fatal_action action{
          {.data_directory = directory,
           .devices = {},
           .ending = stamps.ending()}};
        BOOST_CHECK_EQUAL(
          open_descriptors() - before,
          kwaque::broker::fatal_action::held_descriptors);
    }
    BOOST_CHECK_EQUAL(open_descriptors(), before);
    co_return;
}
